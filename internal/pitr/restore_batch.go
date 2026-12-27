package pitr

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

type restorePendingMutation struct {
	keyOff   int
	keyLen   int
	valOff   int
	valLen   int
	isDelete bool
}

type replayKeySlot struct {
	hash     uint64
	idxPlus1 int32
	_        int32
}

// replayKeyIndex is a pointer-free open-addressing map from borrowed key bytes
// (referencing restoreTableBatcher.keys) to entry index. It avoids allocating
// heap strings for map lookups/inserts and holds zero GC pointers.
type replayKeyIndex struct {
	slots []replayKeySlot
	mask  uint64
	count int
}

func newReplayKeyIndex(capHint int) replayKeyIndex {
	want := capHint + (capHint >> 2) + 4
	n := 16
	for n < want {
		n <<= 1
	}
	return replayKeyIndex{
		slots: make([]replayKeySlot, n),
		mask:  uint64(n - 1),
	}
}

func hashReplayKey(key []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func (idx *replayKeyIndex) reset() {
	clear(idx.slots)
	idx.count = 0
}

func (idx *replayKeyIndex) find(entries []restorePendingMutation, keys []byte, key []byte, h uint64) (int, bool) {
	if len(idx.slots) == 0 {
		return 0, false
	}
	mask := idx.mask
	i := h & mask
	for {
		s := idx.slots[i]
		if s.idxPlus1 == 0 {
			return 0, false
		}
		if s.hash == h {
			e := entries[s.idxPlus1-1]
			if bytes.Equal(keys[e.keyOff:e.keyOff+e.keyLen], key) {
				return int(s.idxPlus1 - 1), true
			}
		}
		i = (i + 1) & mask
	}
}

func (idx *replayKeyIndex) grow(newCap int) {
	old := idx.slots
	idx.slots = make([]replayKeySlot, newCap)
	idx.mask = uint64(newCap - 1)
	mask := idx.mask
	for _, s := range old {
		if s.idxPlus1 == 0 {
			continue
		}
		i := s.hash & mask
		for idx.slots[i].idxPlus1 != 0 {
			i = (i + 1) & mask
		}
		idx.slots[i] = s
	}
}

func (idx *replayKeyIndex) put(entryIdx int, h uint64) {
	if len(idx.slots) == 0 {
		idx.grow(16)
	} else if (idx.count+1)*5 > len(idx.slots)*4 {
		idx.grow(len(idx.slots) << 1)
	}
	mask := idx.mask
	i := h & mask
	for idx.slots[i].idxPlus1 != 0 {
		i = (i + 1) & mask
	}
	idx.slots[i] = replayKeySlot{hash: h, idxPlus1: int32(entryIdx + 1)}
	idx.count++
}

// restoreTableBatcher buffers mutations replayed into restored.vdb up to
// MaxBatchDocuments / MaxBatchBytes before committing them in a single
// col.Update call. Same-key mutations within a batch coalesce in exact LSN
// order (last-write-wins, retaining explicit tombstones for keys that may
// already exist in earlier flushed batches) so ordering semantics are identical
// to per-entry Update commits while reducing fsync overhead by up to 1024x.
type restoreTableBatcher struct {
	col          *durable.Table
	maxDocs      int
	maxBytes     int
	maxKeyBytes  int
	maxDocBytes  int
	entries      []restorePendingMutation
	posByKey     replayKeyIndex
	keys         []byte
	vals         []byte
	logicalBytes int
	flushCount   int
}

func newRestoreTableBatcher(col *durable.Table) *restoreTableBatcher {
	return newRestoreTableBatcherWithLimits(col, col.MaxBatchDocuments(), col.MaxBatchBytes())
}

func newRestoreTableBatcherWithLimits(col *durable.Table, maxDocs, maxBytes int) *restoreTableBatcher {
	if maxDocs <= 0 || maxDocs > col.MaxBatchDocuments() {
		maxDocs = col.MaxBatchDocuments()
	}
	if maxBytes <= 0 || maxBytes > col.MaxBatchBytes() {
		maxBytes = col.MaxBatchBytes()
	}
	return &restoreTableBatcher{
		col:         col,
		maxDocs:     maxDocs,
		maxBytes:    maxBytes,
		maxKeyBytes: col.MaxKeyBytes(),
		maxDocBytes: col.MaxDocumentBytes(),
		entries:     make([]restorePendingMutation, 0, min(maxDocs, 256)),
		posByKey:    newReplayKeyIndex(min(maxDocs, 256)),
	}
}

func (b *restoreTableBatcher) add(key, val []byte, isDelete bool) error {
	if len(key) > b.maxKeyBytes {
		return durable.ErrKeyTooLarge
	}
	if !isDelete && len(val) > b.maxDocBytes {
		return durable.ErrDocumentTooLarge
	}
	newValLen := 0
	if !isDelete {
		newValLen = len(val)
	}

	h := hashReplayKey(key)
	if at, exists := b.posByKey.find(b.entries, b.keys, key, h); exists {
		oldValLen := b.entries[at].valLen
		newLogical := b.logicalBytes - oldValLen + newValLen
		newArena := len(b.keys) + len(b.vals) + newValLen
		if (newLogical > b.maxBytes || newArena > b.maxBytes) && len(b.entries) > 0 {
			if err := b.Flush(); err != nil {
				return err
			}
		} else {
			if isDelete {
				b.entries[at].valOff = 0
				b.entries[at].valLen = 0
				b.entries[at].isDelete = true
			} else {
				valOff := len(b.vals)
				b.vals = append(b.vals, val...)
				b.entries[at].valOff = valOff
				b.entries[at].valLen = len(val)
				b.entries[at].isDelete = false
			}
			b.logicalBytes = newLogical
			return nil
		}
	}

	addBytes := len(key) + newValLen
	newArena := len(b.keys) + len(b.vals) + addBytes
	if len(b.entries) > 0 && (len(b.entries) >= b.maxDocs || b.logicalBytes+addBytes > b.maxBytes || newArena > b.maxBytes) {
		if err := b.Flush(); err != nil {
			return err
		}
	}

	keyOff := len(b.keys)
	b.keys = append(b.keys, key...)
	var valOff int
	if !isDelete {
		valOff = len(b.vals)
		b.vals = append(b.vals, val...)
	}
	b.entries = append(b.entries, restorePendingMutation{
		keyOff:   keyOff,
		keyLen:   len(key),
		valOff:   valOff,
		valLen:   newValLen,
		isDelete: isDelete,
	})
	b.posByKey.put(len(b.entries)-1, h)
	b.logicalBytes += addBytes
	return nil
}

func decodeArchivedCommand(data []byte) ([]byte, replication.CommandView, bool) {
	payload := data
	cmd, err := replication.OpenCommand(payload)
	if err != nil {
		if _, stripped, splitErr := raftmodel.SplitEntryData(data); splitErr == nil {
			if strippedCmd, openErr := replication.OpenCommand(stripped); openErr == nil {
				payload = stripped
				cmd = strippedCmd
				err = nil
			}
		}
	}
	return payload, cmd, err == nil && cmd.Kind() == replication.CommandMutationBatch
}

func (b *restoreTableBatcher) ApplyEntry(entry ArchivedEntry) error {
	if len(entry.Data) == 0 {
		return nil
	}
	payload, cmd, isBatch := decodeArchivedCommand(entry.Data)
	if isBatch {
		if cmd.MutationCount() == 0 {
			return nil
		}
		relBatches := cmd.RelationBatches()
		for relBatches.Next() {
			muts := relBatches.Batch().Mutations()
			for muts.Next() {
				m := muts.Mutation()
				switch m.Kind {
				case replication.MutationPut,
					replication.MutationPutIfAbsent,
					replication.MutationPutAbsent,
					replication.MutationPutPresent,
					replication.MutationPutAbsentOrEqual,
					replication.MutationPutDigestEqual:
					if err := b.add(m.Key, m.Value, false); err != nil {
						return err
					}
				case replication.MutationDelete,
					replication.MutationDeleteDigestEqual:
					if err := b.add(m.Key, nil, true); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	// Non-mutation Raft command (or opaque archived command): preserve raw bytes under its entry key.
	return b.add(EntryKey(entry.Group, entry.Index), payload, false)
}

func (b *restoreTableBatcher) Flush() error {
	if len(b.entries) == 0 {
		return nil
	}
	if err := b.col.Update(func(batch *durable.WriteBatch) error {
		for _, e := range b.entries {
			k := b.keys[e.keyOff : e.keyOff+e.keyLen]
			if e.isDelete {
				if err := batch.Delete(k); err != nil {
					return err
				}
				continue
			}
			v := b.vals[e.valOff : e.valOff+e.valLen]
			if err := batch.Put(k, v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	b.entries = b.entries[:0]
	b.keys = b.keys[:0]
	b.vals = b.vals[:0]
	b.posByKey.reset()
	b.logicalBytes = 0
	b.flushCount++
	return nil
}
