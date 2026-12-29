package pitr

import (
	"github.com/thesyncim/vibedb/internal/bytemap"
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
	posByKey     *bytemap.Table[int32]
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
		posByKey:    bytemap.NewTable[int32](min(maxDocs, 256)),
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

	if at, exists := b.posByKey.Get(key); exists {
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
	b.posByKey.Put(key, int32(len(b.entries)-1))
	b.logicalBytes += addBytes
	return nil
}

func unwrapCommandPayload(data []byte) (raftmodel.EntryStamp, []byte, replication.CommandView, bool) {
	if cmd, err := replication.OpenCommand(data); err == nil {
		return raftmodel.EntryStamp{}, data, cmd, true
	}
	if stamp, stripped, err := raftmodel.SplitEntryData(data); err == nil {
		if cmd, err := replication.OpenCommand(stripped); err == nil {
			return stamp, stripped, cmd, true
		}
	}
	return raftmodel.EntryStamp{}, data, replication.CommandView{}, false
}

func (b *restoreTableBatcher) ApplyEntry(entry ArchivedEntry) error {
	if len(entry.Data) == 0 {
		return nil
	}
	_, payload, cmd, ok := unwrapCommandPayload(entry.Data)
	if ok && cmd.Kind() == replication.CommandMutationBatch {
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
	b.posByKey.Reset()
	b.logicalBytes = 0
	b.flushCount++
	return nil
}
