package raftstore

import (
	"math"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// The physical node owns one 8 MiB byte-packed circular payload ring,
	// independent of group count. Entries up to 64 KiB are packed contiguously;
	// larger entries and ring misses fall back to the authenticated log path.
	nodeEntryCacheArenaBytes      = 8 << 20
	nodeEntryCacheMaxPayloadBytes = 64 << 10
)

func ringOffset(cursor, arenaLen uint64) uint64 {
	if arenaLen&(arenaLen-1) == 0 {
		return cursor & (arenaLen - 1)
	}
	return cursor % arenaLen
}

// cacheEntryPayloadLocked stages a private copy into the byte-packed circular
// ring while coordinateMu is held. The monotonic logical cursor stored in
// payloadGeneration (start+1) encodes both physical offset and wrap generation
// without any per-slot metadata array. Staged references are not attached to a
// serving cut until sync and namespace proof succeed. Evicting an older entry
// early causes only a clean storage fallback.
func (s *NodeStore) cacheEntryPayloadLocked(entry *nodeTermCoordinate, data []byte) {
	arenaLen := uint64(len(s.entryCacheArena))
	n := uint64(len(data))
	if arenaLen == 0 || n > nodeEntryCacheMaxPayloadBytes || n > arenaLen {
		return
	}
	ringOff := ringOffset(s.entryCacheWriteCursor, arenaLen)
	skip := uint64(0)
	if n != 0 && ringOff+n > arenaLen {
		// Keep every cached payload contiguous in the ring so reads copy in
		// one slice operation.
		skip = arenaLen - ringOff
	}
	if s.entryCacheWriteCursor > math.MaxUint64-skip-n-1 {
		return
	}
	start := s.entryCacheWriteCursor + skip
	if n != 0 {
		copy(s.entryCacheArena[ringOffset(start, arenaLen):], data)
	}
	s.entryCacheWriteCursor = start + n
	entry.payloadGeneration = start + 1
	entry.payloadBytes = uint32(n)
}

func (s *NodeStore) cachedEntryValidLocked(entry nodeTermCoordinate) bool {
	arenaLen := uint64(len(s.entryCacheArena))
	if arenaLen == 0 || entry.payloadGeneration == 0 {
		return false
	}
	pos := entry.payloadGeneration - 1
	n := uint64(entry.payloadBytes)
	if pos > s.entryCacheWriteCursor {
		return false
	}
	age := s.entryCacheWriteCursor - pos
	if age > arenaLen || n > age {
		return false
	}
	if n != 0 && ringOffset(pos, arenaLen)+n > arenaLen {
		return false
	}
	return true
}

func entryWireBytes(kind pb.EntryType, term, index uint64, dataLen int) uint64 {
	// The storage projection always materializes Type, Term and Index; data is
	// omitted only when empty, matching readEntry's protobuf representation.
	size := 3 + protowire.SizeVarint(uint64(kind)) + protowire.SizeVarint(term) + protowire.SizeVarint(index)
	if dataLen != 0 {
		size += 1 + protowire.SizeVarint(uint64(dataLen)) + dataLen
	}
	return uint64(size)
}

func cachedEntryWireBytes(entry nodeTermCoordinate) uint64 {
	return entryWireBytes(entry.kind, entry.term, entry.index, int(entry.payloadBytes))
}

func (v *GroupView) cachedEntries(lo, hi, maxSize uint64) ([]*pb.Entry, bool, error) {
	s := v.store
	if err := s.coordinateReadError(); err != nil {
		return nil, true, err
	}
	s.coordinateMu.RLock()
	defer s.coordinateMu.RUnlock()
	cut, found := s.coordinates[v.group]
	if !found {
		return nil, false, nil
	}
	if lo < cut.first {
		return nil, true, raft.ErrCompacted
	}
	if hi < lo || hi > cut.last+1 {
		return nil, true, raft.ErrUnavailable
	}
	arenaLen := uint64(len(s.entryCacheArena))
	count := 0
	size := uint64(0)
	totalPayload := 0
	for index := lo; index < hi; index++ {
		entry := cut.terms[index%nodeRecentTerms]
		if entry.index != index || !s.cachedEntryValidLocked(entry) {
			return nil, false, nil
		}
		bytes := cachedEntryWireBytes(entry)
		if count > 0 && (size > math.MaxUint64-bytes || size+bytes > maxSize) {
			break
		}
		size += bytes
		totalPayload += int(entry.payloadBytes)
		count++
	}
	// No allocation until the whole selected prefix is proven resident. Payloads
	// and scalar pointers are detached into contiguous slabs before releasing
	// the publication lock.
	if count == 0 {
		return []*pb.Entry{}, true, nil
	}
	var (
		payloadArena []byte
		slabs        []entrySlab
		result       []*pb.Entry
	)
	switch {
	case count == 1:
		if totalPayload > 0 && totalPayload <= 64 {
			var batch struct {
				ptrs  [1]*pb.Entry
				slabs [1]entrySlab
				data  [64]byte
			}
			result = batch.ptrs[:1:1]
			slabs = batch.slabs[:1]
			payloadArena = batch.data[:totalPayload]
		} else {
			var batch struct {
				ptrs  [1]*pb.Entry
				slabs [1]entrySlab
			}
			result = batch.ptrs[:1:1]
			slabs = batch.slabs[:1]
		}
	case count <= 4:
		var batch struct {
			ptrs  [4]*pb.Entry
			slabs [4]entrySlab
		}
		result = batch.ptrs[:count:count]
		slabs = batch.slabs[:count]
	case count <= 8:
		var batch struct {
			ptrs  [8]*pb.Entry
			slabs [8]entrySlab
		}
		result = batch.ptrs[:count:count]
		slabs = batch.slabs[:count]
	default:
		slabs = make([]entrySlab, count)
		result = make([]*pb.Entry, count)
	}
	if payloadArena == nil && totalPayload > 0 {
		payloadArena = make([]byte, totalPayload)
	}
	off := 0
	for i := 0; i < count; i++ {
		cached := cut.terms[(lo+uint64(i))%nodeRecentTerms]
		entry := slabs[i].bind(cached.term, cached.index, cached.kind)
		if cached.payloadBytes > 0 {
			offset := ringOffset(cached.payloadGeneration-1, arenaLen)
			payload := s.entryCacheArena[offset : offset+uint64(cached.payloadBytes)]
			entry.Data = copyEntryPayload(payloadArena, &off, payload)
		}
		result[i] = entry
	}
	return result, true, nil
}

// stageEntryPayloadsLocked requires the device mutex. Encryption is complete,
// but the plaintext arena will be reused by seglog for framing. Preserve only
// eligible payloads now; publishCoordinatesLocked exposes them after durability.
func (s *NodeStore) stageEntryPayloadsLocked(count int) {
	if s.coordinates == nil {
		return
	}
	s.coordinateMu.Lock()
	defer s.coordinateMu.Unlock()
	offset := uint64(0)
	for batchIndex := 0; batchIndex < count; batchIndex++ {
		clear(s.pendingEntryPayloads[batchIndex][:])
		batch := &s.waveBatches[batchIndex]
		_, warmed := s.coordinates[batch.GroupID]
		for index, entry := range batch.Entries {
			if warmed && index >= len(batch.Entries)-nodeRecentTerms && offset <= uint64(len(s.plainArena)) && entry.DataBytes <= uint64(len(s.plainArena))-offset {
				prepared := nodeTermCoordinate{index: entry.Index, term: entry.Term, kind: entry.Type}
				s.cacheEntryPayloadLocked(&prepared, s.plainArena[offset:offset+entry.DataBytes])
				s.pendingEntryPayloads[batchIndex][entry.Index%nodeRecentTerms] = prepared
			}
			offset += entry.DataBytes
		}
	}
}
