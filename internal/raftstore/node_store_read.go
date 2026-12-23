package raftstore

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func (v *GroupView) Persist(batch raftmodel.PersistBatch) error {
	return v.store.PersistWave([]NodeReady{{GroupID: v.group, Batch: batch}})
}

func (v *GroupView) Term(index uint64) (uint64, error) {
	if term, found, err := v.cachedTerm(index); found {
		return term, err
	}
	if _, err := v.store.usableReadRCU(); err != nil {
		return 0, err
	}
	_, term, compacted, ok, lookupErr := v.store.engine.LookupExact(v.group, index)
	if lookupErr != nil {
		if readErr := v.store.coordinateReadError(); readErr != nil {
			return 0, readErr
		}
		return 0, lookupErr
	}
	if compacted {
		return 0, raft.ErrCompacted
	}
	if !ok {
		return 0, raft.ErrUnavailable
	}
	return term, nil
}
func (v *GroupView) FirstIndex() (uint64, error) {
	cut, err := v.logCoordinates()
	return cut.first, err
}

// ReadEntryInto authenticates and decrypts exactly the containing group batch.
// It does not decode or copy values from any other group or wave, and drops
// stateMu before disk I/O, AEAD decryption, and LZ4 decompression.
func (v *GroupView) ReadEntryInto(index uint64, ciphertext, plaintext []byte) (BorrowedEntry, error) {
	s := v.store
	if _, err := s.usableReadRCU(); err != nil {
		return BorrowedEntry{}, err
	}
	loc, readCipher, _, compacted, ok, lookupErr := s.engine.LookupAndRead(v.group, index, ciphertext)
	if lookupErr != nil {
		if readErr := s.coordinateReadError(); readErr != nil {
			return BorrowedEntry{}, readErr
		}
		if errors.Is(lookupErr, seglog.ErrBounds) && ok && !compacted && loc.Bytes > uint64(len(ciphertext)) {
			return BorrowedEntry{}, ErrBounds
		}
		return BorrowedEntry{}, lookupErr
	}
	if compacted {
		return BorrowedEntry{}, raft.ErrCompacted
	}
	if !ok {
		return BorrowedEntry{}, raft.ErrUnavailable
	}
	if loc.Index != index {
		// index equals the compacted checkpoint/truncate base, which retains
		// only its term for Term(base) and has no log entry payload.
		return BorrowedEntry{}, raft.ErrCompacted
	}
	if loc.Bytes == 0 {
		return BorrowedEntry{Index: loc.Index, Term: loc.Term, Type: loc.Type, Data: plaintext[:0]}, nil
	}
	if loc.Bytes < uint64(s.crypto.aead.Overhead()) || cap(plaintext) < int(loc.Bytes)-s.crypto.aead.Overhead() {
		return BorrowedEntry{}, ErrBounds
	}
	ws := s.getReadWorkspace()
	defer s.putReadWorkspace(ws)
	logID := s.engine.LogID()
	copy(ws.aad[:16], logID[:])
	copy(ws.aad[16:32], loc.BatchID[:])
	binary.LittleEndian.PutUint64(ws.aad[32:40], loc.ExtentID)
	nonceDigest := sha256.Sum256(ws.aad[:])
	ws.nonce = ws.cryptoWork.deriveObjectNonce("node-page", loc.ExtentID, nonceDigest)
	plain, err := s.crypto.aead.Open(plaintext[:0], ws.nonce[:], readCipher, ws.aad[:])
	if err != nil || loc.DataOffset > uint64(len(plain)) || loc.DataBytes > uint64(len(plain))-loc.DataOffset {
		return BorrowedEntry{}, ErrCorrupt
	}
	decoded, err := s.decodeExtentEntryInto(plain[loc.DataOffset:loc.DataOffset+loc.DataBytes], plaintext, ws)
	if err != nil {
		return BorrowedEntry{}, err
	}
	if readErr := s.coordinateReadError(); readErr != nil {
		return BorrowedEntry{}, readErr
	}
	return BorrowedEntry{Index: loc.Index, Term: loc.Term, Type: loc.Type, Data: decoded}, nil
}
func (v *GroupView) LastIndex() (uint64, error) {
	cut, err := v.logCoordinates()
	return cut.last, err
}

// LogBounds returns durable log bounds and live commit knowledge without
// waiting for unrelated disk writes. Commit-only hints are not a persisted floor.
func (v *GroupView) LogBounds() (last, commit uint64, err error) {
	cut, err := v.logCoordinates()
	return cut.last, max(cut.commit, cut.liveCommit), err
}

func (v *GroupView) InitialState() (*pb.HardState, *pb.ConfState, error) {
	s := v.store
	s.stateMu.RLock()
	if err := s.usableReadLocked(); err != nil {
		s.stateMu.RUnlock()
		return nil, nil, err
	}
	state, ok := s.engine.Metadata(v.group)
	if !ok {
		s.stateMu.RUnlock()
		return nil, nil, raft.ErrUnavailable
	}
	descriptor, ok := s.descriptorForLogKey(v.group)
	if !ok {
		s.stateMu.RUnlock()
		return nil, nil, ErrCorrupt
	}
	state = s.liveNodeMetadata(v.group, state)
	s.pinCheckpoint(v.group, state.Checkpoint.ID)
	s.stateMu.RUnlock()
	defer s.unpinCheckpoint(v.group, state.Checkpoint.ID)
	snapshot, err := s.loadCheckpointForMember(v.group, descriptor.MemberID, state.Checkpoint)
	if err != nil {
		return nil, nil, err
	}
	term, vote, commit := state.Hard.Term, state.Hard.Vote, state.Hard.Commit
	return &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}, cloneConfState(snapshot.GetMetadata().GetConfState()), nil
}

func (v *GroupView) Snapshot() (*pb.Snapshot, error) {
	s := v.store
	s.stateMu.RLock()
	if err := s.usableReadLocked(); err != nil {
		s.stateMu.RUnlock()
		return nil, err
	}
	cp, found, err := v.cachedCheckpoint()
	if err != nil {
		s.stateMu.RUnlock()
		return nil, err
	}
	if !found {
		state, ok := s.engine.Metadata(v.group)
		if !ok {
			s.stateMu.RUnlock()
			return nil, raft.ErrUnavailable
		}
		cp = state.Checkpoint
	}
	descriptor, ok := s.descriptorForLogKey(v.group)
	if !ok {
		s.stateMu.RUnlock()
		return nil, ErrCorrupt
	}
	s.pinCheckpoint(v.group, cp.ID)
	s.stateMu.RUnlock()
	defer s.unpinCheckpoint(v.group, cp.ID)
	return s.loadCheckpointForMember(v.group, descriptor.MemberID, cp)
}

// CheckpointIndex returns the durable checkpoint base index for this group
// without reading, decrypting, or unmarshaling the checkpoint file from disk.
func (v *GroupView) CheckpointIndex() (uint64, error) {
	if v == nil || v.store == nil {
		return 0, ErrInvalid
	}
	cp, found, err := v.cachedCheckpoint()
	if err != nil {
		return 0, err
	}
	if found {
		if cp.ID == ([16]byte{}) {
			return 0, nil
		}
		return cp.Index, nil
	}
	s := v.store
	snap, err := s.usableReadRCU()
	if err != nil {
		return 0, err
	}
	state, ok := s.engine.Metadata(v.group)
	if !ok {
		return 0, raft.ErrUnavailable
	}
	if _, validDesc := descriptorForLogKeySnap(snap, v.group); !validDesc {
		return 0, ErrCorrupt
	}
	if state.Checkpoint.ID == ([16]byte{}) {
		return 0, nil
	}
	return state.Checkpoint.Index, nil
}

func entriesInitialCap(count, maxSize uint64) int {
	if count == 0 {
		return 0
	}
	limit := maxSize / 64
	if limit < 16 {
		limit = 16
	}
	const maxPrealloc = 4096
	if limit > maxPrealloc {
		limit = maxPrealloc
	}
	if count < limit {
		return int(count)
	}
	return int(limit)
}

func (v *GroupView) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	if entries, found, err := v.cachedEntries(lo, hi, maxSize); found {
		return entries, err
	}
	s := v.store
	if _, err := s.usableReadRCU(); err != nil {
		return nil, err
	}
	state, ok := s.engine.Metadata(v.group)
	if !ok {
		return nil, raft.ErrUnavailable
	}
	first := state.FirstIndex
	if lo < first {
		return nil, raft.ErrCompacted
	}
	if hi < lo || hi > state.LastIndex+1 {
		return nil, raft.ErrUnavailable
	}
	if lo == hi {
		return []*pb.Entry{}, nil
	}
	ws := s.getReadWorkspace()
	defer s.putReadWorkspace(ws)

	totalRequested := hi - lo
	initCap := entriesInitialCap(totalRequested, maxSize)
	result := make([]*pb.Entry, 0, initCap)

	// Pack cold-decoded entry headers and payloads into contiguous chunks so
	// follower catch-up avoids per-entry heap allocations and speculative
	// over-allocation when maxSize cuts the batch short.
	var slabChunk []entrySlab
	slabPos := 0
	const maxSlabChunk = 128
	nextSlabChunk := min(initCap, 32)
	if nextSlabChunk < 1 {
		nextSlabChunk = 1
	}
	var payloadChunk []byte
	payloadPos := 0
	const maxPayloadChunk = 16 << 10
	nextPayloadChunk := 4 << 10
	if maxSize > 0 && maxSize < uint64(nextPayloadChunk) {
		nextPayloadChunk = int(maxSize)
	}

	var size uint64

	allocSlab := func() *entrySlab {
		if slabPos == len(slabChunk) {
			remaining := int(min(hi-lo-uint64(len(result)), uint64(maxSlabChunk)))
			chunkLen := nextSlabChunk
			if remaining > 0 && remaining < chunkLen {
				chunkLen = remaining
			}
			if maxSize < math.MaxUint64 && len(result) > 0 && maxSize >= size {
				avg := size / uint64(len(result))
				if avg < 16 {
					avg = 16
				}
				est := int(min((maxSize-size)/avg+2, uint64(maxSlabChunk)))
				if est < chunkLen {
					chunkLen = est
				}
			}
			if chunkLen < 1 {
				chunkLen = 1
			}
			slabChunk = make([]entrySlab, chunkLen)
			slabPos = 0
			if nextSlabChunk < maxSlabChunk {
				nextSlabChunk = min(nextSlabChunk*2, maxSlabChunk)
			}
		}
		slab := &slabChunk[slabPos]
		slabPos++
		return slab
	}

	allocPayload := func(n int) []byte {
		if n == 0 {
			return nil
		}
		if totalRequested == 1 || n > maxPayloadChunk/2 {
			return make([]byte, n)
		}
		if len(payloadChunk)-payloadPos < n {
			chunkLen := nextPayloadChunk
			if maxSize < math.MaxUint64 && maxSize > size {
				rem := maxSize - size
				if rem < uint64(chunkLen) {
					chunkLen = int(rem)
				}
			}
			if chunkLen < n {
				chunkLen = n
			}
			if chunkLen > maxPayloadChunk {
				chunkLen = maxPayloadChunk
			}
			payloadChunk = make([]byte, chunkLen)
			payloadPos = 0
			if nextPayloadChunk < maxPayloadChunk {
				nextPayloadChunk = min(nextPayloadChunk*2, maxPayloadChunk)
			}
		}
		buf := payloadChunk[payloadPos : payloadPos+n : payloadPos+n]
		payloadPos += n
		return buf
	}

	for index := lo; index < hi; {
		count, compacted, lookupErr := s.engine.LookupRangeInto(v.group, index, hi, ws.locsBuf[:], &ws.lease)
		if lookupErr != nil {
			ws.lease.Close()
			if readErr := s.coordinateReadError(); readErr != nil {
				return nil, readErr
			}
			return nil, lookupErr
		}
		if compacted {
			ws.lease.Close()
			return nil, raft.ErrCompacted
		}
		if count == 0 {
			ws.lease.Close()
			return nil, raft.ErrUnavailable
		}
		stopped := false
		for i := 0; i < count; i++ {
			loc := ws.locsBuf[i]
			wantIndex := index + uint64(i)
			if loc.Index != wantIndex {
				ws.lease.Close()
				return nil, raft.ErrCompacted
			}
			var codec byte = nodeExtentCodecRaw
			var origLen int
			var encoded []byte
			if loc.Bytes != 0 {
				if !ws.cacheValid || ws.cachedSegment != loc.SegmentID || ws.cachedOffset != loc.Offset || ws.cachedBatch != loc.BatchID || ws.cachedExtent != loc.ExtentID {
					if loc.Bytes > s.bounds.maxWaveBytes || loc.Bytes > uint64(math.MaxInt) {
						ws.lease.Close()
						return nil, ErrBounds
					}
					if uint64(cap(ws.cipherBuf)) < loc.Bytes {
						ws.cipherBuf = make([]byte, int(loc.Bytes))
					}
					var ciphertext []byte
					var readErr error
					if ws.lease.Valid() {
						ciphertext, readErr = ws.lease.Read(loc, ws.cipherBuf[:int(loc.Bytes)])
					} else {
						ciphertext, readErr = s.engine.ReadLocation(loc, ws.cipherBuf[:int(loc.Bytes)])
					}
					if readErr != nil {
						ws.lease.Close()
						if coordErr := s.coordinateReadError(); coordErr != nil {
							return nil, coordErr
						}
						return nil, readErr
					}
					if err := s.decryptExtentIntoWorkspace(ws, loc, ciphertext); err != nil {
						ws.lease.Close()
						return nil, err
					}
				}
				if loc.DataOffset > uint64(len(ws.plainBuf)) || loc.DataBytes > uint64(len(ws.plainBuf))-loc.DataOffset {
					ws.lease.Close()
					return nil, ErrCorrupt
				}
				var inspectErr error
				codec, origLen, encoded, inspectErr = s.inspectExtentEntry(ws.plainBuf[loc.DataOffset : loc.DataOffset+loc.DataBytes])
				if inspectErr != nil {
					ws.lease.Close()
					return nil, inspectErr
				}
			}
			entrySize := entryWireBytes(loc.Type, loc.Term, loc.Index, origLen)
			if len(result) > 0 && (size > math.MaxUint64-entrySize || size+entrySize > maxSize) {
				stopped = true
				break
			}
			var data []byte
			if origLen > 0 {
				data = allocPayload(origLen)
				if codec == nodeExtentCodecLZ4 {
					n, err := lz4.UncompressBlock(encoded, data)
					if err != nil || n != origLen {
						ws.lease.Close()
						return nil, ErrCorrupt
					}
				} else {
					copy(data, encoded)
				}
			}
			slab := allocSlab()
			slab.term = loc.Term
			slab.index = loc.Index
			slab.entryType = loc.Type
			slab.entry.Term = &slab.term
			slab.entry.Index = &slab.index
			slab.entry.Type = &slab.entryType
			slab.entry.Data = data
			size += entrySize
			result = append(result, &slab.entry)
		}
		ws.lease.Close()
		if stopped {
			break
		}
		index += uint64(count)
	}
	if readErr := s.coordinateReadError(); readErr != nil {
		return nil, readErr
	}
	return result, nil
}

func (s *NodeStore) inspectExtentEntry(entryBytes []byte) (codec byte, origLen int, payload []byte, err error) {
	if len(entryBytes) < len(nodeExtentMagic) ||
		entryBytes[0] != nodeExtentMagic[0] || entryBytes[1] != nodeExtentMagic[1] ||
		entryBytes[2] != nodeExtentMagic[2] || entryBytes[3] != nodeExtentMagic[3] {
		return nodeExtentCodecRaw, len(entryBytes), entryBytes, nil
	}
	if len(entryBytes) < nodeExtentHeaderRawBytes {
		return 0, 0, nil, ErrCorrupt
	}
	switch entryBytes[4] {
	case nodeExtentCodecRaw:
		raw := entryBytes[nodeExtentHeaderRawBytes:]
		return nodeExtentCodecRaw, len(raw), raw, nil
	case nodeExtentCodecLZ4:
		if len(entryBytes) < nodeExtentHeaderLZ4Bytes {
			return 0, 0, nil, ErrCorrupt
		}
		origLen64 := uint64(binary.LittleEndian.Uint32(entryBytes[5:9]))
		if origLen64 == 0 || origLen64 > s.bounds.maxWaveBytes || origLen64 > uint64(math.MaxInt) {
			return 0, 0, nil, ErrCorrupt
		}
		return nodeExtentCodecLZ4, int(origLen64), entryBytes[nodeExtentHeaderLZ4Bytes:], nil
	default:
		return 0, 0, nil, ErrCorrupt
	}
}

func (s *NodeStore) decryptExtentIntoWorkspace(ws *nodeReadWorkspace, loc seglog.EntryLocation, ciphertext []byte) error {
	if loc.Bytes > s.bounds.maxWaveBytes || loc.Bytes > uint64(math.MaxInt) {
		return ErrBounds
	}
	overhead := uint64(s.crypto.aead.Overhead())
	if loc.Bytes < overhead {
		return ErrCorrupt
	}
	plainBytes := loc.Bytes - overhead
	if uint64(cap(ws.plainBuf)) < plainBytes {
		ws.plainBuf = make([]byte, 0, int(plainBytes))
	}
	logID := s.engine.LogID()
	copy(ws.aad[:16], logID[:])
	copy(ws.aad[16:32], loc.BatchID[:])
	binary.LittleEndian.PutUint64(ws.aad[32:40], loc.ExtentID)
	nonceDigest := sha256.Sum256(ws.aad[:])
	ws.nonce = ws.cryptoWork.deriveObjectNonce("node-page", loc.ExtentID, nonceDigest)
	var err error
	ws.plainBuf, err = s.crypto.aead.Open(ws.plainBuf[:0], ws.nonce[:], ciphertext, ws.aad[:])
	if err != nil {
		ws.cacheValid = false
		return ErrCorrupt
	}
	ws.cachedSegment, ws.cachedOffset, ws.cachedBatch, ws.cachedExtent, ws.cacheValid = loc.SegmentID, loc.Offset, loc.BatchID, loc.ExtentID, true
	return nil
}

// loadExtentWithLease reads the ciphertext extent at loc using lease, releases
// lease immediately after disk I/O, and decrypts the extent into ws.plainBuf.
func (s *NodeStore) loadExtentWithLease(ws *nodeReadWorkspace, loc seglog.EntryLocation, lease seglog.ReadLease) error {
	if loc.Bytes > s.bounds.maxWaveBytes || loc.Bytes > uint64(math.MaxInt) {
		lease.Close()
		return ErrBounds
	}
	overhead := uint64(s.crypto.aead.Overhead())
	if loc.Bytes < overhead {
		lease.Close()
		return ErrCorrupt
	}
	if uint64(cap(ws.cipherBuf)) < loc.Bytes {
		ws.cipherBuf = make([]byte, int(loc.Bytes))
	}
	var ciphertext []byte
	var err error
	if lease.Valid() {
		ciphertext, err = lease.Read(loc, ws.cipherBuf[:int(loc.Bytes)])
		lease.Close()
	} else {
		lease.Close()
		if err = s.engine.PrepareSegment(loc.SegmentID); err != nil {
			return err
		}
		ciphertext, err = s.engine.ReadLocation(loc, ws.cipherBuf[:int(loc.Bytes)])
	}
	if err != nil {
		return err
	}
	return s.decryptExtentIntoWorkspace(ws, loc, ciphertext)
}

func (s *NodeStore) decodeExtentEntryInto(entryBytes []byte, dst []byte, ws *nodeReadWorkspace) ([]byte, error) {
	if len(entryBytes) < len(nodeExtentMagic) ||
		entryBytes[0] != nodeExtentMagic[0] || entryBytes[1] != nodeExtentMagic[1] ||
		entryBytes[2] != nodeExtentMagic[2] || entryBytes[3] != nodeExtentMagic[3] {
		return entryBytes, nil
	}
	if len(entryBytes) < nodeExtentHeaderRawBytes {
		return nil, ErrCorrupt
	}
	switch entryBytes[4] {
	case nodeExtentCodecRaw:
		return entryBytes[nodeExtentHeaderRawBytes:], nil
	case nodeExtentCodecLZ4:
		if len(entryBytes) < nodeExtentHeaderLZ4Bytes {
			return nil, ErrCorrupt
		}
		origLen := uint64(binary.LittleEndian.Uint32(entryBytes[5:9]))
		if origLen == 0 || origLen > s.bounds.maxWaveBytes || origLen > uint64(math.MaxInt) {
			return nil, ErrCorrupt
		}
		if uint64(cap(dst)) < origLen {
			return nil, ErrBounds
		}
		comp := entryBytes[nodeExtentHeaderLZ4Bytes:]
		if cap(ws.lz4Buf) < len(comp) {
			ws.lz4Buf = make([]byte, len(comp))
		}
		ws.lz4Buf = ws.lz4Buf[:len(comp)]
		copy(ws.lz4Buf, comp)
		out := dst[:int(origLen)]
		n, err := lz4.UncompressBlock(ws.lz4Buf, out)
		if err != nil || uint64(n) != origLen {
			return nil, ErrCorrupt
		}
		return out, nil
	default:
		return nil, ErrCorrupt
	}
}

func (s *NodeStore) decodeExtentEntryAlloc(entryBytes []byte) ([]byte, error) {
	if len(entryBytes) < len(nodeExtentMagic) ||
		entryBytes[0] != nodeExtentMagic[0] || entryBytes[1] != nodeExtentMagic[1] ||
		entryBytes[2] != nodeExtentMagic[2] || entryBytes[3] != nodeExtentMagic[3] {
		return append([]byte(nil), entryBytes...), nil
	}
	if len(entryBytes) < nodeExtentHeaderRawBytes {
		return nil, ErrCorrupt
	}
	switch entryBytes[4] {
	case nodeExtentCodecRaw:
		return append([]byte(nil), entryBytes[nodeExtentHeaderRawBytes:]...), nil
	case nodeExtentCodecLZ4:
		if len(entryBytes) < nodeExtentHeaderLZ4Bytes {
			return nil, ErrCorrupt
		}
		origLen := uint64(binary.LittleEndian.Uint32(entryBytes[5:9]))
		if origLen == 0 || origLen > s.bounds.maxWaveBytes || origLen > uint64(math.MaxInt) {
			return nil, ErrCorrupt
		}
		out := make([]byte, int(origLen))
		n, err := lz4.UncompressBlock(entryBytes[nodeExtentHeaderLZ4Bytes:], out)
		if err != nil || uint64(n) != origLen {
			return nil, ErrCorrupt
		}
		return out, nil
	default:
		return nil, ErrCorrupt
	}
}

func (s *NodeStore) readEntry(group uint64, loc seglog.EntryLocation) (*pb.Entry, error) {
	ws := s.getReadWorkspace()
	defer s.putReadWorkspace(ws)
	return s.readEntryWithWorkspace(ws, loc)
}

func (s *NodeStore) readEntryWithWorkspace(ws *nodeReadWorkspace, loc seglog.EntryLocation) (*pb.Entry, error) {
	if loc.Bytes == 0 {
		return newEntrySlab(loc.Term, loc.Index, loc.Type, nil), nil
	}
	if !ws.cacheValid || ws.cachedSegment != loc.SegmentID || ws.cachedOffset != loc.Offset || ws.cachedBatch != loc.BatchID || ws.cachedExtent != loc.ExtentID {
		if err := s.engine.PrepareSegment(loc.SegmentID); err != nil {
			return nil, err
		}
		if loc.Bytes > s.bounds.maxWaveBytes || loc.Bytes > uint64(math.MaxInt) {
			return nil, ErrBounds
		}
		overhead := uint64(s.crypto.aead.Overhead())
		if loc.Bytes < overhead {
			return nil, ErrCorrupt
		}
		plainBytes := loc.Bytes - overhead
		if uint64(cap(ws.cipherBuf)) < loc.Bytes {
			ws.cipherBuf = make([]byte, int(loc.Bytes))
		}
		if uint64(cap(ws.plainBuf)) < plainBytes {
			ws.plainBuf = make([]byte, 0, int(plainBytes))
		}
		ciphertext, err := s.engine.ReadLocation(loc, ws.cipherBuf[:int(loc.Bytes)])
		if err != nil {
			return nil, err
		}
		logID := s.engine.LogID()
		copy(ws.aad[:16], logID[:])
		copy(ws.aad[16:32], loc.BatchID[:])
		binary.LittleEndian.PutUint64(ws.aad[32:40], loc.ExtentID)
		nonceDigest := sha256.Sum256(ws.aad[:])
		ws.nonce = ws.cryptoWork.deriveObjectNonce("node-page", loc.ExtentID, nonceDigest)
		ws.plainBuf, err = s.crypto.aead.Open(ws.plainBuf[:0], ws.nonce[:], ciphertext, ws.aad[:])
		if err != nil {
			ws.cacheValid = false
			return nil, ErrCorrupt
		}
		ws.cachedSegment, ws.cachedOffset, ws.cachedBatch, ws.cachedExtent, ws.cacheValid = loc.SegmentID, loc.Offset, loc.BatchID, loc.ExtentID, true
	}
	if loc.DataOffset > uint64(len(ws.plainBuf)) || loc.DataBytes > uint64(len(ws.plainBuf))-loc.DataOffset {
		return nil, ErrCorrupt
	}
	data, err := s.decodeExtentEntryAlloc(ws.plainBuf[loc.DataOffset : loc.DataOffset+loc.DataBytes])
	if err != nil {
		return nil, err
	}
	return newEntrySlab(loc.Term, loc.Index, loc.Type, data), nil
}
