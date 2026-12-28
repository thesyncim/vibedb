package seglog

import (
	"math/bits"

	pb "go.etcd.io/raft/v3/raftpb"
)

func (e *Engine) prepareWave(w Wave, validateState bool) ([]byte, [32]byte, []segmentEvent, error) {
	return e.prepareWaveWithGroups(w, validateState, nil)
}

func (e *Engine) prepareWaveWithGroups(w Wave, validateState bool, cached *batchGroupCache) ([]byte, [32]byte, []segmentEvent, error) {
	e.frameBuf = e.frameBuf[:0]
	encodedBytes, eventCount, err := waveSize(w)
	if err != nil {
		return nil, [32]byte{}, nil, err
	}
	if validateState && (e.log == nil || e.activeBuild == nil) {
		return nil, [32]byte{}, nil, errBoundsNoReservation
	}
	if encodedBytes > cap(e.frameBuf) || eventCount > cap(e.eventScratch) || validateState && eventCount > cap(e.log.events) {
		return nil, [32]byte{}, nil, errBoundsScratch
	}
	if validateState {
		missing := 0
		for i := range w.Batches {
			group := cached.at(e.groups, w.Batches[i].GroupID, i)
			if group == nil || group.buildSegmentID != e.log.state.ActiveID {
				missing++
			}
		}
		if missing > cap(e.activeBuild.groups) {
			return nil, [32]byte{}, nil, errBoundsBuildGroups
		}
	}
	e.frameBuf = e.frameBuf[:72]
	clear(e.frameBuf)
	e.eventScratch = e.eventScratch[:0]
	hasBlobEvents := false
	previousGroup := uint64(0)
	e.frameBuf = appendUvarint(e.frameBuf, uint64(len(w.Batches)))
	for batchIndex := range w.Batches {
		batch := &w.Batches[batchIndex]
		if batch.GroupID == 0 || batch.GroupID == engineWaveGroup || batch.GroupID <= previousGroup {
			return nil, [32]byte{}, nil, ErrRaftState
		}
		group := cached.at(e.groups, batch.GroupID, batchIndex)
		if validateState && group == nil {
			return nil, [32]byte{}, nil, errBoundsUnknownGroup
		}
		flags := batchFlags(batch)
		if validateState {
			var err error
			flags, err = validateBatch(group, batch)
			if err != nil {
				return nil, [32]byte{}, nil, err
			}
		}
		needed := len(batch.Entries) + 1 // generic latest-wave ref for this group
		if batch.ReplaceFrom != 0 {
			needed++
		}
		if batch.TruncateIndex != 0 {
			needed++
		}
		if batch.Checkpoint != nil {
			needed++
		}
		if batch.Hard != nil {
			needed++
		}
		if flags&batchIdentity != 0 {
			needed++
		}
		if flags&batchBegin != 0 {
			needed++
		}
		if len(e.eventScratch)+needed+1 > cap(e.eventScratch) || validateState && len(batch.Entries) > group.entryLimit {
			return nil, [32]byte{}, nil, errBoundsGroupEntries
		}
		e.frameBuf = appendUvarint(e.frameBuf, batch.GroupID-previousGroup)
		e.frameBuf = append(e.frameBuf, flags)
		if validateState {
			e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventWaveRef, GroupID: batch.GroupID, Index: e.sequence + 1, Reference: w.ID})
		}
		if flags&batchIdentity != 0 {
			e.frameBuf = appendUvarint(e.frameBuf, batch.NodeIncarnation)
			span := canonicalReadySpan(batch.ReadySpan)
			if span > 1 {
				// ReadyID was historically the first field after the
				// incarnation and is always nonzero. Reserve its zero value as
				// an unambiguous marker for the extended identity grammar:
				// zero, version, span, final ReadyID, digest.
				e.frameBuf = appendUvarint(e.frameBuf, 0)
				e.frameBuf = appendUvarint(e.frameBuf, readySpanVersion)
				e.frameBuf = appendUvarint(e.frameBuf, span)
				e.frameBuf = appendUvarint(e.frameBuf, batch.ReadyID)
			} else {
				e.frameBuf = appendUvarint(e.frameBuf, batch.ReadyID)
			}
			e.frameBuf = append(e.frameBuf, batch.ReadyDigest[:]...)
			if validateState {
				e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventReadyState, GroupID: batch.GroupID, Incarnation: batch.NodeIncarnation, ReadyID: batch.ReadyID, ReadySpan: span, ReadyDigest: batch.ReadyDigest, Reference: w.ID})
			}
		}
		if flags&batchBegin != 0 {
			e.frameBuf = appendUvarint(e.frameBuf, batch.BeginIncarnation)
			if validateState {
				e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventIncarnation, GroupID: batch.GroupID, Incarnation: batch.BeginIncarnation})
			}
		}
		if batch.ReplaceFrom != 0 {
			e.frameBuf = appendUvarint(e.frameBuf, batch.ReplaceFrom)
			if validateState {
				predecessor, termErr := predecessorTerm(group, batch.ReplaceFrom)
				if termErr != nil {
					return nil, [32]byte{}, nil, termErr
				}
				e.eventScratch = append(e.eventScratch, segmentEvent{Kind: RecordTruncateSuffix, GroupID: batch.GroupID, Index: batch.ReplaceFrom, Term: predecessor})
			}
		}
		if batch.TruncateIndex != 0 {
			e.frameBuf = appendUvarint(e.frameBuf, batch.TruncateIndex)
			e.frameBuf = appendUvarint(e.frameBuf, batch.TruncateTerm)
		}
		if batch.Checkpoint != nil {
			e.frameBuf = append(e.frameBuf, batch.Checkpoint.ID[:]...)
			e.frameBuf = appendUvarint(e.frameBuf, batch.Checkpoint.Index)
			e.frameBuf = appendUvarint(e.frameBuf, batch.Checkpoint.Term)
		}
		if batch.Hard != nil {
			e.frameBuf = appendUvarint(e.frameBuf, batch.Hard.Term)
			e.frameBuf = appendUvarint(e.frameBuf, batch.Hard.Vote)
			e.frameBuf = appendUvarint(e.frameBuf, batch.Hard.Commit)
		}
		e.frameBuf = appendUvarint(e.frameBuf, uint64(len(batch.Entries)))
		for _, entry := range batch.Entries {
			if flags&batchBlob != 0 && (entry.ExtentOffset > uint64(len(w.Blob)) || entry.ExtentBytes > uint64(len(w.Blob))-entry.ExtentOffset) {
				return nil, [32]byte{}, nil, errBoundsBlobExtent
			}
			e.frameBuf = appendUvarint(e.frameBuf, entry.Index)
			e.frameBuf = appendUvarint(e.frameBuf, entry.Term)
			if flags&batchTypes != 0 {
				e.frameBuf = appendUvarint(e.frameBuf, uint64(entry.Type))
			}
			if flags&batchBlob != 0 {
				e.frameBuf = appendUvarint(e.frameBuf, entry.ExtentID)
				e.frameBuf = appendUvarint(e.frameBuf, entry.ExtentOffset)
				e.frameBuf = appendUvarint(e.frameBuf, entry.ExtentBytes)
				e.frameBuf = appendUvarint(e.frameBuf, entry.DataOffset)
				e.frameBuf = appendUvarint(e.frameBuf, entry.DataBytes)
			} else {
				e.frameBuf = appendUvarint(e.frameBuf, uint64(len(entry.Data)))
			}
			dataOffset := uint64(len(e.frameBuf))
			if flags&batchBlob == 0 {
				e.frameBuf = append(e.frameBuf, entry.Data...)
			}
			if len(e.frameBuf) > cap(e.frameBuf) {
				return nil, [32]byte{}, nil, errBoundsFrameGrowth
			}
			if validateState && flags&batchBlob == 0 {
				e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventKindForType(entry.Type), GroupID: batch.GroupID, Index: entry.Index, Term: entry.Term, Offset: dataOffset, Bytes: uint64(len(entry.Data))})
			}
		}
		if validateState && flags&batchBlob != 0 {
			hasBlobEvents = true
			for _, entry := range batch.Entries {
				e.eventScratch = append(e.eventScratch, segmentEvent{Kind: blobEventKind(entry.Type), GroupID: batch.GroupID, Index: entry.Index, Term: entry.Term, Offset: entry.ExtentOffset, Bytes: entry.ExtentBytes, DataOffset: entry.DataOffset, DataBytes: entry.DataBytes, ReadyID: entry.ExtentID, Reference: w.ID})
			}
		}
		if validateState && batch.TruncateIndex != 0 {
			e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventPrefix, GroupID: batch.GroupID, Index: batch.TruncateIndex, Term: batch.TruncateTerm})
		}
		if validateState && batch.Checkpoint != nil {
			e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventCheckpoint, GroupID: batch.GroupID, Index: batch.Checkpoint.Index, Term: batch.Checkpoint.Term, Reference: batch.Checkpoint.ID})
		}
		if validateState && batch.Hard != nil {
			e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventHardState, GroupID: batch.GroupID, Term: batch.Hard.Term, Vote: batch.Hard.Vote, Commit: batch.Hard.Commit})
		}
		previousGroup = batch.GroupID
	}
	e.frameBuf = appendUvarint(e.frameBuf, uint64(len(w.Blob)))
	blobOffset := uint64(len(e.frameBuf))
	e.frameBuf = append(e.frameBuf, w.Blob...)
	if len(e.frameBuf) > maxRecordBytes || len(e.frameBuf) > cap(e.frameBuf) {
		return nil, [32]byte{}, nil, errBoundsRecordBytes
	}
	digest := e.waveDigest(e.frameBuf[72:], e.sequence+1, w.ID)
	copy(e.frameBuf[40:72], digest[:])
	if validateState {
		if hasBlobEvents {
			for i := range e.eventScratch {
				switch {
				case isBlobEvent(e.eventScratch[i].Kind):
					e.eventScratch[i].Offset += blobOffset
				case e.eventScratch[i].Kind == eventWaveRef:
					e.eventScratch[i].Digest = digest
				}
			}
		} else {
			for i := range e.eventScratch {
				if e.eventScratch[i].Kind == eventWaveRef {
					e.eventScratch[i].Digest = digest
				}
			}
		}
		e.eventScratch = append(e.eventScratch, segmentEvent{Kind: eventWave, GroupID: engineWaveGroup, Index: e.sequence + 1, Reference: w.ID, Digest: digest})
	}
	return e.frameBuf, digest, e.eventScratch, nil
}

// waveSize is deliberately run before the encoder mutates its reusable slices.
// Insufficient reservations therefore fail without a hidden growth allocation.
func waveSize(w Wave) (int, int, error) {
	if err := validateWaveExtents(w.Batches, uint64(len(w.Blob))); err != nil {
		return 0, 0, err
	}
	bytes, events := 72+uvarintBytes(uint64(len(w.Batches))), 1+len(w.Batches)
	previousGroup := uint64(0)
	for i := range w.Batches {
		b := &w.Batches[i]
		if b.GroupID <= previousGroup {
			return 0, 0, ErrRaftState
		}
		span, spanErr := checkedReadySpan(b.ReadySpan)
		if spanErr != nil {
			return 0, 0, spanErr
		}
		flags := batchFlags(b)
		if span > 1 && flags&batchIdentity == 0 {
			return 0, 0, ErrRaftState
		}
		bytes += uvarintBytes(b.GroupID-previousGroup) + 1 + uvarintBytes(uint64(len(b.Entries)))
		if b.ReplaceFrom != 0 {
			bytes += uvarintBytes(b.ReplaceFrom)
			events++
		}
		if b.TruncateIndex != 0 {
			bytes += uvarintBytes(b.TruncateIndex) + uvarintBytes(b.TruncateTerm)
			events++
		}
		if b.Checkpoint != nil {
			bytes += 16 + uvarintBytes(b.Checkpoint.Index) + uvarintBytes(b.Checkpoint.Term)
			events++
		}
		if b.Hard != nil {
			bytes += uvarintBytes(b.Hard.Term) + uvarintBytes(b.Hard.Vote) + uvarintBytes(b.Hard.Commit)
			events++
		}
		if flags&batchIdentity != 0 {
			bytes += uvarintBytes(b.NodeIncarnation) + 16
			if span > 1 {
				bytes += uvarintBytes(0) + uvarintBytes(readySpanVersion) + uvarintBytes(span) + uvarintBytes(b.ReadyID)
			} else {
				bytes += uvarintBytes(b.ReadyID)
			}
			events++
		}
		if flags&batchBegin != 0 {
			bytes += uvarintBytes(b.BeginIncarnation)
			events++
		}
		hasTypes := flags&batchTypes != 0
		hasBlob := flags&batchBlob != 0
		for j := range b.Entries {
			entry := &b.Entries[j]
			if len(entry.Data) > maxRecordBytes || bytes > maxRecordBytes-len(entry.Data) {
				return 0, 0, errBoundsRecordBytes
			}
			bytes += uvarintBytes(entry.Index) + uvarintBytes(entry.Term)
			if hasBlob {
				bytes += uvarintBytes(entry.ExtentID) + uvarintBytes(entry.ExtentOffset) + uvarintBytes(entry.ExtentBytes) + uvarintBytes(entry.DataOffset) + uvarintBytes(entry.DataBytes)
			} else {
				bytes += uvarintBytes(uint64(len(entry.Data))) + len(entry.Data)
			}
			if hasTypes {
				bytes += uvarintBytes(uint64(entry.Type))
			}
			events++
		}
		previousGroup = b.GroupID
	}
	if len(w.Blob) > maxRecordBytes || bytes > maxRecordBytes-len(w.Blob) {
		return 0, 0, errBoundsRecordBytes
	}
	bytes += uvarintBytes(uint64(len(w.Blob))) + len(w.Blob)
	if bytes > maxRecordBytes {
		return 0, 0, errBoundsRecordBytes
	}
	return bytes, events, nil
}

// validateWaveExtents makes the shared blob a canonical sequence of disjoint
// authenticated extents. Entries may share an extent, but cannot disagree on
// its identity/geometry or overlap slices within it.
func validateWaveExtents(batches []ReadyBatch, blobBytes uint64) error {
	var previousOffset, previousBytes, previousID, previousDataEnd uint64
	haveExtent := false
	for i := range batches {
		for j := range batches[i].Entries {
			entry := batches[i].Entries[j]
			if entry.ExtentBytes == 0 {
				if entry.ExtentID != 0 || entry.ExtentOffset != 0 || entry.DataOffset != 0 || entry.DataBytes != 0 {
					return ErrRaftState
				}
				continue
			}
			if entry.ExtentID == 0 || entry.ExtentBytes < 16 || entry.ExtentOffset > blobBytes || entry.ExtentBytes > blobBytes-entry.ExtentOffset || entry.DataOffset > entry.ExtentBytes-16 || entry.DataBytes > entry.ExtentBytes-16-entry.DataOffset {
				return ErrRaftState
			}
			if haveExtent && entry.ExtentOffset == previousOffset {
				if entry.ExtentID != previousID || entry.ExtentBytes != previousBytes || entry.DataOffset != previousDataEnd {
					return ErrRaftState
				}
			} else {
				if !haveExtent {
					if entry.ExtentOffset != 0 || entry.ExtentID != 1 {
						return ErrRaftState
					}
				} else if previousDataEnd != previousBytes-16 || entry.ExtentOffset != previousOffset+previousBytes || entry.ExtentID != previousID+1 {
					return ErrRaftState
				}
				previousOffset, previousBytes, previousID, previousDataEnd, haveExtent = entry.ExtentOffset, entry.ExtentBytes, entry.ExtentID, 0, true
				if entry.DataOffset != 0 {
					return ErrRaftState
				}
			}
			previousDataEnd = entry.DataOffset + entry.DataBytes
		}
	}
	if haveExtent != (blobBytes != 0) {
		return ErrRaftState
	}
	if haveExtent && (previousDataEnd != previousBytes-16 || previousOffset+previousBytes != blobBytes) {
		return ErrRaftState
	}
	return nil
}

func uvarintBytes(value uint64) int {
	if value < 0x80 {
		return 1
	}
	return (bits.Len64(value) + 6) / 7
}

const (
	batchReplace    = 1 << 0
	batchPrefix     = 1 << 1
	batchCheckpoint = 1 << 2
	batchHard       = 1 << 3
	batchTypes      = 1 << 4
	batchIdentity   = 1 << 5
	batchBlob       = 1 << 6
	batchBegin      = 1 << 7
)

func batchFlags(b *ReadyBatch) byte {
	var flags byte
	if b.ReplaceFrom != 0 {
		flags |= batchReplace
	}
	if b.TruncateIndex != 0 {
		flags |= batchPrefix
	}
	if b.Checkpoint != nil {
		flags |= batchCheckpoint
	}
	if b.Hard != nil {
		flags |= batchHard
	}
	if b.NodeIncarnation != 0 || b.ReadyID != 0 || b.ReadyDigest != ([16]byte{}) {
		flags |= batchIdentity
	}
	if b.BeginIncarnation != 0 {
		flags |= batchBegin
	}
	for i := range b.Entries {
		if b.Entries[i].ExtentBytes != 0 {
			flags |= batchBlob
		}
		if b.Entries[i].Type != pb.EntryNormal {
			flags |= batchTypes
			break
		}
	}
	return flags
}

func validEntryType(kind pb.EntryType) bool {
	return kind == pb.EntryNormal || kind == pb.EntryConfChange || kind == pb.EntryConfChangeV2
}

func eventKindForType(kind pb.EntryType) uint16 {
	switch kind {
	case pb.EntryConfChange:
		return eventWaveEntryConf
	case pb.EntryConfChangeV2:
		return eventWaveEntryConfV2
	default:
		return eventWaveEntry
	}
}

func typeForEventKind(kind uint16) (pb.EntryType, bool) {
	switch kind {
	case eventWaveEntry:
		return pb.EntryNormal, true
	case eventWaveEntryConf:
		return pb.EntryConfChange, true
	case eventWaveEntryConfV2:
		return pb.EntryConfChangeV2, true
	case eventBlobEntry:
		return pb.EntryNormal, true
	case eventBlobEntryConf:
		return pb.EntryConfChange, true
	case eventBlobEntryConfV2:
		return pb.EntryConfChangeV2, true
	default:
		return 0, false
	}
}

func blobEventKind(kind pb.EntryType) uint16 {
	switch kind {
	case pb.EntryConfChange:
		return eventBlobEntryConf
	case pb.EntryConfChangeV2:
		return eventBlobEntryConfV2
	default:
		return eventBlobEntry
	}
}

func isBlobEvent(kind uint16) bool { return kind >= eventBlobEntry && kind <= eventBlobEntryConfV2 }
