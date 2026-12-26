package seglog

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"slices"

	pb "go.etcd.io/raft/v3/raftpb"
)

// PersistWave makes a caller-sorted, multi-group Ready wave durable with one
// append and one data-sync. The frame is the acknowledgement boundary: its
// checksum and canonical payload digest cover every batch, so recovery applies
// all batches or none. A sync error poisons this handle because the complete
// frame may nevertheless be durable; OpenEngine recovers it, after which an
// exact WaveID+payload retry is a no-op. Reusing the ID for other bytes is fatal.
//
// Callers must reserve buffers, group entry capacity, and WaveID map capacity
// before entering the steady path. They must also supply collision-resistant
// nonzero WaveIDs and strictly increasing GroupIDs within each wave. Success is
// the fence before dependent messages or Ready completion may be published.
func (e *Engine) PersistWave(w Wave) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()

	e.metaMu.Lock()
	if err := e.log.usable(); err != nil {
		e.metaMu.Unlock()
		return err
	}
	if e.closing {
		e.metaMu.Unlock()
		return os.ErrClosed
	}
	if w.ID == (WaveID{}) || len(w.Batches) == 0 {
		e.metaMu.Unlock()
		return errBoundsEmptyWave
	}
	if previous, ok := e.waves[w.ID]; ok {
		encoded, _, _, err := e.prepareWave(w, false)
		if err != nil {
			err = e.log.poison(ErrWaveConflict)
			e.metaMu.Unlock()
			return err
		}
		digest := e.waveDigest(encoded[72:], previous.sequence, w.ID)
		if previous.digest == digest {
			e.metaMu.Unlock()
			return nil
		}
		err = e.log.poison(ErrWaveConflict)
		e.metaMu.Unlock()
		return err
	}
	var batchGroups batchGroupCache
	var batchGroupsPtr *batchGroupCache
	if len(w.Batches) <= len(batchGroups.groups) {
		batchGroups.count = len(w.Batches)
		for i := range w.Batches {
			batchGroups.groups[i] = e.groups[w.Batches[i].GroupID]
		}
		batchGroupsPtr = &batchGroups
	}
	if e.waveLimit == 0 || len(e.waves)-e.reclaimedWaveStatesWithGroups(w.Batches, batchGroupsPtr)+1 > e.waveLimit {
		e.metaMu.Unlock()
		return errBoundsWaveIDs
	}
	frame, _, events, err := e.prepareWaveWithGroups(w, true, batchGroupsPtr)
	if err != nil {
		e.metaMu.Unlock()
		return err
	}
	entriesFit := e.ensureWaveEntryCapacity(w)
	if !entriesFit || !e.waveFitsActiveWithGroups(w, len(frame), len(events), batchGroupsPtr) {
		if e.log.activeOffset == segmentHeaderBytes {
			if e.sealPending {
				e.metaMu.Unlock()
				return ErrBackpressure
			}
			e.metaMu.Unlock()
			return errBoundsWaveTooLarge
		}
		e.metaMu.Unlock()
		e.metadataMu.Lock()
		e.metaMu.Lock()
		if err = e.log.usable(); err != nil {
			e.metaMu.Unlock()
			e.metadataMu.Unlock()
			return err
		}
		if e.closing {
			e.metaMu.Unlock()
			e.metadataMu.Unlock()
			return os.ErrClosed
		}
		err = e.rotateLocked(nil)
		e.metadataMu.Unlock()
		if err != nil {
			e.metaMu.Unlock()
			return err
		}
		if !e.ensureWaveEntryCapacity(w) || !e.waveFitsActiveWithGroups(w, len(frame), len(events), batchGroupsPtr) {
			// Frozen locations remain in the group indexes until the asynchronous
			// seal publishes its compact routes. The device sequencer waits on the
			// seal and retries the exact WaveID; no accepted Ready is discarded.
			e.metaMu.Unlock()
			return ErrBackpressure
		}
	}
	for i := range w.Batches {
		g := batchGroupsPtr.at(e.groups, w.Batches[i].GroupID, i)
		if !e.activeBuild.touch(g, e.log.state.ActiveID) {
			e.metaMu.Unlock()
			return errBoundsBuildTouch
		}
	}
	offset := e.log.activeOffset
	sequence := e.sequence + 1
	activeFile := e.log.active
	activeHash := e.log.activeHash
	writeAt := e.writeAt
	syncData := e.syncData
	sealWaveHeader(frame, sequence, w.ID)
	e.metaMu.Unlock()

	n, err := writeAt(activeFile, frame, int64(offset))
	if err != nil {
		e.metaMu.Lock()
		err = e.log.poison(err)
		e.metaMu.Unlock()
		return err
	}
	if n != len(frame) {
		e.metaMu.Lock()
		err = e.log.poison(io.ErrShortWrite)
		e.metaMu.Unlock()
		return err
	}
	if _, err = activeHash.Write(frame); err != nil {
		e.metaMu.Lock()
		err = e.log.poison(err)
		e.metaMu.Unlock()
		return err
	}
	if err = syncData(activeFile); err != nil {
		e.metaMu.Lock()
		err = e.log.poison(err)
		e.metaMu.Unlock()
		return err
	}

	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if err := e.log.usable(); err != nil {
		return err
	}
	e.log.activeOffset += uint64(n)
	e.log.records++
	for i := range events {
		if _, ok := typeForEventKind(events[i].Kind); ok {
			events[i].Offset += offset
		}
	}
	e.log.events = append(e.log.events, events...)
	e.applySequence = sequence
	var lastGroupID uint64
	var lastGroup *engineGroup
	batchIdx := 0
	for _, event := range events {
		var g *engineGroup
		if event.GroupID == lastGroupID {
			g = lastGroup
		} else if event.Kind != eventWave {
			for batchIdx < len(w.Batches) && w.Batches[batchIdx].GroupID < event.GroupID {
				batchIdx++
			}
			if batchIdx < len(w.Batches) && w.Batches[batchIdx].GroupID == event.GroupID {
				g = batchGroupsPtr.at(e.groups, event.GroupID, batchIdx)
			}
			lastGroupID, lastGroup = event.GroupID, g
		}
		if err = e.applyEventWithGroup(event, g, e.log.state.ActiveID, true); err != nil {
			return e.log.poison(err)
		}
	}
	newGroup := false
	for i := range w.Batches {
		if g := batchGroupsPtr.at(e.groups, w.Batches[i].GroupID, i); g != nil {
			if g.meta.seq.Load() == 0 {
				newGroup = true
			}
			g.publishMetaLocked()
		}
	}
	if newGroup {
		e.publishGroupsLocked()
	}
	e.applySequence = 0
	e.lastAppendGroups = len(w.Batches)
	return nil
}

type batchGroupCache struct {
	groups [16]*engineGroup
	count  int
}

func (c *batchGroupCache) at(groups map[uint64]*engineGroup, id uint64, i int) *engineGroup {
	if c != nil && i < c.count {
		return c.groups[i]
	}
	return groups[id]
}

func (e *Engine) waveFitsActive(w Wave, frameBytes, events int) bool {
	return e.waveFitsActiveWithGroups(w, frameBytes, events, nil)
}

func (e *Engine) waveFitsActiveWithGroups(w Wave, frameBytes, events int, cached *batchGroupCache) bool {
	if e.sealHeadroom == 0 || frameBytes < 0 || events < 0 ||
		len(e.log.events)+events > cap(e.log.events) ||
		e.log.activeOffset > e.log.state.SegmentCapacity-e.sealHeadroom ||
		uint64(frameBytes) > e.log.state.SegmentCapacity-e.sealHeadroom-e.log.activeOffset {
		return false
	}
	missingBuildGroups := 0
	for i := range w.Batches {
		batch := &w.Batches[i]
		group := cached.at(e.groups, batch.GroupID, i)
		if group == nil || len(group.Entries)-replacementCount(group.Entries, batch.ReplaceFrom)+len(batch.Entries) > cap(group.Entries) {
			return false
		}
		if group.buildSegmentID != e.log.state.ActiveID {
			missingBuildGroups++
		}
	}
	return e.activeBuild != nil && missingBuildGroups <= cap(e.activeBuild.groups)-len(e.activeBuild.groups)
}

func (e *Engine) reclaimedWaveStates(batches []ReadyBatch) int {
	return e.reclaimedWaveStatesWithGroups(batches, nil)
}

func (e *Engine) reclaimedWaveStatesWithGroups(batches []ReadyBatch, cached *batchGroupCache) int {
	reclaimed := 0
	for i := range batches {
		group := cached.at(e.groups, batches[i].GroupID, i)
		if group == nil || group.latestWaveID == (WaveID{}) {
			continue
		}
		old := group.latestWaveID
		seen := false
		refs := uint32(0)
		for j := 0; j < i; j++ {
			other := cached.at(e.groups, batches[j].GroupID, j)
			if other != nil && other.latestWaveID == old {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		for j := i; j < len(batches); j++ {
			other := cached.at(e.groups, batches[j].GroupID, j)
			if other != nil && other.latestWaveID == old {
				refs++
			}
		}
		if state, ok := e.waves[old]; ok && refs == state.refs {
			reclaimed++
		}
	}
	return reclaimed
}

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

func validateBatch(g *engineGroup, b *ReadyBatch) (byte, error) {
	flags := batchFlags(b)
	span, spanErr := checkedReadySpan(b.ReadySpan)
	if spanErr != nil {
		return 0, spanErr
	}
	if span > 1 && flags&batchIdentity == 0 {
		return 0, ErrRaftState
	}
	if flags&batchBegin != 0 {
		if len(b.Entries) != 0 || b.ReplaceFrom != 0 || b.TruncateIndex != 0 || b.TruncateTerm != 0 {
			return 0, ErrRaftState
		}
		if flags == batchBegin {
			if g.NodeIncarnation == ^uint64(0) || b.BeginIncarnation != g.NodeIncarnation+1 {
				return 0, ErrRaftState
			}
			return flags, nil
		}
		// Only a virgin group may combine its first incarnation fence with a
		// checkpoint and initial HardState. Its first fence can be the physical
		// incarnation certified by enrollment. Existing groups still require a
		// consecutive standalone fence: no append, vote change or reset can
		// hitch a ride.
		if flags != batchBegin|batchCheckpoint|batchHard || g.NodeIncarnation != 0 ||
			g.Hard != (HardState{}) || durableLast(g) != 0 || g.Checkpoint != (Checkpoint{}) ||
			g.TruncateIndex != 0 || g.ReadyID != 0 ||
			b.Hard.Vote != 0 || b.Hard.Term < b.Checkpoint.Term || b.Hard.Commit != b.Checkpoint.Index {
			return 0, ErrRaftState
		}
	}
	if flags&batchIdentity != 0 {
		if b.NodeIncarnation == 0 || b.ReadyID == 0 || b.ReadyDigest == ([16]byte{}) {
			return 0, ErrRaftState
		}
		if b.NodeIncarnation == g.NodeIncarnation {
			if g.ReadyID > ^uint64(0)-span || b.ReadyID != g.ReadyID+span {
				return 0, ErrRaftState
			}
		} else if b.NodeIncarnation <= g.NodeIncarnation || b.ReadyID != span {
			return 0, ErrRaftState
		}
	}
	last := durableLast(g)
	effectiveCommit := g.Hard.Commit
	if b.Hard != nil {
		effectiveCommit = b.Hard.Commit
	}
	if len(b.Entries) != 0 {
		first := b.Entries[0].Index
		if first <= last {
			if b.ReplaceFrom != first || b.ReplaceFrom <= g.Hard.Commit {
				return 0, ErrRaftState
			}
		} else if first != last+1 || b.ReplaceFrom != 0 {
			return 0, ErrRaftState
		}
		for i, entry := range b.Entries {
			if entry.Index != first+uint64(i) || entry.Term == 0 || !validEntryType(entry.Type) {
				return 0, ErrRaftState
			}
			if flags&batchBlob != 0 {
				if len(entry.Data) != 0 || entry.ExtentBytes < 16 || entry.ExtentOffset > ^uint64(0)-entry.ExtentBytes || entry.DataOffset > ^uint64(0)-entry.DataBytes || entry.DataOffset+entry.DataBytes > entry.ExtentBytes-16 {
					return 0, ErrRaftState
				}
			} else if entry.ExtentOffset != 0 || entry.ExtentBytes != 0 || entry.DataOffset != 0 || entry.DataBytes != 0 {
				return 0, ErrRaftState
			}
		}
		last = b.Entries[len(b.Entries)-1].Index
	} else if b.ReplaceFrom != 0 {
		return 0, ErrRaftState
	}
	if b.Checkpoint != nil {
		checkpointTerm, err := termAt(g, b, b.Checkpoint.Index)
		if err != nil {
			return 0, err
		}
		if b.Checkpoint.ID == ([16]byte{}) || b.Checkpoint.Index == 0 || b.Checkpoint.Term == 0 || b.Checkpoint.Index < g.Checkpoint.Index || b.Checkpoint.Index > effectiveCommit || (b.Checkpoint.Index <= last && checkpointTerm != b.Checkpoint.Term) {
			return 0, ErrRaftState
		}
		if b.Checkpoint.Index > last {
			last = b.Checkpoint.Index
		}
	}
	if b.TruncateIndex != 0 {
		truncateTerm, err := termAt(g, b, b.TruncateIndex)
		if err != nil {
			return 0, err
		}
		if b.TruncateTerm == 0 || b.TruncateIndex < g.TruncateIndex || b.TruncateIndex > last || b.TruncateIndex > effectiveCommit || (b.Checkpoint == nil || b.TruncateIndex != b.Checkpoint.Index) && truncateTerm != b.TruncateTerm {
			return 0, ErrRaftState
		}
	}
	if b.Hard != nil {
		h := b.Hard
		if h.Term < g.Hard.Term || h.Commit < g.Hard.Commit || h.Commit > last || h.Term == 0 && h.Vote != 0 {
			return 0, ErrRaftState
		}
		if h.Term == g.Hard.Term && g.Hard.Vote != 0 && h.Vote != g.Hard.Vote {
			return 0, ErrRaftState
		}
		if len(b.Entries) != 0 && h.Term < b.Entries[len(b.Entries)-1].Term {
			return 0, ErrRaftState
		}
	}
	return flags, nil
}

func durableLast(g *engineGroup) uint64 {
	if len(g.Entries) != 0 {
		return g.Entries[len(g.Entries)-1].Index
	}
	if g.lastIndex != 0 {
		return g.lastIndex
	}
	if g.Checkpoint.Index > g.TruncateIndex {
		return g.Checkpoint.Index
	}
	return g.TruncateIndex
}
func replacementCount(entries []EntryLocation, from uint64) int {
	if from == 0 {
		return 0
	}
	cut := findEntryIndexGE(entries, from)
	return len(entries) - cut
}
func predecessorTerm(g *engineGroup, from uint64) (uint64, error) {
	if from <= 1 {
		return 0, nil
	}
	for i := len(g.Entries) - 1; i >= 0; i-- {
		if g.Entries[i].Index == from-1 {
			return g.Entries[i].Term, nil
		}
	}
	if term, ok, err := g.sealedTerm(from - 1); err != nil || ok {
		return term, err
	}
	if g.Checkpoint.Index == from-1 {
		return g.Checkpoint.Term, nil
	}
	if g.TruncateIndex == from-1 {
		return g.TruncateTerm, nil
	}
	return 0, nil
}
func termAt(g *engineGroup, b *ReadyBatch, index uint64) (uint64, error) {
	if b != nil {
		for _, entry := range b.Entries {
			if entry.Index == index {
				return entry.Term, nil
			}
		}
	}
	for i := len(g.Entries) - 1; i >= 0; i-- {
		if g.Entries[i].Index == index {
			return g.Entries[i].Term, nil
		}
	}
	if term, ok, err := g.sealedTerm(index); err != nil || ok {
		return term, err
	}
	// The authenticated checkpoint-base summary retains the exact terminal
	// index/term even when every route carrying that entry was reclaimed. It is
	// sufficient for validating a checkpoint or append at the durable boundary;
	// older non-base terms still require a retained route/checkpoint.
	if g.lastIndex == index {
		return g.lastTerm, nil
	}
	if g.Checkpoint.Index == index {
		return g.Checkpoint.Term, nil
	}
	if g.TruncateIndex == index {
		return g.TruncateTerm, nil
	}
	return 0, nil
}

func (g *engineGroup) sealedTerm(index uint64) (uint64, bool, error) {
	for i := len(g.sealed) - 1; i >= 0; i-- {
		run := g.sealed[i]
		if index < run.First || index > run.Last {
			continue
		}
		if g.owner == nil {
			return 0, false, errBoundsSealedTermOwner
		}
		if err := g.owner.prepareSegmentRLocked(run.SegmentID); err != nil {
			return 0, false, err
		}
		g.owner.readerMu.Lock()
		reader, acquired := g.owner.acquireReaderRefLocked(run.SegmentID)
		g.owner.readerMu.Unlock()
		if !acquired {
			continue
		}
		reader.routesMu.Lock()
		route, err := reader.routes.Point(run, index)
		reader.routesMu.Unlock()
		g.owner.releaseReaderLease(reader)
		if err != nil {
			return 0, false, err
		}
		return route.Term, true, nil
	}
	return 0, false, nil
}

func sealWaveHeader(frame []byte, sequence uint64, id WaveID) {
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(frame)))
	binary.LittleEndian.PutUint16(frame[4:6], RecordWave)
	binary.LittleEndian.PutUint16(frame[6:8], canonicalFormatMarker)
	binary.LittleEndian.PutUint64(frame[8:16], sequence)
	copy(frame[16:32], id[:])
	binary.LittleEndian.PutUint32(frame[32:36], crc32.Checksum(frame[40:], crcTable))
	binary.LittleEndian.PutUint32(frame[36:40], crc32.Checksum(frame[:36], crcTable))
}

func (e *Engine) applyEvent(event segmentEvent, segmentID uint64, prevalidated bool) error {
	return e.applyEventWithGroup(event, nil, segmentID, prevalidated)
}

func (e *Engine) applyEventWithGroup(event segmentEvent, g *engineGroup, segmentID uint64, prevalidated bool) error {
	if event.Kind == eventWave {
		id := WaveID(event.Reference)
		if previous, ok := e.waves[id]; ok && previous.digest != ([32]byte{}) && previous.digest != event.Digest {
			return ErrWaveConflict
		}
		if state, ok := e.waves[id]; ok {
			state.digest, state.sequence = event.Digest, event.Index
			e.waves[id] = state
		}
		if event.Index != e.sequence+1 {
			return ErrCorrupt
		}
		e.sequence = event.Index
		return nil
	}
	if g == nil {
		g = e.groups[event.GroupID]
		if g == nil {
			g = &engineGroup{owner: e, id: event.GroupID}
			e.groups[event.GroupID] = g
		}
	}
	switch event.Kind {
	case eventWaveRef:
		id := WaveID(event.Reference)
		if id == (WaveID{}) || event.Digest == ([32]byte{}) || event.Index != e.sequence+1 {
			return ErrCorrupt
		}
		if g.latestWaveID != id {
			e.releaseWaveReference(g.latestWaveID)
			state := e.waves[id]
			if state.digest != ([32]byte{}) && (state.digest != event.Digest || state.sequence != event.Index) {
				return ErrWaveConflict
			}
			state.digest, state.sequence, state.refs = event.Digest, event.Index, state.refs+1
			e.waves[id] = state
		}
		g.latestWaveID, g.latestWaveDigest, g.latestWaveSequence = id, event.Digest, event.Index
	case eventIncarnation:
		// Batch validation already restricts a nonconsecutive first fence to
		// a virgin checkpoint bootstrap. Replaying its individual events must
		// preserve the same certified physical incarnation.
		virgin := g.NodeIncarnation == 0 && g.Hard == (HardState{}) && durableLast(g) == 0 &&
			g.Checkpoint == (Checkpoint{}) && g.TruncateIndex == 0 && g.ReadyID == 0
		if event.Incarnation == 0 || !virgin && (g.NodeIncarnation == ^uint64(0) || event.Incarnation != g.NodeIncarnation+1) {
			return ErrRaftState
		}
		g.NodeIncarnation, g.ReadyID, g.ReadyDigest, g.ReadyWaveID = event.Incarnation, 0, [16]byte{}, WaveID{}
	case eventReadyState:
		if event.Incarnation == 0 || event.ReadyID == 0 || event.ReadyDigest == ([16]byte{}) {
			return ErrRaftState
		}
		span := canonicalReadySpan(event.ReadySpan)
		if span > maxReadySpan {
			return ErrCorrupt
		}
		if event.Incarnation == g.NodeIncarnation {
			if g.ReadyID > ^uint64(0)-span || event.ReadyID != g.ReadyID+span {
				return ErrRaftState
			}
		} else if event.Incarnation <= g.NodeIncarnation || event.ReadyID != span {
			return ErrRaftState
		}
		newWave := WaveID(event.Reference)
		g.NodeIncarnation, g.ReadyID, g.ReadyDigest, g.ReadyWaveID = event.Incarnation, event.ReadyID, event.ReadyDigest, newWave
	case RecordTruncateSuffix:
		if !prevalidated {
			predecessor, err := predecessorTerm(g, event.Index)
			if err != nil {
				return err
			}
			if predecessor != event.Term {
				return ErrRaftState
			}
		}
		if event.Index == 0 || event.Index <= g.Hard.Commit || event.Index > durableLast(g)+1 {
			return ErrRaftState
		}
		cut := findEntryIndexGE(g.Entries, event.Index)
		g.Entries = slices.Delete(g.Entries, cut, len(g.Entries))
		g.clipSealedSuffix(event.Index - 1)
		g.lastIndex, g.lastTerm = event.Index-1, event.Term
	case eventWaveEntry, eventWaveEntryConf, eventWaveEntryConfV2, eventBlobEntry, eventBlobEntryConf, eventBlobEntryConfV2:
		if event.Index != durableLast(g)+1 || event.Term == 0 {
			return ErrRaftState
		}
		entryType, ok := typeForEventKind(event.Kind)
		if !ok {
			return ErrCorrupt
		}
		g.Entries = append(g.Entries, EntryLocation{SegmentID: segmentID, Offset: event.Offset, Bytes: event.Bytes, Index: event.Index, Term: event.Term, Type: entryType, DataOffset: event.DataOffset, DataBytes: event.DataBytes, BatchID: WaveID(event.Reference), ExtentID: event.ReadyID})
		g.lastIndex, g.lastTerm = event.Index, event.Term
	case eventPrefix:
		if !prevalidated {
			term, err := termAt(g, nil, event.Index)
			if err != nil {
				return err
			}
			if term != event.Term {
				return ErrRaftState
			}
		}
		if event.Index < g.TruncateIndex || event.Index > durableLast(g) {
			return ErrRaftState
		}
		cut := findEntryIndexGT(g.Entries, event.Index)
		g.Entries = slices.Delete(g.Entries, 0, cut)
		g.clipSealedThrough(event.Index)
		g.TruncateIndex, g.TruncateTerm = event.Index, event.Term
		if len(g.Entries) == 0 && g.lastIndex < event.Index {
			g.lastIndex, g.lastTerm = event.Index, event.Term
		}
	case eventCheckpoint:
		if event.Reference == ([16]byte{}) || event.Index < g.Checkpoint.Index || event.Term == 0 {
			return ErrRaftState
		}
		cut := findEntryIndexGT(g.Entries, event.Index)
		g.Entries = slices.Delete(g.Entries, 0, cut)
		g.clipSealedThrough(event.Index)
		g.TruncateIndex, g.TruncateTerm = event.Index, event.Term
		g.Checkpoint = Checkpoint{ID: event.Reference, Index: event.Index, Term: event.Term}
		if len(g.Entries) == 0 && g.lastIndex < event.Index {
			g.lastIndex, g.lastTerm = event.Index, event.Term
		}
	case eventHardState:
		if event.Term < g.Hard.Term || event.Commit < g.Hard.Commit || event.Commit > durableLast(g) || event.Term == g.Hard.Term && g.Hard.Vote != 0 && event.Vote != g.Hard.Vote {
			return ErrRaftState
		}
		g.Hard = HardState{Term: event.Term, Vote: event.Vote, Commit: event.Commit}
	default:
		return ErrCorrupt
	}
	if e.activeBuild != nil && !e.activeBuild.update(g, e.log.state.ActiveID) {
		return ErrBounds
	}
	return nil
}

func (e *Engine) releaseWaveReference(id WaveID) {
	if id == (WaveID{}) {
		return
	}
	state, ok := e.waves[id]
	if !ok || state.refs <= 1 {
		delete(e.waves, id)
		return
	}
	state.refs--
	e.waves[id] = state
}

func (g *engineGroup) shrinkSealedRuns() {
	if len(g.sealed) == 0 {
		g.sealed = nil
		return
	}
	if cap(g.sealed) <= 64 || cap(g.sealed) <= 4*len(g.sealed) {
		return
	}
	grown := make([]sealedRunRef, len(g.sealed), max(len(g.sealed)*2, 16))
	copy(grown, g.sealed)
	g.sealed = grown
}

func (g *engineGroup) clipSealedSuffix(last uint64) {
	kept := g.sealed[:0]
	for i := range g.sealed {
		run := g.sealed[i]
		if run.First > last {
			g.dropSealedRun(run)
			continue
		}
		if run.Last > last {
			run.Last = last
		}
		kept = append(kept, run)
	}
	g.sealed = kept
	g.shrinkSealedRuns()
}

func (g *engineGroup) clipSealedThrough(index uint64) {
	kept := g.sealed[:0]
	for i := range g.sealed {
		run := g.sealed[i]
		if run.Last <= index {
			g.dropSealedRun(run)
			continue
		}
		if run.First <= index {
			run.First = index + 1
		}
		kept = append(kept, run)
	}
	g.sealed = kept
	g.shrinkSealedRuns()
}

func (g *engineGroup) addSealedRun(run sealedRunRef) {
	g.sealed = append(g.sealed, run)
	if g.owner != nil {
		g.owner.liveSealed[run.SegmentID]++
		g.owner.setReclaimFence(run.SegmentID, 0)
	}
}

func (g *engineGroup) dropSealedRun(run sealedRunRef) {
	if g.owner == nil {
		return
	}
	count := g.owner.liveSealed[run.SegmentID]
	if count <= 1 {
		delete(g.owner.liveSealed, run.SegmentID)
		g.owner.setReclaimFence(run.SegmentID, g.owner.applySequence)
	} else {
		g.owner.liveSealed[run.SegmentID] = count - 1
	}
}

func (e *Engine) setReclaimFence(segmentID, sequence uint64) {
	if e == nil || e.log == nil || segmentID <= e.log.state.AnchorID {
		return
	}
	ordinal := segmentID - e.log.state.AnchorID - 1
	if ordinal >= uint64(len(e.log.state.Segments)) || ordinal >= uint64(len(e.reclaimAfter)) || e.log.state.Segments[ordinal].ID != segmentID {
		return
	}
	e.reclaimAfter[ordinal] = sequence
}

func (e *Engine) recordSealedSummary(groupID uint64, summary sealedRunSummary, sequence uint64) {
	if e.sealedSummaries == nil || groupID == 0 || sequence == 0 {
		return
	}
	if _, exists := e.sealedSummaries[groupID]; !exists {
		at, _ := slices.BinarySearch(e.sealedSummaryOrder, groupID)
		e.sealedSummaryOrder = append(e.sealedSummaryOrder, 0)
		copy(e.sealedSummaryOrder[at+1:], e.sealedSummaryOrder[at:])
		e.sealedSummaryOrder[at] = groupID
	}
	summary.RetryOrdinal = 0
	e.sealedSummaries[groupID] = summary
	if sequence > e.sealedSequence {
		e.sealedSequence = sequence
	}
}
