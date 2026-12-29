package seglog

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"sync"
)

func OpenEngineAuthenticated(dir string, logID [16]byte, key [32]byte) (*Engine, error) {
	if logID == ([16]byte{}) || key == ([32]byte{}) {
		return nil, ErrRaftState
	}
	return openEngineAuthenticated(dir, syncActiveData, logID, key)
}

func openEngineAuthenticated(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte) (*Engine, error) {
	return openEngineAuthenticatedObserved(dir, startupSync, logID, key, nil)
}

func openEngineAuthenticatedObserved(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte, recoveryIO *recoveryIOCounters) (*Engine, error) {
	if logID == ([16]byte{}) || key == ([32]byte{}) {
		return nil, ErrRaftState
	}
	metadata, segments, err := openMetadataStore(dir, logID, key)
	if err != nil {
		return nil, err
	}
	state := stateFromMetadata(metadata.slot, segments)
	l := &Log{dir: dir, state: state, metadata: metadata, authKey: key}
	if err = l.reconcileRotation(); err != nil {
		_ = metadata.Close()
		return nil, err
	}
	for i := range state.Reserves {
		if !state.Reserves[i].Ready {
			continue
		}
		file, openErr := os.OpenFile(segmentPath(dir, state.Reserves[i].FileID), os.O_RDWR, 0)
		var reconcileErr error
		if openErr == nil {
			reconcileErr = reconcileTentativeReserve(file, state.Reserves[i], metadata.slot, key)
		}
		if openErr != nil || reconcileErr != nil {
			if file != nil {
				_ = file.Close()
			}
			state.Reserves[i] = reserveDescriptor{}
			l.state.Reserves[i] = reserveDescriptor{}
			metadata.slot.Reserves[i] = reserveDescriptor{}
			metadata.needsHealing = true
			continue
		}
		l.reserveFiles[i] = file
	}
	e := &Engine{log: l, logID: logID, groups: make(map[uint64]*engineGroup), waves: make(map[WaveID]waveState), liveSealed: make(map[uint64]uint32), reclaimAfter: make([]uint64, len(l.state.Segments), cap(l.state.Segments)), sealedSummaries: make(map[uint64]sealedRunSummary), reclaimMinSegments: reclaimMinSegments, reclaimMaxSegments: reclaimMaxSegments, syncData: startupSync, writeAt: func(f *os.File, b []byte, off int64) (int, error) { return f.WriteAt(b, off) }, recoveryIO: recoveryIO}
	e.readerCond = sync.NewCond(&e.readerMu)
	e.authMAC = hmac.New(sha256.New, key[:])
	e.authKey = key
	if err = e.rebuild(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err = e.resumeReclaim(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err = e.sweepStartupOrphans(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if l.active != nil {
		e.activeReader = &segmentReader{id: l.state.ActiveID, generation: l.state.ActiveGeneration, file: l.active, state: segmentReaderAccepting}
	}
	e.waveLimit = len(e.waves)
	e.publishAllMetaLocked()
	e.logReady.Store(l.active != nil)
	e.startSealer()
	return e, nil
}

// promoteCompletePending recognizes a fully synced seal suffix left on either
// side of the active-to-sealed rename. It publishes that already-authenticated
// result without truncating, rescanning frames, or rebuilding the index. A
// partial suffix is not an error here: the bounded pending-data recovery path
// below truncates it back to want.Bytes and seals it again.
func (e *Engine) promoteCompletePending(want SegmentMeta, previousID uint64, previousHash [32]byte) (SegmentMeta, segmentFooter, sealedIndexHeader, []sealedGroupRun, bool, error) {
	path := segmentPath(e.log.dir, want.FileID)
	meta, footer, err := readUnpublishedSealed(path, want.FileID, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
	if err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, nil
	}
	if footer.DataBytes != want.Bytes || footer.Records != want.Records || footer.Hash != want.Hash || meta.ID != want.ID || meta.Generation != want.Generation || meta.PreviousHash != want.PreviousHash {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, ErrCorrupt
	}
	meta.FileID = want.FileID
	file, err := os.Open(path)
	if err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, err
	}
	footer, header, runs, _, readErr := readSealedSealedMetadata(file, meta, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, errors.Join(readErr, closeErr)
	}
	next := e.log.state
	next.Generation++
	next.Segments = slices.Clone(next.Segments)
	found := false
	for i := range next.Segments {
		if next.Segments[i] == want {
			next.Segments[i] = meta
			found = true
			break
		}
	}
	if !found {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, ErrCorrupt
	}
	if err = e.log.publish(next); err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, err
	}
	e.log.state = next
	if e.recoveryIO != nil {
		e.recoveryIO.pendingPromotions++
	}
	return meta, footer, header, runs, true, nil
}

func (e *Engine) ensureGroup(id uint64) *engineGroup {
	group := e.groups[id]
	if group == nil {
		group = &engineGroup{owner: e, id: id}
		e.groups[id] = group
	}
	return group
}

func (e *Engine) rebuild() error {
	previousID, previousHash := e.log.state.AnchorID, e.log.state.AnchorHash
	baseApplied := e.log.metadata.base.Sequence == 0
	applyBase := func() error {
		if baseApplied {
			return nil
		}
		if e.sequence != 0 && e.sequence != e.log.metadata.base.Sequence {
			return ErrCorrupt
		}
		e.sequence = e.log.metadata.base.Sequence
		for i := range e.log.metadata.base.Groups {
			item := e.log.metadata.base.Groups[i]
			if err := e.applySealedRun(e.ensureGroup(item.GroupID), SegmentMeta{}, sealedIndexHeader{LastSequence: e.sequence}, sealedGroupRun{GroupID: item.GroupID, Summary: item.Summary}); err != nil {
				return err
			}
			e.recordSealedSummary(item.GroupID, item.Summary, e.sequence)
		}
		baseApplied = true
		return nil
	}
	for _, want := range e.log.state.Segments {
		if pendingSegment(want) {
			if err := applyBase(); err != nil {
				return err
			}
			sealed, footer, sealedHeader, runs, promoted, promoteErr := e.promoteCompletePending(want, previousID, previousHash)
			if promoteErr != nil {
				return promoteErr
			}
			if promoted {
				if sealedHeader.LastSequence != e.sequence+footer.Records {
					return ErrCorrupt
				}
				for i := range runs {
					run := runs[i]
					if applyErr := e.applySealedRun(e.ensureGroup(run.GroupID), sealed, sealedHeader, run); applyErr != nil {
						return applyErr
					}
				}
				if e.liveSealed[sealed.ID] == 0 {
					e.setReclaimFence(sealed.ID, sealedHeader.LastSequence)
				}
				e.sequence = sealedHeader.LastSequence
				previousID, previousHash = sealed.ID, sealed.Hash
				continue
			}
			file, err := os.OpenFile(segmentPath(e.log.dir, want.FileID), os.O_RDWR, 0)
			if err != nil {
				return err
			}
			headerBytes := make([]byte, segmentHeaderBytes)
			_, headerErr := file.ReadAt(headerBytes, 0)
			if _, verifyErr := verifySegmentHeaderAndCert(
				headerBytes, want.ID, want.Generation, want.FileID,
				e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey,
			); headerErr != nil || verifyErr != nil {
				_ = file.Close()
				return errors.Join(ErrCorrupt, headerErr, verifyErr)
			}
			st, statErr := file.Stat()
			if statErr != nil || uint64(st.Size()) < want.Bytes {
				_ = file.Close()
				return errors.Join(ErrCorrupt, statErr)
			}
			if uint64(st.Size()) != want.Bytes {
				if err = file.Truncate(int64(want.Bytes)); err != nil {
					_ = file.Close()
					return err
				}
			}
			if e.recoveryIO != nil {
				e.recoveryIO.pendingPayloadBytes += want.Bytes
			}
			sum, hashErr := hashPrefix(file, want.Bytes)
			if hashErr != nil || sum != want.Hash {
				_ = file.Close()
				return errors.Join(ErrCorrupt, hashErr)
			}
			events, records, scanErr := verifyWaveFrames(file, want.Bytes, want.ID, e)
			closeErr := file.Close()
			if scanErr != nil || closeErr != nil || records != want.Records {
				return errors.Join(ErrCorrupt, scanErr, closeErr)
			}
			var seen []uint64
			lastGroup := uint64(0)
			for i := range events {
				groupID := events[i].GroupID
				if groupID != engineWaveGroup && groupID != lastGroup {
					seen = append(seen, groupID)
					lastGroup = groupID
				}
			}
			if len(seen) > 1 {
				slices.Sort(seen)
				seen = slices.Compact(seen)
			}
			build := &segmentBuildArena{groups: make([]segmentGroupBuild, 0, len(seen)), lastSequence: e.sequence}
			for _, groupID := range seen {
				if group := e.groups[groupID]; group != nil {
					build.groups = append(build.groups, segmentGroupBuild{GroupID: groupID, Final: groupSealSummary(group)})
				}
			}
			if err = e.finishFrozenSeal(e.log.state, want, events, build, nil, true); err != nil {
				return err
			}
			previousID, previousHash = want.ID, want.Hash
			continue
		}
		file, err := os.Open(segmentPath(e.log.dir, want.FileID))
		if err != nil {
			return err
		}
		footer, header, runs, metadataBytes, readErr := readSealedSealedMetadata(file, want, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
		closeErr := file.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if e.recoveryIO != nil {
			e.recoveryIO.sealedMetadataReads++
			e.recoveryIO.sealedMetadataBytes += metadataBytes
		}
		belowBase := !baseApplied && header.LastSequence <= e.log.metadata.base.Sequence
		if belowBase {
			if footer.Records > header.LastSequence || e.sequence != 0 && header.LastSequence != e.sequence+footer.Records {
				return ErrCorrupt
			}
		} else {
			if err = applyBase(); err != nil {
				return err
			}
			if header.LastSequence != e.sequence+footer.Records {
				return ErrCorrupt
			}
		}
		for i := range runs {
			run := runs[i]
			group := e.ensureGroup(run.GroupID)
			if belowBase {
				err = e.applySealedRoute(group, want, header, run)
			} else {
				err = e.applySealedRun(group, want, header, run)
			}
			if err != nil {
				return err
			}
		}
		if e.liveSealed[want.ID] == 0 {
			e.setReclaimFence(want.ID, header.LastSequence)
		}
		e.sequence = header.LastSequence
		previousID, previousHash = want.ID, want.Hash
	}
	if err := applyBase(); err != nil {
		return err
	}
	if len(e.log.state.Segments) != 0 && len(e.readers) == 0 {
		e.readers = newReaderSlots(1)
	}
	headerBytes := make([]byte, segmentHeaderBytes)
	if _, err := e.log.active.ReadAt(headerBytes, 0); err != nil {
		return err
	}
	header, err := verifySegmentHeaderAndCert(
		headerBytes, e.log.state.ActiveID, e.log.state.ActiveGeneration,
		e.log.state.ActiveFileID, e.log.state.SegmentCapacity,
		e.log.state.LogID, previousID, previousHash, e.authKey,
	)
	if err != nil {
		return err
	}
	stat, err := e.log.active.Stat()
	if err != nil {
		return err
	}
	if stat.Size() < segmentHeaderBytes || uint64(stat.Size()) > e.log.state.SegmentCapacity {
		return ErrCorrupt
	}
	end := uint64(stat.Size())
	sealMarker := e.log.state.DurableOffset
	scanEnd := end
	pendingSeal := sealMarker > segmentHeaderBytes
	if pendingSeal {
		if sealMarker > end {
			return ErrCorrupt
		}
		scanEnd = sealMarker
	}
	off := uint64(segmentHeaderBytes)
	recoveryHash := sha256.New()
	_, _ = recoveryHash.Write(headerBytes)
	var frameHeaderBuf [recordHeaderBytes]byte
	frameHeader := frameHeaderBuf[:]
	var frameBuf []byte
	var eventsBuf []segmentEvent
	for off < scanEnd {
		remaining := scanEnd - off
		if remaining < recordHeaderBytes {
			break
		}
		if _, err = e.log.active.ReadAt(frameHeader, int64(off)); err != nil {
			return err
		}
		if e.recoveryIO != nil {
			e.recoveryIO.activeScanBytes += recordHeaderBytes
		}
		total, headerErr := inspectWaveHeader(frameHeader)
		if headerErr != nil {
			if !pendingSeal && off >= sealMarker && e.isTornWaveHeader(frameHeader, off, scanEnd) && e.isTornActiveTail(off, scanEnd) {
				break
			}
			return headerErr
		}
		if total > remaining {
			break
		}
		if uint64(cap(frameBuf)) < total {
			frameBuf = make([]byte, total)
		}
		frame := frameBuf[:total]
		copy(frame, frameHeader)
		if _, err = e.log.active.ReadAt(frame[recordHeaderBytes:], int64(off+recordHeaderBytes)); err != nil {
			return err
		}
		if e.recoveryIO != nil {
			e.recoveryIO.activeScanBytes += total - recordHeaderBytes
		}
		id, digest, batches, parseErr := decodeWaveFrameForEngine(frame, e.sequence+1, e)
		if parseErr != nil {
			if !pendingSeal && off >= sealMarker && isTornWavePayload(frame, off) && e.isTornActiveTail(off, scanEnd) {
				break
			}
			return fmt.Errorf("rebuild decode active segment %d sequence %d: %w", header.ID, e.sequence+1, parseErr)
		}
		events, applyErr := e.eventsForDecodedInto(eventsBuf[:0], batches, off, e.sequence+1, id, digest)
		if applyErr != nil {
			return fmt.Errorf("rebuild prepare active segment %d sequence %d: %w", header.ID, e.sequence+1, applyErr)
		}
		eventsBuf = events
		for _, event := range events {
			e.applySequence = e.sequence + 1
			if applyErr = e.applyEvent(event, header.ID, false); applyErr != nil {
				return fmt.Errorf("rebuild active segment %d sequence %d group %d event %d: %w", header.ID, e.sequence+1, event.GroupID, event.Kind, applyErr)
			}
		}
		e.applySequence = 0
		e.log.events = append(e.log.events, events...)
		e.log.records++
		_, _ = recoveryHash.Write(frame)
		off += total
	}
	if pendingSeal && off != scanEnd {
		return ErrCorrupt
	}
	if off != end {
		if err = e.log.active.Truncate(int64(off)); err != nil {
			return err
		}
	}
	if err = restoreActiveAllocation(e.log.active, e.log.state.SegmentCapacity, int64(off)); err != nil {
		return err
	}
	// A process crash can leave a checksum-valid frame only in the page cache.
	// Before recovered state becomes observable, make the accepted prefix a
	// durable startup boundary (also persisting any torn-tail truncation).
	if err = e.syncData(e.log.active); err != nil {
		return err
	}
	if pendingSeal {
		next := e.log.state
		next.Generation++
		next.DurableOffset = segmentHeaderBytes
		if err = e.log.publish(next); err != nil {
			return err
		}
		e.log.state = next
	}
	e.log.activeOffset = off
	e.log.activeHash = recoveryHash
	return nil
}

func canonicalEventOrder(events []segmentEvent) []segmentEvent {
	ordered := slices.Clone(events)
	slices.SortStableFunc(ordered, func(a, b segmentEvent) int { return cmp.Compare(a.GroupID, b.GroupID) })
	return ordered
}

func verifySealedRuns(file *os.File, segment SegmentMeta, header sealedIndexHeader, runs []sealedGroupRun, verifier *Engine, key [32]byte) error {
	router, err := newLazyRouteReader(file, key, verifier.log.state.LogID, segment.ID, 0, true)
	if err != nil {
		return err
	}
	for i := range runs {
		run := runs[i]
		group := verifier.groups[run.GroupID]
		if group == nil {
			return ErrCorrupt
		}
		last := durableLast(group)
		lastTerm := uint64(0)
		if last != 0 {
			lastTerm, err = termAt(group, nil, last)
			if err != nil {
				return err
			}
		}
		wantSummary := sealedRunSummary{LastIndex: last, LastTerm: lastTerm, Hard: group.Hard, TruncateIndex: group.TruncateIndex, TruncateTerm: group.TruncateTerm, Checkpoint: group.Checkpoint, NodeIncarnation: group.NodeIncarnation, ReadyID: group.ReadyID, ReadyDigest: group.ReadyDigest, ReadyWaveID: group.ReadyWaveID, LatestWaveID: group.latestWaveID, LatestWaveDigest: group.latestWaveDigest, LatestWaveSequence: group.latestWaveSequence}
		gotSummary := run.Summary
		gotSummary.RetryOrdinal = 0
		if gotSummary != wantSummary {
			return fmt.Errorf("%w: group %d sealed summary", ErrCorrupt, run.GroupID)
		}
		first := sort.Search(len(group.Entries), func(j int) bool { return group.Entries[j].SegmentID >= segment.ID })
		active := group.Entries[first:]
		if len(active) == 0 {
			if run.First != 0 {
				return ErrCorrupt
			}
			continue
		}
		if run.First != active[0].Index || run.Last != active[len(active)-1].Index {
			return ErrCorrupt
		}
		ref := sealedRunRef{SegmentID: segment.ID, GroupID: run.GroupID, First: run.First, Last: run.Last, RouteFirst: run.First, RouteLast: run.Last, DescriptorBase: segment.IndexOffset + uint64(header.DescriptorOffset) + run.DescriptorOrdinal*sealedRouteDescriptorBytes, DescriptorCount: run.DescriptorCount, BlockEntries: run.BlockEntries, ExtentOffset: run.ExtentOffset, ExtentBytes: run.ExtentBytes, Inline: run.Inline}
		for j := range active {
			route, routeErr := router.Point(ref, active[j].Index)
			if routeErr != nil {
				return routeErr
			}
			want := routeEntry{Term: active[j].Term, Type: uint16(active[j].Type), ExtentOffset: active[j].Offset, ExtentBytes: active[j].Bytes, ExtentID: active[j].ExtentID, DataOffset: active[j].DataOffset, DataBytes: active[j].DataBytes, BatchID: active[j].BatchID}
			if route != want {
				return ErrCorrupt
			}
		}
	}
	return nil
}

func (e *Engine) DeepVerify() error {
	if err := e.log.usable(); err != nil {
		return err
	}
	verifier := &Engine{log: e.log, groups: make(map[uint64]*engineGroup), waves: make(map[WaveID]waveState), authKey: e.authKey}
	if e.authKey != ([32]byte{}) {
		verifier.authMAC = hmac.New(sha256.New, e.authKey[:])
	}
	previousID, previousHash := e.log.state.AnchorID, e.log.state.AnchorHash
	for _, want := range e.log.state.Segments {
		path := segmentPath(e.log.dir, want.FileID)
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		footer, header, runs, _, err := readSealedSealedMetadata(f, want, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
		if err != nil {
			_ = f.Close()
			return err
		}
		sum, err := hashPrefix(f, footer.DataBytes)
		if err == nil && sum != footer.Hash {
			err = ErrCorrupt
		}
		var scanned []segmentEvent
		var records uint64
		if err == nil {
			scanned, records, err = verifyWaveFrames(f, footer.DataBytes, want.ID, verifier)
			if err != nil {
				err = fmt.Errorf("%w: segment %d frame verification", err, want.ID)
			}
		}
		if err == nil && (records != footer.Records || uint64(len(scanned)) != footer.Events || verifier.sequence != header.LastSequence) {
			err = fmt.Errorf("%w: segment %d frame/event/sequence counts", ErrCorrupt, want.ID)
		}
		if err == nil {
			err = verifySealedRuns(f, want, header, runs, verifier, e.authKey)
			if err != nil {
				err = fmt.Errorf("%w: segment %d route verification", err, want.ID)
			}
		}
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		previousID, previousHash = want.ID, want.Hash
	}
	activeEvents, records, err := verifyWaveFrames(e.log.active, e.log.activeOffset, e.log.state.ActiveID, verifier)
	if err != nil {
		return err
	}
	if records != e.log.records || !slices.Equal(canonicalEventOrder(activeEvents), canonicalEventOrder(e.log.events)) || verifier.sequence != e.sequence {
		return ErrCorrupt
	}
	sum, err := hashPrefix(e.log.active, e.log.activeOffset)
	if err != nil {
		return err
	}
	wantDigest := e.log.activeHash.Sum(nil)
	if !slices.Equal(sum[:], wantDigest) {
		return ErrCorrupt
	}
	return nil
}

func verifyWaveFrames(file *os.File, end, segmentID uint64, verifier *Engine) ([]segmentEvent, uint64, error) {
	off := uint64(segmentHeaderBytes)
	var headerBuf [recordHeaderBytes]byte
	header := headerBuf[:]
	var frameBuf []byte
	var events []segmentEvent
	var records uint64
	for off < end {
		if end-off < recordHeaderBytes {
			return nil, 0, ErrCorrupt
		}
		if _, err := file.ReadAt(header, int64(off)); err != nil {
			return nil, 0, err
		}
		total, err := inspectWaveHeader(header)
		if err != nil || total > end-off {
			return nil, 0, ErrCorrupt
		}
		if uint64(cap(frameBuf)) < total {
			frameBuf = make([]byte, total)
		}
		frame := frameBuf[:total]
		copy(frame, header)
		if _, err = file.ReadAt(frame[recordHeaderBytes:], int64(off+recordHeaderBytes)); err != nil {
			return nil, 0, err
		}
		id, digest, batches, err := decodeWaveFrameForEngine(frame, verifier.sequence+1, verifier)
		if err != nil {
			return nil, 0, err
		}
		decoded, err := verifier.eventsForDecoded(batches, off, verifier.sequence+1, id, digest)
		if err != nil {
			return nil, 0, err
		}
		for _, event := range decoded {
			if err = verifier.applyEvent(event, segmentID, false); err != nil {
				return nil, 0, err
			}
		}
		events = append(events, decoded...)
		records++
		off += total
	}
	if off != end {
		return nil, 0, ErrCorrupt
	}
	return events, records, nil
}
