package seglog

import (
	"crypto/sha256"
	"errors"
	"github.com/thesyncim/vibedb/internal/pageio"
	"os"
)

func (e *Engine) Rotate(hook func(RotationPhase) error) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metadataMu.Lock()
	defer e.metadataMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if e.closing {
		return os.ErrClosed
	}
	return e.rotateLocked(hook)
}

// publishMetadataLocked writes and fsyncs next metadata state while holding
// e.metadataMu (and WITHOUT holding e.metaMu), then commits the in-memory
// metadata update under a short e.metaMu.Lock().
func (e *Engine) publishMetadataLocked(next metadataSlot, record *catalogRecord, onCommit func(metadataSlot)) (metadataSlot, error) {
	prepared, err := e.log.metadata.prepareAndSync(next, record)
	if err != nil {
		return metadataSlot{}, err
	}
	e.metaMu.Lock()
	e.log.metadata.commitPublished(prepared)
	slot := e.log.metadata.slot
	if onCommit != nil {
		onCommit(slot)
	}
	e.metaMu.Unlock()
	return slot, nil
}

func (e *Engine) rotateLocked(hook func(RotationPhase) error) error {
	if err := e.log.usable(); err != nil {
		return err
	}
	if e.sealPending {
		return ErrBackpressure
	}
	l := e.log
	if e.maintenanceBusy || e.cleanupErr != nil || l.metadata.needsHealing || l.metadata.slot.ReclaimPhase == reclaimPrepared || len(l.state.Segments) == cap(l.state.Segments) || catalogSuffixRecords(l.metadata.slot) >= catalogCheckpointHardRecords || !l.state.Reserves[0].Ready || !l.state.Reserves[1].Ready || l.reserveFiles[0] == nil || l.reserveFiles[1] == nil {
		return ErrBackpressure
	}
	if cap(l.eventSpare) < cap(l.events) || e.activeBuild == nil || e.spareBuild == nil {
		return errBoundsRotateArenas
	}
	if err := e.log.Sync(); err != nil {
		return err
	}
	dataBytes, frozenID, frozenGeneration := l.activeOffset, l.state.ActiveID, l.state.ActiveGeneration
	var sum [32]byte
	copy(sum[:], l.activeHash.Sum(l.digestScratch[:0]))
	nextID, nextGeneration := frozenID+1, frozenGeneration+1
	nextHeader := segmentHeader{ID: nextID, Generation: nextGeneration, PreviousID: frozenID, PreviousHash: sum, LogID: l.state.LogID, FileID: l.state.Reserves[0].FileID, Capacity: l.state.SegmentCapacity}
	nextFile := l.reserveFiles[0]
	var err error
	if err = activateReserve(nextFile, nextHeader, e.authKey); err != nil {
		return l.poison(err)
	}
	if hook != nil {
		if err = hook(RotationNextPublished); err != nil {
			_ = nextFile.Close()
			return l.poison(err)
		}
	}
	pending := SegmentMeta{ID: frozenID, Generation: frozenGeneration, Bytes: dataBytes, Records: l.records, PreviousHash: l.expectedPreviousHash(), Hash: sum, FileID: l.state.ActiveFileID, State: SegmentFrozenPending}
	next := l.state
	next.Generation++
	next.ActiveID, next.ActiveGeneration = nextID, nextGeneration
	next.ActiveFileID = next.Reserves[0].FileID
	next.Reserves[0], next.Reserves[1] = next.Reserves[1], reserveDescriptor{}
	next.DurableSegmentID, next.DurableOffset = nextID, segmentHeaderBytes
	next.Segments = next.Segments[:len(next.Segments)+1]
	next.Segments[len(next.Segments)-1] = pending
	e.reclaimAfter = e.reclaimAfter[:len(e.reclaimAfter)+1]
	e.reclaimAfter[len(e.reclaimAfter)-1] = 0
	if err = l.publish(next); err != nil {
		_ = nextFile.Close()
		return l.poison(err)
	}
	old := l.active
	oldActiveReader := e.activeReader
	frozenEvents := l.events
	frozenBuild := e.activeBuild
	frozenBuild.lastSequence = e.sequence
	e.activeBuild, e.spareBuild = e.spareBuild, nil
	l.events, l.eventSpare = l.eventSpare[:0], nil
	l.active, l.activeOffset, l.records, l.state = nextFile, segmentHeaderBytes, 0, next
	l.reserveFiles[0], l.reserveFiles[1] = l.reserveFiles[1], nil
	if l.activeHash == nil {
		l.activeHash = sha256.New()
	} else {
		l.activeHash.Reset()
	}
	prefix := marshalSegmentPrefix(nextHeader, e.authKey)
	_, _ = l.activeHash.Write(prefix[:])
	e.readerMu.Lock()
	e.ensureReaderCondLocked()
	e.activeReader = &segmentReader{id: nextID, generation: nextGeneration, file: nextFile, state: segmentReaderAccepting}
	closeOldNow := true
	if oldActiveReader != nil {
		oldActiveReader.state = segmentReaderDetached
		oldActiveReader.detached.Store(true)
		if oldActiveReader.leases.Load() != 0 {
			e.detachedReaders = append(e.detachedReaders, oldActiveReader)
			closeOldNow = false
		} else {
			oldActiveReader.state = segmentReaderEmpty
			oldActiveReader.file = nil
		}
	}
	e.readerMu.Unlock()
	if closeOldNow {
		if err = old.Close(); err != nil {
			return l.poison(err)
		}
	}
	if hook != nil {
		if err = hook(RotationPendingMetadataPublished); err != nil {
			return l.poison(err)
		}
	}
	e.sealGen++
	e.sealPending = true
	e.sealErr = nil
	e.sealRequests <- sealRequest{base: next, pending: pending, events: frozenEvents, hook: hook, build: frozenBuild}
	return nil
}

func (e *Engine) finishFrozenSeal(base metadataState, pending SegmentMeta, events []segmentEvent, build *segmentBuildArena, hook func(RotationPhase) error, deferMaintenance bool) (result error) {
	e.metadataMu.Lock()
	defer e.metadataMu.Unlock()
	if build == nil {
		return ErrBounds
	}
	if build.lastSequence < pending.Records {
		return ErrCorrupt
	}
	if e.sealBuildHookTest != nil {
		e.sealBuildHookTest()
	}
	builderLog := &Log{dir: e.log.dir, state: base, authKey: e.authKey, events: events}
	builderLog.state.ActiveID, builderLog.state.ActiveGeneration = pending.ID, pending.Generation
	builder := &Engine{log: builderLog, groups: make(map[uint64]*engineGroup, len(build.groups)), sequence: build.lastSequence, authKey: e.authKey, sealSummaryOverride: make(map[uint64]sealedRunSummary, len(build.groups))}
	for i := range build.groups {
		item := build.groups[i]
		final := item.Final
		builder.sealSummaryOverride[item.GroupID] = final
		builder.groups[item.GroupID] = &engineGroup{id: item.GroupID, GroupState: GroupState{Hard: final.Hard, TruncateIndex: final.TruncateIndex, TruncateTerm: final.TruncateTerm, Checkpoint: final.Checkpoint, NodeIncarnation: final.NodeIncarnation, ReadyID: final.ReadyID, ReadyDigest: final.ReadyDigest, ReadyWaveID: final.ReadyWaveID}, lastIndex: final.LastIndex, lastTerm: final.LastTerm, latestWaveID: final.LatestWaveID, latestWaveDigest: final.LatestWaveDigest, latestWaveSequence: final.LatestWaveSequence}
	}
	for i := range events {
		event := events[i]
		group := builder.groups[event.GroupID]
		if group == nil {
			continue
		}
		switch event.Kind {
		case RecordTruncateSuffix:
			cut := findEntryIndexGE(group.Entries, event.Index)
			group.Entries = group.Entries[:cut]
		case eventPrefix, eventCheckpoint:
			cut := findEntryIndexGT(group.Entries, event.Index)
			group.Entries = group.Entries[cut:]
		case eventWaveEntry, eventWaveEntryConf, eventWaveEntryConfV2, eventBlobEntry, eventBlobEntryConf, eventBlobEntryConfV2:
			entryType, ok := typeForEventKind(event.Kind)
			if !ok {
				return ErrCorrupt
			}
			group.Entries = append(group.Entries, EntryLocation{SegmentID: pending.ID, Offset: event.Offset, Bytes: event.Bytes, Index: event.Index, Term: event.Term, Type: entryType, DataOffset: event.DataOffset, DataBytes: event.DataBytes, BatchID: WaveID(event.Reference), ExtentID: event.ReadyID})
		}
	}
	index, topBytes, err := builder.marshalEngineSealedIndex(pending.Bytes)
	if err != nil {
		return err
	}
	if pending.Bytes > base.SegmentCapacity || uint64(len(index)) > base.SegmentCapacity-pending.Bytes || segmentFooterBytes > base.SegmentCapacity-pending.Bytes-uint64(len(index)) {
		return ErrBounds
	}
	header, err := unmarshalSealedIndexHeader(index[:sealedIndexHeaderBytes])
	if err != nil {
		return err
	}
	runs, err := decodeSealedDirectory(index[sealedIndexHeaderBytes:topBytes], header)
	if err != nil {
		return err
	}
	pendingPath := segmentPath(e.log.dir, pending.FileID)
	if e.sealOpenHookTest != nil {
		e.sealOpenHookTest(pendingPath)
	}
	f, err := os.OpenFile(pendingPath, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err = f.Truncate(int64(pending.Bytes)); err == nil {
		_, err = f.WriteAt(index, int64(pending.Bytes))
	}
	footer := segmentFooter{ID: pending.ID, Generation: pending.Generation, Records: pending.Records, DataBytes: pending.Bytes, Hash: pending.Hash, IndexOffset: pending.Bytes, IndexBytes: uint64(len(index)), Events: uint64(len(events))}
	segmentIdentity := segmentHeader{ID: pending.ID, Generation: pending.Generation, PreviousID: pending.ID - 1, PreviousHash: pending.PreviousHash, LogID: base.LogID, FileID: pending.FileID, Capacity: base.SegmentCapacity}
	footer.Auth = segmentSealedMetadataMAC(e.authKey, segmentIdentity, index[:topBytes], footer)
	footerBytes := marshalSegmentFooter(footer)
	if err == nil {
		if e.recoveryIO != nil {
			e.recoveryIO.pendingSealBytes += uint64(len(index) + len(footerBytes))
		}
		_, err = f.WriteAt(footerBytes, int64(pending.Bytes)+int64(len(index)))
	}
	if err == nil {
		err = pageio.DataSync(f)
	}
	if err == nil && hook != nil {
		err = hook(RotationSealedSynced)
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if hook != nil {
		err = hook(RotationSealFileClosed)
	}
	if err != nil {
		return err
	}
	sealed := pending
	sealed.State = SegmentSealed
	sealed.IndexOffset, sealed.IndexBytes = pending.Bytes, uint64(len(index))
	sealed.Bytes = pending.Bytes + uint64(len(index)) + segmentFooterBytes
	recordSegment := sealed
	recordSegment.PreviousHash, recordSegment.FileID = [32]byte{}, fileID{}
	record := catalogRecord{Kind: catalogSeal, Segment: recordSegment, FileID: sealed.FileID}
	nextGeneration := e.log.metadata.slot.Generation + 1
	predictedTail, predictedHash, previewErr := e.log.metadata.previewRecord(record, nextGeneration)
	if previewErr != nil {
		return previewErr
	}
	var checkpointID fileID
	var checkpointHash [32]byte
	var checkpointCandidate catalogCheckpoint
	if suffix := (predictedTail - max(uint64(metadataCatalogStart), e.log.metadata.slot.CheckpointTail)) / catalogRecordBytes; !deferMaintenance && suffix >= catalogCheckpointSoftRecords {
		if e.recoveryIO != nil {
			e.recoveryIO.maintenanceCheckpointAttempts++
		}
		checkpointID = derivedCheckpointID(e.authKey, base.LogID, nextGeneration, predictedTail, predictedHash, base.AnchorID, base.AnchorGeneration, base.AnchorHash, checkpointRoleOrdinary)
		checkpointCandidate = catalogCheckpoint{ID: checkpointID, LogID: base.LogID, Generation: nextGeneration, Tail: predictedTail, CatalogHash: predictedHash, AnchorID: base.AnchorID, AnchorGeneration: base.AnchorGeneration, AnchorHash: base.AnchorHash, Segments: base.Segments, Final: sealed, BaseSequence: e.sealedSequence, GroupIDs: e.sealedSummaryOrder, GroupSummaries: e.sealedSummaries}
		checkpointHash, err = catalogCheckpointWriter(e.log.dir, checkpointCandidate, e.authKey)
		// Checkpoint creation is capacity maintenance, not log corruption. The
		// seal remains publishable through the exact bounded suffix limit; a
		// later Rotate backpressures before mutation if maintenance stays down.
		if err != nil {
			if checkpointHash != ([32]byte{}) {
				cleanupUnpublishedCheckpoint(e.log.dir, checkpointCandidate, checkpointHash, e.authKey)
			}
			checkpointID, checkpointHash = fileID{}, [32]byte{}
		}
	}
	// Reserve preparation is deliberately outside metaMu: physical allocation,
	// file sync, and directory sync must never stall active appends or reads.
	// Failure is capacity backpressure for the next Rotate, not corruption of this seal.
	var reserveFile *os.File
	var reserve reserveDescriptor
	var reserveErr error
	if !deferMaintenance {
		if e.recoveryIO != nil {
			e.recoveryIO.maintenanceReserveAttempts++
		}
		reserveFile, reserve, reserveErr = prepareReserve(e.log.dir, e.log.state.SegmentCapacity, e.log.state.LogID, e.authKey)
	}
	var grownSegments []SegmentMeta
	var grownFences []uint64
	if !deferMaintenance && len(e.log.state.Segments) == cap(e.log.state.Segments) {
		capacity := max(256, cap(e.log.state.Segments)*2)
		grownSegments = make([]SegmentMeta, len(e.log.state.Segments), capacity)
		copy(grownSegments, e.log.state.Segments)
		grownFences = make([]uint64, len(e.log.state.Segments), capacity)
	}
	e.metaMu.RLock()
	segmentsLen := len(e.log.state.Segments)
	validPending := segmentsLen > 0 && e.log.state.Segments[segmentsLen-1] == pending
	nextSlot := e.log.metadata.slot
	e.metaMu.RUnlock()
	if !validPending {
		if reserveFile != nil {
			cleanupUnpublishedFile(reserveFile, segmentPath(e.log.dir, reserve.FileID), e.log.dir)
		}
		if checkpointHash != ([32]byte{}) {
			cleanupUnpublishedCheckpoint(e.log.dir, checkpointCandidate, checkpointHash, e.authKey)
		}
		return ErrCorrupt
	}
	nextSlot.Generation++
	nextSlot.HasPending = false
	nextSlot.Pending = pendingDescriptor{}
	withoutCheckpoint := nextSlot
	reserveIndex := -1
	if reserveErr == nil {
		for i := range nextSlot.Reserves {
			if !nextSlot.Reserves[i].Ready {
				nextSlot.Reserves[i], reserveIndex = reserve, i
				break
			}
		}
	}
	if checkpointID != (fileID{}) {
		nextSlot.PreviousCheckpointID = nextSlot.CheckpointID
		nextSlot.PreviousCheckpointTail = nextSlot.CheckpointTail
		nextSlot.PreviousCheckpointHash = nextSlot.CheckpointHash
		nextSlot.CheckpointID = [16]byte(checkpointID)
		nextSlot.CheckpointTail = predictedTail
		nextSlot.CheckpointHash = checkpointHash
	}
	var prepared preparedMetadataPublish
	if prepared, err = e.log.metadata.prepareAndSync(nextSlot, &record); err != nil && errors.Is(err, errCheckpointRetirementCapacity) && checkpointID != (fileID{}) {
		// A full checkpoint-retirement queue must not strand the sealed segment:
		// publish the catalog record without advancing the optional checkpoint
		// when the normal suffix/ring admission still permits it. The helper runs
		// before catalog writes, so this retry cannot duplicate the record.
		cleanupUnpublishedCheckpoint(e.log.dir, checkpointCandidate, checkpointHash, e.authKey)
		checkpointID, checkpointHash = fileID{}, [32]byte{}
		nextSlot = withoutCheckpoint
		prepared, err = e.log.metadata.prepareAndSync(nextSlot, &record)
	}
	if err != nil {
		if reserveFile != nil {
			cleanupUnpublishedFile(reserveFile, segmentPath(e.log.dir, reserve.FileID), e.log.dir)
		}
		if checkpointHash != ([32]byte{}) {
			cleanupUnpublishedCheckpoint(e.log.dir, checkpointCandidate, checkpointHash, e.authKey)
		}
		return err
	}
	var unusedReserveFile *os.File
	var unusedReservePath, unusedReserveDir string
	e.metaMu.Lock()
	e.log.metadata.commitPublished(prepared)
	if hook != nil {
		e.metaMu.Unlock()
		if err = hook(RotationSealedMetadataPublished); err != nil {
			if reserveFile != nil {
				_ = reserveFile.Close()
			}
			return err
		}
		e.metaMu.Lock()
	}
	state := e.log.state
	if grownSegments != nil {
		copy(grownFences, e.reclaimAfter)
		e.reclaimAfter = grownFences
		state.Segments = grownSegments
	}
	state.Generation = nextSlot.Generation
	state.Segments[len(state.Segments)-1] = sealed
	if reserveIndex >= 0 {
		state.Reserves[reserveIndex] = reserve
		e.log.reserveFiles[reserveIndex] = reserveFile
	} else if reserveFile != nil {
		unusedReserveFile = reserveFile
		unusedReservePath = segmentPath(e.log.dir, reserve.FileID)
		unusedReserveDir = e.log.dir
	}
	e.log.state = state
	if deferMaintenance {
		e.log.metadata.needsHealing = true
	}
	for i := range runs {
		run := runs[i]
		e.recordSealedSummary(run.GroupID, run.Summary, header.LastSequence)
		group := e.groups[run.GroupID]
		if group == nil {
			continue
		}
		first, last := uint64(0), uint64(0)
		for j := range group.Entries {
			if group.Entries[j].SegmentID == pending.ID {
				if first == 0 {
					first = group.Entries[j].Index
				}
				last = group.Entries[j].Index
			}
		}
		if first != 0 {
			first, last = max(first, run.First), min(last, run.Last)
			if first <= last {
				group.addSealedRun(sealedRunRef{SegmentID: pending.ID, GroupID: run.GroupID, First: first, Last: last, RouteFirst: run.First, RouteLast: run.Last, DescriptorBase: pending.Bytes + uint64(header.DescriptorOffset) + run.DescriptorOrdinal*sealedRouteDescriptorBytes, DescriptorCount: run.DescriptorCount, BlockEntries: run.BlockEntries, ExtentOffset: run.ExtentOffset, ExtentBytes: run.ExtentBytes, Inline: run.Inline})
			}
		}
		kept := group.Entries[:0]
		for j := range group.Entries {
			if group.Entries[j].SegmentID != pending.ID {
				kept = append(kept, group.Entries[j])
			}
		}
		group.Entries = kept
	}
	if e.liveSealed[pending.ID] == 0 {
		e.setReclaimFence(pending.ID, header.LastSequence)
	}
	// The frozen arena becomes the spare unless a Reserve during the seal
	// already installed one sized to the current reservation.
	if cap(e.log.eventSpare) != cap(e.log.events) {
		e.log.eventSpare = events[:0]
	}
	build.clear()
	if e.spareBuild == nil || cap(e.spareBuild.groups) < cap(build.groups) {
		e.spareBuild = build
	}
	if needed := min(len(e.groups), cap(e.log.events)); cap(e.spareBuild.groups) < needed {
		e.spareBuild = &segmentBuildArena{
			groups: make([]segmentGroupBuild, 0, entryArenaCapacity(needed, cap(e.log.events))),
		}
	}
	e.metaMu.Unlock()
	if unusedReserveFile != nil {
		cleanupUnpublishedFile(unusedReserveFile, unusedReservePath, unusedReserveDir)
	}
	return nil
}

// runMetadataMaintenance is the serial sealer's autonomous capacity lane.
// It performs all physical allocation/checkpoint I/O without metaMu and only
// holds the mutex for the fixed-size authenticated slot publication.
func (e *Engine) runMetadataMaintenance() {
	e.metaMu.Lock()
	if e.log != nil && e.log.metadata != nil && (e.log.metadata.slot.ReclaimPhase != reclaimNone || e.log.metadata.slot.RetiredCheckpointCount != 0) {
		if e.cleanupTicket != nil || e.maintenanceBusy || e.sealPending || e.log.usable() != nil || e.log.metadata.slot.HasPending {
			e.metaMu.Unlock()
			return
		}
		e.metaMu.Unlock()
		_, _ = e.beginReclaim()
		return
	}
	if e.cleanupTicket != nil || e.maintenanceBusy || e.log == nil || e.log.usable() != nil || e.log.metadata == nil || e.log.metadata.slot.HasPending {
		e.metaMu.Unlock()
		return
	}
	limit := min(e.reclaimMaxSegments, maxRetiredSegments)
	cut, reclaimedBytes := 0, uint64(0)
	for cut < len(e.log.state.Segments) && cut < limit {
		segment := e.log.state.Segments[cut]
		if segment.State != SegmentSealed || cut >= len(e.reclaimAfter) || e.liveSealed[segment.ID] != 0 || e.reclaimAfter[cut] == 0 || e.reclaimAfter[cut] > e.sealedSequence {
			break
		}
		if reclaimedBytes > ^uint64(0)-segment.Bytes {
			break
		}
		reclaimedBytes += segment.Bytes
		cut++
	}
	if reclaimThresholdReachedWithMinimum(cut, limit, reclaimedBytes, e.log.state.SegmentCapacity, e.reclaimMinSegments) {
		e.metaMu.Unlock()
		_, _ = e.beginReclaim()
		return
	}
	missing := [2]bool{}
	needsHealing := e.log.metadata.needsHealing
	needWork := needsHealing || catalogSuffixRecords(e.log.metadata.slot) >= catalogCheckpointSoftRecords || len(e.log.state.Segments) == cap(e.log.state.Segments)
	for i := range missing {
		missing[i] = !e.log.metadata.slot.Reserves[i].Ready || e.log.reserveFiles[i] == nil
		needWork = needWork || missing[i]
	}
	if !needWork {
		e.metaMu.Unlock()
		return
	}
	e.maintenanceBusy = true
	baseSlot := e.log.metadata.slot
	segments := e.log.state.Segments
	dir, logID, capacity := e.log.dir, e.log.state.LogID, e.log.state.SegmentCapacity
	e.metaMu.Unlock()
	var grownSegments []SegmentMeta
	var grownFences []uint64
	if len(segments) == cap(segments) {
		grownCapacity := max(256, cap(segments)*2)
		grownSegments = make([]SegmentMeta, len(segments), grownCapacity)
		copy(grownSegments, segments)
		grownFences = make([]uint64, len(segments), grownCapacity)
	}

	var reserveFiles [2]*os.File
	var reserves [2]reserveDescriptor
	for i := range missing {
		if missing[i] {
			reserveFiles[i], reserves[i], _ = prepareReserve(dir, capacity, logID, e.authKey)
		}
	}
	var checkpointID fileID
	var checkpointHash [32]byte
	var checkpointCandidate catalogCheckpoint
	if needsHealing || catalogSuffixRecords(baseSlot) >= catalogCheckpointSoftRecords {
		candidateID := derivedCheckpointID(e.authKey, logID, baseSlot.Generation, baseSlot.CatalogTail, baseSlot.CatalogHash, baseSlot.AnchorID, baseSlot.AnchorGeneration, baseSlot.AnchorHash, checkpointRoleOrdinary)
		checkpointCandidate = catalogCheckpoint{ID: candidateID, LogID: logID, Generation: baseSlot.Generation, Tail: baseSlot.CatalogTail, CatalogHash: baseSlot.CatalogHash, AnchorID: baseSlot.AnchorID, AnchorGeneration: baseSlot.AnchorGeneration, AnchorHash: baseSlot.AnchorHash, Segments: segments, BaseSequence: e.sealedSequence, GroupIDs: e.sealedSummaryOrder, GroupSummaries: e.sealedSummaries}
		if digest, writeErr := catalogCheckpointWriter(dir, checkpointCandidate, e.authKey); writeErr == nil {
			checkpointID, checkpointHash = candidateID, digest
		}
	}

	e.metadataMu.Lock()
	defer e.metadataMu.Unlock()
	e.metaMu.RLock()
	slotChanged := e.log.metadata.slot.Generation != baseSlot.Generation || e.log.metadata.slot.CatalogTail != baseSlot.CatalogTail
	e.metaMu.RUnlock()
	if slotChanged {
		e.metaMu.Lock()
		e.maintenanceBusy = false
		e.metaMu.Unlock()
		for i := range reserveFiles {
			if reserveFiles[i] != nil {
				cleanupUnpublishedFile(reserveFiles[i], segmentPath(dir, reserves[i].FileID), dir)
			}
		}
		if checkpointHash != ([32]byte{}) {
			cleanupUnpublishedCheckpoint(dir, checkpointCandidate, checkpointHash, e.authKey)
		}
		return
	}
	next := baseSlot
	changed := false
	for i := range reserveFiles {
		if reserveFiles[i] != nil && missing[i] {
			next.Reserves[i] = reserves[i]
			changed = true
		}
	}
	withoutCheckpoint := next
	if checkpointID != (fileID{}) {
		next.PreviousCheckpointID, next.PreviousCheckpointTail, next.PreviousCheckpointHash = next.CheckpointID, next.CheckpointTail, next.CheckpointHash
		next.CheckpointID, next.CheckpointTail, next.CheckpointHash = [16]byte(checkpointID), next.CatalogTail, checkpointHash
		changed = true
	}
	if !changed {
		e.metaMu.Lock()
		e.maintenanceBusy = false
		if grownSegments != nil {
			copy(grownFences, e.reclaimAfter)
			e.log.state.Segments = grownSegments
			e.reclaimAfter = grownFences
		}
		e.metaMu.Unlock()
		return
	}
	next.Generation++
	prepared, err := e.log.metadata.prepareAndSync(next, nil)
	if err != nil && errors.Is(err, errCheckpointRetirementCapacity) && checkpointID != (fileID{}) {
		// Keep reserve maintenance progressing when only the optional checkpoint
		// retirement queue is full. The unchanged catalog suffix remains bounded;
		// a later maintenance turn can retry the checkpoint after queue cleanup.
		cleanupUnpublishedCheckpoint(dir, checkpointCandidate, checkpointHash, e.authKey)
		checkpointID, checkpointHash = fileID{}, [32]byte{}
		next = withoutCheckpoint
		next.Generation++
		prepared, err = e.log.metadata.prepareAndSync(next, nil)
	}
	if err != nil {
		for i := range reserveFiles {
			if reserveFiles[i] != nil {
				cleanupUnpublishedFile(reserveFiles[i], segmentPath(dir, reserves[i].FileID), dir)
			}
		}
		if checkpointHash != ([32]byte{}) {
			cleanupUnpublishedCheckpoint(dir, checkpointCandidate, checkpointHash, e.authKey)
		}
		e.metaMu.Lock()
		e.maintenanceBusy = false
		e.log.poison(err)
		e.metaMu.Unlock()
		return
	}
	e.metaMu.Lock()
	e.log.metadata.commitPublished(prepared)
	e.maintenanceBusy = false
	if grownSegments != nil {
		copy(grownFences, e.reclaimAfter)
		e.log.state.Segments = grownSegments
		e.reclaimAfter = grownFences
	}
	e.log.state.Generation = next.Generation
	for i := range reserveFiles {
		if reserveFiles[i] != nil && missing[i] {
			e.log.reserveFiles[i] = reserveFiles[i]
			e.log.state.Reserves[i] = reserves[i]
		}
	}
	e.metaMu.Unlock()
}
