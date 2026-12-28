package distributedtxn

import (
	"bytes"
	"errors"
	"io"
	"os"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func writeAndSyncJournalBuf(file *os.File, buf []byte, syncHook func(*os.File) error) error {
	n, err := file.Write(buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	if err == nil {
		if syncHook != nil {
			err = syncHook(file)
		} else {
			err = pageio.DataSync(file)
		}
	}
	return err
}

func (j *Journal) writeEntryLocked(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) error {
	if j.closed || j.closing {
		return ErrJournalClosed
	}
	if j.sticky != nil {
		return j.sticky
	}
	payloadBytes := uint64(len(payload))
	entryBytes := uint64(journalEntryHeaderBytes) + payloadBytes + 4
	if j.retainedBytes > MaxRetainedJournalBytes ||
		entryBytes > MaxRetainedJournalBytes-j.retainedBytes ||
		entryBytes > uint64(^uint(0)>>1) || payloadBytes > MaxTargetRecordBytes {
		return ErrTooLarge
	}
	j.directBuf = appendJournalEntry(j.directBuf[:0], kind, state, revision, id, payload)
	written := int64(len(j.directBuf))
	j.ensurePreallocLocked(j.file, len(j.directBuf))
	err := writeAndSyncJournalBuf(j.file, j.directBuf, j.syncHook)
	if cap(j.directBuf) > maxRetainedJournalBufBytes {
		j.directBuf = nil
	}
	if err != nil {
		j.sticky = errors.Join(ErrOutcomeUnknown, err)
		return j.sticky
	}
	j.fileOffset += written
	j.retainedBytes += entryBytes
	return nil
}

func (j *Journal) waitForWriteGateLocked(id ID, entryBytes uint64) error {
	for {
		if j.closed || j.closing {
			return ErrJournalClosed
		}
		if j.sticky != nil {
			return j.sticky
		}
		if j.draining {
			ch := j.compactDone
			if ch == nil {
				ch = make(chan struct{})
				j.compactDone = ch
			}
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		if ch := j.inFlightChanLocked(id); ch != nil {
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		if j.pendingBatch != nil && len(j.pendingBuf) > 0 &&
			(uint64(len(j.pendingBuf)) >= maxGroupCommitBatchBytes ||
				entryBytes > maxGroupCommitBatchBytes-uint64(len(j.pendingBuf))) {
			ch := j.pendingBatch.done
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		return nil
	}
}

func (j *Journal) waitForTargetStageGateLocked(id ID, entryBytes uint64, bucketBits uint8, scopes []IntentScope) error {
	for {
		if err := j.waitForWriteGateLocked(id, entryBytes); err != nil {
			return err
		}
		if ch := j.inFlightTargetConflictLocked(bucketBits, scopes); ch != nil {
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		return nil
	}
}

func (j *Journal) inFlightTargetConflictLocked(bucketBits uint8, access []IntentScope) chan struct{} {
	for i := range j.inFlightTargets {
		t := &j.inFlightTargets[i]
		if len(t.scopes) == 0 || len(access) == 0 || t.bucketBits != bucketBits {
			return t.done
		}
		if scopesOverlap(t.scopes, access) {
			return t.done
		}
	}
	return nil
}

func (j *Journal) inFlightChanLocked(id ID) chan struct{} {
	if j.inFlightIDMap != nil {
		return j.inFlightIDMap[id]
	}
	for i := range j.inFlightIDs {
		if j.inFlightIDs[i].id == id {
			return j.inFlightIDs[i].done
		}
	}
	return nil
}

func (j *Journal) addInFlightIDLocked(id ID, done chan struct{}) {
	if j.inFlightIDMap != nil {
		j.inFlightIDMap[id] = done
		return
	}
	j.inFlightIDs = append(j.inFlightIDs, inFlightIDEntry{id: id, done: done})
	if len(j.inFlightIDs) > journalInFlightLinearCap {
		m := make(map[ID]chan struct{}, len(j.inFlightIDs)*2)
		for i := range j.inFlightIDs {
			m[j.inFlightIDs[i].id] = j.inFlightIDs[i].done
		}
		j.inFlightIDMap = m
		clear(j.inFlightIDs)
		j.inFlightIDs = j.inFlightIDs[:0]
	}
}

func (j *Journal) removeInFlightIDsLocked(ops []journalCommitOp) {
	if j.inFlightOps <= 0 {
		if len(j.inFlightIDs) > 0 {
			clear(j.inFlightIDs)
			j.inFlightIDs = j.inFlightIDs[:0]
		}
		if j.inFlightIDMap != nil {
			clear(j.inFlightIDMap)
			j.inFlightIDMap = nil
		}
		return
	}
	if j.inFlightIDMap != nil {
		for i := range ops {
			delete(j.inFlightIDMap, ops[i].id)
		}
		return
	}
	if len(j.inFlightIDs) == 0 || len(ops) == 0 {
		return
	}
	// Each flushed batch sits as a prefix or subset of inFlightIDs.
	write := 0
	for i := range j.inFlightIDs {
		id := j.inFlightIDs[i].id
		removed := false
		for k := range ops {
			if ops[k].id == id {
				removed = true
				break
			}
		}
		if !removed {
			j.inFlightIDs[write] = j.inFlightIDs[i]
			write++
		}
	}
	clear(j.inFlightIDs[write:])
	j.inFlightIDs = j.inFlightIDs[:write]
}

func (j *Journal) removeInFlightTargetsLocked(done chan struct{}) {
	if len(j.inFlightTargets) == 0 {
		return
	}
	write := 0
	for i := range j.inFlightTargets {
		if j.inFlightTargets[i].done == done {
			continue
		}
		j.inFlightTargets[write] = j.inFlightTargets[i]
		write++
	}
	clear(j.inFlightTargets[write:])
	j.inFlightTargets = j.inFlightTargets[:write]
}

func (j *Journal) drainInFlightLocked() {
	for j.flushing || j.inFlightOps > 0 || j.pendingBatch != nil {
		ch := j.drainCh
		if ch == nil {
			ch = make(chan struct{})
			j.drainCh = ch
		}
		j.mu.Unlock()
		<-ch
		j.mu.Lock()
	}
}

func (j *Journal) commitOpAndUnlock(
	op journalCommitOp,
	state byte,
	revision uint64,
	payload []byte,
) error {
	payloadBytes := uint64(len(payload))
	entryBytes := uint64(journalEntryHeaderBytes) + payloadBytes + 4
	totalRetained := j.retainedBytes + j.pendingRetainedBytes
	if totalRetained < j.retainedBytes ||
		totalRetained > MaxRetainedJournalBytes ||
		entryBytes > MaxRetainedJournalBytes-totalRetained ||
		entryBytes > uint64(^uint(0)>>1) ||
		payloadBytes > MaxTargetRecordBytes {
		j.mu.Unlock()
		return ErrTooLarge
	}
	op.entryBytes = entryBytes

	batch := j.pendingBatch
	isFirstInBatch := false
	if batch == nil {
		batch = &journalCommitBatch{
			done: make(chan struct{}),
		}
		if j.flushing {
			batch.lead = make(chan struct{}, 1)
		}
		j.pendingBatch = batch
		isFirstInBatch = true
	}

	j.pendingBuf = appendJournalEntry(j.pendingBuf, op.kind, state, revision, op.id, payload)
	j.pendingOps = append(j.pendingOps, op)
	j.pendingLen.Store(int32(len(j.pendingOps)))

	j.inFlightOps++
	j.pendingRetainedBytes += entryBytes
	j.pendingControlReserve += op.reserve
	j.pendingManifestBytes += op.manifest
	j.addInFlightIDLocked(op.id, batch.done)
	if op.kind == journalTargetStage {
		j.inFlightTargets = append(j.inFlightTargets, inFlightTargetScope{
			id:         op.id,
			bucketBits: op.bucketBits,
			scopes:     op.scopes,
			done:       batch.done,
		})
	}

	if !j.flushing {
		j.flushing = true
		return j.flushPendingAsLeaderLocked()
	}

	j.mu.Unlock()
	if isFirstInBatch {
		<-batch.lead
		j.mu.Lock()
		return j.flushPendingAsLeaderLocked()
	}
	<-batch.done
	return batch.err
}

func (j *Journal) ensurePreallocLocked(file *os.File, writeBytes int) {
	if file == nil || writeBytes <= 0 {
		return
	}
	if j.preallocFile != file {
		j.preallocFile = file
		if st, err := file.Stat(); err == nil {
			j.fileOffset = st.Size()
			j.preallocEnd = st.Size()
		} else {
			return
		}
	}
	need := j.fileOffset + int64(writeBytes)
	if need <= j.preallocEnd {
		return
	}
	target := ((need + journalPreallocChunkBytes - 1) / journalPreallocChunkBytes) * journalPreallocChunkBytes
	if err := storeio.PreallocateFile(file, target); err == nil {
		j.preallocEnd = target
	}
}

func (j *Journal) waitGroupCommitBurst(targetFollowers int) {
	if targetFollowers <= 0 || j.closingFlag.Load() || int(j.pendingLen.Load()) >= targetFollowers {
		return
	}
	deadline := time.Now().Add(journalGroupCommitBurstWait)
	var backoff cpuwait.Backoff
	for spin := 0; ; spin++ {
		if j.closingFlag.Load() || int(j.pendingLen.Load()) >= targetFollowers || !time.Now().Before(deadline) {
			return
		}
		if spin < 32 {
			backoff.Spin()
		} else {
			time.Sleep(20 * time.Microsecond)
		}
	}
}

func (j *Journal) flushPendingAsLeaderLocked() error {
	// After a multi-writer wave, wait briefly (no background goroutine) so
	// staggered siblings join this single F_FULLFSYNC batch. Adds zero delay
	// on single-writer workloads where lastBatchSize < 2.
	if prev := int(j.lastBatchSize.Load()); prev >= 2 && !j.closing && !j.closed && j.sticky == nil {
		target := prev
		if target > journalGroupCommitMaxBatch {
			target = journalGroupCommitMaxBatch
		}
		j.mu.Unlock()
		j.waitGroupCommitBurst(target)
		j.mu.Lock()
	}

	batch := j.pendingBatch
	j.pendingBatch = nil
	j.flushBuf, j.pendingBuf = j.pendingBuf, j.flushBuf[:0]
	j.flushOps, j.pendingOps = j.pendingOps, j.flushOps[:0]
	j.pendingLen.Store(0)
	batchLen := len(j.flushOps)

	var err error
	if j.sticky != nil {
		err = j.sticky
	} else {
		file := j.file
		syncHook := j.syncHook
		buf := j.flushBuf
		j.ensurePreallocLocked(file, len(buf))
		j.mu.Unlock()

		err = writeAndSyncJournalBuf(file, buf, syncHook)

		j.mu.Lock()
		if err != nil {
			j.sticky = errors.Join(ErrOutcomeUnknown, err)
			err = j.sticky
		} else {
			j.fileOffset += int64(len(buf))
			j.gcSyncs.Add(1)
		}
	}

	if batchLen > 0 {
		j.gcBatches.Add(1)
		j.gcOps.Add(uint64(batchLen))
		for {
			cur := j.gcMaxBatch.Load()
			if uint64(batchLen) <= cur || j.gcMaxBatch.CompareAndSwap(cur, uint64(batchLen)) {
				break
			}
		}
		if batchLen >= 2 {
			j.lastBatchSize.Store(int32(batchLen))
		} else {
			j.lastBatchSize.Store(0)
		}
	}

	ops := j.flushOps
	var batchRetained, batchReserve, batchManifest uint64
	for i := range ops {
		batchRetained += ops[i].entryBytes
		batchReserve += ops[i].reserve
		batchManifest += ops[i].manifest
	}
	j.inFlightOps -= len(ops)
	j.removeInFlightIDsLocked(ops)
	j.pendingRetainedBytes -= batchRetained
	j.pendingControlReserve -= batchReserve
	j.pendingManifestBytes -= batchManifest
	j.removeInFlightTargetsLocked(batch.done)

	if err != nil {
		batch.err = err
	} else {
		j.retainedBytes += batchRetained
		for i := range ops {
			j.applyCommittedOpLocked(&ops[i])
		}
	}

	clear(j.flushOps)
	j.flushOps = j.flushOps[:0]
	if cap(j.flushOps) > maxRetainedJournalOps {
		j.flushOps = nil
	}
	if cap(j.flushBuf) > maxRetainedJournalBufBytes {
		j.flushBuf = nil
	}

	close(batch.done)

	if next := j.pendingBatch; next != nil {
		next.lead <- struct{}{}
	} else {
		j.flushing = false
		if j.inFlightOps == 0 && j.drainCh != nil {
			close(j.drainCh)
			j.drainCh = nil
		}
	}

	j.mu.Unlock()
	return batch.err
}

func (j *Journal) applyCommittedOpLocked(op *journalCommitOp) {
	switch op.kind {
	case journalCoordinatorStage:
		j.coordinators[op.id] = &journalRecord{
			status: op.status,
			stage:  bytes.Clone(op.raw),
		}
		j.coordinators[op.id].renewRecoveryLocked(journalNow())
		j.controlReserve += op.reserve
	case journalManifestSegment:
		manifest := j.manifests[op.id]
		if manifest == nil {
			manifest = &journalManifest{}
			j.manifests[op.id] = manifest
		}
		copy(manifest.lastDistribution[:], op.lastDist[:op.lastDistLen])
		copy(manifest.lastShard[:], op.lastShard[:op.lastShardLen])
		manifest.lastDistributionLen = op.lastDistLen
		manifest.lastShardLen = op.lastShardLen
		manifest.chain = appendManifestChain(manifest.chain, op.segIndex, op.segDigest)
		manifest.targetCount += uint64(op.segTargetCount)
		manifest.encodedBytes += op.manifest
		manifest.segments = append(manifest.segments, bytes.Clone(op.raw))
		j.manifestBytes += op.manifest
		// A segment is its owner's progress.
		j.coordinators[op.id].renewRecoveryLocked(journalNow())
	case journalManifestCoordinatorStage:
		j.coordinators[op.id] = &journalRecord{
			status: op.status, stage: bytes.Clone(op.raw),
			manifest: op.manifestDesc, hasManifest: true,
		}
		j.coordinators[op.id].renewRecoveryLocked(journalNow())
		j.manifests[op.id] = &journalManifest{}
		j.controlReserve += op.reserve
	case journalManifestCoordinatorSeal:
		record := j.coordinators[op.id]
		j.replaceControlReserveLocked(
			record.status.CoordinatorState.controlReserve(true),
			op.coordNext.controlReserve(true),
		)
		record.status.Revision++
		record.status.CoordinatorState = op.coordNext
		record.renewRecoveryLocked(journalNow())
	case journalTargetStage:
		j.targets[op.id] = &journalRecord{
			status: op.status, stage: bytes.Clone(op.raw),
			bucketBits: op.bucketBits, scopes: op.scopes,
		}
		j.controlReserve += op.reserve
		j.addBarrierLocked(op.id, op.bucketBits, op.scopes)
	case journalCoordinatorTransition:
		record := j.coordinators[op.id]
		j.replaceControlReserveLocked(
			record.status.CoordinatorState.controlReserve(record.hasManifest),
			op.coordNext.controlReserve(record.hasManifest),
		)
		record.status.Revision++
		record.status.CoordinatorState = op.coordNext
		if op.coordNext == CoordinatorRetired {
			j.releaseManifestLocked(op.id)
		}
	case journalTargetTransition:
		record := j.targets[op.id]
		j.replaceControlReserveLocked(
			record.status.TargetState.controlReserve(),
			op.targetNext.controlReserve(),
		)
		record.status.Revision++
		record.status.TargetState = op.targetNext
		if op.targetNext == TargetAborted || op.targetNext == TargetReleased {
			j.removeBarrierLocked(op.id)
		}
	case journalTargetFence:
		j.targets[op.id] = &journalRecord{status: op.status}
	case journalInteractiveDecision:
		j.applyInteractiveDecisionLocked(op)
	case journalInteractiveDecisionResolved:
		j.applyInteractiveDecisionResolvedLocked(op)
	}
}
