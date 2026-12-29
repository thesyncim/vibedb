package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"slices"
)

func (j *Journal) StageCoordinator(raw []byte) (Status, error) {
	var arena [MaxInlineTargets]TransactionTargetRef
	record, err := OpenCoordinatorInto(raw, arena[:])
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(record.ID, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.coordinators.getOrZero(record.ID); prior != nil {
		status := prior.status
		ok := !prior.hasManifest && prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	reserve := record.State.controlReserve(false)
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	err = j.commitOpAndUnlock(journalCommitOp{
		kind:    journalCoordinatorStage,
		id:      record.ID,
		reserve: reserve,
		status:  status,
		raw:     raw,
	}, byte(record.State), record.Revision, raw)
	if err != nil {
		return Status{}, err
	}
	return status, nil
}

func (j *Journal) validateManifestSegmentAppendLocked(
	id ID, raw []byte, page ManifestPage, usedBytes uint64, conflictErr error,
) (dup bool, err error) {
	coordinator := j.coordinators.getOrZero(id)
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		return false, conflictErr
	}
	manifest := j.manifests.getOrZero(id)
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests.set(id, manifest)
	}
	index := uint64(page.Segment.Index)
	segmentCount := uint64(len(manifest.segments))
	if index < segmentCount {
		if !bytes.Equal(manifest.segments[int(index)], raw) {
			return false, ErrJournalConflict
		}
		return true, nil
	}
	if index != segmentCount || page.Segment.FirstTarget != manifest.targetCount ||
		!manifest.pageWithinDescriptor(page, len(raw), coordinator.manifest) {
		return false, conflictErr
	}
	if usedBytes > MaxActiveManifestBytes ||
		uint64(len(raw)) > MaxActiveManifestBytes-usedBytes {
		return false, ErrTooLarge
	}
	first := &page.Targets[0]
	if manifest.targetCount != 0 && compareIdentityBytes(
		manifest.lastDistribution[:manifest.lastDistributionLen],
		manifest.lastShard[:manifest.lastShardLen],
		first.Distribution, first.Shard,
	) >= 0 {
		return false, ErrCorrupt
	}
	return false, nil
}

func (j *Journal) appendManifestSegmentLocked(
	id ID, raw []byte, segIndex, segTargetCount uint32, segDigest [32]byte,
	lastDist, lastShard []byte,
) {
	manifest := j.manifests.getOrZero(id)
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests.set(id, manifest)
	}
	copy(manifest.lastDistribution[:], lastDist)
	copy(manifest.lastShard[:], lastShard)
	manifest.lastDistributionLen = uint8(len(lastDist))
	manifest.lastShardLen = uint8(len(lastShard))
	manifest.chain = appendManifestChain(manifest.chain, segIndex, segDigest)
	manifest.targetCount += uint64(segTargetCount)
	manifest.encodedBytes += uint64(len(raw))
	manifest.segments = append(manifest.segments, bytes.Clone(raw))
	j.manifestBytes += uint64(len(raw))
}

func (j *Journal) insertCoordinatorLocked(
	status Status, raw []byte, desc ManifestDescriptor, hasManifest bool, reserve uint64,
) {
	rec := &journalRecord{
		status: status, stage: bytes.Clone(raw),
		manifest: desc, hasManifest: hasManifest,
	}
	rec.renewRecoveryLocked(journalNow())
	j.coordinators.set(status.ID, rec)
	if hasManifest && j.manifests.getOrZero(status.ID) == nil {
		j.manifests.set(status.ID, &journalManifest{})
	}
	j.controlReserve += reserve
}

func (j *Journal) advanceCoordinatorLocked(id ID, next CoordinatorState, adjustReserve, renew bool) {
	record := j.coordinators.getOrZero(id)
	if adjustReserve {
		j.replaceControlReserveLocked(
			record.status.CoordinatorState.controlReserve(record.hasManifest),
			next.controlReserve(record.hasManifest),
		)
	}
	record.status.Revision++
	record.status.CoordinatorState = next
	if renew {
		record.renewRecoveryLocked(journalNow())
	}
	if next == CoordinatorRetired {
		j.releaseManifestLocked(id)
	}
}

func (j *Journal) advanceTargetLocked(id ID, next TargetState, adjustReserve bool) {
	record := j.targets.getOrZero(id)
	if adjustReserve {
		j.replaceControlReserveLocked(
			record.status.TargetState.controlReserve(),
			next.controlReserve(),
		)
	}
	record.status.Revision++
	record.status.TargetState = next
	if next == TargetAborted || next == TargetReleased {
		j.removeBarrierLocked(id)
	}
}

// StageManifestSegment durably appends one canonical manifest page. Pages must
// arrive in order; retries of the exact page are idempotent. targets and
// identities are caller scratch and may be reused immediately after return.
func (j *Journal) StageManifestSegment(
	id ID,
	raw []byte,
	targets []TransactionTargetRef, identities []byte,
) (ManifestSegment, error) {
	if id.IsZero() {
		return ManifestSegment{}, ErrCorrupt
	}
	page, err := OpenManifestSegment(raw, targets, identities)
	if err != nil {
		return ManifestSegment{}, err
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return ManifestSegment{}, err
	}
	if !j.admitsDataLocked(len(raw), 0) {
		j.mu.Unlock()
		return ManifestSegment{}, ErrTooLarge
	}
	usedManifest := j.manifestBytes + j.pendingManifestBytes
	if usedManifest < j.manifestBytes {
		usedManifest = MaxActiveManifestBytes + 1
	}
	dup, err := j.validateManifestSegmentAppendLocked(id, raw, page, usedManifest, ErrJournalConflict)
	if err != nil {
		j.mu.Unlock()
		return ManifestSegment{}, err
	}
	if dup {
		j.mu.Unlock()
		return page.Segment, nil
	}
	last := &page.Targets[len(page.Targets)-1]
	op := journalCommitOp{
		kind:           journalManifestSegment,
		id:             id,
		manifest:       uint64(len(raw)),
		raw:            raw,
		segIndex:       page.Segment.Index,
		segTargetCount: page.Segment.TargetCount,
		segDigest:      page.Segment.Digest,
		lastDistLen:    uint8(len(last.Distribution)),
		lastShardLen:   uint8(len(last.Shard)),
	}
	copy(op.lastDist[:], last.Distribution)
	copy(op.lastShard[:], last.Shard)
	if err := j.commitOpAndUnlock(op, 0, uint64(page.Segment.Index)+1, raw); err != nil {
		return ManifestSegment{}, err
	}
	return page.Segment, nil
}

func (manifest *journalManifest) pageWithinDescriptor(
	page ManifestPage,
	rawBytes int,
	descriptor ManifestDescriptor,
) bool {
	if manifest == nil || !descriptor.valid() || rawBytes <= 0 ||
		page.Segment.Index >= descriptor.SegmentCount {
		return false
	}
	nextTargets := manifest.targetCount + uint64(page.Segment.TargetCount)
	nextBytes := manifest.encodedBytes + uint64(rawBytes)
	nextSegments64 := uint64(len(manifest.segments)) + 1
	if nextTargets > descriptor.TargetCount || nextBytes > descriptor.EncodedBytes ||
		nextSegments64 > uint64(descriptor.SegmentCount) {
		return false
	}
	nextSegments := uint32(nextSegments64)
	if nextSegments == descriptor.SegmentCount {
		if nextTargets != descriptor.TargetCount || nextBytes != descriptor.EncodedBytes {
			return false
		}
		candidate := ManifestDescriptor{
			TargetCount:  nextTargets,
			EncodedBytes: nextBytes,
			SegmentCount: nextSegments,
		}
		candidate.Root = finishManifestRoot(
			appendManifestChain(manifest.chain, page.Segment.Index, page.Segment.Digest),
			candidate,
		)
		return candidate == descriptor
	}
	return nextTargets < descriptor.TargetCount && nextBytes < descriptor.EncodedBytes
}

// StageManifestCoordinator durably begins a segmented coordinator with its
// exact descriptor and recovery deadline. Ordered pages may be appended only
// while this coordinator remains staging; commit is refused until the page set
// exactly matches the descriptor.
func (j *Journal) StageManifestCoordinator(raw []byte) (Status, error) {
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(record.ID, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.coordinators.getOrZero(record.ID); prior != nil {
		status := prior.status
		ok := prior.hasManifest && prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	if manifest := j.manifests.getOrZero(record.ID); manifest != nil && len(manifest.segments) != 0 {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	reserve := record.State.controlReserve(true)
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:         journalManifestCoordinatorStage,
		id:           record.ID,
		reserve:      reserve,
		status:       status,
		raw:          raw,
		manifestDesc: record.Manifest,
	}, byte(record.State), record.Revision, raw); err != nil {
		return Status{}, err
	}
	return status, nil
}

// SealManifestCoordinator writes the commit/abort decision together with the
// exact manifest descriptor. A detached or substituted page set therefore
// cannot acquire a valid coordinator decision.
func (j *Journal) SealManifestCoordinator(
	id ID,
	expected uint64,
	next CoordinatorState,
) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(manifestDescriptorBytes)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.coordinators.getOrZero(id)
	if record == nil || !record.hasManifest {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if next == CoordinatorCommitted && j.manifestDescriptor(id) != record.manifest {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected ||
		(next != CoordinatorCommitted && next != CoordinatorAborted) ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	var descBuf [manifestDescriptorBytes]byte
	payload, err := appendManifestDescriptor(descBuf[:0], record.manifest)
	if err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.CoordinatorState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:      journalManifestCoordinatorSeal,
		id:        id,
		coordNext: next,
	}, byte(next), expected+1, payload); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

func (j *Journal) StageTarget(raw []byte) (Status, error) {
	var scopes [MaxIntentScopes]IntentScope
	record, err := OpenTargetInto(raw, scopes[:])
	if err != nil || record.State != TargetStaged {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForTargetStageGateLocked(record.ID, journalEncodedEntryBytes(len(raw)), record.BucketBits, record.IntentScopes); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.targets.getOrZero(record.ID); prior != nil {
		status := prior.status
		ok := prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	// Overlapping participants fail fast instead of waiting and forming a
	// cross-shard deadlock. Disjoint bucket intervals may prepare concurrently.
	if j.scopeConflictLocked(record.BucketBits, record.IntentScopes) {
		j.mu.Unlock()
		return Status{}, ErrJournalBusy
	}
	reserve := record.State.controlReserve()
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
		TargetState: record.State, MutationDigest: record.MutationDigest}
	scopesClone := append([]IntentScope(nil), record.IntentScopes...)
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetStage,
		id:         record.ID,
		reserve:    reserve,
		status:     status,
		raw:        raw,
		bucketBits: record.BucketBits,
		scopes:     scopesClone,
	}, byte(record.State), record.Revision, raw); err != nil {
		return Status{}, err
	}
	return status, nil
}

func (j *Journal) Status(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets.getOrZero(id)
	if record == nil {
		record = j.coordinators.getOrZero(id)
	}
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// Usage reports exact retained, resident manifest, and reserved control bytes.

func (j *Journal) CoordinatorStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators.getOrZero(id)
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// TargetStatus returns only the target role for id. Coordinator and
// target records have independent revisions and may coexist on one shard.
func (j *Journal) TargetStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets.getOrZero(id)
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

func (j *Journal) TransitionCoordinator(id ID, expected uint64, next CoordinatorState) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.coordinators.getOrZero(id)
	if record == nil {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.hasManifest && record.status.CoordinatorState == CoordinatorStaging &&
		(next == CoordinatorCommitted || next == CoordinatorAborted) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision != expected || !record.status.CoordinatorState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.CoordinatorState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:      journalCoordinatorTransition,
		id:        id,
		coordNext: next,
	}, byte(next), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// RecoveryExpired reports whether staging coordinator id at revision
// expected has outlived its recovery lease. It writes nothing: a recoverer
// that finds the lease live retries later, and one that finds it expired
// aborts through the ordinary coordinator transition, which still loses to
// the owner's decision if that lands first.
func (j *Journal) RecoveryExpired(id ID, expected uint64) (Status, bool, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.sticky != nil {
		return Status{}, false, j.sticky
	}
	record := j.coordinators.getOrZero(id)
	if record == nil {
		return Status{}, false, ErrJournalNotFound
	}
	if record.status.Revision != expected || record.status.CoordinatorState != CoordinatorStaging ||
		coordinatorStageLease(record.stage) <= 0 {
		return Status{}, false, ErrJournalConflict
	}
	return record.status, journalNow() > record.recoveryExpiry, nil
}

func (j *Journal) TransitionTarget(id ID, expected uint64, next TargetState) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.targets.getOrZero(id)
	if record == nil {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.TargetState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected || !record.status.TargetState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.TargetState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetTransition,
		id:         id,
		targetNext: next,
	}, byte(next), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// AbortTarget aborts an existing staged/prepared target or durably
// installs an ABORTED tombstone for a missing initial revision. The tombstone
// fences a delayed StageTarget after recovery has chosen abort.
func (j *Journal) AbortTarget(id ID, expected uint64) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.targets.getOrZero(id)
	if record == nil {
		if id.IsZero() || expected != 1 {
			j.mu.Unlock()
			return Status{}, ErrJournalNotFound
		}
		status := Status{
			Role: RoleTarget, ID: id, Revision: expected + 1,
			TargetState: TargetAborted,
		}
		if err := j.commitOpAndUnlock(journalCommitOp{
			kind:   journalTargetFence,
			id:     id,
			status: status,
		}, byte(TargetAborted), expected+1, nil); err != nil {
			return Status{}, err
		}
		return status, nil
	}
	if record.status.Revision == expected+1 && record.status.TargetState == TargetAborted {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected ||
		!record.status.TargetState.CanTransitionTo(TargetAborted) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.TargetState = TargetAborted
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetTransition,
		id:         id,
		targetNext: TargetAborted,
	}, byte(TargetAborted), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// WaitNoTargetBarrier waits only for active target scopes that
// intersect access. An absent access scope is the fail-safe whole-shard form.
// Transaction commands bypass this gate so recovery can always make progress.
func (j *Journal) WaitNoTargetBarrier(
	ctx context.Context,
	bucketBits uint8,
	access []IntentScope,
) error {
	for {
		j.mu.RLock()
		if j.closed {
			j.mu.RUnlock()
			return ErrJournalClosed
		}
		if !j.scopeConflictLocked(bucketBits, access) {
			j.mu.RUnlock()
			return nil
		}
		changed := j.barrierChanged
		j.mu.RUnlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// TargetBarrierConflict is the non-blocking form used while assembling a
// distributed read cut. A caller must first hold its shard-local read gate so a
// target cannot appear between this check and fence publication.
func (j *Journal) TargetBarrierConflict(
	bucketBits uint8,
	access []IntentScope,
) (bool, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.closed {
		return false, ErrJournalClosed
	}
	return j.scopeConflictLocked(bucketBits, access), nil
}

func (j *Journal) scopeConflictLocked(bucketBits uint8, access []IntentScope) bool {
	if j.barriers == 0 {
		return false
	}
	if j.globalBarriers != 0 || len(access) == 0 || bucketBits != j.barrierBits {
		return true
	}
	for i := range access {
		start := access[i].Start
		lo, hi := 0, len(j.barrierIndex)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if j.barrierIndex[mid].end <= start {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(j.barrierIndex) && j.barrierIndex[lo].start < access[i].End {
			return true
		}
	}
	return false
}

// Target returns a decoded immutable view of the stage payload. Its byte
// slices remain valid until Journal.Close and must not be modified.
func (j *Journal) Target(id ID) (TargetRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets.getOrZero(id)
	if record == nil || len(record.stage) == 0 {
		return TargetRecord{}, ErrJournalNotFound
	}
	return OpenTarget(record.stage)
}

// TransactionTargetStage returns the immutable checksummed target stage bytes.
func (j *Journal) TransactionTargetStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets.getOrZero(id)
	if record == nil {
		return nil, ErrJournalNotFound
	}
	if len(record.stage) == 0 {
		return nil, nil
	}
	return record.stage, nil
}

// Coordinator returns a decoded immutable view of the coordinator stage
// payload. Target slices alias journal-owned storage and remain valid
// until Close.
func (j *Journal) Coordinator(id ID) (CoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators.getOrZero(id)
	if record == nil || len(record.stage) == 0 {
		return CoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenCoordinator(record.stage)
}

// ManifestCoordinator returns the fixed-size segmented coordinator stage.
func (j *Journal) ManifestCoordinator(id ID) (ManifestCoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators.getOrZero(id)
	if record == nil || !record.hasManifest || len(record.stage) == 0 {
		return ManifestCoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenManifestCoordinator(record.stage)
}

// ManifestPage decodes one persisted page into caller-owned scratch. Recovery
// can iterate [0, SegmentCount) without materializing the aggregate manifest.
func (j *Journal) ManifestPage(
	id ID,
	index uint32,
	targets []TransactionTargetRef, identities []byte,
) (ManifestPage, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators.getOrZero(id)
	manifest := j.manifests.getOrZero(id)
	if record == nil || !record.hasManifest || manifest == nil ||
		uint64(index) >= uint64(len(manifest.segments)) {
		return ManifestPage{}, ErrJournalNotFound
	}
	return OpenManifestSegment(manifest.segments[int(index)], targets, identities)
}

// CoordinatorStage returns the immutable checksummed stage bytes for id. The
// returned slice aliases journal-owned memory and remains valid until Close.
func (j *Journal) CoordinatorStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators.getOrZero(id)
	if record == nil {
		return nil, ErrJournalNotFound
	}
	return record.stage, nil
}

// NextCoordinator returns the smallest non-retired coordinator identity after
// the exclusive cursor. It scans the bounded active index without allocating;
// recovery is cold-path work and does not impose a sorted structure on stage
// or status hot paths.
func (j *Journal) NextCoordinator(after ID) (Status, []byte, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	var (
		selected ID
		found    bool
	)
	for i := range j.coordinators.slots {
		if !j.coordinators.slots[i].used {
			continue
		}
		id, record := j.coordinators.slots[i].key, j.coordinators.slots[i].val
		if record.status.CoordinatorState == CoordinatorRetired ||
			slices.Compare(id[:], after[:]) <= 0 {
			continue
		}
		if !found || slices.Compare(id[:], selected[:]) < 0 {
			selected, found = id, true
		}
	}
	if !found {
		return Status{}, nil, false
	}
	record := j.coordinators.getOrZero(selected)
	return record.status, record.stage, true
}

func (j *Journal) addBarrierLocked(id ID, bucketBits uint8, scopes []IntentScope) {
	j.barriers++
	if len(scopes) == 0 {
		j.globalBarriers++
		return
	}
	j.barrierBits = bucketBits
	for i := range scopes {
		start := scopes[i].Start
		lo, hi := 0, len(j.barrierIndex)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if j.barrierIndex[mid].start < start {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		position := lo
		j.barrierIndex = append(j.barrierIndex, barrierScope{})
		copy(j.barrierIndex[position+1:], j.barrierIndex[position:])
		j.barrierIndex[position] = barrierScope{
			start: start, end: scopes[i].End, id: id,
		}
	}
}

func (j *Journal) removeBarrierLocked(id ID) {
	if j.barriers <= 0 {
		return
	}
	record := j.targets.getOrZero(id)
	if record != nil && len(record.scopes) == 0 {
		if j.globalBarriers > 0 {
			j.globalBarriers--
		}
	} else {
		write := 0
		for i := range j.barrierIndex {
			if j.barrierIndex[i].id == id {
				continue
			}
			j.barrierIndex[write] = j.barrierIndex[i]
			write++
		}
		clear(j.barrierIndex[write:])
		j.barrierIndex = j.barrierIndex[:write]
		if len(j.barrierIndex) == 0 {
			j.barrierBits = 0
		}
	}
	j.barriers--
	close(j.barrierChanged)
	j.barrierChanged = make(chan struct{})
}
