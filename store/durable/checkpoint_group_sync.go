package durable

import (
	"fmt"
	"math"
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// markerAdmissionSnapshotLocked is a lock-free read under the group's
// exclusive owner mutex. Every group append/recycle and ownership transition
// holds g.mu. Generic TxnLog commits acquire commitMu and return at the attached
// group fence before touching the marker. Keep the ordinary Update path at one
// marker-room acquisition while refusing independent marker sequence exhaustion
// and a definitely required terminal rollover before its callback.
func (g *CheckpointGroup) markerAdmissionSnapshotLocked(
	maxTargets int,
	inspectWindow bool,
) (
	cursor uint64,
	capacity uint64,
	mayNeedRollover bool,
	windowCaptured bool,
	err error,
) {
	if g.log == nil || g.log.marker == nil || g.log.checkpointGroup != g {
		return 0, 0, false, false, ErrCheckpointGroupOwned
	}
	marker := g.log.marker
	header := marker.Header()
	nextSequence := marker.NextSequence()
	if nextSequence == 0 {
		return 0, 0, false, false, ErrCheckpointGroupSequence
	}
	if header.Epoch == math.MaxUint64 || header.RecycleCount == math.MaxUint64 {
		return 0, 0, false, false, ErrCheckpointGroupSequence
	}
	if g.txn == math.MaxUint64 || nextSequence != g.txn+1 {
		return 0, 0, false, false, fmt.Errorf(
			"%w: transaction marker sequence lineage", ErrCheckpointGroupCorrupt,
		)
	}
	lastRollover := header.Epoch == math.MaxUint64-1 ||
		header.RecycleCount == math.MaxUint64-1
	if !inspectWindow && !lastRollover {
		return 0, 0, false, false, nil
	}
	cursor = marker.Cursor()
	capacity = header.Capacity
	if cursor > capacity {
		return 0, 0, false, false, ErrCheckpointGroupCorrupt
	}
	padded, ok := txnDecisionRecordBytes(maxTargets)
	fullSetFits := false
	if ok {
		fullSetFits = uint64(padded) <= capacity-cursor
	}
	mayNeedRollover = cursor != 0 && !fullSetFits
	if mayNeedRollover && lastRollover {
		return 0, 0, false, false, ErrCheckpointGroupSequence
	}
	return cursor, capacity, mayNeedRollover, true, nil
}

func (g *CheckpointGroup) markerRoomLocked(targetCount int) (bool, error) {
	padded, ok := txnDecisionRecordBytes(targetCount)
	if !ok {
		return false, ErrTxnTooLarge
	}
	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	if g.log.marker == nil || g.log.checkpointGroup != g {
		return false, ErrCheckpointGroupOwned
	}
	marker := g.log.marker
	nextSequence := marker.NextSequence()
	if nextSequence == 0 {
		return false, ErrCheckpointGroupSequence
	}
	header := marker.Header()
	if header.Epoch == math.MaxUint64 || header.RecycleCount == math.MaxUint64 {
		return false, ErrCheckpointGroupSequence
	}
	if g.txn == math.MaxUint64 || nextSequence != g.txn+1 {
		return false, fmt.Errorf(
			"%w: transaction marker sequence lineage", ErrCheckpointGroupCorrupt,
		)
	}
	if uint64(padded) > header.Capacity {
		return false, ErrTxnTooLarge
	}
	room := marker.Cursor()+uint64(padded) <= header.Capacity
	if !room && (header.Epoch == math.MaxUint64-1 ||
		header.RecycleCount == math.MaxUint64-1) {
		return false, ErrCheckpointGroupSequence
	}
	return room, nil
}

// MaybeCheckpoint applies the configured physical-transaction cadence with a
// full physical checkpoint when the cadence is due.
func (g *CheckpointGroup) MaybeCheckpoint() error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if g.txn-g.certTxn.Load() < g.opts.CheckpointEvery {
		return nil
	}
	return g.checkpointLocked()
}

// Checkpoint durably certifies the current contiguous cut and folds every
// target. K journal Syncs and one authenticated certificate Sync are
// ordered before any target may recycle its journal. txn.vtm is an
// unsynced, recyclable implementation log; its records are not commit
// authority.
func (g *CheckpointGroup) Checkpoint() error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	return g.explicitCheckpointLocked()
}

func (g *CheckpointGroup) explicitCheckpointLocked() error {
	beforeCertificate := g.checkpoints.Load()
	beforePhysical := g.physicalCheckpoints.Load()
	err := g.checkpointLocked()
	if err == nil && (g.checkpoints.Load() != beforeCertificate ||
		g.physicalCheckpoints.Load() != beforePhysical) {
		g.explicitCheckpoints.Add(1)
		for _, member := range g.members {
			if member.collection != nil && !member.collection.HasOpaqueValues() {
				member.collection.maybeRefreshAutoSidecar()
			}
		}
	}
	return err
}

// CertifyVisible checkpoints the group when its visible cut is ahead of its
// certificate and does nothing otherwise. Reads never certify, so a caller
// that needs the certificate to name the cut it is about to read (opening a
// state machine over the group, publishing its first state) asks for it here.
// It proves the certificate only: a caller that copies member files from disk
// needs them folded as well and calls Checkpoint.
func (g *CheckpointGroup) CertifyVisible() error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if g.visibleTxn.Load() == g.certTxn.Load() {
		return nil
	}
	return g.explicitCheckpointLocked()
}

// SealRetentionFloor installs one explicit retained floor in both authenticated
// certificate slots. Every later checkpoint carries that exact seal unchanged.
// Success therefore proves that tearing either one slot cannot recover below
// applied. Repeating the call at the unchanged floor performs no writes or
// Syncs once both slots carry the seal.
//
// This is only a SQL durability foundation. The returned witness does not by
// itself authorize WAL deletion: a generation owner must additionally bind the
// exact Raft term, configuration, member lineage, and retained suffix.
func (g *CheckpointGroup) SealRetentionFloor(
	applied uint64,
) (CheckpointRetentionWitness, error) {
	if g == nil {
		return CheckpointRetentionWitness{}, ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return CheckpointRetentionWitness{}, err
	}
	if g.walBacked {
		return g.sealWALBackedRetentionFloorLocked(applied)
	}
	if applied == 0 || applied == math.MaxUint64 || applied != g.applied {
		return CheckpointRetentionWitness{}, ErrCheckpointGroupSequence
	}
	// Qualify the currently certified pair before checkpointing a dirty suffix.
	// A checksum-valid external mutation must not cause the next cut to be
	// written and synced before the owner notices that its authority changed.
	slots, currentSlot, err := g.retentionSlotsLocked()
	if err != nil {
		return CheckpointRetentionWitness{}, g.poisonLocked(err)
	}
	// Reserve the complete certificate transition before any checkpoint, owner,
	// or slot mutation. A new floor requires both slots. A dirty checkpoint first
	// consumes one additional sequence. An existing exact floor needs no mirror
	// after that checkpoint because the rewritten slot and its predecessor both
	// carry the same seal. Sequence exhaustion is terminal and must never turn a
	// failed seal into a one-slot live transition.
	checkpointWrites := uint64(0)
	if g.certTxn.Load() != g.txn {
		checkpointWrites = 1
	}
	sealWrites := uint64(0)
	witness := CheckpointRetentionWitness{
		applied:    applied,
		commitment: g.retentionCommitment,
	}
	if g.retentionApplied != applied || g.retentionCommitment == ([24]byte{}) {
		sealWrites = 2
	} else if checkpointWrites == 0 {
		other := slots[1-currentSlot]
		if !other.valid || !checkpointRetentionSealMatches(other.certificate, witness) {
			sealWrites = 1
		}
	}
	requiredWrites := checkpointWrites + sealWrites
	if requiredWrites > math.MaxUint64-g.sequence {
		return CheckpointRetentionWitness{}, ErrCheckpointGroupSequence
	}
	if g.foldedTxn.Load() != g.txn || g.certTxn.Load() != g.txn {
		if err := g.checkpointLocked(); err != nil {
			return CheckpointRetentionWitness{}, err
		}
		// Revalidate the exact published pair before changing owner state. This
		// prevents an externally forged checksum-valid seal from being adopted by
		// the first write of an otherwise idempotent or repair call.
		slots, currentSlot, err = g.retentionSlotsLocked()
		if err != nil {
			return CheckpointRetentionWitness{}, g.poisonLocked(err)
		}
	}
	witness.commitment = g.retentionCommitment
	if g.retentionApplied != applied ||
		g.retentionCommitment == ([24]byte{}) {
		witness.commitment = checkpointRetentionSealCommitment(
			g.certificateLocked(),
			applied,
		)
		g.retentionApplied = witness.applied
		g.retentionCommitment = witness.commitment
		if err := g.writeNextRetentionCertificateLocked(); err != nil {
			return CheckpointRetentionWitness{}, err
		}
		slots, currentSlot, err = g.retentionSlotsLocked()
		if err != nil {
			return CheckpointRetentionWitness{}, g.poisonLocked(err)
		}
	}
	if !checkpointRetentionSealMatches(slots[currentSlot].certificate, witness) {
		return CheckpointRetentionWitness{}, g.poisonLocked(
			fmt.Errorf("%w: current certificate lacks retention seal", ErrCheckpointGroupCorrupt),
		)
	}
	otherSlot := 1 - currentSlot
	if slots[otherSlot].valid &&
		checkpointRetentionSealMatches(slots[otherSlot].certificate, witness) {
		return witness, nil
	}
	if err := g.writeNextRetentionCertificateLocked(); err != nil {
		return CheckpointRetentionWitness{}, err
	}
	slots, currentSlot, err = g.retentionSlotsLocked()
	if err != nil {
		return CheckpointRetentionWitness{}, g.poisonLocked(err)
	}
	if !checkpointRetentionSealMatches(slots[currentSlot].certificate, witness) ||
		!slots[1-currentSlot].valid ||
		!checkpointRetentionSealMatches(slots[1-currentSlot].certificate, witness) {
		return CheckpointRetentionWitness{}, g.poisonLocked(
			fmt.Errorf("%w: retention seal did not reach both slots", ErrCheckpointGroupCorrupt),
		)
	}
	return witness, nil
}

func (g *CheckpointGroup) writeNextRetentionCertificateLocked() error {
	if err := g.requireCertificateSequenceBudgetLocked(1); err != nil {
		return err
	}
	g.sequence++
	certificate := g.certificateLocked()
	if err := g.writeCertificateLocked(certificate); err != nil {
		return g.poisonLocked(err)
	}
	g.recordCertifiedSpanLocked(certificate)
	return nil
}

func (g *CheckpointGroup) requireCertificateSequenceBudgetLocked(required uint64) error {
	if required > math.MaxUint64-g.sequence {
		return ErrCheckpointGroupSequence
	}
	return nil
}

// ValidateRetentionWitness re-reads both certificate slots through the exact
// live checkpoint-group owner. An uncertified visible suffix and ordinary later
// checkpoints do not invalidate the sealed floor because every later
// certificate copies the exact seal. A deliberately higher seal stales an older
// witness. Qualification requires both slots to be valid and to carry the
// witness exactly. SealRetentionFloor repairs a recoverable one-slot state.
func (g *CheckpointGroup) ValidateRetentionWitness(
	witness CheckpointRetentionWitness,
) error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if g.walBacked {
		return g.validateWALBackedRetentionWitnessLocked(witness)
	}
	if !validCheckpointRetentionWitness(witness) {
		return ErrCheckpointRetentionWitness
	}
	if g.retentionApplied != witness.applied ||
		g.retentionCommitment != witness.commitment {
		return ErrCheckpointRetentionWitness
	}
	slots, _, err := g.retentionSlotsLocked()
	if err != nil {
		return g.poisonLocked(err)
	}
	for slot := range slots {
		if !slots[slot].valid {
			return ErrCheckpointRetentionWitness
		}
		if !checkpointRetentionSealMatches(slots[slot].certificate, witness) {
			return ErrCheckpointRetentionWitness
		}
	}
	return nil
}

func validCheckpointRetentionWitness(witness CheckpointRetentionWitness) bool {
	return witness.applied != 0 && witness.applied != math.MaxUint64 &&
		witness.commitment != ([24]byte{})
}

func checkpointRetentionSealMatches(
	certificate checkpointGroupCertificate,
	witness CheckpointRetentionWitness,
) bool {
	return certificate.retentionApplied == witness.applied &&
		certificate.retentionCommitment == witness.commitment
}

// foldedAtVisibleCut reports whether every visible transaction in the group
// has already been both certified and physically folded, meaning a pressure
// checkpoint on g would be a no-op.
func (g *CheckpointGroup) foldedAtVisibleCut() bool {
	if g == nil {
		return true
	}
	visible := g.visibleTxn.Load()
	return g.foldedTxn.Load() >= visible && g.certTxn.Load() >= visible
}

func (g *CheckpointGroup) checkpointLocked() error {
	if g.walBacked {
		return g.checkpointWALBackedLocked()
	}
	if g.foldedTxn.Load() == g.txn && g.certTxn.Load() == g.txn {
		return nil
	}
	if err := g.certifyLocked(); err != nil {
		return err
	}

	// Certificate durability is already sufficient for recovery. Physical folds
	// can therefore be retried independently without ever moving the accepted cut
	// backwards or exposing a partially durable multi-table state.
	g.log.commitMu.Lock()
	resolver := checkpointCertificateResolver(
		g.markerID, g.markerEpoch, g.txnBase, g.txn,
	)
	if err := g.log.runBarriersLocked(memberOperation{group: g, phase: foldCertified, resolver: resolver}); err != nil {
		g.log.commitMu.Unlock()
		return err
	}
	g.foldedTxn.Store(g.txn)
	g.log.undischarged = 0
	g.log.commitMu.Unlock()
	return nil
}

// certifyLocked durably advances the authenticated certificate to the current
// contiguous group cut without folding any member roots. Structural admission
// uses this boundary before its table-local topology fold; full checkpoint
// callers then fold every member under the existing lifecycle gates.
func (g *CheckpointGroup) certifyLocked() error {
	// Qualify all independent journal counters before the first journal Sync or
	// certificate successor. A later member must not discover terminal recycle
	// exhaustion after an earlier member has already been synced. This preflight
	// also remains necessary when the certificate is current but a full caller
	// still has an unfurled physical suffix to fold.
	for _, member := range g.members {
		if err := checkpointGroupMemberCheckpointRecycleTerminal(member.collection); err != nil {
			return err
		}
	}
	if g.certTxn.Load() == g.txn {
		return nil
	}
	// Refuse before journal Sync or any owner mutation. Sequence zero is not a
	// certificate encoding, so wrapping here would convert typed exhaustion
	// into an in-memory/disk divergence and a generic corruption error.
	if g.sequence == math.MaxUint64 {
		return ErrCheckpointGroupSequence
	}
	g.log.commitMu.Lock()
	if err := g.log.runBarriersLocked(memberOperation{group: g, phase: syncCertificate}); err != nil {
		g.log.commitMu.Unlock()
		return err
	}
	g.sequence++
	certificate := g.certificateLocked()
	if err := g.writeCertificateLocked(certificate); err != nil {
		g.log.commitMu.Unlock()
		return g.poisonLocked(err)
	}
	g.certTxn.Store(g.txn)
	g.certApplied.Store(g.applied)
	g.recordCertifiedSpanLocked(certificate)
	g.barrierSyncs.Add(uint64(len(g.members) + 1))
	g.checkpoints.Add(1)
	g.log.commitMu.Unlock()
	return nil
}

func (g *CheckpointGroup) recycleMarkerLocked() error {
	return g.recycleMarkerWithAuthorityLocked(false)
}

func (g *CheckpointGroup) recycleMarkerRecoveryLocked() error {
	return g.recycleMarkerWithAuthorityLocked(true)
}

func (g *CheckpointGroup) recycleMarkerWithAuthorityLocked(recovery bool) error {
	if g.foldedTxn.Load() != g.txn || g.certTxn.Load() != g.txn {
		return fmt.Errorf("%w: recycle before complete checkpoint", ErrCheckpointGroupCorrupt)
	}
	// Marker recycle is power-safe before its same-cut certificate rewrite. Make
	// terminal certificate exhaustion fail before that irreversible epoch change
	// rather than wrapping the owner sequence to zero after the marker Sync.
	if g.sequence == math.MaxUint64 {
		return ErrCheckpointGroupSequence
	}
	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	header := g.log.marker.Header()
	if header.Epoch == math.MaxUint64 ||
		header.RecycleCount == math.MaxUint64 ||
		g.log.marker.NextSequence() == 0 {
		return ErrCheckpointGroupSequence
	}
	if header.BaseSequence != g.txnBase {
		return fmt.Errorf("%w: marker base sequence", ErrCheckpointGroupCorrupt)
	}
	if !recovery && g.log.marker.NextSequence()-1 != g.txn {
		return fmt.Errorf("%w: live marker sequence lineage", ErrCheckpointGroupCorrupt)
	}
	for _, member := range g.members {
		if member.collection.journal.Cursor() != 0 {
			return fmt.Errorf("%w: recycle with live participant journal", ErrCheckpointGroupCorrupt)
		}
	}
	directoryHolds, err := directoryHoldsAnyConditional(g.log.root)
	if err != nil {
		return err
	}
	if directoryHolds {
		return fmt.Errorf(
			"%w: marker recycle blocked by an unowned conditional journal",
			ErrCheckpointGroupCorrupt,
		)
	}
	var recycleErr error
	markerSyncs := uint64(1)
	if recovery {
		if header.BaseSequence == g.txn && g.log.marker.Cursor() != 0 {
			// Recovery first makes an equal-base aborted suffix durably
			// unscannable, then publishes and Syncs the successor header.
			markerSyncs++
		}
		recycleErr = g.log.marker.RecycleAtRecoveryAnchor(
			storeio.TxnMarkerRecoveryAnchor{
				MarkerID:     g.markerID,
				Epoch:        header.Epoch + 1,
				BaseSequence: g.txn,
			},
		)
	} else {
		recycleErr = g.log.marker.Recycle(header.Epoch + 1)
	}
	if recycleErr != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(recycleErr))
	}
	g.markerSyncs.Add(markerSyncs)
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterMarkerSync); err != nil {
			return g.poisonLocked(journalCommitOutcomeUnknown(err))
		}
	}
	if g.log.marker.Header().BaseSequence != g.txn {
		return g.poisonLocked(fmt.Errorf(
			"%w: recycled marker base sequence", ErrCheckpointGroupCorrupt,
		))
	}
	g.markerEpoch = header.Epoch + 1
	g.txnBase = g.txn
	g.sequence++
	certificate := g.certificateLocked()
	if err := g.writeCertificateLocked(certificate); err != nil {
		return g.poisonLocked(err)
	}
	g.recordCertifiedSpanLocked(certificate)
	return nil
}

func (g *CheckpointGroup) recordCertifiedSpanLocked(
	certificate checkpointGroupCertificate,
) {
	g.certMaxApplySpan = certificate.maxApplySpan
	g.certMaxSpanTxn = certificate.maxSpanTxn
	g.certMaxSpanFirst = certificate.maxSpanFirst
	g.certMaxSpanLast = certificate.maxSpanLast
}

func (g *CheckpointGroup) certificateLocked() checkpointGroupCertificate {
	return checkpointGroupCertificate{
		sequence: g.sequence, applied: g.applied,
		txnHighWater: g.txn, txnBase: g.txnBase, maxApplySpan: g.maxApplySpan,
		maxSpanTxn: g.maxSpanTxn, maxSpanFirst: g.maxSpanFirst,
		maxSpanLast: g.maxSpanLast,
		markerEpoch: g.markerEpoch, markerID: g.markerID,
		seedApplied: g.seedApplied, seedState: g.seedState, seedMember: g.seedMember,
		retentionApplied:    g.retentionApplied,
		retentionCommitment: g.retentionCommitment,
		members:             g.members,
	}
}

type checkpointRetentionSlot struct {
	certificate checkpointGroupCertificate
	valid       bool
}

func (g *CheckpointGroup) retentionSlotsLocked() (
	[checkpointGroupSlots]checkpointRetentionSlot,
	int,
	error,
) {
	var slots [checkpointGroupSlots]checkpointRetentionSlot
	if err := g.proveCertificateLocked(); err != nil {
		return slots, 0, err
	}
	for slot := range slots {
		var raw [checkpointGroupSlotBytes]byte
		if _, err := g.file.ReadAt(
			raw[:], int64(slot*checkpointGroupSlotBytes),
		); err != nil {
			return slots, 0, err
		}
		checksum := false
		var certificate checkpointGroupCertificate
		var err error
		certificate, g.retentionMembers[slot], checksum, err = decodeCheckpointGroupCertificateInto(raw[:], g.retentionMembers[slot])
		if err == nil {
			slots[slot].certificate = certificate
			slots[slot].valid = true
			if int(certificate.sequence%checkpointGroupSlots) != slot {
				return slots, 0, fmt.Errorf(
					"%w: retention certificate slot parity", ErrCheckpointGroupCorrupt,
				)
			}
			continue
		}
		if checksum {
			return slots, 0, fmt.Errorf(
				"%w: noncanonical retention certificate", ErrCheckpointGroupCorrupt,
			)
		}
	}

	currentSlot := int(g.sequence % checkpointGroupSlots)
	current := slots[currentSlot]
	owner := g.certificateLocked()
	owner.applied = g.certApplied.Load()
	owner.txnHighWater = g.certTxn.Load()
	owner.maxApplySpan = g.certMaxApplySpan
	owner.maxSpanTxn = g.certMaxSpanTxn
	owner.maxSpanFirst = g.certMaxSpanFirst
	owner.maxSpanLast = g.certMaxSpanLast
	if !current.valid || current.certificate.sequence != owner.sequence ||
		!equalCheckpointGroupCertificateBody(current.certificate, owner) {
		return slots, 0, fmt.Errorf(
			"%w: selected retention certificate differs from owner", ErrCheckpointGroupCorrupt,
		)
	}
	if err := validateCheckpointGroupCertificateMembers(
		current.certificate, g.members,
	); err != nil {
		return slots, 0, err
	}

	other := slots[1-currentSlot]
	if other.valid {
		if !validCheckpointGroupCertificateSuccessor(
			other.certificate,
			current.certificate,
		) {
			return slots, 0, fmt.Errorf(
				"%w: previous retention certificate is not a valid successor pair",
				ErrCheckpointGroupCorrupt,
			)
		}
	}
	return slots, currentSlot, nil
}

func (g *CheckpointGroup) proveCertificateLocked() error {
	if g.file == nil || g.fileInfo == nil || g.log == nil || g.log.root == nil {
		return ErrCheckpointGroupCorrupt
	}
	current, err := g.log.root.Lstat(checkpointGroupFilename)
	if err != nil {
		return err
	}
	descriptor, err := g.file.Stat()
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !descriptor.Mode().IsRegular() ||
		current.Size() != checkpointGroupFileBytes ||
		descriptor.Size() != checkpointGroupFileBytes ||
		!os.SameFile(current, descriptor) || !os.SameFile(current, g.fileInfo) {
		return fmt.Errorf("%w: certificate entry changed", ErrCheckpointGroupCorrupt)
	}
	return nil
}

func (g *CheckpointGroup) writeCertificateLocked(c checkpointGroupCertificate) error {
	if err := g.proveCertificateLocked(); err != nil {
		return err
	}
	if err := encodeCheckpointGroupCertificateInto(&g.certBuf, nil, c); err != nil {
		return err
	}
	slot := c.sequence % checkpointGroupSlots
	if _, err := g.file.WriteAt(g.certBuf[:], int64(slot*checkpointGroupSlotBytes)); err != nil {
		return journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterCertificateWrite); err != nil {
			return err
		}
	}
	syncErr := error(nil)
	if hook := g.certificateSync.Load(); hook != nil {
		syncErr = (*hook)(g.file)
	} else {
		syncErr = pageio.DataSync(g.file)
	}
	if syncErr != nil {
		return journalCommitOutcomeUnknown(syncErr)
	}
	g.certificateSyncs.Add(1)
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterCertificateSync); err != nil {
			return err
		}
	}
	return nil
}
