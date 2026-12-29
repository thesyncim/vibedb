package durable

import (
	"fmt"
	"math"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) hasPendingWALBackedStateLocked() bool {
	if c == nil || c.closed {
		return false
	}
	if c.overlay() != nil && c.overlay().hasPending() {
		return true
	}
	if len(c.primaryPendingParents) != 0 || c.primaryTailSplit != nil || c.packedLogicalCutPending() {
		return true
	}
	state := c.state.Load()
	if state != nil && state != c.durableState.Load() {
		return true
	}
	return state != nil && c.committer != nil && state.root.Generation != c.committer.DurableGeneration()
}

// memberPublishedPastDurable reports whether a member published a
// device-silent generation outside a group transition (a snapshot fold, or a
// catalog publication such as an online index), which leaves the group's
// transaction counters unchanged but still needs a member flush and a fresh
// checkpoint.roots. The loads are advisory: such publications hold the group
// owner, and a racing reader fold is content-equivalent and caught by the next
// checkpoint.
func (g *CheckpointGroup) memberPublishedPastDurable() bool {
	for _, member := range g.members {
		c := member.collection
		if state := c.state.Load(); state != nil && state != c.durableState.Load() {
			return true
		}
	}
	return false
}

func (g *CheckpointGroup) checkpointWALBackedLocked() error {
	departed, err := g.foldWALBackedLocked()
	if err != nil {
		return err
	}
	if len(departed) == 0 && !g.memberIntentsSettledByCut() {
		return nil
	}
	return g.finishWALBackedMembershipLocked(departed)
}

// memberIntentsSettledByCut reports whether the member intents hold more
// entries than pending members, so some can be settled.
func (g *CheckpointGroup) memberIntentsSettledByCut() bool {
	if len(g.memberIntents) == 0 {
		return false
	}
	pending := 0
	for _, m := range g.members {
		if m.joinedAt != 0 || m.leftAt != 0 {
			pending++
		}
	}
	return pending != len(g.memberIntents)
}

func (g *CheckpointGroup) foldWALBackedLocked() ([]checkpointGroupMember, error) {
	if g.foldedTxn.Load() == g.txn && g.certTxn.Load() == g.txn && !g.memberPublishedPastDurable() {
		return nil, nil
	}
	if g.rootVectorSequence > math.MaxUint64-2 {
		return nil, ErrCheckpointGroupSequence
	}

	g.walBackedCheckpointing.Store(true)
	defer g.walBackedCheckpointing.Store(false)
	for _, member := range g.members {
		if superseded := member.collection.walBackedSupersededBytes(); superseded > g.peakSupersededBytes.Load() {
			g.peakSupersededBytes.Store(superseded)
		}
	}

	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	if g.log.poison != nil {
		return nil, fmt.Errorf("%w: %w", ErrTxnLogPoisoned, g.log.poison)
	}

	if err := g.log.runBarriersLocked(memberOperation{group: g, phase: foldWAL}); err != nil {
		return nil, err
	}

	// Capture every member's durable root image under writer locks in snapshot order.
	if len(g.members) > storeio.RootVectorMaxMembers {
		return nil, g.poisonLocked(storeio.ErrRootVectorMember)
	}
	// The order buffer lives on the group and grows with membership, so a
	// steady-state checkpoint allocates nothing whatever the member count.
	order := slices.Grow(g.walBackedOrder[:0], len(g.members))[:len(g.members)]
	g.walBackedOrder = order
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortTableSnapshotOrder(order)
	scratch := borrowRootReader()
	defer scratch.release()
	if err := g.publishWALBackedRootsLocked(order, scratch); err != nil {
		return nil, err
	}

	for _, c := range order {
		c.walBackedRetiredBaseline.Store(c.walBackedRetiredBytes())
	}
	g.walBackedLogicalBytes = 0
	g.foldedTxn.Store(g.txn)
	g.certTxn.Store(g.txn)
	g.certApplied.Store(g.applied)
	g.certificateSyncs.Add(1)
	g.barrierSyncs.Add(1)
	g.checkpoints.Add(1)
	return g.settleWALBackedMembershipLocked(), nil
}

// Publish the folded members' roots and read them back. A valid older bank can
// survive a torn publication.
// Never certify the new cut or release its predecessor on that evidence.
// reflushWALBackedPendingLocked makes every member durable at the cut about to
// be published. A member image pairs durableState's root with the
// writer-current free lineage, and a reader fold may have published
// device-silently since the member flush; flushing here, under the writers the
// caller holds, leaves nothing able to publish in between.
func reflushWALBackedPendingLocked(order []*Table) error {
	for _, c := range order {
		if !c.hasPendingWALBackedStateLocked() {
			continue
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (g *CheckpointGroup) publishWALBackedRootsLocked(order []*Table, scratch *ExactRootVectorScratch) error {
	for _, c := range order {
		c.writer.Lock()
	}
	if err := reflushWALBackedPendingLocked(order); err != nil {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
		return g.poisonLocked(err)
	}
	// Members joining or leaving at a later index than the cut stay out of
	// (or in) this vector; see AddMemberAt.
	published := walBackedVectorMembers(g.walBackedVector, g.members, g.applied)
	if len(published) != len(g.members) {
		g.walBackedVector = published
	}
	vector, err := appendWALBackedRootsLocked(scratch.outgoing, published, g.rootVectorSequence+1, walBackedCut(g.walGroupID, g.walLineage, g.applied), g.walBackedSeedLocked())
	for i := len(order) - 1; i >= 0; i-- {
		order[i].writer.Unlock()
	}
	if err != nil {
		return g.poisonLocked(err)
	}
	scratch.outgoing = vector.Members
	if walBackedMembershipCrossesCut(g.members, g.applied) {
		// The published membership changes at this cut. A bank pair proves
		// one member identity (and its geometry follows the count), so the
		// vector goes to a replacement file renamed over the current one.
		rvPath := filepath.Join(g.log.dir, ExactRootVectorFilename)
		next, replaceErr := g.log.replaceExactRootVectorAtomic(g.rootVectorCheckpoint, rvPath, vector)
		if replaceErr != nil {
			g.rootVectorCheckpoint = nil
			return g.poisonLocked(journalCommitOutcomeUnknown(replaceErr))
		}
		g.rootVectorCheckpoint = next
	} else if err := g.rootVectorCheckpoint.Publish(vector); err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	selected, floors, err := g.rootVectorCheckpoint.ReadInto(scratch)
	if err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	if !storeio.RootVectorSameContent(selected, vector) {
		return g.poisonLocked(journalCommitOutcomeUnknown(storeio.ErrRootVectorCorrupt))
	}
	if err := g.applyWALBackedFloorsAndTruncateLocked(order, published, floors); err != nil {
		return g.poisonLocked(err)
	}
	g.rootVectorSequence = selected.Sequence
	return nil
}

func (g *CheckpointGroup) applyWALBackedFloorsAndTruncateLocked(
	order []*Table,
	published []checkpointGroupMember,
	floors []RootVectorMemberFloor,
) error {
	for _, c := range order {
		c.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()
	if err := installWALBackedMemberFloors(published, floors); err != nil {
		return err
	}
	for _, c := range order {
		if err := c.truncateTailIfSafeLocked(); err != nil {
			return err
		}
	}
	return nil
}

// checkpointGroupMemberLimit is the member count the group's recovery format
// can name: the root-vector bank's own encoding bound for a WAL-backed group,
// and the fixed legacy certificate otherwise.

func (g *CheckpointGroup) sealWALBackedRetentionFloorLocked(applied uint64) (CheckpointRetentionWitness, error) {
	if applied == 0 || applied == math.MaxUint64 || applied != g.applied {
		return CheckpointRetentionWitness{}, ErrCheckpointRetentionWitness
	}
	if err := g.checkpointWALBackedLocked(); err != nil {
		return CheckpointRetentionWitness{}, err
	}
	commitment := walBackedRetentionCommitment(g.walGroupID, g.walLineage, applied)
	g.retentionApplied = applied
	g.retentionCommitment = commitment
	return CheckpointRetentionWitness{
		applied:    applied,
		commitment: commitment,
	}, nil
}

func (g *CheckpointGroup) validateWALBackedRetentionWitnessLocked(witness CheckpointRetentionWitness) error {
	if !validCheckpointRetentionWitness(witness) {
		return ErrCheckpointRetentionWitness
	}
	if g.certApplied.Load() < witness.applied {
		return ErrCheckpointRetentionWitness
	}
	expected := walBackedRetentionCommitment(g.walGroupID, g.walLineage, witness.applied)
	if witness.commitment != expected {
		return ErrCheckpointRetentionWitness
	}
	if g.retentionApplied != 0 && g.retentionApplied > witness.applied {
		return ErrCheckpointRetentionWitness
	}
	return nil
}
