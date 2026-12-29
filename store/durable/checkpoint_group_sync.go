package durable

import "math"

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
	return g.checkpointWALBackedLocked()
}

// Checkpoint durably publishes the current exact-root vector and folds every
// dirty member.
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
	err := g.checkpointWALBackedLocked()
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
// durable root vector and does nothing otherwise.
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

// SealRetentionFloor publishes a durable root vector at applied (if needed)
// and returns the retention witness bound to this WAL-backed group lineage.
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
	return g.sealWALBackedRetentionFloorLocked(applied)
}

// ValidateRetentionWitness checks witness against this WAL-backed group's
// lineage and durable applied cut.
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
	return g.validateWALBackedRetentionWitnessLocked(witness)
}

func validCheckpointRetentionWitness(witness CheckpointRetentionWitness) bool {
	return witness.applied != 0 && witness.applied != math.MaxUint64 &&
		witness.commitment != ([24]byte{})
}

// foldedAtVisibleCut reports whether every visible transaction in the group
// has already been published and physically folded.
func (g *CheckpointGroup) foldedAtVisibleCut() bool {
	if g == nil {
		return true
	}
	visible := g.visibleTxn.Load()
	return g.foldedTxn.Load() >= visible && g.certTxn.Load() >= visible
}

func (g *CheckpointGroup) checkpointLocked() error {
	return g.checkpointWALBackedLocked()
}
