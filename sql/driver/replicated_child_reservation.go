//go:build !norepl

package driver

import (
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/store/durable"
)

// ReserveReplicatedChildApply durably freezes the exact hidden apply and
// capture storage identities before any split artifact is staged. The caller
// supplies the complete identity authenticated by the allocation authority;
// this method never mints or substitutes an identity. Exact retries are
// read-only validation after any unresolved catalog publication is settled.
func (d *Database) ReserveReplicatedChildApply(
	expected ReplicatedShardStoreIdentity,
	reserved ReplicatedApplyIdentity,
) error {
	return d.reserveReplicatedChildApply(expected, reserved, false)
}

func (d *Database) reserveReplicatedChildApply(
	expected ReplicatedShardStoreIdentity,
	reserved ReplicatedApplyIdentity,
	coldSnapshot bool,
) error {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return err
	}
	meta := replicatedApplyMetaFromIdentity(reserved)
	if err := meta.validate(&expected); err != nil {
		return err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	if d == nil || d.connector == nil {
		return ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil || connector.refs != 0 || connector.isExclusive() {
		return ErrReplicatedChildStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.getReplicatedChildStageClaim() != nil || core.getReplicatedApplyClaim() != nil ||
		core.catalog.getReplicatedShardStore() == nil || !core.catalog.getReplicatedShardStore().Equal(expected) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	if coldSnapshot {
		if core.checkpointGroup != nil || core.catalog.getReplicatedApply() != nil ||
			core.getReplicatedSnapshotStageClaim() != nil {
			return ErrReplicatedSnapshotStageProof
		}
		for ordinal := 0; ordinal < int(expected.RelationCount); ordinal++ {
			table := core.tables.get(expected.Relations[ordinal].Table)
			if table == nil || table.collection == nil || table.collection.Len() != 0 {
				return ErrReplicatedSnapshotStageProof
			}
		}
		// Fence this handle even if publication needs an exact retry.
		core.setReplicatedSeedPending(true)
	}
	if apply := core.catalog.getReplicatedApply(); apply != nil {
		if apply.identity().Equal(reserved) {
			return core.settleCatalogLocked()
		}
		return ErrReplicatedApplyMismatch
	}
	if current := core.catalog.getReplicatedChildApply(); current != nil {
		if current.identity().Equal(reserved) {
			return core.settleCatalogLocked()
		}
		return ErrReplicatedApplyMismatch
	}
	if err := core.settleCatalogLocked(); err != nil {
		return err
	}
	for _, path := range [...]string{core.replicatedApplyPath(&meta), core.replicatedCapturePath(&meta)} {
		if _, err := os.Lstat(path); err == nil || !os.IsNotExist(err) {
			return errors.Join(ErrReplicatedApplyMismatch, err)
		}
	}
	owned := meta
	core.catalog.setReplicatedChildApply(&owned)
	core.catalogWritePending = true
	published, err := core.persistCatalogLocked()
	if err != nil || !published {
		return fmt.Errorf("vibedb: publish replicated child apply reservation: %w", err)
	}
	return nil
}

// ReplicatedChildApplyReservation reports the exact durable reservation.
func (d *Database) ReplicatedChildApplyReservation(
	expected ReplicatedShardStoreIdentity,
) (ReplicatedApplyIdentity, bool, error) {
	if d == nil || d.connector == nil {
		return ReplicatedApplyIdentity{}, false, ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil {
		return ReplicatedApplyIdentity{}, false, ErrDatabaseClosed
	}
	core := connector.db
	core.mu.RLock()
	defer core.mu.RUnlock()
	if core.catalog.getReplicatedShardStore() == nil || !core.catalog.getReplicatedShardStore().Equal(expected) {
		return ReplicatedApplyIdentity{}, false, ErrReplicatedShardStoreIdentityMismatch
	}
	if core.catalogWritePending || core.catalogFencePending {
		return ReplicatedApplyIdentity{}, false, durable.ErrCommitOutcomeUnknown
	}
	if core.catalog.getReplicatedChildApply() == nil {
		return ReplicatedApplyIdentity{}, false, nil
	}
	return core.catalog.getReplicatedChildApply().identity(), true, nil
}
