//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
)

// ReserveReplicatedChildApply durably freezes the exact hidden apply and
// capture storage identities before any split artifact is staged.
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
	if d == nil || d.connector == nil {
		return ErrDatabaseClosed
	}
	adapter := &childReservationHostAdapter{d: d, meta: meta, reserved: reserved}
	return replstore.ReserveChildApply(adapter, toRSIdentity(expected), coldSnapshot, nil, nil)
}

// ReplicatedChildApplyReservation reports the exact durable reservation.
func (d *Database) ReplicatedChildApplyReservation(
	expected ReplicatedShardStoreIdentity,
) (ReplicatedApplyIdentity, bool, error) {
	if d == nil || d.connector == nil {
		return ReplicatedApplyIdentity{}, false, ErrDatabaseClosed
	}
	adapter := &childReservationHostAdapter{d: d}
	var out ReplicatedApplyIdentity
	found, err := replstore.ChildApplyReservation(adapter, toRSIdentity(expected), &out)
	if err != nil || !found {
		return ReplicatedApplyIdentity{}, false, err
	}
	return out, true, nil
}
