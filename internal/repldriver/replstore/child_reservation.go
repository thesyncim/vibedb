package replstore

import (
	"errors"
	"fmt"
	"os"
)

// ReserveChildApply executes the locking, validation, filesystem non-existence
// check, and catalog publication for ReserveReplicatedChildApply.
func ReserveChildApply(
	h ChildReservationHost,
	expected StoreIdentity,
	coldSnapshot bool,
	reservedMatches func() bool,
	currentMatches func() bool,
) error {
	errs := h.Errors()
	expected = OwnedIdentity(expected)
	h.ConnectorLock()
	defer h.ConnectorUnlock()
	busy, closed := h.ConnectorReady()
	if closed {
		return errs.DatabaseClosed
	}
	if busy {
		return errs.ChildStageBusy
	}
	h.CoreLock()
	defer h.CoreUnlock()
	ok, err := h.CanReserve(expected, coldSnapshot)
	if err != nil {
		return err
	}
	if !ok {
		return errs.StoreIdentity
	}
	if done, err := h.CheckApplyAndReservation(expected, reservedMatches, currentMatches); done || err != nil {
		return err
	}
	if err := h.SettleCatalogLocked(); err != nil {
		return err
	}
	for _, path := range h.ReservationPaths() {
		if _, err := os.Lstat(path); err == nil || !os.IsNotExist(err) {
			return errors.Join(errs.ApplyMismatch, err)
		}
	}
	published, err := h.PublishReservation()
	if err != nil || !published {
		return fmt.Errorf("vibedb: publish replicated child apply reservation: %w", err)
	}
	return nil
}

// ChildApplyReservation validates state and reads the durable reservation.
func ChildApplyReservation(h ChildReservationHost, expected StoreIdentity, dst any) (bool, error) {
	errs := h.Errors()
	h.ConnectorLock()
	defer h.ConnectorUnlock()
	_, closed := h.ConnectorReady()
	if closed {
		return false, errs.DatabaseClosed
	}
	h.CoreRLock()
	defer h.CoreRUnlock()
	found, pending, err := h.ReservationState(expected)
	if err != nil {
		return false, err
	}
	if pending {
		return false, errs.CommitOutcomeUnk
	}
	if !found {
		return false, nil
	}
	if err := h.ReadReservation(dst); err != nil {
		return false, err
	}
	return true, nil
}
