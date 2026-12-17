package gateway

import (
	"context"
	"errors"
	"time"
)

// RequestLedgerDirectory binds on-demand refreshes to the same authority
// that verifies the head witness. No timer or watcher runs between requests.
func (a *ReplicatedCatalogAuthority) RequestLedgerDirectory() (*DurableRequestLedgerTopologyHolder, error) {
	if a == nil {
		return nil, ErrReplicatedCatalog
	}
	h, err := NewCatalogDurableRequestLedgerTopologyHolder(a.holder)
	if err != nil {
		return nil, err
	}
	h.readCertified = a.Read
	return h, nil
}

// Rehome only an explicitly refused admission. An applied index belongs to
// one group and must never be reused as a read floor on its successor.
func (h *DurableRequestLedgerTopologyHolder) successor(ctx context.Context, old DurableRequestLedgerHome) (DurableRequestLedgerHome, error) {
	if h == nil || h.catalog == nil {
		return old, ErrDurableRequestStaleHome
	}
	var delay time.Duration
	for {
		if err := ctx.Err(); err != nil {
			return old, err
		}
		next, g, ok := h.Lookup(old.Point)
		if !ok || g < old.TopologyGeneration {
			return old, ErrDurableRequestUnavailable
		}
		if g > old.TopologyGeneration && next.Identity != old.Identity {
			return next, nil
		}
		if h.readCertified == nil {
			return old, ErrDurableRequestStaleHome
		}
		// Subscribe before checking the generation so the local catalog
		// CAS wakes a waiter even if it races timer setup. Ordinary query
		// lease releases must not wake the handoff or cause another read.
		if delay > 0 {
			changed := h.catalog.publication()
			if current := h.catalog.Current(); current == nil || current.Generation() != g {
				continue
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return old, ctx.Err()
			case <-changed:
				timer.Stop()
				continue
			case <-timer.C:
			}
		}
		// Share the ordinary catalog refresh coordinator with SQL readers.
		// Only a certified read can publish a changed range identity.
		err := h.catalog.refreshAfter(ctx, g, func(ctx context.Context, _ uint64) (*Snapshot, error) { return h.readCertified(ctx) })
		if err != nil && !errors.Is(err, ErrStaleGeneration) {
			return old, errors.Join(ErrDurableRequestStaleHome, err)
		}
		delay = min(100*time.Millisecond, 2*delay+time.Millisecond)
	}
}
