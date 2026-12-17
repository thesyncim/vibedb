package replicatedstate

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// CatchUpRequestLedgerSplit reconciles an exclusively owned, private opaque
// staging table against one newer source snapshot. It compares all moving
// keys but writes only deltas. A failed attempt can leave a partial stage.
// Retry with the last successful image and the same or higher ReadIndex
// floor. Never serve a stage from a previous or failed attempt.
func (m *Machine) CatchUpRequestLedgerSplit(
	ctx context.Context, previous RequestLedgerSplitImage, minimumApplied uint64,
	stage *durable.Table, scratch *RequestLedgerSplitScratch,
) (RequestLedgerSplitImage, error) {
	var zero RequestLedgerSplitImage
	if ctx == nil || m == nil || stage == nil || scratch == nil || !previous.validSplit() ||
		previous.Fence.Applied == 0 || minimumApplied == 0 || previous.Digest == ([32]byte{}) {
		return zero, ErrRequestLedgerRead
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	image := RequestLedgerSplitImage{Parent: previous.Parent, Child: previous.Child}
	src := &scratch.snapshot
	if err := m.pinLedgerSplit(&image, max(previous.Fence.Applied, minimumApplied), src, stage); err != nil {
		return zero, err
	}
	if image.Fence.Binding != previous.Fence.Binding || image.Fence.RelationManifestDigest != previous.Fence.RelationManifestDigest || image.Fence.Applied == previous.Fence.Applied && image.Fence != previous.Fence {
		return zero, errors.Join(ErrWrongBinding, src.Close())
	}
	err := image.reconcile(ctx, src, stage, scratch)
	if err = errors.Join(err, src.Close()); err != nil {
		return zero, err
	}
	if image.Fence.Applied == previous.Fence.Applied && image != previous {
		return zero, ErrInconsistentSnapshot
	}
	dst := &scratch.stage
	if err = stage.SnapshotInto(dst); err != nil {
		return zero, err
	}
	err = image.Verify(ctx, dst, scratch)
	if err = errors.Join(err, dst.Close()); err != nil {
		return zero, err
	}
	return image, nil
}

func (r *RequestLedgerSplitImage) reconcile(ctx context.Context, src *durable.Snapshot, stage *durable.Table, scratch *RequestLedgerSplitScratch) error {
	before := &scratch.stage
	if err := stage.SnapshotInto(before); err != nil {
		return err
	}
	// Remove rows that disappeared (expiry, ACK GC, retired sequences) by
	// membership in the exact donor snapshot used for the upserts. Verify
	// key ownership before any deletion, including on an interrupted retry.
	var err error
	scratch.overflow, err = before.RangeRawBuffer(scratch.overflow[:0], func(k, _ []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !r.Child.ownsLedgerKey(k) {
			return ErrWrongBinding
		}
		exists, err := src.ContainsKey(k)
		if err != nil || exists {
			return err
		}
		_, err = stage.Delete(k)
		return err
	})
	if err = errors.Join(err, before.Close()); err != nil {
		return err
	}
	return r.stream(ctx, src, scratch, func(k, v []byte) error {
		old, found, err := stage.AppendRaw(scratch.compared[:0], k)
		if err != nil {
			return err
		}
		scratch.compared = old
		if found && bytes.Equal(old, v) {
			return nil
		}
		_, err = stage.Put(k, v)
		return err
	})
}

func (r RequestLedgerRange) ownsLedgerKey(k []byte) bool {
	if len(k) == 0 {
		return false
	}
	var home requestledger.LedgerHome
	var err error
	switch k[0] {
	case requestledger.StoragePrefix:
		view, e := requestledger.OpenStorageKey(k)
		home, err = view.Home, e
	case requestledger.PlanningExpiryStoragePrefix:
		_, home, _, err = requestledger.OpenPlanningExpiryKey(k)
	case requestledger.IssuerHighwaterStoragePrefix:
		home, _, err = requestledger.OpenIssuerHighwaterKey(k)
	case requestledger.IssuerSequenceStoragePrefix:
		home, _, _, err = requestledger.OpenIssuerSequenceKey(k)
	case requestledger.OpenRequestStoragePrefix:
		home, _, err = requestledger.OpenOpenRequestKey(k)
	default:
		return false
	}
	return err == nil && r.contains(home)
}
