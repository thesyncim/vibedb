//go:build !norepl

package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// AcquireReplicatedDataRead validates a fresh data cut, then either attaches
// it to an idle prepared slot or builds one ordinary session and preparation.
func (a *ReplicatedApply) AcquireReplicatedDataRead(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedDataRead(
		ctx, cut, text, parameterTypes, partialAggregate, options, nil,
	)
}

// AcquireReplicatedDataReadInto uses caller-owned lease storage. dst must be
// zero or finished, must not be copied while active, and must remain alive until
// Finish. The allocating API remains available for independently retained handles.
func (a *ReplicatedApply) AcquireReplicatedDataReadInto(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	_, err := a.acquireReplicatedDataRead(
		ctx, cut, text, parameterTypes, partialAggregate, options, dst,
	)
	return err
}

func (a *ReplicatedApply) acquireReplicatedDataRead(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !replicatedReadReuseTextBound(text) ||
		!replicatedReadReuseParamTypesBound(parameterTypes) {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	key, err := a.readReuseDataKey(text, parameterTypes, cutFenceDigest(cut))
	if err != nil {
		return nil, err
	}
	cache := a.replicatedReadReuseCache()
	if cache == nil {
		return nil, ErrReplicatedApplyClosed
	}
	slot, lease, err := cache.reserveInto(key, dst)
	if err != nil {
		return nil, err
	}
	if lease != nil {
		if bindErr := a.bindWarmDataReadSlot(ctx, cache, slot, lease, cut, key, options); bindErr != nil {
			_ = cache.finish(lease, bindErr)
			return nil, bindErr
		}
		return lease, nil
	}
	return a.acquireReplicatedDataReadCold(
		ctx, cache, slot, cut, text, parameterTypes, key, options, dst,
	)
}

func (a *ReplicatedApply) bindWarmDataReadSlot(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	lease *ReplicatedReadLease,
	cut *replicatedstate.DataReadCut,
	key replicatedReadReuseKey,
	options query.ExecOptions,
) error {
	defer cache.retireLeaseOnPanic(slot, lease)
	reader, constructErr := a.newDataReadSessionInto(
		ctx, cut, options, slot.reader,
	)
	if constructErr != nil {
		return constructErr
	}
	if reader != slot.reader {
		return ErrReplicatedReadReuseUnsupported
	}
	return a.validateReadReuseKey(key, slot.prepared)
}

func (a *ReplicatedApply) acquireReplicatedDataReadCold(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	var reader *ReplicatedReadSession
	defer cache.retirePendingOnPanic(slot, &reader)
	reader, err := a.newDataReadSessionInto(ctx, cut, options, nil)
	if err != nil {
		cache.cancelReservation(slot)
		return nil, err
	}
	return a.installReadLease(ctx, cache, slot, reader, text, parameterTypes, key, dst)
}

// AcquireReplicatedPointRead is the point-read counterpart. Point bytes are
// copied only into the fresh transaction state and are released on Finish.
func (a *ReplicatedApply) AcquireReplicatedPointRead(
	ctx context.Context,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, nil, false, [32]byte{}, false)
}

// AcquireReplicatedPointReadInto uses caller-owned lease storage. dst must be
// zero or finished, must not be copied while active, and must remain alive until
// Finish. The allocating API remains available for independently retained handles.
func (a *ReplicatedApply) AcquireReplicatedPointReadInto(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	_, err := a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, false, [32]byte{}, false)
	return err
}

// AcquireReplicatedTrustedPointReadInto is the trusted RF3 leader point-read
// fast path for a PointReadResult produced directly by Machine.PointReadInto.
// Because PointReadInto already validated key ownership against the live range
// and read a validated stored document, verifying the fence's manifest digest
// avoids re-parsing and re-validating the JSON payload before query execution.
func (a *ReplicatedApply) AcquireReplicatedTrustedPointReadInto(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, point replicatedstate.PointReadResult, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	if point.Fence.Applied == 0 || point.Fence.RelationManifestDigest == ([32]byte{}) {
		return ErrReplicatedApplyMismatch
	}
	manifest, err := a.machine.RelationManifestDigest()
	if err != nil {
		return err
	}
	if point.Fence.RelationManifestDigest != manifest {
		return ErrReplicatedApplyMismatch
	}
	_, err = a.acquireReplicatedPointRead(ctx, relation, keyBytes, point.Found, point.Value, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, true, manifest, true)
	return err
}

func (a *ReplicatedApply) acquireReplicatedPointRead(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease, trustedPoint bool, knownManifest [32]byte, hasManifest bool,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !replicatedReadReuseTextBound(text) ||
		!replicatedReadReuseParamTypesBound(parameterTypes) ||
		len(primaryPaths) == 0 || len(primaryPaths) > distribution.KeyspaceWidth {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	for _, p := range primaryPaths {
		if len(p) == 0 || len(p) > replicatedReadReuseMaxPath {
			return nil, ErrReplicatedReadReuseUnsupported
		}
	}
	var manifest [32]byte
	if hasManifest {
		manifest = knownManifest
	}
	key, err := a.readReuseKey(
		relation, primaryPaths, text, parameterTypes, manifest,
	)
	if err != nil {
		return nil, err
	}
	cache := a.replicatedReadReuseCache()
	if cache == nil {
		return nil, ErrReplicatedApplyClosed
	}
	slot, lease, err := cache.reserveInto(key, dst)
	if err != nil {
		return nil, err
	}
	if lease != nil {
		if bindErr := a.bindWarmPointReadSlot(
			ctx, cache, slot, lease, relation, keyBytes, found,
			raw, primaryPaths, key, options, trustedPoint,
		); bindErr != nil {
			_ = cache.finish(lease, bindErr)
			return nil, bindErr
		}
		return lease, nil
	}
	return a.acquireReplicatedPointReadCold(
		ctx, cache, slot, relation, keyBytes, found, raw,
		primaryPaths, text, parameterTypes, key, options, dst,
	)
}

func (a *ReplicatedApply) bindWarmPointReadSlot(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	lease *ReplicatedReadLease,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	trustedPoint bool,
) error {
	defer cache.retireLeaseOnPanic(slot, lease)
	if constructErr := a.bindPointExecutionChecked(
		ctx, relation, keyBytes, found, raw, primaryPaths,
		options, slot.reader, trustedPoint,
	); constructErr != nil {
		return constructErr
	}
	return a.validateReadReuseKey(key, slot.prepared)
}

func (a *ReplicatedApply) acquireReplicatedPointReadCold(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	var reader *ReplicatedReadSession
	defer cache.retirePendingOnPanic(slot, &reader)
	reader, err := a.newPointReadSessionInto(
		ctx, relation, keyBytes, found, raw, primaryPaths, options, nil,
	)
	if err != nil {
		cache.cancelReservation(slot)
		return nil, err
	}
	return a.installReadLease(ctx, cache, slot, reader, text, parameterTypes, key, dst)
}

// A panic can happen before or after install publishes the reader. Retire
// the reservation and close each distinct reader once.
func (c *replicatedReadReuseCache) retirePendingOnPanic(slot *replicatedReadReuseSlot, pending **ReplicatedReadSession) {
	if cause := recover(); cause != nil {
		installed := c.retire(slot)
		if *pending != installed {
			(*pending).closeReuseSlot()
		}
		installed.closeReuseSlot()
		panic(cause)
	}
}

func (a *ReplicatedApply) installReadLease(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	reader *ReplicatedReadSession,
	text string,
	parameterTypes []ParamType,
	key replicatedReadReuseKey,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	prepared, err := prepareReplicatedRead(ctx, reader, text, parameterTypes)
	if err == nil {
		// Preparation already succeeded. An unsupported shape can use this
		// lease once, then Finish retires it instead of parking it for reuse.
		cacheable := prepared.statement.replicatedReadReuseEligible()
		if cacheable {
			err = a.validateReadReuseKey(key, prepared)
			if errors.Is(err, ErrReplicatedReadReuseUnsupported) {
				cacheable, err = false, nil
			}
		}
		if err == nil {
			err = cache.install(slot, key, reader, prepared, cacheable)
		}
	}
	if err != nil {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, err
	}
	return cache.leaseForInto(slot, dst), nil
}

func setReadPreparationCancellation(parser *sqlast.Parser, ctx context.Context, cancel *query.CancelFlag) {
	if ctx.Done() == nil && cancel == nil {
		return
	}
	parser.SetCancellationCheck(func() error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	})
}

func prepareReplicatedRead(
	ctx context.Context, reader *ReplicatedReadSession, text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	reader.conn.retainReadPreparation = true
	defer func() { reader.conn.retainReadPreparation = false }()
	if len(parameterTypes) == 0 {
		return reader.Prepare(ctx, text)
	}
	return reader.PrepareWithParameterTypes(ctx, text, parameterTypes)
}
