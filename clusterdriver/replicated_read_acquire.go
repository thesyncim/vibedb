package clusterdriver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// AcquireReplicatedDataRead validates a fresh data cut, then either attaches
// it to an idle prepared slot or builds one ordinary session and preparation.
func (a *ReplicatedApply) AcquireReplicatedDataRead(
	ctx context.Context,
	cut *replread.DataReadCut,
	text string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedDataRead(
		ctx, cut, text, parameterTypes, partialAggregate, options, nil,
	)
}

// AcquireReplicatedDataReadInto uses caller-owned lease storage.
func (a *ReplicatedApply) AcquireReplicatedDataReadInto(
	ctx context.Context,
	cut *replread.DataReadCut,
	text string,
	parameterTypes []sqldriver.ParamType,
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

func (a *ReplicatedApply) acquireReplicatedReadLease(
	ctx context.Context,
	key replicatedReadReuseKey,
	text string,
	parameterTypes []sqldriver.ParamType,
	dst *ReplicatedReadLease,
	bindWarm func(*ReplicatedReadSession) error,
	newCold func() (*ReplicatedReadSession, error),
) (*ReplicatedReadLease, error) {
	cache := a.replicatedReadReuseCache()
	if cache == nil {
		return nil, ErrReplicatedApplyClosed
	}
	slot, lease, err := cache.reserveInto(key, dst)
	if err != nil {
		return nil, err
	}
	if lease != nil {
		bindErr := func() error {
			defer cache.retireLeaseOnPanic(slot, lease)
			if err := bindWarm(slot.reader); err != nil {
				return err
			}
			return a.validateReadReuseKey(key, slot.prepared)
		}()
		if bindErr != nil {
			_ = cache.finish(lease, bindErr)
			return nil, bindErr
		}
		return lease, nil
	}
	var reader *ReplicatedReadSession
	defer cache.retirePendingOnPanic(slot, &reader)
	reader, err = newCold()
	if err != nil {
		cache.cancelReservation(slot)
		return nil, err
	}
	return a.installReadLease(ctx, cache, slot, reader, text, parameterTypes, key, dst)
}

func (a *ReplicatedApply) acquireReplicatedDataRead(
	ctx context.Context,
	cut *replread.DataReadCut,
	text string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !sqldriver.ReplicatedReadReuseTextBound(text) ||
		!sqldriver.ReplicatedReadReuseParamTypesBound(parameterTypes) {
		return nil, sqldriver.ErrReplicatedReadReuseUnsupported
	}
	key, err := a.readReuseDataKey(text, parameterTypes, cutFenceDigest(cut))
	if err != nil {
		return nil, err
	}
	return a.acquireReplicatedReadLease(ctx, key, text, parameterTypes, dst,
		func(slotReader *ReplicatedReadSession) error {
			reader, constructErr := a.newDataReadSessionInto(ctx, cut, options, slotReader)
			if constructErr != nil {
				return constructErr
			}
			if reader != slotReader {
				return sqldriver.ErrReplicatedReadReuseUnsupported
			}
			return nil
		},
		func() (*ReplicatedReadSession, error) {
			return a.newDataReadSessionInto(ctx, cut, options, nil)
		},
	)
}

// AcquireReplicatedPointRead is the point-read counterpart.
func (a *ReplicatedApply) AcquireReplicatedPointRead(
	ctx context.Context,
	relation replread.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	text string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, nil, false, [32]byte{}, false)
}

// AcquireReplicatedPointReadInto uses caller-owned lease storage.
func (a *ReplicatedApply) AcquireReplicatedPointReadInto(ctx context.Context,
	relation replread.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []sqldriver.ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	_, err := a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, false, [32]byte{}, false)
	return err
}

// AcquireReplicatedTrustedPointReadInto is the trusted RF3 leader point-read fast path.
func (a *ReplicatedApply) AcquireReplicatedTrustedPointReadInto(ctx context.Context,
	relation replread.RelationID, keyBytes []byte, point replread.PointReadResult, primaryPaths [][]byte,
	text string, parameterTypes []sqldriver.ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	if !replread.HasTrustedPointFence(point) {
		return ErrReplicatedApplyMismatch
	}
	manifest, err := a.machine.RelationManifestDigest()
	if err != nil {
		return err
	}
	if err := replread.CheckTrustedPointFence(point, manifest, ErrReplicatedApplyMismatch); err != nil {
		return err
	}
	_, err = a.acquireReplicatedPointRead(ctx, relation, keyBytes, point.Found, point.Value, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, true, manifest, true)
	return err
}

func (a *ReplicatedApply) acquireReplicatedPointRead(ctx context.Context,
	relation replread.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []sqldriver.ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease, trustedPoint bool, knownManifest [32]byte, hasManifest bool,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !sqldriver.ReplicatedReadReuseTextBound(text) ||
		!sqldriver.ReplicatedReadReuseParamTypesBound(parameterTypes) {
		return nil, sqldriver.ErrReplicatedReadReuseUnsupported
	}
	if err := replread.ValidatePrimaryPaths(primaryPaths, sqldriver.ReplicatedReadReuseMaxPath, sqldriver.ErrReplicatedReadReuseUnsupported); err != nil {
		return nil, err
	}
	var manifest [32]byte
	if hasManifest {
		manifest = knownManifest
	}
	key, err := a.readReuseKey(relation, primaryPaths, text, parameterTypes, manifest)
	if err != nil {
		return nil, err
	}
	return a.acquireReplicatedReadLease(ctx, key, text, parameterTypes, dst,
		func(slotReader *ReplicatedReadSession) error {
			return a.bindPointExecutionChecked(
				ctx, relation, keyBytes, found, raw, primaryPaths,
				options, slotReader, trustedPoint,
			)
		},
		func() (*ReplicatedReadSession, error) {
			return a.newPointReadSessionInto(
				ctx, relation, keyBytes, found, raw, primaryPaths, options, nil,
			)
		},
	)
}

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
	parameterTypes []sqldriver.ParamType,
	key replicatedReadReuseKey,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	prepared, err := prepareReplicatedRead(ctx, reader, text, parameterTypes)
	if err == nil {
		// TODO(seam): Prepared does not expose Statement()/StmtHost accessor.
		cacheable := sqldriver.AsStmtHost(prepared.statement).ReplicatedReadReuseEligible()
		if cacheable {
			err = a.validateReadReuseKey(key, prepared)
			if errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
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
	replread.SetReadPreparationCancellation(parser, ctx, cancel, sqldriver.ContextCheckpoint)
}

func prepareReplicatedRead(
	ctx context.Context, reader *ReplicatedReadSession, text string,
	parameterTypes []sqldriver.ParamType,
) (*sqldriver.Prepared, error) {
	// TODO(seam): conn.retainReadPreparation is unexported in sql/driver.
	reader.conn.retainReadPreparation = true
	defer func() { reader.conn.retainReadPreparation = false }()
	if len(parameterTypes) == 0 {
		return reader.Prepare(ctx, text)
	}
	return reader.PrepareWithParameterTypes(ctx, text, parameterTypes)
}
