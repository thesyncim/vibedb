package gateway

import (
	"context"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// DistributedShardGroupID maps a (distribution, shard) pair deterministically to
// a non-zero 64-bit participant group ID for distributedtxn.InteractiveCoordinator.
func DistributedShardGroupID(dist distribution.DistributionName, shard distribution.ShardID) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(dist) {
		h ^= uint64(dist[i])
		h *= prime64
	}
	h ^= 0
	h *= prime64
	for i := range len(shard) {
		h ^= uint64(shard[i])
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}

// ShardParticipantAdapter bridges distributedtxn.ParticipantStore,
// SingleGroupCommitter, and key paging to shard-level MVCC storage
// with optional hooks for shard RPC forwarding, observability, and fault testing.
type ShardParticipantAdapter struct {
	Store distributedtxn.ParticipantStore

	OnReadMVCC          func(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, readerTxnID uint64) error
	OnStageIntents      func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, intents []distributedtxn.WriteIntent) error
	OnValidateReads     func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte) error
	OnResolveIntent     func(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error
	OnCommitSingleGroup func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, intents []distributedtxn.WriteIntent) error
}

// NewShardParticipantAdapter wraps store (or a fresh MemoryParticipantStore if nil).
func NewShardParticipantAdapter(store distributedtxn.ParticipantStore) *ShardParticipantAdapter {
	if store == nil {
		store = distributedtxn.NewMemoryParticipantStore()
	}
	return &ShardParticipantAdapter{Store: store}
}

// ReadMVCC implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ReadMVCC(
	ctx context.Context,
	groupID uint64,
	key []byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) (distributedtxn.ParticipantReadResult, error) {
	if a.OnReadMVCC != nil {
		if err := a.OnReadMVCC(ctx, groupID, key, cut, readerTxnID); err != nil {
			return distributedtxn.ParticipantReadResult{}, err
		}
	}
	return a.Store.ReadMVCC(ctx, groupID, key, cut, readerTxnID)
}

// ReadMVCCBatchInto implements distributedtxn.ParticipantBatchScratchReader,
// forwarding to the wrapped store when supported and honoring OnReadMVCC hooks.
func (a *ShardParticipantAdapter) ReadMVCCBatchInto(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
	scratch *distributedtxn.ScanScratch,
) ([]distributedtxn.ParticipantReadResult, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if a.OnReadMVCC == nil {
		if br, ok := a.Store.(distributedtxn.ParticipantBatchScratchReader); ok {
			return br.ReadMVCCBatchInto(ctx, groupID, keys, cut, readerTxnID, scratch)
		}
		if br, ok := a.Store.(distributedtxn.ParticipantBatchReader); ok {
			res, err := br.ReadMVCCBatch(ctx, groupID, keys, cut, readerTxnID)
			if err != nil || scratch == nil {
				return res, err
			}
			out := scratch.AllocBatchResults(len(res))
			for i, r := range res {
				if r.Found && len(r.Value) > 0 {
					r.Value = scratch.AppendValue(r.Value)
				}
				out[i] = r
			}
			return out, nil
		}
	}
	var out []distributedtxn.ParticipantReadResult
	if scratch != nil {
		out = scratch.AllocBatchResults(len(keys))
	} else {
		out = make([]distributedtxn.ParticipantReadResult, len(keys))
	}
	for i, key := range keys {
		res, err := a.ReadMVCC(ctx, groupID, key, cut, readerTxnID)
		if err != nil {
			return nil, err
		}
		if scratch != nil && res.Found && len(res.Value) > 0 {
			res.Value = scratch.AppendValue(res.Value)
		}
		out[i] = res
	}
	return out, nil
}

// StageIntents implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) StageIntents(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnStageIntents != nil {
		if err := a.OnStageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
			return err
		}
	}
	return a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

// ValidateReads implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ValidateReads(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
) error {
	if a.OnValidateReads != nil {
		if err := a.OnValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys); err != nil {
			return err
		}
	}
	return a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys)
}

// ResolveIntent implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ResolveIntent(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) error {
	if a.OnResolveIntent != nil {
		if err := a.OnResolveIntent(ctx, groupID, txnID, commitTS, commit); err != nil {
			return err
		}
	}
	return a.Store.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

// CommitSingleGroup implements distributedtxn.SingleGroupCommitter when the
// wrapped store supports single-group atomic 1PC commits.
func (a *ShardParticipantAdapter) CommitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnCommitSingleGroup != nil {
		if err := a.OnCommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
			return err
		}
	}
	if committer, ok := a.Store.(distributedtxn.SingleGroupCommitter); ok {
		return committer.CommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents)
	}
	if err := a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
		return err
	}
	if len(readKeys) > 0 {
		if err := a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys); err != nil {
			_ = a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, false)
			return err
		}
	}
	return a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, true)
}

// SupportsReadSpans reports whether the wrapped participant validates
// read spans.
func (a *ShardParticipantAdapter) SupportsReadSpans() bool {
	return distributedtxn.CanValidateSpans(a.Store)
}

// MarkReadSpan implements distributedtxn.ReadSpanValidator.
func (a *ShardParticipantAdapter) MarkReadSpan(ctx context.Context, groupID uint64, prefix []byte, readTS hlc.Timestamp) error {
	v, ok := a.Store.(distributedtxn.ReadSpanValidator)
	if !ok {
		return fmt.Errorf("gateway: participant store %T does not validate read spans", a.Store)
	}
	return v.MarkReadSpan(ctx, groupID, prefix, readTS)
}

// ValidateReadSpans implements distributedtxn.ReadSpanValidator.
func (a *ShardParticipantAdapter) ValidateReadSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	spans distributedtxn.ReadSpanSet,
) error {
	v, ok := a.Store.(distributedtxn.ReadSpanValidator)
	if !ok {
		return fmt.Errorf("gateway: participant store %T does not validate read spans", a.Store)
	}
	return v.ValidateReadSpans(ctx, groupID, txnID, readTS, commitTS, spans)
}

// CommitSingleGroupSpans implements distributedtxn.SingleGroupSpanCommitter.
func (a *ShardParticipantAdapter) CommitSingleGroupSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
	spans distributedtxn.ReadSpanSet,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnCommitSingleGroup != nil {
		if err := a.OnCommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
			return err
		}
	}
	if committer, ok := a.Store.(distributedtxn.SingleGroupSpanCommitter); ok {
		return committer.CommitSingleGroupSpans(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
	}
	if err := a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
		return err
	}
	err := a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys)
	if err == nil {
		err = a.ValidateReadSpans(ctx, groupID, txnID, readTS, commitTS, spans)
	}
	if err != nil {
		_ = a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, false)
		return err
	}
	return a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, true)
}

// SupportsKeyPages reports the capability of the wrapped participant.
func (a *ShardParticipantAdapter) SupportsKeyPages() bool {
	return distributedtxn.CanPageKeys(a.Store)
}

// ScanKeyPageInto keeps paging at the storage layer, including the memory
// participant's scratch-backed fast path.
func (a *ShardParticipantAdapter) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, scratch *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	return distributedtxn.ReadKeyPage(ctx, a.Store, groupID, prefix, after, limit, scratch)
}

// ScanColumnPageInto forwards single-round-trip paged column scans when the
// wrapped store implements distributedtxn.ParticipantColumnPager.
func (a *ShardParticipantAdapter) ScanColumnPageInto(
	ctx context.Context,
	groupID uint64,
	prefix, after []byte,
	columns []string,
	cut hlc.ReadCut,
	readerTxnID uint64,
	limit int,
	dst *distributedtxn.ColumnPage,
) ([]byte, error) {
	if cp, ok := a.Store.(distributedtxn.ParticipantColumnPager); ok {
		return cp.ScanColumnPageInto(ctx, groupID, prefix, after, columns, cut, readerTxnID, limit, dst)
	}
	return nil, distributedtxn.ErrColumnPageFallback
}

// CleanupTxn forwards per-transaction cleanup when the wrapped store
// implements distributedtxn.ParticipantTxnCleaner.
func (a *ShardParticipantAdapter) CleanupTxn(txnID uint64) {
	if cleaner, ok := a.Store.(distributedtxn.ParticipantTxnCleaner); ok {
		cleaner.CleanupTxn(txnID)
	}
}

// AcquireRowLocks forwards distributed row-lock acquisition to the wrapped store.
func (a *ShardParticipantAdapter) AcquireRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	ownerTS hlc.Timestamp,
	req distributedtxn.RowLockAcquireRequest,
) (distributedtxn.RowLockResult, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.AcquireRowLocks(ctx, groupID, txnID, ownerTS, req)
	}
	return distributedtxn.RowLockResult{}, fmt.Errorf("gateway: participant store %T does not implement ParticipantRowLocker", a.Store)
}

// ReleaseRowLocks forwards distributed row-lock release to the wrapped store.
func (a *ShardParticipantAdapter) ReleaseRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) error {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.ReleaseRowLocks(ctx, groupID, txnID, keys)
	}
	return nil
}

// SettleRowLockHolder forwards a remote holder settle when the wrapped
// store supports it.
func (a *ShardParticipantAdapter) SettleRowLockHolder(
	ctx context.Context,
	groupID uint64,
	holder distributedtxn.ID,
) (bool, time.Time) {
	if settler, ok := a.Store.(distributedtxn.RowLockHolderSettler); ok {
		return settler.SettleRowLockHolder(ctx, groupID, holder)
	}
	return false, time.Time{}
}

// RenewRowLocks forwards distributed row-lock lease renewal to the wrapped store.
func (a *ShardParticipantAdapter) RenewRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	leaseTTL time.Duration,
) (bool, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.RenewRowLocks(ctx, groupID, txnID, leaseTTL)
	}
	return true, nil
}

// VerifyRowLocks forwards distributed row-lock verification to the wrapped store.
func (a *ShardParticipantAdapter) VerifyRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) (distributedtxn.RowLockResult, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.VerifyRowLocks(ctx, groupID, txnID, keys)
	}
	return distributedtxn.RowLockResult{}, fmt.Errorf("gateway: participant store %T does not implement ParticipantRowLocker", a.Store)
}

// RecordLockedPreimage forwards post-lock preimage recording when supported.
func (a *ShardParticipantAdapter) RecordLockedPreimage(groupID uint64, txnID uint64, key []byte, found bool, val []byte) {
	if rec, ok := a.Store.(lockedPreimageRecorder); ok {
		rec.RecordLockedPreimage(groupID, txnID, key, found, val)
	}
}
