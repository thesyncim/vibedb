package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func (a *ShardParticipantAdapter) ScanFenceValidator() distributedtxn.ScanFenceValidator {
	v, _ := a.Store.(distributedtxn.ScanFenceValidator)
	return v
}

// CaptureScanFence samples the leader's committed index before the first
// strong SQL page. The page itself rejects outstanding shard intents.
func (s *ReplicatedShardParticipantStore) CaptureScanFence(ctx context.Context, group uint64) (distributedtxn.ScanFence, error) {
	var f distributedtxn.ScanFence
	ctx, err := s.withAuthority(ctx)
	if err != nil {
		return f, err
	}
	auth, ok := serviceauthz.FromContext(ctx)
	if !ok {
		return f, ErrReplicatedUnauthorized
	}
	snap := s.catalog.Current()
	if snap == nil {
		return f, ErrNoCatalog
	}
	route, err := s.resolveRoute(snap, group)
	if err != nil {
		return f, err
	}
	f.Authority = replicatedRouteID(route)
	f.Applied, err = s.executor.replicatedReadBarrier(ctx, route, auth, false)
	return f, err
}

// All of this transaction's writes are intent-locked before the second
// barrier. Each successful prepare required one distinct committed entry
// per page. A replicated coordinator begin precedes all prepares. Anything
// else, including retries and unrelated changes, requires a fresh snapshot.
func (s *ReplicatedShardParticipantStore) ValidateScanFence(ctx context.Context, group, txn uint64, readTS hlc.Timestamp, before distributedtxn.ScanFence) error {
	g := s.getOrCreateGroup(group)
	g.mu.RLock()
	stale := readTS.Less(g.commitFloor)
	var own uint64
	if stage := g.stagedTxns[txn]; stage != nil && stage.stagedRPC {
		own = 1
		if stage.paged {
			own = stage.progress.staged
		}
	}
	g.mu.RUnlock()
	if stale {
		return distributedtxn.ErrSerializationFailure
	}
	if records := s.txnRecords.Load(); records != nil {
		if anchor, ok := records.anchorFor(s.deriveTxnID(txn)); ok && anchor == group {
			own++
		}
	}
	after, err := s.CaptureScanFence(ctx, group)
	if err != nil {
		return err
	}
	return checkScanFence(before, after, own)
}

func checkScanFence(before, after distributedtxn.ScanFence, own uint64) error {
	if before.Applied == 0 || before.Authority != after.Authority || after.Applied < before.Applied || after.Applied-before.Applied != own {
		return distributedtxn.ErrSerializationFailure
	}
	return nil
}
