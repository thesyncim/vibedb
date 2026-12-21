package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

var _ distributedtxn.ParticipantRowLocker = (*ReplicatedShardParticipantStore)(nil)

// lockedPreimageRecorder is an optional gateway-internal hook allowing
// DistributedTxSession.QueryPreparedLocked to record fresh post-lock row
// preimages on the participant store for Raft leader-failover digest-CAS.
type lockedPreimageRecorder interface {
	RecordLockedPreimage(groupID uint64, txnID uint64, key []byte, found bool, val []byte)
}

var _ lockedPreimageRecorder = (*ReplicatedShardParticipantStore)(nil)

func isReplicatedRowLockRefusal(err error) bool {
	return errors.Is(err, driver.ErrLockNotAvailable) ||
		errors.Is(err, driver.ErrDeadlockDetected) ||
		errors.Is(err, distributedtxn.ErrRowLocked) ||
		errors.Is(err, distributedtxn.ErrDeadlockDetected)
}

func mapReplicatedRowLockError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, driver.ErrDeadlockDetected) || errors.Is(err, distributedtxn.ErrDeadlockDetected) {
		if errors.Is(err, distributedtxn.ErrDeadlockDetected) {
			return err
		}
		return fmt.Errorf("%w: %w", distributedtxn.ErrDeadlockDetected, err)
	}
	if errors.Is(err, driver.ErrLockNotAvailable) || errors.Is(err, distributedtxn.ErrRowLocked) {
		if errors.Is(err, distributedtxn.ErrRowLocked) {
			return err
		}
		return fmt.Errorf("%w: %w", distributedtxn.ErrRowLocked, err)
	}
	return err
}

func (l *txnReadLog) recordLockedPreimage(key []byte, found bool, val []byte, scalarKind replicatedKeyKind, nowNano int64) {
	l.lastAccess = nowNano
	snap := makeObservedKeySnapshot(found, val, scalarKind)
	snap.locked = true
	if l.spill != nil {
		l.spill.put(key, snap, true)
		return
	}
	if l.index != nil {
		if idx, ok := l.index[string(key)]; ok {
			if snap.scalarKind == replicatedKeyKindUnknown {
				snap.scalarKind = l.entries[idx].obs.scalarKind
			}
			l.entries[idx].obs = snap
			return
		}
	} else {
		for i := range l.entries {
			e := &l.entries[i]
			if int(e.keyLen) == len(key) && string(l.keyBuf[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				if snap.scalarKind == replicatedKeyKindUnknown {
					snap.scalarKind = e.obs.scalarKind
				}
				e.obs = snap
				return
			}
		}
	}
	off := uint32(len(l.keyBuf))
	l.keyBuf = append(l.keyBuf, key...)
	idx := uint32(len(l.entries))
	l.entries = append(l.entries, txnReadEntry{
		keyOff: off,
		keyLen: uint32(len(key)),
		obs:    snap,
	})
	if l.index != nil {
		l.index[string(key)] = idx
	} else if len(l.entries) > txnReadLogLinearThreshold {
		l.index = make(map[string]uint32, len(l.entries)*2)
		for i := range l.entries {
			e := &l.entries[i]
			l.index[string(l.keyBuf[e.keyOff:e.keyOff+e.keyLen])] = uint32(i)
		}
	}
}

func (l *txnReadLog) clearLockedFlag(keys [][]byte) {
	if l != nil && l.spill != nil {
		if len(keys) == 0 {
			l.spill.unlock(nil)
		}
		for _, key := range keys {
			l.spill.unlock(key)
		}
		return
	}
	if l == nil || len(l.entries) == 0 {
		return
	}
	if len(keys) == 0 {
		for i := range l.entries {
			l.entries[i].obs.locked = false
		}
		return
	}
	for _, key := range keys {
		if l.index != nil {
			if idx, ok := l.index[string(key)]; ok {
				l.entries[idx].obs.locked = false
			}
			continue
		}
		for i := range l.entries {
			e := &l.entries[i]
			if int(e.keyLen) == len(key) && string(l.keyBuf[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				e.obs.locked = false
				break
			}
		}
	}
}

// RecordLockedPreimage records or refreshes the post-lock linearizable preimage
// of key on groupID for txnID so CommitSingleGroup / StageIntents emit exact
// digest-CAS mutations (MutationPutDigestEqual / MutationDeleteDigestEqual /
// MutationCheckDigestEqual), preventing silent lost updates even after Raft
// leader failover drops the volatile shard lock table.
func (s *ReplicatedShardParticipantStore) RecordLockedPreimage(groupID uint64, txnID uint64, key []byte, found bool, val []byte) {
	if s == nil || txnID == 0 || len(key) == 0 {
		return
	}
	g := s.getOrCreateGroup(groupID)
	nowNano := s.nowNano()
	g.mu.Lock()
	var scalarKind replicatedKeyKind
	if ks := g.lookupKey(key); ks != nil {
		scalarKind = ks.scalarKind
	}
	if g.txnReads == nil {
		g.txnReads = make(map[uint64]*txnReadLog)
	}
	reads := g.txnReads[txnID]
	if reads == nil {
		reads = acquireTxnReadLog()
		reads.scratchDir = g.scratchDir
		g.txnReads[txnID] = reads
		if len(g.txnReads) > g.txnReadsHighWater {
			g.txnReadsHighWater = len(g.txnReads)
		}
	}
	reads.recordLockedPreimage(key, found, val, scalarKind, nowNano)
	g.mu.Unlock()
}

func toWireRowLockStrength(s distributedtxn.RowLockStrength) shardservice.RowLockStrength {
	switch s {
	case distributedtxn.RowLockStrengthKeyShare:
		return shardservice.RowLockStrengthKeyShare
	case distributedtxn.RowLockStrengthShare:
		return shardservice.RowLockStrengthShare
	case distributedtxn.RowLockStrengthNoKeyUpdate:
		return shardservice.RowLockStrengthNoKeyUpdate
	default:
		return shardservice.RowLockStrengthUpdate
	}
}

func toWireRowLockWaitMode(w distributedtxn.RowLockWaitMode) shardservice.RowLockWaitMode {
	switch w {
	case distributedtxn.RowLockWaitNoWait:
		return shardservice.RowLockWaitNoWait
	case distributedtxn.RowLockWaitSkipLocked:
		return shardservice.RowLockWaitSkipLocked
	default:
		return shardservice.RowLockWaitBlock
	}
}

func (s *ReplicatedShardParticipantStore) encodeRowLockKeys(
	authCtx context.Context,
	snap *Snapshot,
	groupID uint64,
	route ReplicatedRoute,
	g *replicatedParticipantGroup,
	txnID uint64,
	keys [][]byte,
) ([]shardservice.ReplicatedRowLockKey, error) {
	out := make([]shardservice.ReplicatedRowLockKey, len(keys))
	for i, key := range keys {
		table, raw, isOrdered, ok := DecodeDistributedKeyAny(key)
		if !ok {
			return nil, fmt.Errorf("gateway: invalid distributed row-lock key %q", key)
		}
		profile, spec, manifest, err := s.resolveTableProfile(snap, table)
		if err != nil {
			return nil, err
		}
		if isOrdered {
			out[i] = shardservice.ReplicatedRowLockKey{
				Relation: profile.Relation,
				Key:      bytes.Clone(raw),
			}
			continue
		}
		pk := string(raw)
		var hint replicatedKeyKind
		g.mu.RLock()
		if obs, hasObs := g.txnReadLocked(txnID, key); hasObs {
			hint = obs.scalarKind
		}
		if hint == replicatedKeyKindUnknown {
			if ks := g.lookupKey(key); ks != nil {
				hint = ks.scalarKind
			}
		}
		g.mu.RUnlock()

		primary, fallback, scErr := s.resolveScalarForKey(spec, manifest, route, pk, hint)
		if scErr != nil {
			return nil, scErr
		}
		scalar := primary
		if fallback != nil {
			// Disambiguate numeric-looking PK against actual shard storage once and cache scalarKind.
			_, discovered, readErr := s.readPointFromShard(authCtx, groupID, table, pk, nil, hint)
			if readErr == nil && discovered != replicatedKeyKindUnknown {
				g.mu.Lock()
				ks := g.getOrCreateKey(key)
				g.setScalarKind(ks, discovered)
				g.mu.Unlock()
				if discovered == replicatedKeyKindString {
					scalar = *fallback
				} else {
					scalar = primary
				}
			}
		}
		orderedKey, keyErr := encodeOrderedScalarKey(scalar)
		if keyErr != nil {
			return nil, keyErr
		}
		out[i] = shardservice.ReplicatedRowLockKey{
			Relation: profile.Relation,
			Key:      orderedKey,
		}
	}
	return out, nil
}

func durationToMillisUint32(d time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms <= 0 {
		return 1
	}
	if ms > int64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(ms)
}

// AcquireRowLocks implements distributedtxn.ParticipantRowLocker via native Op-18 RPCs.
func (s *ReplicatedShardParticipantStore) AcquireRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	ownerTS hlc.Timestamp,
	req distributedtxn.RowLockAcquireRequest,
) (distributedtxn.RowLockResult, error) {
	if err := ctx.Err(); err != nil {
		return distributedtxn.RowLockResult{}, err
	}
	if len(req.Keys) == 0 {
		return distributedtxn.RowLockResult{OwnerActive: true}, nil
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return distributedtxn.RowLockResult{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return distributedtxn.RowLockResult{}, ErrNoCatalog
	}
	g := s.getOrCreateGroup(groupID)
	ownerID := shardservice.RowLockOwnerID(s.deriveTxnID(txnID))
	wireOwnerTS := uint64(ownerTS.WallTime)
	if wireOwnerTS == 0 {
		wireOwnerTS = 1
	}
	leaseTTL := req.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = distributedtxn.DefaultRowLockLeaseTTL
	}
	wireStrength := toWireRowLockStrength(req.Strength)
	wireWaitMode := toWireRowLockWaitMode(req.WaitMode)
	wireLeaseMs := durationToMillisUint32(leaseTTL)
	wireWaitMs := durationToMillisUint32(req.WaitTimeout)
	capNeeded := serviceauthz.CapabilityDataWrite
	if !req.Strength.IsExclusive() {
		capNeeded = serviceauthz.CapabilityDataRead
	}

	bitmap := make([]byte, (len(req.Keys)+7)/8)
	totalAcquired := 0
	var lastTerm uint64
	var acquiredSoFar [][]byte

	for start := 0; start < len(req.Keys); start += shardservice.MaxReplicatedRowLockKeys {
		end := min(start+shardservice.MaxReplicatedRowLockKeys, len(req.Keys))
		chunk := req.Keys[start:end]

		var (
			chunkRes shardservice.ReplicatedRowLockResultValue
			chunkErr error
		)
		for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				chunkErr = routeErr
				break
			}
			wireKeys, encErr := s.encodeRowLockKeys(authCtx, snap, groupID, route, g, txnID, chunk)
			if encErr != nil {
				chunkErr = encErr
				break
			}
			resVal, _, rpcErr := s.executor.RowLock(authCtx, route, capNeeded, shardservice.ReplicatedRowLockRequest{
				Action:        shardservice.RowLockActionAcquire,
				OwnerID:       ownerID,
				OwnerTS:       wireOwnerTS,
				OwnerTag:      txnID,
				Strength:      wireStrength,
				WaitMode:      wireWaitMode,
				HasPriorLocks: req.HasPriorLocks || len(acquiredSoFar) > 0,
				LeaseTTLMs:    wireLeaseMs,
				WaitTimeoutMs: wireWaitMs,
				Keys:          wireKeys,
			})
			if rpcErr != nil {
				if next, ok := s.maybeRefresh(authCtx, snap, rpcErr); ok {
					snap = next
					continue
				}
				chunkErr = mapReplicatedRowLockError(rpcErr)
				if holder, tag, ok := replicatedRowLockHolder(rpcErr); ok && tag != 0 &&
					s.deriveTxnID(tag) == holder {
					// The holder's ID re-derives from its tag under this
					// gateway's salt: it is a transaction of ours.
					chunkErr = &distributedtxn.RowLockHolderError{Local: tag, Err: chunkErr}
				}
				break
			}
			chunkRes = resVal
			chunkErr = nil
			break
		}
		if chunkErr != nil {
			if len(acquiredSoFar) > 0 {
				_ = s.ReleaseRowLocks(context.WithoutCancel(ctx), groupID, txnID, acquiredSoFar)
			}
			return distributedtxn.RowLockResult{}, chunkErr
		}
		lastTerm = chunkRes.Term
		for i := range chunk {
			if chunkRes.Acquired(i) {
				globalIdx := start + i
				bitmap[globalIdx>>3] |= 1 << (uint(globalIdx) & 7)
				totalAcquired++
				if len(req.Keys) > shardservice.MaxReplicatedRowLockKeys {
					acquiredSoFar = append(acquiredSoFar, chunk[i])
				}
			}
		}
	}

	return distributedtxn.RowLockResult{
		OwnerActive:   true,
		Term:          lastTerm,
		KeyCount:      len(req.Keys),
		AcquiredCount: totalAcquired,
		AcquiredMask:  bitmap,
	}, nil
}

// ReleaseRowLocks implements distributedtxn.ParticipantRowLocker via native Op-18 RPCs.
// An empty keys slice releases ALL locks held by txnID on groupID.
func (s *ReplicatedShardParticipantStore) ReleaseRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) error {
	if s == nil || txnID == 0 {
		return nil
	}
	releaseCtx, err := s.withAuthority(context.WithoutCancel(ctx))
	if err != nil {
		return err
	}
	g := s.getGroup(groupID)
	if g != nil {
		g.mu.Lock()
		if g.txnReads != nil {
			g.txnReads[txnID].clearLockedFlag(keys)
		}
		g.mu.Unlock()
	}
	snap := s.catalog.Current()
	if snap == nil {
		return nil
	}
	ownerID := shardservice.RowLockOwnerID(s.deriveTxnID(txnID))

	if len(keys) == 0 {
		for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				return routeErr
			}
			_, _, rpcErr := s.executor.RowLock(releaseCtx, route, serviceauthz.CapabilityDataWrite, shardservice.ReplicatedRowLockRequest{
				Action:  shardservice.RowLockActionRelease,
				OwnerID: ownerID,
			})
			if rpcErr == nil {
				return nil
			}
			if next, ok := s.maybeRefresh(releaseCtx, snap, rpcErr); ok {
				snap = next
				continue
			}
			return rpcErr
		}
		return ErrStaleGeneration
	}

	g = s.getOrCreateGroup(groupID)
	for start := 0; start < len(keys); start += shardservice.MaxReplicatedRowLockKeys {
		end := min(start+shardservice.MaxReplicatedRowLockKeys, len(keys))
		chunk := keys[start:end]
		var chunkErr error
		for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				chunkErr = routeErr
				break
			}
			wireKeys, encErr := s.encodeRowLockKeys(releaseCtx, snap, groupID, route, g, txnID, chunk)
			if encErr != nil {
				chunkErr = encErr
				break
			}
			_, _, rpcErr := s.executor.RowLock(releaseCtx, route, serviceauthz.CapabilityDataWrite, shardservice.ReplicatedRowLockRequest{
				Action:  shardservice.RowLockActionRelease,
				OwnerID: ownerID,
				Keys:    wireKeys,
			})
			if rpcErr == nil {
				chunkErr = nil
				break
			}
			if next, ok := s.maybeRefresh(releaseCtx, snap, rpcErr); ok {
				snap = next
				continue
			}
			chunkErr = rpcErr
			break
		}
		if chunkErr != nil {
			return chunkErr
		}
	}
	return nil
}

// RenewRowLocks implements distributedtxn.ParticipantRowLocker via native Op-18 RPCs.
func (s *ReplicatedShardParticipantStore) RenewRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	leaseTTL time.Duration,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return false, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return false, ErrNoCatalog
	}
	if leaseTTL <= 0 {
		leaseTTL = distributedtxn.DefaultRowLockLeaseTTL
	}
	ownerID := shardservice.RowLockOwnerID(s.deriveTxnID(txnID))
	wireLeaseMs := durationToMillisUint32(leaseTTL)
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return false, routeErr
		}
		resVal, _, rpcErr := s.executor.RowLock(authCtx, route, serviceauthz.CapabilityDataWrite, shardservice.ReplicatedRowLockRequest{
			Action:     shardservice.RowLockActionRenew,
			OwnerID:    ownerID,
			LeaseTTLMs: wireLeaseMs,
		})
		if rpcErr == nil {
			return resVal.OwnerActive, nil
		}
		if next, ok := s.maybeRefresh(authCtx, snap, rpcErr); ok {
			snap = next
			continue
		}
		return false, rpcErr
	}
	return false, ErrStaleGeneration
}

// VerifyRowLocks implements distributedtxn.ParticipantRowLocker via native Op-18 RPCs.
func (s *ReplicatedShardParticipantStore) VerifyRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) (distributedtxn.RowLockResult, error) {
	if err := ctx.Err(); err != nil {
		return distributedtxn.RowLockResult{}, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return distributedtxn.RowLockResult{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return distributedtxn.RowLockResult{}, ErrNoCatalog
	}
	g := s.getOrCreateGroup(groupID)
	ownerID := shardservice.RowLockOwnerID(s.deriveTxnID(txnID))
	bitmap := make([]byte, (len(keys)+7)/8)
	totalVerified := 0
	ownerActive := true
	var lastTerm uint64

	if len(keys) == 0 {
		for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				return distributedtxn.RowLockResult{}, routeErr
			}
			resVal, _, rpcErr := s.executor.RowLock(authCtx, route, serviceauthz.CapabilityDataRead, shardservice.ReplicatedRowLockRequest{
				Action:  shardservice.RowLockActionVerify,
				OwnerID: ownerID,
			})
			if rpcErr == nil {
				return distributedtxn.RowLockResult{
					OwnerActive: resVal.OwnerActive,
					Term:        resVal.Term,
				}, nil
			}
			if next, ok := s.maybeRefresh(authCtx, snap, rpcErr); ok {
				snap = next
				continue
			}
			return distributedtxn.RowLockResult{}, rpcErr
		}
		return distributedtxn.RowLockResult{}, ErrStaleGeneration
	}

	for start := 0; start < len(keys); start += shardservice.MaxReplicatedRowLockKeys {
		end := min(start+shardservice.MaxReplicatedRowLockKeys, len(keys))
		chunk := keys[start:end]
		var (
			chunkRes shardservice.ReplicatedRowLockResultValue
			chunkErr error
		)
		for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				chunkErr = routeErr
				break
			}
			wireKeys, encErr := s.encodeRowLockKeys(authCtx, snap, groupID, route, g, txnID, chunk)
			if encErr != nil {
				chunkErr = encErr
				break
			}
			resVal, _, rpcErr := s.executor.RowLock(authCtx, route, serviceauthz.CapabilityDataRead, shardservice.ReplicatedRowLockRequest{
				Action:  shardservice.RowLockActionVerify,
				OwnerID: ownerID,
				Keys:    wireKeys,
			})
			if rpcErr == nil {
				chunkRes = resVal
				chunkErr = nil
				break
			}
			if next, ok := s.maybeRefresh(authCtx, snap, rpcErr); ok {
				snap = next
				continue
			}
			chunkErr = rpcErr
			break
		}
		if chunkErr != nil {
			return distributedtxn.RowLockResult{}, chunkErr
		}
		lastTerm = chunkRes.Term
		if !chunkRes.OwnerActive {
			ownerActive = false
		}
		for i := range chunk {
			if chunkRes.Acquired(i) {
				globalIdx := start + i
				bitmap[globalIdx>>3] |= 1 << (uint(globalIdx) & 7)
				totalVerified++
			}
		}
	}

	return distributedtxn.RowLockResult{
		OwnerActive:   ownerActive,
		Term:          lastTerm,
		KeyCount:      len(keys),
		AcquiredCount: totalVerified,
		AcquiredMask:  bitmap,
	}, nil
}
