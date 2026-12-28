package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

func (s *ReplicatedShardParticipantStore) readPointFromShard(
	ctx context.Context,
	groupID uint64,
	table string,
	orderedKey []byte,
) (ReplicatedPointResult, error) {
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return ReplicatedPointResult{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ReplicatedPointResult{}, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return ReplicatedPointResult{}, routeErr
		}
		profile, _, _, profErr := s.resolveTableProfile(snap, table)
		if profErr != nil {
			return ReplicatedPointResult{}, profErr
		}
		res, readErr := s.executor.ReadPoint(authCtx, route, ReplicatedPointRead{
			Relation:       profile.Relation,
			Key:            orderedKey,
			MinimumApplied: 1,
			MaxValueBytes:  profile.MaxDocumentBytes,
			Linearizable:   true,
		})
		if readErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, readErr); ok {
				snap = next
				continue
			}
			return ReplicatedPointResult{}, readErr
		}
		return res, nil
	}
	return ReplicatedPointResult{}, ErrStaleGeneration
}

// ReadMVCC implements distributedtxn.ParticipantStore by executing a live RF3
// leader point read and evaluating global HLC MVCC visibility and active intent
// conflicts.
func (s *ReplicatedShardParticipantStore) ReadMVCC(
	ctx context.Context,
	groupID uint64,
	key []byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) (distributedtxn.ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return distributedtxn.ParticipantReadResult{}, err
	}
	isGidx := isDistributedGlobalIndexKey(key)
	table, orderedKey, ok := splitDistributedKey(key)
	if !ok && !isGidx {
		return distributedtxn.ParticipantReadResult{}, fmt.Errorf("gateway: invalid distributed key %q", key)
	}
	g := s.getOrCreateGroup(groupID)

	g.mu.RLock()
	if ks := g.lookupKey(key); ks != nil {
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID {
			if cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
				conflictTxn := ks.activeIntentTxn
				conflictTS := ks.activeIntentTS
				g.mu.RUnlock()
				return distributedtxn.ParticipantReadResult{
					IntentConflict: true,
					ConflictTxnID:  conflictTxn,
					VersionTS:      conflictTS,
				}, nil
			}
		}
	}
	g.mu.RUnlock()

	var (
		pt  ReplicatedPointResult
		err error
	)
	if isGidx {
		pt, err = s.readPointGlobalIndexFromShard(ctx, groupID, key)
	} else {
		pt, err = s.readPointFromShard(ctx, groupID, table, orderedKey)
	}
	if err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			var conflictTxn uint64
			var conflictTS hlc.Timestamp
			g.mu.RLock()
			if ks := g.lookupKey(key); ks != nil && ks.activeIntentTxn != 0 {
				conflictTxn = ks.activeIntentTxn
				conflictTS = ks.activeIntentTS
			}
			g.mu.RUnlock()
			return distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  conflictTxn,
				VersionTS:      conflictTS,
			}, nil
		}
		return distributedtxn.ParticipantReadResult{}, err
	}

	nowNano := s.nowNano()
	g.mu.Lock()
	defer func() {
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}()
	ks := g.readKeyStateLocked(key, cut.ReadTS)
	if restart, ok := g.floorRestartLocked(cut); ok {
		return restart, nil
	}
	if ks != nil && ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID {
		if cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
			return distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  ks.activeIntentTxn,
				VersionTS:      ks.activeIntentTS,
			}, nil
		}
	}
	if ks != nil && !ks.latestCommitted.IsEmpty() {
		decision := cut.Classify(ks.latestCommitted)
		if decision == hlc.ReadUncertainRestart {
			return distributedtxn.ParticipantReadResult{
				Decision:  hlc.ReadUncertainRestart,
				VersionTS: ks.latestCommitted,
			}, nil
		}
		if decision == hlc.ReadInvisible {
			// A newer transaction committed after cut.ReadTS; serve the historical
			// snapshot version visible at cut.
			res := ks.chain.Read(cut, readerTxnID)
			if res.Decision == hlc.ReadUncertainRestart {
				return distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadUncertainRestart,
					VersionTS: res.Entry.TS,
				}, nil
			}
			if !res.Found {
				g.recordTxnReadLocked(readerTxnID, key, false, nil, nowNano)
				return distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadVisible,
					Found:     false,
					VersionTS: res.Entry.TS,
				}, nil
			}
			g.recordTxnReadLocked(readerTxnID, key, true, res.Entry.Value, nowNano)
			return distributedtxn.ParticipantReadResult{
				Decision:  hlc.ReadVisible,
				Found:     true,
				Value:     bytes.Clone(res.Entry.Value),
				VersionTS: res.Entry.TS,
			}, nil
		}
	}
	if !pt.Found {
		g.recordTxnReadLocked(readerTxnID, key, false, nil, nowNano)
		return distributedtxn.ParticipantReadResult{
			Decision: hlc.ReadVisible,
			Found:    false,
		}, nil
	}
	g.recordTxnReadLocked(readerTxnID, key, true, pt.Value, nowNano)
	return distributedtxn.ParticipantReadResult{
		Decision: hlc.ReadVisible,
		Found:    true,
		Value:    bytes.Clone(pt.Value),
	}, nil
}

const replicatedPointReadMaxBatch = 64

type replicatedBatchReadScratch struct {
	queries  []replicatedPointBatchQuery
	queryIdx []int
	answers  []ReplicatedPointResult
	points   [replicatedPointReadMaxBatch]ReplicatedBatchPointRead
}

func (sc *replicatedBatchReadScratch) resetForPool() bool {
	clear(sc.points[:])
	sc.queries = memlife.ResetSlice(sc.queries, 1024)
	sc.queryIdx = memlife.ReuseCap(sc.queryIdx, 1024)
	sc.answers = memlife.ResetSlice(sc.answers, 1024)
	return true
}

var replicatedBatchReadScratchPool = memlife.NewPool(nil, (*replicatedBatchReadScratch).resetForPool)

// ReadMVCCBatch implements distributedtxn.ParticipantBatchReader by batching
// multiple keys in one group through ReadPointBatch instead of N+1 point RPCs.
func (s *ReplicatedShardParticipantStore) ReadMVCCBatch(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) ([]distributedtxn.ParticipantReadResult, error) {
	return s.ReadMVCCBatchInto(ctx, groupID, keys, cut, readerTxnID, nil)
}

// ReadMVCCBatchInto implements distributedtxn.ParticipantBatchScratchReader,
// reusing pooled query buffers and copying each visible value once into scratch.
func (s *ReplicatedShardParticipantStore) ReadMVCCBatchInto(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
	scratch *distributedtxn.ScanScratch,
) ([]distributedtxn.ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 {
		res, err := s.ReadMVCC(ctx, groupID, keys[0], cut, readerTxnID)
		if err != nil {
			return nil, err
		}
		if scratch == nil {
			return []distributedtxn.ParticipantReadResult{res}, nil
		}
		out := scratch.AllocBatchResults(1)
		if res.Found && len(res.Value) > 0 {
			res.Value = scratch.AppendValue(res.Value)
		}
		out[0] = res
		return out, nil
	}
	g := s.getOrCreateGroup(groupID)
	var results []distributedtxn.ParticipantReadResult
	if scratch != nil {
		results = scratch.AllocBatchResults(len(keys))
	} else {
		results = make([]distributedtxn.ParticipantReadResult, len(keys))
	}
	poolScratch := replicatedBatchReadScratchPool.Get()
	defer replicatedBatchReadScratchPool.Put(poolScratch)
	queries := slices.Grow(poolScratch.queries[:0], len(keys))[:0]
	queryIdx := slices.Grow(poolScratch.queryIdx[:0], len(keys))[:0]

	g.mu.RLock()
	for i, key := range keys {
		table, orderedKey, ok := splitDistributedKey(key)
		if !ok && !isDistributedGlobalIndexKey(key) {
			g.mu.RUnlock()
			poolScratch.queries = queries
			poolScratch.queryIdx = queryIdx
			return nil, fmt.Errorf("gateway: invalid distributed key %q", key)
		}
		if ks := g.lookupKey(key); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID &&
				cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
				results[i] = distributedtxn.ParticipantReadResult{
					IntentConflict: true,
					ConflictTxnID:  ks.activeIntentTxn,
					VersionTS:      ks.activeIntentTS,
				}
				continue
			}
		}
		queries = append(queries, replicatedPointBatchQuery{key: key, table: table, orderedKey: orderedKey})
		queryIdx = append(queryIdx, i)
	}
	g.mu.RUnlock()
	poolScratch.queries = queries
	poolScratch.queryIdx = queryIdx

	if len(queries) == 0 {
		return results, nil
	}
	answers := slices.Grow(poolScratch.answers[:0], len(queries))[:len(queries)]
	poolScratch.answers = answers
	if err := s.readPointsBatchRawInto(ctx, groupID, queries, answers, poolScratch.points[:]); err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			// Signal intent conflict on unresolved keys so caller falls back per-key.
			for _, idx := range queryIdx {
				results[idx] = distributedtxn.ParticipantReadResult{IntentConflict: true}
			}
			return results, nil
		}
		return nil, err
	}

	nowNano := s.nowNano()
	g.mu.Lock()
	defer func() {
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}()
	for j, ans := range answers {
		idx := queryIdx[j]
		key := keys[idx]
		ks := g.readKeyStateLocked(key, cut.ReadTS)
		if restart, ok := g.floorRestartLocked(cut); ok {
			results[idx] = restart
			continue
		}
		if ks != nil && ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID &&
			cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
			results[idx] = distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  ks.activeIntentTxn,
				VersionTS:      ks.activeIntentTS,
			}
			continue
		}
		if ks != nil && !ks.latestCommitted.IsEmpty() {
			decision := cut.Classify(ks.latestCommitted)
			if decision == hlc.ReadUncertainRestart {
				results[idx] = distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadUncertainRestart,
					VersionTS: ks.latestCommitted,
				}
				continue
			}
			if decision == hlc.ReadInvisible {
				res := ks.chain.Read(cut, readerTxnID)
				if res.Decision == hlc.ReadUncertainRestart {
					results[idx] = distributedtxn.ParticipantReadResult{
						Decision:  hlc.ReadUncertainRestart,
						VersionTS: res.Entry.TS,
					}
					continue
				}
				if !res.Found {
					g.recordTxnReadLocked(readerTxnID, key, false, nil, nowNano)
					results[idx] = distributedtxn.ParticipantReadResult{
						Decision:  hlc.ReadVisible,
						Found:     false,
						VersionTS: res.Entry.TS,
					}
					continue
				}
				g.recordTxnReadLocked(readerTxnID, key, true, res.Entry.Value, nowNano)
				results[idx] = distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadVisible,
					Found:     true,
					Value:     scratch.AppendValue(res.Entry.Value),
					VersionTS: res.Entry.TS,
				}
				continue
			}
		}
		if !ans.Found {
			g.recordTxnReadLocked(readerTxnID, key, false, nil, nowNano)
			results[idx] = distributedtxn.ParticipantReadResult{
				Decision: hlc.ReadVisible,
				Found:    false,
			}
			continue
		}
		g.recordTxnReadLocked(readerTxnID, key, true, ans.Value, nowNano)
		results[idx] = distributedtxn.ParticipantReadResult{
			Decision: hlc.ReadVisible,
			Found:    true,
			Value:    scratch.AppendValue(ans.Value),
		}
	}
	return results, nil
}

type participantScan struct {
	table  string
	pkCols []string
	resp   *shardservice.ShardResponse
}

func (s *ReplicatedShardParticipantStore) scanParticipant(ctx context.Context, groupID uint64, prefix, after []byte, limit int) (participantScan, error) {
	if err := ctx.Err(); err != nil {
		return participantScan{}, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return participantScan{}, err
	}
	table := strings.TrimSuffix(string(prefix), "\x00")
	if table == "" {
		return participantScan{}, fmt.Errorf("gateway: invalid table scan prefix %q", prefix)
	}
	snap := s.catalog.Current()
	if snap == nil {
		return participantScan{}, ErrNoCatalog
	}

	var (
		resp   *shardservice.ShardResponse
		pkCols []string
	)
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return participantScan{}, routeErr
		}
		profile, _, _, profErr := s.resolveTableProfile(snap, table)
		if profErr != nil {
			return participantScan{}, profErr
		}
		pkCols = tablePrimaryKeyColumns(profile.PrimaryKeys)
		if len(pkCols) == 0 {
			pkCols = []string{"id"}
		}
		req := &shardservice.ShardRequest{
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			ExecutionMode:        shardservice.ExecutionReadOnly,
			ReadPolicy:           shardservice.ReadStrong,
			SQL:                  s.cachedScanSQL(table, pkCols),
			MaxRows:              uint64(s.maxScanRows),
			MaxResultBytes:       uint64(s.maxScanBytes),
		}
		// A page runs against the statement's deadline (statement_timeout),
		// or none, like a routed read: the shard bounds its execution, and
		// the attempt timeout bounds only transport and admission around
		// it, so a page still making progress on a loaded shard is never
		// cut at a fixed age and retried from the start.
		req.Deadline, _ = statementDeadline(ctx)
		if limit > 0 {
			if err := bindParticipantPage(req, table, pkCols, after, limit); err != nil {
				return participantScan{}, err
			}
		}
		var queryErr error
		if s.scanHook != nil {
			s.scanHook(false)
		}
		resp, queryErr = s.executor.QuerySQL(authCtx, route, req)
		if s.scanHook != nil {
			s.scanHook(true)
		}
		if queryErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, queryErr); ok {
				snap = next
				continue
			}
			if errors.Is(queryErr, ErrReplicatedReadIntentActive) {
				s.settleIntentConflict(ctx, groupID, queryErr)
				return participantScan{}, &distributedtxn.WriteConflictError{
					GroupID: groupID,
					Key:     bytes.Clone(prefix),
				}
			}
			return participantScan{}, queryErr
		}
		break
	}
	if resp == nil {
		return participantScan{}, ErrStaleGeneration
	}
	if resp.Kind == shardservice.ResponseError {
		return participantScan{}, shardError(resp)
	}

	return participantScan{table, pkCols, resp}, nil
}
func tablePrimaryKeyColumn(pkPointer string) string {
	if pkPointer == "" {
		return "id"
	}
	return unescapePointerColumn(pkPointer)
}

// decodeJSONPrimaryKeyCell returns a primary key cell's text and whether
// it is a number.
func decodeJSONPrimaryKeyCell(raw []byte) (text string, number bool, err error) {
	var entries [8]vibejson.IndexEntry
	idx, err := vibejson.BuildIndex(raw, entries[:])
	if err != nil {
		return "", false, err
	}
	val := idx.Root().Raw()
	switch val.Kind() {
	case jsondoc.String:
		if b, ok := val.StringBytes(); ok {
			return string(b), false, nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return "", false, fmt.Errorf("gateway: invalid string primary key cell")
		}
		return string(decoded), false, nil
	case jsondoc.Number:
		if text, ok := val.NumberText(); ok {
			return text, true, nil
		}
		return "", false, fmt.Errorf("gateway: invalid numeric primary key cell")
	default:
		return "", false, fmt.Errorf("gateway: unsupported primary key cell kind %v", val.Kind())
	}
}

// readPointsBatchRawInto fills answers with slices aliasing each RPC's reply
// buffer without cloning values. Callers must copy visible values before
// returning them to callers that may retain or mutate them.
func (s *ReplicatedShardParticipantStore) readPointsBatchRawInto(
	ctx context.Context,
	groupID uint64,
	queries []replicatedPointBatchQuery,
	answers []ReplicatedPointResult,
	pointsBuf []ReplicatedBatchPointRead,
) error {
	if len(queries) == 0 {
		return nil
	}
	if len(queries) == 1 {
		pt, err := s.readPointQuery(ctx, groupID, queries[0])
		if err != nil {
			return err
		}
		answers[0] = pt
		return nil
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	for offset := 0; offset < len(queries); offset += replicatedPointReadMaxBatch {
		end := min(offset+replicatedPointReadMaxBatch, len(queries))
		chunk := queries[offset:end]
		for attempt := 0; ; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				return routeErr
			}
			points := pointsBuf[:len(chunk)]
			for i, q := range chunk {
				if isDistributedGlobalIndexKey(q.key) {
					_, profile, _, entryKey, relErr := s.resolveGlobalIndexRelation(snap, q.key)
					if relErr != nil {
						return relErr
					}
					points[i] = ReplicatedBatchPointRead{Relation: profile.Relation, Key: entryKey}
					continue
				}
				profile, _, _, profErr := s.resolveTableProfile(snap, q.table)
				if profErr != nil {
					return profErr
				}
				points[i] = ReplicatedBatchPointRead{Relation: profile.Relation, Key: q.orderedKey}
			}
			res, batchErr := s.executor.ReadPointBatch(authCtx, route, ReplicatedBatchRead{
				Points:         points,
				MinimumApplied: 1,
				MaxResultBytes: replicatedstate.MaxPointReadBatchBytes,
			})
			if batchErr != nil {
				if attempt < defaultMaxRetries {
					if next, ok := s.maybeRefresh(authCtx, snap, batchErr); ok {
						snap = next
						continue
					}
				}
				return batchErr
			}
			for i := range chunk {
				val, found, ok := res.Lookup(i)
				if !ok {
					return ErrReplicatedRoute
				}
				answers[offset+i] = ReplicatedPointResult{Found: found, Applied: res.Applied, Value: val}
			}
			break
		}
	}
	return nil
}

func (s *ReplicatedShardParticipantStore) readPointsBatchFromShard(
	ctx context.Context,
	groupID uint64,
	queries []replicatedPointBatchQuery,
) ([]ReplicatedPointResult, error) {
	if len(queries) == 0 {
		return nil, nil
	}
	if len(queries) == 1 {
		pt, err := s.readPointQuery(ctx, groupID, queries[0])
		if err != nil {
			return nil, err
		}
		return []ReplicatedPointResult{pt}, nil
	}
	answers := make([]ReplicatedPointResult, len(queries))
	var pointsBuf [replicatedPointReadMaxBatch]ReplicatedBatchPointRead
	if err := s.readPointsBatchRawInto(ctx, groupID, queries, answers, pointsBuf[:]); err != nil {
		return nil, err
	}
	for i := range answers {
		if answers[i].Found {
			answers[i].Value = bytes.Clone(answers[i].Value)
		}
	}
	return answers, nil
}

// readPointQuery reads one batch query's key, a row or a global index entry.
func (s *ReplicatedShardParticipantStore) readPointQuery(ctx context.Context, groupID uint64, q replicatedPointBatchQuery) (ReplicatedPointResult, error) {
	if isDistributedGlobalIndexKey(q.key) {
		return s.readPointGlobalIndexFromShard(ctx, groupID, q.key)
	}
	return s.readPointFromShard(ctx, groupID, q.table, q.orderedKey)
}

// capturePreImages snapshots the pre-write values for intents whose pre-image
// is needed for conflict checks or MVCC seeding. Keys are copied into a
// pointer-free bytemap arena and do not alias the input slice.
func (s *ReplicatedShardParticipantStore) capturePreImages(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	g *replicatedParticipantGroup,
	intents []distributedtxn.WriteIntent,
) *replicatedPreImages {
	var queryBuf [4]replicatedPointBatchQuery
	var queries []replicatedPointBatchQuery
	if len(intents) <= len(queryBuf) {
		queries = queryBuf[:0]
	} else {
		queries = make([]replicatedPointBatchQuery, 0, len(intents))
	}
	g.mu.RLock()
	for _, intent := range intents {
		if isDistributedGlobalIndexKey(intent.Key) {
			queries = append(queries, replicatedPointBatchQuery{key: intent.Key})
			continue
		}
		// A seeded key's chain holds its pre-image unless this transaction
		// observed it, which the pre-image must then confirm.
		if ks := g.lookupKey(intent.Key); ks != nil && ks.seeded {
			if _, hasObs := g.txnReadLocked(txnID, intent.Key); !hasObs {
				continue
			}
		}
		table, orderedKey, ok := splitDistributedKey(intent.Key)
		if !ok {
			continue
		}
		queries = append(queries, replicatedPointBatchQuery{key: intent.Key, table: table, orderedKey: orderedKey})
	}
	g.mu.RUnlock()
	if len(queries) == 0 {
		return nil
	}
	var preImages replicatedPreImages
	preImages.reserve(len(queries))
	answers, err := s.readPointsBatchFromShard(ctx, groupID, queries)
	if err != nil {
		// Fall back to best-effort per-key capture if batch read hits an error.
		for _, q := range queries {
			if ctx.Err() != nil {
				break
			}
			pt, rErr := s.readPointQuery(ctx, groupID, q)
			if rErr != nil {
				continue
			}
			preImages.put(q.key, replicatedPreImage{found: pt.Found, value: bytes.Clone(pt.Value)})
		}
		return &preImages
	}
	for i, ans := range answers {
		preImages.put(queries[i].key, replicatedPreImage{found: ans.Found, value: bytes.Clone(ans.Value)})
	}
	return &preImages
}
