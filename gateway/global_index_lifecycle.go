package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	defaultOnlineBackfillPageRows  = 512
	defaultOnlineBackfillPageBytes = 4 << 20
	maxOnlineBackfillPageRetries   = 32
)

// BuildGlobalIndexLifecycleTransition constructs an unpublished catalog
// generation that advances a global index's lifecycle within its current
// incarnation (for example IndexBuilding -> IndexReady after backfill
// completes, or IndexReady -> IndexDraining). It changes no shard schema
// generation, placements, or table profiles.
func BuildGlobalIndexLifecycleTransition(
	current *Snapshot,
	table, index string,
	nextLifecycle IndexLifecycle,
) (*Snapshot, error) {
	if current == nil || current.Generation() == math.MaxUint64 || table == "" || index == "" ||
		nextLifecycle > IndexDraining {
		return nil, &CatalogError{Reason: "invalid global index lifecycle transition request"}
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return nil, err
	}
	indexes := state.indexDescriptors()
	found := -1
	for i := range indexes {
		if indexes[i].Table == table && indexes[i].Name == index {
			found = i
			break
		}
	}
	if found < 0 {
		return nil, ErrIndexNotFound
	}
	if indexes[found].Flags&IndexGlobal == 0 {
		return nil, ErrIndexNotGlobal
	}
	if nextLifecycle < indexes[found].Lifecycle {
		return nil, &CatalogError{Reason: fmt.Sprintf(
			"global index %q.%q cannot regress lifecycle from %d to %d",
			table, index, indexes[found].Lifecycle, nextLifecycle,
		)}
	}
	if nextLifecycle == indexes[found].Lifecycle {
		return current, nil
	}
	indexes[found].Lifecycle = nextLifecycle
	next, err := NewSnapshotWithReplicatedTableMetadata(
		cloneConfig(state.config), state.endpoints, state.Generation()+1,
		indexes, state.statistics.Descriptors(), state.replicatedDescriptors(),
		state.replicatedTableProfiles(), state.ReplicatedTableDeclarations(),
	)
	if err != nil {
		return nil, err
	}
	return state.advanceCatalogState(next)
}

// BuildGlobalIndexAbortTransition constructs an unpublished catalog generation
// that cleanly drops an incomplete (IndexBuilding or IndexCatchingUp) global
// index descriptor and its hidden relation placement/profile. This is used to
// roll back a failed online unique index build (for example on SQLSTATE 23505)
// without leaving a dangling index in the catalog.
func (current *Snapshot) BuildGlobalIndexAbortTransition(table, index string) (*Snapshot, error) {
	if current == nil || current.Generation() == math.MaxUint64 || table == "" || index == "" {
		return nil, &CatalogError{Reason: "invalid global index abort transition request"}
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return nil, err
	}
	indexes := state.indexDescriptors()
	found := -1
	for i := range indexes {
		if indexes[i].Table == table && indexes[i].Name == index {
			found = i
			break
		}
	}
	if found < 0 {
		return current, nil
	}
	target := indexes[found]
	if target.Flags&IndexGlobal == 0 {
		return nil, ErrIndexNotGlobal
	}
	if target.Lifecycle != IndexBuilding && target.Lifecycle != IndexCatchingUp {
		return nil, ErrIndexBackfillLifecycle
	}
	indexes = slices.Delete(indexes, found, found+1)
	config := cloneConfig(state.config)
	config.Placements = slices.DeleteFunc(config.Placements, func(p distribution.TablePlacement) bool {
		return p.Table == target.Relation
	})
	profiles := slices.DeleteFunc(state.replicatedTableProfiles(), func(p ReplicatedTableProfile) bool {
		return p.Table == target.Relation
	})
	next, err := NewSnapshotWithReplicatedTableMetadata(
		config, state.endpoints, state.Generation()+1,
		indexes, state.statistics.Descriptors(), state.replicatedDescriptors(),
		profiles, state.ReplicatedTableDeclarations(),
	)
	if err != nil {
		return nil, err
	}
	return state.advanceCatalogState(next)
}

// ExecuteOnlineUniqueIndexBackfill runs the distributed Stage-2 backfill for a
// global index in IndexBuilding/IndexCatchingUp state across every base shard
// using an Executor. Transient write-conflict retries are bounded; deterministic
// uniqueness violations (SQLSTATE 23505) abort immediately without retry.
func ExecuteOnlineUniqueIndexBackfill(
	ctx context.Context,
	executor *Executor,
	table, index string,
	pageRows, pageBytes uint64,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if executor == nil || executor.catalog == nil {
		return ErrNoCatalog
	}
	if pageRows == 0 {
		pageRows = defaultOnlineBackfillPageRows
	}
	if pageBytes == 0 {
		pageBytes = defaultOnlineBackfillPageBytes
	}
	tasks, err := executor.PlanGlobalIndexBackfill(ctx, table, index)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var res *GlobalIndexBackfillResult
			var runErr error
			for attempt := 0; attempt < maxOnlineBackfillPageRetries; attempt++ {
				res, runErr = executor.RunGlobalIndexBackfillTask(ctx, task, pageRows, pageBytes)
				if runErr == nil {
					break
				}
				if isUniqueIndexViolationError(runErr) || !isRetryableBackfillError(runErr) {
					return runErr
				}
				if err := sleepBackfillRetry(ctx, attempt); err != nil {
					return errors.Join(runErr, err)
				}
			}
			if runErr != nil {
				return runErr
			}
			if res.Complete {
				break
			}
			task.After = res.Next
		}
	}
	return nil
}

// ExecuteOnlineUniqueIndexLifecycle orchestrates Stage 2 (distributed backfill
// with uniqueness verification) and Stage 3 (promotion to IndexReady on zero
// duplicates, or clean rollback of the IndexBuilding descriptor on SQLSTATE
// 23505) for an Executor-backed cluster whose Stage-1 IndexBuilding snapshot
// has already been published.
func ExecuteOnlineUniqueIndexLifecycle(
	ctx context.Context,
	holder *CatalogHolder,
	executor *Executor,
	publish func(context.Context, uint64, *Snapshot) error,
	table, index string,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if holder == nil || executor == nil || publish == nil {
		return ErrNoCatalog
	}
	current := holder.Current()
	if current == nil {
		return ErrNoCatalog
	}
	if _, err := holder.WaitOlderDrained(ctx, current.Generation()); err != nil {
		return err
	}
	backfillErr := ExecuteOnlineUniqueIndexBackfill(ctx, executor, table, index, 0, 0)
	if backfillErr != nil {
		latest := holder.Current()
		if latest != nil {
			if aborted, abortErr := latest.BuildGlobalIndexAbortTransition(table, index); abortErr == nil && aborted != latest {
				if pubErr := publish(context.WithoutCancel(ctx), latest.Generation(), aborted); pubErr != nil {
					return errors.Join(backfillErr, pubErr)
				}
			}
		}
		return backfillErr
	}
	latest := holder.Current()
	if latest == nil {
		return ErrNoCatalog
	}
	ready, err := BuildGlobalIndexLifecycleTransition(latest, table, index, IndexReady)
	if err != nil {
		return err
	}
	if ready == latest {
		return nil
	}
	return publish(ctx, latest.Generation(), ready)
}

type replicatedBackfillEntry struct {
	basePK       []byte
	baseDigest   [sha256.Size]byte
	baseDocLen   uint64
	baseScope    distributedtxn.IntentScope
	entryKey     []byte
	locatorValue []byte
	indexScope   distributedtxn.IntentScope
}

type replicatedBackfillGroup struct {
	target    distribution.Target
	baseBits  uint8
	indexBits uint8
	entries   []replicatedBackfillEntry
}

// ExecuteReplicatedGlobalIndexBackfill performs Stage-2 distributed backfill
// and uniqueness enforcement for an RF3 replicated global unique index in
// IndexBuilding or IndexCatchingUp state. It scans every base shard linearly
// via keyset pagination, omits SQL NULL keys, rejects duplicate non-NULL keys
// immediately with SQLSTATE 23505, and writes idempotent PutAbsentOrEqual
// mutations fenced against concurrent base-row modifications.
func ExecuteReplicatedGlobalIndexBackfill(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table, index string,
	profile Profile,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if snapshot == nil {
		return ErrNoCatalog
	}
	if replicatedExec == nil {
		return ErrReplicatedSQLWriteUnavailable
	}
	program, err := snapshot.compileGlobalIndex(table, index, false)
	if err != nil {
		return err
	}
	if program.metadata.Lifecycle != IndexBuilding &&
		program.metadata.Lifecycle != IndexCatchingUp {
		return ErrIndexBackfillLifecycle
	}
	baseProfile, ok := snapshot.replicatedTableProfile(table)
	if !ok || baseProfile.Relation == 0 {
		return ErrReplicatedSQLWriteUnavailable
	}
	indexProfile, ok := snapshot.replicatedTableProfile(program.metadata.Relation)
	if !ok || indexProfile.Relation == 0 {
		return ErrReplicatedSQLWriteUnavailable
	}
	pkCols := tablePrimaryKeyColumns(baseProfile.PrimaryKeys)
	if len(pkCols) == 0 {
		return ErrIndexBackfillTask
	}
	profile = profile.withDefaults()
	pageRows := min(uint64(defaultOnlineBackfillPageRows), profile.PerShardRows)
	if pageRows == 0 {
		pageRows = defaultOnlineBackfillPageRows
	}
	pageBytes := max(profile.PerShardBytes, uint64(defaultOnlineBackfillPageBytes))

	tenant := []byte("schema-ddl-backfill")
	tenantDigest := requestledger.Digest(sha256.Sum256(tenant))
	var principal requestledger.PrincipalID
	principalSum := sha256.Sum256([]byte(fmt.Sprintf("vibedb/unique-index-backfill/%s/%s/%d", table, index, program.metadata.IndexID)))
	copy(principal[:], principalSum[:])
	var lane requestledger.IssuerLane
	if _, err := rand.Read(lane[:]); err != nil {
		return err
	}
	if lane == (requestledger.IssuerLane{}) {
		lane[0] = 1
	}
	type groupSeq struct {
		group raftmember.GroupKey
		seq   uint64
	}
	var seqByGroup []groupSeq
	nextKey := func(group raftmember.GroupKey, payloadDigest replication.Digest) requestledger.RequestKey {
		var seq uint64
		found := false
		for i := range seqByGroup {
			if seqByGroup[i].group == group {
				seqByGroup[i].seq++
				seq = seqByGroup[i].seq
				found = true
				break
			}
		}
		if !found {
			seq = 1
			seqByGroup = append(seqByGroup, groupSeq{group: group, seq: 1})
		}
		var reqID requestledger.RequestID
		h := sha256.New()
		_, _ = h.Write(principal[:])
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], seq)
		_, _ = h.Write(buf[:])
		_, _ = h.Write(payloadDigest[:])
		sum := h.Sum(nil)
		copy(reqID[:], sum[:16])
		// Each key is issued exactly once, so it takes a fresh begin.
		StampNewRequestID(&reqID)
		return requestledger.RequestKey{
			Scope:          requestledger.ScopeLocalInstall,
			Principal:      principal,
			Request:        reqID,
			TenantDigest:   tenantDigest,
			IssuerEpoch:    1,
			IssuerSequence: seq,
			IssuerLane:     lane,
		}
	}

	firstPageSQL, nextPageSQL := buildCompositeKeysetPageSQL(table, pkCols, pageRows)

	var workspace GlobalIndexWorkspace
	unique := program.metadata.Flags&IndexUnique != 0
	maxChunkEntries := min(32, max(1, distributedtxn.MaxIntentScopes/2))

	for shardIdx := 0; shardIdx < program.baseManifest.ShardCount(); shardIdx++ {
		shardMeta, ok := program.baseManifest.ShardMetadataAt(shardIdx)
		if !ok {
			return ErrIndexBackfillTask
		}
		var baseReplicas [ServingReplicaCount]ReplicatedEndpoint
		baseRoute, ok := snapshot.ResolveReplicatedRoute(program.baseSpec.Name, shardMeta.ID, baseReplicas[:0])
		if !ok {
			return ErrReplicatedRoute
		}
		var afterParams []shardservice.Param
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var pageResp *shardservice.ShardResponse
			var nextCursor []shardservice.Param
			committed := false
			for attempt := 0; attempt < maxOnlineBackfillPageRetries; attempt++ {
				scanReq := &shardservice.ShardRequest{
					Distribution:         baseRoute.Distribution,
					Shard:                baseRoute.Shard,
					AllocationGeneration: distribution.ShardAllocationGeneration(baseRoute.AllocationGeneration),
					RoutingVersion:       distribution.RoutingVersion(baseRoute.Command.RoutingVersion),
					OwnershipEpoch:       distribution.OwnershipEpoch(baseRoute.Command.OwnershipEpoch),
					ExecutionMode:        shardservice.ExecutionReadOnly,
					ReadPolicy:           shardservice.ReadStrong,
					Deadline:             profile.PerShardDeadline,
					MaxRows:              pageRows,
					MaxResultBytes:       pageBytes,
					SQL:                  firstPageSQL,
				}
				if len(afterParams) > 0 {
					scanReq.SQL = nextPageSQL
					scanReq.Params = expandKeysetCursorParams(afterParams)
				}
				resp, queryErr := replicatedExec.QuerySQL(ctx, baseRoute, scanReq)
				if queryErr != nil {
					if isRetryableBackfillError(queryErr) {
						if err := sleepBackfillRetry(ctx, attempt); err != nil {
							return errors.Join(queryErr, err)
						}
						continue
					}
					return queryErr
				}
				if resp == nil {
					return ErrIndexBackfillTask
				}
				if resp.Kind == shardservice.ResponseError {
					return shardError(resp)
				}
				pageResp = resp
				if resp.Rows.Len() == 0 {
					committed = true
					break
				}
				groups, groupErr := buildReplicatedBackfillGroups(program, baseRoute.Shard, len(pkCols), &resp.Rows, unique, &workspace)
				if groupErr != nil {
					return groupErr
				}
				retryPage := false
				for gIdx := range groups {
					group := &groups[gIdx]
					var indexReplicas [ServingReplicaCount]ReplicatedEndpoint
					indexRoute, ok := snapshot.ResolveReplicatedRoute(
						program.indexSpec.Name, group.target.Shard, indexReplicas[:0],
					)
					if !ok {
						return ErrReplicatedRoute
					}
					for start := 0; start < len(group.entries); start += maxChunkEntries {
						end := min(start+maxChunkEntries, len(group.entries))
						chunk := group.entries[start:end]
						var chunkErr error
						if indexRoute.Group == baseRoute.Group {
							if group.baseBits != group.indexBits {
								chunkErr = ErrReplicatedTransaction
							} else {
								chunkErr = commitReplicatedBackfillColocatedChunk(
									ctx, replicatedExec, baseRoute, baseProfile.Relation, indexProfile.Relation,
									group.baseBits, chunk, tenant, nextKey, program.metadata,
								)
							}
						} else {
							chunkErr = commitReplicatedBackfillRemoteChunk(
								ctx, replicatedExec, baseRoute, baseProfile, indexRoute, indexProfile.Relation,
								group.indexBits, chunk, tenant, nextKey, program.metadata,
							)
						}
						if chunkErr != nil {
							if isUniqueIndexViolationError(chunkErr) {
								return chunkErr
							}
							if isRetryableBackfillError(chunkErr) {
								retryPage = true
								break
							}
							return chunkErr
						}
					}
					if retryPage {
						break
					}
				}
				if retryPage {
					if err := sleepBackfillRetry(ctx, attempt); err != nil {
						return err
					}
					continue
				}
				key, ok, keyErr := lastRowKey(&resp.Rows, len(pkCols))
				if keyErr != nil {
					return keyErr
				}
				if !ok {
					return ErrIndexBackfillTask
				}
				nextCursor = key
				committed = true
				break
			}
			if !committed {
				return ErrReplicatedTransactionConflict
			}
			if pageResp == nil || uint64(pageResp.Rows.Len()) < pageRows {
				break
			}
			afterParams = nextCursor
		}
	}
	return nil
}

func backfillCursorParam(cellBytes []byte) (shardservice.Param, error) {
	pkStr, number, err := decodeJSONPrimaryKeyCell(cellBytes)
	if err != nil {
		return shardservice.Param{}, err
	}
	if number {
		return shardservice.NumberParam(pkStr), nil
	}
	return shardservice.StringParam(pkStr), nil
}

func buildCompositeKeysetPageSQL(table string, pkCols []string, pageRows uint64) (firstPageSQL, nextPageSQL string) {
	var selectCols, orderCols strings.Builder
	for i, col := range pkCols {
		if i > 0 {
			selectCols.WriteString(", ")
			orderCols.WriteString(", ")
		}
		quoted := quoteSQLIdentifier(col)
		selectCols.WriteString(quoted)
		orderCols.WriteString(quoted)
		orderCols.WriteString(" ASC")
	}
	qTable := quoteSQLIdentifier(table)
	firstPageSQL = fmt.Sprintf(
		`SELECT %s, "$doc" FROM %s ORDER BY %s LIMIT %d`,
		selectCols.String(), qTable, orderCols.String(), pageRows,
	)
	var where strings.Builder
	for i := range pkCols {
		if i > 0 {
			where.WriteString(" OR ")
		}
		where.WriteByte('(')
		for j := 0; j < i; j++ {
			where.WriteString(quoteSQLIdentifier(pkCols[j]))
			where.WriteString(" = ? AND ")
		}
		where.WriteString(quoteSQLIdentifier(pkCols[i]))
		where.WriteString(" > ?)")
	}
	nextPageSQL = fmt.Sprintf(
		`SELECT %s, "$doc" FROM %s WHERE %s ORDER BY %s LIMIT %d`,
		selectCols.String(), qTable, where.String(), orderCols.String(), pageRows,
	)
	return firstPageSQL, nextPageSQL
}

func expandKeysetCursorParams(pkParams []shardservice.Param) []shardservice.Param {
	n := len(pkParams)
	out := make([]shardservice.Param, 0, n*(n+1)/2)
	for i := 0; i < n; i++ {
		for j := 0; j <= i; j++ {
			out = append(out, pkParams[j])
		}
	}
	return out
}

func tablePrimaryKeyColumns(pkPointers []string) []string {
	if len(pkPointers) == 0 {
		return nil
	}
	cols := make([]string, 0, len(pkPointers))
	for _, ptr := range pkPointers {
		col := tablePrimaryKeyColumn(ptr)
		if col == "" {
			return nil
		}
		cols = append(cols, col)
	}
	return cols
}

func buildReplicatedBackfillGroups(
	program GlobalIndexProgram,
	baseShard distribution.ShardID,
	pkCount int,
	rows *colwire.Rows,
	unique bool,
	workspace *GlobalIndexWorkspace,
) ([]replicatedBackfillGroup, error) {
	groups := make([]replicatedBackfillGroup, 0, min(rows.Len(), 4))
	var byTarget bytemap.Table[int]
	byTarget.Reserve(cap(groups))
	var seenUnique bytemap.Table[uint32]
	var seenPKs [][]byte
	if unique {
		seenUnique.Reserve(rows.Len())
		seenPKs = make([][]byte, 0, rows.Len())
	}
	if rows.Len() != 0 && rows.Columns() != pkCount+1 {
		return nil, ErrIndexBackfillTask
	}
	for row := range rows.Len() {
		for c := range pkCount {
			if rows.Column(c)[row].IsNull() {
				return nil, ErrIndexBackfillTask
			}
		}
		doc, ok := documentAt(rows, row, pkCount)
		if !ok {
			return nil, ErrIndexBackfillTask
		}
		route, present, err := program.RouteDocumentOptional(doc, workspace)
		if err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		if route.BaseTarget.Shard != baseShard {
			continue
		}
		if unique {
			if prevIdx, dup := seenUnique.Get(route.EntryKey); dup {
				if !bytes.Equal(seenPKs[prevIdx], route.BasePrimaryKey) {
					return nil, newUniqueIndexBackfillViolation(program.metadata)
				}
				continue
			}
		}
		buf := make([]byte, len(route.BasePrimaryKey)+len(route.EntryKey)+len(route.LocatorValue))
		n := copy(buf, route.BasePrimaryKey)
		basePK := buf[:n:n]
		m := copy(buf[n:], route.EntryKey)
		entryKey := buf[n : n+m : n+m]
		n += m
		l := copy(buf[n:], route.LocatorValue)
		locatorValue := buf[n : n+l : n+l]
		if unique {
			seenUnique.Put(entryKey, uint32(len(seenPKs)))
			seenPKs = append(seenPKs, basePK)
		}
		gIdx, ok := byTarget.GetString(string(route.IndexTarget.Shard))
		if !ok {
			gIdx = len(groups)
			byTarget.PutString(string(route.IndexTarget.Shard), gIdx)
			groups = append(groups, replicatedBackfillGroup{
				target:    route.IndexTarget,
				baseBits:  route.BaseBucketBits,
				indexBits: route.IndexBucketBits,
			})
		}
		groups[gIdx].entries = append(groups[gIdx].entries, replicatedBackfillEntry{
			basePK:       basePK,
			baseDigest:   sha256.Sum256(doc),
			baseDocLen:   uint64(len(doc)),
			baseScope:    route.BaseScope,
			entryKey:     entryKey,
			locatorValue: locatorValue,
			indexScope:   route.IndexScope,
		})
	}
	return groups, nil
}

func commitReplicatedBackfillColocatedChunk(
	ctx context.Context,
	replicatedExec *ReplicatedExecutor,
	route ReplicatedRoute,
	baseRel, indexRel replication.RelationID,
	bucketBits uint8,
	chunk []replicatedBackfillEntry,
	tenant []byte,
	nextKey func(raftmember.GroupKey, replication.Digest) requestledger.RequestKey,
	metadata IndexMetadata,
) error {
	baseMutations := make([]replication.Mutation, 0, len(chunk))
	indexMutations := make([]replication.Mutation, 0, len(chunk))
	scopes := make([]distributedtxn.IntentScope, 0, len(chunk)*2)
	for i := range chunk {
		e := &chunk[i]
		baseMutations = append(baseMutations, replication.Mutation{
			Kind:                replication.MutationCheckDigestEqual,
			Key:                 e.basePK,
			ExpectedValueLength: e.baseDocLen,
			ExpectedValueDigest: replication.Digest(e.baseDigest),
		})
		indexMutations = append(indexMutations, replication.Mutation{
			Kind:  replication.MutationPutAbsentOrEqual,
			Key:   e.entryKey,
			Value: e.locatorValue,
		})
		scopes = append(scopes, e.baseScope, e.indexScope)
	}
	slices.SortFunc(baseMutations, func(a, b replication.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	slices.SortFunc(indexMutations, func(a, b replication.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	scopes = coalesceIntentScopes(scopes)
	batches := []replication.RelationMutationBatch{
		{Relation: baseRel, Mutations: baseMutations},
		{Relation: indexRel, Mutations: indexMutations},
	}
	slices.SortFunc(batches, func(a, b replication.RelationMutationBatch) int {
		return cmp.Compare(a.Relation, b.Relation)
	})
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		return err
	}
	reqDigest := replication.Digest(digest)
	res, err := replicatedExec.DirectMutate(ctx, ReplicatedDirectMutation{
		Key:           nextKey(route.Group, reqDigest),
		RequestDigest: reqDigest,
		Tenant:        tenant,
		Target: ReplicatedTransactionTarget{
			Route:        route,
			Batches:      batches,
			BucketBits:   bucketBits,
			IntentScopes: scopes,
		},
	})
	return classifyReplicatedBackfillMutateOutcome(res, err, metadata)
}

func commitReplicatedBackfillRemoteChunk(
	ctx context.Context,
	replicatedExec *ReplicatedExecutor,
	baseRoute ReplicatedRoute,
	baseProfile ReplicatedTableProfile,
	indexRoute ReplicatedRoute,
	indexRel replication.RelationID,
	indexBucketBits uint8,
	chunk []replicatedBackfillEntry,
	tenant []byte,
	nextKey func(raftmember.GroupKey, replication.Digest) requestledger.RequestKey,
	metadata IndexMetadata,
) error {
	indexMutations := make([]replication.Mutation, 0, len(chunk))
	scopes := make([]distributedtxn.IntentScope, 0, len(chunk))
	for i := range chunk {
		e := &chunk[i]
		indexMutations = append(indexMutations, replication.Mutation{
			Kind:  replication.MutationPutAbsentOrEqual,
			Key:   e.entryKey,
			Value: e.locatorValue,
		})
		scopes = append(scopes, e.indexScope)
	}
	slices.SortFunc(indexMutations, func(a, b replication.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	scopes = coalesceIntentScopes(scopes)
	batches := []replication.RelationMutationBatch{
		{Relation: indexRel, Mutations: indexMutations},
	}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		return err
	}
	reqDigest := replication.Digest(digest)
	res, err := replicatedExec.DirectMutate(ctx, ReplicatedDirectMutation{
		Key:           nextKey(indexRoute.Group, reqDigest),
		RequestDigest: reqDigest,
		Tenant:        tenant,
		Target: ReplicatedTransactionTarget{
			Route:        indexRoute,
			Batches:      batches,
			BucketBits:   indexBucketBits,
			IntentScopes: scopes,
		},
	})
	if err := classifyReplicatedBackfillMutateOutcome(res, err, metadata); err != nil {
		return err
	}
	// Linearly confirm every base row in this chunk still matches its scanned
	// digest. If a concurrent UPDATE/DELETE altered or removed a base row after
	// scan, remove our staged index entry via MutationDeleteDigestEqual (which
	// only deletes if the entry still holds our exact locator) and signal retry.
	var staleDeletes []replication.Mutation
	var staleScopes []distributedtxn.IntentScope
	for i := range chunk {
		e := &chunk[i]
		currentDoc, found, readErr := replicatedExec.readSQLDocument(ctx, baseRoute, baseProfile, e.basePK, replicatedSQLLinearizablePreimage)
		if readErr != nil {
			return readErr
		}
		if found && uint64(len(currentDoc)) == e.baseDocLen && sha256.Sum256(currentDoc) == e.baseDigest {
			continue
		}
		staleDeletes = append(staleDeletes, replication.Mutation{
			Kind:                replication.MutationDeleteDigestEqual,
			Key:                 e.entryKey,
			ExpectedValueLength: uint64(len(e.locatorValue)),
			ExpectedValueDigest: replication.Digest(sha256.Sum256(e.locatorValue)),
		})
		staleScopes = append(staleScopes, e.indexScope)
	}
	if len(staleDeletes) == 0 {
		return nil
	}
	slices.SortFunc(staleDeletes, func(a, b replication.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	staleScopes = coalesceIntentScopes(staleScopes)
	cleanBatches := []replication.RelationMutationBatch{{Relation: indexRel, Mutations: staleDeletes}}
	cleanDigest, err := replication.TransactionMutationDigest(cleanBatches)
	if err != nil {
		return err
	}
	cleanReqDigest := replication.Digest(cleanDigest)
	cleanRes, cleanErr := replicatedExec.DirectMutate(ctx, ReplicatedDirectMutation{
		Key:           nextKey(indexRoute.Group, cleanReqDigest),
		RequestDigest: cleanReqDigest,
		Tenant:        tenant,
		Target: ReplicatedTransactionTarget{
			Route:        indexRoute,
			Batches:      cleanBatches,
			BucketBits:   indexBucketBits,
			IntentScopes: staleScopes,
		},
	})
	if err := classifyReplicatedBackfillMutateOutcome(cleanRes, cleanErr, metadata); err != nil {
		// Propagate cleanup failures so stale index entries are never silently
		// orphaned after a concurrent base-row modification or deletion.
		if isRetryableBackfillError(err) {
			return errors.Join(ErrReplicatedTransactionConflict, err)
		}
		return err
	}
	return ErrReplicatedTransactionConflict
}

func classifyReplicatedBackfillMutateOutcome(
	res ReplicatedDirectMutationResult,
	err error,
	metadata IndexMetadata,
) error {
	if err == nil && res.Committed {
		return nil
	}
	if res.ResultCode == replicatedstate.ResultUniqueIndexViolation {
		return newUniqueIndexBackfillViolation(metadata)
	}
	if res.ResultCode == replicatedstate.ResultIndexConflict ||
		res.ResultCode == replicatedstate.ResultIntentBusy ||
		res.ResultCode == replicatedstate.ResultTransactionConflict ||
		// Below the group's reclaim floor: the chunk's conditional puts are
		// idempotent, so it is retried under a freshly stamped key either way.
		res.ResultCode == replicatedstate.ResultTransactionReclaimed {
		return ErrReplicatedTransactionConflict
	}
	if err != nil {
		return translateBackfillUniqueError(err, metadata)
	}
	return ErrReplicatedTransaction
}

func isUniqueIndexViolationError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, sqldriver.ErrUniqueConstraint) || errors.Is(err, sqldriver.ErrGlobalIndexUniqueConflict) {
		return true
	}
	var refusal *ReplicatedDataRefusalError
	return errors.As(err, &refusal) && refusal.Code == replicatedstate.ResultUniqueIndexViolation
}

func isRetryableBackfillError(err error) bool {
	if err == nil || isUniqueIndexViolationError(err) {
		return false
	}
	return errors.Is(err, ErrTransactionConflict) ||
		errors.Is(err, ErrReplicatedTransactionConflict) ||
		errors.Is(err, ErrReplicatedReadIntentActive)
}

func sleepBackfillRetry(ctx context.Context, attempt int) error {
	delay := time.Duration(10*(attempt+1)) * time.Millisecond
	if delay > 200*time.Millisecond {
		delay = 200 * time.Millisecond
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
