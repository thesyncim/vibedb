package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const transactionInitialRevision = 1

var (
	// ErrBatchEmpty reports an empty atomic write batch.
	ErrBatchEmpty = errors.New("gateway: atomic write batch is empty")
	// ErrBatchClassMismatch reports a batch whose statements request different
	// operational deadline/concurrency profiles.
	ErrBatchClassMismatch = errors.New("gateway: atomic write batch mixes operation classes")
	// ErrTransactionMutationLimit reports an atomic write whose exact mutation
	// count exceeds its operational profile before any target is staged.
	ErrTransactionMutationLimit = sqlStateError{code: "54000", msg: "gateway: distributed transaction exceeds the mutation bound"}
	// ErrTransactionByteLimit reports an atomic write whose canonical mutation
	// bytes exceed its operational profile before any target is staged.
	ErrTransactionByteLimit = sqlStateError{code: "54000", msg: "gateway: distributed transaction exceeds the byte bound"}
	// ErrBatchRequestIdentityUnsupported prevents a caller request ID from being
	// silently ignored by the non-replicated transaction path.
	ErrBatchRequestIdentityUnsupported = errors.New(
		"gateway: request identity requires a replicated transaction batch",
	)
	// ErrTransactionCommitted reports a durably committed decision whose apply
	// or release cleanup did not finish before this request returned.
	ErrTransactionCommitted = errors.New("gateway: distributed transaction is committed and requires recovery")
)

// CommittedTransactionError preserves the raw transaction identity when the
// commit point is durable but synchronous publication or cleanup is incomplete.
// Retrying the original SQL as a new transaction is unsafe; recovery must use
// ID and the retained target records.
type CommittedTransactionError struct {
	ID    distributedtxn.ID
	Cause error
}

// TransactionOutcomeUnknownError preserves the identity required to resolve a
// coordinator decision when the gateway cannot prove whether commit won.
type TransactionOutcomeUnknownError struct {
	ID    distributedtxn.ID
	Cause error
}

func (e *TransactionOutcomeUnknownError) Error() string {
	return fmt.Sprintf("%v: %x: %v", ErrCommitOutcomeUnknown, e.ID, e.Cause)
}

func (e *TransactionOutcomeUnknownError) Unwrap() []error {
	return []error{ErrCommitOutcomeUnknown, e.Cause}
}

func (e *CommittedTransactionError) Error() string {
	return fmt.Sprintf("%v: %x: %v", ErrTransactionCommitted, e.ID, e.Cause)
}

func (e *CommittedTransactionError) Unwrap() []error {
	return []error{ErrTransactionCommitted, e.Cause}
}

type transactionTarget struct {
	call       shardCall
	statements []shardservice.MutationStatement
	bucketBits uint8
	scopes     []distributedtxn.IntentScope
	mutation   []byte
	digest     distributedtxn.Digest
	record     []byte
}

// ExecBatch executes multiple routed mutations atomically. Every statement is
// prepared and routed against one pinned catalog generation before any network
// I/O. The ordinary Exec path remains the lower-latency single-statement fast
// lane; a one-statement batch delegates to it.
func (e *Executor) ExecBatch(ctx context.Context, queries []Query) (*Result, error) {
	if len(queries) == 1 {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := validateQueryBatchAdmission(
			queries, e.profileFor(queries[0].Class),
		); err != nil {
			return nil, err
		}
		return e.Exec(ctx, queries[0])
	}
	return e.execBatch(ctx, queries)
}

func (e *Executor) execBatch(
	ctx context.Context,
	queries []Query,
) (*Result, error) {
	if len(queries) == 0 {
		return nil, ErrBatchEmpty
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	class := queries[0].Class
	for i := 1; i < len(queries); i++ {
		if queries[i].Class != class {
			return nil, ErrBatchClassMismatch
		}
	}
	profile := e.profileFor(class)
	if err := validateQueryBatchAdmission(queries, profile); err != nil {
		return nil, err
	}
	if err := validateTypedQueries(ctx, queries); err != nil {
		return nil, err
	}
	opctx, cancel := context.WithTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	snapshot, lease, err := e.pin(opctx, 0, 0)
	if err != nil {
		return nil, err
	}
	if len(queries) == 1 {
		lease.release()
		return e.Exec(opctx, queries[0])
	}
	defer lease.release()
	// Transaction statements borrow index bytes through mutation encoding.
	// Bound the number of workspaces retained by large batches.
	var plans [8]*BoundWritePlan
	defer func() {
		for _, p := range plans {
			if p != nil {
				p.Release()
			}
		}
	}()
	targets, err := e.planTransaction(opctx, snapshot, queries, profile, plans[:])
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return &Result{
			Kind: shardservice.ResponseCompletion, RouteKind: distribution.RouteEmpty,
			Generation: snapshot.Generation(),
		}, nil
	}
	return e.executeTransaction(opctx, snapshot, targets, profile)
}

func (e *Executor) planTransaction(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	profile Profile,
	plans []*BoundWritePlan,
) ([]transactionTarget, error) {
	capacity := snapshot.transactionTargetCapacity(len(queries), profile)
	targets := make([]transactionTarget, 0, capacity)
	// Preserve the allocation-minimal inline lane: at most 64 statements use
	// the original tiny linear grouping. Potentially wide plans promote lazily
	// only after they prove they contain enough distinct targets.
	var targetIndex *transactionTargetIndex
	budget := transactionPlanBudget{profile: profile}
	for i := range queries {
		query := &queries[i]
		args, err := queryRuntimeArgs(query.Params)
		if err != nil {
			return nil, err
		}
		prepared, err := snapshot.Prepare(ctx, query.SQL)
		if err != nil {
			return nil, err
		}
		if prepared.statement.Kind == sqlast.KindSelect {
			return nil, ErrExecRequiresMutation
		}
		var bound *BoundWritePlan
		if i < len(plans) {
			bound, err = prepared.BindWrite(args)
			plans[i] = bound
		} else {
			bound = new(BoundWritePlan)
			err = prepared.bindWriteIntoWithScratch(args, bound, nil)
		}
		if err != nil {
			return nil, err
		}
		call, _, _, err := e.routeWrite(snapshot, query, bound, profile)
		if err != nil {
			return nil, err
		}
		if call == nil {
			continue
		}
		if err := snapshot.rejectReplicatedGlobalIndexSQLTargets(bound); err != nil {
			return nil, err
		}
		if len(prepared.writeGlobalIndexes) != 0 &&
			(bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindDelete || prepared.writeInsertConflict) {
			if err := e.captureIndexedMutation(ctx, prepared, bound, *call, profile); err != nil {
				return nil, err
			}
			if err := snapshot.rejectReplicatedGlobalIndexSQLTargets(bound); err != nil {
				return nil, err
			}
		}
		targets, err = appendBoundWriteTargetsBudgeted(
			targets, targetIndex, *call, query, bound, profile, &budget,
		)
		if err != nil {
			return nil, err
		}
		if targetIndex == nil && len(queries) > distributedtxn.MaxInlineTargets &&
			len(targets) >= 16 {
			targetIndex = newTransactionTargetIndex(max(capacity, len(targets)))
			for target := range targets {
				targetIndex.set(transactionKey(targets[target].call.req), target)
			}
		}
	}
	sortTransactionTargets(targets)
	return targets, nil
}

// transactionTargetCapacity keeps the common inline lane compact even
// when a caller supplies a huge same-shard batch. It is only an allocation
// hint: the target slice and exact-key index still grow for wide catalogs.
func (snapshot *Snapshot) transactionTargetCapacity(queries int, profile Profile) int {
	if queries <= 0 {
		return 0
	}
	capacity := min(queries, 8)
	if profile.MaxTransactionMutations < uint64(capacity) {
		capacity = int(profile.MaxTransactionMutations)
	}
	if snapshot == nil {
		return max(1, capacity)
	}
	targets := 0
	for _, manifest := range snapshot.config.Manifests {
		if manifest != nil {
			targets += manifest.ShardCount()
		}
	}
	if targets != 0 {
		capacity = min(capacity, targets)
	}
	return max(1, capacity)
}

type transactionPlanBudget struct {
	profile   Profile
	mutations uint64
	bytes     uint64
}

func (b *transactionPlanBudget) admit(statement *shardservice.MutationStatement, newTarget bool) error {
	if b == nil {
		return nil
	}
	if b.mutations >= b.profile.MaxTransactionMutations {
		return ErrTransactionMutationLimit
	}
	encoded, ok := transactionStatementBytes(statement)
	if !ok {
		// The canonical encoder remains the semantic validator. Overflow is
		// necessarily beyond every supported transaction byte profile.
		return ErrTransactionByteLimit
	}
	if newTarget {
		encoded += 8 // canonical VMB1 header, once per participant
	}
	if b.bytes > b.profile.MaxTransactionBytes ||
		encoded > b.profile.MaxTransactionBytes-b.bytes {
		return ErrTransactionByteLimit
	}
	b.mutations++
	b.bytes += encoded
	return nil
}

// transactionStatementBytes returns the exact number of bytes contributed by
// one statement to AppendMutationBatch, excluding its one-per-target
// header. It performs checked arithmetic only; the encoder still validates the
// statement fields once after planning.
func transactionStatementBytes(statement *shardservice.MutationStatement) (uint64, bool) {
	add := func(total *uint64, value int) bool {
		if value < 0 || uint64(value) > math.MaxUint64-*total {
			return false
		}
		*total += uint64(value)
		return true
	}
	var total uint64
	switch statement.Kind {
	case shardservice.MutationSQL:
		if !add(&total, 8+len(statement.SQL)) {
			return 0, false
		}
		if !add(&total, len(statement.ParamTypes)) {
			return 0, false
		}
		for i := range statement.Params {
			param := &statement.Params[i]
			if !add(&total, 1) {
				return 0, false
			}
			switch param.Kind {
			case shardservice.ParamBool:
				if !add(&total, 1) {
					return 0, false
				}
			case shardservice.ParamNumber, shardservice.ParamString, shardservice.ParamDocument:
				if !add(&total, 4+len(param.Bytes)) {
					return 0, false
				}
			}
		}
	case shardservice.MutationPrimaryPrecondition, shardservice.MutationPrimaryCheck:
		if !add(&total, 20+len(statement.Relation)+len(statement.PrimaryPath)) {
			return 0, false
		}
		for i := range statement.ExpectedKeys {
			if !add(&total, 4+len(statement.ExpectedKeys[i])+32) {
				return 0, false
			}
		}
	default:
		if !add(&total, 36+len(statement.Relation)+len(statement.EntryKey)+len(statement.Value)) {
			return 0, false
		}
	}
	return total, true
}

func (snapshot *Snapshot) rejectReplicatedGlobalIndexSQLTargets(
	bound *BoundWritePlan,
) error {
	if snapshot == nil || bound == nil {
		return ErrReplicatedSQLWriteUnavailable
	}
	for index := range bound.globalIndexes {
		mutation := &bound.globalIndexes[index]
		if _, replicated := snapshot.replicatedShardAt(
			mutation.distribution, mutation.target.Shard,
		); replicated {
			return ErrReplicatedSQLWriteUnavailable
		}
	}
	return nil
}

func appendBoundWriteTargets(
	targets []transactionTarget,
	baseCall shardCall,
	query *Query,
	bound *BoundWritePlan,
	profile Profile,
) ([]transactionTarget, error) {
	return appendBoundWriteTargetsIndexed(targets, nil, baseCall, query, bound, profile)
}

func appendBoundWriteTargetsIndexed(
	targets []transactionTarget,
	targetIndex *transactionTargetIndex,
	baseCall shardCall,
	query *Query,
	bound *BoundWritePlan,
	profile Profile,
) ([]transactionTarget, error) {
	return appendBoundWriteTargetsBudgeted(
		targets, targetIndex, baseCall, query, bound, profile, nil,
	)
}

func appendBoundWriteTargetsBudgeted(
	targets []transactionTarget,
	targetIndex *transactionTargetIndex,
	baseCall shardCall,
	query *Query,
	bound *BoundWritePlan,
	profile Profile,
	budget *transactionPlanBudget,
) ([]transactionTarget, error) {
	var err error
	if len(bound.primaryPath) != 0 {
		targets, err = appendTransactionStatementBudgeted(
			targets, targetIndex, baseCall,
			shardservice.MutationStatement{
				Kind:     shardservice.MutationPrimaryPrecondition,
				Relation: bound.table, PrimaryPath: bound.primaryPath,
				ExpectedKeys: bound.expectedKeys, ExpectedDigests: bound.expectedDigests,
			}, budget,
		)
		if err != nil {
			return nil, err
		}
	}
	targets, err = appendTransactionStatementBudgeted(
		targets, targetIndex, baseCall,
		shardservice.MutationStatement{
			SQL: query.SQL, Params: query.Params, ParamTypes: query.ParamTypes,
		}, budget,
	)
	if err != nil {
		return nil, err
	}
	if len(bound.postimageKeys) != 0 {
		targets, err = appendTransactionStatementBudgeted(
			targets, targetIndex, baseCall,
			shardservice.MutationStatement{
				Kind:     shardservice.MutationPrimaryCheck,
				Relation: bound.table, PrimaryPath: bound.primaryPath,
				ExpectedKeys: bound.postimageKeys, ExpectedDigests: bound.postimageDigests,
			}, budget,
		)
		if err != nil {
			return nil, err
		}
	}
	for i := range bound.globalIndexes {
		index := &bound.globalIndexes[i]
		call := shardCall{
			target: index.target, address: index.address,
			req: &shardservice.ShardRequest{
				Distribution: index.distribution, Shard: index.target.Shard,
				AllocationGeneration: index.target.AllocationGeneration,
				RoutingVersion:       index.routingVersion,
				OwnershipEpoch:       index.target.OwnershipEpoch,
				ReadPolicy:           profile.mutationReadPolicy(), ExecutionMode: shardservice.ExecutionReadWrite,
				Deadline: profile.PerShardDeadline, MaxRows: profile.PerShardRows,
				MaxResultBytes: profile.PerShardBytes,
				BucketBits:     index.bucketBits,
				AccessScopes:   []distributedtxn.IntentScope{index.scope},
			},
		}
		entryKey := bound.globalIndexArena[index.entryStart:index.entryEnd]
		value := bound.globalIndexArena[index.valueStart:index.valueEnd]
		targets, err = appendTransactionStatementBudgeted(
			targets, targetIndex, call, shardservice.MutationStatement{
				Kind:     index.kind,
				Relation: index.metadata.Relation,
				IndexID:  index.metadata.IndexID, Incarnation: index.metadata.Incarnation,
				EntryKey: entryKey, Value: value,
				LocatorCount: index.metadata.LocatorCount,
				Unique: index.kind == shardservice.MutationGlobalIndexPut &&
					index.metadata.Flags&IndexUnique != 0,
			}, budget,
		)
		if err != nil {
			return nil, err
		}
	}
	return targets, nil
}

func appendTransactionStatement(
	targets []transactionTarget,
	call shardCall,
	statement shardservice.MutationStatement,
) ([]transactionTarget, error) {
	return appendTransactionStatementIndexed(targets, nil, call, statement)
}

type transactionTargetKey struct {
	distribution         distribution.DistributionName
	shard                distribution.ShardID
	routingVersion       distribution.RoutingVersion
	allocationGeneration distribution.ShardAllocationGeneration
	ownershipEpoch       distribution.OwnershipEpoch
}

func transactionKey(request *shardservice.ShardRequest) transactionTargetKey {
	return transactionTargetKey{
		distribution: request.Distribution, shard: request.Shard,
		routingVersion:       request.RoutingVersion,
		allocationGeneration: request.AllocationGeneration,
		ownershipEpoch:       request.OwnershipEpoch,
	}
}

type transactionTargetSlot struct {
	key  transactionTargetKey
	idx  int
	used bool
}

type transactionTargetIndex struct {
	slots []transactionTargetSlot
	count int
}

func newTransactionTargetIndex(hint int) *transactionTargetIndex {
	size := 32
	for size < hint*2 {
		size <<= 1
	}
	return &transactionTargetIndex{slots: make([]transactionTargetSlot, size)}
}

func hashTransactionTargetKey(k transactionTargetKey) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(k.distribution) {
		h ^= uint64(k.distribution[i])
		h *= prime64
	}
	h ^= 0xff
	h *= prime64
	for i := range len(k.shard) {
		h ^= uint64(k.shard[i])
		h *= prime64
	}
	h ^= uint64(k.routingVersion)
	h *= prime64
	h ^= uint64(k.allocationGeneration)
	h *= prime64
	h ^= uint64(k.ownershipEpoch)
	h *= prime64
	return h
}

func (idx *transactionTargetIndex) len() int {
	if idx == nil {
		return 0
	}
	return idx.count
}

func (idx *transactionTargetIndex) get(k transactionTargetKey) (int, bool) {
	if idx == nil || len(idx.slots) == 0 {
		return 0, false
	}
	mask := uint64(len(idx.slots) - 1)
	for at := hashTransactionTargetKey(k) & mask; ; at = (at + 1) & mask {
		s := idx.slots[at]
		if !s.used {
			return 0, false
		}
		if s.key == k {
			return s.idx, true
		}
	}
}

func (idx *transactionTargetIndex) grow() {
	size := 32
	if len(idx.slots) > 0 {
		size = len(idx.slots) * 2
	}
	old := idx.slots
	idx.slots = make([]transactionTargetSlot, size)
	mask := uint64(size - 1)
	for _, s := range old {
		if !s.used {
			continue
		}
		at := hashTransactionTargetKey(s.key) & mask
		for idx.slots[at].used {
			at = (at + 1) & mask
		}
		idx.slots[at] = s
	}
}

func (idx *transactionTargetIndex) set(k transactionTargetKey, v int) {
	if len(idx.slots) == 0 || (idx.count+1)*4 > len(idx.slots)*3 {
		idx.grow()
	}
	mask := uint64(len(idx.slots) - 1)
	for at := hashTransactionTargetKey(k) & mask; ; at = (at + 1) & mask {
		if !idx.slots[at].used {
			idx.slots[at] = transactionTargetSlot{key: k, idx: v, used: true}
			idx.count++
			return
		}
		if idx.slots[at].key == k {
			idx.slots[at].idx = v
			return
		}
	}
}

func appendTransactionStatementIndexed(
	targets []transactionTarget,
	byTarget *transactionTargetIndex,
	call shardCall,
	statement shardservice.MutationStatement,
) ([]transactionTarget, error) {
	return appendTransactionStatementBudgeted(targets, byTarget, call, statement, nil)
}

func appendTransactionStatementBudgeted(
	targets []transactionTarget,
	byTarget *transactionTargetIndex,
	call shardCall,
	statement shardservice.MutationStatement,
	budget *transactionPlanBudget,
) ([]transactionTarget, error) {
	targetIndex := -1
	key := transactionKey(call.req)
	if byTarget != nil {
		if found, ok := byTarget.get(key); ok {
			targetIndex = found
		}
	} else {
		for i := range targets {
			if sameTransactionTarget(targets[i].call.req, call.req) {
				targetIndex = i
				break
			}
		}
	}
	newTarget := targetIndex < 0
	if !newTarget && len(targets[targetIndex].statements) >= shardservice.MaxMutationStatements {
		return targets, ErrTransactionMutationLimit
	}
	if err := budget.admit(&statement, newTarget); err != nil {
		return targets, err
	}
	if targetIndex < 0 {
		targets = append(targets, transactionTarget{
			call: call, bucketBits: call.req.BucketBits,
			scopes: call.req.AccessScopes,
		})
		targetIndex = len(targets) - 1
		if byTarget != nil {
			byTarget.set(key, targetIndex)
		}
	}
	target := &targets[targetIndex]
	if len(target.statements) != 0 {
		target.mergeScopes(call.req.BucketBits, call.req.AccessScopes)
	}
	target.statements = append(target.statements, statement)
	return targets, nil
}

func sortTransactionTargets(targets []transactionTarget) {
	// Binding preserves per-index delete/put adjacency because the RF3 lowerer
	// recognizes same-key replacements as adjacent pairs. The static transaction
	// lane has a different requirement: after every statement in an atomic batch
	// has joined its final participant, release all old index claims before any
	// replacement put. Stable ranking also keeps base preconditions, SQL, and
	// postimage checks in authored order ahead of index maintenance when a catalog
	// maps both relations onto the same physical transaction target.
	for i := range targets {
		slices.SortStableFunc(
			targets[i].statements,
			func(a, b shardservice.MutationStatement) int {
				return transactionStatementRank(a.Kind) - transactionStatementRank(b.Kind)
			},
		)
	}
	slices.SortFunc(targets, func(a, b transactionTarget) int {
		if a.call.req.Distribution < b.call.req.Distribution {
			return -1
		}
		if a.call.req.Distribution > b.call.req.Distribution {
			return 1
		}
		if a.call.req.Shard < b.call.req.Shard {
			return -1
		}
		if a.call.req.Shard > b.call.req.Shard {
			return 1
		}
		return 0
	})
}

func transactionStatementRank(kind shardservice.MutationKind) int {
	switch kind {
	case shardservice.MutationGlobalIndexDelete:
		return 1
	case shardservice.MutationGlobalIndexPut:
		return 2
	default:
		return 0
	}
}

func (target *transactionTarget) mergeScopes(
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) {
	if target.bucketBits == 0 || bucketBits == 0 || target.bucketBits != bucketBits {
		target.bucketBits = 0
		target.scopes = nil
		return
	}
	target.scopes = append(target.scopes, scopes...)
	target.scopes = coalesceIntentScopes(target.scopes)
	if len(target.scopes) > distributedtxn.MaxIntentScopes {
		target.bucketBits = 0
		target.scopes = nil
	}
}

func sameTransactionTarget(a, b *shardservice.ShardRequest) bool {
	return a.Distribution == b.Distribution && a.Shard == b.Shard &&
		a.AllocationGeneration == b.AllocationGeneration &&
		a.RoutingVersion == b.RoutingVersion && a.OwnershipEpoch == b.OwnershipEpoch
}
