package gateway

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

// The distributed write path: one mutating statement routed to the single shard
// that owns its rows, dispatched through the same pinned-generation machinery
// as reads, and executed by the shard as one local statement.
//
// A write is dispatchable only when every row it touches is provably resident on
// exactly one shard of the pinned generation:
//
//   - an INSERT routes every VALUES row by its shard key and is admitted only
//     when all rows resolve to the same leader target;
//   - an UPDATE or DELETE routes its WHERE predicate and is admitted only when
//     it resolves to one shard (an empty route is a local no-op), and an
//     UPDATE's whole-document replacement must not move a row to another shard.
//
// Everything else — a scatter, an unbounded predicate, a cross-shard batch, or
// a statement kind with no single-shard form (DDL, TRUNCATE, INSERT ... SELECT)
// — is refused before any network I/O, so a write never partially commits.
// Cross-shard batches use this same per-statement proof before ExecBatch groups
// their single-owner statements into durable participants.

// ErrDistributedWriteUnsupported reports a write shape the distributed layer
// cannot execute against more than zero shards of a generation. It wraps a
// typed refusal; the planner fails before dispatch rather than dispatching a
// semantically incomplete scatter.
var ErrDistributedWriteUnsupported = errors.New("gateway: distributed write plan is unsupported")

// ErrReplicatedSQLWriteUnavailable fences the legacy SQL mutation path from an
// RF3 allocation. Replicated writes require canonical native commands and
// deterministic completion semantics; SQL text is never copied into Raft.
var ErrReplicatedSQLWriteUnavailable = errors.New("gateway: SQL writes are unavailable for replicated shards")

// ErrWriteScatter reports an UPDATE or DELETE whose predicate does not resolve
// to exactly one shard.
var ErrWriteScatter = errors.New("gateway: write predicate does not resolve to a single shard")

// ErrWriteCrossShard reports an INSERT whose VALUES rows do not all route to
// the same shard.
var ErrWriteCrossShard = errors.New("gateway: insert rows route to more than one shard")

// ErrWriteShardKeyMove reports a whole-document UPDATE whose replacement
// document would move the row to a different shard.
var ErrWriteShardKeyMove = errors.New("gateway: update replacement document would move the row to another shard")

// ErrExecRequiresMutation reports a non-mutating statement submitted to
// [Executor.Exec].
var ErrExecRequiresMutation = errors.New("gateway: Exec requires a mutating statement")

// ErrGlobalIndexMaintenanceUnsupported reports an indexed mutation whose old
// and new rows cannot yet be proven before target staging. Refusing it is
// a correctness fence: a READY global index is never allowed to drift behind
// its base table.
var ErrGlobalIndexMaintenanceUnsupported = sqlStateError{
	code: "0A000",
	msg:  "gateway: global index maintenance for this mutation shape is unsupported",
}

type boundGlobalIndexMutation struct {
	metadata   IndexMetadata
	kind       shardservice.MutationKind
	rowOrdinal int

	distribution         distribution.DistributionName
	target               distribution.Target
	address              string
	routingVersion       distribution.RoutingVersion
	bucketBits           uint8
	scope                distributedtxn.IntentScope
	entryStart, entryEnd int
	valueStart, valueEnd int
}

// BoundWritePlan is the immutable execution-specific result of binding typed
// parameters to a prepared write plan. rowKeys holds one full shard key per
// INSERT VALUES row; constraints hold the UPDATE or DELETE predicate domains.
// A write plan routes to at most one shard, so neither field can carry a
// scatter.
type BoundWritePlan struct {
	generation   uint64
	table        string
	distribution distribution.DistributionName
	spec         distribution.DistributionSpec
	manifest     *distribution.Manifest

	kind        sqlast.Kind
	constraints distribution.BoundConstraints
	rowKeys     [][]distribution.Scalar
	// insertDoc borrows the exact whole-document operand for a single-row INSERT.
	// insertDocs borrows every operand for a multi-row whole-document INSERT.
	// Keeping the singleton inline avoids another allocation on the ordinary
	// write lane; the multi-row lane allocates only its already-bounded slice of
	// byte views and never creates a second JSON representation.
	insertDoc  []byte
	insertDocs [][]byte
	// keyPointers holds one compiled shard-key pointer per ordinal for a
	// whole-document insert or UPDATE; it is nil otherwise.
	keyPointers []vibejson.CompiledPointer
	// updateDoc holds the UPDATE's whole-document replacement bytes, materialized
	// from its bound operand. It is nil unless the plan is a whole-document UPDATE;
	// the executor re-reads its shard key from it to prove the replacement cannot
	// move a row to another shard.
	updateDoc []byte
	// updateArgs are borrowed for the lifetime of one execution and are used
	// only when updateAssignments materializes a declared-column replacement
	// from the leader's current document.
	updateAssignments []sqlast.UpdateAssignment
	updateArgs        []any

	globalIndexes    []boundGlobalIndexMutation
	globalIndexArena []byte
	primaryPath      []byte
	expectedKeys     [][]byte
	expectedDigests  [][sha256.Size]byte
	postimageKeys    [][]byte
	postimageDigests [][sha256.Size]byte

	// globalIndexLocatorJSON is batch-local encoder scratch. It is embedded in
	// the already-returned bound plan so a flat indexed write does not allocate
	// a separate custom-hook receiver on its first row.
	globalIndexLocatorJSON globalIndexLocatorDocument
	reuse                  *insertBindBuffers
}

type insertBindBuffers struct {
	keys      [][]distribution.Scalar
	scalars   []distribution.Scalar
	docs      [][]byte
	mutations []boundGlobalIndexMutation
	arena     []byte
	route     GlobalIndexWorkspace
}

// BindWriteInto borrows args and reuses dst across executions. Finish using
// the previous result before rebinding. A destination must have one owner.
// Assign a zero BoundWritePlan to release all cached storage.
func (p *PreparedPlan) BindWriteInto(args []any, dst *BoundWritePlan) error {
	if dst != nil {
		dst.resetWrite()
		if p != nil && p.statement.Kind == sqlast.KindInsert && dst.reuse == nil {
			dst.reuse = new(insertBindBuffers)
		}
	}
	return p.bindWriteIntoWithScratch(args, dst, nil)
}

// Drop borrowed arguments and catalog references before returning a workspace
// to the pool. Do not retain unusually large requests.
func (b *BoundWritePlan) resetWrite() {
	r := b.reuse
	*b = BoundWritePlan{}
	if r == nil {
		return
	}
	w := &r.route
	if cap(r.keys) > 1024 || cap(r.docs) > 1024 || cap(r.scalars) > 4096 || cap(r.mutations) > 1024 || cap(r.arena) > 256<<10 ||
		cap(w.entries) > 4096 || cap(w.decoded)+cap(w.keyTuple)+cap(w.locatorTuple)+cap(w.primaryKey)+cap(w.entryKey)+cap(w.locatorValue) > 64<<10 {
		return
	}
	clear(r.keys)
	clear(r.scalars)
	clear(r.docs)
	clear(r.mutations)
	clear(w.scalars[:])
	clear(w.baseScalars[:])
	w.locatorJSON = nil
	b.reuse = r
}

func (b *BoundWritePlan) requiresIndexTransaction() bool {
	return b != nil && (len(b.primaryPath) != 0 || len(b.globalIndexes) != 0)
}

var writePlans memlife.Pool[BoundWritePlan]

// Release returns a BindWrite result for reuse. Call it at most once, after
// all consumers of the plan and its borrowed slices have finished. Caller-owned
// destinations passed to BindWriteInto must never be released.
func (b *BoundWritePlan) Release() {
	// An unreleased plan pays only for its own binding. Allocate the reusable
	// workspace on first return, after the caller has opted into recycling.
	insert := b.kind == sqlast.KindInsert
	b.resetWrite()
	if insert && b.reuse == nil {
		b.reuse = new(insertBindBuffers)
	}
	writePlans.Put(b)
}

// BindWrite applies params to a prepared write plan without reparsing SQL.
// args use the gateway's closed runtime scalar vocabulary. An INSERT extracts
// each row's shard key from its bound values. An UPDATE or DELETE binds its WHERE
// predicate and, for a whole-document UPDATE, proves the replacement document
// cannot move the row to another shard.
func (p *PreparedPlan) BindWrite(args []any) (*BoundWritePlan, error) {
	bound := writePlans.Get()
	if err := p.bindWriteIntoWithScratch(args, bound, nil); err != nil {
		bound.Release()
		return nil, err
	}
	return bound, nil
}

func (p *PreparedPlan) bindWriteIntoWithScratch(
	args []any,
	bound *BoundWritePlan,
	scratch *sqldriver.ConstraintBindScratch,
) error {
	return p.bindWriteIntoWithScratchMode(args, bound, scratch, false)
}

func (p *PreparedPlan) bindWriteAppendWithScratch(
	args []any,
	bound *BoundWritePlan,
	scratch *sqldriver.ConstraintBindScratch,
) error {
	return p.bindWriteIntoWithScratchMode(args, bound, scratch, true)
}

func (p *PreparedPlan) bindWriteIntoWithScratchMode(
	args []any,
	bound *BoundWritePlan,
	scratch *sqldriver.ConstraintBindScratch,
	appendScratch bool,
) error {
	if p == nil || p.manifest == nil || bound == nil {
		return &PlanError{Reason: "incomplete prepared write plan", cause: ErrDistributedWriteUnsupported}
	}
	if p.writeNeedsTriggers {
		return errTriggerNeedsInteractive
	}
	if len(args) != p.params {
		return &PlanError{
			Table:  p.table,
			Reason: fmt.Sprintf("got %d parameters, want %d", len(args), p.params),
			cause:  ErrPlanParameters,
		}
	}
	if err := p.bindArgs(args); err != nil {
		return err
	}
	if p.alwaysReason != "" {
		// A shape refused at prepare time is unbindable by design: it can never
		// resolve to one shard for any parameter values, so refuse before binding
		// or routing rather than carrying a plan that routeWrite would reject.
		return &PlanError{
			Table: p.table, Reason: p.alwaysReason, cause: ErrDistributedWriteUnsupported,
		}
	}
	*bound = BoundWritePlan{
		reuse:        bound.reuse,
		generation:   p.generation,
		table:        p.table,
		distribution: p.distribution,
		spec:         p.spec,
		manifest:     p.manifest,
		kind:         p.statement.Kind,
		keyPointers:  p.writeKeyPointers,
	}
	switch p.statement.Kind {
	case sqlast.KindInsert:
		keys, document, documents, err := p.bindInsertRowKeys(args, bound.reuse)
		if err != nil {
			if store.IsNotNullViolation(err) || errors.Is(err, errInsertKeyExpression) {
				return err
			}
			return fmt.Errorf("%w: %w", ErrPlanParameters, err)
		}
		bound.rowKeys = keys
		bound.insertDoc = document
		bound.insertDocs = documents
		if err := p.bindGlobalIndexInserts(bound, args); err != nil {
			return err
		}
	case sqlast.KindUpdate, sqlast.KindDelete:
		if p.constraints == nil {
			return &PlanError{
				Table:  p.table,
				Reason: "write predicate was not compiled at prepare time",
				cause:  ErrDistributedWriteUnsupported,
			}
		}
		var (
			cons distribution.BoundConstraints
			err  error
		)
		if scratch != nil {
			if appendScratch {
				cons, err = p.constraints.BindAppend(scratch, args)
			} else {
				cons, err = p.constraints.BindInto(scratch, args)
			}
		} else {
			cons, err = p.constraints.Bind(args)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPlanParameters, err)
		}
		bound.constraints = cons
		if p.statement.Kind == sqlast.KindUpdate {
			if len(p.statement.Update.Assignments) == 0 {
				doc, err := writeOperandDocument(p.statement.Update.Doc, args)
				if err != nil {
					return fmt.Errorf("%w: %w", ErrPlanParameters, err)
				}
				bound.updateDoc = doc
			} else {
				bound.updateAssignments = p.statement.Update.Assignments
				bound.updateArgs = args
			}
		}
	}
	return nil
}

func (p *PreparedPlan) bindGlobalIndexInserts(
	bound *BoundWritePlan,
	args []any,
) error {
	if len(p.writeGlobalIndexes) == 0 || p.writeInsertConflict {
		return nil
	}
	rows := p.statement.Insert.Rows
	count := len(rows) * len(p.writeGlobalIndexes)
	var workspace *GlobalIndexWorkspace
	if r := bound.reuse; r != nil {
		r.mutations = slices.Grow(r.mutations[:0], count)[:count]
		bound.globalIndexes = r.mutations[:0]
		bound.globalIndexArena = r.arena[:0]
		workspace = &r.route
		defer func() { r.arena = bound.globalIndexArena }()
	} else {
		bound.globalIndexes = make([]boundGlobalIndexMutation, 0, count)
		workspace = &GlobalIndexWorkspace{}
	}
	workspace.locatorJSON = &bound.globalIndexLocatorJSON
	baseMapper := distribution.NewNativeMapperWithBucketBits(
		bound.spec.Arity, bound.spec.EffectiveBucketBits(),
	)
	for rowOrdinal := range rows {
		if len(bound.rowKeys[rowOrdinal]) == 0 {
			// Auto-generated PK will populate rowKeys and global index mutations
			// after ApplyDefaultsWithIdentity runs in replicated_sql_transaction.
			bound.globalIndexes = bound.globalIndexes[:0]
			return nil
		}
		row := &rows[rowOrdinal]
		basePoint, err := baseMapper.PointFor(bound.rowKeys[rowOrdinal])
		if err != nil {
			return fmt.Errorf("global index base row %d: %w", rowOrdinal, err)
		}
		baseTarget, ok := bound.manifest.ResolvePointTarget(basePoint)
		if !ok {
			return &CatalogError{Reason: "global index base row maps outside active manifest"}
		}
		for indexOrdinal := range p.writeGlobalIndexes {
			prepared := &p.writeGlobalIndexes[indexOrdinal]
			var (
				route   GlobalIndexRoute
				present bool
			)
			if prepared.wholeDocument {
				document, docErr := writeOperandDocument(row.Values[0], args)
				if docErr != nil {
					return fmt.Errorf("global index row %d: %w", rowOrdinal, docErr)
				}
				route, present, err = prepared.program.RouteDocumentOptional(document, workspace)
				if err == nil && !present {
					continue
				}
			} else {
				metadata := prepared.program.metadata
				key := workspace.scalars[:metadata.PathCount]
				locator := workspace.scalars[4 : 4+metadata.LocatorCount]
				keyNull := false
				for i := range key {
					colIdx := prepared.keyColumns[i]
					if colIdx < 0 {
						keyNull = true
						break
					}
					op := row.Values[colIdx]
					if op.Kind == sqlast.OperandNull || op.Kind == sqlast.OperandDefault {
						keyNull = true
						break
					}
					val := writeOperandValue(op, args)
					if isWriteOperandNull(val) {
						keyNull = true
						break
					}
					key[i], err = writeScalarFromValue(val)
					if err != nil {
						break
					}
				}
				if err == nil && keyNull {
					continue
				}
				if err == nil {
					locatorDeferred := false
					for i := range locator {
						colIdx := prepared.locatorColumns[i]
						if colIdx < 0 || row.Values[colIdx].Kind == sqlast.OperandDefault {
							locatorDeferred = true
							break
						}
						locator[i], err = writeScalarFromValue(writeOperandValue(
							row.Values[colIdx], args,
						))
						if err != nil {
							break
						}
					}
					if err == nil && locatorDeferred {
						// Auto-generated or DEFAULT locator path will be bound
						// after ApplyDefaultsWithIdentity runs in
						// replicated_sql_transaction.
						bound.globalIndexes = bound.globalIndexes[:0]
						return nil
					}
				}
				if err == nil {
					route, err = prepared.program.RouteScalars(key, locator, workspace)
				}
			}
			if err != nil {
				return fmt.Errorf(
					"global index %s row %d: %w",
					prepared.program.metadata.Name, rowOrdinal, err,
				)
			}
			if !sameWriteTarget(route.BaseTarget, baseTarget) {
				return &CatalogError{Reason: "global index locator does not identify the inserted base owner"}
			}
			mutation := boundGlobalIndexMutation{
				metadata:     prepared.program.metadata,
				kind:         shardservice.MutationGlobalIndexPut,
				rowOrdinal:   rowOrdinal,
				distribution: prepared.program.indexSpec.Name,
				target:       route.IndexTarget, address: route.IndexAddress,
				routingVersion: prepared.program.indexManifest.Version(),
				bucketBits:     route.IndexBucketBits, scope: route.IndexScope,
				entryStart: len(bound.globalIndexArena),
			}
			bound.globalIndexArena = append(bound.globalIndexArena, route.EntryKey...)
			mutation.entryEnd = len(bound.globalIndexArena)
			mutation.valueStart = mutation.entryEnd
			bound.globalIndexArena = append(bound.globalIndexArena, route.LocatorValue...)
			mutation.valueEnd = len(bound.globalIndexArena)
			bound.globalIndexes = append(bound.globalIndexes, mutation)
		}
	}
	return nil
}
