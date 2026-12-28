package gateway

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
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

type capturedPrimaryExpectation struct {
	key             []byte
	digest          [sha256.Size]byte
	postimageDigest [sha256.Size]byte
}

// capturedUniqueClaims refuses a captured statement in which a row takes a
// unique value that another of its rows still holds at that point, as
// PostgreSQL's row-by-row check does. The index participants see only the
// statement's final entries, where such a swap looks legal.
type capturedUniqueClaim struct {
	index    *preparedGlobalIndex
	entryOff uint32
	entryLen uint32
}

type capturedUniqueClaims struct {
	table    string
	rows     int
	inline   [16]capturedUniqueClaim
	count    int
	arenaLen int
	arenaBuf [512]byte
	arena    []byte
	taken    *bytemap.Set // spill above len(inline): index name, NUL, entry key
}

func formatUniqueClaimKey(dst []byte, name string, entry []byte) []byte {
	need := len(name) + 1 + len(entry)
	if need > cap(dst) {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	n := copy(dst, name)
	dst[n] = 0
	copy(dst[n+1:], entry)
	return dst
}

func (c *capturedUniqueClaims) bytesOf(cl capturedUniqueClaim) []byte {
	if c.arena != nil {
		return c.arena[cl.entryOff : cl.entryOff+cl.entryLen]
	}
	return c.arenaBuf[cl.entryOff : cl.entryOff+cl.entryLen]
}

func (c *capturedUniqueClaims) containsInline(index *preparedGlobalIndex, entry []byte) bool {
	name := index.program.metadata.Name
	for i := range c.count {
		cl := c.inline[i]
		if cl.index.program.metadata.Name == name &&
			int(cl.entryLen) == len(entry) &&
			bytes.Equal(c.bytesOf(cl), entry) {
			return true
		}
	}
	return false
}

func (c *capturedUniqueClaims) take(index *preparedGlobalIndex, entry []byte) error {
	if c.rows < 2 || index.program.metadata.Flags&IndexUnique == 0 {
		return nil
	}
	if c.taken != nil {
		var scratch [256]byte
		if !c.taken.Add(formatUniqueClaimKey(scratch[:0], index.program.metadata.Name, entry)) {
			return uniqueGlobalIndexViolationError(c.table, index.program.metadata.Name)
		}
		return nil
	}
	if c.containsInline(index, entry) {
		return uniqueGlobalIndexViolationError(c.table, index.program.metadata.Name)
	}
	if c.count < len(c.inline) {
		var off int
		if c.arena == nil && c.arenaLen+len(entry) <= len(c.arenaBuf) {
			off = c.arenaLen
			copy(c.arenaBuf[off:], entry)
			c.arenaLen += len(entry)
		} else {
			if c.arena == nil {
				c.arena = make([]byte, c.arenaLen, max(len(c.arenaBuf)*2, c.arenaLen+len(entry)))
				copy(c.arena, c.arenaBuf[:c.arenaLen])
			}
			off = len(c.arena)
			c.arena = append(c.arena, entry...)
		}
		c.inline[c.count] = capturedUniqueClaim{
			index:    index,
			entryOff: uint32(off),
			entryLen: uint32(len(entry)),
		}
		c.count++
		return nil
	}
	c.taken = bytemap.NewSet(max(c.rows, c.count+1))
	var scratch [256]byte
	for i := range c.count {
		cl := c.inline[i]
		c.taken.Add(formatUniqueClaimKey(scratch[:0], cl.index.program.metadata.Name, c.bytesOf(cl)))
	}
	c.taken.Add(formatUniqueClaimKey(scratch[:0], index.program.metadata.Name, entry))
	c.count = 0
	c.arenaLen = 0
	c.arena = nil
	return nil
}

// free reports a row giving up entry. Had an earlier row taken it, that row
// took a value this one still held.
func (c *capturedUniqueClaims) free(index *preparedGlobalIndex, entry []byte) error {
	if index.program.metadata.Flags&IndexUnique == 0 {
		return nil
	}
	if c.taken != nil {
		var scratch [256]byte
		if c.taken.Has(formatUniqueClaimKey(scratch[:0], index.program.metadata.Name, entry)) {
			return uniqueGlobalIndexViolationError(c.table, index.program.metadata.Name)
		}
		return nil
	}
	if c.count != 0 && c.containsInline(index, entry) {
		return uniqueGlobalIndexViolationError(c.table, index.program.metadata.Name)
	}
	return nil
}

// bindGlobalIndexCapture converts one base-shard before/post-image capture into
// a compact compare-and-maintain transaction. Documents are consumed
// immediately by the compiled vibejson programs; only native primary keys and
// SHA-256 before-image digests are retained in the durable base precondition.
// The shard-produced post-image is authoritative: the coordinator never
// re-evaluates an UPDATE SET list while deriving index mutations.
func (p *PreparedPlan) bindGlobalIndexCapture(
	bound *BoundWritePlan,
	baseTarget distribution.Target,
	rows [][]shardservice.Cell,
) error {
	if len(p.writeGlobalIndexes) == 0 {
		return nil
	}
	if bound == nil || (bound.kind != sqlast.KindUpdate && bound.kind != sqlast.KindDelete &&
		!(bound.kind == sqlast.KindInsert && p.writeInsertConflict)) {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	firstProgram := &p.writeGlobalIndexes[0].program
	primaryPaths := firstProgram.primaryPaths()
	if len(primaryPaths) == 0 {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	for i := range p.writeGlobalIndexes {
		program := &p.writeGlobalIndexes[i].program
		if !slices.Equal(program.primaryPaths(), primaryPaths) {
			return &CatalogError{Reason: "READY global indexes disagree on the base primary path"}
		}
	}
	bound.primaryPath = encodePrimaryPathBytes(primaryPaths)
	expected := make([]capturedPrimaryExpectation, 0, len(rows))
	bound.globalIndexes = make(
		[]boundGlobalIndexMutation, 0, len(rows)*len(p.writeGlobalIndexes)*2,
	)
	var oldWorkspace, newWorkspace GlobalIndexWorkspace
	claims := capturedUniqueClaims{table: p.table, rows: len(rows)}
	for rowOrdinal := range rows {
		row := rows[rowOrdinal]
		if len(row) != 3 || row[0].Null || len(row[0].Bytes) == 0 {
			return &PlanError{
				Table: p.table, Reason: "base shard returned a malformed mutation capture row",
				cause: ErrGlobalIndexMaintenanceUnsupported,
			}
		}
		absentBefore := row[1].Null
		if absentBefore {
			if bound.kind != sqlast.KindInsert {
				return &PlanError{
					Table: p.table, Reason: "base shard returned a malformed mutation capture row",
					cause: ErrGlobalIndexMaintenanceUnsupported,
				}
			}
		} else if len(row[1].Bytes) == 0 || !vibejson.Valid(row[1].Bytes) {
			return &PlanError{
				Table: p.table, Reason: "base shard returned a malformed mutation capture row",
				cause: ErrGlobalIndexMaintenanceUnsupported,
			}
		}
		var replacement []byte
		switch bound.kind {
		case sqlast.KindUpdate, sqlast.KindInsert:
			if row[2].Null || len(row[2].Bytes) == 0 || !vibejson.Valid(row[2].Bytes) {
				return &PlanError{
					Table: p.table, Reason: "base shard returned a malformed post-image",
					cause: ErrGlobalIndexMaintenanceUnsupported,
				}
			}
			replacement = row[2].Bytes
		case sqlast.KindDelete:
			if !row[2].Null || len(row[2].Bytes) != 0 {
				return &PlanError{
					Table: p.table, Reason: "base shard returned a DELETE post-image",
					cause: ErrGlobalIndexMaintenanceUnsupported,
				}
			}
		default:
			return ErrGlobalIndexMaintenanceUnsupported
		}
		expectation := capturedPrimaryExpectation{key: row[0].Bytes}
		if !absentBefore {
			expectation.digest = sha256.Sum256(row[1].Bytes)
		}
		if bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindInsert {
			expectation.postimageDigest = sha256.Sum256(replacement)
		}
		expected = append(expected, expectation)
		var oldIndex vibejson.Index
		if !absentBefore {
			var err error
			oldIndex, err = oldWorkspace.indexDocument(row[1].Bytes)
			if err != nil {
				return err
			}
		}
		var newIndex vibejson.Index
		if bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindInsert {
			var err error
			newIndex, err = newWorkspace.indexDocument(replacement)
			if err != nil {
				return err
			}
		}
		for indexOrdinal := range p.writeGlobalIndexes {
			prepared := &p.writeGlobalIndexes[indexOrdinal]
			if absentBefore {
				newRoute, newPresent, err := prepared.program.routeIndexedDocumentOptional(newIndex, len(replacement), &newWorkspace)
				if err != nil {
					return fmt.Errorf("global index %s inserted row %d: %w",
						prepared.program.metadata.Name, rowOrdinal, err)
				}
				if !newPresent {
					continue
				}
				if !sameWriteTarget(newRoute.BaseTarget, baseTarget) ||
					!bytes.Equal(newRoute.BasePrimaryKey, row[0].Bytes) {
					return &CatalogError{Reason: "global index inserted locator does not identify the base row"}
				}
				if err := claims.take(prepared, newRoute.EntryKey); err != nil {
					return err
				}
				bound.appendGlobalIndexRoute(
					prepared, newRoute,
					shardservice.MutationGlobalIndexPut,
				)
				continue
			}
			oldRoute, oldPresent, err := prepared.program.routeIndexedDocumentOptional(oldIndex, len(row[1].Bytes), &oldWorkspace)
			if err != nil {
				return fmt.Errorf("global index %s captured row %d: %w",
					prepared.program.metadata.Name, rowOrdinal, err)
			}
			if oldPresent && (!sameWriteTarget(oldRoute.BaseTarget, baseTarget) ||
				!bytes.Equal(oldRoute.BasePrimaryKey, row[0].Bytes)) {
				return &CatalogError{Reason: "global index locator does not identify the captured base row"}
			}
			if bound.kind == sqlast.KindDelete {
				if oldPresent {
					bound.appendGlobalIndexRoute(
						prepared, oldRoute,
						shardservice.MutationGlobalIndexDelete,
					)
				}
				continue
			}
			newRoute, newPresent, err := prepared.program.routeIndexedDocumentOptional(newIndex, len(replacement), &newWorkspace)
			if err != nil {
				return fmt.Errorf("global index %s replacement row %d: %w",
					prepared.program.metadata.Name, rowOrdinal, err)
			}
			if newPresent && (!sameWriteTarget(newRoute.BaseTarget, baseTarget) ||
				!bytes.Equal(newRoute.BasePrimaryKey, row[0].Bytes)) {
				return &CatalogError{Reason: "global index replacement locator does not identify the captured base row"}
			}
			if !oldPresent && !newPresent {
				continue
			}
			if !oldPresent && newPresent {
				if err := claims.take(prepared, newRoute.EntryKey); err != nil {
					return err
				}
				bound.appendGlobalIndexRoute(
					prepared, newRoute,
					shardservice.MutationGlobalIndexPut,
				)
				continue
			}
			if oldPresent && !newPresent {
				if err := claims.free(prepared, oldRoute.EntryKey); err != nil {
					return err
				}
				bound.appendGlobalIndexRoute(
					prepared, oldRoute,
					shardservice.MutationGlobalIndexDelete,
				)
				continue
			}
			if bytes.Equal(oldRoute.EntryKey, newRoute.EntryKey) &&
				bytes.Equal(oldRoute.LocatorValue, newRoute.LocatorValue) {
				continue
			}
			if !bytes.Equal(oldRoute.EntryKey, newRoute.EntryKey) {
				if err := claims.free(prepared, oldRoute.EntryKey); err != nil {
					return err
				}
				if err := claims.take(prepared, newRoute.EntryKey); err != nil {
					return err
				}
			}
			bound.appendGlobalIndexRoute(
				prepared, oldRoute,
				shardservice.MutationGlobalIndexDelete,
			)
			bound.appendGlobalIndexRoute(
				prepared, newRoute,
				shardservice.MutationGlobalIndexPut,
			)
		}
	}
	slices.SortFunc(expected, func(a, b capturedPrimaryExpectation) int {
		return bytes.Compare(a.key, b.key)
	})
	bound.expectedKeys = make([][]byte, len(expected))
	bound.expectedDigests = make([][sha256.Size]byte, len(expected))
	if bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindInsert {
		bound.postimageKeys = make([][]byte, len(expected))
		bound.postimageDigests = make([][sha256.Size]byte, len(expected))
	}
	for i := range expected {
		if i != 0 && bytes.Equal(expected[i-1].key, expected[i].key) {
			return &PlanError{
				Table: p.table, Reason: "base shard returned duplicate captured primary keys",
				cause: ErrGlobalIndexMaintenanceUnsupported,
			}
		}
		bound.expectedKeys[i] = expected[i].key
		bound.expectedDigests[i] = expected[i].digest
		if bound.kind == sqlast.KindUpdate || bound.kind == sqlast.KindInsert {
			bound.postimageKeys[i] = expected[i].key
			bound.postimageDigests[i] = expected[i].postimageDigest
		}
	}
	return nil
}

func (b *BoundWritePlan) appendGlobalIndexRoute(
	prepared *preparedGlobalIndex,
	route GlobalIndexRoute,
	kind shardservice.MutationKind,
) {
	b.appendGlobalIndexRouteForRow(prepared, route, kind, 0)
}

func (b *BoundWritePlan) appendGlobalIndexRouteForRow(
	prepared *preparedGlobalIndex,
	route GlobalIndexRoute,
	kind shardservice.MutationKind,
	rowOrdinal int,
) {
	mutation := boundGlobalIndexMutation{
		metadata: prepared.program.metadata, kind: kind, rowOrdinal: rowOrdinal,
		distribution: prepared.program.indexSpec.Name,
		target:       route.IndexTarget, address: route.IndexAddress,
		routingVersion: prepared.program.indexManifest.Version(),
		bucketBits:     route.IndexBucketBits, scope: route.IndexScope,
		entryStart: len(b.globalIndexArena),
	}
	b.globalIndexArena = append(b.globalIndexArena, route.EntryKey...)
	mutation.entryEnd = len(b.globalIndexArena)
	mutation.valueStart = mutation.entryEnd
	b.globalIndexArena = append(b.globalIndexArena, route.LocatorValue...)
	mutation.valueEnd = len(b.globalIndexArena)
	b.globalIndexes = append(b.globalIndexes, mutation)
}

func isWriteOperandNull(value any) bool {
	if value == nil {
		return true
	}
	switch v := value.(type) {
	case *string:
		return v == nil
	case *[]byte:
		return v == nil
	case *query.Number:
		return v == nil
	case vibejson.RawValue:
		return v.IsNull()
	default:
		return false
	}
}

func sameWriteTarget(a, b distribution.Target) bool {
	return a.Shard == b.Shard &&
		a.AllocationGeneration == b.AllocationGeneration &&
		a.OwnershipEpoch == b.OwnershipEpoch && a.Endpoint == b.Endpoint &&
		a.Role == b.Role
}

// bindInsertRowKeys extracts one full shard key per VALUES row. A whole-document
// row parses the document once and reads every shard-key pointer out of it; a
// flat row reads each shard-key ordinal from the bound operand of its named
// top-level column. A missing, null, or non-scalar shard-key value is a routing
// error: the row cannot be proven single-shard.
var writeIndexEntriesPool = memlife.NewPool(func() *[]vibejson.IndexEntry {
	s := make([]vibejson.IndexEntry, 0, 64)
	return &s
}, func(entries *[]vibejson.IndexEntry) bool {
	*entries = memlife.ReuseCap(*entries, 4096)
	return true
})

// errInsertKeyExpression reports a key value the planner cannot route by: only
// the statement's transaction evaluates expressions.
var errInsertKeyExpression = sqlStateError{code: "0A000", msg: "gateway: an expression as a key value needs a transaction"}

func (p *PreparedPlan) bindInsertRowKeys(
	args []any, reuse *insertBindBuffers,
) ([][]distribution.Scalar, []byte, [][]byte, error) {
	ins := p.statement.Insert
	if ins == nil {
		return nil, nil, nil, errors.New("insert has no statement body")
	}
	if p.missingKeyColumn != "" {
		return nil, nil, nil, rowkey.NotNull(p.missingKeyColumn, false)
	}
	var keys [][]distribution.Scalar
	arity := len(p.writeKeyPointers)
	if len(ins.Columns) != 0 {
		arity = len(p.writeKeyColumns)
	}
	var scalarArena []distribution.Scalar
	n := len(ins.Rows)
	if reuse != nil {
		reuse.keys = slices.Grow(reuse.keys[:0], n)[:n]
		reuse.scalars = slices.Grow(reuse.scalars[:0], n*arity)[:n*arity]
		keys, scalarArena = reuse.keys, reuse.scalars[:0]
	} else {
		keys = make([][]distribution.Scalar, n)
		scalarArena = make([]distribution.Scalar, 0, n*arity)
	}
	var doc, singleDocument []byte
	var documents [][]byte
	var indexEntries []vibejson.IndexEntry
	var entriesPtr *[]vibejson.IndexEntry
	if len(ins.Columns) == 0 {
		entriesPtr = writeIndexEntriesPool.Get()
		indexEntries = (*entriesPtr)[:0]
		defer func() {
			*entriesPtr = indexEntries
			writeIndexEntriesPool.Put(entriesPtr)
		}()
		if len(ins.Rows) > 1 {
			if reuse != nil {
				reuse.docs = slices.Grow(reuse.docs[:0], n)[:n]
				documents = reuse.docs
			} else {
				documents = make([][]byte, n)
			}
		}
	}
	for i, row := range ins.Rows {
		var (
			key []distribution.Scalar
			err error
		)
		if len(ins.Columns) == 0 {
			doc, err = writeOperandDocument(row.Values[0], args)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("row %d: %w", i, err)
			}
			if len(ins.Rows) == 1 {
				singleDocument = doc
			} else {
				documents[i] = doc
			}
			start := len(scalarArena)
			scalarArena, indexEntries, err = appendDocShardKeyWorkspace(scalarArena, doc, p.writeKeyPointers, indexEntries)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("row %d: %w", i, err)
			}
			key = scalarArena[start:len(scalarArena):len(scalarArena)]
		} else {
			start := len(scalarArena)
			deferredAutoKey := false
			for ordinal, colIdx := range p.writeKeyColumns {
				if colIdx < 0 || row.Values[colIdx].Kind == sqlast.OperandDefault {
					deferredAutoKey = true
					break
				}
				if row.Values[colIdx].Kind == sqlast.OperandExpression {
					return nil, nil, nil, errInsertKeyExpression
				}
				value := writeOperandValue(row.Values[colIdx], args)
				if value == nil {
					return nil, nil, nil, fmt.Errorf("row %d: %w", i, rowkey.NotNull(string(ins.Columns[colIdx].AppendPointer(nil)), true))
				}
				scalar, err := writeScalarFromValue(value)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("row %d: shard-key column ordinal %d: %w", i, ordinal, err)
				}
				scalarArena = append(scalarArena, scalar)
			}
			if !deferredAutoKey {
				key = scalarArena[start:len(scalarArena):len(scalarArena)]
			}
		}
		keys[i] = key
	}
	return keys, singleDocument, documents, nil
}

// writeOperandDocument returns the JSON document bytes an insert operand
// carries: the bound document parameter for a placeholder, or the operand's
// literal text for an inline literal.
func writeOperandDocument(op sqlast.Operand, args []any) ([]byte, error) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return nil, fmt.Errorf("parameter %d is out of range", op.Ordinal+1)
		}
		switch value := args[op.Ordinal].(type) {
		case vibejson.RawValue:
			if err := vibejson.Validate(value.Bytes()); err != nil {
				return nil, fmt.Errorf("document parameter is invalid JSON: %w", err)
			}
			return value.Bytes(), nil
		case []byte:
			if err := vibejson.Validate(value); err != nil {
				return nil, fmt.Errorf("document parameter is invalid JSON: %w", err)
			}
			return value, nil
		case *[]byte:
			if value == nil {
				return nil, errors.New("document parameter is not a JSON document")
			}
			if err := vibejson.Validate(*value); err != nil {
				return nil, fmt.Errorf("document parameter is invalid JSON: %w", err)
			}
			return *value, nil
		case string:
			document := byteview.Bytes(value)
			if err := vibejson.Validate(document); err != nil {
				return nil, fmt.Errorf("document parameter is invalid JSON: %w", err)
			}
			return document, nil
		case *string:
			if value == nil {
				return nil, errors.New("document parameter is not a JSON document")
			}
			document := byteview.Bytes(*value)
			if err := vibejson.Validate(document); err != nil {
				return nil, fmt.Errorf("document parameter is invalid JSON: %w", err)
			}
			return document, nil
		default:
			return nil, errors.New("document parameter is not a JSON document")
		}
	case sqlast.OperandString, sqlast.OperandJSON:
		document := byteview.Bytes(op.Text)
		if err := vibejson.Validate(document); err != nil {
			return nil, fmt.Errorf("document literal is invalid JSON: %w", err)
		}
		return document, nil
	default:
		return nil, fmt.Errorf("operand kind %d is not a JSON document", op.Kind)
	}
}

// writeOperandValue materializes one insert operand in the same byte-native
// vocabulary used by shardservice: unquoted strings are []byte and exact
// numbers/JSON literals are vibejson.RawValue.
func writeOperandValue(op sqlast.Operand, args []any) any {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return nil
		}
		return args[op.Ordinal]
	case sqlast.OperandString:
		return byteview.Bytes(op.Text)
	case sqlast.OperandNumber:
		return vibejson.RawValue{Src: byteview.Bytes(op.Text)}
	case sqlast.OperandJSON:
		return vibejson.RawValue{Src: byteview.Bytes(op.Text)}
	case sqlast.OperandBool:
		return op.Bool
	default:
		return nil
	}
}

// writeScalarFromValue converts a bound shard-key value to a placement scalar.
// It accepts the closed gateway parameter vocabulary — UTF-8 bytes and a
// vibejson exact number —
// and refuses every other value, so a non-scalar shard key never narrows or
// misroutes a write.
func writeScalarFromValue(value any) (distribution.Scalar, error) {
	switch v := value.(type) {
	case []byte:
		return distribution.NewString(byteview.String(v)), nil
	case *[]byte:
		if v == nil {
			return distribution.Scalar{}, errors.New("shard-key value is not a string or number")
		}
		return distribution.NewString(byteview.String(*v)), nil
	case string:
		return distribution.NewString(v), nil
	case *string:
		if v == nil {
			return distribution.Scalar{}, errors.New("shard-key value is not a string or number")
		}
		return distribution.NewString(*v), nil
	case query.Number:
		return distribution.NewNumber(string(v))
	case *query.Number:
		if v == nil {
			return distribution.Scalar{}, errors.New("shard-key value is not a string or number")
		}
		return distribution.NewNumber(string(*v))
	case vibejson.RawValue:
		number, ok := v.NumberBytes()
		if !ok {
			return distribution.Scalar{}, errors.New("shard-key value is not a JSON number")
		}
		return distribution.NewNumber(byteview.String(number))
	default:
		return distribution.Scalar{}, errors.New("shard-key value is not a string or number")
	}
}

// writeDocShardKey reads every shard-key pointer out of one JSON document,
// mirroring the driver's primary-key extraction: a missing, null, or
// non-scalar value is a routing error.
func writeDocShardKey(
	doc []byte,
	pointers []vibejson.CompiledPointer,
) ([]distribution.Scalar, error) {
	key, _, err := writeDocShardKeyWorkspace(doc, pointers, nil)
	return key, err
}

func writeDocShardKeyWorkspace(
	doc []byte,
	pointers []vibejson.CompiledPointer,
	entries []vibejson.IndexEntry,
) ([]distribution.Scalar, []vibejson.IndexEntry, error) {
	key := make([]distribution.Scalar, 0, len(pointers))
	return appendDocShardKeyWorkspace(key, doc, pointers, entries)
}

func appendDocShardKeyWorkspace(
	key []distribution.Scalar,
	doc []byte,
	pointers []vibejson.CompiledPointer,
	entries []vibejson.IndexEntry,
) ([]distribution.Scalar, []vibejson.IndexEntry, error) {
	needed, err := vibejson.RequiredIndexEntries(doc)
	if err != nil {
		return key, entries, fmt.Errorf("invalid JSON document: %w", err)
	}
	if cap(entries) < needed {
		entries = make([]vibejson.IndexEntry, needed)
	} else {
		entries = entries[:needed]
	}
	index, err := vibejson.BuildIndex(doc, entries)
	if err != nil {
		return key, entries, fmt.Errorf("invalid JSON document: %w", err)
	}
	root := index.Root()
	var scratch []byte
	for i, ptr := range pointers {
		node, found, err := root.PointerCompiled(ptr)
		if err != nil {
			return key, entries, fmt.Errorf("shard-key column %d: %w", i, err)
		}
		value := node.Raw()
		if !found || value.IsNull() {
			return key, entries, rowkey.NotNull(ptr.String(), found)
		}
		switch value.Kind() {
		case jsondoc.String:
			if text, ok := value.StringBytes(); ok {
				key = append(key, distribution.NewString(byteview.String(text)))
				break
			}
			if cap(scratch) < len(doc) {
				scratch = make([]byte, 0, len(doc))
			}
			start := len(scratch)
			scratch, ok, err := value.AppendText(scratch)
			if err != nil {
				return key, entries, fmt.Errorf("shard-key column %d has an invalid JSON string: %w", i, err)
			}
			if !ok {
				return key, entries, fmt.Errorf("shard-key column %d has an invalid JSON string", i)
			}
			key = append(key, distribution.NewString(byteview.String(scratch[start:])))
		case jsondoc.Number:
			number, ok := value.NumberText()
			if !ok {
				return key, entries, fmt.Errorf("shard-key column %d is not a valid JSON number", i)
			}
			scalar, err := distribution.NewNumber(number)
			if err != nil {
				return key, entries, fmt.Errorf("shard-key column %d: %w", i, err)
			}
			key = append(key, scalar)
		default:
			return key, entries, fmt.Errorf("shard-key column %d must be a JSON string or number", i)
		}
	}
	return key, entries, nil
}
