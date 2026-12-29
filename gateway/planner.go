package gateway

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"
)

// ErrTableNotPlaced reports a physical table with no distributed placement in
// the pinned catalog generation. The serving catalog is the cluster's only
// table namespace, so once a catalog refresh has not found it, such a table
// does not exist for SQL: the sentinel wraps sqldriver.ErrTableNotFound, which
// pgwire reports as PostgreSQL's undefined_table (42P01) on the cluster
// endpoint exactly as it does for the embedded engine.
var ErrTableNotPlaced = fmt.Errorf("gateway: table has no distributed placement: %w", sqldriver.ErrTableNotFound)

// ErrDistributedPlanUnsupported reports a SQL shape that cannot yet be merged
// correctly across more than one shard. The planner fails before dispatch; it
// never substitutes a plausible but semantically incomplete merge.
var ErrDistributedPlanUnsupported = errors.New("gateway: distributed query plan is unsupported")

// ErrPlanParameters reports a mismatch or invalid value while binding a
// compiled distributed plan.
var ErrPlanParameters = sqlStateError{code: "22023", msg: "gateway: invalid distributed plan parameters"}

// PlanError is a typed planner refusal. It wraps one of the planner sentinels
// above and carries a stable diagnostic without exposing parser internals.
type PlanError struct {
	Table  string
	Reason string
	cause  error
}

func (e *PlanError) Error() string {
	if e.Table != "" {
		return fmt.Sprintf("gateway: plan table %q: %s", e.Table, e.Reason)
	}
	return "gateway: plan: " + e.Reason
}

func (e *PlanError) Unwrap() error { return e.cause }

// PreparedPlan is one immutable compile-once distributed SQL plan pinned to a
// catalog generation. It owns the parser arena backing statement and routing,
// so it can be shared across concurrent binds until the generation is retired.
// The wire still carries SQL rather than this object; shards parse and plan
// independently.
type PreparedPlan struct {
	parser    sqlast.Parser
	statement sqlast.Statement

	generation      uint64
	table           string
	tables          []string
	distribution    distribution.DistributionName
	spec            distribution.DistributionSpec
	manifest        *distribution.Manifest
	constraints     *clusterdriver.ConstraintProgram
	statConstraints *clusterdriver.ConstraintProgram
	statPaths       []string
	groupPaths      []string
	groupLocal      bool
	order           []OrderKey
	limit           *sqlast.Operand
	offset          *sqlast.Operand
	aggregates      []sqlast.AggKind
	extremeOrders   []aggregateArg // per aggregate column; see distributedExtremeOrders
	groupKeys       []int
	aggHeaders      []string
	params          int
	paramTypes      []sqlast.SQLType // inferred per parameter; see bindArgs
	alwaysReason    string
	emptyReason     string
	multiReason     string

	// writeKeyPointers holds one compiled shard-key pointer per ordinal for a
	// whole-document insert or a whole-document UPDATE; it is nil for every
	// other shape.
	writeKeyPointers []vibejson.CompiledPointer
	// writeKeyColumns maps each shard-key ordinal to the named top-level insert
	// column index that supplies it; it is set only for a flat single-document
	// INSERT.
	writeKeyColumns []int
	// missingKeyColumn is the key column a flat INSERT neither names nor
	// has a default for. Every row it stores would have a NULL key.
	missingKeyColumn string
	// writeGlobalIndexes contains every maintained global-index incarnation:
	// Building, CatchingUp, Ready, and Draining. Local indexes add no
	// prepared-plan footprint.
	writeGlobalIndexes []preparedGlobalIndex
	// writeInsertConflict is true for INSERT ... ON CONFLICT DO NOTHING/UPDATE
	// statements whose global-index mutations must be derived branch-aware via
	// base-shard image capture rather than unconditional INSERT puts.
	writeInsertConflict bool
	writeNeedsTriggers  bool
	// readGlobalIndexes contains finite-domain routing programs for READY global
	// indexes on the driving table. Bind selects at most one complete key domain;
	// the ordinary base-shard route remains preferred when it is already a point.
	readGlobalIndexes []preparedGlobalIndexRead
	// fts holds the compile-once distributed full-text plan when this SELECT
	// uses ==> with SCORE() and qualifies for two-phase global-BM25 execution.
	fts *preparedFTSPlan
	// fullText reports a ==> predicate anywhere in the SELECT. A full-text
	// predicate parses against the shard's tin index, so such a read never
	// takes the snapshot-less native point tier.
	fullText bool
	// limitOffset holds the compile-once multi-shard LIMIT+OFFSET rewrite when
	// a non-aggregate SELECT carries OFFSET and qualifies for top-N pushdown.
	limitOffset *preparedLimitOffsetPlan
	// avg holds the compile-once lowering from AVG(x) to shard-local
	// (SUM(x), COUNT(x)) partial aggregates plus gateway finalization.
	avg *preparedAVGPlan
	// preparedDirectUpdateExactPK is true when this compiled write plan is an
	// exact primary-key equality UPDATE (no RETURNING, ORDER BY, or LIMIT) on a
	// replicated table in this catalog generation.
	preparedDirectUpdateExactPK bool
	// directMutationDisallowedInsert is true for INSERT ... SELECT or
	// INSERT ... ON CONFLICT ... RETURNING, which are excluded from the blind
	// single-target direct lane.
	directMutationDisallowedInsert bool
}

type preparedGlobalIndexRead struct {
	program     GlobalIndexProgram
	constraints *clusterdriver.ConstraintProgram
}

type boundGlobalIndexRead struct {
	program     GlobalIndexProgram
	constraints distribution.BoundConstraints
}

// BoundPlan is the immutable execution-specific result of binding typed
// parameters to a PreparedPlan. Its canonical ordinal domains and merge
// instructions stay private so callers cannot mutate a cached plan's shared
// ORDER BY metadata.
type BoundPlan struct {
	generation      uint64
	table           string
	tables          []string
	distribution    distribution.DistributionName
	constraints     distribution.BoundConstraints
	statConstraints distribution.BoundConstraints
	statPaths       []string
	groupPaths      []string
	groupLocal      bool
	order           []OrderKey
	limit           int
	offset          int
	hasLimit        bool
	aggregates      []sqlast.AggKind
	extremeOrders   []aggregateArg
	groupKeys       []int
	aggHeaders      []string
	globalIndex     *boundGlobalIndexRead
	globalEmpty     bool
	fts             *boundFTSPlan
	fullText        bool
	limitOffset     *preparedLimitOffsetPlan
	avg             *preparedAVGPlan

	spec         distribution.DistributionSpec
	manifest     *distribution.Manifest
	alwaysReason string
	emptyReason  string
	multiReason  string
}

// The plan cache is deliberately per immutable catalog generation: a hit can
// never observe placement or manifest metadata from another generation. It is
// lazy and direct-mapped, so an unused catalog pays zero cache storage and a
// busy one retains a hard-bounded 8 KiB pointer directory rather than a map
// whose cardinality follows attacker-controlled SQL text. A randomized hash
// makes deliberate collision sets impractical; exact string comparison keeps
// collisions semantically harmless.
const preparedPlanCacheSlots = 1024

// maxCachedSQLBytes bounds both cloned cache keys and parser arenas retained by
// adversarial unique statements. Larger statements still compile and execute;
// they simply do not become generation-lifetime cache residents.
const maxCachedSQLBytes = 4 << 10

type preparedPlanCache struct {
	entries [preparedPlanCacheSlots]atomic.Pointer[cachedPreparedPlan]
}

type cachedPreparedPlan struct {
	hash uint64
	sql  string
	plan *PreparedPlan
}

func (s *Snapshot) cachedPreparedPlan(sqlText string) (*PreparedPlan, uint64) {
	hash := maphash.String(s.planSeed, sqlText)
	cache := s.planCache.Load()
	if cache == nil {
		return nil, hash
	}
	entry := cache.entries[hash&(preparedPlanCacheSlots-1)].Load()
	if entry != nil && entry.hash == hash && entry.sql == sqlText {
		return entry.plan, hash
	}
	return nil, hash
}

// sqlText must be the bounded owned source passed to this plan's parser. Share
// that same allocation with the cache key rather than cloning a second copy.
func (s *Snapshot) cachePreparedPlan(sqlText string, hash uint64, plan *PreparedPlan) *PreparedPlan {
	cache := s.planCache.Load()
	if cache == nil {
		candidate := new(preparedPlanCache)
		if s.planCache.CompareAndSwap(nil, candidate) {
			cache = candidate
		} else {
			cache = s.planCache.Load()
		}
	}
	slot := &cache.entries[hash&(preparedPlanCacheSlots-1)]
	if current := slot.Load(); current != nil && current.hash == hash && current.sql == sqlText {
		return current.plan
	}
	entry := &cachedPreparedPlan{hash: hash, sql: sqlText, plan: plan}
	slot.Store(entry)
	return plan
}

// Prepare compiles SQL against this immutable catalog generation. The planner
// accepts a physical driving table, proves shard-key colocation for supported
// joins, and records route-dependent semantic gates checked after binding.
func (s *Snapshot) Prepare(ctx context.Context, sqlText string) (*PreparedPlan, error) {
	if s == nil {
		return nil, ErrNoCatalog
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	cacheable := len(sqlText) <= maxCachedSQLBytes
	var hash uint64
	if cacheable {
		var cached *PreparedPlan
		cached, hash = s.cachedPreparedPlan(sqlText)
		if cached != nil {
			return cached, nil
		}
		// Ingress SQL may alias a much larger Scanner buffer or escape arena.
		// The parser retains its source as well as AST spans, so detach once on
		// a cacheable miss, before parsing. Cache hits remain allocation-free.
		sqlText = strings.Clone(sqlText)
	}
	plan := &PreparedPlan{generation: s.Generation()}
	if ctx != nil {
		plan.parser.SetCancellationCheck(ctx.Err)
	}
	err := s.parseSQL(ctx, &plan.parser, &plan.statement, sqlText)
	// PreparedPlan owns parser-backed AST storage for its lifetime, but it must
	// not retain a request context after parsing or call it during concurrent
	// binds and cache hits.
	plan.parser.SetCancellationCheck(nil)
	if err != nil {
		return nil, err
	}
	plan.paramTypes = parameterColumnTypes(plan.statement.Params(), nil)
	if err := (gatewayColumnResolver{snapshot: s}).bindTypes(ctx, &plan.statement, plan.paramTypes); err != nil {
		return nil, err
	}
	plan.paramTypes = inferredParameterTypes(plan.paramTypes)
	cacheable = cacheable && !plan.statement.ClockBound
	if plan.statement.Kind != sqlast.KindSelect || plan.statement.Select == nil {
		// A mutating statement is planned for the distributed write path: it is
		// admitted only when its shape is provably single-shard, refused before
		// any dispatch otherwise.
		if err := s.prepareWrite(plan, sqlText); err != nil {
			return nil, err
		}
		plan.preparedDirectUpdateExactPK = s.computePreparedDirectUpdateExactPK(&plan.statement)
		plan.directMutationDisallowedInsert = plan.statement.Kind == sqlast.KindInsert &&
			plan.statement.Insert != nil &&
			(plan.statement.Insert.Source != nil ||
				(plan.statement.Insert.Returning != nil && plan.statement.Insert.HasConflictAction()))
		if cacheable {
			return s.cachePreparedPlan(sqlText, hash, plan), nil
		}
		return plan, nil
	}
	selectStmt := plan.statement.Select
	plan.params = plan.statement.Params()
	if err := s.validatePlanPhysicalTables(selectStmt); err != nil {
		return nil, err
	}
	if err := sqldriver.ValidateSQLPathComparisonDomains(sqlText, selectStmt, s.declaredSQLPathDomain); err != nil {
		return nil, err
	}
	if len(selectStmt.From) == 0 || selectStmt.From[0].Kind != sqlast.RelationTable {
		// Relations without a physical driving table execute at the coordinator.
		return plan, nil
	}
	plan.table = selectStmt.From[0].Name
	plan.tables = append(plan.tables, plan.table)
	placement, spec, manifest, ok := s.plannerTableFor(plan.table)
	if !ok {
		return nil, &PlanError{
			Table: plan.table, Reason: "no placement in pinned catalog generation",
			cause: ErrTableNotPlaced,
		}
	}
	plan.distribution = placement.Distribution
	plan.spec = spec
	plan.manifest = manifest
	plan.params = plan.statement.Params()
	plan.constraints = clusterdriver.CompileConstraintProgram(placement.Columns, selectStmt.Where)
	if stats, ok := s.Statistics(plan.table); ok {
		plan.statPaths = appendStatisticsPredicatePaths(nil, stats.AppendColumnPaths(nil), selectStmt.Where)
		if len(plan.statPaths) != 0 {
			plan.statConstraints = clusterdriver.CompileConstraintProgram(plan.statPaths, selectStmt.Where)
		}
	}
	// Group statistics are valid only for base-table keys, before any join
	// can change their domain or introduce NULL-extended values.
	if len(selectStmt.From) == 1 {
		for _, path := range selectStmt.GroupBy {
			if path == nil || path.Source != 0 || path.MergedUsing != 0 {
				plan.groupPaths = nil
				break
			}
			plan.groupPaths = append(plan.groupPaths, string(path.AppendPointer(nil)))
		}
	}
	if len(plan.groupPaths) != 0 {
		plan.groupLocal = true
		for _, path := range placement.Columns {
			if !slices.Contains(plan.groupPaths, path) {
				plan.groupLocal = false
				break
			}
		}
	}
	if err := s.prepareGlobalIndexReads(plan, selectStmt.Where); err != nil {
		return nil, err
	}
	placements := make([]distribution.TablePlacement, len(selectStmt.From))
	placements[0] = placement

	for i := 1; i < len(selectStmt.From); i++ {
		relation := selectStmt.From[i]
		if relation.Kind != sqlast.RelationTable {
			plan.alwaysReason = firstPlanReason(plan.alwaysReason,
				"derived and CTE joins require a distributed relation plan")
			continue
		}
		joined, _, _, ok := s.plannerTableFor(relation.Name)
		if !ok {
			return nil, &PlanError{
				Table: relation.Name, Reason: "joined table has no placement",
				cause: ErrTableNotPlaced,
			}
		}
		if joined.Distribution != plan.distribution ||
			(placement.AffinityGroup != "" || joined.AffinityGroup != "") && joined.AffinityGroup != placement.AffinityGroup {
			plan.alwaysReason = "join requires coordinator relation evaluation"
			continue
		}
		plan.tables = append(plan.tables, relation.Name)
		placements[i] = joined
		if relation.Join != sqlast.JoinInner && relation.Join != sqlast.JoinLeft {
			plan.alwaysReason = firstPlanReason(plan.alwaysReason,
				"RIGHT, FULL, and CROSS joins require an all-shard relation plan")
			continue
		}
		if !joinProvesColocation(relation.On, i, placements) {
			plan.alwaysReason = firstPlanReason(plan.alwaysReason,
				"join does not equate every colocated shard-key ordinal")
		}
	}

	plan.fullText = selectUsesFullText(selectStmt)
	if ftsPlan, ftsOrder, ftsOK := planDistributedFTS(selectStmt, sqlText); ftsOK {
		plan.fts = ftsPlan
		plan.order = ftsOrder
	} else {
		plan.order, plan.multiReason = planOrder(selectStmt, plan.multiReason)
	}
	plan.aggregates, plan.groupKeys, plan.aggHeaders, plan.avg, plan.multiReason =
		planDistributedAggregates(selectStmt, sqlText, plan.multiReason)
	plan.extremeOrders = distributedExtremeOrders(selectStmt, len(plan.aggregates))
	plan.limit = selectStmt.Limit
	plan.offset = selectStmt.Offset
	if selectStmt.Offset != nil && len(plan.aggregates) == 0 && len(plan.groupKeys) == 0 && plan.fts == nil {
		if loPlan, ok := planDistributedLimitOffset(selectStmt, sqlText); ok {
			plan.limitOffset = loPlan
		}
	}
	plan.alwaysReason = allRouteSemanticBoundary(selectStmt, plan.alwaysReason)
	plan.multiReason = multiShardSemanticBoundary(
		selectStmt, plan.multiReason, len(plan.aggregates) != 0, len(plan.groupKeys) != 0,
		plan.fts != nil, plan.limitOffset != nil,
	)
	plan.emptyReason = emptyRouteSemanticBoundary(selectStmt, len(plan.aggregates) != 0,
		len(plan.groupKeys) != 0, plan.multiReason)
	if cacheable {
		return s.cachePreparedPlan(sqlText, hash, plan), nil
	}
	return plan, nil
}

// Bind applies params to a prepared plan without reparsing SQL or looking up
// metadata. args use the gateway's closed runtime scalar vocabulary. Exact
// wire numbers arrive as vibejson.RawValue. A string bound to a parameter of
// another type is replaced in args by its typed value.
func (p *PreparedPlan) Bind(args []any) (*BoundPlan, error) {
	bound := &BoundPlan{}
	if err := p.BindInto(args, bound); err != nil {
		return nil, err
	}
	return bound, nil
}

type planBindScratch struct {
	indexedWrite    *BoundWritePlan
	constraints     clusterdriver.ConstraintBindScratch
	statConstraints clusterdriver.ConstraintBindScratch
	globalIndex     clusterdriver.ConstraintBindScratch
}

func (s *planBindScratch) resetForPool() bool {
	s.constraints.Reset()
	s.statConstraints.Reset()
	s.globalIndex.Reset()
	if s.indexedWrite != nil {
		s.indexedWrite.resetWrite()
	}
	return true
}

var planBindScratchPool = memlife.NewPool(nil, (*planBindScratch).resetForPool)

func (p *PreparedPlan) BindInto(args []any, dst *BoundPlan) error {
	return p.bindIntoWithScratch(args, dst, nil)
}

func (p *PreparedPlan) bindIntoWithScratch(args []any, dst *BoundPlan, scratch *planBindScratch) error {
	if p == nil || p.constraints == nil || p.manifest == nil || dst == nil {
		return &PlanError{Reason: "incomplete prepared plan", cause: ErrDistributedPlanUnsupported}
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
	var (
		constraints distribution.BoundConstraints
		err         error
	)
	if scratch != nil {
		constraints, err = p.constraints.BindInto(&scratch.constraints, args)
	} else {
		constraints, err = p.constraints.Bind(args)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrPlanParameters, err)
	}
	var statConstraints distribution.BoundConstraints
	if p.statConstraints != nil {
		if scratch != nil {
			statConstraints, err = p.statConstraints.BindInto(&scratch.statConstraints, args)
		} else {
			statConstraints, err = p.statConstraints.Bind(args)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPlanParameters, err)
		}
	}
	limit, err := bindPlanLimit(p.limit, args)
	if err != nil {
		return err
	}
	offset, err := bindPlanOperand(p.offset, args, "OFFSET")
	if err != nil {
		return err
	}
	var globalIndex *boundGlobalIndexRead
	var globalEmpty bool
	if !boundConstraintsSinglePoint(constraints, p.spec.Arity) {
		var giScratch *clusterdriver.ConstraintBindScratch
		if scratch != nil && len(p.readGlobalIndexes) == 1 {
			giScratch = &scratch.globalIndex
		}
		globalIndex, globalEmpty, err = p.bindGlobalIndexReadWithScratch(args, giScratch)
		if err != nil {
			return err
		}
	}
	var boundFTS *boundFTSPlan
	if p.fts != nil {
		boundFTS, err = p.fts.bind(args)
		if err != nil {
			return err
		}
	}
	*dst = BoundPlan{
		generation: p.generation, table: p.table,
		tables:          p.tables,
		statConstraints: statConstraints, statPaths: p.statPaths, groupPaths: p.groupPaths, groupLocal: p.groupLocal,
		distribution: p.distribution, constraints: constraints,
		order: p.order, limit: limit, offset: offset, hasLimit: p.limit != nil,
		aggregates: p.aggregates, extremeOrders: p.extremeOrders, groupKeys: p.groupKeys,
		aggHeaders:  p.aggHeaders,
		globalIndex: globalIndex, globalEmpty: globalEmpty,
		fts:         boundFTS,
		fullText:    p.fullText,
		limitOffset: p.limitOffset,
		avg:         p.avg,
		spec:        p.spec, manifest: p.manifest,
		alwaysReason: p.alwaysReason, emptyReason: p.emptyReason, multiReason: p.multiReason,
	}
	return nil
}

// bindArgs checks args and reads each string bound to a typed parameter as
// that type's input function does, in place, so it routes by the value the
// shards compare.
func (p *PreparedPlan) bindArgs(args []any) error {
	if err := validateGatewayBindArgs(args); err != nil {
		return err
	}
	return sqldriver.CoerceParameters(args, p.paramTypes, time.Now())
}

func validateGatewayBindArgs(args []any) error {
	for ordinal, value := range args {
		switch value.(type) {
		case nil, bool, string, *string, []byte, *[]byte, vibejson.RawValue,
			query.Number, *query.Number,
			int, int8, int16, int32, int64,
			uint, uint8, uint16, uint32, uint64,
			float32, float64:
			continue
		default:
			return fmt.Errorf(
				"%w: parameter %d has unsupported gateway type %T",
				ErrPlanParameters, ordinal+1, value,
			)
		}
	}
	return nil
}

func boundConstraintsSinglePoint(
	constraints distribution.BoundConstraints,
	arity int,
) bool {
	if len(constraints) != arity {
		return false
	}
	for i := range constraints {
		domain := constraints[i]
		if domain.Kind != distribution.DomainFinite || len(domain.Values) != 1 {
			return false
		}
	}
	return true
}

func (s *Snapshot) prepareGlobalIndexReads(
	plan *PreparedPlan,
	where *sqlast.Expr,
) error {
	indexes := s.Indexes(plan.table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		metadata, _ := indexes.At(ordinal)
		if !metadata.Global() || !metadata.Ready() {
			continue
		}
		program, err := s.CompileGlobalIndex(plan.table, metadata.Name)
		if err != nil {
			return err
		}
		paths := metadata.Paths[:metadata.PathCount]
		plan.readGlobalIndexes = append(plan.readGlobalIndexes, preparedGlobalIndexRead{
			program: program, constraints: clusterdriver.CompileConstraintProgram(paths, where),
		})
	}
	return nil
}

func (p *PreparedPlan) bindGlobalIndexReadWithScratch(
	args []any,
	scratch *clusterdriver.ConstraintBindScratch,
) (*boundGlobalIndexRead, bool, error) {
	var best *boundGlobalIndexRead
	bestCost := math.MaxFloat64
	for i := range p.readGlobalIndexes {
		candidate := &p.readGlobalIndexes[i]
		var (
			constraints distribution.BoundConstraints
			err         error
		)
		if scratch != nil {
			constraints, err = candidate.constraints.BindInto(scratch, args)
		} else {
			constraints, err = candidate.constraints.Bind(args)
		}
		if err != nil {
			return nil, false, fmt.Errorf("%w: %w", ErrPlanParameters, err)
		}
		if len(constraints) == 0 || len(constraints) > 4 {
			continue
		}
		complete := true
		for _, domain := range constraints {
			if domain.Kind == distribution.DomainEmpty {
				return nil, true, nil
			}
			if domain.Kind != distribution.DomainFinite || len(domain.Values) == 0 {
				complete = false
			}
		}
		if !complete {
			continue
		}
		cost := globalIndexAccessCost(candidate.program, constraints)
		if best == nil || cost < bestCost {
			best = &boundGlobalIndexRead{program: candidate.program, constraints: constraints}
			bestCost = cost
		}
	}
	return best, false, nil
}

// ValidateRoute refuses a cross-shard route whose result semantics the current
// merge layer cannot prove. Single-shard execution needs no distributed merge
// and retains the full local SQL surface.
