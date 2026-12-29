package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// The prepared-statement front end: a parsed [sqlast.SelectStmt] lowered onto
// the same compiled plan the programmatic builder produces.
//
// The layer exists because a database/sql driver needs three things the plan
// alone does not carry. It needs output names, which belong to the result
// schema rather than to the plan (an AS alias renames a column without changing
// a byte of execution). It needs placeholder binding, which means a statement's
// literals are not known until execution and the plan must be rebuilt per bind.
// And it needs the two clauses the executor has no node for — HAVING and
// OFFSET — applied somewhere, because the parser accepts both and silently
// dropping either returns wrong rows.
//
// Rebuilding the plan per bind is the reason a Statement owns an internal
// compiler rather than borrowing one. Its arenas are refilled by a warmed
// compile instead of reallocated, so the steady state of "bind, execute, bind,
// execute" allocates nothing; but a Query it produced is invalidated by its
// next compile, so two statements sharing one compiler would invalidate each
// other's plan the moment both were prepared. One compiler per Statement makes
// the lifetime rule "a Statement's plan is valid until that Statement's next
// bind", which is a rule a caller can actually hold to.

// A Statement is a prepared SQL statement: the parsed tree, the compiled plan
// it lowers to, and the output schema the plan does not carry.
//
// It is single-consumer and not safe for concurrent use, for the same reason
// its internal compiler and [Exec] are: it holds the storage that makes a warmed
// bind-and-execute allocation-free, and two goroutines binding one Statement
// would interleave writes into a single plan. A pool of connections gives each
// connection its own Statement.
//
// A Statement with neither a '?' placeholder nor a subquery compiles exactly
// once, at [PrepareStatement], and every later execution reuses that plan.
// Placeholders and subqueries re-lower on each execution because their values
// may change; after one warm-up that work is free of heap allocation.
type Statement struct {
	// text is the statement source, retained only so an error raised during a
	// later bind can quote what the author wrote.
	text string
	// tree is the parsed statement. It is owned outright — sqlast.Parse copies
	// every identifier, key, and literal out of the source — so the specs and
	// literal spellings lowering hands to the compiler may borrow it directly
	// instead of being interned a second time.
	tree *sqlast.SelectStmt

	// names are the output column names, one per SQL result column, in SELECT
	// order. They are computed once here rather than read back from the plan's
	// headers because an AS alias is a property of the statement and the plan
	// may carry hidden columns HAVING needs; see outputs.
	names []string
	// outputs is the number of SQL result columns. The plan may hold more: a
	// HAVING that tests a GROUP BY key the SELECT list does not project needs
	// that key materialized, and appending a hidden column for it is cheaper
	// and simpler than a second grouping pass. Everything past outputs is
	// invisible to the caller.
	outputs int

	// params is the placeholder count, the value a driver validates its
	// argument count against before it does anything else.
	params int
	// paramBase is this statement's first placeholder in the owning top-level
	// statement. Nested prepared statements keep their local parameter count
	// while this immutable offset lets metadata be projected back without
	// copying a statement-wide type vector into every child.
	paramBase int
	// pagePlan is this statement prepared for joining one page of each input
	// at a time, kept between executions. See pageJoin.
	pagePlan *Statement
	// paramTypes is a prepare-time flattened view of inferred SQL input domains.
	// It stays nil for the ordinary schemaless path and makes every public
	// metadata lookup one bounded slice access regardless of nesting depth.
	paramTypes []ParameterType
	// paramTypePositions stores the first authored byte position plus one for
	// each inferred typed parameter. It is allocated only beside paramTypes and
	// lets protocol adapters attribute repeated-number conflicts precisely.
	paramTypePositions []int
	// paramTypeTargetDefaults distinguishes PostgreSQL's final target-list
	// UNKNOWN-to-TEXT coercion from a contextual type constraint. It is allocated
	// only when that cold prepare-time rule fires, so the ordinary schemaless path
	// retains no storage or execution cost. Protocol adapters use the provenance
	// when several '?' occurrences map back to one numbered wire parameter.
	paramTypeTargetDefaults []bool
	// parameterTypeHints is borrowed only while the prepared tree is being
	// analyzed. Protocol adapters use it to make client-declared PostgreSQL
	// parameter types participate in common-type selection rather than checking
	// them after unknown outputs have already been finalized. It is nil on the
	// ordinary path and cleared before preparation returns.
	parameterTypeHints []ParameterType
	// preserveDocumentUnknown is a prepare-only INSERT-source context. Whole JSON
	// document lineage is marked after the relation graph exists, so nested
	// derived/CTE/set preparation must not finalize its unknown placeholders to
	// SQL text before that mark can reach them. It is false for ordinary SQL and
	// cleared before preparation returns.
	preserveDocumentUnknown bool
	tableColumns            *tableBatchColumnIndex
	usesTableBatches        bool
	requiresCatalog         bool
	drivingPredicate        *sqlast.Expr
	// correlation is immutable, cold metadata installed only on a LATERAL child.
	// Live slot values belong to the child Exec.Workspace, never to Statement.
	correlation    *statementCorrelationPlan
	extAgg         *statementExtAgg
	distinctOn     *statementDistinctOn
	tablePlan      *tableBatchPlan
	sotaPlan       *SOTAStatementPlan
	columns        *colPlan           // nil when the statement needs the row executor
	columnTree     *sqlast.SelectStmt // what columns compile from, or nil
	directPoint    directPointProgram
	hasDirectPoint bool

	// c and q are this statement's own compiler and the Query it compiles
	// into. They are values rather than pointers so a Statement is one
	// allocation; see the compiler's own note on why it hands back pointers it
	// merely holds rather than addresses of its own fields.
	c compiler
	q Query

	// specBuf and specs memoize each path's rendered engine spec. A path's
	// spelling cannot change between binds, so rendering it once at prepare
	// and handing the same string to every later lowering removes the one
	// allocation a per-bind render would otherwise cost. Views into specBuf
	// stay valid when it grows, because append only ever writes past the end
	// of every view already taken.
	specBuf []byte
	specs   []pathSpec

	// joinFilter marks that lowering is currently building a join clause's own
	// filter, where a path is spelled relative to the joined table rather
	// than qualified by its alias. It is a mode flag rather than a parameter
	// threaded through every leaf because the alternative is one more argument
	// on eight functions to carry a fact that is constant for a whole subtree.
	joinFilter bool

	// stack is the operand stack the predicate lowering builds n-ary And and
	// Or nodes on. It needs stack discipline because the lowering recurses
	// through both, exactly like the parser's own kid stack: one flat buffer
	// would let an inner conjunction overwrite the outer disjunction's
	// operands.
	stack []Predicate

	// having is the compiled post-reduction filter, empty when the statement
	// has no HAVING.
	having havingProgram

	// offset and limit are resolved per bind, because either may be a
	// placeholder. hasLimit distinguishes "LIMIT 0", which selects no rows,
	// from "no LIMIT".
	offset   int
	limit    int
	hasLimit bool

	// driverLimit records that LIMIT could not be pushed into the plan and the
	// cursor must apply it. That happens whenever rows are dropped after
	// execution — a HAVING filter — because a plan-side limit would cut the
	// result before the filter had a chance to reject anything.
	driverLimit bool

	// subqueryLimit is an internal semantic cap: EXISTS needs at most one row,
	// and a scalar subquery needs at most two to distinguish its valid
	// cardinalities from an error. It is zero for every top-level statement.
	subqueryLimit uint8

	// cached marks that q holds a plan every execution may reuse, and lowerErr
	// the failure that prevented one. Only a statement with neither
	// placeholders nor subqueries can cache: its literals are fixed, so the
	// plan lowered at prepare is the plan every execution wants.
	cached   bool
	lowerErr error

	// args is the argument vector the last bind used, retained only so a
	// prepare-time validation pass has somewhere to put its placeholder
	// stand-ins without allocating.
	args              []any
	prepareMode       bool
	swapLegacyJoin    bool
	provenJoinDomains bool

	// nested is allocated only for a statement that actually contains a
	// subquery. Keeping one pointer here instead of three slice words makes
	// ordinary prepared statements pay the smallest representable space cost.
	nested *nestedStatements
}

// ParameterType is an analysis-time SQL input domain for one placeholder.
// Its zero value is intentionally unspecified: most VibeDB parameters remain
// schemaless, and only contexts which PostgreSQL itself uses for type
// resolution opt into an exact domain.
type ParameterType uint8

const (
	ParameterTypeUnspecified ParameterType = iota
	ParameterTypeBool
	ParameterTypeText
	ParameterTypeVarchar
	ParameterTypeName
	ParameterTypeBPChar
	ParameterTypeInt2
	ParameterTypeInt4
	ParameterTypeInt8
	// ParameterTypeOther is a concrete client-declared PostgreSQL domain which
	// this bounded analyzer cannot otherwise model. It is not unknown: operator
	// resolution must reject it when a BOOL/TEXT context requires a different
	// category instead of silently inferring through it.
	ParameterTypeOther
	ParameterTypeInvalid
)

// SQLType is the static SQL type a declared placeholder contributes to
// operator resolution.
func (t ParameterType) SQLType() sqlast.SQLType {
	switch t {
	case ParameterTypeBool:
		return sqlast.SQLTypeBool
	case ParameterTypeText, ParameterTypeVarchar, ParameterTypeName, ParameterTypeBPChar:
		return sqlast.SQLTypeText
	case ParameterTypeInt2:
		return sqlast.SQLTypeInt2
	case ParameterTypeInt4:
		return sqlast.SQLTypeInt4
	case ParameterTypeInt8:
		return sqlast.SQLTypeInt8
	default:
		return sqlast.SQLTypeUnknown
	}
}

func (t ParameterType) String() string {
	switch t {
	case ParameterTypeUnspecified:
		return "unspecified"
	case ParameterTypeBool:
		return "boolean"
	case ParameterTypeText:
		return "text"
	case ParameterTypeVarchar:
		return "character varying"
	case ParameterTypeName:
		return "name"
	case ParameterTypeBPChar:
		return "character"
	case ParameterTypeInt2:
		return "smallint"
	case ParameterTypeInt4:
		return "integer"
	case ParameterTypeInt8:
		return "bigint"
	case ParameterTypeOther:
		return "other"
	default:
		return "invalid"
	}
}

type nestedStatements struct {
	// frame is inline with the already-cold nested state so recursive relation
	// execution never makes RunInto's stack frame escape. Ordinary statements
	// keep nested nil and use the direct path below.
	frame        statementFrame
	subqueries   []statementSubquery
	derived      *statementDerived
	relationJoin *statementRelationJoin
	tableBatch   *singleTableBatch
	window       *statementWindow
	set          *statementSetSQL
	scalar       *statementScalar
	ctes         *statementCTEs
	cte          *statementCTEReference
	// decorrelated holds proof-backed predicate subqueries. The name preserves
	// the established single-key EXISTS cache/plan contract; entries may now
	// also lower to grouped marks.
	decorrelated []statementDecorrelatedExists
	ownsCTEs     bool
	driving      string
	outerParams  []outerParamBinding
}

// outerParamBinding maps a correlation binding inherited from an enclosing
// query level to the parameter index holding its value in this Statement's args.
type outerParamBinding struct {
	depth    int
	source   int
	segments []sqlast.Segment
	argIdx   int
}

const statementRootIntermediateResource = "query source result"

type subqueryUse uint8

const (
	subqueryIn subqueryUse = iota
	subqueryExists
	subqueryScalarUse
)

type statementSubquery struct {
	tree       *sqlast.SelectStmt
	stmt       *Statement
	exec       Exec
	use        subqueryUse
	preview    bool
	allowJSONB bool
	values     []any
	slots      []subqueryScalar
	hasNull    bool
	exists     bool
	// resultBytes and activeBytes are the two reservations that can coexist
	// while a child Result is copied into owned predicate values. resultBytes
	// is released as soon as the copy completes; activeBytes stays charged
	// until the outer plan has finished using those values.
	resultBytes int64
	activeBytes int64
}

type subqueryScalar struct {
	b   bool
	i   int64
	s   string
	n   Number
	buf []byte
}

// A pathSpec memoizes one parsed path's rendered engine spelling in one of the
// two namespaces a joined path has: qualified by its alias for the query's own
// clauses, and bare for the join clause's own filter, which is compiled against
// the joined table alone.
type pathSpec struct {
	path  *sqlast.PathExpr
	local bool
	text  string
}

// PrepareStatement parses one SQL statement and lowers it to a compiled plan.
//
// It reports every error it can before any row is read: a syntax error from the
// parser (a *[sqlast.ParseError] carrying a line, column, and byte offset), a
// construct this engine has no operator for, and every plan rule the compiler
// enforces. A statement holding placeholders is lowered here against neutral
// stand-in arguments purely so those failures surface at prepare rather than at
// the first execution; the stand-ins are discarded and the first real bind
// re-lowers.
//
// The returned Statement owns everything it holds and carries no borrowed
// lifetime. It is single-consumer; see [Statement].
func PrepareStatement(src string) (*Statement, error) {
	tree, err := sqlast.Parse(src)
	if err != nil {
		return nil, err
	}
	return PrepareParsedStatement(src, tree)
}

// PrepareParsedStatement lowers an already-parsed SELECT without parsing its
// source a second time.
//
// src is retained only for diagnostics. tree must be a complete, validated
// tree returned by the sql package and must not be mutated while the returned
// Statement is live. The Statement retains tree but does not alter it. If tree
// came from a reusable [sqlast.Parser], that Parser must not parse again or be
// released until this Statement is released: parsing rewinds the arena that
// owns tree. Several Statements may share a genuinely immutable tree, but each
// Statement remains single-consumer because its compiler storage is mutable.
//
// This is the entry point for adapters that must inspect the AST before
// lowering—for example, a database/sql driver enforcing catalog-specific
// surface rules. Parse once, validate once, and pass that same immutable tree
// here.
func PrepareParsedStatement(
	src string,
	tree *sqlast.SelectStmt,
) (*Statement, error) {
	return PrepareParsedStatementWithParameterTypes(src, tree, nil)
}

// PrepareParsedStatementWithParameterTypes lowers an already-parsed SELECT
// while treating each non-unspecified entry as an analysis-time input type for
// the corresponding placeholder. The slice is borrowed only for the duration
// of this call. Supplying nil is exactly equivalent to PrepareParsedStatement
// and preserves the ordinary allocation profile.
func PrepareParsedStatementWithParameterTypes(
	src string,
	tree *sqlast.SelectStmt,
	parameterTypes []ParameterType,
) (*Statement, error) {
	if err := checkParameterTypes(tree, parameterTypes); err != nil {
		return nil, err
	}
	s, err := prepareTreeWithParameterTypes(src, tree, parameterTypes)
	if err != nil {
		return nil, err
	}
	s.planColumns(tree)
	return s, nil
}

// planColumns lets s run over stored columns if tree allows it, which the first
// execution over them finds out.
func (s *Statement) planColumns(tree *sqlast.SelectStmt) { s.columnTree = tree }

func checkParameterTypes(tree *sqlast.SelectStmt, parameterTypes []ParameterType) error {
	if tree == nil {
		return fmt.Errorf("query: PrepareParsedStatement was given a nil SELECT")
	}
	if len(parameterTypes) > tree.Params {
		return fmt.Errorf(
			"query: %d parameter type hints exceed %d placeholders: %w",
			len(parameterTypes), tree.Params, ErrParameterType,
		)
	}
	for _, parameterType := range parameterTypes {
		if parameterType >= ParameterTypeInvalid {
			return fmt.Errorf(
				"query: invalid parameter type hint %d: %w",
				parameterType, ErrParameterType,
			)
		}
	}
	return nil
}

// prepareTree lowers an already-parsed SELECT.
//
// It exists so a DML statement's row selection can be the SELECT front end
// rather than a copy of it: sqlast hands an UPDATE or a DELETE back with a real
// SelectStmt describing which documents it acts on, and this turns that tree
// into the same Statement PrepareStatement would have produced from the
// equivalent SELECT text. See sqldml.go.
func prepareTree(src string, tree *sqlast.SelectStmt) (*Statement, error) {
	return prepareTreeWithParameterTypes(src, tree, nil)
}

func prepareTreeWithParameterTypes(
	src string,
	tree *sqlast.SelectStmt,
	parameterTypes []ParameterType,
) (*Statement, error) {
	return prepareTreeWithLimit(src, tree, 0, parameterTypes)
}

func prepareTreeWithParameterTypesPreservingUnknownOutput(
	src string,
	tree *sqlast.SelectStmt,
	parameterTypes []ParameterType,
) (*Statement, error) {
	return prepareTreeInCorrelationContext(
		src, tree, 0, nil, 0, nil, parameterTypes,
		unknownOutputPrepareMode{preserveDocument: true},
	)
}

type unknownOutputPrepareMode struct {
	reuse            *Statement
	deferScalar      bool
	preserveDocument bool
	// Mutation joins need the relation pipeline to carry physical keys.
	mutationJoin bool
	// Table batches also use the relation pipeline, including in child queries.
	tableColumns *tableBatchColumnIndex
	// Inherited outer correlation bindings already bound in this child's args.
	outerParams []outerParamBinding
}

// PrepareMutationJoin prepares a SELECT whose joined rows drive a mutation of
// one of its table relations. Every join runs in the relation pipeline, so
// [Statement.RunWithRelationKeysInto] can carry that table's physical keys
// whatever the join shape. The arguments are as in
// [PrepareParsedStatementWithParameterTypes].
func PrepareMutationJoin(src string, tree *sqlast.SelectStmt, parameterTypes []ParameterType) (*Statement, error) {
	return prepareTreeInCorrelationContext(
		src, tree, 0, nil, 0, nil, parameterTypes,
		unknownOutputPrepareMode{mutationJoin: true},
	)
}

func prepareTreeWithLimit(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	parameterTypes []ParameterType,
) (*Statement, error) {
	return prepareTreeInContext(src, tree, subqueryLimit, nil, 0, parameterTypes)
}

// prepareTreeInContext prepares one SELECT inside the lexical CTE catalog and
// absolute placeholder range of its parent. A nil catalog stays nil for an
// ordinary SELECT, preserving the absent-feature object and allocation path.
func prepareTreeInContext(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	parameterTypes []ParameterType,
	unknownModes ...unknownOutputPrepareMode,
) (*Statement, error) {
	return prepareTreeInCorrelationContext(
		src, tree, subqueryLimit, ctes, argBase, nil, parameterTypes,
		unknownModes...,
	)
}

// prepareTreeInCorrelationContext is the LATERAL-only prepare entry. Keeping
// the lexical frame as an argument, rather than on Statement, leaves every
// non-correlated prepared and execution path byte-for-byte unchanged.
func prepareTreeInCorrelationContext(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
	parameterTypes []ParameterType,
	unknownModes ...unknownOutputPrepareMode,
) (*Statement, error) {
	mode := unknownOutputPrepareMode{}
	if len(unknownModes) != 0 {
		mode = unknownModes[0]
	}
	if tree.With != nil {
		// The tree holds only the names such a write returns. A caller that
		// can run the write replaces it before it gets here.
		for i := range tree.With.CTEs {
			if cte := &tree.With.CTEs[i]; cte.MutationSQL != "" {
				return nil, sqlast.NewFeatureNotSupportedError(src, cte.Pos, sqlast.WriteInWithReason)
			}
		}
	}
	if len(tree.From) == 0 && tree.Set == nil {
		// The parser refuses such a tree. One built elsewhere would answer
		// one row of NULLs.
		for i := range tree.Columns {
			if path := tree.Columns[i].Path; path != nil {
				return nil, sqlast.NewFeatureNotSupportedError(src, path.Pos, "a column needs a FROM item to read from")
			}
		}
	}
	staged, err := stageAggregateArguments(src, tree, correlation)
	if err != nil {
		return nil, err
	}
	if staged, err = stageAggregateResults(src, staged, correlation); err != nil {
		return nil, err
	}
	tree = staged
	if len(tree.DistinctOnExprs()) > 0 || selectNeedsOutputDistinct(tree) {
		return prepareDistinctOnStatement(src, tree, subqueryLimit, ctes, argBase, correlation, parameterTypes, mode.tableColumns)
	}
	if hasExtendedAggregate(tree) {
		return prepareExtendedAggregateStatement(src, tree, subqueryLimit, ctes, argBase, correlation, parameterTypes, mode.tableColumns)
	}
	deferUnknownScalarOutput := mode.deferScalar
	preserveDocumentUnknown := mode.preserveDocument
	if recursive, pos := RecursiveSQLStatementRequired(tree); recursive &&
		!recursiveSQLBridgeReentry(tree) {
		// The owning top-level bridge rewrites each recursive definition to its
		// anchor before re-entering this ordinary path. Every other encounter is
		// still authored recursive SQL and must dispatch explicitly; allowing it
		// to fall into plain CTE preparation produces a misleading lexical lookup
		// failure and can never execute the fixpoint semantics.
		if subqueryLimit == 0 && ctes == nil && argBase == 0 && tree.Set == nil {
			return PrepareParsedRecursiveSQLStatement(
				src, tree, RecursiveSQLStatementOptions{
					preserveDocumentUnknown: preserveDocumentUnknown,
					parameterTypes:          parameterTypes,
				},
			)
		}
		return nil, sqlast.NewFeatureNotSupportedError(
			src, pos,
			"WITH RECURSIVE must enter through the owning recursive statement prepare hook",
		)
	}
	if tree.Set != nil {
		return prepareSetSQLStatement(
			src, tree, subqueryLimit, ctes, argBase, parameterTypes,
			preserveDocumentUnknown, mode.tableColumns,
		)
	}
	staged, err = stageGroupedScalarPredicate(src, tree, correlation)
	if err != nil {
		return nil, err
	}
	tree = staged
	s := mode.reuse
	if s == nil {
		s = new(Statement)
	}
	s.text, s.tree, s.params, s.paramBase = src, tree, tree.Params, argBase
	s.subqueryLimit, s.parameterTypeHints = subqueryLimit, parameterTypes
	s.preserveDocumentUnknown = preserveDocumentUnknown
	s.tableColumns = mode.tableColumns
	if err := s.seedParameterTypes(parameterTypes); err != nil {
		return nil, err
	}
	defer func() {
		s.parameterTypeHints = nil
		s.preserveDocumentUnknown = false
		s.tableColumns = nil
	}()
	if correlation != nil && correlation.apply != nil {
		s.correlation = &correlation.apply.correlation
	}
	if len(mode.outerParams) > 0 {
		s.ensureNested().outerParams = mode.outerParams
	}
	if selectHasWindows(tree) {
		if err := s.prepareWindow(ctes, argBase, correlation); err != nil {
			s.Release()
			return nil, err
		}
	} else if tree.With != nil {
		if ctes == nil {
			ctes = new(statementCTEs)
			s.ensureNested().ownsCTEs = true
		}
		s.ensureNested().ctes = ctes
		if err := s.prepareCTEDefinitions(argBase); err != nil {
			s.Release()
			return nil, err
		}
	} else if ctes != nil {
		s.ensureNested().ctes = ctes
	}
	if s.window() == nil && s.decorrelateScalarAggregateSubqueries() {
		tree = s.tree
	}
	if s.window() == nil && s.decorrelateWhereSubqueries() {
		tree = s.tree
	}
	generalizedJoin := s.window() == nil && len(tree.From) > 1 &&
		(mode.mutationJoin || mode.tableColumns != nil || requiresGeneralizedRelationJoin(tree))
	if s.window() == nil && !generalizedJoin && len(tree.From) != 0 && tree.From[0].Kind == sqlast.RelationCTE {
		if ctes == nil {
			return nil, fmt.Errorf("query: CTE reference %q has no lexical definition", tree.From[0].Name)
		}
		s.ensureNested().ctes = ctes
		if err := s.prepareCTEReference(); err != nil {
			s.Release()
			return nil, err
		}
	}
	if s.window() == nil {
		if err := s.prepareSubqueries(argBase); err != nil {
			s.Release()
			return nil, err
		}
	}
	if s.window() == nil && generalizedJoin {
		if err := s.prepareRelationJoin(argBase, correlation); err != nil {
			s.Release()
			return nil, err
		}
	} else if s.window() == nil {
		if err := s.prepareDerived(argBase); err != nil {
			s.Release()
			return nil, err
		}
		if shouldSwapLegacyTinJoin(tree) {
			s.swapLegacyJoin = true
		}
	}
	if err := s.prepareScalar(deferUnknownScalarOutput); err != nil {
		s.Release()
		return nil, err
	}
	if s.window() != nil {
		s.requiresCatalog = s.window().input.RequiresCatalog()
		s.drivingPredicate = s.window().input.DrivingPredicate()
	} else {
		s.requiresCatalog = selectRequiresCatalog(tree)
		if s.hasDecorrelatedExists() {
			// Even a self-correlation needs the coherent database source: the
			// adaptive join resolves its inner snapshot through the catalog rather
			// than manufacturing a second table cut.
			s.requiresCatalog = true
		}
		if scalar := s.scalarStatement(); scalar != nil && scalar.requiresCatalog() {
			s.requiresCatalog = true
		}
		s.drivingPredicate = s.resolveDrivingPredicate()
	}
	if s.nested != nil {
		s.nested.driving = s.resolveDrivingTable()
	}
	if err := s.describe(); err != nil {
		s.Release()
		return nil, err
	}
	if err := s.prepareParameterTypes(); err != nil {
		s.Release()
		return nil, err
	}
	// Validate with stand-ins. Every placeholder becomes int64(0), which is a
	// literal type every leaf accepts, so a failure here is a property of the
	// statement's shape rather than of any particular argument.
	s.args = reserve(s.args, s.params)[:s.params]
	for i := range s.args {
		s.args[i] = int64(0)
	}
	s.prepareMode = true
	if err := s.lower(s.args); err != nil {
		s.prepareMode = false
		s.Release()
		return nil, err
	}
	s.prepareMode = false
	s.hasDirectPoint = s.compileDirectPointProgram(&s.directPoint)
	return s, nil
}

func recursiveSQLBridgeReentry(tree *sqlast.SelectStmt) bool {
	if tree == nil || tree.With == nil {
		return false
	}
	found := false
	for i := range tree.With.CTEs {
		definition := &tree.With.CTEs[i]
		if definition.Recursive.Anchor == nil {
			continue
		}
		found = true
		if definition.Query != definition.Recursive.Anchor {
			return false
		}
	}
	return found
}

func (s *Statement) ensureNested() *nestedStatements {
	if s.nested == nil {
		s.nested = new(nestedStatements)
	}
	return s.nested
}
