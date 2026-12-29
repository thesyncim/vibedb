package query

import (
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CTEColumnAliasArityError is the runtime-schema counterpart of the parser's
// known-arity diagnostic. Wildcard expansion is deliberately resolved by the
// prepared child statement, then checked before any source is opened.
type CTEColumnAliasArityError struct {
	Name    string
	Aliases int
	Outputs int
	Pos     int
}

func (e *CTEColumnAliasArityError) Error() string {
	return fmt.Sprintf(
		"query: common table expression %q has %d column aliases but its query has %d outputs",
		e.Name, e.Aliases, e.Outputs,
	)
}

func (e *CTEColumnAliasArityError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

type cteExecutionMode uint8

const (
	cteReferenceLocal cteExecutionMode = iota
	cteSharedMaterialized
	cteIndependent
	cteFused
)

func (m cteExecutionMode) String() string {
	switch m {
	case cteSharedMaterialized:
		return "materialized"
	case cteIndependent:
		return "not-materialized"
	case cteFused:
		return "fused"
	default:
		return "reference-local"
	}
}

type cteMaterializationState uint8

const (
	cteIdle cteMaterializationState = iota
	cteRunning
	cteReady
)

// statementCTEs is allocated only for a SELECT tree that declares or inherits
// a WITH scope. Definitions are keyed by the parser's stable Query identity;
// no execution-time string lookup, map, or per-reference preparation exists.
type statementCTEs struct {
	defs []*statementCTE
}

type statementCTE struct {
	definition *sqlast.CommonTableExpr
	tree       *sqlast.SelectStmt
	stmt       *Statement
	exec       Exec
	argBase    int

	spool       relationSpool
	names       []string
	schema      []OutputColumn
	ordinalSpec []string
	specData    []byte
	activeBytes int64
	// activeFrame is the exact intermediate account that owns activeBytes and
	// every relation retained by stmt while a shared publication is ready. A
	// recursive definition executes dependencies in its feature-owned frame,
	// which can differ from the outer catalog's frame; retaining identity here
	// makes release debit the account that was actually charged.
	activeFrame *statementFrame
	state       cteMaterializationState

	references     int
	firstReference *statementCTEReference
	runEvaluations uint64

	// recursiveBinding is installed only for one synchronous prepared
	// recursive-Statement term invocation. Ordinary CTEs keep it nil and pay
	// no branch until they cross the existing materialization boundary.
	recursiveBinding *statementRecursiveBinding
	// recursiveOwner disables CTE fusion while one prepared Statement adapter
	// designates this definition as its delta relation. The cached plan must
	// never bypass the materialization hook merely because no invocation is
	// active at the instant lowering inspects the definition. Identity makes
	// adapter teardown exact when the borrowed Statement is reused.
	recursiveOwner *RecursiveCTEStatementTerm
	// recursiveDefinition is allocated only by the future WITH RECURSIVE
	// lowerer. Ordinary definitions keep it nil and retain their existing
	// materialization and execution objects.
	recursiveDefinition *statementRecursiveDefinition
}

// statementCTEReference owns storage only for reference-local and explicitly
// NOT MATERIALIZED evaluation. Shared materializations live on the definition;
// a fused reference has no relation storage at all.
type statementCTEReference struct {
	def         *statementCTE
	owner       *Statement
	spool       relationSpool
	activeBytes int64
}

func (s *Statement) cteCatalog() *statementCTEs {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.ctes
}

func (s *Statement) cteReference() *statementCTEReference {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.cte
}

func (c *statementCTEs) find(tree *sqlast.SelectStmt) *statementCTE {
	if c == nil || tree == nil {
		return nil
	}
	for _, def := range c.defs {
		if def != nil && def.tree == tree {
			return def
		}
	}
	return nil
}

// markInsertDocumentOutput crosses one CTE publication boundary using the
// already prepared definition identity. Recursive SQL owns distinct full-frame
// anchor and term Statements; both can contribute rows and therefore both must
// receive the output role. A recursive delta target is execution input rather
// than an authored producer and is deliberately terminal.
func (c *statementCTE) markInsertDocumentOutput(
	output int,
	positions []int,
	depth int,
) {
	if c == nil || output < 0 || depth > maxInsertDocumentLineageDepth {
		return
	}
	if recursive := c.recursiveDefinition; recursive != nil {
		if recursive.anchorStmt != nil {
			recursive.anchorStmt.markInsertDocumentOutput(
				output, 0, positions, depth+1,
			)
		}
		if recursive.recursiveStmt != nil {
			recursive.recursiveStmt.markInsertDocumentOutput(
				output, 0, positions, depth+1,
			)
		}
		return
	}
	if c.recursiveOwner != nil {
		return
	}
	if c.stmt != nil {
		c.stmt.markInsertDocumentOutput(
			output, c.argBase, positions, depth+1,
		)
	}
}

type reachableCTESet struct {
	inline [16]*sqlast.SelectStmt
	n      int
	extra  []*sqlast.SelectStmt
}

func (r *reachableCTESet) add(q *sqlast.SelectStmt) bool {
	if r.has(q) {
		return false
	}
	if r.n < len(r.inline) {
		r.inline[r.n] = q
		r.n++
		return true
	}
	r.extra = append(r.extra, q)
	return true
}

func (r *reachableCTESet) has(q *sqlast.SelectStmt) bool {
	for i := 0; i < r.n; i++ {
		if r.inline[i] == q {
			return true
		}
	}
	for _, p := range r.extra {
		if p == q {
			return true
		}
	}
	return false
}

func collectReachableCTEs(root *sqlast.SelectStmt) reachableCTESet {
	var seen reachableCTESet
	if root == nil || root.With == nil {
		return seen
	}
	var queueBuf [16]*sqlast.SelectStmt
	queue := queueBuf[:1]
	queue[0] = root
	enqueue := func(q *sqlast.SelectStmt) {
		if q == nil || q == root {
			return
		}
		if !seen.add(q) {
			return
		}
		queue = append(queue, q)
	}
	var walkSet func(e *sqlast.SetExpr)
	walkSet = func(e *sqlast.SetExpr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case sqlast.SetSelectExpr:
			enqueue(e.Select)
		case sqlast.SetTableExpr:
			if e.Table != nil && (e.Table.Ref.Kind == sqlast.RelationCTE || e.Table.Ref.Kind == sqlast.RelationDerived) {
				enqueue(e.Table.Ref.Query)
			}
		case sqlast.SetBinaryExpr:
			walkSet(e.Left)
			walkSet(e.Right)
		case sqlast.SetGroupExpr:
			walkSet(e.Child)
		}
	}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		if cur.Set != nil {
			walkSet(cur.Set.Root)
		}
		for i := range cur.From {
			ref := &cur.From[i]
			if ref.Kind == sqlast.RelationCTE || ref.Kind == sqlast.RelationDerived {
				enqueue(ref.Query)
			}
		}
		_ = sqlast.EachSubquery(cur, func(sub *sqlast.SelectStmt) error {
			enqueue(sub)
			return nil
		})
	}
	return seen
}

func (s *Statement) prepareCTEDefinitions(argBase int) error {
	catalog := s.cteCatalog()
	if catalog == nil || s.tree.With == nil {
		return nil
	}
	var reachable reachableCTESet
	checkReachable := s.tableColumns != nil
	if checkReachable {
		reachable = collectReachableCTEs(s.tree)
	}
	for i := range s.tree.With.CTEs {
		definition := &s.tree.With.CTEs[i]
		if catalog.find(definition.Query) != nil {
			continue
		}
		def := &statementCTE{
			definition: definition,
			tree:       definition.Query,
			argBase:    argBase + definition.Query.ParamBase,
		}
		// Publish the stable identity before preparing the body. Non-recursive
		// binding means the body cannot reference itself, while nested local WITH
		// clauses may legitimately resolve earlier definitions in this catalog.
		catalog.defs = append(catalog.defs, def)
		mode := s.childPrepareMode(s.preserveDocumentUnknown, false)
		if checkReachable && !reachable.has(definition.Query) {
			mode.tableColumns = nil
		}
		child, err := prepareTreeInContext(
			s.text, definition.Query, 0, catalog, def.argBase,
			s.parameterTypeHints,
			mode,
		)
		if err != nil {
			return err
		}
		def.stmt = child
		def.names = appendCTEOutputNames(def.names, child)
		def.schema = child.AppendSchema(def.schema[:0])
		if len(definition.Columns) > len(def.names) {
			position := definition.Pos
			if len(definition.ColumnPos) > len(def.names) {
				position = definition.ColumnPos[len(def.names)]
			}
			return &CTEColumnAliasArityError{
				Name: definition.Name, Aliases: len(definition.Columns),
				Outputs: len(def.names), Pos: position,
			}
		}
		copy(def.names, definition.Columns)
		def.ordinalSpec = make([]string, len(def.names))
		for ordinal := range def.ordinalSpec {
			start := len(def.specData)
			def.specData = append(def.specData, '/')
			def.specData = strconv.AppendInt(def.specData, int64(ordinal), 10)
			def.ordinalSpec[ordinal] = byteview.String(
				def.specData[start:len(def.specData):len(def.specData)],
			)
		}
	}
	return nil
}

// appendCTEOutputNames exposes PostgreSQL-unqualified output column names for
// joined CTE definitions (e.g. "gs.cnt" -> "cnt") while keeping legacy join
// display headers intact on top-level statements.
func appendCTEOutputNames(dst []string, child *Statement) []string {
	cols := child.Columns()
	if child.relationJoin() == nil || child.tree == nil || len(child.tree.Columns) != len(cols) {
		return append(dst, cols...)
	}
	for i, name := range cols {
		col := &child.tree.Columns[i]
		if col.Alias == "" && col.Scalar == nil && col.Agg == sqlast.AggNone &&
			col.Path != nil && col.Path.MergedUsing == 0 &&
			col.Path.Source > 0 && col.Path.Source < len(child.tree.From) {
			if spec := col.Path.Spec(); spec != "" {
				dst = append(dst, spec)
				continue
			}
		}
		dst = append(dst, name)
	}
	return dst
}

func (s *Statement) prepareCTEReference() error {
	ref := &s.tree.From[0]
	def := s.cteCatalog().find(ref.Query)
	if def == nil {
		return fmt.Errorf(
			"query: CTE reference %q does not resolve to a prepared definition",
			ref.Name,
		)
	}
	def.references++
	prepared := &statementCTEReference{def: def, owner: s}
	if def.firstReference == nil {
		def.firstReference = prepared
	}
	s.ensureNested().cte = prepared
	return s.validateRelationReferences()
}

func (r *statementCTEReference) mode() cteExecutionMode {
	if r == nil || r.def == nil || r.def.definition == nil {
		return cteReferenceLocal
	}
	if recursive := r.def.recursiveDefinition; recursive != nil {
		if recursive.descriptor.materialize == RecursiveCTEShared {
			return cteSharedMaterialized
		}
		return cteIndependent
	}
	switch r.def.definition.Materialization {
	case sqlast.CTEMaterialized:
		return cteSharedMaterialized
	case sqlast.CTENotMaterialized:
		return cteIndependent
	default:
		if r.def.references > 1 {
			return cteSharedMaterialized
		}
		if r.owner != nil && r.owner.safeCTEFusionShape(r.def) {
			return cteFused
		}
		return cteReferenceLocal
	}
}

// safeCTEFusionShape proves the narrow identity projection for which removing
// the relation boundary changes no observable clause order. The defining plan
// is still allowed path renames and a conjunction of ordinary predicates, but
// no semantic barrier or nested source. Broader substitution belongs in the
// generalized relation planner; reporting a boundary is preferable to calling
// a spool "inline".
func (s *Statement) safeCTEFusionShape(def *statementCTE) bool {
	if s == nil || def == nil || def.stmt == nil ||
		def.recursiveDefinition != nil || def.recursiveOwner != nil ||
		def.recursiveBinding != nil ||
		len(s.tree.Columns) != 1 {
		return false
	}
	outer := s.tree
	column := &outer.Columns[0]
	if column.Agg != sqlast.AggNone || column.Alias != "" || column.Path == nil ||
		len(column.Path.Segments) != 0 || outer.Distinct || outer.Where != nil ||
		len(outer.GroupBy) != 0 || outer.Having != nil || len(outer.OrderBy) != 0 ||
		outer.Limit != nil || outer.Offset != nil || len(outer.From) != 1 {
		return false
	}
	// The child Result carries the defining SELECT headers. Returning it
	// directly is schema-safe only when the CTE did not override those headers.
	if len(def.definition.Columns) != 0 {
		return false
	}
	body := def.tree
	if body == nil || body.With != nil || body.Distinct || len(body.From) != 1 ||
		body.From[0].Kind != sqlast.RelationTable || len(body.GroupBy) != 0 ||
		body.Having != nil || len(body.OrderBy) != 0 || body.Limit != nil ||
		body.Offset != nil || !cteConjunctivePredicate(body.Where) {
		return false
	}
	for i := range body.Columns {
		if body.Columns[i].Agg != sqlast.AggNone || body.Columns[i].Path == nil {
			return false
		}
	}
	return true
}

func cteConjunctivePredicate(expr *sqlast.Expr) bool {
	if expr == nil {
		return true
	}
	if expr.Subquery != nil {
		return false
	}
	if len(expr.Kids) == 0 {
		return true
	}
	if expr.Kind != sqlast.ExprAnd {
		return false
	}
	for _, kid := range expr.Kids {
		if !cteConjunctivePredicate(kid) {
			return false
		}
	}
	return true
}

func (s *Statement) canFuseCTE() bool {
	ref := s.cteReference()
	return ref != nil && ref.mode() == cteFused
}

func (d *statementCTE) needsFusedRelower() bool {
	return d != nil && d.firstReference != nil &&
		d.firstReference.owner != nil && d.firstReference.owner.canFuseCTE()
}

func (d *statementCTE) relowerFusedReference() error {
	if d == nil || d.firstReference == nil || d.firstReference.owner == nil {
		return nil
	}
	owner := d.firstReference.owner
	previousPrepareMode := owner.prepareMode
	owner.prepareMode = true
	err := owner.lower(owner.args)
	owner.prepareMode = previousPrepareMode
	return err
}

// DrivingPredicate returns the predicate executed directly against the
// physical source. Adapters use it only for immutable point-read selection. A
// safely fused CTE exposes its defining predicate; every other statement keeps
// the outer predicate, so a materialization boundary can never be bypassed by
// source planning.
//
// The returned AST is owned by s and follows Statement's lifetime.
func (s *Statement) DrivingPredicate() *sqlast.Expr {
	if s == nil {
		return nil
	}
	return s.drivingPredicate
}

func (s *Statement) resolveDrivingPredicate() *sqlast.Expr {
	if s == nil || s.tree == nil {
		return nil
	}
	if window := s.window(); window != nil {
		return window.input.DrivingPredicate()
	}
	if s.relationJoin() != nil {
		return nil
	}
	if s.canFuseCTE() {
		return s.cteReference().def.tree.Where
	}
	return s.tree.Where
}

func (s *Statement) runFusedCTE(
	parent *Exec,
	src Source,
	frame *statementFrame,
	intermediateResource string,
) (Cursor, error) {
	ref := s.cteReference()
	def := ref.def
	if err := parent.Options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	args, err := def.boundArgs(frame)
	if err != nil {
		return Cursor{}, err
	}
	nestedSource, err := src.subquerySource(s.Table(), def.stmt.Table())
	if err != nil {
		return Cursor{}, err
	}
	def.runEvaluations++
	_, err = def.stmt.runIntoFrame(
		parent, nestedSource, args, frame, intermediateResource,
	)
	if err != nil {
		return Cursor{}, err
	}
	return s.cursor(&parent.Result), nil
}
