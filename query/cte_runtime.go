package query

import (
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb-ext/cte"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CTEColumnAliasArityError is the runtime-schema counterpart of the parser's
// known-arity diagnostic. Wildcard expansion is deliberately resolved by the
// prepared child statement, then checked before any source is opened.
type CTEColumnAliasArityError = cte.ColumnAliasArityError

type cteExecutionMode = cte.ExecutionMode

const (
	cteReferenceLocal     = cte.ReferenceLocal
	cteSharedMaterialized = cte.SharedMaterialized
	cteIndependent        = cte.Independent
	cteFused              = cte.Fused
)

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
func (c *statementCTE) markInsertDocumentOutput(output int, positions []int, depth int) {
	if c == nil || output < 0 || depth > maxInsertDocumentLineageDepth {
		return
	}
	if recursive := c.recursiveDefinition; recursive != nil {
		if recursive.anchorStmt != nil {
			recursive.anchorStmt.markInsertDocumentOutput(output, 0, positions, depth+1)
		}
		if recursive.recursiveStmt != nil {
			recursive.recursiveStmt.markInsertDocumentOutput(output, 0, positions, depth+1)
		}
		return
	}
	if c.recursiveOwner == nil && c.stmt != nil {
		c.stmt.markInsertDocumentOutput(output, c.argBase, positions, depth+1)
	}
}

func (s *Statement) prepareCTEDefinitions(argBase int) error {
	catalog := s.cteCatalog()
	if catalog == nil || s.tree.With == nil {
		return nil
	}
	var reachable cte.ReachableSet
	checkReachable := s.tableColumns != nil
	if checkReachable {
		reachable = cte.CollectReachable(s.tree)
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
		if checkReachable && !reachable.Has(definition.Query) {
			mode.tableColumns = nil
		}
		child, err := prepareTreeInContext(s.text, definition.Query, 0, catalog, def.argBase, s.parameterTypeHints, mode)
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
			def.specData = strconv.AppendInt(append(def.specData, '/'), int64(ordinal), 10)
			def.ordinalSpec[ordinal] = byteview.String(def.specData[start:len(def.specData):len(def.specData)])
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
		len(column.Path.Segments) != 0 || outer.Distinct || len(outer.DistinctOnExprs()) != 0 ||
		selectHasWindows(outer) || outer.Set != nil || outer.Where != nil ||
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
	if body == nil || body.With != nil || body.Distinct || len(body.DistinctOnExprs()) != 0 ||
		selectHasWindows(body) || body.Set != nil || len(body.From) != 1 ||
		body.From[0].Kind != sqlast.RelationTable || body.From[0].Query != nil ||
		body.From[0].Lateral != nil || len(body.GroupBy) != 0 ||
		body.Having != nil || len(body.OrderBy) != 0 || body.Limit != nil ||
		body.Offset != nil || !cte.ConjunctivePredicate(body.Where) {
		return false
	}
	for i := range body.Columns {
		if body.Columns[i].Agg != sqlast.AggNone || body.Columns[i].Path == nil {
			return false
		}
	}
	return true
}

// CanFuseCTE reports whether s is a single CTE reference safely fused with its
// defining SELECT without an intervening materialization boundary.
func (s *Statement) CanFuseCTE() bool {
	return s != nil && s.canFuseCTE()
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
	if s.derived() != nil {
		return nil
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.DrivingPredicate()
	}
	if s.extAgg != nil {
		return s.extAgg.input.DrivingPredicate()
	}
	if s.relationJoin() != nil {
		return nil
	}
	if s.cteReference() != nil {
		if s.canFuseCTE() {
			return s.cteReference().def.tree.Where
		}
		return nil
	}
	return s.tree.Where
}

func (s *Statement) runFusedCTE(parent *Exec, src Source, frame *statementFrame, intermediateResource string) (Cursor, error) {
	def := s.cteReference().def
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
	if _, err = def.stmt.runIntoFrame(parent, nestedSource, args, frame, intermediateResource); err != nil {
		return Cursor{}, err
	}
	return s.cursor(&parent.Result), nil
}
