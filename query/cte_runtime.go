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
	extra  map[*sqlast.SelectStmt]struct{}
}

func (r *reachableCTESet) add(q *sqlast.SelectStmt) bool {
	if r.extra != nil {
		if _, ok := r.extra[q]; ok {
			return false
		}
		r.extra[q] = struct{}{}
		return true
	}
	for i := 0; i < r.n; i++ {
		if r.inline[i] == q {
			return false
		}
	}
	if r.n < len(r.inline) {
		r.inline[r.n] = q
		r.n++
		return true
	}
	r.extra = make(map[*sqlast.SelectStmt]struct{}, len(r.inline)*2)
	for i := 0; i < r.n; i++ {
		r.extra[r.inline[i]] = struct{}{}
	}
	r.extra[q] = struct{}{}
	return true
}

func (r *reachableCTESet) has(q *sqlast.SelectStmt) bool {
	if r.extra != nil {
		_, ok := r.extra[q]
		return ok
	}
	for i := 0; i < r.n; i++ {
		if r.inline[i] == q {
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
		if checkReachable {
			if !reachable.has(definition.Query) {
				mode.tableColumns = nil
				mode.relationJoin = false
			}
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
		def.names = append(def.names, child.Columns()...)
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
	if err := cancellationError(parent.Options.Cancel); err != nil {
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

func (d *statementCTE) boundArgs(frame *statementFrame) ([]any, error) {
	if d == nil || d.stmt == nil || frame == nil {
		return nil, fmt.Errorf("query: invalid CTE runtime")
	}
	n := d.stmt.NumParams()
	if d.argBase < 0 || d.argBase+n > len(frame.args) {
		return nil, fmt.Errorf("query: invalid CTE placeholder range")
	}
	return frame.args[d.argBase : d.argBase+n], nil
}

func (s *Statement) runRelations(
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Source, error) {
	if join := s.relationJoin(); join != nil {
		return join.run(s, parent, src, args, frame)
	}
	if s.cteReference() != nil {
		return s.runCTE(parent, src, frame)
	}
	return s.runDerived(parent, src, args, frame)
}

func (s *Statement) runCTE(
	parent *Exec,
	src Source,
	frame *statementFrame,
) (Source, error) {
	ref := s.cteReference()
	if ref == nil {
		return src, nil
	}
	if err := cancellationError(parent.Options.Cancel); err != nil {
		return Source{}, err
	}
	if ref.mode() == cteSharedMaterialized {
		if err := ref.def.ensureMaterialized(parent, src, s, frame); err != nil {
			return Source{}, err
		}
		return fromRelationSpool(&ref.def.spool), nil
	}
	ref.spool.reset()
	ref.activeBytes = 0
	charge, err := ref.def.materializeInto(
		parent, src, s, frame, &ref.spool, "CTE reference-local spool",
	)
	if err != nil {
		return Source{}, err
	}
	ref.activeBytes = charge
	return fromRelationSpool(&ref.spool), nil
}

func (d *statementCTE) ensureMaterialized(
	parent *Exec,
	src Source,
	consumer *Statement,
	frame *statementFrame,
) error {
	if d.state == cteReady {
		return nil
	}
	if d.state == cteRunning {
		return fmt.Errorf("query: recursive CTE execution is not supported")
	}
	d.state = cteRunning
	d.spool.reset()
	d.activeBytes = 0
	d.activeFrame = nil
	charge, err := d.materializeInto(
		parent, src, consumer, frame, &d.spool, "materialized CTE spool",
	)
	if err != nil {
		d.state = cteIdle
		d.activeFrame = nil
		return err
	}
	d.activeBytes = charge
	d.activeFrame = frame
	d.state = cteReady
	return nil
}

func (d *statementCTE) materializeInto(
	parent *Exec,
	src Source,
	consumer *Statement,
	frame *statementFrame,
	spool *relationSpool,
	resource string,
) (int64, error) {
	if d != nil && d.recursiveBinding != nil {
		d.runEvaluations++
		return d.recursiveBinding.materializeInto(
			spool, frame, parent.Options.Cancel, resource,
		)
	}
	if d != nil && d.recursiveDefinition != nil {
		d.runEvaluations++
		return d.recursiveDefinition.materializeInto(
			parent, src, consumer, frame, spool, resource,
		)
	}
	args, err := d.boundArgs(frame)
	if err != nil {
		return 0, err
	}
	nestedSource := src
	if !d.stmt.resolvesOwnSetSources() {
		nestedSource, err = src.subquerySource(
			consumer.Table(), d.stmt.Table(),
		)
		if err != nil {
			return 0, err
		}
	}
	d.exec.Options = parent.Options
	d.runEvaluations++
	cursor, err := d.stmt.runIntoFrame(
		&d.exec, nestedSource, args, frame, "CTE query result",
	)
	if err != nil {
		d.cleanupChild(frame)
		return 0, err
	}
	resultBytes := d.exec.Result.resultBytesUsed
	if err := frame.intermediate.reserve("CTE query result", resultBytes); err != nil {
		d.cleanupChild(frame)
		return 0, err
	}
	charge, materializeErr := spool.materialize(
		cursor, len(d.names), frame, parent.Options.Cancel, resource,
	)
	frame.intermediate.release(resultBytes)
	d.cleanupChild(frame)
	if materializeErr != nil {
		return 0, materializeErr
	}
	return charge, nil
}

func (d *statementCTE) cleanupChild(frame *statementFrame) {
	if d == nil || d.stmt == nil {
		return
	}
	clearExecBorrowedViews(&d.exec)
	d.stmt.releaseRelations(frame)
}

func (s *Statement) releaseRelations(frame *statementFrame) {
	if s.distinctOn != nil {
		s.distinctOn.input.releaseRelations(frame)
	}
	if s.extAgg != nil {
		s.extAgg.input.releaseRelations(frame)
	}
	if window := s.window(); window != nil {
		window.releaseExecution(frame)
	}
	if join := s.relationJoin(); join != nil {
		join.releaseExecution(frame)
	}
	if scalar := s.scalarStatement(); scalar != nil {
		scalar.releaseSubqueryRelations(frame)
	}
	s.releaseDerived(frame)
	s.releaseCTEReference(frame)
	if s.nested != nil && s.nested.ownsCTEs && s.nested.ctes != nil {
		s.nested.ctes.releaseExecution(frame)
	}
}

func (s *Statement) releaseCTEReference(frame *statementFrame) {
	ref := s.cteReference()
	if ref == nil || ref.mode() == cteSharedMaterialized || ref.mode() == cteFused {
		return
	}
	ref.spool.reset()
	frame.intermediate.release(ref.activeBytes)
	ref.activeBytes = 0
}

func (s *Statement) discardRelations() {
	if s.distinctOn != nil {
		s.distinctOn.input.discardRelations()
	}
	if s.extAgg != nil {
		s.extAgg.input.discardRelations()
	}
	if window := s.window(); window != nil {
		window.discardExecution()
	}
	if join := s.relationJoin(); join != nil {
		join.discardExecution()
	}
	if scalar := s.scalarStatement(); scalar != nil {
		scalar.discardSubqueryRelations()
	}
	s.discardDerived()
	ref := s.cteReference()
	if ref != nil {
		ref.spool.reset()
		ref.activeBytes = 0
	}
	if s.nested != nil && s.nested.ownsCTEs && s.nested.ctes != nil {
		s.nested.ctes.discardExecution()
	}
}

func (c *statementCTEs) releaseExecution(frame *statementFrame) {
	if c == nil {
		return
	}
	for _, def := range c.defs {
		if def == nil {
			continue
		}
		publicationFrame := def.publicationFrame(frame)
		if def.recursiveDefinition != nil {
			def.recursiveDefinition.releaseExecution(publicationFrame)
		}
		def.cleanupChild(publicationFrame)
		def.spool.reset()
		if publicationFrame != nil {
			publicationFrame.intermediate.release(def.activeBytes)
		}
		def.activeBytes = 0
		def.activeFrame = nil
		def.state = cteIdle
	}
}

func (d *statementCTE) publicationFrame(fallback *statementFrame) *statementFrame {
	if d != nil && d.activeFrame != nil {
		return d.activeFrame
	}
	return fallback
}

func (c *statementCTEs) discardExecution() {
	if c == nil {
		return
	}
	for _, def := range c.defs {
		if def == nil {
			continue
		}
		if def.recursiveDefinition != nil {
			def.recursiveDefinition.discardExecution()
		}
		publicationFrame := def.publicationFrame(nil)
		if publicationFrame != nil {
			def.cleanupChild(publicationFrame)
			publicationFrame.intermediate.release(def.activeBytes)
		} else {
			clearExecBorrowedViews(&def.exec)
			if def.stmt != nil {
				def.stmt.discardRelations()
			}
		}
		def.spool.reset()
		def.activeBytes = 0
		def.activeFrame = nil
		def.state = cteIdle
		def.runEvaluations = 0
	}
}

func (c *statementCTEs) release() {
	if c == nil {
		return
	}
	for _, def := range c.defs {
		if def == nil {
			continue
		}
		publicationFrame := def.publicationFrame(nil)
		if publicationFrame != nil {
			if def.recursiveDefinition != nil {
				def.recursiveDefinition.releaseExecution(publicationFrame)
			}
			def.cleanupChild(publicationFrame)
			publicationFrame.intermediate.release(def.activeBytes)
			def.activeBytes = 0
			def.activeFrame = nil
			def.state = cteIdle
		}
		if def.recursiveDefinition != nil {
			def.recursiveDefinition.release()
		}
		if def.stmt != nil {
			def.stmt.Release()
		}
		def.exec.Release()
		def.spool.release()
		*def = statementCTE{}
	}
	*c = statementCTEs{}
}

// relationBinding presents derived and CTE roots through one ordinal namespace
// without installing an interface or relation branch in any row loop.
type relationBinding struct {
	names       []string
	schema      []OutputColumn
	ordinalSpec []string
	// offset is the binding's first column in a generalized join spool. It is
	// zero for standalone derived relations and CTEs. Name resolution against a
	// join returns spool-global ordinals, while schema is source-local; carrying
	// the immutable offset keeps that translation exact and off every row path.
	offset int
}

func (s *Statement) relationBinding() relationBinding {
	if join := s.relationJoin(); join != nil {
		return join.sourceBinding(0)
	}
	if ref := s.cteReference(); ref != nil && ref.def != nil {
		return relationBinding{
			names: ref.def.names, schema: ref.def.schema,
			ordinalSpec: ref.def.ordinalSpec,
		}
	}
	if derived := s.derived(); derived != nil {
		return relationBinding{
			names: derived.names, schema: derived.schema,
			ordinalSpec: derived.ordinalSpec,
		}
	}
	return relationBinding{}
}

func (s *Statement) hasRelationBinding() bool {
	return s.relationJoin() != nil || s.derived() != nil || s.cteReference() != nil
}

func (s *Statement) relationBindingForSource(source int) relationBinding {
	if join := s.relationJoin(); join != nil {
		return join.sourceBinding(source)
	}
	if source == 0 {
		return s.relationBinding()
	}
	return relationBinding{}
}

func (s *Statement) resolveRelationColumn(name string) (int, error) {
	return s.resolveRelationColumnAt(0, name)
}

func (s *Statement) resolveRelationColumnAt(source int, name string) (int, error) {
	if join := s.relationJoin(); join != nil {
		relation := ""
		if source >= 0 && source < len(s.tree.From) {
			relation = s.tree.From[source].Alias
		}
		return join.resolve(source, name, relation)
	}
	binding := s.relationBinding()
	found, matches := -1, 0
	for i := range binding.names {
		if binding.names[i] == name {
			found = i
			matches++
		}
	}
	if matches != 1 {
		if matches == 0 && len(binding.names) == 1 && (binding.names[0] == "*" || binding.names[0] == "$doc") {
			return 0, nil
		}
		return -1, &RelationColumnError{
			Relation: s.tree.From[source].Alias,
			Column:   name,
			Matches:  matches,
		}
	}
	return found, nil
}

func selectRequiresCatalog(tree *sqlast.SelectStmt) bool {
	scan := selectCatalogScan{}
	if scan.selectStmt(tree) {
		return true
	}
	// A physical predicate subquery beneath a source-free root cannot be rebound
	// from one table snapshot: the root has no table identity to
	// match. It therefore needs a database source even when that subquery is the
	// only reachable physical relation.
	var driveBuf [8]*sqlast.SelectStmt
	return scan.first != "" && scan.first != selectDrivingTable(tree, driveBuf[:0])
}

func selectDrivingTable(
	tree *sqlast.SelectStmt,
	visited []*sqlast.SelectStmt,
) string {
	if tree == nil {
		return ""
	}
	for i := range visited {
		if visited[i] == tree {
			return ""
		}
	}
	visited = append(visited, tree)
	if tree.Set != nil {
		return setDrivingTable(tree.Set.Root, visited)
	}
	if len(tree.From) == 0 {
		return ""
	}
	ref := &tree.From[0]
	switch ref.Kind {
	case sqlast.RelationTable:
		return ref.Name
	case sqlast.RelationDerived, sqlast.RelationCTE:
		return selectDrivingTable(ref.Query, visited)
	default:
		return ""
	}
}

func setDrivingTable(expr *sqlast.SetExpr, visited []*sqlast.SelectStmt) string {
	if expr == nil {
		return ""
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		return selectDrivingTable(expr.Select, visited)
	case sqlast.SetBinaryExpr:
		if collection := setDrivingTable(expr.Left, visited); collection != "" {
			return collection
		}
		return setDrivingTable(expr.Right, visited)
	case sqlast.SetGroupExpr:
		return setDrivingTable(expr.Child, visited)
	default:
		return ""
	}
}

// selectCatalogScan follows executable query edges rather than every lexical
// WITH definition. Dormant definitions are still prepared and validated, but
// SQL does not execute them and they must not make an otherwise source-free
// statement require a physical catalog.
type selectCatalogScan struct {
	root    *sqlast.SelectStmt
	first   string
	visited []*sqlast.SelectStmt
}

func (s *selectCatalogScan) selectStmt(tree *sqlast.SelectStmt) bool {
	if tree == nil || tree == s.root || s.saw(tree) {
		return false
	}
	// A source-free intermediate cannot forward one plain table snapshot
	// to a deeper physical descendant because its own table identity is
	// empty. Require a database source even when the descendant reads the same
	// table as an outer statement.
	var driveBuf, physBuf [8]*sqlast.SelectStmt
	if selectDrivingTable(tree, driveBuf[:0]) == "" &&
		selectHasReachablePhysical(tree, physBuf[:0]) {
		return true
	}
	if s.root == nil {
		s.root = tree
	} else {
		s.visited = append(s.visited, tree)
	}
	if tree.Set != nil {
		return s.setExpr(tree.Set.Root)
	}
	if len(tree.From) > 1 {
		return true
	}
	for i := range tree.From {
		ref := &tree.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			if s.first == "" {
				s.first = ref.Name
			} else if s.first != ref.Name {
				return true
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if s.selectStmt(ref.Query) {
				return true
			}
		}
	}
	return s.expr(tree.Where) || s.expr(tree.Having)
}

func selectHasReachablePhysical(
	tree *sqlast.SelectStmt,
	visited []*sqlast.SelectStmt,
) bool {
	if tree == nil {
		return false
	}
	for i := range visited {
		if visited[i] == tree {
			return false
		}
	}
	visited = append(visited, tree)
	if tree.Set != nil {
		return setHasReachablePhysical(tree.Set.Root, visited)
	}
	for i := range tree.From {
		ref := &tree.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			return true
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if selectHasReachablePhysical(ref.Query, visited) {
				return true
			}
		}
	}
	return exprHasReachablePhysical(tree.Where, visited) ||
		exprHasReachablePhysical(tree.Having, visited)
}

func setHasReachablePhysical(
	expr *sqlast.SetExpr,
	visited []*sqlast.SelectStmt,
) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		return selectHasReachablePhysical(expr.Select, visited)
	case sqlast.SetBinaryExpr:
		return setHasReachablePhysical(expr.Left, visited) ||
			setHasReachablePhysical(expr.Right, visited)
	case sqlast.SetGroupExpr:
		return setHasReachablePhysical(expr.Child, visited)
	default:
		return false
	}
}

func exprHasReachablePhysical(
	expr *sqlast.Expr,
	visited []*sqlast.SelectStmt,
) bool {
	if expr == nil {
		return false
	}
	if selectHasReachablePhysical(expr.Subquery, visited) {
		return true
	}
	for _, child := range expr.Kids {
		if exprHasReachablePhysical(child, visited) {
			return true
		}
	}
	return false
}

func (s *selectCatalogScan) setExpr(expr *sqlast.SetExpr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		return s.selectStmt(expr.Select)
	case sqlast.SetValuesExpr:
		return false
	case sqlast.SetBinaryExpr:
		return s.setExpr(expr.Left) || s.setExpr(expr.Right)
	case sqlast.SetGroupExpr:
		return s.setExpr(expr.Child)
	default:
		return false
	}
}

func (s *selectCatalogScan) expr(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if s.selectStmt(expr.Subquery) {
		return true
	}
	for _, kid := range expr.Kids {
		if s.expr(kid) {
			return true
		}
	}
	return false
}

func (s *selectCatalogScan) saw(tree *sqlast.SelectStmt) bool {
	for i := range s.visited {
		if s.visited[i] == tree {
			return true
		}
	}
	return false
}
