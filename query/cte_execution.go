package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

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
	if err := parent.Options.Cancel.err(); err != nil {
		return Source{}, err
	}
	if ref.mode() == cteSharedMaterialized {
		if err := ref.def.ensureMaterialized(parent, src, s, frame); err != nil {
			return Source{}, err
		}
		return ref.def.spool.source(), nil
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
	return ref.spool.source(), nil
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
	d.exec.clearBorrowedViews()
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
		def.recursiveDefinition.releaseExecution()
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
		def.recursiveDefinition.releaseExecution()
		publicationFrame := def.publicationFrame(nil)
		if publicationFrame != nil {
			def.cleanupChild(publicationFrame)
			publicationFrame.intermediate.release(def.activeBytes)
		} else {
			def.exec.clearBorrowedViews()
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
			def.recursiveDefinition.releaseExecution()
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
