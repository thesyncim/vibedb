package query

import (
	"fmt"

	"github.com/thesyncim/vibedb-ext/cte"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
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

func (s *Statement) runRelations(parent *Exec, src Source, args []any, frame *statementFrame) (Source, error) {
	if join := s.relationJoin(); join != nil {
		return join.run(s, parent, src, args, frame)
	}
	if s.cteReference() != nil {
		return s.runCTE(parent, src, frame)
	}
	return s.runDerived(parent, src, args, frame)
}

func (s *Statement) runCTE(parent *Exec, src Source, frame *statementFrame) (Source, error) {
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
	charge, err := ref.def.materializeInto(parent, src, s, frame, &ref.spool, "CTE reference-local spool")
	if err != nil {
		return Source{}, err
	}
	ref.activeBytes = charge
	return ref.spool.source(), nil
}

func (d *statementCTE) ensureMaterialized(parent *Exec, src Source, consumer *Statement, frame *statementFrame) error {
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
	charge, err := d.materializeInto(parent, src, consumer, frame, &d.spool, "materialized CTE spool")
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

func (d *statementCTE) materializeInto(parent *Exec, src Source, consumer *Statement, frame *statementFrame, spool *relationSpool, resource string) (int64, error) {
	if d != nil && d.recursiveBinding != nil {
		d.runEvaluations++
		return d.recursiveBinding.materializeInto(spool, frame, parent.Options.Cancel, resource)
	}
	if d != nil && d.recursiveDefinition != nil {
		d.runEvaluations++
		return d.recursiveDefinition.materializeInto(parent, src, consumer, frame, spool, resource)
	}
	args, err := d.boundArgs(frame)
	if err != nil {
		return 0, err
	}
	nestedSource := src
	if !d.stmt.resolvesOwnSetSources() {
		if nestedSource, err = src.subquerySource(consumer.Table(), d.stmt.Table()); err != nil {
			return 0, err
		}
	}
	d.exec.Options = parent.Options
	d.runEvaluations++
	cursor, err := d.stmt.runIntoFrame(&d.exec, nestedSource, args, frame, "CTE query result")
	if err != nil {
		d.cleanupChild(frame)
		return 0, err
	}
	resultBytes := d.exec.Result.resultBytesUsed
	if err := frame.intermediate.reserve("CTE query result", resultBytes); err != nil {
		d.cleanupChild(frame)
		return 0, err
	}
	charge, materializeErr := spool.materialize(cursor, len(d.names), frame, parent.Options.Cancel, resource)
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

func (s *Statement) resetRelations(frame *statementFrame, discard bool) {
	if s.distinctOn != nil {
		s.distinctOn.input.resetRelations(frame, discard)
	}
	if s.extAgg != nil {
		s.extAgg.input.resetRelations(frame, discard)
	}
	if window := s.window(); window != nil {
		if discard {
			window.discardExecution()
		} else {
			window.releaseExecution(frame)
		}
	}
	if join := s.relationJoin(); join != nil {
		if discard {
			join.discardExecution()
		} else {
			join.releaseExecution(frame)
		}
	}
	if scalar := s.scalarStatement(); scalar != nil {
		if discard {
			scalar.discardSubqueryRelations()
		} else {
			scalar.releaseSubqueryRelations(frame)
		}
	}
	if discard {
		s.discardDerived()
		if ref := s.cteReference(); ref != nil {
			ref.spool.reset()
			ref.activeBytes = 0
		}
		if s.nested != nil && s.nested.ownsCTEs && s.nested.ctes != nil {
			s.nested.ctes.discardExecution()
		}
		return
	}
	s.releaseDerived(frame)
	s.releaseCTEReference(frame)
	if s.nested != nil && s.nested.ownsCTEs && s.nested.ctes != nil {
		s.nested.ctes.releaseExecution(frame)
	}
}

func (s *Statement) releaseRelations(frame *statementFrame) { s.resetRelations(frame, false) }
func (s *Statement) discardRelations()                      { s.resetRelations(nil, true) }

func (s *Statement) releaseCTEReference(frame *statementFrame) {
	ref := s.cteReference()
	if ref == nil || ref.mode() == cteSharedMaterialized || ref.mode() == cteFused {
		return
	}
	ref.spool.reset()
	frame.intermediate.release(ref.activeBytes)
	ref.activeBytes = 0
}

func (d *statementCTE) resetState(frame *statementFrame, clearExec bool) {
	d.recursiveDefinition.releaseExecution()
	if frame != nil {
		d.cleanupChild(frame)
		frame.intermediate.release(d.activeBytes)
	} else if clearExec {
		d.exec.clearBorrowedViews()
		if d.stmt != nil {
			d.stmt.discardRelations()
		}
	}
	d.spool.reset()
	d.activeBytes = 0
	d.activeFrame = nil
	d.state = cteIdle
}

func (c *statementCTEs) releaseExecution(frame *statementFrame) {
	if c == nil {
		return
	}
	for _, def := range c.defs {
		if def != nil {
			def.resetState(def.publicationFrame(frame), false)
		}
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
		if def != nil {
			def.resetState(def.publicationFrame(nil), true)
			def.runEvaluations = 0
		}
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
		if publicationFrame := def.publicationFrame(nil); publicationFrame != nil {
			def.resetState(publicationFrame, false)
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
	return cte.RequiresCatalog(tree)
}
