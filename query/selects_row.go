package query

import "github.com/thesyncim/vibejson"

// SelectsRow reports whether running s over doc alone returns a row. CHECK
// constraints and partial indexes ask it once per written row, so a condition
// over top-level fields is evaluated directly, by the evaluator every scan
// uses, without building the result row. Any other statement runs as usual.
// doc holds one validated document, and s takes no parameters.
func (s *Statement) SelectsRow(e *Exec, doc *ValidatedRawSource) (bool, error) {
	if s != nil && s.nested == nil && s.distinctOn == nil && s.extAgg == nil &&
		s.params == 0 && s.offset == 0 && !s.hasLimit && len(doc.value) != 0 {
		if err := s.bind(nil); err != nil {
			return false, err
		}
		p, err := s.q.compiled()
		if err != nil {
			return false, err
		}
		if p.filtersTopLevelFields() {
			selected, complete, err := p.selectsRow(e, doc.value)
			if complete || err != nil {
				return selected, s.translateSQLPathComparisonError(err)
			}
		}
	}
	cursor, err := s.RunInto(e, FromValidatedRaw(doc), nil)
	return err == nil && cursor.Next(), err
}

// filtersTopLevelFields reports a plan whose WHERE reads only unescaped
// top-level fields of its one row, and which returns that row if it holds.
func (p *plan) filtersTopLevelFields() bool {
	if p.where == nil || p.grouped || p.hasAggregate || p.hasLimit ||
		len(p.joins) != 0 || len(p.marks) != 0 || p.correlationSlots != 0 || p.matchCount != 0 {
		return false
	}
	for i := range p.valuePaths {
		path := &p.valuePaths[i]
		if path.join != joinPathOuter || !path.topLevel && path.name != "" {
			return false
		}
	}
	for _, col := range p.filterCols {
		if !p.valuePaths[col].topLevel {
			return false
		}
	}
	return true
}

// selectsRow evaluates the WHERE over raw. complete is false when raw's
// spelling needs the structural path, such as an escaped key.
func (p *plan) selectsRow(e *Exec, raw []byte) (selected, complete bool, err error) {
	w := &e.Workspace
	w.cancel = e.Options.Cancel
	if err := w.checkCanceled(); err != nil {
		return false, true, err
	}
	memory, err := normalizeHeapMemoryBytes(e.Options)
	if err != nil {
		return false, true, err
	}
	w.raws = resize(w.raws, len(p.valuePaths))
	for col := range w.raws {
		w.raws[col] = resize(w.raws[col], 1)
		w.raws[col][0] = vibejson.RawValue{}
	}
	defer w.clearBorrowedViews()
	if !rawTopLevelScalars(raw, p.valuePaths, w.raws, 0) {
		return false, false, nil
	}
	w.heapWorkParent = nil
	w.heapWorkBudget.begin(memory)
	w.eval.setWork(&w.heapWorkBudget)
	w.eval.bindTo(nil)
	w.eval.bindMarks(nil)
	w.eval.bindMatches(nil)
	w.eval.bindCorrelations(nil)
	defer w.eval.setWork(nil)

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, 1
	ctx.values = resize(ctx.values, len(p.valuePaths))
	need := 0
	for _, col := range p.filterCols {
		escaped, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
		if err != nil {
			return false, true, err
		}
		need += escaped
	}
	w.text = w.text[:0]
	if err := ctx.classifyColumns(p, p.filterCols, &w.text, need, false, w); err != nil {
		return false, true, err
	}
	rows, err := p.selectRows(ctx, nil, false, w)
	if err == nil {
		err = w.eval.firstError()
	}
	return len(rows) != 0, true, err
}
