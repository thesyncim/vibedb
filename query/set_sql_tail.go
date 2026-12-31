package query

import (
	"errors"
	"fmt"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func tryFoldSetGroupSelect(expr *sqlast.SetExpr) (*sqlast.SelectStmt, bool) {
	t := expr.Tail
	if t == nil || t.FetchWithTies || t.Limit == nil || expr.Child == nil ||
		expr.Child.Kind != sqlast.SetSelectExpr || expr.Child.Select == nil || expr.Child.Select.Set != nil {
		return nil, false
	}
	sel := expr.Child.Select
	if sel.ParamBase != expr.ParamBase || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.FetchWithTies() || sel.LockMode != sqlast.RowLockNone ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.GroupBy) != 0 || sel.Distinct || len(sel.Windows) != 0 || sel.Having != nil || sel.Where == nil {
		return nil, false
	}
	orderBy := make([]sqlast.OrderTerm, 0, len(t.OrderBy))
	for i := range t.OrderBy {
		term, colIdx := &t.OrderBy[i], -1
		if term.Output > 0 && term.Output <= len(sel.Columns) {
			colIdx = term.Output - 1
		} else if term.Output == 0 {
			for j := range sel.Columns {
				c := &sel.Columns[j]
				name := c.Alias
				if name == "" && c.Path != nil && len(c.Path.Segments) > 0 {
					name = c.Path.Segments[len(c.Path.Segments)-1].Key
				}
				if name == term.Name {
					if colIdx >= 0 {
						return nil, false
					}
					colIdx = j
				}
			}
		}
		if colIdx < 0 {
			return nil, false
		}
		col := &sel.Columns[colIdx]
		if col.Path == nil || col.Scalar != nil || col.Agg != sqlast.AggNone || col.Window != nil || col.Path.MergedUsing != 0 {
			return nil, false
		}
		orderBy = append(orderBy, sqlast.OrderTerm{Path: col.Path, Desc: term.Desc, Nulls: term.Nulls, Pos: term.Pos})
	}
	rebase := func(o *sqlast.Operand) *sqlast.Operand {
		if o == nil {
			return nil
		}
		cp := *o
		if cp.Kind == sqlast.OperandParam {
			if cp.Ordinal < expr.ParamBase {
				return nil
			}
			cp.Ordinal -= expr.ParamBase
		}
		return &cp
	}
	merged := *sel
	merged.OrderBy, merged.Params, merged.ParamBase = orderBy, expr.Params, expr.ParamBase
	if merged.Limit = rebase(t.Limit); merged.Limit == nil {
		return nil, false
	}
	if t.Offset != nil {
		if merged.Offset = rebase(t.Offset); merged.Offset == nil {
			return nil, false
		}
	}
	return &merged, true
}

func (r *statementSetSQL) observeRunner(runner setStatementRunner) {
	collection := runner.Table()
	if collection != "" && r.driving == "" {
		r.driving = collection
	} else if collection != "" && collection != r.driving {
		r.requiresCatalog = true
	}
	var runnerCatalog, runnerDirect, runnerGenJoin bool
	var runnerJoins int
	switch v := runner.(type) {
	case *Statement:
		runnerCatalog = v.RequiresCatalog()
		runnerJoins = v.NumJoins()
		runnerDirect = v.UsesDirectCatalogExecution()
		runnerGenJoin = v.UsesGeneralizedRelationJoin()
	case *statementSetSQL:
		runnerCatalog = v.requiresCatalog
		runnerJoins = v.joins
		runnerDirect = v.directCatalog
		runnerGenJoin = v.generalizedJoin
	}
	r.requiresCatalog = r.requiresCatalog || runnerCatalog
	r.joins += runnerJoins
	r.generalizedJoin = r.generalizedJoin || runnerGenJoin
	// A set can route multiple ordinary single-table leaves from one
	// durable catalog even though none of those leaves requires a catalog by
	// itself. A leaf that does require one is different: it must itself be a
	// direct durable consumer. In particular, a legacy projected join requires
	// coherence but still needs the driver's heap adapter; allowing a surrounding
	// set to erase that fact routes fan-out into the semi-join-only file backend.
	r.directBlocked = r.directBlocked || runnerCatalog && !runnerDirect
	r.directCatalog = (r.requiresCatalog || r.generalizedJoin) && !r.directBlocked
}

func (r *statementSetSQL) prepareTail() error {
	columns := len(r.descriptor.names)
	r.ordinalSpec = make([]string, columns)
	for column := 0; column < columns; column++ {
		start := len(r.specData)
		r.specData = strconv.AppendInt(r.specData, int64(column), 10)
		r.ordinalSpec[column] = byteview.String(
			r.specData[start:len(r.specData):len(r.specData)],
		)
	}
	standins := make([]any, r.params)
	for i := range standins {
		standins[i] = int64(0)
	}
	if err := r.bindTail(standins); err != nil {
		return err
	}
	r.tailCached = r.tail.Params == 0
	return nil
}

func (r *statementSetSQL) bindTail(args []any) error {
	if r.tail == nil {
		return nil
	}
	if len(args) != r.params {
		return fmt.Errorf(
			"query: set tail has %d placeholder(s) and %d argument(s) were bound",
			r.params, len(args),
		)
	}
	if r.tailCached && r.tailBound {
		return nil
	}
	offset, limit, hasLimit := 0, 0, false
	if r.tail.Offset != nil {
		value, err := r.tailCount(*r.tail.Offset, args, "OFFSET")
		if err != nil {
			return err
		}
		offset = value
	}
	if r.tail.Limit != nil {
		value, err := r.tailCount(*r.tail.Limit, args, "LIMIT")
		if err != nil {
			return err
		}
		limit, hasLimit = value, true
	}
	if r.subqueryCap != 0 && (!hasLimit || limit > int(r.subqueryCap)) {
		limit, hasLimit = int(r.subqueryCap), true
	}

	c := &r.tailCompiler
	c.rewind()
	c.prepare(&r.tailQuery)
	for column, spec := range r.ordinalSpec {
		r.tailQuery.columns = append(r.tailQuery.columns, Column{
			spec: spec, header: r.descriptor.names[column],
		})
	}
	for i := range r.tail.OrderBy {
		term := &r.tail.OrderBy[i]
		ordinal := term.Output - 1
		if term.Output == 0 {
			ordinal = -1
			matches := 0
			for candidate := range r.descriptor.names {
				if r.descriptor.names[candidate] == term.Name {
					ordinal = candidate
					matches++
				}
			}
			if matches != 1 {
				return &RelationColumnError{
					Relation: "set expression", Column: term.Name,
					Matches: matches, Pos: term.Pos,
				}
			}
		}
		if ordinal < 0 || ordinal >= len(r.ordinalSpec) {
			return &RelationColumnError{
				Relation: "set expression", Column: term.Name,
				Matches: 0, Pos: term.Pos,
			}
		}
		direction := sqlOrderDirection(term.Desc, term.Nulls)
		var sem semanticOrder
		if ordinal < len(r.descriptor.schema) {
			switch r.descriptor.schema[ordinal].Representation {
			case OutputSQLInterval:
				sem = semanticInterval
			case OutputSQLTimeTZ:
				sem = semanticTimeTZ
			}
		}
		r.tailQuery.orderBy = append(r.tailQuery.orderBy, orderSpec{
			path: r.ordinalSpec[ordinal], dir: direction, sem: sem,
		})
	}
	if hasLimit && !r.tail.FetchWithTies {
		bound := offset + limit
		if bound < offset {
			bound = math.MaxInt
		}
		r.tailQuery.limit, r.tailQuery.hasLimit = bound, true
	}
	p, err := c.compilePlan(&r.tailQuery)
	if err != nil {
		_ = c.fail(&r.tailQuery, err)
		return err
	}
	r.tailQuery.built = c.outcome(p, nil)
	r.offset, r.limit, r.hasLimit = offset, limit, hasLimit
	if r.tail.FetchWithTies {
		r.runtime.cursor.offset = 0
		r.runtime.cursor.limit = 0
		r.runtime.cursor.hasLimit = false
	} else {
		r.runtime.cursor.offset = offset
		r.runtime.cursor.limit = limit
		r.runtime.cursor.hasLimit = hasLimit
	}
	r.runtime.cursor.driverLimit = false
	r.tailBound = true
	return nil
}

func (r *statementSetSQL) tailCount(
	operand sqlast.Operand,
	args []any,
	clause string,
) (int, error) {
	if operand.Kind == sqlast.OperandParam {
		ordinal := operand.Ordinal - r.rangeBase
		if ordinal < 0 || ordinal >= len(args) {
			return 0, fmt.Errorf("query: invalid %s placeholder range", clause)
		}
		operand.Ordinal = ordinal
	}
	return rowCount(&operand, args, clause)
}

func (r *statementSetSQL) consumePreparedSetResult(
	runtime *setStatementRuntime,
	result SetTreeResult,
	cancel *CancelFlag,
) error {
	if err := r.bindTail(runtime.args); err != nil {
		return err
	}
	if err := cancel.err(); err != nil {
		return err
	}
	stats := runtime.parent.Stats
	if err := r.tailQuery.runInto(
		runtime.parent, result.relation.source(), nil, nil,
	); err != nil {
		return err
	}
	if r.tail.FetchWithTies && r.hasLimit {
		r.trimResultWithTies(&runtime.parent.Result)
	}
	runtime.parent.Stats.mergeSetStatement(stats)
	return cancel.err()
}

func (r *statementSetSQL) trimResultWithTies(res *Result) {
	first := min(r.offset, res.RowCount)
	last := first + min(r.limit, res.RowCount-first)
	if last > first && last < res.RowCount {
		for last < res.RowCount && r.compareSetTailOrderRows(res, last-1, last) == 0 {
			last++
		}
	}
	rows := last - first
	for col := range res.Columns {
		if first == 0 {
			res.Columns[col].Cells = res.Columns[col].Cells[:rows]
		} else {
			copy(res.Columns[col].Cells, res.Columns[col].Cells[first:last])
			res.Columns[col].Cells = res.Columns[col].Cells[:rows]
		}
	}
	res.RowCount = rows
}

func (r *statementSetSQL) compareSetTailOrderRows(res *Result, a, b int) int {
	var scratchA, scratchB [64]byte
	bufA, bufB := scratchA[:0], scratchB[:0]
	for i := range r.tailQuery.orderBy {
		spec := &r.tailQuery.orderBy[i]
		col, err := strconv.Atoi(spec.path)
		if err != nil || col < 0 || col >= len(res.Columns) {
			continue
		}
		sa := scalarFromResultCell(res.Columns[col].Cells[a], &bufA)
		sb := scalarFromResultCell(res.Columns[col].Cells[b], &bufB)
		if cmp := compareOrderedScalarSemantic(spec.sem, sa, sb, spec.dir); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func (r *statementSetSQL) Columns() []string {
	if r == nil || r.descriptor == nil {
		return nil
	}
	return r.descriptor.Columns()
}

func (r *statementSetSQL) NumParams() int {
	if r == nil {
		return 0
	}
	return r.params
}

func (r *statementSetSQL) Table() string {
	if r == nil || r.descriptor == nil {
		return ""
	}
	return r.descriptor.driving
}

func (r *statementSetSQL) AppendSchema(dst []OutputColumn) []OutputColumn {
	if r == nil || r.descriptor == nil {
		return dst
	}
	return r.descriptor.AppendSchema(dst)
}

// A grouped SQL set runner resolves its own heterogeneous leaves from the
// caller's statement-wide source. Treating it as one physical leaf would bind
// the group's empty/independent or distinct driving name twice.
func (*statementSetSQL) setStatementSourceIndependent() {}

func (r *statementSetSQL) runIntoFrame(
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
) (Cursor, error) {
	if intermediateResource == "" {
		return r.runtime.runIntoFrame(parent, src, args, frame)
	}
	parent.Options.ResultRows = -1
	remaining := frame.intermediate.remaining()
	if remaining == 0 {
		return Cursor{}, &IntermediateBudgetError{
			Resource: intermediateResource,
			Bytes:    saturatedBytes(frame.intermediate.used, 1),
			Limit:    frame.intermediate.limit,
		}
	}
	parent.Options.ResultBytes = remaining
	cursor, err := r.runtime.runIntoFrame(parent, src, args, frame)
	if err != nil {
		err = translateSetIntermediateError(err, frame, remaining, intermediateResource)
	}
	return cursor, err
}

func (r *statementSetSQL) releaseRelations(*statementFrame) {}

func (r *statementSetSQL) Release() {
	if r == nil {
		return
	}
	r.runtime.Release()
	for i := range r.leaves {
		r.leaves[i].stmt.Release()
	}
	for i := range r.values {
		r.values[i].runner.Release()
	}
	for i := range r.groups {
		r.groups[i].runner.Release()
	}
	r.tailCompiler.release()
	*r = statementSetSQL{}
}

func (r *statementSetSQL) bindForExplain(args []any) error {
	if r == nil || len(args) != r.params {
		return queryExplainError("query: explain argument count does not match set expression")
	}
	for source := range r.sourceOrder {
		runner, base := r.sourceRunner(source)
		local := base - r.rangeBase
		count := runner.NumParams()
		if local < 0 || count < 0 || local > len(args) || count > len(args)-local {
			return fmt.Errorf("query: invalid set leaf explain placeholder range")
		}
		switch leaf := runner.(type) {
		case *Statement:
			if err := leaf.bind(args[local : local+count]); err != nil {
				return err
			}
			if err := leaf.bindFusedExplain(args[local : local+count]); err != nil {
				return err
			}
		case *statementSetSQL:
			if err := leaf.bindForExplain(args[local : local+count]); err != nil {
				return err
			}
		case *setSQLValuesRunner:
			if err := leaf.bindForExplain(args[local : local+count]); err != nil {
				return err
			}
		}
	}
	return r.bindTail(args)
}

func (s *Statement) setSQL() *statementSetSQL {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.set
}

// UsesDirectCatalogExecution reports that the prepared relation pipeline can
// consume a coherent durable catalog without the driver's heap fallback.
func (s *Statement) UsesDirectCatalogExecution() bool {
	return s.catalogCapabilities(0).direct
}

func translateSetIntermediateError(
	err error,
	frame *statementFrame,
	limit int64,
	resource string,
) error {
	var resultErr *ResultBudgetError
	if errors.As(err, &resultErr) && resultErr.ByteLimit == limit {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    saturatedBytes(frame.intermediate.used, resultErr.Bytes),
			Limit:    frame.intermediate.limit,
		}
	}
	return err
}
