package driver

import (
	"bytes"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// TransitionAggregates owns state for one invocation. Aggregates use one
// accumulator per expression per distinct group. Joins can buffer row pairs.
type TransitionAggregates struct {
	joins      transitionJoinRows
	queries    transitionQueryRows
	groups     []*transitionGroups
	groupBytes int64
	slots      []transitionValue
	args       []any
}

type transitionValue struct {
	count           int64
	integer         int64
	sum, correction float64
	decimal         bool
}

// Reset releases unusually wide aggregate frames before caching or pooling.
// Group and join buffers have separate retention budgets.
func (a *TransitionAggregates) Reset() {
	a.joins.reset()
	a.queries.reset()
	a.resetGroups()
	if cap(a.slots) > 64 || cap(a.args) > 64 {
		*a = TransitionAggregates{}
		return
	}
	clear(a.slots)
	clear(a.args)
	a.slots = a.slots[:0]
	a.args = a.args[:0]
}

func (a *TransitionAggregates) values(start, n int) []transitionValue {
	if end := start + n; len(a.slots) < end {
		a.slots = append(a.slots, make([]transitionValue, end-len(a.slots))...)
	}
	return a.slots[start : start+n]
}

// HasTransitionAggregates allows gateways to skip allocating state for ordinary writes.
func (c *ClusterTableConstraints) HasTransitionAggregates(event ast.TriggerEvent) bool {
	return c != nil && hasTransitionAggregates(c.meta, event)
}
func hasTransitionAggregates(m *tableMeta, event ast.TriggerEvent) bool {
	if m == nil {
		return false
	}
	for i := range m.Triggers {
		if m.Triggers[i].matchesEvent(event) && (aggregateProgram(m, i) != nil || bufferedJoin(m, i) || queryTransition(m, i)) {
			return true
		}
	}
	return false
}

func queryTransition(m *tableMeta, i int) bool {
	if !m.Triggers[i].Transition {
		return false
	}
	a := m.compiledConstraintsFor().checks[i].action
	return a != nil && a.transition != nil
}

func aggregateProgram(m *tableMeta, i int) *triggerProgram {
	if !m.Triggers[i].Transition {
		return nil
	}
	a := m.compiledConstraintsFor().checks[i].action
	if a == nil || a.fn == nil || len(a.fn.Aggregates) == 0 {
		return nil
	}
	return a
}

// Observe consumes one affected row. Input slices need not survive the call.
func (a *TransitionAggregates) Observe(c *ClusterTableConstraints, event ast.TriggerEvent, doc, old []byte) error {
	if c == nil || c.meta == nil {
		return nil
	}
	return a.observe(c.meta, event, doc, old)
}

func (a *TransitionAggregates) observe(m *tableMeta, event ast.TriggerEvent, doc, old []byte) error {
	start := 0
	// All query plans see the same two transition relations. Capture each
	// source row once, even when several statement triggers consume it.
	captured := false
	for i := range m.Triggers {
		if !m.Triggers[i].matchesEvent(event) {
			continue
		}
		if queryTransition(m, i) {
			if !captured {
				if err := a.queries.observe(doc, old); err != nil {
					return err
				}
				captured = true
			}
			continue
		}
		if bufferedJoin(m, i) {
			if err := a.joins.observe(m, i, doc, old); err != nil {
				return err
			}
			continue
		}
		prog := aggregateProgram(m, i)
		if prog == nil {
			continue
		}
		offset := start
		start += len(prog.fn.Aggregates)
		if len(prog.fn.Columns) == 0 {
			values := a.values(offset, len(prog.fn.Aggregates))
			for j := range values {
				values[j].count++
			}
			continue
		}
		src := doc
		if prog.fn.Transition == "old" {
			src = old
		}
		if len(src) == 0 {
			return errTriggerShape
		}
		if err := a.observeProjection(offset, &m.compiledConstraintsFor().checks[i], src); err != nil {
			return err
		}
	}
	return nil
}

func (a *TransitionAggregates) observeProjection(start int, c *compiledCheckConstraint, src []byte) error {
	r, err := c.runner.acquire()
	if err != nil {
		return err
	}
	defer c.runner.release(r)
	r.rawSrc.Bind(src)
	cur, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return err
	}
	if !cur.Next() {
		return errTriggerShape
	}
	fn := c.action.fn
	var values []transitionValue
	if len(fn.GroupBy) > 0 {
		if values, err = a.groupSet(start).observe(&cur, fn, &a.groupBytes); err != nil {
			return err
		}
	} else {
		values = a.values(start, len(fn.Aggregates))
	}
	for _, spec := range fn.Aggregates {
		if spec.Name == "" {
			continue
		}
		v := &values[0]
		values = values[1:]
		if spec.Input < 0 {
			v.count++
			continue
		}
		cell := cur.Cell(spec.Input)
		if cell.IsNull() {
			continue
		}
		if err := v.add(spec.Name, cell); err != nil {
			return err
		}
	}
	return nil
}

var errAggregateOverflow = &wasmFuncError{"22003", "transition aggregate exceeds numeric range"}

func (v *transitionValue) add(op string, cell query.Cell) error {
	v.count++
	if op == "COUNT" {
		return nil
	}
	if cell.Kind() != query.TypeNumber {
		return &wasmFuncError{"42804", "transition aggregate requires numeric values"}
	}
	if !v.decimal {
		n, ok := cell.Int64()
		if payload := cell.Payload(); !ok && len(payload) > 0 && bytes.IndexAny(payload, ".eE") < 0 {
			var err error
			n, err = strconv.ParseInt(byteview.String(payload), 10, 64)
			if err != nil {
				return errAggregateOverflow
			}
			ok = true
		}
		if ok {
			switch op {
			case "MIN":
				if v.count == 1 || n < v.integer {
					v.integer = n
				}
			case "MAX":
				if v.count == 1 || n > v.integer {
					v.integer = n
				}
			default:
				if n > 0 && v.integer > math.MaxInt64-n || n < 0 && v.integer < math.MinInt64-n {
					return errAggregateOverflow
				}
				v.integer += n
			}
			return nil
		}
		v.sum = float64(v.integer)
		v.decimal = true
	}
	x, ok := cell.Float64()
	if !ok || math.IsNaN(x) || math.IsInf(x, 0) {
		return errAggregateOverflow
	}
	switch op {
	case "MIN":
		if v.count == 1 || x < v.sum {
			v.sum = x
		}
	case "MAX":
		if v.count == 1 || x > v.sum {
			v.sum = x
		}
	default:
		y := x - v.correction
		total := v.sum + y
		if math.IsInf(total, 0) {
			return errAggregateOverflow
		}
		v.correction = (total - v.sum) - y
		v.sum = total
	}
	return nil
}

func (a *TransitionAggregates) emitAggregate(p *triggerProgram, start int, emit triggerEmitter) error {
	if a == nil || emit == nil || p.insert == nil {
		return errTriggerShape
	}
	n := len(p.fn.Aggregates)

	if cap(a.args) < n {
		a.args = make([]any, n)
	}
	args := a.args[:n]
	defer clear(args)
	if len(p.fn.GroupBy) == 0 {
		return emitAggregateRow(p, emit, args, a.values(start, n))
	}
	if start >= len(a.groups) || a.groups[start] == nil {
		return nil
	}
	g := a.groups[start]
	keys := g.keys
	for off := 0; off < len(g.values); off += g.width {
		for i, spec := range p.fn.Aggregates {
			if spec.Name == "" {
				args[i] = keys[0].argument(&g.slots[i], g.arena)
				keys = keys[1:]
			}
		}
		if err := emitAggregateRow(p, emit, args, g.values[off:off+g.width]); err != nil {
			return err
		}
	}
	return nil
}

func emitAggregateRow(p *triggerProgram, emit triggerEmitter, args []any, values []transitionValue) error {
	for i, spec := range p.fn.Aggregates {
		if spec.Name == "" {
			continue
		}
		v := &values[0]
		values = values[1:]
		switch {
		case spec.Name == "COUNT":
			args[i] = &v.count
		case v.count == 0:
			args[i] = nil
		case spec.Name == "AVG":
			if !v.decimal {
				v.sum = float64(v.integer)
			}
			v.sum /= float64(v.count)
			args[i] = &v.sum
		case v.decimal:
			args[i] = &v.sum
		default:
			args[i] = &v.integer
		}
	}
	return emit(p.insert, p.fn.InsertSQL, args)
}

func compileAggregate(check *compiledCheckConstraint, a *triggerProgram) {
	fn := a.fn
	if len(fn.Aggregates) == 0 {
		check.runner.compileErr = errTriggerShape
		return
	}
	fn.InsertSQL += " VALUES (?" + strings.Repeat(",?", len(fn.Aggregates)-1) + ")"
	a.insert, check.runner.compileErr = ast.ParseStatement(fn.InsertSQL)
	if check.runner.compileErr == nil && len(fn.Columns) > 0 {
		initImageProjection(check, fn)
	}
}
