package driver

import (
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

// TransitionAggregates holds one constant-sized accumulator per aggregate
// expression, owned by a single statement invocation, never by its catalog.
type TransitionAggregates struct {
	slots []transitionValue
	args  []any
}

type transitionValue struct {
	count           int64
	integer         int64
	sum, correction float64
	decimal         bool
}

// Reset releases unusually wide aggregate frames before caching or pooling.
// At most 64 slots and 64 borrowed argument headers survive the call.
func (a *TransitionAggregates) Reset() {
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
		if m.Triggers[i].matchesEvent(event) && aggregateProgram(m, i) != nil {
			return true
		}
	}
	return false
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
	for i := range m.Triggers {
		if !m.Triggers[i].matchesEvent(event) {
			continue
		}
		prog := aggregateProgram(m, i)
		if prog == nil {
			continue
		}
		values := a.values(start, len(prog.fn.Aggregates))
		start += len(values)
		if len(prog.fn.Columns) == 0 {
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
		if err := observeProjection(values, &m.compiledConstraintsFor().checks[i], src); err != nil {
			return err
		}
	}
	return nil
}

func observeProjection(values []transitionValue, c *compiledCheckConstraint, src []byte) error {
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
	for i, spec := range c.action.fn.Aggregates {
		if spec.Input < 0 {
			values[i].count++
			continue
		}
		cell := cur.Cell(spec.Input)
		if cell.IsNull() {
			continue
		}
		if err := values[i].add(spec.Name, cell); err != nil {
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
		if !ok && len(cell.Payload()) > 0 && !strings.ContainsAny(string(cell.Payload()), ".eE") {
			var err error
			n, err = strconv.ParseInt(string(cell.Payload()), 10, 64)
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
	values := a.values(start, n)
	if cap(a.args) < n {
		a.args = make([]any, n)
	}
	args := a.args[:n]
	defer clear(args)
	for i, spec := range p.fn.Aggregates {
		v := &values[i]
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
	fn.InsertSQL += " VALUES (?" + strings.Repeat(",?", len(fn.Aggregates)-1) + ")"
	a.insert, check.runner.compileErr = ast.ParseStatement(fn.InsertSQL)
	if check.runner.compileErr == nil && len(fn.Columns) > 0 {
		initImageProjection(check, fn)
	}
}
