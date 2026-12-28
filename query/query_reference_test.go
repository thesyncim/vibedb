package query

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"
)

// --- naive reference executor ---------------------------------------------

func decodeDocs(t testing.TB, docs [][]byte) []any {
	t.Helper()
	out := make([]any, len(docs))
	for i, d := range docs {
		dec := json.NewDecoder(strings.NewReader(string(d)))
		dec.UseNumber()
		if err := dec.Decode(&out[i]); err != nil {
			t.Fatalf("decode %s: %v", d, err)
		}
	}
	return out
}

// referenceRun uses decoded documents, math/big comparisons, and linear
// grouping independently of the executor. Join tests supply a nested-loop
// filter to the same projection, aggregation, ordering, and limit logic.
func (q *Query) referenceRun(docs []any, joined func(doc any) bool) refResult {
	grouped := len(q.groupBy) > 0
	hasAgg := false
	for _, c := range q.columns {
		if c.isAggregate() {
			hasAgg = true
		}
	}
	singleRow := hasAgg && !grouped

	var selected []int
	for i := range docs {
		if q.hasWhere && !refEval(q.where, docs[i]) {
			continue
		}
		if joined != nil && !joined(docs[i]) {
			continue
		}
		selected = append(selected, i)
	}

	headers := make([]string, len(q.columns))
	for i, c := range q.columns {
		headers[i] = c.header
	}

	switch {
	case grouped:
		return q.refGrouped(docs, selected, headers)
	case singleRow:
		return q.refAggregate(docs, selected, headers)
	default:
		return q.refProjection(docs, selected, headers)
	}
}

type refResult struct {
	headers []string
	rows    [][]refCell
}

type refCell struct {
	kind ValueType
	b    bool
	num  string // exact spelling for a projected number
	numF float64
	agg  bool // computed number (compare by float64)
	s    string
	raw  []byte
}

func (q *Query) refProjection(docs []any, selected []int, headers []string) refResult {
	res := refResult{headers: headers}
	type row struct {
		cells []refCell
		order []refScalar
	}
	rows := make([]row, 0, len(selected))
	for _, i := range selected {
		cells := make([]refCell, len(q.columns))
		for c, col := range q.columns {
			cells[c] = refCellFromScalar(refClassify(refResolve(col.spec, docs[i])))
		}
		rows = append(rows, row{cells: cells, order: q.refOrderKeys(docs[i])})
	}
	idx := stableOrder(len(rows), func(a, b int) int { return q.refCompareOrder(rows[a].order, rows[b].order) })
	idx = q.refApplyLimit(idx)
	for _, i := range idx {
		res.rows = append(res.rows, rows[i].cells)
	}
	return res
}

func (q *Query) refAggregate(docs []any, selected []int, headers []string) refResult {
	accs := make([]refAcc, len(q.columns))
	for _, i := range selected {
		q.refAccumulate(accs, docs[i])
	}
	res := refResult{headers: headers}
	cells := q.refAggregateCells(accs, nil)
	idx := q.refApplyLimit([]int{0})
	if len(idx) == 1 {
		res.rows = append(res.rows, cells)
	}
	return res
}

func (q *Query) refGrouped(docs []any, selected []int, headers []string) refResult {
	type grp struct {
		keys []refScalar // parallel to q.groupBy
		accs []refAcc
	}
	var groups []*grp
	findGroup := func(keys []refScalar) *grp {
		for _, g := range groups {
			same := true
			for k := range keys {
				if refCompare(g.keys[k], keys[k]) != 0 {
					same = false
					break
				}
			}
			if same {
				return g
			}
		}
		g := &grp{keys: keys, accs: make([]refAcc, len(q.columns))}
		groups = append(groups, g)
		return g
	}
	for _, i := range selected {
		keys := make([]refScalar, len(q.groupBy))
		for k, gp := range q.groupBy {
			keys[k] = refClassify(refResolve(gp, docs[i]))
		}
		g := findGroup(keys)
		q.refAccumulate(g.accs, docs[i])
	}

	res := refResult{headers: headers}
	type row struct {
		cells []refCell
		order []refScalar
	}
	var rows []row
	for _, g := range groups {
		cells := q.refAggregateCells(g.accs, g.keys)
		order := make([]refScalar, len(q.orderBy))
		for oi, o := range q.orderBy {
			order[oi] = g.keys[q.refGroupIndex(o.path)]
		}
		rows = append(rows, row{cells: cells, order: order})
	}
	idx := stableOrder(len(rows), func(a, b int) int { return q.refCompareOrder(rows[a].order, rows[b].order) })
	idx = q.refApplyLimit(idx)
	for _, i := range idx {
		res.rows = append(res.rows, rows[i].cells)
	}
	return res
}

// refAcc mirrors aggAcc.
type refAcc struct {
	count int
	n     int
	sum   float64
	min   float64
	max   float64
}

func (q *Query) refAccumulate(accs []refAcc, doc any) {
	for c, col := range q.columns {
		switch col.agg {
		case aggCount:
			if col.spec == "" {
				accs[c].count++
				continue
			}
			value, resolved := refResolve(col.spec, doc)
			if resolved && value != nil {
				accs[c].count++
			}
		case aggSum, aggAvg, aggMin, aggMax:
			f, ok := refNumber(refResolve(col.spec, doc))
			if !ok {
				continue
			}
			a := &accs[c]
			if a.n == 0 {
				a.min, a.max = f, f
			} else {
				if f < a.min {
					a.min = f
				}
				if f > a.max {
					a.max = f
				}
			}
			a.sum += f
			a.n++
		}
	}
}

func (q *Query) refAggregateCells(accs []refAcc, keys []refScalar) []refCell {
	cells := make([]refCell, len(q.columns))
	for c, col := range q.columns {
		if keys != nil && col.agg == aggNone {
			cells[c] = refCellFromScalar(keys[q.refGroupIndex(col.spec)])
			continue
		}
		cells[c] = refAggCell(col, accs[c])
	}
	return cells
}

func refAggCell(col Column, a refAcc) refCell {
	switch col.agg {
	case aggCount:
		return refCell{kind: TypeNumber, agg: true, numF: float64(a.count)}
	case aggSum:
		return refNumericOrNull(a.n, a.sum)
	case aggAvg:
		if a.n == 0 {
			return refCell{kind: TypeNull}
		}
		return refCell{kind: TypeNumber, agg: true, numF: a.sum / float64(a.n)}
	case aggMin:
		return refNumericOrNull(a.n, a.min)
	default: // aggMax
		return refNumericOrNull(a.n, a.max)
	}
}

func refNumericOrNull(n int, v float64) refCell {
	if n == 0 {
		return refCell{kind: TypeNull}
	}
	return refCell{kind: TypeNumber, agg: true, numF: v}
}

func (q *Query) refGroupIndex(path string) int {
	for i, g := range q.groupBy {
		if g == path {
			return i
		}
	}
	return 0
}

func (q *Query) refOrderKeys(doc any) []refScalar {
	keys := make([]refScalar, len(q.orderBy))
	for i, o := range q.orderBy {
		keys[i] = refClassify(refResolve(o.path, doc))
	}
	return keys
}

func (q *Query) refCompareOrder(a, b []refScalar) int {
	for i, o := range q.orderBy {
		c := refCompare(a[i], b[i])
		if o.dir == Desc || o.dir == DescNullsLast {
			c = -c
		}
		// Place NULL as each direction says, whatever refCompare makes of it.
		aNull, bNull := a[i].kind == kindNull, b[i].kind == kindNull
		if aNull != bNull {
			nullFirst := o.dir == Desc || o.dir == AscNullsFirst
			c = 1
			if aNull == nullFirst {
				c = -1
			}
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

func (q *Query) refApplyLimit(idx []int) []int {
	if q.hasLimit && len(idx) > q.limit {
		return idx[:q.limit]
	}
	return idx
}

// stableOrder returns the indices 0..n-1 stably sorted by cmp.
func stableOrder(n int, cmp func(a, b int) int) []int {
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	// insertion sort: stable and adequate for the small reference sets.
	for i := 1; i < n; i++ {
		for j := i; j > 0 && cmp(idx[j-1], idx[j]) > 0; j-- {
			idx[j-1], idx[j] = idx[j], idx[j-1]
		}
	}
	return idx
}

// --- reference scalar model ------------------------------------------------

type refScalar struct {
	kind    scalarKind
	present bool
	b       bool
	num     string
	s       string
	raw     []byte
}

func refResolve(spec string, doc any) (any, bool) {
	if spec == "" {
		return doc, true
	}
	if spec[0] == '/' {
		return refResolvePointer(strings.Split(spec[1:], "/"), doc, true)
	}
	segs := strings.Split(spec, ".")
	if len(segs) == 1 {
		m, ok := doc.(map[string]any)
		if !ok {
			return nil, false
		}
		v, ok := m[spec]
		return v, ok
	}
	return refResolvePointer(segs, doc, false)
}

func refResolvePointer(tokens []string, doc any, escaped bool) (any, bool) {
	cur := doc
	for _, tok := range tokens {
		if escaped {
			tok = strings.ReplaceAll(strings.ReplaceAll(tok, "~1", "/"), "~0", "~")
		}
		switch c := cur.(type) {
		case map[string]any:
			v, ok := c[tok]
			if !ok {
				return nil, false
			}
			cur = v
		case []any:
			idx, err := strconv.Atoi(tok)
			if err != nil || idx < 0 || idx >= len(c) {
				return nil, false
			}
			cur = c[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func refClassify(v any, present bool) refScalar {
	if !present {
		return refScalar{kind: kindNull, present: false}
	}
	switch x := v.(type) {
	case nil:
		return refScalar{kind: kindNull, present: true}
	case bool:
		return refScalar{kind: kindBool, present: true, b: x}
	case json.Number:
		return refScalar{kind: kindNumber, present: true, num: string(x)}
	case string:
		return refScalar{kind: kindString, present: true, s: x}
	default:
		raw, _ := json.Marshal(x)
		return refScalar{kind: kindContainer, present: true, raw: raw}
	}
}

func refPresent(v any, present bool) bool { return present }

func refNumber(v any, present bool) (float64, bool) {
	if !present {
		return 0, false
	}
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	if err != nil {
		return 0, false
	}
	return f, true
}

func refCompare(a, b refScalar) int {
	if a.kind != b.kind {
		if a.kind < b.kind {
			return -1
		}
		return 1
	}
	switch a.kind {
	case kindNull:
		return 0
	case kindBool:
		switch {
		case a.b == b.b:
			return 0
		case !a.b:
			return -1
		default:
			return 1
		}
	case kindNumber:
		ra := ratOf(a.num)
		rb := ratOf(b.num)
		return ra.Cmp(rb)
	case kindString:
		return strings.Compare(a.s, b.s)
	default:
		return strings.Compare(string(a.raw), string(b.raw))
	}
}

func ratOf(s string) *big.Rat {
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		panic("reference: bad number " + s)
	}
	return r
}

func refEval(p Predicate, doc any) bool {
	switch p.kind {
	case predCmp:
		cell := refClassify(refResolve(p.path, doc))
		if cell.kind == kindNull {
			return false
		}
		lit := refClassify(refLiteralValue(p.value))
		c := refCompare(cell, lit)
		switch p.op {
		case Eq:
			return c == 0
		case Ne:
			return c != 0
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		default:
			return c >= 0
		}
	case predIn:
		// The reference walks the alternatives linearly and compares with its
		// own comparator, so it is a genuine independent check of both the
		// compiled binary search and the OR-to-membership rewrite.
		cell := refClassify(refResolve(p.path, doc))
		if cell.kind == kindNull {
			return false
		}
		for _, v := range p.values {
			if refCompare(cell, refClassify(refLiteralValue(v))) == 0 {
				return true
			}
		}
		return false
	case predExists:
		return refPresent(refResolve(p.path, doc))
	case predIsNull:
		return refClassify(refResolve(p.path, doc)).kind == kindNull
	case predAnd:
		for _, k := range p.kids {
			if !refEval(k, doc) {
				return false
			}
		}
		return true
	case predOr:
		for _, k := range p.kids {
			if refEval(k, doc) {
				return true
			}
		}
		return false
	case predNot:
		return !refEval(p.kids[0], doc)
	case predContains:
		ok, err := vibejson.RawContains(mustResolveRaw(p.path, doc), []byte(p.json))
		return ok && err == nil
	default:
		return false
	}
}

// mustResolveRaw re-encodes a resolved value to JSON for the containment
// reference; only the targeted containment test reaches it.
func mustResolveRaw(path string, doc any) []byte {
	v, ok := refResolve(path, doc)
	if !ok {
		return nil
	}
	raw, _ := json.Marshal(v)
	return raw
}

func refLiteralValue(value any) (any, bool) {
	switch v := value.(type) {
	case bool:
		return v, true
	case string:
		return v, true
	case int:
		return json.Number(strconv.FormatInt(int64(v), 10)), true
	case int8:
		return json.Number(strconv.FormatInt(int64(v), 10)), true
	case int16:
		return json.Number(strconv.FormatInt(int64(v), 10)), true
	case int32:
		return json.Number(strconv.FormatInt(int64(v), 10)), true
	case int64:
		return json.Number(strconv.FormatInt(v, 10)), true
	case uint, uint8, uint16, uint32, uint64:
		return json.Number(fmt.Sprintf("%d", v)), true
	case float32:
		return json.Number(strconv.FormatFloat(float64(v), 'g', -1, 64)), true
	case float64:
		return json.Number(strconv.FormatFloat(v, 'g', -1, 64)), true
	default:
		return nil, false
	}
}

func refCellFromScalar(s refScalar) refCell {
	switch s.kind {
	case kindNull:
		return refCell{kind: TypeNull}
	case kindBool:
		return refCell{kind: TypeBool, b: s.b}
	case kindNumber:
		f, _ := ratOf(s.num).Float64()
		return refCell{kind: TypeNumber, num: s.num, numF: f}
	case kindString:
		return refCell{kind: TypeString, s: s.s}
	default:
		return refCell{kind: TypeJSON, raw: s.raw}
	}
}

// --- comparison ------------------------------------------------------------

func compareResults(got Result, want refResult) string {
	if len(got.Columns) != len(want.headers) {
		return fmt.Sprintf("column count: got %d want %d", len(got.Columns), len(want.headers))
	}
	for c := range got.Columns {
		if got.Columns[c].Header != want.headers[c] {
			return fmt.Sprintf("column %d header: got %q want %q", c, got.Columns[c].Header, want.headers[c])
		}
	}
	if got.RowCount != len(want.rows) {
		return fmt.Sprintf("row count: got %d want %d\n%s\n%s", got.RowCount, len(want.rows), dumpResult(got), dumpRef(want))
	}
	for r := 0; r < got.RowCount; r++ {
		for c := range got.Columns {
			if diff := compareCell(got.Columns[c].Cells[r], want.rows[r][c]); diff != "" {
				return fmt.Sprintf("row %d col %q: %s\n%s\n%s", r, got.Columns[c].Header, diff, dumpResult(got), dumpRef(want))
			}
		}
	}
	return ""
}

func compareCell(g Cell, w refCell) string {
	if g.Kind() != w.kind {
		return fmt.Sprintf("kind: got %v want %v", g.Kind(), w.kind)
	}
	switch w.kind {
	case TypeNull:
		return ""
	case TypeBool:
		gb, _ := g.Bool()
		if gb != w.b {
			return fmt.Sprintf("bool: got %v want %v", gb, w.b)
		}
	case TypeNumber:
		gf, _ := g.Float64()
		if w.agg {
			if gf != w.numF {
				return fmt.Sprintf("number(agg): got %v want %v", gf, w.numF)
			}
			return ""
		}
		if ratOf(string(g.JSON())).Cmp(ratOf(w.num)) != 0 {
			return fmt.Sprintf("number: got %s want %s", g.JSON(), w.num)
		}
	case TypeString:
		gs, _ := g.Text()
		if gs != w.s {
			return fmt.Sprintf("string: got %q want %q", gs, w.s)
		}
	case TypeJSON:
		if !jsonEqual(g.JSON(), w.raw) {
			return fmt.Sprintf("json: got %s want %s", g.JSON(), w.raw)
		}
	}
	return ""
}

func jsonEqual(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	xb, _ := json.Marshal(x)
	yb, _ := json.Marshal(y)
	return string(xb) == string(yb)
}

func dumpResult(r Result) string {
	var b strings.Builder
	b.WriteString("got: ")
	for c := range r.Columns {
		fmt.Fprintf(&b, "[%s]", r.Columns[c].Header)
	}
	b.WriteByte('\n')
	for row := 0; row < r.RowCount; row++ {
		for c := range r.Columns {
			fmt.Fprintf(&b, "%s ", r.Columns[c].Cells[row])
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func dumpRef(r refResult) string {
	var b strings.Builder
	b.WriteString("want:\n")
	for _, row := range r.rows {
		for _, c := range row {
			switch c.kind {
			case TypeNumber:
				if c.agg {
					fmt.Fprintf(&b, "%v ", c.numF)
				} else {
					fmt.Fprintf(&b, "%s ", c.num)
				}
			case TypeString:
				fmt.Fprintf(&b, "%q ", c.s)
			case TypeBool:
				fmt.Fprintf(&b, "%v ", c.b)
			case TypeNull:
				b.WriteString("null ")
			default:
				fmt.Fprintf(&b, "%s ", c.raw)
			}
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func jsonStrings(docs [][]byte) []string {
	out := make([]string, len(docs))
	for i, d := range docs {
		out[i] = string(d)
	}
	return out
}
