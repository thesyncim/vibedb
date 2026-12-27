package query

import (
	"math"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Rough costs in nanoseconds that weigh a scan against index probes.
const (
	colProbeCost        = 4500 // finding and joining one row through an index
	colFusedPKProbeCost = 450  // batched 3-way INNER+LEFT exact-PK lookup join
	colFetchCost        = 3000 // reading one row that an index of the only table lists
	colMaskAggCost      = 300  // aggregating one matched row via fused mask scan (compileMaskSingleRowAgg)
	colLateCost         = 2000 // reading the late columns of one row of the result
	colNumberCost       = 8    // reading one number or boolean of a column
	colTextCost         = 60   // reading and numbering one string of a column
)

// exclusiveTextEqConst returns the constant expression when slot is a colText
// column that is read solely by OpEq/OpNe comparisons against that constant
// inside s.filter.preds (and never carried downstream).
func exclusiveTextEqConst(s *colSource, slot int) *colExpr {
	if s.block == nil || s.block.slots[slot].typ.kind != colText {
		return nil
	}
	for _, c := range s.filter.carry {
		if c == slot {
			return nil
		}
	}
	for _, semi := range s.filter.semis {
		for _, e := range semi.outer.exprs {
			if exprUsesSlot(e, slot) {
				return nil
			}
		}
	}
	var match *colExpr
	ok := true
	var visit func(e *colExpr)
	visit = func(e *colExpr) {
		if e == nil || !ok {
			return
		}
		if e.op == colOpCompare && (e.cmp == sqlast.OpEq || e.cmp == sqlast.OpNe) &&
			e.kids[0].op == colOpSlot && e.kids[0].slot == slot &&
			e.kids[1].op == colOpConst && e.kids[1].typ.kind == colText {
			if match == nil || match == e.kids[1] {
				match = e.kids[1]
				return
			}
			ok = false
			return
		}
		if e.op == colOpSlot && e.slot == slot {
			ok = false
			return
		}
		for _, kid := range e.kids {
			visit(kid)
		}
	}
	for _, p := range s.filter.preds {
		visit(p)
	}
	if !ok {
		return nil
	}
	return match
}

func exprUsesSlot(e *colExpr, slot int) bool {
	if e == nil {
		return false
	}
	if e.op == colOpSlot && e.slot == slot {
		return true
	}
	for _, kid := range e.kids {
		if exprUsesSlot(kid, slot) {
			return true
		}
	}
	return false
}

// cost estimates the time that scanning the columns of s takes.
func (b *colBlock) cost(s *colSource) uint64 {
	cost := uint64(0)
	for _, slot := range s.slots {
		switch b.slots[slot].typ.kind {
		case colText, colSpell:
			cost += colTextCost
		case colRow: // counted, not read
		default:
			cost += colNumberCost
		}
	}
	return cost * uint64(s.rows)
}

// prefersRows reports whether indexes reach so few rows that reading only those
// costs less than scanning columns. Every table must be reachable through an
// index, from a constant or from a table that is reached already.
func (b *colBlock) prefersRows(run *colRun) bool {
	if s := b.sources[0]; len(b.sources) == 1 && s.query != nil {
		for _, more := range s.more {
			if !more.prefersRows(run) {
				return false
			}
		}
		return s.query.prefersRows(run)
	}
	if len(b.scalars) != 0 {
		return false
	}
	scan, matches := uint64(0), uint64(math.MaxInt64)
	for _, s := range b.sources {
		if s.query != nil {
			return false
		}
		scan += b.cost(s)
	}
	reached := uint64(0)
	if len(b.sources) > 1 && !b.grouped() && b.limit.set && len(b.output.order) == 0 {
		// LIMIT stops the rows of the first table early, but not a hash table.
		reached, matches = 1, uint64(b.output.keep)
	}
	if run.ordered(b) {
		reached, matches = 1, uint64(b.output.keep)
	}
	for grew := true; grew; {
		grew = false
		for i, s := range b.sources {
			if reached&(1<<i) == 0 && run.reaches(b, s, reached) {
				reached |= 1 << i
				grew = true
			}
		}
	}
	if reached != 1<<len(b.sources)-1 {
		return false
	}
	for _, s := range b.semis {
		q := s.query
		if len(q.sources) != 1 || q.sources[0].query != nil || q.group != nil || s.inner.exprs[0].op != colOpSlot {
			return false
		}
		run.loadIndexes(q.sources[0].table)
		if !run.leads(q.slots[s.inner.exprs[0].slot].path) {
			return false
		}
		scan += q.cost(q.sources[0])
	}
	probeCost := uint64(colProbeCost)
	if b.fusedLeftPKProbeEligible(run) {
		probeCost = colFusedPKProbeCost
	}
	limit := scan / (probeCost * uint64(len(b.sources)+len(b.semis)))
	if len(b.sources)+len(b.semis) == 1 {
		fetchCost := uint64(colFetchCost)
		if b.maskSingleRowAggEligible() {
			fetchCost = colMaskAggCost
		}
		limit = scan / fetchCost
		if len(b.late) != 0 {
			// Both ways read the rows that stay, but the index reads all it finds.
			if limit = scan / (colFetchCost - colLateCost); b.output.keep >= 0 {
				limit = min(limit, (scan+colLateCost*uint64(b.output.keep))/colFetchCost)
			}
		}
	}
	for _, s := range b.sources {
		if matches <= limit {
			break
		}
		matches = min(matches, run.matches(b, s, limit))
	}
	return matches <= limit
}

// maskSingleRowAggEligible reports whether b is a single-table ungrouped
// aggregate matching runFileSmall's compileMaskSingleRowAgg fused mask-scan
// path (only COUNT/integer SUM over conjunctive simple predicates, with no
// HAVING, ORDER BY, LIMIT, OFFSET, or late columns).
func (b *colBlock) maskSingleRowAggEligible() bool {
	if len(b.sources) != 1 || len(b.semis) != 0 || len(b.late) != 0 ||
		b.group == nil || len(b.group.keys.exprs) != 0 ||
		len(b.group.aggs) == 0 || len(b.group.aggs) > 8 ||
		len(b.having.preds) != 0 || len(b.output.order) != 0 ||
		b.limit.set || b.offset.n != 0 {
		return false
	}
	for i := range b.group.aggs {
		a := &b.group.aggs[i]
		if a.distinct || a.filter != nil {
			return false
		}
		switch a.kind {
		case sqlast.AggCount:
			if a.arg != nil && a.arg.op != colOpSlot {
				return false
			}
		case sqlast.AggSum:
			if a.arg == nil || a.arg.op != colOpSlot || a.arg.typ.kind != colInt {
				return false
			}
		default:
			return false
		}
	}
	preds := b.sources[0].filter.preds
	if len(preds) > 8 {
		return false
	}
	for _, e := range preds {
		if e == nil {
			return false
		}
		switch e.op {
		case colOpIsNull:
			if len(e.kids) != 1 || e.kids[0].op != colOpSlot {
				return false
			}
		case colOpCompare:
			if e.negated || len(e.kids) != 2 || e.kids[0].op != colOpSlot || e.kids[1].op != colOpConst || e.kids[1].konstN {
				return false
			}
			switch e.kids[1].typ.kind {
			case colInt, colText, colBool:
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

// fusedLeftPKProbeEligible reports whether b matches the batched 3-way
// (driving INNER PK LEFT PK) LIMIT+ORDER BY shape accelerated by
// tryRunFused3WayLeftPK, whose per-row probe cost is far lower than generic
// document-level INLJ.
func (b *colBlock) fusedLeftPKProbeEligible(run *colRun) bool {
	if len(b.sources) != 3 || len(b.steps) != 2 || len(b.semis) != 0 ||
		b.grouped() || !b.limit.set || b.offset.n != 0 ||
		b.output.keep <= 0 || b.output.keep > maxFusedLeftPKLimit ||
		len(b.output.order) < 1 || len(b.output.order) > 2 {
		return false
	}
	// Exactly one source must be the LEFT JOIN target (nullable).
	leftIdx := -1
	for i, s := range b.sources {
		if s.nullable {
			if leftIdx >= 0 {
				return false
			}
			leftIdx = i
		}
	}
	if leftIdx < 0 {
		return false
	}
	// Try either of the two non-nullable sources as the driving indexed scan,
	// requiring the other non-nullable source and the LEFT source to both be
	// reachable by full primary-key lookups.
	for driveIdx := range 3 {
		if driveIdx == leftIdx {
			continue
		}
		innerIdx := 3 - driveIdx - leftIdx
		drive := b.sources[driveIdx]
		run.loadIndexes(drive.table)
		hasDriveIdx := false
		for i := range run.indexes {
			x := &run.indexes[i]
			if !x.Primary && x.ColumnCount != 0 && b.constOrEquiv(drive, x.Columns[0]) {
				hasDriveIdx = true
				break
			}
		}
		if !hasDriveIdx {
			continue
		}
		reached := uint64(1 << driveIdx)
		if !b.fullPKBound(run, innerIdx, reached) {
			continue
		}
		reached |= 1 << innerIdx
		if !b.fullPKBound(run, leftIdx, reached) {
			continue
		}
		return true
	}
	return false
}

// constOrEquivExpr returns the constant expression that path on s is equated to
// directly or through an inner equality join edge to another non-nullable source.
func (b *colBlock) constOrEquivExpr(s *colSource, path string) *colExpr {
	if c := b.constant(s, path); c != nil {
		return c
	}
	if s.nullable {
		return nil
	}
	path = strings.TrimPrefix(path, "/")
	for i := range b.edges {
		edge := &b.edges[i]
		if edge.on >= 0 {
			continue
		}
		for side, at := range edge.sources {
			if b.sources[at] != s {
				continue
			}
			key, other := edge.left, edge.right
			otherSrc := b.sources[edge.sources[1-side]]
			if side == 1 {
				key, other = edge.right, edge.left
			}
			if otherSrc.nullable || key.op != colOpSlot || other.op != colOpSlot {
				continue
			}
			if b.slots[key.slot].path[1:] == path {
				if c := b.constant(otherSrc, b.slots[other.slot].path); c != nil {
					return c
				}
			}
		}
	}
	return nil
}

func (b *colBlock) constOrEquiv(s *colSource, path string) bool {
	return b.constOrEquivExpr(s, path) != nil
}

// fullPKBound reports whether every column of b.sources[idx]'s primary key is
// bound by constants or sources in reached.
func (b *colBlock) fullPKBound(run *colRun, idx int, reached uint64) bool {
	s := b.sources[idx]
	run.loadIndexes(s.table)
	for i := range run.indexes {
		x := &run.indexes[i]
		if !x.Primary || x.ColumnCount == 0 {
			continue
		}
		bound := 0
		for bound < int(x.ColumnCount) && b.binds(s, x.Columns[bound], true, reached) {
			bound++
		}
		if bound == int(x.ColumnCount) {
			return true
		}
	}
	return false
}

// binds reports whether a constant or a source in reached fixes the column
// path of s, or limits it for an index that is not the primary one.
func (b *colBlock) binds(s *colSource, path string, primary bool, reached uint64) bool {
	path = strings.TrimPrefix(path, "/")
	if b.constant(s, path) != nil || !primary && b.bounded(s, path) {
		return true
	}
	for i := range b.edges {
		edge := &b.edges[i]
		for side, at := range edge.sources {
			key := edge.left
			if side == 1 {
				key = edge.right
			}
			if b.sources[at] == s && reached&(1<<edge.sources[1-side]) != 0 && key.op == colOpSlot && b.slots[key.slot].path[1:] == path {
				return true
			}
		}
	}
	return false
}

// anchor returns the column that e compares for equality with a constant.
func (e *colExpr) anchor() *colExpr {
	if e.op == colOpCompare && e.cmp == sqlast.OpEq && e.kids[0].op == colOpSlot && e.kids[1].op == colOpConst {
		return e.kids[0]
	}
	return nil
}

func (b *colBlock) grouped() bool { return b.group != nil }

// loadIndexes reads the indexes of table into r.indexes.
func (r *colRun) loadIndexes(table string) {
	r.indexes = r.indexes[:0]
	if source := r.exec.Options.JoinIndexSource; source != nil {
		if prober, ok := source.JoinProber(table); ok {
			r.indexes = prober.AppendJoinIndexes(r.indexes)
		}
	} else if snap, ok := r.snapshot(table); ok {
		r.catalog = snap.AppendIndexes(r.catalog[:0])
		for i := range r.catalog {
			if x := &r.catalog[i]; x.Kind == store.IndexExact {
				r.indexes = append(r.indexes, JoinIndexInfo{
					Name: x.Name, Columns: x.Columns, ColumnCount: x.ColumnCount, Prefixable: true,
				})
			}
		}
	}
}

// leads reports whether path leads one of the loaded indexes.
func (r *colRun) leads(path string) bool {
	for i := range r.indexes {
		x := &r.indexes[i]
		if x.ColumnCount != 0 && (x.ColumnCount == 1 || !x.Primary) && strings.TrimPrefix(x.Columns[0], "/") == path[1:] {
			return true
		}
	}
	return false
}

// ordered reports whether an index yields the rows that LIMIT keeps first.
func (r *colRun) ordered(b *colBlock) bool {
	o := &b.output
	if len(b.sources) != 1 || b.grouped() || o.keep < 0 || len(o.order) == 0 || o.exprs[o.order[0].col].op != colOpSlot {
		return false
	}
	s, path := b.sources[0], b.slots[o.exprs[o.order[0].col].slot].path[1:]
	r.loadIndexes(s.table)
	for i := range r.indexes {
		x := &r.indexes[i]
		n := 0
		for n < int(x.ColumnCount) && b.constant(s, x.Columns[n]) != nil {
			n++
		}
		if n < int(x.ColumnCount) && strings.TrimPrefix(x.Columns[n], "/") == path && (!x.Primary || o.order[0].desc) {
			return true
		}
	}
	return false
}

// reaches reports whether an index finds the rows of s from constants and the
// sources in reached: a key needs all its columns, another index the first.
func (r *colRun) reaches(b *colBlock, s *colSource, reached uint64) bool {
	r.loadIndexes(s.table)
	for i := range r.indexes {
		x := &r.indexes[i]
		need := min(int(x.ColumnCount), 1)
		if x.Primary {
			need = int(x.ColumnCount)
		}
		bound := 0
		for bound < need && b.binds(s, x.Columns[bound], x.Primary, reached) {
			bound++
		}
		if need != 0 && bound == need {
			return true
		}
	}
	return false
}

// matches returns how many rows of s an index finds for the constants its
// leading columns must equal. It asks the index with the most such columns and
// stops summing an IN list once the total exceeds stopAt.
func (r *colRun) matches(b *colBlock, s *colSource, stopAt uint64) uint64 {
	const unknown = math.MaxInt64
	snap, ok := r.snapshot(s.table)
	if !ok {
		return unknown
	}
	r.loadIndexes(s.table)
	name, most, prefix := "", 0, 0
	var span store.IndexRange
	var list *colExpr // a column that equals one of several constants
	for i := range r.indexes {
		x := &r.indexes[i]
		n := 0
		for n < int(x.ColumnCount) && b.constOrEquivExpr(s, x.Columns[n]) != nil {
			n++
		}
		score := 2 * n
		if !x.Primary && n < int(x.ColumnCount) && b.bounded(s, x.Columns[n]) {
			score++
		}
		if x.Primary {
			if n != 0 && n == int(x.ColumnCount) {
				return 1
			}
			continue
		}
		if score <= most {
			continue
		}
		name, most, prefix = x.Name, score, n
		span, list = store.IndexRange{}, nil
		r.needle = r.needle[:0]
		for j := range n {
			if !r.appendNeedle(j, b.constOrEquivExpr(s, x.Columns[j])) {
				return unknown
			}
		}
		if score&1 == 0 {
			continue
		}
		if list = b.listed(s, x.Columns[n]); list == nil && !r.appendRange(b, s, x.Columns[n], &span) {
			return unknown
		}
	}
	if most == 0 {
		return unknown
	}
	if list == nil {
		return r.count(snap, name, prefix, span)
	}
	total := uint64(0)
	for i := range list.list {
		mark := len(r.needle)
		if !r.appendNeedle(prefix, &list.list[i]) {
			return unknown
		}
		n := r.count(snap, name, prefix+1, span)
		if r.needle = r.needle[:mark]; n == unknown {
			return unknown
		}
		total += n
		if total > stopAt {
			return total
		}
	}
	return total
}

// count returns about how many rows the index has for the first n needles and
// span.
func (r *colRun) count(snap *durable.Snapshot, name string, n int, span store.IndexRange) uint64 {
	rows, err := snap.EstimateIndexRows(&r.probe, name, r.needles[:n], span)
	if err != nil {
		return math.MaxInt64
	}
	return rows
}

// bound returns the constant that e compares a column of path to by order.
func (b *colBlock) bound(e *colExpr, path string) *colExpr {
	if e.op != colOpCompare || e.kids[0].op != colOpSlot || e.kids[1].op != colOpConst ||
		b.slots[e.kids[0].slot].path[1:] != strings.TrimPrefix(path, "/") {
		return nil
	}
	switch e.cmp {
	case sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
		return e.kids[1]
	}
	return nil
}

// listed returns the condition of s that the column at path is in a list.
func (b *colBlock) listed(s *colSource, path string) *colExpr {
	for _, e := range s.filter.preds {
		if e.op == colOpIn && !e.negated && e.kids[0].op == colOpSlot &&
			b.slots[e.kids[0].slot].path[1:] == strings.TrimPrefix(path, "/") {
			return e
		}
	}
	return nil
}

// bounded reports whether the condition of s limits the column at path.
func (b *colBlock) bounded(s *colSource, path string) bool {
	if b.listed(s, path) != nil {
		return true
	}
	for _, e := range s.filter.preds {
		if b.bound(e, path) != nil {
			return true
		}
	}
	return false
}

// appendRange writes the bounds of the column at path as index components.
func (r *colRun) appendRange(b *colBlock, s *colSource, path string, span *store.IndexRange) bool {
	for _, e := range s.filter.preds {
		value := b.bound(e, path)
		if value == nil {
			continue
		}
		if e.cmp == sqlast.OpLt || e.cmp == sqlast.OpLe {
			if !r.appendNeedle(store.MaxIndexColumns, value) {
				return false
			}
			span.Upper, span.HasUpper, span.UpperInclusive = r.needles[store.MaxIndexColumns], true, e.cmp == sqlast.OpLe
			continue
		}
		if !r.appendNeedle(store.MaxIndexColumns+1, value) {
			return false
		}
		span.Lower, span.HasLower, span.LowerInclusive = r.needles[store.MaxIndexColumns+1], true, e.cmp == sqlast.OpGe
	}
	return true
}

// constant returns what the condition of s fixes the column at path to, or nil.
func (b *colBlock) constant(s *colSource, path string) *colExpr {
	path = strings.TrimPrefix(path, "/")
	for _, e := range s.filter.preds {
		if key := e.anchor(); key != nil && b.slots[key.slot].path[1:] == path {
			return e.kids[1]
		}
	}
	return nil
}

// appendNeedle writes the constant e as component i of an index probe.
func (r *colRun) appendNeedle(i int, e *colExpr) bool {
	start := len(r.needle)
	switch {
	case e.konstN || e.out.nulls != nil:
		return false
	case e.typ.kind == colInt:
		r.needle = strconv.AppendInt(r.needle, e.out.ints[0], 10)
	case e.typ.kind == colBool:
		r.needle = strconv.AppendBool(r.needle, e.out.ints[0] != 0)
	case e.typ.kind == colText:
		r.needle = appendJSONString(r.needle, byteview.String(e.out.dict[e.out.ints[0]].text))
	default:
		return false
	}
	index, err := vibejson.BuildIndex(r.needle[start:len(r.needle):len(r.needle)], r.entries[i:i:i+1])
	r.needles[i] = index
	return err == nil
}

// explainJoins describes the joins of the last execution.
func (p *colPlan) explainJoins() []explainJoin {
	if p.block == nil {
		return nil
	}
	b := p.block
	name := func(e *colExpr) string {
		if e.op != colOpSlot {
			return "expression"
		}
		slot := &b.slots[e.slot]
		return b.sources[slot.source].name + slot.path
	}
	joins := make([]explainJoin, 0, len(b.steps))
	for i := range b.steps {
		j := &b.steps[i]
		join := explainJoin{
			Table: j.source.table, Type: "inner", AccessPath: "column-scan",
			Algorithm: "column-hash", ActualAlgorithm: "column-hash", BuildSide: "right",
			KeyCount: len(j.probe.exprs), Residual: len(j.after.preds) != 0, Pairs: &j.pairs,
		}
		if j.outer {
			join.Type = "left"
		}
		if j.source.query != nil {
			join.Table, join.AccessPath = j.source.name, "column-plan"
		}
		for k := range j.probe.exprs {
			join.Keys = append(join.Keys, explainJoinKey{Left: name(j.probe.exprs[k]), Right: name(j.build.exprs[k])})
		}
		joins = append(joins, join)
	}
	return joins
}
