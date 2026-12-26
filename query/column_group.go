package query

import (
	"bytes"
	"cmp"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// colIDs numbers distinct pairs of a small integer and a key in order of
// arrival. Chaining one per key column numbers distinct rows.
type colIDs struct {
	window []int32 // 1 + the number of (0, key), for small keys
	slots  []colIDSlot
	used   int
	n      int32
}

type colIDSlot struct {
	key  int64
	prev uint64 // the integer, shifted left once, and whether the key is NULL
	id   int32
}

// colIDWindow bounds the keys that are looked up without hashing.
const colIDWindow = 1 << 16

func (t *colIDs) reset() {
	clear(t.window)
	if t.used != 0 {
		clear(t.slots)
	}
	t.used, t.n = 0, 0
}

// id returns the number of (prev, key).
func (t *colIDs) id(prev int32, key int64, null bool) int32 {
	if prev == 0 && !null && uint64(key) < colIDWindow {
		if key >= int64(len(t.window)) {
			next := make([]int32, min(colIDWindow, max(256, 2*int(key))))
			copy(next, t.window)
			t.window = next
		}
		if t.window[key] == 0 {
			t.n++
			t.window[key] = t.n
		}
		return t.window[key] - 1
	}
	if 2*t.used >= len(t.slots) {
		old := t.slots
		t.slots = make([]colIDSlot, max(64, 2*len(old)))
		for _, s := range old {
			if s.id != 0 {
				*t.slot(s.prev, s.key) = s
			}
		}
	}
	tag := uint64(prev) << 1
	if null {
		tag, key = tag|1, 0
	}
	s := t.slot(tag, key)
	if s.id == 0 {
		t.n++
		t.used++
		*s = colIDSlot{key: key, prev: tag, id: t.n}
	}
	return s.id - 1
}

// each calls f for every pair with a key that is not NULL.
func (t *colIDs) each(f func(prev int32, key int64) error) error {
	for key, id := range t.window {
		if id != 0 {
			if err := f(0, int64(key)); err != nil {
				return err
			}
		}
	}
	if t.used == 0 {
		return nil
	}
	for i := range t.slots {
		if s := &t.slots[i]; s.id != 0 && s.prev&1 == 0 {
			if err := f(int32(s.prev>>1), s.key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *colIDs) slot(prev uint64, key int64) *colIDSlot {
	h := (uint64(key) ^ prev*0xD6E8FEB86659FD93) * 0x9E3779B97F4A7C15
	mask := uint64(len(t.slots) - 1)
	for at := (h ^ h>>32) & mask; ; at = (at + 1) & mask {
		if s := &t.slots[at]; s.id == 0 || s.key == key && s.prev == prev {
			return s
		}
	}
}

func (t *colIDs) bytes() int64 { return int64(4*cap(t.window) + 24*cap(t.slots)) }

// colAgg is one aggregate and its state per group.
type colAgg struct {
	kind     sqlast.AggKind
	distinct bool
	arg      *colExpr // nil for count(*)
	filter   *colExpr
	typ      colType

	acc   []int64
	count []int64 // non-NULL inputs
	nulls []bool
	best  []colString
	seen  colIDs
	ids   [2][]int64
}

// colGrouping folds batches into groups. Its result has a column per key,
// then one per aggregate.
type colGrouping struct {
	keys colKeys
	aggs []colAgg

	n      int
	levels []colIDs
	gids   []int32
	fresh  []int32 // the first row of each new group in the batch
	types  []colType
	groups colStore
	picked []colGather
	first  []colVec
	arena  byteSlabArena
	out    colBatch

	charged int64
}

func (g *colGrouping) reset(run *colRun) {
	g.levels, g.types = colGrow(g.levels, len(g.keys.exprs)), g.types[:0]
	for i := range g.levels {
		g.levels[i].reset()
		g.types = append(g.types, g.keys.exprs[i].typ)
	}
	g.groups.reset(g.types, &run.texts)
	g.arena.reset()
	g.n, g.charged = 0, 0
	for i := range g.aggs {
		a := &g.aggs[i]
		clear(a.best)
		a.acc, a.count, a.best = a.acc[:0], a.count[:0], a.best[:0]
		a.seen.reset()
	}
	if len(g.levels) == 0 {
		g.grow(1)
	}
}

func (g *colGrouping) grow(n int) {
	g.n = n
	for i := range g.aggs {
		a := &g.aggs[i]
		for len(a.count) < n {
			a.acc, a.count = append(a.acc, 0), append(a.count, 0)
			if a.typ.kind == colText {
				a.best = append(a.best, colString{})
			}
		}
	}
}

func (g *colGrouping) add(run *colRun, b *colBatch) error {
	if err := g.number(run, b); err != nil {
		return err
	}
	for i := range g.aggs {
		if err := g.aggs[i].add(run, g, b); err != nil {
			return err
		}
	}
	size := g.groups.bytes() + int64(g.arena.cap())
	for i := range g.levels {
		size += g.levels[i].bytes()
	}
	for i := range g.aggs {
		a := &g.aggs[i]
		size += a.seen.bytes() + int64(8*(cap(a.acc)+cap(a.count))+48*cap(a.best))
	}
	return run.charge(&g.charged, size)
}

// number leaves each row's group in g.gids and adds the groups b opens.
func (g *colGrouping) number(run *colRun, b *colBatch) error {
	if len(g.levels) == 0 {
		return nil
	}
	if err := g.keys.eval(run, b); err != nil {
		return err
	}
	g.assign(b.n)
	return nil
}

// assign numbers the n tuples in g.keys.vecs.
func (g *colGrouping) assign(n int) {
	g.gids = colGrow(g.gids, n)
	clear(g.gids)
	last := len(g.levels) - 1
	for i := range g.levels {
		t, v := &g.levels[i], &g.keys.vecs[i]
		m, before := v.mask(), t.n
		g.fresh = g.fresh[:0]
		if window := t.window; i == 0 && v.nulls == nil {
			for r := range g.gids {
				key := v.ints[r&m]
				if uint64(key) < uint64(len(window)) && window[key] != 0 {
					g.gids[r] = window[key] - 1
					continue
				}
				id := t.id(0, key, false)
				window = t.window
				if g.gids[r] = id; id >= before {
					before++
					g.fresh = append(g.fresh, int32(r))
				}
			}
		} else {
			for r, prev := range g.gids {
				id := t.id(prev, v.ints[r&m], v.null(r))
				if g.gids[r] = id; id >= before {
					before++
					g.fresh = append(g.fresh, int32(r))
				}
			}
		}
	}
	if len(g.fresh) == 0 {
		return
	}
	g.picked, g.first = colGrow(g.picked, last+1), colGrow(g.first, last+1)
	for i := range g.first {
		g.first[i] = g.picked[i].pick(&g.keys.vecs[i], g.fresh, false)
	}
	g.groups.add(func(i int) *colVec { return &g.first[i] }, len(g.fresh))
	g.grow(int(g.levels[last].n))
}

func (a *colAgg) add(run *colRun, g *colGrouping, b *colBatch) error {
	var keep *colVec
	if a.filter != nil {
		var err error
		if keep, err = a.filter.eval(b); err != nil {
			return err
		}
	}
	if a.arg == nil {
		switch {
		case keep != nil:
			m := keep.mask()
			for r := range b.n {
				if keep.ints[r&m] != 0 && !keep.null(r) {
					a.count[g.group(r)]++
				}
			}
		case len(g.levels) == 0:
			a.count[0] += int64(b.n)
		default:
			for _, gid := range g.gids {
				a.count[gid]++
			}
		}
		return nil
	}
	v, err := a.arg.eval(b)
	if err != nil {
		return err
	}
	if a.distinct {
		x := *v
		if a.arg.typ.kind == colText {
			run.texts.intern(&x, b.n, &a.ids[0], &a.ids[1])
		}
		v = &x
	}
	checked := a.arg.typ.width == 8 || a.arg.typ.kind == colNum
	if keep == nil && !a.distinct && !v.constant && v.nulls == nil && !(checked && a.kind != sqlast.AggCount) &&
		a.arg.typ.kind != colText && a.addDense(g, v.ints[:b.n]) {
		return nil
	}
	m := v.mask()
	for r := range b.n {
		if v.null(r) || keep != nil && (keep.ints[r&keep.mask()] == 0 || keep.null(r)) {
			continue
		}
		gid, x := g.group(r), v.ints[r&m]
		if a.distinct {
			before := a.seen.n
			if a.seen.id(gid, x, false); a.seen.n == before {
				continue
			}
		}
		a.count[gid]++
		if a.kind == sqlast.AggCount {
			continue
		}
		var text colString
		if a.typ.kind == colText {
			text = v.dict[x]
		}
		if err := a.fold(g, gid, x, 1, text); err != nil {
			return err
		}
	}
	return nil
}

// fold adds one input, or a partial result over count of them, that is already
// in a.count.
func (a *colAgg) fold(g *colGrouping, gid int32, x, count int64, text colString) error {
	first := a.count[gid] == count
	switch a.kind {
	case sqlast.AggSum, sqlast.AggAvg:
		sum := a.acc[gid] + x
		if (a.acc[gid]^sum)&(x^sum) < 0 {
			return errColumnPlan
		}
		a.acc[gid] = sum
	case sqlast.AggMin, sqlast.AggMax:
		if a.typ.kind == colText {
			c := bytes.Compare(text.text, a.best[gid].text)
			if first || c != 0 && c < 0 == (a.kind == sqlast.AggMin) {
				a.best[gid] = colCopyString(&g.arena, text)
			}
		} else if first || x < a.acc[gid] == (a.kind == sqlast.AggMin) {
			a.acc[gid] = x
		}
	}
	return nil
}

// addDense folds values that are all live and cannot overflow a sum.
func (a *colAgg) addDense(g *colGrouping, values []int64) bool {
	global := len(g.levels) == 0
	switch a.kind {
	case sqlast.AggCount:
		if global {
			a.count[0] += int64(len(values))
			return true
		}
		for _, gid := range g.gids {
			a.count[gid]++
		}
		return true
	case sqlast.AggSum, sqlast.AggAvg:
		if global {
			sum := int64(0)
			for _, x := range values {
				sum += x
			}
			a.acc[0] += sum
			a.count[0] += int64(len(values))
			return true
		}
		for r, x := range values {
			gid := g.gids[r]
			a.acc[gid] += x
			a.count[gid]++
		}
		return true
	}
	return false
}

func (g *colGrouping) group(r int) int32 {
	if len(g.levels) == 0 {
		return 0
	}
	return g.gids[r]
}

// batch views the finished groups.
func (g *colGrouping) batch() *colBatch {
	g.out.n = g.n
	g.out.cols = colGrow(g.out.cols, len(g.levels)+len(g.aggs))
	for i := range g.levels {
		g.out.cols[i] = g.groups.vec(i)
	}
	for i := range g.aggs {
		a := &g.aggs[i]
		v := colVec{ints: a.acc, aux: a.count}
		if a.kind == sqlast.AggCount {
			v = colVec{ints: a.count}
		} else {
			empty := false
			a.nulls = colGrow(a.nulls, g.n)
			for gid, n := range a.count[:g.n] {
				a.nulls[gid] = n == 0
				empty = empty || n == 0
			}
			if empty {
				v.nulls = a.nulls
				if a.kind == sqlast.AggAvg {
					for gid := range a.nulls {
						a.count[gid] = max(a.count[gid], 1)
					}
				}
			}
			if a.typ.kind == colText {
				v.dict = a.best
				for gid := range a.acc {
					a.acc[gid] = int64(gid)
				}
			}
		}
		g.out.cols[len(g.levels)+i] = v
	}
	return &g.out
}

// colOrder is one sort key, a column of the output.
type colOrder struct {
	col        int
	desc       bool
	nullsFirst bool
}

// colOutput collects a block's rows, sorts them and applies LIMIT and OFFSET.
type colOutput struct {
	exprs []*colExpr // the select list, then sort keys outside it
	order []colOrder

	types   []colType
	rows    colStore
	swap    colStore
	picked  []colGather
	vecs    []*colVec
	cut     []colVec
	views   []colVec
	idx     []int32
	keyed   []colKeyed
	sel     []int32
	keep    int // OFFSET plus LIMIT, or negative
	skip    int
	dropped int  // rows of OFFSET left out on arrival
	sorted  bool // rows arrive in order
	charged int64
	bounded bool // no row whose first key sorts after bound is in the result
	bound   int64
}

type colKeyed struct {
	key int64
	row int32
}

func (o *colOutput) reset(run *colRun) {
	o.types = o.types[:0]
	for _, e := range o.exprs {
		o.types = append(o.types, e.typ)
	}
	o.rows.reset(o.types, &run.texts)
	o.charged, o.bounded, o.dropped = 0, false, 0
}

func (o *colOutput) add(run *colRun, b *colBatch) error {
	n := b.n
	if o.keep == 0 {
		return errColumnDone
	}
	if o.unsorted() && o.keep > 0 {
		n = min(n, o.keep-o.dropped-o.rows.n)
	}
	from := 0
	if o.unsorted() && o.dropped < o.skip {
		from = min(n, o.skip-o.dropped)
		if o.dropped += from; from == n {
			return nil
		}
	}
	o.vecs = colGrow(o.vecs, len(o.exprs))
	var sel []int32
	if o.bounded {
		first := o.order[0]
		v, err := o.exprs[first.col].eval(b)
		if err != nil {
			return err
		}
		if !v.constant && v.nulls == nil {
			o.sel = colGrow(o.sel, n)
			k := 0
			for r, x := range v.ints[:n] {
				o.sel[k] = int32(r)
				k += int(colBit(x == o.bound || x > o.bound == first.desc))
			}
			if k == 0 {
				return nil
			}
			if k < n {
				sel = o.sel[:k]
			}
		}
	}
	for i, e := range o.exprs {
		v, err := e.eval(b)
		if err != nil {
			return err
		}
		o.vecs[i] = v
	}
	if from != 0 {
		o.sel = colGrow(o.sel, n-from)
		for i := range o.sel {
			o.sel[i] = int32(from + i)
		}
		sel = o.sel
	}
	return o.append(run, n, sel)
}

// unsorted reports whether rows leave in the order that they arrive in.
func (o *colOutput) unsorted() bool { return len(o.order) == 0 || o.sorted }

// append adds the rows sel, or all n when it is nil, of o.vecs.
func (o *colOutput) append(run *colRun, n int, sel []int32) error {
	if sel != nil {
		o.picked, o.cut = colGrow(o.picked, len(o.exprs)), colGrow(o.cut, len(o.exprs))
		for i, v := range o.vecs {
			o.cut[i] = o.picked[i].pick(v, sel, false)
			o.vecs[i] = &o.cut[i]
		}
		n = len(sel)
	}
	o.rows.add(func(i int) *colVec { return o.vecs[i] }, n)
	if err := run.charge(&o.charged, o.rows.bytes()+o.swap.bytes()); err != nil {
		return err
	}
	if o.keep > 0 {
		if o.unsorted() {
			if o.rows.n >= o.keep-o.dropped {
				return errColumnDone
			}
		} else if o.rows.n >= 2*o.keep+colJoinRows {
			o.prune(run)
		}
	}
	return nil
}

// prune drops the rows that sort after the first keep.
func (o *colOutput) prune(run *colRun) {
	o.sort()
	o.swap.reset(o.types, &run.texts)
	o.picked, o.cut = colGrow(o.picked, len(o.types)), colGrow(o.cut, len(o.types))
	for i := range o.types {
		v := o.rows.vec(i)
		o.cut[i] = o.picked[i].pick(&v, o.idx, false)
	}
	o.swap.add(func(i int) *colVec { return &o.cut[i] }, len(o.idx))
	o.rows, o.swap = o.swap, o.rows
	first := o.order[0]
	c := &o.rows.cols[first.col]
	if last := o.rows.n - 1; (c.typ.integral() || c.typ.kind == colBool) && !(len(c.nulls) != 0 && c.nulls[last]) {
		o.bounded, o.bound = true, c.ints[last]
	}
}

// sort leaves the kept rows' numbers in o.idx, in order.
func (o *colOutput) sort() {
	n := o.rows.n
	o.idx = colGrow(o.idx, n)
	for i := range o.idx {
		o.idx[i] = int32(i)
	}
	if !o.unsorted() {
		o.views = colGrow(o.views, len(o.types))
		for i := range o.views {
			o.views[i] = o.rows.vec(i)
		}
		first := o.order[0]
		if v := &o.views[first.col]; (o.types[first.col].integral() || o.types[first.col].kind == colBool) && v.nulls == nil {
			o.sortKeyed(v.ints, first.desc)
		} else {
			slices.SortFunc(o.idx, func(a, b int32) int {
				if c := o.compare(a, b, 0); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
		}
	}
	if o.keep >= 0 {
		o.idx = o.idx[:min(n, o.keep-o.dropped)]
	}
}

// sortKeyed sorts by an integer first key held beside each row's number.
func (o *colOutput) sortKeyed(keys []int64, desc bool) {
	flip := int64(0)
	if desc {
		flip = -1
	}
	o.keyed = colGrow(o.keyed, len(o.idx))
	sorted := true
	for i := range o.keyed {
		o.keyed[i] = colKeyed{key: keys[i] ^ flip, row: int32(i)}
		sorted = sorted && (i == 0 || o.keyed[i-1].key < o.keyed[i].key)
	}
	if sorted {
		return
	}
	slices.SortFunc(o.keyed, func(a, b colKeyed) int {
		if a.key != b.key {
			if a.key < b.key {
				return -1
			}
			return 1
		}
		if len(o.order) > 1 {
			if c := o.compare(a.row, b.row, 1); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.row, b.row)
	})
	for i := range o.keyed {
		o.idx[i] = o.keyed[i].row
	}
}

// compare orders rows a and b by the sort keys from the from-th on.
func (o *colOutput) compare(a, b int32, from int) int {
	for _, key := range o.order[from:] {
		v := &o.views[key.col]
		if v.nulls != nil {
			x, y := v.nulls[a], v.nulls[b]
			if x != y {
				if x == key.nullsFirst {
					return -1
				}
				return 1
			}
			if x {
				continue
			}
		}
		c := 0
		switch o.types[key.col].kind {
		case colText:
			c = bytes.Compare(v.dict[v.ints[a]].text, v.dict[v.ints[b]].text)
		case colAvg:
			c = colCompareAvg(v.ints[a], v.aux[a], v.ints[b], v.aux[b])
		default:
			c = cmp.Compare(v.ints[a], v.ints[b])
		}
		if c != 0 {
			if key.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

// result returns the numbers of the block's rows in o.rows.
func (o *colOutput) result() []int32 {
	o.sort()
	return o.idx[min(o.skip-o.dropped, len(o.idx)):]
}
