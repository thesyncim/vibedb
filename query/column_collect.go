package query

import (
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// colCollect is the state of an aggregate that keeps its inputs: string_agg,
// array_agg and json_agg.
type colCollect struct {
	exprs     []*colExpr // the argument, then the sort keys
	order     []colOrder // by expression
	separator string

	types  []colType // of the group's number, then the expressions
	rows   colStore
	sorter colSort
	picked []colGather
	vecs   []colVec
	sel    []int32
	gids   []int64
	data   []byte
	ends   []int
}

func (c *colCollect) reset(run *colRun) {
	c.types = append(c.types[:0], colType{kind: colInt, width: 8})
	for _, e := range c.exprs {
		c.types = append(c.types, e.typ)
	}
	c.rows.reset(c.types, &run.texts)
}

func (c *colCollect) bytes() int64 { return c.rows.bytes() + c.sorter.bytes() }

// collect keeps the rows of b that count.
func (a *colAgg) collect(run *colRun, g *colGrouping, b *colBatch, keep *colVec) error {
	c := a.kept
	c.vecs = colGrow(c.vecs, len(c.types))
	for i, e := range c.exprs {
		v, err := e.eval(b)
		if err != nil {
			return err
		}
		c.vecs[i+1] = *v
	}
	arg := &c.vecs[1]
	if a.distinct && a.arg.typ.kind == colText {
		run.texts.intern(arg, b.n, &a.ids[0], &a.ids[1])
	}
	c.sel, c.gids = colGrow(c.sel, b.n)[:0], colGrow(c.gids, b.n)[:0]
	nulls := a.kind != sqlast.AggStringAgg
	for r := range b.n {
		null := arg.null(r)
		if null && !nulls || keep != nil && (keep.ints[r&keep.mask()] == 0 || keep.null(r)) {
			continue
		}
		gid := g.group(r)
		if a.distinct {
			before := a.seen.n
			if a.seen.id(gid, arg.ints[r&arg.mask()], null); a.seen.n == before {
				continue
			}
		}
		a.count[gid]++
		c.sel, c.gids = append(c.sel, int32(r)), append(c.gids, int64(gid))
	}
	if n := len(c.sel); n < b.n {
		c.picked = colGrow(c.picked, len(c.types))
		for i := 1; i < len(c.vecs); i++ {
			c.vecs[i] = c.picked[i].pick(&c.vecs[i], c.sel, false)
		}
	}
	c.vecs[0] = colVec{ints: c.gids}
	c.rows.add(func(i int) *colVec { return &c.vecs[i] }, len(c.sel))
	return nil
}

// merge adds the rows of another run, whose group i is group gids[i] here.
func (c *colCollect) merge(from *colCollect, gids []int32) {
	c.vecs = colGrow(c.vecs, len(c.types))
	for i := range c.vecs {
		c.vecs[i] = from.rows.vec(i)
		c.vecs[i].interned = false
	}
	c.gids = colGrow(c.gids, from.rows.n)
	for r, gid := range c.vecs[0].ints {
		c.gids[r] = int64(gids[gid])
	}
	c.vecs[0].ints = c.gids
	c.rows.add(func(i int) *colVec { return &c.vecs[i] }, from.rows.n)
}

// finish spells the value of each group into best.
func (c *colCollect) finish(kind sqlast.AggKind, best []colString) {
	keys := c.sorter.begin(1 + len(c.order))
	keys[0] = colSortKey{vec: c.rows.vec(0), typ: c.types[0]}
	for i, o := range c.order {
		keys[i+1] = colSortKey{vec: c.rows.vec(o.col + 1), typ: c.types[o.col+1], desc: o.desc, nullsFirst: o.nullsFirst}
	}
	c.sorter.sort(c.rows.n)
	gids, arg := c.rows.cols[0].ints, c.rows.vec(1)
	c.ends = colGrow(c.ends, len(best))
	clear(c.ends)
	data := c.data[:0]
	last := int64(-1)
	for i := range c.sorter.items[:c.rows.n] {
		row := c.sorter.items[i].row
		first := gids[row] != last
		if first && last >= 0 {
			data = c.end(kind, data, last)
		}
		last = gids[row]
		if kind == sqlast.AggStringAgg {
			if !first {
				data = append(data, c.separator...)
			}
			data = append(data, arg.dict[arg.ints[row]].text...)
			continue
		}
		if first {
			data = append(data, '[')
		} else {
			data = append(data, ',')
		}
		data = appendColJSON(data, &arg, c.types[1], row)
	}
	if last >= 0 {
		data = c.end(kind, data, last)
	}
	c.data = data
	// The groups follow each other in the data by number, as they were sorted.
	begin := 0
	for gid, end := range c.ends {
		if end == 0 {
			continue
		}
		if text := data[begin:end:end]; kind == sqlast.AggStringAgg {
			best[gid] = colString{text: text}
		} else {
			best[gid] = colString{raw: text}
		}
		begin = end
	}
}

func (c *colCollect) end(kind sqlast.AggKind, data []byte, gid int64) []byte {
	if kind != sqlast.AggStringAgg {
		data = append(data, ']')
	}
	c.ends[gid] = len(data)
	return data
}

// appendColJSON appends row of v as JSON.
func appendColJSON(dst []byte, v *colVec, typ colType, row int32) []byte {
	if v.nulls != nil && v.nulls[row] {
		return append(dst, nullBytes...)
	}
	x := v.ints[row]
	switch typ.kind {
	case colBool:
		return strconv.AppendBool(dst, x != 0)
	case colText, colSpell:
		s := v.dict[x]
		if s.raw != nil {
			return append(dst, s.raw...)
		}
		dst, _ = appendJSONStringContent(append(dst, '"'), s.text)
		return append(dst, '"')
	}
	return strconv.AppendInt(dst, x, 10)
}

// collected compiles string_agg, array_agg or json_agg.
func (c *colCompiler) collected(column *sqlast.ResultColumn) *colExpr {
	if !c.post || column.Path == nil {
		return nil
	}
	a := colAgg{kind: column.Agg, distinct: column.AggDistinct, kept: &colCollect{separator: column.AggSeparator}}
	k := a.kept
	c.post = false
	defer func() { c.post = true }()
	if a.arg = c.path(column.Path); a.arg == nil || a.distinct && !colKeyable(a.arg.typ) {
		return nil
	}
	a.typ = colType{kind: colSpell}
	if a.kind == sqlast.AggStringAgg {
		if a.typ = a.arg.typ; a.typ.kind != colText {
			return nil
		}
	} else if a.arg.typ.kind == colAvg {
		return nil
	}
	if column.AggFilter != nil {
		if a.filter = c.predicate(column.AggFilter); a.filter == nil {
			return nil
		}
	}
	k.exprs = append(k.exprs, a.arg)
	for i := range column.AggOrder {
		term := &column.AggOrder[i]
		var key *colExpr
		if term.Path != nil {
			key = c.path(term.Path)
		} else if term.Scalar != nil {
			key = c.scalar(term.Scalar, colType{})
		}
		if key == nil || key.typ.kind == colSpell {
			return nil
		}
		o := colOrder{col: len(k.exprs), desc: term.Desc, nullsFirst: term.Desc}
		if term.Nulls != sqlast.WindowNullsDefault {
			o.nullsFirst = term.Nulls == sqlast.WindowNullsFirst
		}
		k.exprs, k.order = append(k.exprs, key), append(k.order, o)
	}
	g := c.block.group
	g.aggs = append(g.aggs, a)
	return &colExpr{op: colOpSlot, slot: len(c.keys) + len(g.aggs) - 1, typ: a.typ}
}
