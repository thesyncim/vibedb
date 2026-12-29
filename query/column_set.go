package query

import (
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// set compiles a set operation into a block with one source, which yields the
// rows of every operand. UNION groups them by all columns. INTERSECT and EXCEPT
// also count the rows that a group has from the right operand and from the left.
func (c *colCompiler) set() bool {
	set, t := c.tree.Set, c.tree
	if t.With != nil || t.LockMode != 0 || t.Extensions != nil || set.ArityDeferred || set.Root == nil {
		return false
	}
	b := c.setBlock(set.Root)
	if b == nil {
		return false
	}
	if b = c.setTail(b, set.Tail); b == nil {
		return false
	}
	c.block = b
	return true
}

func (c *colCompiler) setBlock(e *sqlast.SetExpr) *colBlock {
	switch e.Kind {
	case sqlast.SetSelectExpr:
		if e.Select == nil {
			return nil
		}
		return c.query(e.Select)
	case sqlast.SetGroupExpr:
		b := c.setBlock(e.Child)
		if b == nil {
			return nil
		}
		return c.setTail(b, e.Tail)
	case sqlast.SetBinaryExpr:
		left := c.setBlock(e.Left)
		if left == nil {
			return nil
		}
		right := c.setBlock(e.Right)
		if right == nil {
			return nil
		}
		return colSetOperation(e.Operation, left, right)
	}
	return nil
}

// colSetOperation combines two operands, and returns nil when their columns do
// not have one representation.
func colSetOperation(op sqlast.SetOperation, left, right *colBlock) *colBlock {
	if op == sqlast.SetIntersectAll || op == sqlast.SetExceptAll || left.width != right.width {
		return nil
	}
	s := &colSource{}
	add := func(b *colBlock) {
		operands := []*colBlock{b}
		if union := b.sources[0]; len(union.more) != 0 && len(b.output.order) == 0 && !b.limit.set && !b.offset.set &&
			(b.group == nil && op == sqlast.SetUnionAll || len(b.having.preds) == 0 && op == sqlast.SetUnionDistinct) {
			// The union of a union is one union.
			operands = append([]*colBlock{union.query}, union.more...)
		}
		if s.query == nil {
			s.query, operands = operands[0], operands[1:]
		}
		s.more = append(s.more, operands...)
	}
	add(left)
	add(right)
	b := &colBlock{width: left.width, sources: []*colSource{s}}
	for i := range left.width {
		x, y := left.output.exprs[i].typ, right.output.exprs[i].typ
		if x.integral() && y.integral() {
			if x.kind == colNum || y.kind == colNum {
				x = colType{kind: colNum}
			} else {
				x.width = max(x.width, y.width)
			}
		} else if x != y {
			return nil
		}
		if op != sqlast.SetUnionAll && !colKeyable(x) {
			return nil
		}
		b.slots = append(b.slots, colSlot{output: i, typ: x, path: strconv.Itoa(i)})
		b.output.exprs = append(b.output.exprs, &colExpr{op: colOpSlot, slot: i, typ: x})
	}
	if op == sqlast.SetUnionAll {
		return b.finished()
	}
	b.group = &colGrouping{}
	b.group.keys.exprs = b.output.exprs
	b.output.exprs = nil
	for i, key := range b.group.keys.exprs {
		b.output.exprs = append(b.output.exprs, &colExpr{op: colOpSlot, slot: i, typ: key.typ})
	}
	if op == sqlast.SetUnionDistinct {
		return b.finished()
	}
	// The last slot is the number of the operand that a row comes from.
	bigint := colType{kind: colInt, width: 8}
	side := &colExpr{op: colOpSlot, slot: left.width, typ: bigint}
	b.slots = append(b.slots, colSlot{output: colOperand, typ: bigint, path: "operand"})
	boolean := colType{kind: colBool}
	for i, cmp := range [2]sqlast.CmpOp{sqlast.OpGt, sqlast.OpGt} {
		if i == 1 && op == sqlast.SetExceptDistinct {
			cmp = sqlast.OpEq
		}
		b.group.aggs = append(b.group.aggs, colAgg{kind: sqlast.AggCount, typ: bigint, filter: &colExpr{
			op: colOpCompare, cmp: sqlast.OpEq, typ: boolean, kids: []*colExpr{side, colConst(bigint, int64(i))},
		}})
		b.having.preds = append(b.having.preds, &colExpr{
			op: colOpCompare, cmp: cmp, typ: boolean,
			kids: []*colExpr{{op: colOpSlot, slot: left.width + i, typ: bigint}, colConst(bigint, 0)},
		})
	}
	return b.finished()
}

// colOperand is the output number of a slot that holds the number of a set
// operation's operand.
const colOperand = 1 << 30

func (b *colBlock) finished() *colBlock {
	if !b.finish() {
		return nil
	}
	return b
}

// setTail applies ORDER BY, LIMIT and OFFSET to a query. One that has its own
// becomes a derived table.
func (c *colCompiler) setTail(b *colBlock, tail *sqlast.SetTail) *colBlock {
	if tail == nil {
		return b
	}
	if tail.FetchWithTies {
		return nil
	}
	if o := &b.output; len(o.order) != 0 || b.limit.set || b.offset.set || len(o.exprs) != b.width {
		outer := &colBlock{width: b.width, sources: []*colSource{{query: b}}}
		for i, e := range o.exprs[:b.width] {
			outer.slots = append(outer.slots, colSlot{output: i, typ: e.typ, path: strconv.Itoa(i)})
			outer.output.exprs = append(outer.output.exprs, &colExpr{op: colOpSlot, slot: i, typ: e.typ})
		}
		if b = outer.finished(); b == nil {
			return nil
		}
	}
	for _, term := range tail.OrderBy {
		at := term.Output - 1
		if at < 0 || at >= b.width || b.output.exprs[at].typ.kind == colSpell {
			return nil
		}
		key := colOrder{col: at, desc: term.Desc, nullsFirst: term.Desc}
		if term.Nulls != sqlast.WindowNullsDefault {
			key.nullsFirst = term.Nulls == sqlast.WindowNullsFirst
		}
		b.output.order = append(b.output.order, key)
	}
	if !c.count(tail.Limit, &b.limit) || !c.count(tail.Offset, &b.offset) {
		return nil
	}
	return b
}
