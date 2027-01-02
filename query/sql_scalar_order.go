package query

import (
	"bytes"
	"cmp"

	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A sort key needs only one representation. data holds the decoded text,
// exact numeric spelling or container bytes. Native integers can omit data.
// Only keys in ordered.values own their data, in the statement's order arena.
type scalarOrderKey struct {
	data  []byte
	ival  int64
	kind  scalarKind
	isInt bool
	bval  bool
}

// The returned key borrows the evaluation frame until the next term.
func borrowOrderKey(v *sqlscalar.Scalar) scalarOrderKey {
	k := scalarOrderKey{kind: v.Kind, isInt: v.IsInt, ival: v.IVal, bval: v.BVal}
	switch v.Kind {
	case kindNumber:
		// Mixed integer/decimal comparisons need the original spelling.
		// Keep it once instead of formatting on every heap comparison.
		k.data = v.Num
	case kindString:
		k.data = byteview.Bytes(v.SVal)
	case kindContainer:
		k.data = v.Raw
	}
	return k
}

func (k scalarOrderKey) scalar() scalar {
	v := scalar{kind: k.kind, isInt: k.isInt, ival: k.ival, bval: k.bval}
	switch k.kind {
	case kindNumber:
		v.num, v.raw = k.data, k.data
	case kindString:
		v.sval = byteview.String(k.data)
	case kindContainer:
		v.raw = k.data
	}
	return v
}

// Use the same comparison for admission, heap maintenance, and the full sort.
func (t *statementScalarOrder) compare(a, b scalarOrderKey) int {
	if t.sem == semanticDefault && a.kind == b.kind {
		var c int
		switch {
		case a.kind == kindNumber && a.isInt && b.isInt:
			c = cmp.Compare(a.ival, b.ival)
		case a.kind == kindNumber && len(a.data) > 0 && len(b.data) > 0:
			c = filterterm.CompareValidatedJSONNumbers(a.data, b.data)
		case a.kind == kindString:
			c = bytes.Compare(a.data, b.data)
		default:
			return compareOrderedScalar(a.scalar(), b.scalar(), t.dir)
		}
		if t.dir.descending() {
			return -c
		}
		return c
	}
	return compareOrderedScalarSemantic(t.sem, a.scalar(), b.scalar(), t.dir)
}

func (o *statementScalarOrdered) compare(left, right statementScalarOrderRow) int {
	for i := range o.order {
		if c := o.order[i].compare(o.values[left.keyBase+i], o.values[right.keyBase+i]); c != 0 {
			return c
		}
	}
	return 0
}

// Scan ordinals break ties only in the heap. WITH TIES needs key equality.
func (o *statementScalarOrdered) earlier(a, b statementScalarOrderRow) bool {
	if c := o.compare(a, b); c != 0 {
		return c < 0
	}
	return a.input < b.input
}

// scalarOrderScan borrows one execution's evaluation and accounting state.
// Its caller releases the accumulated charge after projection, including on error.
type scalarOrderScan struct {
	plan   *statementScalar
	exec   *Exec
	budget *intermediateBudget
	cancel *CancelFlag
	charge int64
	spare  int64 // bytes saved on discarded row descriptors, available for key growth
}

func (s *scalarOrderScan) collect(stmt *Statement, rows int, ranked bool) error {
	r := s.plan
	o := r.ordered
	o.rows = o.rows[:0]
	o.values = o.values[:0]
	o.arena.enableOffHeap()
	o.arena.reset()

	// Prove the sum fits before adding. Filtering may leave fewer than K
	// rows, so only reserve slots as qualifying rows arrive.
	k := 0
	if !ranked && len(o.order) > 0 && stmt.hasLimit && !stmt.tree.FetchWithTies() &&
		stmt.offset < rows && stmt.limit < rows-stmt.offset {
		k = stmt.offset + stmt.limit
	}
	rowBytes := scalarOrderRowBytes
	if !ranked {
		rowBytes = saturatedBytes(rowBytes, saturatedProduct(int64(len(o.order)), scalarValueEntryBytes))
	}
	hasPredicate := r.predicateNodes > 0 || len(r.state.PredRoots) > 0
	for row := range rows {
		if err := s.cancel.checkpoint(row); err != nil {
			return err
		}
		if hasPredicate {
			if err := s.eval(row, 0, r.predicateNodes); err != nil {
				return err
			}
			if !r.keep() {
				continue
			}
		}
		// HAVING must reject groups before evaluating any deferred key.
		if o.havingEnd > o.projectionEnd {
			if err := s.eval(row, o.projectionEnd, o.havingEnd); err != nil {
				return err
			}
			if !r.keepHaving() {
				continue
			}
		}
		if o.having != nil && !o.having.keep(&s.exec.Result, row) {
			continue
		}
		if k != 0 && len(o.rows) == k {
			s.spare = saturatedBytes(s.spare, rowBytes)
			if err := s.replaceWorst(row); err != nil {
				return err
			}
			continue
		}
		if err := s.budget.reserve("scalar ORDER BY rows", rowBytes); err != nil {
			return err
		}
		s.charge = saturatedBytes(s.charge, rowBytes)
		base := len(o.values)
		if !ranked {
			for i := range o.order {
				o.values = append(o.values, scalarOrderKey{})
				if err := s.evalKey(row, &o.order[i], &o.values[base+i], nil); err != nil {
					return err
				}
			}
		}
		o.rows = append(o.rows, statementScalarOrderRow{input: row, keyBase: base})
		if len(o.rows) == k {
			for i := k/2 - 1; i >= 0; i-- {
				if err := s.cancel.checkpoint(i); err != nil {
					return err
				}
				TopKSiftDown(o.rows, i, o.earlier)
			}
		}
	}
	if err := s.cancel.err(); err != nil {
		return err
	}
	if ranked || len(o.order) == 0 || len(o.rows) < 2 {
		return nil
	}
	if len(o.rows) == k {
		for end := k - 1; end > 0; end-- {
			if err := s.cancel.checkpoint(end); err != nil {
				return err
			}
			o.rows[0], o.rows[end] = o.rows[end], o.rows[0]
			TopKSiftDown(o.rows[:end], 0, o.earlier)
		}
		return s.cancel.err()
	}
	scratch := saturatedProduct(int64(len(o.rows)), scalarOrderRowBytes)
	if err := s.budget.reserve("scalar ORDER BY sort workspace", scratch); err != nil {
		return err
	}
	defer s.budget.release(scratch)
	return o.sort(s.cancel)
}

func (s *scalarOrderScan) eval(row, start, end int) error {
	r := s.plan
	r.resetEvalArena()
	var charge int64
	err := r.evalNodes(&s.exec.Result, row, start, end, &r.state.EvalArena,
		&s.exec.Workspace.aggregateBudget, s.budget, &charge, s.cancel)
	s.budget.release(charge)
	return err
}

// The candidate arrives later than every survivor, so a tie cannot win.
// An equal prefix can stay in its slot. Only the first better key and its
// suffix need copying. Even losing rows evaluate every term in SQL order.
func (s *scalarOrderScan) replaceWorst(row int) error {
	o := s.plan.ordered
	base := o.rows[0].keyBase
	var comparison int
	for i := range o.order {
		if err := s.evalKey(row, &o.order[i], &o.values[base+i], &comparison); err != nil {
			return err
		}
	}
	if comparison < 0 {
		o.rows[0].input = row
		TopKSiftDown(o.rows, 0, o.earlier)
	}
	return nil
}

func (s *scalarOrderScan) evalKey(row int, term *statementScalarOrder, slot *scalarOrderKey, comparison *int) error {
	r := s.plan
	r.resetEvalArena()
	var temporary int64
	err := r.evalNodes(&s.exec.Result, row, int(term.start), int(term.end), &r.state.EvalArena,
		&s.exec.Workspace.aggregateBudget, s.budget, &temporary, s.cancel)
	if err == nil && (comparison == nil || *comparison <= 0) {
		key := borrowOrderKey(&r.state.Values[term.root].Value)
		if comparison != nil && *comparison == 0 {
			*comparison = term.compare(key, *slot)
		}
		if comparison == nil || *comparison < 0 {
			err = s.store(slot, key)
		}
	}
	s.budget.release(temporary)
	return err
}

func (s *scalarOrderScan) store(slot *scalarOrderKey, key scalarOrderKey) error {
	data := slot.data
	if need := len(key.data); need > cap(data) {
		// Keep the old span charged until arena reset. Grow toward double
		// capacity, spending at most the space saved by not storing rows.
		// A single slightly longer key must leave room for later keys.
		extra := min(s.spare, int64(max(need, 2*cap(data))-need))
		size := need + int(extra)
		if err := s.budget.reserve("scalar ORDER BY values", int64(size)); err != nil {
			return err
		}
		s.spare -= extra
		s.charge = saturatedBytes(s.charge, int64(size))
		data = s.plan.ordered.arena.alloc(size)
	}
	data = data[:len(key.data)]
	copy(data, key.data)
	key.data = data
	*slot = key
	return nil
}
