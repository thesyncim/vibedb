package query

import (
	"bytes"
	"cmp"
	"slices"
)

// colTopKMax is the largest OFFSET+LIMIT for which colOutput keeps a bounded
// streaming Top-K heap instead of buffering batches into colStore.
const colTopKMax = 1024

type colTopKText struct {
	raw     []byte
	textBuf []byte
	text    []byte
	hasRaw  bool
	hasText bool
	wraps   bool
}

func (dst *colTopKText) set(s colString) {
	if s.raw == nil {
		dst.hasRaw, dst.hasText, dst.wraps = false, true, false
		dst.raw = dst.raw[:0]
		dst.textBuf = append(dst.textBuf[:0], s.text...)
		dst.text = dst.textBuf
		return
	}
	if s.text == nil {
		dst.hasRaw, dst.hasText, dst.wraps = true, false, false
		dst.raw = append(dst.raw[:0], s.raw...)
		dst.textBuf = dst.textBuf[:0]
		dst.text = nil
		return
	}
	if len(s.raw) == len(s.text)+2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' {
		dst.hasRaw, dst.hasText, dst.wraps = true, true, true
		dst.raw = append(dst.raw[:0], s.raw...)
		dst.text = dst.raw[1 : len(dst.raw)-1]
		return
	}
	dst.hasRaw, dst.hasText, dst.wraps = true, true, false
	dst.raw = append(dst.raw[:0], s.raw...)
	dst.textBuf = append(dst.textBuf[:0], s.text...)
	dst.text = dst.textBuf
}

func (dst *colTopKText) colString() colString {
	var s colString
	if dst.hasRaw {
		s.raw = dst.raw
	}
	if dst.hasText {
		s.text = dst.text
	}
	return s
}

func (dst *colTopKText) bytes() int64 {
	return int64(cap(dst.raw) + cap(dst.textBuf))
}

type colTopKEntry struct {
	ints  []int64
	aux   []int64
	nulls []bool
	texts []colTopKText
	seq   uint64
}

// colTopK maintains a bounded max-heap of the best keep rows according to
// order, reusing per-slot byte buffers in place so streaming ORDER BY ... LIMIT K
// never materializes full input columns or allocates after warmup.
type colTopK struct {
	active  bool
	keep    int
	types   []colType
	order   []colOrder
	entries []colTopKEntry
	heap    []int32 // indices into entries; heap[0] is the worst kept entry
	nextSeq uint64

	// Scratch for flushing sorted entries into colOutput.rows.
	outVecs  []colVec
	outInts  [][]int64
	outAux   [][]int64
	outNulls [][]bool
	outDict  [][]colString
	outAnyN  []bool
}

func (o *colOutput) useTopK() bool {
	if o.keep <= 0 || o.keep > colTopKMax || o.unsorted() || len(o.order) == 0 {
		return false
	}
	for _, k := range o.order {
		if o.types[k.col].kind == colSpell {
			return false
		}
	}
	return true
}

func (t *colTopK) reset(types []colType, order []colOrder, keep int) {
	t.active = true
	t.keep = keep
	t.types = types
	t.order = order
	t.heap = t.heap[:0]
	t.nextSeq = 0
	if cap(t.entries) < keep {
		grown := make([]colTopKEntry, keep)
		copy(grown, t.entries)
		t.entries = grown
	} else {
		t.entries = t.entries[:keep]
	}
	if cap(t.heap) < keep {
		t.heap = make([]int32, 0, keep)
	}
	nCols := len(types)
	for i := range t.entries {
		e := &t.entries[i]
		e.ints = colGrow(e.ints, nCols)
		e.aux = colGrow(e.aux, nCols)
		e.nulls = colGrow(e.nulls, nCols)
		if cap(e.texts) < nCols {
			grown := make([]colTopKText, nCols)
			copy(grown, e.texts)
			e.texts = grown
		} else {
			e.texts = e.texts[:nCols]
		}
	}
}

func (t *colTopK) bytes() int64 {
	if !t.active {
		return 0
	}
	var total int64 = int64(4 * cap(t.heap))
	for i := range t.entries {
		e := &t.entries[i]
		total += int64(8*(cap(e.ints)+cap(e.aux)) + cap(e.nulls))
		for c := range e.texts {
			total += e.texts[c].bytes()
		}
	}
	return total
}

func colTopKVecText(run *colRun, v *colVec, r int) colString {
	code := v.ints[r&v.mask()]
	if v.interned {
		return run.texts.get(code)
	}
	return v.dict[code]
}

// cmpKeyRowEntry compares row r of vec v against entry e for sort key k.
// Returns <0 if row sorts before e, >0 if after, 0 if equal.
func (t *colTopK) cmpKeyRowEntry(run *colRun, k colOrder, v *colVec, r int, e *colTopKEntry) int {
	col := k.col
	rn := v.null(r)
	en := e.nulls[col]
	if rn != en {
		if rn == k.nullsFirst {
			return -1
		}
		return 1
	}
	if rn {
		return 0
	}
	var c int
	switch t.types[col].kind {
	case colText:
		s := colTopKVecText(run, v, r)
		c = bytes.Compare(s.text, e.texts[col].text)
	case colAvg:
		c = colCompareAvg(v.ints[r&v.mask()], v.count(r), e.ints[col], e.aux[col])
	default:
		c = cmp.Compare(v.ints[r&v.mask()], e.ints[col])
	}
	if k.desc {
		return -c
	}
	return c
}

// cmpEntries compares entries a and b by all sort keys, breaking ties by seq.
// Returns <0 if a sorts before b.
func (t *colTopK) cmpEntries(a, b *colTopKEntry) int {
	for _, k := range t.order {
		col := k.col
		an, bn := a.nulls[col], b.nulls[col]
		if an != bn {
			if an == k.nullsFirst {
				return -1
			}
			return 1
		}
		if an {
			continue
		}
		var c int
		switch t.types[col].kind {
		case colText:
			c = bytes.Compare(a.texts[col].text, b.texts[col].text)
		case colAvg:
			c = colCompareAvg(a.ints[col], a.aux[col], b.ints[col], b.aux[col])
		default:
			c = cmp.Compare(a.ints[col], b.ints[col])
		}
		if c != 0 {
			if k.desc {
				return -c
			}
			return c
		}
	}
	return cmp.Compare(a.seq, b.seq)
}

func (t *colTopK) siftUp(i int) {
	heap := t.heap
	for i > 0 {
		p := (i - 1) >> 1
		if t.cmpEntries(&t.entries[heap[i]], &t.entries[heap[p]]) <= 0 {
			break
		}
		heap[i], heap[p] = heap[p], heap[i]
		i = p
	}
}

func (t *colTopK) siftDown(i int) {
	heap := t.heap
	n := len(heap)
	for {
		left := i<<1 + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && t.cmpEntries(&t.entries[heap[right]], &t.entries[heap[left]]) > 0 {
			worst = right
		}
		if t.cmpEntries(&t.entries[heap[worst]], &t.entries[heap[i]]) <= 0 {
			break
		}
		heap[i], heap[worst] = heap[worst], heap[i]
		i = worst
	}
}

func (t *colTopK) writeRow(run *colRun, slot int32, vecs []*colVec, r int) {
	e := &t.entries[slot]
	e.seq = t.nextSeq
	t.nextSeq++
	for c, typ := range t.types {
		v := vecs[c]
		if v.null(r) {
			e.nulls[c] = true
			e.ints[c] = 0
			e.aux[c] = 0
			continue
		}
		e.nulls[c] = false
		if typ.dictionary() {
			e.texts[c].set(colTopKVecText(run, v, r))
			e.ints[c] = 0
			e.aux[c] = 0
			continue
		}
		e.ints[c] = v.ints[r&v.mask()]
		if typ.kind == colAvg {
			e.aux[c] = v.count(r)
		} else {
			e.aux[c] = 0
		}
	}
}

// addBatch streams a batch into the bounded Top-K heap. Only rows that enter
// the heap evaluate exprs beyond the leading sort key.
func (t *colTopK) addBatch(run *colRun, o *colOutput, b *colBatch) error {
	if b.n == 0 {
		return nil
	}
	o.vecs = colGrow(o.vecs, len(o.exprs))
	firstKey := t.order[0]
	v0, err := o.exprs[firstKey.col].eval(b)
	if err != nil {
		return err
	}
	o.vecs[firstKey.col] = v0
	restReady := false
	loadRest := func() error {
		if restReady {
			return nil
		}
		for i, e := range o.exprs {
			if i == firstKey.col {
				continue
			}
			v, err := e.eval(b)
			if err != nil {
				return err
			}
			o.vecs[i] = v
		}
		restReady = true
		return nil
	}
	for r := range b.n {
		if len(t.heap) < t.keep {
			if err := loadRest(); err != nil {
				return err
			}
			slot := int32(len(t.heap))
			t.writeRow(run, slot, o.vecs, r)
			t.heap = append(t.heap, slot)
			t.siftUp(len(t.heap) - 1)
			continue
		}
		root := &t.entries[t.heap[0]]
		c := t.cmpKeyRowEntry(run, firstKey, v0, r, root)
		if c > 0 {
			t.nextSeq++
			continue
		}
		if err := loadRest(); err != nil {
			return err
		}
		if c == 0 {
			beats := false
			for _, k := range t.order[1:] {
				ck := t.cmpKeyRowEntry(run, k, o.vecs[k.col], r, root)
				if ck != 0 {
					beats = ck < 0
					break
				}
			}
			if !beats {
				t.nextSeq++
				continue
			}
		}
		t.writeRow(run, t.heap[0], o.vecs, r)
		t.siftDown(0)
	}
	return nil
}

// copyEntry copies entry src into slot dst, reusing dst's backing slices.
func (t *colTopK) copyEntry(dst int32, src *colTopKEntry) {
	e := &t.entries[dst]
	e.seq = t.nextSeq
	t.nextSeq++
	for c, typ := range t.types {
		e.nulls[c] = src.nulls[c]
		e.ints[c] = src.ints[c]
		e.aux[c] = src.aux[c]
		if !src.nulls[c] && typ.dictionary() {
			e.texts[c].set(src.texts[c].colString())
		}
	}
}

// merge folds all kept entries from other into t in deterministic order.
func (t *colTopK) merge(other *colTopK) {
	if len(other.heap) == 0 {
		return
	}
	// Sort other's entries best-first so ties preserve earlier rows.
	other.sortHeap()
	for _, srcIdx := range other.heap {
		src := &other.entries[srcIdx]
		if len(t.heap) < t.keep {
			slot := int32(len(t.heap))
			t.copyEntry(slot, src)
			t.heap = append(t.heap, slot)
			t.siftUp(len(t.heap) - 1)
			continue
		}
		root := &t.entries[t.heap[0]]
		// Compare keys only; incoming entry is always newer (larger seq).
		beats := false
		for _, k := range t.order {
			col := k.col
			an, bn := src.nulls[col], root.nulls[col]
			if an != bn {
				beats = an == k.nullsFirst
				break
			}
			if an {
				continue
			}
			var c int
			switch t.types[col].kind {
			case colText:
				c = bytes.Compare(src.texts[col].text, root.texts[col].text)
			case colAvg:
				c = colCompareAvg(src.ints[col], src.aux[col], root.ints[col], root.aux[col])
			default:
				c = cmp.Compare(src.ints[col], root.ints[col])
			}
			if c != 0 {
				beats = (c < 0) != k.desc
				break
			}
		}
		if !beats {
			t.nextSeq++
			continue
		}
		t.copyEntry(t.heap[0], src)
		t.siftDown(0)
	}
}

func (t *colTopK) sortHeap() {
	slices.SortFunc(t.heap, func(a, b int32) int {
		return t.cmpEntries(&t.entries[a], &t.entries[b])
	})
}

// flush sorts the kept entries into final order and writes them into rows.
func (t *colTopK) flush(rows *colStore) int {
	m := len(t.heap)
	rows.reset(t.types, rows.texts)
	if m == 0 {
		return 0
	}
	t.sortHeap()
	nCols := len(t.types)
	t.outVecs = colGrow(t.outVecs, nCols)
	if cap(t.outInts) < nCols {
		t.outInts = make([][]int64, nCols)
		t.outAux = make([][]int64, nCols)
		t.outNulls = make([][]bool, nCols)
		t.outDict = make([][]colString, nCols)
		t.outAnyN = make([]bool, nCols)
	} else {
		t.outInts = t.outInts[:nCols]
		t.outAux = t.outAux[:nCols]
		t.outNulls = t.outNulls[:nCols]
		t.outDict = t.outDict[:nCols]
		t.outAnyN = t.outAnyN[:nCols]
	}
	for c, typ := range t.types {
		ints := colGrow(t.outInts[c], m)
		nulls := colGrow(t.outNulls[c], m)
		t.outInts[c], t.outNulls[c] = ints, nulls
		anyNull := false
		var aux []int64
		var dict []colString
		if typ.kind == colAvg {
			aux = colGrow(t.outAux[c], m)
			t.outAux[c] = aux
		}
		if typ.dictionary() {
			dict = colGrow(t.outDict[c], m)
			t.outDict[c] = dict
		}
		for i, slot := range t.heap {
			e := &t.entries[slot]
			nulls[i] = e.nulls[c]
			if e.nulls[c] {
				anyNull = true
				ints[i] = 0
				if aux != nil {
					aux[i] = 1
				}
				if dict != nil {
					dict[i] = colString{}
				}
				continue
			}
			if dict != nil {
				ints[i] = int64(i)
				dict[i] = e.texts[c].colString()
			} else {
				ints[i] = e.ints[c]
				if aux != nil {
					aux[i] = e.aux[c]
				}
			}
		}
		t.outAnyN[c] = anyNull
		v := colVec{ints: ints, aux: aux, dict: dict}
		if anyNull {
			v.nulls = nulls
		}
		t.outVecs[c] = v
	}
	rows.add(func(i int) *colVec { return &t.outVecs[i] }, m)
	for c := range t.outDict {
		clear(t.outDict[c])
	}
	return m
}
