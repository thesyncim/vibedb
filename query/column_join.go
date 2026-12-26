package query

import (
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// colColumn is one column of a colStore.
type colColumn struct {
	typ      colType
	interned bool
	ints     []int64
	aux      []int64
	nulls    []bool // as long as ints once a NULL arrives, and nil before
	dict     []colString
	known    []int64
}

// colStore keeps rows by column. Its strings live in its own arena.
type colStore struct {
	n     int
	cols  []colColumn
	arena byteSlabArena
	texts *colInterner // of the run that fills it
}

func (s *colStore) reset(types []colType, texts *colInterner) {
	s.n, s.texts = 0, texts
	s.cols = colGrow(s.cols, len(types))
	for i := range s.cols {
		c := &s.cols[i]
		clear(c.dict)
		c.typ, c.interned = types[i], false
		c.ints, c.aux, c.nulls, c.dict = c.ints[:0], c.aux[:0], c.nulls[:0], c.dict[:0]
	}
	s.arena.reset()
}

// add appends n rows of vecs, one vector per column.
func (s *colStore) add(vec func(i int) *colVec, n int) {
	for i := range s.cols {
		c, v := &s.cols[i], vec(i)
		start := len(c.ints)
		c.ints = slices.Grow(c.ints, n)[:start+n]
		out := c.ints[start:]
		switch {
		case v.constant:
			for r := range out {
				out[r] = v.ints[0]
			}
		default:
			copy(out, v.ints[:n])
		}
		if v.nulls != nil && len(c.nulls) != start {
			c.nulls = append(c.nulls[:0], make([]bool, start)...)
		}
		if v.nulls != nil || len(c.nulls) != 0 {
			c.nulls = slices.Grow(c.nulls, n)[:start+n]
			for r := range n {
				c.nulls[start+r] = v.null(r)
			}
		}
		if c.typ.kind == colAvg {
			c.aux = slices.Grow(c.aux, n)[:start+n]
			for r := range n {
				c.aux[start+r] = v.count(r)
			}
		}
		if !c.typ.dictionary() {
			continue
		}
		if v.interned && (start == 0 || c.interned) {
			c.interned = true
			continue
		}
		if c.interned {
			for r, code := range out {
				if v.null(r) {
					out[r] = 0
					continue
				}
				out[r] = s.texts.id(v.dict[code])
			}
			continue
		}
		if len(v.dict) > 2*n {
			for r, code := range out {
				if v.null(r) {
					out[r] = 0
					continue
				}
				out[r] = int64(len(c.dict))
				c.dict = append(c.dict, colCopyString(&s.arena, v.dict[code]))
			}
			continue
		}
		c.known = colGrow(c.known, len(v.dict))
		for k := range c.known {
			c.known[k] = -1
		}
		for r, code := range out {
			if v.null(r) {
				out[r] = 0
				continue
			}
			if c.known[code] < 0 {
				c.known[code] = int64(len(c.dict))
				c.dict = append(c.dict, colCopyString(&s.arena, v.dict[code]))
			}
			out[r] = c.known[code]
		}
	}
	s.n += n
}

// vec views column i.
func (s *colStore) vec(i int) colVec {
	c := &s.cols[i]
	v := colVec{ints: c.ints, dict: c.dict, interned: c.interned}
	if len(c.nulls) != 0 {
		v.nulls = c.nulls
	}
	if c.typ.kind == colAvg {
		v.aux = c.aux
	}
	if c.interned {
		v.dict = s.texts.dict
	}
	return v
}

func (s *colStore) bytes() int64 {
	total := int64(s.arena.cap())
	for i := range s.cols {
		c := &s.cols[i]
		total += int64(8*(cap(c.ints)+cap(c.aux)+cap(c.known)) + cap(c.nulls) + 48*cap(c.dict))
	}
	return total
}

// colHash finds the rows whose key columns equal a probe's. A key is its
// columns' distances from their minimums packed into one integer, so a compact
// key domain is an array and nothing is hashed.
type colHash struct {
	keys  [][]int64
	rows  int
	mins  []int64
	spans []uint64
	size  uint64 // the product of spans

	dense   bool
	chained bool
	heads   []int32 // 1 + the first row of a key
	next    []int32
	slots   []colHashSlot
	shift   uint8
	packed  []uint64
	bloom   storeio.SplitBlockBloom64
}

type colHashSlot struct {
	key  uint64
	head int32
}

const colHashMiss = math.MaxUint64

func (h *colHash) reset(columns int) {
	h.keys = colGrow(h.keys, columns)
	for i := range h.keys {
		h.keys[i] = h.keys[i][:0]
	}
	h.rows = 0
}

// add appends the keys of n rows, none of them NULL.
func (h *colHash) add(vecs []colVec, n int) {
	for i := range h.keys {
		v := &vecs[i]
		if v.constant {
			for range n {
				h.keys[i] = append(h.keys[i], v.ints[0])
			}
			continue
		}
		h.keys[i] = append(h.keys[i], v.ints[:n]...)
	}
	h.rows += n
}

func (h *colHash) build(chain bool) error {
	h.mins, h.spans, h.size = h.mins[:0], h.spans[:0], 1
	for _, keys := range h.keys {
		low, high := int64(0), int64(0)
		if len(keys) != 0 {
			low, high = keys[0], keys[0]
			for _, k := range keys {
				low, high = min(low, k), max(high, k)
			}
		}
		span := uint64(high) - uint64(low) + 1
		if span == 0 {
			return errColumnPlan
		}
		hi, size := bits.Mul64(h.size, span)
		if hi != 0 || size == math.MaxUint64 {
			return errColumnPlan
		}
		h.mins, h.spans, h.size = append(h.mins, low), append(h.spans, span), size
	}
	h.chained = false
	if chain {
		h.next = colGrow(h.next, h.rows)
	}
	h.dense = h.size <= uint64(8*h.rows+4096)
	h.pack(h.keys, h.rows)
	h.bloom.Disable()
	if h.dense {
		h.heads = colGrow(h.heads, int(h.size))
		clear(h.heads)
	} else {
		log := bits.Len(uint(2 * h.rows))
		h.shift = uint8(64 - log)
		h.slots = colGrow(h.slots, 1<<log)
		clear(h.slots)
		if h.rows >= 16 {
			h.bloom.Reset(h.rows)
		}
	}
	useBloom := h.bloom.Active()
	// Last to first, so that a chain runs in row order.
	for r := h.rows - 1; r >= 0; r-- {
		key := h.packed[r]
		if useBloom {
			h.bloom.InsertUint64(key)
		}
		head := h.headOf(key, true)
		if chain {
			h.next[r] = *head
			h.chained = h.chained || *head != 0
		}
		*head = int32(r + 1)
	}
	return nil
}

// mayContainPacked exposes the build-side L1 SplitBlockBloom64 (or dense array)
// so fact-table scans can reject non-matching packed keys before decoding payload columns.
func (h *colHash) mayContainPacked(key uint64) bool {
	if h.rows == 0 {
		return false
	}
	if h.dense {
		return key < uint64(len(h.heads)) && h.heads[key] != 0
	}
	if h.bloom.Active() {
		return h.bloom.MayContainUint64(key)
	}
	return true
}

// mayContainInt64 tests a single-column int64 probe key against the build-side
// direct array or L1 SplitBlockBloom64 without touching h.slots.
func (h *colHash) mayContainInt64(k int64) bool {
	if h.rows == 0 || len(h.mins) != 1 {
		return h.rows != 0
	}
	d := uint64(k) - uint64(h.mins[0])
	if d >= h.spans[0] {
		return false
	}
	if h.dense {
		return h.heads[d] != 0
	}
	if h.bloom.Active() {
		return h.bloom.MayContainUint64(d)
	}
	return true
}

func (h *colHash) headOf(key uint64, insert bool) *int32 {
	if h.dense {
		return &h.heads[key]
	}
	mask := uint64(len(h.slots) - 1)
	for at := key * 0x9E3779B97F4A7C15 >> h.shift; ; at = (at + 1) & mask {
		s := &h.slots[at]
		if s.head == 0 {
			if insert {
				s.key = key
			}
			return &s.head
		}
		if s.key == key {
			return &s.head
		}
	}
}

// pack leaves the packed keys of n rows in h.packed.
func (h *colHash) pack(keys [][]int64, n int) {
	h.packed = colGrow(h.packed, n)
	out := h.packed
	low := uint64(h.mins[0])
	for r, k := range keys[0][:n] {
		out[r] = uint64(k) - low
	}
	for i := 1; i < len(keys); i++ {
		low, span := uint64(h.mins[i]), h.spans[i]
		for r, k := range keys[i][:n] {
			out[r] = out[r]*span + (uint64(k) - low)
		}
	}
}

func (h *colHash) bytes() int64 {
	total := int64(4*(cap(h.heads)+cap(h.next)) + 16*cap(h.slots) + 8*cap(h.packed))
	for _, k := range h.keys {
		total += int64(8 * cap(k))
	}
	return total
}

// colKeys evaluates key expressions and drops rows with a NULL key.
type colKeys struct {
	exprs []*colExpr
	vecs  []colVec
	cols  []colGather
	ids   [][2][]int64
	sel   []int32

	packed []uint64
	hits   []int32
}

func (k *colKeys) eval(run *colRun, b *colBatch) error {
	k.vecs, k.ids = colGrow(k.vecs, len(k.exprs)), colGrow(k.ids, len(k.exprs))
	for i, e := range k.exprs {
		v, err := e.eval(b)
		if err != nil {
			return err
		}
		k.vecs[i] = *v
		if e.typ.kind == colText {
			run.texts.intern(&k.vecs[i], b.n, &k.ids[i][0], &k.ids[i][1])
		}
	}
	return nil
}

// find leaves 1 + the first row of h matching each of n key tuples in k.hits,
// zero for none, and returns how many match. h is only read.
func (k *colKeys) find(h *colHash, n int) int {
	k.hits = colGrow(k.hits, n)
	hits, vecs := k.hits, k.vecs
	if h.rows == 0 || n == 0 {
		clear(hits)
		return 0
	}
	// Single-column fast path: fuse range check and direct-array / bloom+hash
	// probe in one pass, avoiding writing and re-reading k.packed.
	if len(vecs) == 1 {
		v := &vecs[0]
		low, span, m := uint64(h.mins[0]), h.spans[0], v.mask()
		ints := v.ints
		nulls := v.nulls
		found := 0
		if h.dense {
			heads := h.heads
			if nulls == nil {
				for r := range hits {
					d := uint64(ints[r&m]) - low
					var hit int32
					if d < span {
						hit = heads[d]
					}
					hits[r] = hit
					found += int(colBit(hit != 0))
				}
			} else {
				for r := range hits {
					if nulls[r&m] {
						hits[r] = 0
						continue
					}
					d := uint64(ints[r&m]) - low
					var hit int32
					if d < span {
						hit = heads[d]
					}
					hits[r] = hit
					found += int(colBit(hit != 0))
				}
			}
			return found
		}
		useBloom := h.bloom.Active()
		slots := h.slots
		mask := uint64(len(slots) - 1)
		shift := h.shift
		for r := range hits {
			if nulls != nil && nulls[r&m] {
				hits[r] = 0
				continue
			}
			d := uint64(ints[r&m]) - low
			if d >= span || (useBloom && !h.bloom.MayContainUint64(d)) {
				hits[r] = 0
				continue
			}
			var hit int32
			for at := d * 0x9E3779B97F4A7C15 >> shift; ; at = (at + 1) & mask {
				s := &slots[at]
				if s.head == 0 {
					break
				}
				if s.key == d {
					hit = s.head
					break
				}
			}
			hits[r] = hit
			found += int(colBit(hit != 0))
		}
		return found
	}
	k.packed = colGrow(k.packed, n)
	packed := k.packed
	for i := range vecs {
		v := &vecs[i]
		low, span, m := uint64(h.mins[i]), h.spans[i], v.mask()
		for r := range packed {
			d := uint64(v.ints[r&m]) - low
			if i == 0 {
				packed[r] = d
			} else if packed[r] != colHashMiss {
				packed[r] = packed[r]*span + d
			}
			if d >= span {
				packed[r] = colHashMiss
			}
		}
		if v.nulls != nil {
			for r := range packed {
				if v.nulls[r&m] {
					packed[r] = colHashMiss
				}
			}
		}
	}
	found := 0
	if h.dense {
		heads := h.heads
		for r, key := range packed {
			hit := int32(0)
			if key < uint64(len(heads)) {
				hit = heads[key]
			}
			hits[r] = hit
			found += int(colBit(hit != 0))
		}
		return found
	}
	useBloom := h.bloom.Active()
	slots := h.slots
	mask := uint64(len(slots) - 1)
	shift := h.shift
	for r, key := range packed {
		if key == colHashMiss || (useBloom && !h.bloom.MayContainUint64(key)) {
			hits[r] = 0
			continue
		}
		var hit int32
		for at := key * 0x9E3779B97F4A7C15 >> shift; ; at = (at + 1) & mask {
			s := &slots[at]
			if s.head == 0 {
				break
			}
			if s.key == key {
				hit = s.head
				break
			}
		}
		hits[r] = hit
		found += int(colBit(hit != 0))
	}
	return found
}

// live drops NULL keys and returns the rows left, nil for all of them.
func (k *colKeys) live(n int) (sel []int32, rows int) {
	null := false
	for i := range k.vecs {
		null = null || k.vecs[i].nulls != nil
	}
	if !null {
		return nil, n
	}
	k.sel = colGrow(k.sel, n)[:0]
rows:
	for r := range n {
		for i := range k.vecs {
			if k.vecs[i].null(r) {
				continue rows
			}
		}
		k.sel = append(k.sel, int32(r))
	}
	k.cols = colGrow(k.cols, len(k.vecs))
	for i := range k.vecs {
		k.vecs[i] = k.cols[i].pick(&k.vecs[i], k.sel, false)
	}
	return k.sel, len(k.sel)
}

// colSemi is EXISTS, NOT EXISTS or IN over a subquery: membership of the outer
// keys in the subquery's rows.
type colSemi struct {
	anti  bool
	query *colBlock // its outputs are the inner keys
	outer colKeys
	inner colKeys
	hash  *colHash // a worker's is its plan's

	run     *colRun
	add     func(*colBatch) error
	charged int64
}

func (s *colSemi) prepare() error {
	if s.hash == nil {
		s.hash = &colHash{}
	}
	s.hash.reset(len(s.outer.exprs))
	s.charged = 0
	if err := s.query.stream(s.add); err != nil {
		return err
	}
	return s.hash.build(false)
}

func (s *colSemi) addKeys(b *colBatch) error {
	if err := s.inner.eval(s.run, b); err != nil {
		return err
	}
	_, n := s.inner.live(b.n)
	s.hash.add(s.inner.vecs, n)
	return s.run.charge(&s.charged, s.hash.bytes())
}

func (s *colSemi) apply(run *colRun, b *colBatch, keep []int64) error {
	if err := s.outer.eval(run, b); err != nil {
		return err
	}
	s.outer.find(s.hash, b.n)
	for r, hit := range s.outer.hits[:b.n] {
		keep[r] &= colBit(hit != 0 != s.anti)
	}
	return nil
}

// colJoin joins batches with one more relation, which it holds in memory.
type colJoin struct {
	source *colSource
	outer  bool    // LEFT JOIN
	probe  colKeys // over the batches
	build  colKeys // over source
	stored []int   // the slots of source needed after the join
	carry  []int   // the slots of the batches needed after the join
	after  colFilter

	types []colType
	store *colStore // these two are a worker's plan's
	hash  *colHash
	left  []int32
	right []int32
	cols  []colGather
	out   colBatch
	kept  colFilter
	pairs uint64

	run     *colRun
	add     func(*colBatch) error
	next    func(*colBatch) error // takes the joined rows
	charged int64
}

// colJoinRows bounds the batches a join makes of rows with several matches.
const colJoinRows = 1024

func (j *colJoin) prepare() error {
	j.types, j.charged, j.pairs = j.types[:0], 0, 0
	for _, slot := range j.stored {
		j.types = append(j.types, j.source.block.slots[slot].typ)
	}
	if j.store == nil {
		j.store, j.hash = &colStore{}, &colHash{}
	}
	j.store.reset(j.types, &j.run.texts)
	j.hash.reset(len(j.build.exprs))
	j.kept.carry = j.stored
	if err := j.source.each(j.add); err != nil {
		return err
	}
	stats := &j.run.stats
	stats.JoinBuilds++
	stats.JoinBuildRows += uint64(j.hash.rows)
	return j.hash.build(true)
}

// addRows adds a batch of the source.
func (j *colJoin) addRows(b *colBatch) error {
	if err := j.build.eval(j.run, b); err != nil {
		return err
	}
	sel, n := j.build.live(b.n)
	if sel != nil {
		b = j.kept.gather(b, sel)
	}
	if n == 0 {
		return nil
	}
	j.hash.add(j.build.vecs, n)
	j.store.add(func(i int) *colVec { return &b.cols[j.stored[i]] }, n)
	return j.run.charge(&j.charged, j.hash.bytes()+j.store.bytes())
}

// apply passes the joined rows of b on, a batch at a time.
func (j *colJoin) apply(b *colBatch) error {
	run := j.run
	if j.hash.rows == 0 && !j.outer {
		return nil
	}
	if err := j.probe.eval(run, b); err != nil {
		return err
	}
	found := j.probe.find(j.hash, b.n)
	run.stats.JoinProbes += uint64(b.n)
	hits := j.probe.hits[:b.n]
	if !j.hash.chained {
		n := found
		if j.outer {
			n = b.n
		}
		if n == 0 {
			return nil
		}
		j.left, j.right = colGrow(j.left, b.n), colGrow(j.right, b.n)
		if n == b.n {
			for r, hit := range hits {
				j.right[r] = hit - 1
			}
			return j.flush(b, nil, j.right, found < n)
		}
		k := 0
		for r, hit := range hits {
			j.left[k], j.right[k] = int32(r), hit-1
			k += int(colBit(hit != 0))
		}
		return j.flush(b, j.left[:k], j.right[:k], false)
	}
	left, right := j.left[:0], j.right[:0]
	chain, missed := j.hash.next, false
	for r, hit := range hits {
		if hit == 0 {
			if !j.outer {
				continue
			}
			missed = true
			left, right = append(left, int32(r)), append(right, -1)
		}
		for ; hit != 0; hit = chain[hit-1] {
			left, right = append(left, int32(r)), append(right, hit-1)
			if len(left) == colJoinRows {
				j.left, j.right = left, right
				if err := j.flush(b, left, right, missed); err != nil {
					return err
				}
				left, right, missed = left[:0], right[:0], false
			}
		}
	}
	j.left, j.right = left, right
	if len(left) == 0 {
		return nil
	}
	return j.flush(b, left, right, missed)
}

// flush emits the pairs of rows left of b, all of them when nil, and right of
// the store.
func (j *colJoin) flush(b *colBatch, left, right []int32, missed bool) error {
	if err := j.run.canceled(); err != nil {
		return err
	}
	j.out.cols, j.cols = colGrow(j.out.cols, len(b.cols)), colGrow(j.cols, len(b.cols))
	j.out.n = len(right)
	j.pairs += uint64(len(right))
	j.run.stats.JoinPairs += uint64(len(right))
	for _, slot := range j.carry {
		if left == nil {
			j.out.cols[slot] = b.cols[slot]
		} else {
			j.out.cols[slot] = j.cols[slot].pick(&b.cols[slot], left, false)
		}
	}
	for i, slot := range j.stored {
		v := j.store.vec(i)
		j.out.cols[slot] = j.cols[slot].pick(&v, right, missed)
	}
	out, err := j.after.apply(j.run, &j.out)
	if err != nil || out.n == 0 {
		return err
	}
	return j.next(out)
}
