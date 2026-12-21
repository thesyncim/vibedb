package colwire

import (
	"encoding/binary"
	"strconv"
	"sync"
	"sync/atomic"
)

// jsonDec holds per-batch SHAPED JSON decoding state.
type jsonDec struct {
	pool   []*shapedCol
	used   int
	budget int // reconstructed JSON bytes the rest of the batch may produce

	// LazyJSON: vectors whose reconstruction waits for materialize.
	pending []pendingJSON
	mu      sync.Mutex
	done    atomic.Bool
}

type pendingJSON struct {
	v           *vec
	sc          *shapedCol
	n, lim, est int
}

func (d *jsonDec) begin(maxBody int) {
	d.used = 0
	d.budget = maxBody
	d.pending = d.pending[:0]
	d.done.Store(false)
}

func (d *jsonDec) pendingFor() *jsonDec {
	if len(d.pending) == 0 {
		return nil
	}
	return d
}

// materialize reconstructs pending LazyJSON documents once; concurrent
// readers wait for the first.
func (b *Batch) materialize() {
	d := b.lazy
	if d == nil || d.done.Load() {
		return
	}
	d.mu.Lock()
	if !d.done.Load() {
		for _, pv := range d.pending {
			// Cannot fail: the parse checked the worst-case size.
			_ = pv.sc.reconstruct(pv.v, pv.n, pv.lim, pv.est)
		}
		d.done.Store(true)
	}
	d.mu.Unlock()
}

// appendLazyJSON renders a not yet materialized SHAPED document straight
// into dst.
func (b *Batch) appendLazyJSON(row, col int, dst []byte) ([]byte, bool) {
	d := b.lazy
	if d == nil || d.done.Load() {
		return dst, false
	}
	if uint(row) >= uint(b.rows) {
		panic("colwire: row out of range")
	}
	c := &b.cols[col]
	if c.isNull(row) {
		return dst, false
	}
	j := c.dense(row)
	v := &c.child[0]
	if c.nchild != 1 {
		v, j = &c.child[c.tags[j]], int(c.idx[j])
	}
	if v.kind != kindJSON || v.shaped == nil || !v.shaped.lazy {
		return dst, false
	}
	return v.shaped.appendDoc(dst, j), true
}

func (d *jsonDec) get() *shapedCol {
	if d.used == len(d.pool) {
		d.pool = append(d.pool, new(shapedCol))
	}
	sc := d.pool[d.used]
	d.used++
	return sc
}

// shapedCol is one parsed SHAPED vector. Its leaves stay decoded for
// JSONPath after the documents have been reconstructed.
type shapedCol struct {
	ids    []int64
	rank   []uint32 // index of each document within its shape
	shapes []dshape
	ops    []dop
	leaves []dleaf
	lits   []byte // skeleton literals, each followed by 16 readable bytes

	bufIds  []int64
	bufRank []uint32
	cnt     []int
	mk      []byte
	lazy    bool
}

type dshape struct {
	skel         []byte
	rows         int
	op0, nop     int32
	leaf0, nmark int32
	need         int // output bytes one document may touch, lists excluded
}

// dop writes one skeleton literal and then the marker's value; t selects a
// specialized render path for the leaf.
type dop struct {
	lo, ln uint32
	leaf   int32
	t      uint8
	l      *dleaf
}

const (
	opLit uint8 = iota // = leaf type + opLit for single-type leaves
	opInt
	opDec
	opStr
	opRaw
	opMulti
	opList
	opEnd
	opTok      // pre-rendered token table indexed by tokIdx[i]-tokBase
	opTokConst // one pre-rendered token
)

type dleaf struct {
	list   bool
	lstart []uint32 // list: first element of each list, len rows+1
	el     *dleaf

	n, k   int
	types  [numLeafTypes]uint8
	tags   []int64  // k > 1: type index of each value
	tidx   []uint32 // k > 1: index of each value within its type
	lit    []int64
	ints   []int64
	decI   []int64
	decF   []int64
	decS   []int64
	str    dbytes
	raw    dbytes
	maxLen int // rendered bytes of the longest value

	fk      uint8   // render path (op kind)
	tok     []byte  // opTok: 16-byte slots, text then length in byte 15
	tokIdx  []int64 // opTok: per-value slot source
	tokBase int64

	bufTags, bufLit, bufInts, bufI, bufF, bufS, bufLens []int64
	bufTidx, bufLstart                                  []uint32
}

// dbytes is a bytes sub-vector viewed as base[offs[i]:offs[i+1]] (i =
// codes[j] for dictionaries, 0 for constants). base extends past the last
// value where possible so short copies can use word loads.
type dbytes struct {
	base  []byte
	offs  []uint32
	codes []int64
	cnst  bool
	v     vec
	pad   []byte
	bufO  []uint32
}

func (b *dbytes) idx(j int) int {
	if b.codes != nil {
		return int(b.codes[j])
	}
	if b.cnst {
		return 0
	}
	return j
}

func (b *dbytes) bytes(j int) []byte {
	i := b.idx(j)
	return b.base[b.offs[i]:b.offs[i+1]]
}

// put copies value j to out[p:]; out has 16 bytes of slack past the value.
func (b *dbytes) put(out []byte, p, j int) int {
	i := b.idx(j)
	o0, o1 := b.offs[i], b.offs[i+1]
	l := int(o1 - o0)
	if l <= 16 && int(o0)+16 <= len(b.base) {
		src := b.base[o0 : o0+16]
		d := out[p : p+16]
		binary.LittleEndian.PutUint64(d, binary.LittleEndian.Uint64(src))
		binary.LittleEndian.PutUint64(d[8:], binary.LittleEndian.Uint64(src[8:]))
	} else {
		copy(out[p:], b.base[o0:o1])
	}
	return p + l
}

func (ws *Workspace) parseLeafBytes(r *reader, b *dbytes, n int) (int, error) {
	if r.p >= len(r.b) {
		return 0, ErrMalformed
	}
	enc := r.b[r.p]
	if err := ws.parseBvec(r, &b.v, kindStr, n, 0); err != nil {
		return 0, err
	}
	v := &b.v
	b.codes, b.cnst = nil, false
	maxLen := 0
	switch v.mode {
	case modeDirect:
		b.offs = v.offs[:n+1]
		if enc == encTemplate {
			b.base = v.data
		} else {
			b.base = r.b[r.p-len(v.data):]
		}
		for i := 0; i < n; i++ {
			maxLen = max(maxLen, int(b.offs[i+1]-b.offs[i]))
		}
	case modeDict:
		pad := b.pad[:0]
		offs := growU32(&b.bufO, len(v.dict)+1)
		offs[0] = 0
		for i, c := range v.dict {
			t, _ := c.Text()
			pad = append(pad, t...)
			offs[i+1] = uint32(len(pad))
			maxLen = max(maxLen, len(t))
		}
		pad = append(pad, zero16[:]...)
		b.pad, b.base, b.offs, b.codes = pad, pad, offs, v.codes
	default: // modeConst
		t, _ := v.cst.Text()
		pad := append(b.pad[:0], t...)
		pad = append(pad, zero16[:]...)
		offs := growU32(&b.bufO, 2)
		offs[0], offs[1] = 0, uint32(len(t))
		b.pad, b.base, b.offs, b.cnst = pad, pad, offs, true
		maxLen = len(t)
	}
	return maxLen, nil
}

// parseLeafVals parses leafvec(n) into l.
func (ws *Workspace) parseLeafVals(r *reader, l *dleaf, n int) error {
	l.n, l.k, l.maxLen = n, 0, 0
	if n == 0 {
		return nil
	}
	k8, err := r.u8()
	if err != nil || k8 == 0 || k8 > numLeafTypes {
		return ErrMalformed
	}
	k := int(k8)
	prev := -1
	for i := 0; i < k; i++ {
		t, err := r.u8()
		if err != nil || int(t) <= prev || t >= numLeafTypes {
			return ErrMalformed
		}
		l.types[i], prev = t, int(t)
	}
	l.k = k
	var counts [numLeafTypes]uint32
	if k == 1 {
		counts[0] = uint32(n)
	} else {
		tags, err := ws.decodeIvec(r, n, &l.bufTags, 0)
		if err != nil {
			return err
		}
		tidx := growU32(&l.bufTidx, n)
		for i, t := range tags {
			if uint64(t) >= uint64(k) {
				return ErrMalformed
			}
			tidx[i] = counts[t]
			counts[t]++
		}
		for i := 0; i < k; i++ {
			if counts[i] == 0 {
				return ErrMalformed
			}
		}
		l.tags, l.tidx = tags, tidx
	}
	for ti := 0; ti < k; ti++ {
		c := int(counts[ti])
		switch l.types[ti] {
		case leafLit:
			v, err := ws.decodeIvec(r, c, &l.bufLit, 0)
			if err != nil {
				return err
			}
			for _, x := range v {
				if uint64(x) > 2 {
					return ErrMalformed
				}
			}
			l.lit, l.maxLen = v, max(l.maxLen, 5)
		case leafInt:
			v, err := ws.decodeIvec(r, c, &l.bufInts, 0)
			if err != nil {
				return err
			}
			l.ints, l.maxLen = v, max(l.maxLen, 20)
		case leafDec:
			ip, err := ws.decodeIvec(r, c, &l.bufI, 0)
			if err != nil {
				return err
			}
			fp, err := ws.decodeIvec(r, c, &l.bufF, 0)
			if err != nil {
				return err
			}
			sv, err := ws.decodeIvec(r, c, &l.bufS, 0)
			if err != nil {
				return err
			}
			for i, x := range sv {
				if x < 1 || x > 18 {
					return ErrMalformed
				}
				if lim := int64(pow10u[x]); fp[i] <= -lim || fp[i] >= lim {
					return ErrMalformed
				}
			}
			l.decI, l.decF, l.decS, l.maxLen = ip, fp, sv, max(l.maxLen, 40)
		case leafStr:
			ml, err := ws.parseLeafBytes(r, &l.str, c)
			if err != nil {
				return err
			}
			l.maxLen = max(l.maxLen, ml+2)
		case leafRaw:
			ml, err := ws.parseLeafBytes(r, &l.raw, c)
			if err != nil {
				return err
			}
			l.maxLen = max(l.maxLen, ml)
		}
	}
	return nil
}

// parseShapedJSON parses a SHAPED vector and reconstructs every document
// into the vector's arena, so the vector then behaves like a PLAIN one.
func (ws *Workspace) parseShapedJSON(r *reader, v *vec, n int) error {
	start := r.p - 1
	sc := ws.js.get()
	lim := min(jsonOutLimit(len(r.b)-start), ws.js.budget)
	nshape, err := r.count(1, min(n, jsonMaxShapes))
	if err != nil {
		return err
	}
	ids, err := ws.decodeIvec(r, n, &sc.bufIds, 0)
	if err != nil {
		return err
	}
	if cap(sc.cnt) < nshape {
		sc.cnt = make([]int, nshape)
	}
	cnt := sc.cnt[:nshape]
	clear(cnt)
	rank := growU32(&sc.bufRank, n)
	for i, s := range ids {
		if uint64(s) >= uint64(nshape) {
			return ErrMalformed
		}
		rank[i] = uint32(cnt[s])
		cnt[s]++
	}
	sc.ids, sc.rank = ids, rank
	if cap(sc.shapes) < nshape {
		sc.shapes = make([]dshape, nshape)
	}
	sc.shapes = sc.shapes[:nshape]
	sc.ops, sc.lits = sc.ops[:0], sc.lits[:0]
	nleaf, units, outMin := 0, 0, 0
	for s := range sc.shapes {
		rows := cnt[s]
		if rows == 0 {
			return ErrMalformed
		}
		sl, err := r.count(0, min(jsonMaxSkel, len(r.b)-r.p))
		if err != nil {
			return err
		}
		skel, _ := r.take(sl)
		sh := &sc.shapes[s]
		*sh = dshape{skel: skel, rows: rows, op0: int32(len(sc.ops)), leaf0: int32(nleaf)}
		lo, nm := 0, 0
		sc.mk = sc.mk[:0]
		for i, c := range skel {
			if c == markScalar || c == markList {
				sc.mk = append(sc.mk, c)
				sc.addOp(skel[lo:i], int32(nleaf+nm))
				nm++
				lo = i + 1
			}
		}
		sc.addOp(skel[lo:], -1)
		if nm > jsonMaxMarkers {
			return ErrMalformed
		}
		sh.nop, sh.nmark = int32(nm+1), int32(nm)
		units += rows * nm
		outMin += rows * (len(skel) - nm)
		if units > lim || outMin > lim {
			return ErrLimit
		}
		for len(sc.leaves) < nleaf+nm {
			sc.leaves = append(sc.leaves, dleaf{})
		}
		for m := 0; m < nm; m++ {
			l := &sc.leaves[nleaf+m]
			l.list = sc.mk[m] == markList
			if !l.list {
				if err := ws.parseLeafVals(r, l, rows); err != nil {
					return err
				}
				continue
			}
			lens, err := ws.decodeIvec(r, rows, &l.bufLens, 0)
			if err != nil {
				return err
			}
			ls := growU32(&l.bufLstart, rows+1)
			sum := 0
			for i, x := range lens {
				if x < 0 || x > int64(lim-units-sum) {
					return ErrLimit
				}
				ls[i] = uint32(sum)
				sum += int(x)
			}
			ls[rows] = uint32(sum)
			units += sum
			l.lstart, l.maxLen = ls, 0
			if l.el == nil {
				l.el = new(dleaf)
			}
			if err := ws.parseLeafVals(r, l.el, sum); err != nil {
				return err
			}
		}
		nleaf += nm
	}
	lim = min(jsonOutLimit(r.p-start), ws.js.budget)
	if units > lim || outMin > lim {
		return ErrLimit
	}
	for i := range sc.shapes {
		sh := &sc.shapes[i]
		need := 16
		for k := sh.op0; k < sh.op0+sh.nop; k++ {
			op := &sc.ops[k]
			need += int(op.ln)
			if op.leaf < 0 {
				op.t, op.l = opEnd, nil
				continue
			}
			l := &sc.leaves[op.leaf]
			op.l = l
			if l.list {
				op.t = opList
				l.el.prepFast()
			} else {
				l.prepFast()
				op.t = l.fk
				need += l.maxLen
			}
		}
		sh.need = need
	}
	sc.lazy = false
	if ws.LazyJSON && !ws.Validate {
		bound := 0
		for i := range sc.shapes {
			bound += sc.shapes[i].rows * sc.shapes[i].need
		}
		for i := 0; i < nleaf; i++ {
			if l := &sc.leaves[i]; l.list {
				bound += l.el.n * (l.el.maxLen + 1)
			}
		}
		if bound <= lim {
			sc.lazy = true
			v.mode, v.shaped, v.offs, v.data = modeDirect, sc, nil, nil
			ws.js.budget -= bound
			ws.js.pending = append(ws.js.pending, pendingJSON{v: v, sc: sc, n: n, lim: lim, est: outMin + 4*units})
			return nil
		}
	}
	if err := sc.reconstruct(v, n, lim, outMin+4*units); err != nil {
		return err
	}
	ws.js.budget -= len(v.data)
	v.mode, v.shaped = modeDirect, sc
	if ws.Validate {
		for i := 0; i < n; i++ {
			if !validJSONValue(v.data[v.offs[i]:v.offs[i+1]]) {
				return ErrContent
			}
		}
	}
	return nil
}

func (sc *shapedCol) addOp(lit []byte, leaf int32) {
	lo := uint32(len(sc.lits))
	sc.lits = append(sc.lits, lit...)
	sc.lits = append(sc.lits, zero16[:]...)
	sc.ops = append(sc.ops, dop{lo: lo, ln: uint32(len(lit)), leaf: leaf})
}

var zero16 [16]byte

func growJSON(out []byte, p, need, lim int) ([]byte, error) {
	if p > lim {
		return out, ErrLimit
	}
	nl := max(2*len(out), p+need, 4096)
	nl = min(nl, lim+need)
	nb := make([]byte, nl)
	copy(nb, out[:p])
	return nb, nil
}

var (
	litWords = [3]uint64{
		uint64('n') | uint64('u')<<8 | uint64('l')<<16 | uint64('l')<<24,
		uint64('f') | uint64('a')<<8 | uint64('l')<<16 | uint64('s')<<24 | uint64('e')<<32,
		uint64('t') | uint64('r')<<8 | uint64('u')<<16 | uint64('e')<<24,
	}
	litLens = [3]int{4, 5, 4}
)

// renderAt writes value i of type kind at out[p:] (with 16 bytes of slack
// past the value's maximum length) and returns the new end.
func (l *dleaf) renderAt(out []byte, p int, kind uint8, i int) int {
	switch kind {
	case leafLit:
		c := l.lit[i]
		binary.LittleEndian.PutUint64(out[p:], litWords[c])
		return p + litLens[c]
	case leafInt:
		return putInt(out, p, l.ints[i])
	case leafDec:
		return putDec(out, p, l.decI[i], l.decF[i], int(l.decS[i]))
	case leafStr:
		out[p] = '"'
		p = l.str.put(out, p+1, i)
		out[p] = '"'
		return p + 1
	default:
		return l.raw.put(out, p, i)
	}
}

// putUint writes u in decimal; out needs 20+8 bytes at p.
func putUint(out []byte, p int, u uint64) int {
	if u < 1e8 {
		d := decimalDigits(u)
		binary.LittleEndian.PutUint64(out[p:], swarDigits8(u)>>(8*uint(8-d)))
		return p + d
	}
	if u < 1e16 {
		hi, lo := u/1e8, u%1e8
		d := decimalDigits(hi)
		binary.LittleEndian.PutUint64(out[p:], swarDigits8(hi)>>(8*uint(8-d)))
		binary.LittleEndian.PutUint64(out[p+d:], swarDigits8(lo))
		return p + d + 8
	}
	var tmp [24]byte
	b := strconv.AppendUint(tmp[:0], u, 10)
	return p + copy(out[p:], b)
}

func putInt(out []byte, p int, x int64) int {
	u := uint64(x)
	if x < 0 {
		out[p] = '-'
		p++
		u = -u
	}
	return putUint(out, p, u)
}

// putDec writes ip "." fp with fp zero-padded to s digits (|fp| < 10^s);
// the number is negative when either part is.
func putDec(out []byte, p int, ip, fp int64, s int) int {
	u, f := uint64(ip), uint64(fp)
	if ip < 0 || fp < 0 {
		out[p] = '-'
		p++
	}
	if ip < 0 {
		u = -u
	}
	if fp < 0 {
		f = -f
	}
	p = putUint(out, p, u)
	out[p] = '.'
	p++
	if s <= 8 {
		binary.LittleEndian.PutUint64(out[p:], swarDigits8(f)>>(8*uint(8-s)))
		return p + s
	}
	binary.LittleEndian.PutUint64(out[p+s-8:], swarDigits8(f%1e8))
	f /= 1e8
	for k := s - 9; k >= 0; k-- {
		out[p+k] = byte('0' + f%10)
		f /= 10
	}
	return p + s
}

// appendValue appends value j of l (a non-list leaf).
func (l *dleaf) appendValue(dst []byte, j int) []byte {
	kind, i := l.types[0], j
	if l.k > 1 {
		kind, i = l.types[l.tags[j]], int(l.tidx[j])
	}
	switch kind {
	case leafStr:
		dst = append(dst, '"')
		dst = append(dst, l.str.bytes(i)...)
		return append(dst, '"')
	case leafRaw:
		return append(dst, l.raw.bytes(i)...)
	}
	var tmp [64]byte
	p := l.renderAt(tmp[:], 0, kind, i)
	return append(dst, tmp[:p]...)
}

// appendMarker appends the value of leaf l for the document of rank rank.
func (l *dleaf) appendMarker(dst []byte, rank int) []byte {
	if !l.list {
		return l.appendValue(dst, rank)
	}
	for i := l.lstart[rank]; i < l.lstart[rank+1]; i++ {
		if i > l.lstart[rank] {
			dst = append(dst, ',')
		}
		dst = l.el.appendValue(dst, int(i))
	}
	return dst
}
