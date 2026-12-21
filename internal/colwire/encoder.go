package colwire

import (
	"encoding/binary"
	"hash/maphash"
	"math"
	"math/bits"
)

// encoder holds AppendBatch scratch. Every level of vector nesting has its
// own arrays so a parent's derived vectors survive while children encode.
type encoder struct {
	start  int // offset of the batch header in dst (alignment base)
	force  uint8
	lvl    [maxDepth]encLevel
	seed   maphash.Seed
	seeded bool
	tagMap [numKinds]uint8
}

type encLevel struct {
	a, b    []int64 // RLE values/lengths, ALP ints, lengths, deltas
	codes   []int64
	dict    []int64
	dictIdx []int32
	dictRef []uint64 // bytes dictionary entries: offset<<32 | length
	exc     []int64
	excVal  []uint64
	ht      []int32
	bhc     []uint32 // bytes dictionary table: length<<24 | code+1
	bk0     []uint64 // bytes dictionary table keys (value words or hash)
	bk1     []uint64
	bits    []uint64 // small-range distinct-value bitset
	rank    []int32  // prefix popcounts of bits

	fstats     [maxTemplateLen]ivStats
	sa, sb, sd ivStats // stats of a/b (RLE) and dict, computed while pricing

	fields                []int64
	tmplWidth, tmplFields int
	tmplMask              [maxTemplateLen / 8]byte
}

func (e *encoder) pad8(dst []byte) []byte {
	for (len(dst)-e.start)&7 != 0 {
		dst = append(dst, 0)
	}
	return dst
}

func grow64(s []int64, n int) []int64 {
	if cap(s) < n {
		return make([]int64, n, n+n/4)
	}
	return s[:n]
}

func appendUvarint(dst []byte, x uint64) []byte { return binary.AppendUvarint(dst, x) }

// appendColumn writes one column: kind|nullform byte, nulls, payload.
func (e *encoder) appendColumn(dst []byte, c *colBuilder, rows int) []byte {
	nn := rows - c.nnull
	if nn == 0 {
		return append(dst, kindNull)
	}
	kind := kindMixed
	if bits.OnesCount16(c.mask) == 1 {
		kind = uint8(bits.TrailingZeros16(c.mask))
	}
	nullForm := nullNone
	if c.nnull > 0 {
		nullForm = nullBitmap
		// Sparse nulls: positions are cheaper than a bitmap.
		if c.nnull*4 < rows/8 {
			pos := e.lvl[0].exc[:0]
			for w, word := range c.nulls {
				for word != 0 {
					pos = append(pos, int64(w*64+bits.TrailingZeros64(word)))
					word &= word - 1
				}
			}
			e.lvl[0].exc = pos
			if uvarintLen(uint64(c.nnull))+estimateIvec(pos) < bitmapLen(rows) {
				nullForm = nullPositions
			}
		}
	}
	dst = append(dst, kind|nullForm<<4)
	switch nullForm {
	case nullBitmap:
		nb := bitmapLen(rows)
		for i := 0; i < nb; i++ {
			dst = append(dst, byte(c.nulls[i>>3]>>(uint(i&7)*8)))
		}
	case nullPositions:
		dst = appendUvarint(dst, uint64(c.nnull))
		// lvl[0].exc holds positions; encode at depth 1 so lvl[0] is free.
		dst = e.appendIvec(dst, e.lvl[0].exc, 1)
	}
	if kind != kindMixed {
		return e.appendVec(dst, c, kind, 0)
	}
	k := uint8(0)
	var kinds [numValueKinds]uint8
	for kd := uint8(1); kd < numValueKinds; kd++ {
		if c.mask&(1<<kd) != 0 {
			e.tagMap[kd] = k
			kinds[k] = kd
			k++
		}
	}
	dst = append(dst, k)
	dst = append(dst, kinds[:k]...)
	tags := grow64(e.lvl[0].a, len(c.tags))
	for i, t := range c.tags {
		tags[i] = int64(e.tagMap[t])
	}
	e.lvl[0].a = tags
	dst = e.appendIvec(dst, tags, 1)
	for i := uint8(0); i < k; i++ {
		dst = e.appendVec(dst, c, kinds[i], 1)
	}
	return dst
}

func (e *encoder) appendVec(dst []byte, c *colBuilder, kind uint8, depth int) []byte {
	switch kind {
	case kindBool:
		return appendBoolVec(dst, c.bools, c.nbool)
	case kindInt:
		return e.appendIvec(dst, c.ints, depth)
	case kindFloat:
		return e.appendFvec(dst, c, depth)
	default:
		return e.appendBvec(dst, &c.bv[kind-kindStr], kind, depth)
	}
}

func appendBoolVec(dst []byte, words []uint64, n int) []byte {
	ones := 0
	for _, w := range words {
		ones += bits.OnesCount64(w)
	}
	if ones == 0 || ones == n {
		b := byte(0)
		if ones != 0 {
			b = 1
		}
		return append(dst, encConst, b)
	}
	dst = append(dst, encBitmap)
	nb := bitmapLen(n)
	for i := 0; i < nb; i++ {
		dst = append(dst, byte(words[i>>3]>>(uint(i&7)*8)))
	}
	return dst
}

// ---- int vectors ----

type ivStats struct {
	mn, mx, dmn, dmx int64
	runs             int
}

// statsIvec gathers min, max, delta min/max, and the run count of v in one
// pass. GOEXPERIMENT=simd builds on AVX-512 hosts replace it with an
// eight-lane kernel (stats_simd_amd64.go).
var statsIvec = statsIvecScalar

func statsIvecScalar(v []int64) ivStats {
	s := ivStats{mn: v[0], mx: v[0], runs: 1}
	if len(v) == 1 {
		return s
	}
	mn, mx := v[0], v[0]
	dmn, dmx := v[1]-v[0], v[1]-v[0]
	runs := 1
	prev := v[0]
	for _, x := range v[1:] {
		d := x - prev
		if d != 0 {
			runs++
		}
		mn = min(mn, x)
		mx = max(mx, x)
		dmn = min(dmn, d)
		dmx = max(dmx, d)
		prev = x
	}
	s.mn, s.mx, s.dmn, s.dmx, s.runs = mn, mx, dmn, dmx, runs
	return s
}

func forCost(n int, mn, mx int64) int {
	w := bitWidth(uint64(mx) - uint64(mn))
	return 1 + uvarintLen(zigzag(mn)) + 1 + packedLen(n, w)
}

func (s *ivStats) baseCosts(v []int64) (enc uint8, cost int) {
	n := len(v)
	if s.mn == s.mx {
		return encConst, 1 + uvarintLen(zigzag(s.mn))
	}
	enc, cost = encPlain, 1+4+8*n
	if c := forCost(n, s.mn, s.mx); c < cost {
		enc, cost = encFOR, c
	}
	if n > 1 {
		if c := uvarintLen(zigzag(v[0])) + forCost(n-1, s.dmn, s.dmx); c < cost {
			enc, cost = encDelta, c
		}
	}
	return enc, cost
}

// estimateIvec is a cheap size estimate (CONST/PLAIN/FOR/DELTA only).
func estimateIvec(v []int64) int {
	if len(v) == 0 {
		return 0
	}
	s := statsIvec(v)
	_, c := s.baseCosts(v)
	return c
}

func (e *encoder) appendIvec(dst []byte, v []int64, depth int) []byte {
	if len(v) == 0 {
		return dst
	}
	s := statsIvec(v)
	return e.appendIvecStats(dst, v, depth, &s)
}

// estimateStats returns estimateIvec's cost together with the stats, so a
// caller that later writes v can pass them to appendIvecStats.
func estimateStats(v []int64, s *ivStats) int {
	if len(v) == 0 {
		return 0
	}
	*s = statsIvec(v)
	_, c := s.baseCosts(v)
	return c
}

func (e *encoder) appendIvecStats(dst []byte, v []int64, depth int, sp *ivStats) []byte {
	return e.appendIvecOpt(dst, v, depth, sp, true)
}

// appendCodes writes dictionary codes, which use every value in [0, nd):
// a dictionary over them can never be smaller, so it is not priced.
func (e *encoder) appendCodes(dst []byte, codes []int64, depth int) []byte {
	if len(codes) == 0 {
		return dst
	}
	s := statsIvec(codes)
	return e.appendIvecOpt(dst, codes, depth, &s, false)
}

func (e *encoder) appendIvecOpt(dst []byte, v []int64, depth int, sp *ivStats, allowDict bool) []byte {
	n := len(v)
	s := *sp
	enc, cost := s.baseCosts(v)
	if enc == encConst {
		return appendUvarint(append(dst, encConst), zigzag(s.mn))
	}
	L := &e.lvl[depth]
	nested := depth+1 < maxDepth && depth < 2
	if nested && s.runs*3 <= n {
		vals := grow64(L.a, s.runs)
		lens := grow64(L.b, s.runs)
		// Branch-free run split: every step rewrites the current run's
		// value and tentative end, and advances at a boundary.
		j := 0
		for i := 1; i < n; i++ {
			vals[j], lens[j] = v[i-1], int64(i)
			if v[i] != v[i-1] {
				j++
			}
		}
		vals[j], lens[j] = v[n-1], int64(n)
		for k := j; k > 0; k-- {
			lens[k] -= lens[k-1]
		}
		L.a, L.b = vals, lens
		if c := 1 + uvarintLen(uint64(s.runs)) + estimateStats(vals, &L.sa) + estimateStats(lens, &L.sb); c < cost {
			enc, cost = encRLE, c
		}
	}
	if allowDict && nested && n >= 8 && bitWidth(uint64(s.mx)-uint64(s.mn)) > 1 {
		if c, ok := e.intDictPlan(L, v, &s, cost); ok {
			enc, cost = encDict, c
		}
	}
	dst = append(dst, enc)
	switch enc {
	case encPlain:
		dst = e.pad8(dst)
		for _, x := range v {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
		}
	case encFOR:
		dst = appendUvarint(dst, zigzag(s.mn))
		w := bitWidth(uint64(s.mx) - uint64(s.mn))
		dst = append(dst, byte(w))
		dst = appendPacked(dst, v, s.mn, w)
	case encDelta:
		dst = appendUvarint(dst, zigzag(v[0]))
		dst = appendUvarint(dst, zigzag(s.dmn))
		w := bitWidth(uint64(s.dmx) - uint64(s.dmn))
		dst = append(dst, byte(w))
		dst = appendDeltas(dst, v, s.dmn, w)
	case encRLE:
		dst = appendUvarint(dst, uint64(s.runs))
		dst = e.appendIvecStats(dst, L.a, depth+1, &L.sa)
		dst = e.appendIvecStats(dst, L.b, depth+1, &L.sb)
	case encDict:
		dst = appendUvarint(dst, uint64(len(L.dict)))
		dst = e.appendIvecStats(dst, L.dict, depth+1, &L.sd)
		dst = e.appendCodes(dst, L.codes, depth+1)
	}
	return dst
}

// intDictPlan prices a dictionary for v (stats s) and, only when it beats
// budget, fills L.dict (stats in L.sd) and L.codes and returns its cost.
//
// Codes must be narrower than FOR offsets to win, so at most 2^(w-1)
// distinct values are worth tracking. A small value range (< 2^16) is
// counted exactly with a bitset, giving a sorted dictionary (cheap to
// DELTA-encode) and rank-based codes without hashing; wider ranges use the
// bounded hash table, which abandons as soon as the bound is crossed.
func (e *encoder) intDictPlan(L *encLevel, v []int64, s *ivStats, budget int) (int, bool) {
	n := len(v)
	span := uint64(s.mx) - uint64(s.mn)
	w := bitWidth(span)
	capd := n / 2
	if w <= 32 {
		capd = min(capd, 1<<(w-1))
	}
	if span >= 1<<16 {
		nd, ok := e.intDict(L, v, budget, capd)
		if !ok {
			return 0, false
		}
		c := 1 + uvarintLen(uint64(nd)) + estimateStats(L.dict, &L.sd) + 2 + packedLen(n, bitWidth(uint64(nd-1)))
		return c, c < budget
	}
	nw := int(span>>6) + 1
	bs := L.bits[:0]
	if cap(bs) < nw {
		bs = make([]uint64, nw, nw+nw/4)
	}
	bs = bs[:nw]
	clear(bs)
	mn := s.mn
	nd := 0
	L.bits = bs
	for _, x := range v {
		b := uint64(x - mn)
		w, bit := &bs[b>>6], uint64(1)<<(b&63)
		if *w&bit == 0 {
			if nd++; nd > capd {
				return 0, false
			}
			*w |= bit
		}
	}
	// Cheapest the dictionary could be: its values cost at least one byte.
	codeCost := 2 + packedLen(n, bitWidth(uint64(nd-1)))
	if 1+uvarintLen(uint64(nd))+1+codeCost >= budget {
		return 0, false
	}
	dict := grow64(L.dict, nd)
	rank := L.rank[:0]
	j := 0
	for wi, word := range bs {
		rank = append(rank, int32(j))
		for word != 0 {
			dict[j] = mn + int64(wi<<6+bits.TrailingZeros64(word))
			j++
			word &= word - 1
		}
	}
	L.dict, L.rank = dict, rank
	c := 1 + uvarintLen(uint64(nd)) + estimateStats(dict, &L.sd) + codeCost
	if c >= budget {
		return 0, false
	}
	codes := grow64(L.codes, n)
	for i, x := range v {
		b := uint64(x - mn)
		codes[i] = int64(rank[b>>6]) + int64(bits.OnesCount64(bs[b>>6]&(1<<(b&63)-1)))
	}
	L.codes = codes
	return c, true
}

// appendDeltas packs v[i]-v[i-1]-dmn for i >= 1 at w bits.
func appendDeltas(dst []byte, v []int64, dmn int64, w uint) []byte {
	if w == 0 || len(v) < 2 {
		return dst
	}
	n := len(v) - 1
	at := len(dst)
	dst, out := growOut(dst, packedLen(n, w))
	if w == 64 {
		for i := 1; i < len(v); i++ {
			binary.LittleEndian.PutUint64(out[8*(i-1):], uint64(v[i]-v[i-1])-uint64(dmn))
		}
		return dst[:at+8*n]
	}
	var acc uint64
	var nb uint
	o := 0
	for i := 1; i < len(v); i++ {
		u := uint64(v[i]-v[i-1]) - uint64(dmn)
		acc |= u << nb
		nb += w
		if nb >= 64 {
			binary.LittleEndian.PutUint64(out[o:], acc)
			o += 8
			nb -= 64
			acc = u >> (w - nb)
			if nb == 0 {
				acc = 0
			}
		}
	}
	binary.LittleEndian.PutUint64(out[o:], acc)
	return dst[:at+packedLen(n, w)]
}

func hashInt(x uint64, shift uint) uint32 {
	return uint32((x * 0x9E3779B97F4A7C15) >> shift)
}

func tableBits(n int) uint {
	b := uint(bits.Len(uint(n)))
	return max(b+1, 4)
}

// intDict builds L.dict/L.codes for v, giving up when the dictionary could
// not beat budget bytes or grows past n/2 entries.
func (e *encoder) intDict(L *encLevel, v []int64, budget, capd int) (int, bool) {
	n := len(v)
	tb := tableBits(capd)
	size := 1 << tb
	if cap(L.ht) < size {
		L.ht = make([]int32, size)
	}
	ht := L.ht[:size]
	clear(ht)
	shift := 64 - tb
	mask := uint32(size - 1)
	dict := L.dict[:0]
	codes := grow64(L.codes, n)
	next := 2
	for i, x := range v {
		h := hashInt(uint64(x), shift)
		for {
			s := ht[h]
			if s == 0 {
				if len(dict) >= capd || (i >= 64 && len(dict)*4 > i*3) {
					L.dict, L.codes = dict, codes
					return 0, false
				}
				dict = append(dict, x)
				ht[h] = int32(len(dict))
				codes[i] = int64(len(dict) - 1)
				if len(dict) == next {
					next <<= 1
					if packedLen(n, bitWidth(uint64(len(dict)-1)))+len(dict) >= budget {
						L.dict, L.codes = dict, codes
						return 0, false
					}
				}
				break
			}
			if dict[s-1] == x {
				codes[i] = int64(s - 1)
				break
			}
			h = (h + 1) & mask
		}
	}
	L.dict, L.codes = dict, codes
	return len(dict), true
}

// ---- float vectors ----

func (e *encoder) appendFvec(dst []byte, c *colBuilder, depth int) []byte {
	v := c.floats
	n := len(v)
	first := math.Float64bits(v[0])
	same := true
	for _, f := range v[1:] {
		if math.Float64bits(f) != first {
			same = false
			break
		}
	}
	if same {
		return binary.LittleEndian.AppendUint64(append(dst, encConst), first)
	}
	enc, cost := encPlain, 1+4+8*n
	L := &e.lvl[depth]
	// ALP: scaled decimal integers plus exceptions.
	exp := -1
	if c.fdec == n {
		exp = c.fscale
	} else {
		exp = alpPickExponent(v)
	}
	nexc := 0
	var alpStats ivStats
	if exp >= 0 {
		ints := grow64(L.a, n)
		exc := L.exc[:0]
		excVal := L.excVal[:0]
		p := pow10[exp]
		last := int64(0)
		haveLast := false
		for i, f := range v {
			x := f * p
			if math.Abs(x) < 1<<53 {
				m := int64(math.Round(x))
				if math.Float64bits(float64(m)/p) == math.Float64bits(f) {
					ints[i] = m
					if !haveLast {
						for j := 0; j < i; j++ {
							ints[j] = m
						}
						haveLast = true
					}
					last = m
					continue
				}
			}
			ints[i] = last
			exc = append(exc, int64(i))
			excVal = append(excVal, math.Float64bits(f))
		}
		L.a, L.exc, L.excVal = ints, exc, excVal
		nexc = len(exc)
		if nexc*4 <= n {
			c := 2 + estimateStats(ints, &alpStats) + uvarintLen(uint64(nexc)) + estimateIvec(exc) + 8*nexc
			if c < cost {
				enc, cost = encALP, c
			}
		}
	}
	// DICT on the bit patterns.
	if n >= 8 && depth+1 < maxDepth {
		bitsv := grow64(L.b, n)
		for i, f := range v {
			bitsv[i] = int64(math.Float64bits(f))
		}
		L.b = bitsv
		if nd, ok := e.intDict(L, bitsv, cost, n/2); ok {
			c := 1 + uvarintLen(uint64(nd)) + 8*nd + 2 + packedLen(n, bitWidth(uint64(nd-1)))
			if c < cost {
				enc, cost = encDict, c
			}
		}
	}
	dst = append(dst, enc)
	switch enc {
	case encPlain:
		dst = e.pad8(dst)
		for _, f := range v {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(f))
		}
	case encALP:
		dst = append(dst, byte(exp))
		dst = e.appendIvecStats(dst, L.a, depth+1, &alpStats)
		dst = appendUvarint(dst, uint64(nexc))
		if nexc > 0 {
			dst = e.appendIvec(dst, L.exc, depth+1)
			for _, b := range L.excVal {
				dst = binary.LittleEndian.AppendUint64(dst, b)
			}
		}
	case encDict:
		dst = appendUvarint(dst, uint64(len(L.dict)))
		for _, b := range L.dict {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(b))
		}
		dst = e.appendCodes(dst, L.codes, depth+1)
	}
	return dst
}

// alpPickExponent samples v and returns the smallest decimal exponent that
// round-trips the most sampled values, or -1 when fewer than half do.
func alpPickExponent(v []float64) int {
	const samples = 32
	step := max(len(v)/samples, 1)
	best, bestHits, total := -1, 0, 0
	for e := 0; e < len(pow10); e++ {
		p := pow10[e]
		hits := 0
		total = 0
		for i := 0; i < len(v); i += step {
			total++
			f := v[i]
			x := f * p
			if math.Abs(x) < 1<<53 {
				m := int64(math.Round(x))
				if math.Float64bits(float64(m)/p) == math.Float64bits(f) {
					hits++
				}
			}
		}
		if hits > bestHits {
			best, bestHits = e, hits
			if hits == total {
				break
			}
		}
	}
	if bestHits*2 < total {
		return -1
	}
	return best
}

// ---- bytes vectors ----

// appendBvec writes a bytes vector of the values refs (total bytes in all).
func (e *encoder) appendBvec(dst []byte, acc *bytesAcc, kind uint8, depth int) []byte {
	refs, total := acc.refs, acc.total
	n := len(refs)
	L := &e.lvl[depth]
	lens := grow64(L.b, n)
	for i, r := range refs {
		lens[i] = int64(len(r))
	}
	L.b = lens
	if e.force == encOff32 || e.force == encPlain {
		return e.writeBytesPlain(dst, acc, lens, depth, e.force)
	}
	var ls ivStats
	plainCost := 1 + estimateStats(lens, &ls) + total
	if ls.mn == ls.mx && n >= 2 && (acc.dictLive() && len(acc.dvals) == 1 || allEqual(refs)) {
		dst = append(dst, encConst)
		dst = appendUvarint(dst, uint64(len(refs[0])))
		return append(dst, refs[0]...)
	}
	tmplCost, tmplOK := 0, false
	if kind == kindStr && ls.mn == ls.mx && ls.mn > 0 && ls.mn <= maxTemplateLen && n >= 2 {
		tmplCost, tmplOK = e.planTemplate(L, refs, int(ls.mn))
		tmplOK = tmplOK && tmplCost < plainCost
	}
	best := plainCost
	if tmplOK {
		best = tmplCost
	}
	if acc.dictLive() {
		// The builder already deduplicated these values; apply bytesDict's
		// give-up rules so the choice matches a fresh pass.
		nd, dictData := len(acc.dvals), acc.dbytes
		if nd <= max(n/2, 1) && dictData < best {
			dlens := grow64(L.dict, nd)
			for i, v := range acc.dvals {
				dlens[i] = int64(len(v))
			}
			L.dict = dlens
			c := 1 + uvarintLen(uint64(nd)) + estimateStats(dlens, &L.sd) + dictData + 2 + packedLen(n, bitWidth(uint64(nd-1)))
			if c < best {
				dst = append(dst, encDict)
				dst = appendUvarint(dst, uint64(nd))
				dst = e.appendIvecStats(dst, dlens, depth+1, &L.sd)
				for _, v := range acc.dvals {
					dst = append(dst, v...)
				}
				return e.appendCodes(dst, acc.codes, depth+1)
			}
		}
	} else if nd, dictData, ok := e.bytesDict(L, refs, best); ok {
		dlens := grow64(L.dict, nd)
		for i, idx := range L.dictIdx {
			dlens[i] = int64(len(refs[idx]))
		}
		L.dict = dlens
		c := 1 + uvarintLen(uint64(nd)) + estimateStats(dlens, &L.sd) + dictData + 2 + packedLen(n, bitWidth(uint64(nd-1)))
		if c < best {
			dst = append(dst, encDict)
			dst = appendUvarint(dst, uint64(nd))
			dst = e.appendIvecStats(dst, dlens, depth+1, &L.sd)
			for _, idx := range L.dictIdx {
				dst = append(dst, refs[idx]...)
			}
			return e.appendCodes(dst, L.codes, depth+1)
		}
	}
	if tmplOK {
		at := len(dst)
		dst = e.writeTemplate(dst, L, refs[0], n, depth)
		if n*L.tmplWidth <= templateMaxRatio*(len(dst)-at) {
			return dst
		}
		dst = dst[:at]
	}
	dst = append(dst, encPlain)
	dst = e.appendIvecStats(dst, lens, depth+1, &ls)
	return acc.appendAll(dst)
}

// allEqual reports whether every value equals the first.
func allEqual(refs []string) bool {
	first := refs[0]
	for _, r := range refs[1:] {
		if r != first {
			return false
		}
	}
	return true
}

// appendAll appends the concatenation of the values with one capacity
// check: whole slabs for copied values, one move per value when borrowed.
func (a *bytesAcc) appendAll(dst []byte) []byte {
	at := len(dst)
	dst, out := growOut(dst, a.total)
	if a.copied == len(a.refs) {
		o := 0
		for k := 0; k < a.si; k++ {
			o += copy(out[o:], a.slabs[k])
		}
		copy(out[o:], a.slab)
	} else {
		o := 0
		for _, r := range a.refs {
			o += copy(out[o:], r)
		}
	}
	return dst[:at+a.total]
}

// planTemplate checks whether every value (all exactly width bytes) agrees
// with the first value on every non-digit byte and is an ASCII digit wherever
// the values differ. Positions where all values agree become template
// literals; the varying digit positions form runs, split into fields of at
// most four digits, each carried as an integer vector (values < 10^k). So
// "2024-03-15T10:30:00Z" keeps "2024-03-" as literals and ships day, hour,
// minute and second as small RLE/FOR vectors. Decoding a field is one
// two-digit table lookup per two digits.
func (e *encoder) planTemplate(L *encLevel, refs []string, width int) (int, bool) {
	n := len(refs)
	first := stringBytes(refs[0])[:width:width]
	var mask [maxTemplateLen / 8]byte
	if width >= 8 {
		// Word-at-a-time: OR together the byte positions that differ from
		// the first value, requiring every differing byte to be a digit.
		nw := (width + 7) / 8
		var fw, vary [maxTemplateLen / 8]uint64
		for k := 0; k < max(nw, 3); k++ {
			fw[k] = binary.LittleEndian.Uint64(first[min(k*8, width-8):])
		}
		// Branch-free per value: OR together where values differ from the
		// first and where any value has a non-digit. A position that varies
		// and ever holds a non-digit disqualifies the template (checked
		// every 32 values, so non-template data bails out at once).
		var nondig [maxTemplateLen / 8]uint64
		violates := func() bool {
			for k := 0; k < nw; k++ {
				if nonzeroBytes(vary[k])&nonzeroBytes(nondig[k]) != 0 {
					return true
				}
			}
			return false
		}
		if nw <= 3 {
			// Up to 24 bytes: three words kept in registers.
			o1, o2 := min(8, width-8), min(16, width-8)
			var v0, v1, v2, n0, n1, n2 uint64
			for i := 1; i < n; i++ {
				v := stringBytes(refs[i])[:width:width]
				x0 := binary.LittleEndian.Uint64(v)
				x1 := binary.LittleEndian.Uint64(v[o1:])
				x2 := binary.LittleEndian.Uint64(v[o2:])
				v0, v1, v2 = v0|(x0^fw[0]), v1|(x1^fw[1]), v2|(x2^fw[2])
				n0, n1, n2 = n0|nonDigitBytes(x0), n1|nonDigitBytes(x1), n2|nonDigitBytes(x2)
				if i&31 == 0 && (nonzeroBytes(v0)&nonzeroBytes(n0)|nonzeroBytes(v1)&nonzeroBytes(n1)|
					nonzeroBytes(v2)&nonzeroBytes(n2)) != 0 {
					return 0, false
				}
			}
			vary[0], vary[1], vary[2] = v0, v1, v2
			nondig[0], nondig[1], nondig[2] = n0, n1, n2
			if nw < 3 { // the third load repeated an earlier word
				vary[2], nondig[2] = 0, 0
			}
		} else {
			for i := 1; i < n; i++ {
				v := stringBytes(refs[i])[:width:width]
				for k := 0; k < nw; k++ {
					x := binary.LittleEndian.Uint64(v[min(k*8, width-8):])
					vary[k] |= x ^ fw[k]
					nondig[k] |= nonDigitBytes(x)
				}
				if i&31 == 0 && violates() {
					return 0, false
				}
			}
		}
		if violates() {
			return 0, false
		}
		for k := 0; k < nw; k++ {
			if vary[k] == 0 {
				continue
			}
			nzb := nonzeroBytes(vary[k])
			if nzb&nonzeroBytes(nonDigitBytes(fw[k])) != 0 {
				return 0, false
			}
			base := min(k*8, width-8)
			for j := 0; j < 8; j++ {
				if nzb>>(8*j+7)&1 != 0 {
					p := base + j
					mask[p>>3] |= 1 << (p & 7)
				}
			}
		}
	} else {
		for i := 1; i < n; i++ {
			v := stringBytes(refs[i])[:width:width]
			for p, b := range v {
				if b != first[p] {
					if first[p]-'0' > 9 || b-'0' > 9 {
						return 0, false
					}
					mask[p>>3] |= 1 << (p & 7)
				}
			}
		}
	}
	var fpos [maxTemplateLen]uint8
	var flen [maxTemplateLen]uint8
	nf := templateFields(mask[:], width, &fpos, &flen)
	if nf == 0 {
		return 0, false
	}
	L.tmplWidth, L.tmplFields, L.tmplMask = width, nf, mask
	L.fields = grow64(L.fields, nf*n)
	fields := L.fields
	// Field by field over the values: each field is one little word load
	// and a few multiply-adds (loads stay inside the value).
	for f := 0; f < nf; f++ {
		out := fields[f*n : (f+1)*n]
		p, k := int(fpos[f]), int(flen[f])
		switch {
		case k == 1:
			for i, r := range refs {
				out[i] = int64(r[p] - '0')
			}
		case k == 2:
			for i, r := range refs {
				x := binary.LittleEndian.Uint16(stringBytes(r)[p:p+2]) - 0x3030
				out[i] = int64(x&0xFF)*10 + int64(x>>8)
			}
		case p+4 <= width:
			sh := uint(4-k) * 8 // drop bytes past the field
			for i, r := range refs {
				x := (binary.LittleEndian.Uint32(stringBytes(r)[p:p+4]) - 0x30303030) << sh
				out[i] = int64(x&0xFF)*1000 + int64(x>>8&0xFF)*100 + int64(x>>16&0xFF)*10 + int64(x>>24)
			}
		default:
			for i, r := range refs {
				var x int64
				for _, b := range []byte(r[p : p+k]) {
					x = x*10 + int64(b-'0')
				}
				out[i] = x
			}
		}
	}
	cost := 3 + width + bitmapLen(width)
	for f := 0; f < nf; f++ {
		cost += estimateStats(fields[f*n:(f+1)*n], &L.fstats[f])
	}
	return cost, true
}

// nonDigitBytes returns a word whose bytes are nonzero exactly where x's
// bytes are not ASCII digits.
func nonDigitBytes(x uint64) uint64 {
	const lo, hi = 0x0F0F0F0F0F0F0F0F, 0xF0F0F0F0F0F0F0F0
	return (x&hi ^ 0x3030303030303030) | ((x&lo + 0x0606060606060606) & hi)
}

// nonzeroBytes sets the top bit of every nonzero byte of x (and clears the
// rest).
func nonzeroBytes(x uint64) uint64 {
	const low7 = 0x7F7F7F7F7F7F7F7F
	return ((x&low7 + low7) | x) &^ low7
}

// templateFields splits the set bits of mask (positions < width) into runs
// of consecutive positions and each run into fields of at most four digits,
// left to right. Encoder and decoder share it.
func templateFields(mask []byte, width int, pos, length *[maxTemplateLen]uint8) int {
	nf := 0
	for p := 0; p < width; {
		if mask[p>>3]>>(p&7)&1 == 0 {
			p++
			continue
		}
		k := 0
		for p+k < width && k < 4 && mask[(p+k)>>3]>>((p+k)&7)&1 != 0 {
			k++
		}
		pos[nf], length[nf] = uint8(p), uint8(k)
		nf++
		p += k
	}
	return nf
}

func (e *encoder) writeTemplate(dst []byte, L *encLevel, first string, n, depth int) []byte {
	width := L.tmplWidth
	dst = append(dst, encTemplate, byte(width))
	dst = append(dst, L.tmplMask[:bitmapLen(width)]...)
	for p, b := range stringBytes(first)[:width] {
		if L.tmplMask[p>>3]>>(p&7)&1 != 0 {
			b = 0
		}
		dst = append(dst, b)
	}
	dst = append(dst, byte(L.tmplFields))
	for f := 0; f < L.tmplFields; f++ {
		dst = e.appendIvecStats(dst, L.fields[f*n:(f+1)*n], depth+1, &L.fstats[f])
	}
	return dst
}

// bytesDict assigns dictionary codes (first-occurrence order) into L.codes
// and first-occurrence value indexes into L.dictIdx. It gives up when the
// values look unique, the dictionary cannot beat budget, or a probe sequence
// grows long (adversarial collisions).
//
// A value of at most 16 bytes is its own key: the table stores its two
// zero-padded words and its length next to the code, so a probe compares
// three slot fields loaded in parallel and never touches the value bytes
// again. Longer values store a seeded hash and are confirmed with one
// compare against the first occurrence.
func (e *encoder) bytesDict(L *encLevel, refs []string, budget int) (nd, dictData int, ok bool) {
	if !e.seeded {
		e.seed = maphash.MakeSeed()
		e.seeded = true
	}
	n := len(refs)
	capd := max(n/2, 1)
	tb := tableBits(capd)
	size := 1 << tb
	if cap(L.bhc) < size {
		L.bhc = make([]uint32, size)
		L.bk0 = make([]uint64, size)
		L.bk1 = make([]uint64, size)
	}
	hc, k0, k1 := L.bhc[:size], L.bk0[:size], L.bk1[:size]
	clear(hc)
	mask := uint64(size - 1)
	idxs := L.dictIdx[:0]
	codes := grow64(L.codes, n)
	defer func() { L.dictIdx, L.codes = idxs, codes }()
	for i, r := range refs {
		ln := uint32(len(r))
		var w0, w1, h uint64
		lnTag := uint32(255)
		if ln <= 16 {
			w0, w1 = wordsUpTo16(stringBytes(r))
			h = mixWords(w0^uint64(ln)<<56, w1)
			lnTag = ln
		} else {
			h = maphash.String(e.seed, r)
			w0 = h
		}
		slot := h & mask
		for probes := 0; ; probes++ {
			c := hc[slot]
			if c == 0 {
				if len(idxs) >= capd || (i >= 64 && len(idxs)*4 > i*3) {
					return 0, 0, false
				}
				idxs = append(idxs, int32(i))
				hc[slot] = lnTag<<24 | uint32(len(idxs))
				k0[slot], k1[slot] = w0, w1
				codes[i] = int64(len(idxs) - 1)
				dictData += int(ln)
				if dictData >= budget {
					return 0, 0, false
				}
				break
			}
			if c>>24 == lnTag && k0[slot] == w0 && k1[slot] == w1 {
				code := c&(1<<24-1) - 1
				if lnTag != 255 || refs[idxs[code]] == r {
					codes[i] = int64(code)
					break
				}
			}
			if probes >= 32 {
				return 0, 0, false
			}
			slot = (slot + 1) & mask
		}
	}
	return len(idxs), dictData, true
}

// wordsUpTo16 returns b (at most 16 bytes) as two zero-padded little-endian
// words, using overlapping loads that stay inside b.
func wordsUpTo16(b []byte) (uint64, uint64) {
	switch n := len(b); {
	case n > 8:
		w1 := binary.LittleEndian.Uint64(b[n-8:]) >> (uint(16-n) * 8)
		return binary.LittleEndian.Uint64(b), w1
	case n == 8:
		return binary.LittleEndian.Uint64(b), 0
	case n >= 4:
		lo := uint64(binary.LittleEndian.Uint32(b))
		hi := uint64(binary.LittleEndian.Uint32(b[n-4:]))
		return lo | hi<<(uint(n-4)*8), 0
	case n > 0:
		return uint64(b[0]) | uint64(b[n/2])<<(uint(n/2)*8) | uint64(b[n-1])<<(uint(n-1)*8), 0
	}
	return 0, 0
}

func mixWords(a, b uint64) uint64 {
	h := (a^0x9E3779B97F4A7C15)*0xBF58476D1CE4E5B9 ^ (b^0xD6E8FEB86659FD93)*0x94D049BB133111EB
	return h ^ h>>29 ^ h>>47
}

func (e *encoder) writeBytesPlain(dst []byte, acc *bytesAcc, lens []int64, depth int, enc uint8) []byte {
	dst = append(dst, enc)
	if enc == encOff32 {
		dst = e.pad8(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		end := uint32(0)
		for _, r := range acc.refs {
			end += uint32(len(r))
			dst = binary.LittleEndian.AppendUint32(dst, end)
		}
		return acc.appendAll(dst)
	}
	dst = e.appendIvec(dst, lens, depth+1)
	return acc.appendAll(dst)
}

// simdBackendName names the active vector kernel set ("" when scalar).
var simdBackendName = ""
