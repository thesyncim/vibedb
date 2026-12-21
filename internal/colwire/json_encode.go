package colwire

import (
	"hash/maphash"
	"math/bits"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// SHAPED JSON vectors (see doc.go): every document of a JSON vector is split
// into a skeleton (its exact bytes with each leaf value cut out and replaced
// by a marker byte) and its leaf values. Documents with byte-identical
// skeletons share a shape; each shape carries one typed leaf column per
// marker, so keys, punctuation, and whitespace are stored once per batch and
// leaves reuse the integer/string vector encodings.

const (
	encShaped uint8 = 10 // JSON only

	// Leaf value types inside a leaf vector, in wire order.
	leafLit      uint8 = 0 // null / false / true as code 0 / 1 / 2
	leafInt      uint8 = 1 // canonical int64 spelling
	leafDec      uint8 = 2 // -?(0|[1-9]\d*)\.\d*[1-9], at most 18 digits
	leafStr      uint8 = 3 // string without escapes: the bytes between the quotes
	leafRaw      uint8 = 4 // any other value, exact bytes
	numLeafTypes       = 5

	markScalar byte = 0x01 // skeleton marker: one leaf value
	markList   byte = 0x02 // skeleton marker: comma-separated scalar list

	jsonMaxDepth   = 16   // object nesting kept in skeletons; deeper is a raw leaf
	jsonMaxMarkers = 1024 // markers per skeleton
	jsonMaxSkel    = 1 << 16
	jsonMaxShapes  = 1024
	jsonMaxRatio   = 64 // reconstructed bytes and leaf values per encoded byte
	jsonSlack      = 64 << 10
	jsonMinRows    = 2
	jsonSample     = 16 << 10 // LZ4 sample for the raw-size estimate
)

// jsonOutLimit bounds the reconstructed bytes (and, separately, the leaf
// values) of a SHAPED vector of encLen encoded bytes. Encoder and decoder
// share it.
func jsonOutLimit(encLen int) int { return jsonMaxRatio*encLen + jsonSlack }

type jsonEnc struct {
	lz4On    bool
	thr      int
	maxBytes int
	outTotal int // reconstructed bytes of the SHAPED vectors in this batch

	ents   []vibejson.IndexEntry
	skel   []byte
	refs   []leafRef
	rowSh  []int32 // per document: shape index, or -1 for a raw row
	ids    []int64
	tmp    []int64
	shapes []shapeAcc
	ht     []int32
	arena  []byte // skeleton bytes of all shapes
	leaves []leafAcc
	rawAcc leafAcc

	seed   maphash.Seed
	seeded bool
	lz     lz4.Compressor
	zbuf   []byte
}

type leafRef struct {
	ent  int32
	list bool
}

type shapeAcc struct {
	off, n   int32 // skeleton in arena
	hash     uint64
	leaf0    int32
	nmark    int32
	rows     int
	rawBytes int
	id       int32
}

// leafAcc accumulates one marker's values in row order.
type leafAcc struct {
	mask   uint8
	n      int
	tags   []uint8
	lits   []int64
	ints   []int64
	decI   []int64
	decF   []int64
	decS   []int64
	str    bytesAcc
	raw    bytesAcc
	list   bool
	lens   []int64
	elem   int32
	values int // leaf values including list elements
}

func (l *leafAcc) reset(list bool) {
	l.mask, l.n, l.values, l.list, l.elem = 0, 0, 0, list, -1
	l.tags = l.tags[:0]
	l.lits = l.lits[:0]
	l.ints = l.ints[:0]
	l.decI = l.decI[:0]
	l.decF = l.decF[:0]
	l.decS = l.decS[:0]
	l.lens = l.lens[:0]
	l.str.data, l.str.ends = l.str.data[:0], l.str.ends[:0]
	l.raw.data, l.raw.ends = l.raw.data[:0], l.raw.ends[:0]
}

// begin is called by AppendBatch before any column is encoded.
func (j *jsonEnc) begin(opts Options) {
	thr := opts.CompressThreshold
	if thr == 0 {
		thr = DefaultCompressThreshold
	}
	j.lz4On = opts.Compression == CompressAuto && thr > 0
	j.thr = thr
	j.maxBytes = orDefault(opts.MaxBytes, DefaultMaxBytes)
	j.outTotal = 0
}

func (l *leafAcc) tag(t uint8) {
	l.tags = append(l.tags, t)
	l.mask |= 1 << t
	l.n++
}

func (l *leafAcc) pushRaw(b []byte) {
	l.raw.push(b)
	l.tag(leafRaw)
}

// pushScalar classifies one tape entry and appends it.
func (l *leafAcc) pushScalar(src []byte, e *vibejson.IndexEntry) {
	b := src[e.Start:e.End]
	switch e.Kind() {
	case document.Null:
		l.lits = append(l.lits, 0)
		l.tag(leafLit)
	case document.Bool:
		v := int64(1)
		if b[0] == 't' {
			v = 2
		}
		l.lits = append(l.lits, v)
		l.tag(leafLit)
	case document.String:
		if e.Flags()&document.TapeFlagEscaped == 0 {
			l.str.push(b[1 : len(b)-1])
			l.tag(leafStr)
			return
		}
		l.pushRaw(b)
	case document.Number:
		if e.Flags()&document.TapeFlagInt != 0 {
			if v, ok := parseCanonInt(b); ok {
				l.ints = append(l.ints, v)
				l.tag(leafInt)
				return
			}
		} else if ip, fp, s, ok := parseDecText(b); ok {
			l.decI = append(l.decI, ip)
			l.decF = append(l.decF, fp)
			l.decS = append(l.decS, int64(s))
			l.tag(leafDec)
			return
		}
		l.pushRaw(b)
	default:
		l.pushRaw(b)
	}
}

// parseCanonInt parses b when it is exactly strconv.FormatInt of an int64.
func parseCanonInt(b []byte) (int64, bool) {
	neg := len(b) > 0 && b[0] == '-'
	d := b
	if neg {
		d = b[1:]
	}
	if len(d) == 0 || len(d) > 19 || (d[0] == '0' && (len(d) > 1 || neg)) {
		return 0, false
	}
	var u uint64
	for _, c := range d {
		if c-'0' > 9 {
			return 0, false
		}
		u = u*10 + uint64(c-'0')
	}
	if len(d) == 19 && (u < 1e18 || u > 1<<63-1+boolU(neg)) {
		return 0, false
	}
	if neg {
		return -int64(u), true
	}
	return int64(u), true
}

func boolU(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// parseDecText recognizes -?(0|[1-9]\d*)\.\d*[1-9] with at most 18 digits
// and returns the integer part ip, the fraction digits fp (both negated for
// a negative number) and the fraction length s, so the spelling is exactly
// putDec(ip, fp, s).
func parseDecText(b []byte) (ip, fp int64, s int, ok bool) {
	i := 0
	neg := false
	if len(b) > 0 && b[0] == '-' {
		neg = true
		i = 1
	}
	if i >= len(b) {
		return 0, 0, 0, false
	}
	start := i
	var u uint64
	if b[i] == '0' {
		i++
	} else {
		for i < len(b) && b[i]-'0' <= 9 {
			u = u*10 + uint64(b[i]-'0')
			i++
		}
	}
	nint := i - start
	if nint == 0 || i >= len(b) || b[i] != '.' {
		return 0, 0, 0, false
	}
	i++
	fs := i
	var f uint64
	for i < len(b) && b[i]-'0' <= 9 {
		f = f*10 + uint64(b[i]-'0')
		i++
		if i-fs+nint > 18 {
			return 0, 0, 0, false
		}
	}
	s = i - fs
	if i != len(b) || s == 0 || b[i-1] == '0' {
		return 0, 0, 0, false
	}
	if neg {
		return -int64(u), -int64(f), s, true
	}
	return int64(u), int64(f), s, true
}

// listOK reports whether the array at ents[k] holds only scalars separated
// by single commas with no whitespace anywhere inside the brackets.
func listOK(src []byte, ents []vibejson.IndexEntry, k int) bool {
	a := &ents[k]
	cnt := int(a.Count())
	if cnt == 0 {
		return a.End == a.Start+2
	}
	if int(a.Next) != cnt+1 || k+cnt >= len(ents) {
		return false
	}
	pos := a.Start + 1
	for c := 1; c <= cnt; c++ {
		e := &ents[k+c]
		if kd := e.Kind(); kd == document.Array || kd == document.Object || e.Start != pos {
			return false
		}
		if c < cnt {
			if src[e.End] != ',' {
				return false
			}
			pos = e.End + 1
		} else if e.End != a.End-1 {
			return false
		}
	}
	return true
}

type skelWalk struct {
	j    *jsonEnc
	src  []byte
	ents []vibejson.IndexEntry
	prev uint32
}

func (w *skelWalk) mark(k int, start, end uint32, m byte) bool {
	j := w.j
	if len(j.refs) >= jsonMaxMarkers {
		return false
	}
	j.skel = append(j.skel, w.src[w.prev:start]...)
	j.skel = append(j.skel, m)
	w.prev = end
	j.refs = append(j.refs, leafRef{ent: int32(k), list: m == markList})
	return true
}

func (w *skelWalk) value(k, depth int) bool {
	v := &w.ents[k]
	switch v.Kind() {
	case document.Object:
		if depth < jsonMaxDepth {
			return w.object(k, depth+1)
		}
	case document.Array:
		if listOK(w.src, w.ents, k) {
			return w.mark(k, v.Start+1, v.End-1, markList)
		}
	}
	return w.mark(k, v.Start, v.End, markScalar)
}

func (w *skelWalk) object(i, depth int) bool {
	end := i + int(w.ents[i].Next)
	for k := i + 1; k < end; {
		k++ // the member key is part of the skeleton
		if !w.value(k, depth) {
			return false
		}
		k += int(w.ents[k].Next)
	}
	return true
}

// skeletonize builds j.skel and j.refs for doc, which must already be
// indexed into j.ents.
func (j *jsonEnc) skeletonize(doc []byte, ents []vibejson.IndexEntry) bool {
	j.skel = j.skel[:0]
	j.refs = j.refs[:0]
	w := skelWalk{j: j, src: doc, ents: ents}
	if !w.value(0, 0) {
		return false
	}
	j.skel = append(j.skel, doc[w.prev:]...)
	return len(j.skel) <= jsonMaxSkel
}

func (j *jsonEnc) index(doc []byte) ([]vibejson.IndexEntry, bool) {
	if len(doc) == 0 || (doc[0] != '{' && doc[0] != '[') {
		return nil, false
	}
	if cap(j.ents) < 64 {
		j.ents = make([]vibejson.IndexEntry, 64)
	}
	for {
		idx, err := vibejson.BuildIndex(doc, j.ents[:cap(j.ents)])
		if err == nil {
			return idx.Entries, true
		}
		if err != document.ErrIndexFull {
			return nil, false
		}
		need, err := vibejson.RequiredIndexEntries(doc)
		if err != nil || need <= cap(j.ents) {
			return nil, false
		}
		j.ents = make([]vibejson.IndexEntry, need)
	}
}

func (j *jsonEnc) newLeaf(list bool) int32 {
	if len(j.leaves) < cap(j.leaves) {
		j.leaves = j.leaves[:len(j.leaves)+1]
	} else {
		j.leaves = append(j.leaves, leafAcc{})
	}
	i := int32(len(j.leaves) - 1)
	j.leaves[i].reset(list)
	return i
}

// shapeOf finds or adds the shape of j.skel/j.refs; -1 when the table is
// full.
func (j *jsonEnc) shapeOf() int32 {
	h := maphash.Bytes(j.seed, j.skel)
	mask := uint64(len(j.ht) - 1)
	for p := h & mask; ; p = (p + 1) & mask {
		s := j.ht[p]
		if s == 0 {
			if len(j.shapes) >= jsonMaxShapes {
				return -1
			}
			id := int32(len(j.shapes))
			sh := shapeAcc{off: int32(len(j.arena)), n: int32(len(j.skel)), hash: h, nmark: int32(len(j.refs))}
			j.arena = append(j.arena, j.skel...)
			sh.leaf0 = int32(len(j.leaves))
			for _, rf := range j.refs {
				j.newLeaf(rf.list)
			}
			for m, rf := range j.refs {
				if rf.list {
					e := j.newLeaf(false)
					j.leaves[sh.leaf0+int32(m)].elem = e
				}
			}
			j.shapes = append(j.shapes, sh)
			j.ht[p] = id + 1
			if len(j.shapes)*2 > len(j.ht) {
				j.rehash()
			}
			return id
		}
		sh := &j.shapes[s-1]
		if sh.hash == h && string(j.arena[sh.off:sh.off+sh.n]) == string(j.skel) {
			return s - 1
		}
	}
}

func (j *jsonEnc) rehash() {
	size := len(j.ht) * 2
	j.ht = make([]int32, size)
	mask := uint64(size - 1)
	for i := range j.shapes {
		p := j.shapes[i].hash & mask
		for j.ht[p] != 0 {
			p = (p + 1) & mask
		}
		j.ht[p] = int32(i) + 1
	}
}

// addDoc shreds one document into its shape's leaf accumulators.
func (j *jsonEnc) addDoc(doc []byte) int32 {
	ents, ok := j.index(doc)
	if !ok || !j.skeletonize(doc, ents) || (len(j.refs) == 1 && len(j.skel) == 1) {
		return -1
	}
	s := j.shapeOf()
	if s < 0 {
		return -1
	}
	sh := &j.shapes[s]
	sh.rows++
	sh.rawBytes += len(doc)
	leaves := j.leaves[sh.leaf0 : sh.leaf0+sh.nmark]
	for m, rf := range j.refs {
		l := &leaves[m]
		e := &ents[rf.ent]
		if !rf.list {
			l.pushScalar(doc, e)
			l.values++
			continue
		}
		cnt := int(e.Count())
		l.lens = append(l.lens, int64(cnt))
		l.n++
		l.values += cnt + 1
		el := &j.leaves[l.elem]
		for c := 1; c <= cnt; c++ {
			el.pushScalar(doc, &ents[int(rf.ent)+c])
		}
	}
	return s
}

func (e *encoder) appendShapedJSON(dst []byte, data []byte, ends []uint32) ([]byte, bool) {
	j := &e.js
	n := len(ends)
	if n < jsonMinRows {
		return dst, false
	}
	if !j.seeded {
		j.seed = maphash.MakeSeed()
		j.seeded = true
	}
	j.shapes = j.shapes[:0]
	j.leaves = j.leaves[:0]
	j.arena = j.arena[:0]
	if len(j.ht) == 0 {
		j.ht = make([]int32, 64)
	} else {
		clear(j.ht)
	}
	if cap(j.rowSh) < n {
		j.rowSh = make([]int32, n)
	}
	rowSh := j.rowSh[:n]
	lo := uint32(0)
	for i, end := range ends {
		rowSh[i] = j.addDoc(data[lo:end])
		lo = end
	}
	// Shapes whose fixed cost is not repaid by their rows go raw.
	nid := int32(0)
	for i := range j.shapes {
		sh := &j.shapes[i]
		sh.id = -1
		if e.force == encShaped || sh.rawBytes >= 4*(int(sh.n)+4*int(sh.nmark))+16 {
			sh.id = nid
			nid++
		}
	}
	if nid == 0 {
		return dst, false
	}
	raw := &j.rawAcc
	raw.reset(false)
	ids := grow64(j.ids, n)
	j.ids = ids
	rawID := nid
	lo = 0
	for i, end := range ends {
		s := rowSh[i]
		if s >= 0 && j.shapes[s].id >= 0 {
			ids[i] = int64(j.shapes[s].id)
		} else {
			ids[i] = int64(rawID)
			raw.pushRaw(data[lo:end])
		}
		lo = end
	}
	nshape := int(nid)
	if raw.n > 0 {
		nshape++
	}
	at := len(dst)
	dst = append(dst, encShaped)
	dst = appendUvarint(dst, uint64(nshape))
	dst = e.appendIvec(dst, ids, 0)
	values := 0
	for i := range j.shapes {
		sh := &j.shapes[i]
		if sh.id < 0 {
			continue
		}
		dst = appendUvarint(dst, uint64(sh.n))
		dst = append(dst, j.arena[sh.off:sh.off+sh.n]...)
		for m := int32(0); m < sh.nmark; m++ {
			l := &j.leaves[sh.leaf0+m]
			values += l.values
			if l.list {
				dst = e.appendIvec(dst, l.lens, 0)
				dst = e.appendLeafVals(dst, &j.leaves[l.elem])
			} else {
				dst = e.appendLeafVals(dst, l)
			}
		}
	}
	if raw.n > 0 {
		dst = append(dst, 1, markScalar)
		dst = e.appendLeafVals(dst, raw)
		values += raw.n
	}
	size := len(dst) - at
	lim := jsonOutLimit(size)
	if len(data) > lim || values > lim || j.outTotal+len(data) > j.maxBytes {
		return dst[:at], false
	}
	if e.force != encShaped && !j.wins(dst[at:], data, ends) {
		return dst[:at], false
	}
	j.outTotal += len(data)
	return dst, true
}

// wins reports whether the SHAPED encoding enc beats the raw vector, and
// raw+LZ4 when whole-batch compression is likely to apply.
func (j *jsonEnc) wins(enc, data []byte, ends []uint32) bool {
	mn, mx := uint32(1<<32-1), uint32(0)
	prev := uint32(0)
	for _, end := range ends {
		l := end - prev
		mn, mx = min(mn, l), max(mx, l)
		prev = end
	}
	plain := 1 + forCost(len(ends), int64(mn), int64(mx)) + len(data)
	if len(enc) >= plain {
		return false
	}
	if !j.lz4On || plain < j.thr {
		return true
	}
	sample := data
	if len(data) > jsonSample+jsonSample/2 {
		mid := len(data)/2 - jsonSample/2
		sample = data[mid : mid+jsonSample]
	}
	zs := j.lz4Size(sample)
	est := plain
	if zs > 0 {
		est = int(int64(plain) * int64(zs) / int64(len(sample)))
	}
	if len(enc) <= est {
		return true
	}
	// The shaped vector may itself compress well (for example long
	// repeated strings inside leaves).
	z := j.lz4Size(enc)
	return z > 0 && z < est
}

func (j *jsonEnc) lz4Size(b []byte) int {
	bound := lz4.CompressBlockBound(len(b))
	if cap(j.zbuf) < bound {
		j.zbuf = make([]byte, bound)
	}
	n, err := j.lz.CompressBlock(b, j.zbuf[:bound])
	if err != nil {
		return 0
	}
	return n
}

// appendLeafVals writes leafvec(l.n).
func (e *encoder) appendLeafVals(dst []byte, l *leafAcc) []byte {
	if l.n == 0 {
		return dst
	}
	k := bits.OnesCount8(l.mask)
	dst = append(dst, byte(k))
	var remap [numLeafTypes]int64
	ti := int64(0)
	for t := uint8(0); t < numLeafTypes; t++ {
		if l.mask&(1<<t) != 0 {
			dst = append(dst, t)
			remap[t] = ti
			ti++
		}
	}
	if k > 1 {
		tags := grow64(e.js.tmp, l.n)
		for i, t := range l.tags {
			tags[i] = remap[t]
		}
		e.js.tmp = tags
		dst = e.appendIvec(dst, tags, 0)
	}
	for t := uint8(0); t < numLeafTypes; t++ {
		if l.mask&(1<<t) == 0 {
			continue
		}
		switch t {
		case leafLit:
			dst = e.appendIvec(dst, l.lits, 0)
		case leafInt:
			dst = e.appendIvec(dst, l.ints, 0)
		case leafDec:
			dst = e.appendIvec(dst, l.decI, 0)
			dst = e.appendIvec(dst, l.decF, 0)
			dst = e.appendIvec(dst, l.decS, 0)
		case leafStr:
			dst = e.appendBvec(dst, l.str.data, l.str.ends, kindStr, 0)
		case leafRaw:
			dst = e.appendBvec(dst, l.raw.data, l.raw.ends, kindStr, 0)
		}
	}
	return dst
}
