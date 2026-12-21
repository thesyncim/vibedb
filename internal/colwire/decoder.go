package colwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"unicode/utf8"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Workspace holds every buffer ParseBatch needs. Reusing one Workspace makes
// parsing and decoding allocation-free in steady state. A Workspace serves
// one live Batch at a time: ParseBatch invalidates the previous Batch and
// every cell borrowed from it that points into workspace memory.
type Workspace struct {
	// Limits bounds what a batch may make the decoder materialize.
	Limits DecodeLimits
	// Validate additionally checks string UTF-8 and JSON object/array
	// syntax. Structural validation (lengths, offsets, widths, codes) is
	// always performed regardless.
	Validate bool
	// LazyJSON defers reconstructing SHAPED JSON documents until a cell is
	// materialized (Cell, DecodeColumn, DecodeRowMajor); AppendJSON and
	// JSONPath then render straight from the leaf columns. Ignored when
	// Validate is set, which needs the text.
	LazyJSON bool

	batch   Batch
	cols    []colState
	lvl     [maxDepth + 1]decLevel
	body    []byte
	scratch []byte

	fieldViews [][]int64
	js         jsonDec // SHAPED JSON state (json_decode.go)
}

type decLevel struct{ a, b []int64 }

const (
	modeConst uint8 = iota
	modeDirect
	modeDict
	modeCells
)

// vec is one decoded dense vector of a single physical kind.
type vec struct {
	kind   uint8
	mode   uint8
	n      int
	cst    query.Cell
	ints   []int64
	floats []float64
	bits   []byte
	offs   []uint32
	data   []byte
	codes  []int64
	dict   []query.Cell
	cells  []query.Cell

	bufI     []int64
	bufCodes []int64
	bufF     []float64
	bufO     []uint32
	bufDict  []query.Cell
	bufCells []query.Cell
	bufArena []byte
	shaped   *shapedCol // SHAPED JSON source of data/offs, else nil
}

type colState struct {
	kind    uint8
	allNull bool
	nulls   []uint64 // nil when the column has no NULLs; bit set = NULL
	rank    []uint32 // non-null values before each 64-row word
	nchild  int
	child   [numValueKinds]vec
	tags    []uint8  // MIXED: child of each dense value
	idx     []uint32 // MIXED: index within that child

	bufNulls []uint64
	bufRank  []uint32
	bufTags  []uint8
	bufIdx   []uint32
}

// Batch is a parsed batch. Its vectors reference the parsed buffer (or the
// Workspace's decompression buffer) in place. Cells returned by Cell,
// DecodeColumn, and DecodeRowMajor BORROW that memory: they stay valid only
// while the source buffer is unmodified and until the Workspace parses the
// next batch. Use the Owned variants to detach cells into a caller arena.
// A Batch is immutable after ParseBatch and safe for concurrent readers.
type Batch struct {
	rows, ncols int
	cols        []colState
	compressed  bool
	lazy        *jsonDec // pending SHAPED JSON reconstruction, or nil
}

type reader struct {
	b []byte
	p int
}

func (r *reader) u8() (uint8, error) {
	if r.p >= len(r.b) {
		return 0, ErrMalformed
	}
	x := r.b[r.p]
	r.p++
	return x, nil
}

func (r *reader) uvarint() (uint64, error) {
	x, n := binary.Uvarint(r.b[r.p:])
	if n <= 0 {
		return 0, ErrMalformed
	}
	r.p += n
	return x, nil
}

// count reads a uvarint in [lo, hi].
func (r *reader) count(lo, hi int) (int, error) {
	x, err := r.uvarint()
	if err != nil || x < uint64(lo) || x > uint64(hi) {
		return 0, ErrMalformed
	}
	return int(x), nil
}

func (r *reader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.b)-r.p {
		return nil, ErrMalformed
	}
	s := r.b[r.p : r.p+n : r.p+n]
	r.p += n
	return s, nil
}

// align skips zero padding up to the next 8-byte boundary. Body offsets are
// congruent to batch offsets modulo 8 because the header is 8 bytes.
func (r *reader) align() error {
	for r.p&7 != 0 {
		if r.p >= len(r.b) || r.b[r.p] != 0 {
			return ErrMalformed
		}
		r.p++
	}
	return nil
}

func growI(s *[]int64, n int) []int64 {
	if cap(*s) < n {
		*s = make([]int64, n)
	}
	return (*s)[:n]
}

func growCells(s *[]query.Cell, n int) []query.Cell {
	if cap(*s) < n {
		*s = make([]query.Cell, n)
	}
	return (*s)[:n]
}

// ParseBatch parses and fully validates one batch. buf must hold exactly one
// batch. The returned Batch lives in ws (see Batch for lifetimes).
func ParseBatch(buf []byte, ws *Workspace) (*Batch, error) {
	if len(buf) < headerSize {
		return nil, ErrMalformed
	}
	if buf[0] != Version || buf[1]&^flagCompMask != 0 || buf[1]&flagCompMask > compLZ4 {
		return nil, ErrVersion
	}
	lim := ws.Limits
	maxRows := orDefault(lim.MaxRows, DefaultMaxRows)
	maxCols := orDefault(lim.MaxCols, DefaultMaxCols)
	maxCells := orDefault(lim.MaxCells, DefaultMaxCells)
	maxBody := min(orDefault(lim.MaxBodyBytes, DefaultMaxBytes), math.MaxUint32)
	ncols := int(binary.LittleEndian.Uint16(buf[2:]))
	rows := int(binary.LittleEndian.Uint32(buf[4:]))
	if rows > maxRows || ncols > maxCols || uint64(rows)*uint64(ncols) > uint64(maxCells) {
		return nil, ErrLimit
	}
	body := buf[headerSize:]
	b := &ws.batch
	b.compressed = false
	if buf[1]&flagCompMask == compLZ4 {
		if len(body) < 4 {
			return nil, ErrMalformed
		}
		raw := int(binary.LittleEndian.Uint32(body))
		if raw > maxBody {
			return nil, ErrLimit
		}
		if cap(ws.body) < raw {
			ws.body = make([]byte, raw)
		}
		out := ws.body[:raw]
		n, err := lz4.UncompressBlock(body[4:], out)
		if err != nil || n != raw {
			return nil, ErrMalformed
		}
		body = out
		b.compressed = true
	} else if len(body) > maxBody {
		return nil, ErrLimit
	}
	if cap(ws.cols) < ncols {
		ws.cols = append(ws.cols[:cap(ws.cols)], make([]colState, ncols-cap(ws.cols))...)
	}
	ws.scratch = ws.scratch[:0]
	ws.js.begin(maxBody)
	b.rows, b.ncols, b.cols = rows, ncols, ws.cols[:ncols]
	r := reader{b: body}
	for i := range b.cols {
		if err := ws.parseColumn(&r, &b.cols[i], rows); err != nil {
			return nil, err
		}
	}
	if r.p != len(body) {
		return nil, ErrMalformed
	}
	b.lazy = ws.js.pendingFor()
	return b, nil
}

func (ws *Workspace) parseColumn(r *reader, c *colState, rows int) error {
	b0, err := r.u8()
	if err != nil {
		return err
	}
	kind, nf := b0&15, b0>>4
	if kind >= numKinds || nf > nullPositions {
		return ErrMalformed
	}
	c.kind, c.allNull, c.nulls, c.rank, c.nchild = kind, false, nil, nil, 0
	if kind == kindNull {
		if nf != nullNone {
			return ErrMalformed
		}
		c.allNull = true
		return nil
	}
	if rows == 0 {
		return ErrMalformed
	}
	nn := rows
	if nf != nullNone {
		words := (rows + 63) >> 6
		if cap(c.bufNulls) < words {
			c.bufNulls = make([]uint64, words)
		}
		nulls := c.bufNulls[:words]
		clear(nulls)
		nnull := 0
		if nf == nullBitmap {
			bm, err := r.take(bitmapLen(rows))
			if err != nil {
				return err
			}
			for i, x := range bm {
				nulls[i>>3] |= uint64(x) << (uint(i&7) * 8)
			}
			if rows&63 != 0 && nulls[words-1]>>(uint(rows)&63) != 0 {
				return ErrMalformed
			}
			for _, w := range nulls {
				nnull += bits.OnesCount64(w)
			}
		} else {
			if nnull, err = r.count(1, rows); err != nil {
				return err
			}
			pos, err := ws.decodeIvec(r, nnull, &ws.lvl[0].a, 1)
			if err != nil {
				return err
			}
			prev := int64(-1)
			for _, p := range pos {
				if p <= prev || p >= int64(rows) {
					return ErrMalformed
				}
				nulls[p>>6] |= 1 << (uint64(p) & 63)
				prev = p
			}
		}
		if nnull == 0 || nnull >= rows {
			return ErrMalformed
		}
		if cap(c.bufRank) < words {
			c.bufRank = make([]uint32, words)
		}
		rank := c.bufRank[:words]
		acc := uint32(0)
		for i, w := range nulls {
			rank[i] = acc
			acc += uint32(64 - bits.OnesCount64(w))
		}
		c.nulls, c.rank = nulls, rank
		nn = rows - nnull
	}
	if kind != kindMixed {
		c.nchild = 1
		return ws.parseVec(r, &c.child[0], kind, nn, 0)
	}
	k8, err := r.u8()
	if err != nil {
		return err
	}
	k := int(k8)
	if k < 2 || k > numValueKinds-1 {
		return ErrMalformed
	}
	var kinds [numValueKinds]uint8
	prev := uint8(0)
	for i := 0; i < k; i++ {
		kd, err := r.u8()
		if err != nil {
			return err
		}
		if kd <= prev || kd >= numValueKinds {
			return ErrMalformed
		}
		kinds[i], prev = kd, kd
	}
	tags, err := ws.decodeIvec(r, nn, &ws.lvl[0].a, 1)
	if err != nil {
		return err
	}
	if cap(c.bufTags) < nn {
		c.bufTags = make([]uint8, nn)
		c.bufIdx = make([]uint32, nn)
	}
	c.tags, c.idx = c.bufTags[:nn], c.bufIdx[:nn]
	var counts [numValueKinds]uint32
	for i, t := range tags {
		if uint64(t) >= uint64(k) {
			return ErrMalformed
		}
		c.tags[i] = uint8(t)
		c.idx[i] = counts[t]
		counts[t]++
	}
	c.nchild = k
	for i := 0; i < k; i++ {
		if counts[i] == 0 {
			return ErrMalformed
		}
		if err := ws.parseVec(r, &c.child[i], kinds[i], int(counts[i]), 1); err != nil {
			return err
		}
	}
	return nil
}

func (ws *Workspace) parseVec(r *reader, v *vec, kind uint8, n, depth int) error {
	v.kind, v.n = kind, n
	switch kind {
	case kindBool:
		enc, err := r.u8()
		if err != nil {
			return err
		}
		switch enc {
		case encConst:
			x, err := r.u8()
			if err != nil || x > 1 {
				return ErrMalformed
			}
			v.mode, v.cst = modeConst, query.BoolCell(x == 1)
		case encBitmap:
			bm, err := r.take(bitmapLen(n))
			if err != nil {
				return err
			}
			v.mode, v.bits = modeDirect, bm
		default:
			return ErrMalformed
		}
		return nil
	case kindInt:
		if r.p < len(r.b) && r.b[r.p] == encConst {
			r.p++
			u, err := r.uvarint()
			if err != nil {
				return err
			}
			v.mode, v.cst = modeConst, query.Int64Cell(unzigzag(u))
			return nil
		}
		ints, err := ws.decodeIvec(r, n, &v.bufI, depth)
		if err != nil {
			return err
		}
		v.mode, v.ints = modeDirect, ints
		return nil
	case kindFloat:
		return ws.parseFvec(r, v, n, depth)
	default:
		return ws.parseBvec(r, v, kind, n, depth)
	}
}

// decodeIvec decodes an n-value int vector. The result is either *buf or a
// read-only in-place view of the wire buffer.
func (ws *Workspace) decodeIvec(r *reader, n int, buf *[]int64, depth int) ([]int64, error) {
	if n == 0 {
		return (*buf)[:0], nil
	}
	if depth >= maxDepth {
		return nil, ErrMalformed
	}
	enc, err := r.u8()
	if err != nil {
		return nil, err
	}
	switch enc {
	case encConst:
		u, err := r.uvarint()
		if err != nil {
			return nil, err
		}
		out := growI(buf, n)
		x := unzigzag(u)
		for i := range out {
			out[i] = x
		}
		return out, nil
	case encPlain:
		if err := r.align(); err != nil {
			return nil, err
		}
		b, err := r.take(n * 8)
		if err != nil {
			return nil, err
		}
		if view := int64View(b); view != nil {
			return view, nil
		}
		out := growI(buf, n)
		for i := range out {
			out[i] = int64(binary.LittleEndian.Uint64(b[i*8:]))
		}
		return out, nil
	case encFOR, encDelta:
		var first int64
		m := n
		if enc == encDelta {
			u, err := r.uvarint()
			if err != nil {
				return nil, err
			}
			first, m = unzigzag(u), n-1
		}
		u, err := r.uvarint()
		if err != nil {
			return nil, err
		}
		w, err := r.u8()
		if err != nil || w > 64 {
			return nil, ErrMalformed
		}
		b, err := r.take(packedLen(m, uint(w)))
		if err != nil {
			return nil, err
		}
		out := growI(buf, n)
		if enc == encFOR {
			unpack(out, b, uint(w), unzigzag(u))
			return out, nil
		}
		out[0] = first
		unpack(out[1:], b, uint(w), unzigzag(u))
		acc := first
		for i := 1; i < n; i++ {
			acc += out[i]
			out[i] = acc
		}
		return out, nil
	case encRLE:
		runs, err := r.count(1, n)
		if err != nil {
			return nil, err
		}
		L := &ws.lvl[depth]
		vals, err := ws.decodeIvec(r, runs, &L.a, depth+1)
		if err != nil {
			return nil, err
		}
		lens, err := ws.decodeIvec(r, runs, &L.b, depth+1)
		if err != nil {
			return nil, err
		}
		out := growI(buf, n)
		pos := 0
		for i, l := range lens {
			if l < 1 || l > int64(n-pos) {
				return nil, ErrMalformed
			}
			x := vals[i]
			seg := out[pos : pos+int(l)]
			for j := range seg {
				seg[j] = x
			}
			pos += int(l)
		}
		if pos != n {
			return nil, ErrMalformed
		}
		return out, nil
	case encDict:
		nd, err := r.count(1, n)
		if err != nil {
			return nil, err
		}
		L := &ws.lvl[depth]
		dict, err := ws.decodeIvec(r, nd, &L.a, depth+1)
		if err != nil {
			return nil, err
		}
		codes, err := ws.decodeIvec(r, n, &L.b, depth+1)
		if err != nil {
			return nil, err
		}
		out := growI(buf, n)
		for i, c := range codes {
			if uint64(c) >= uint64(nd) {
				return nil, ErrMalformed
			}
			out[i] = dict[c]
		}
		return out, nil
	}
	return nil, ErrMalformed
}

func (ws *Workspace) decodeCodes(r *reader, v *vec, n, nd, depth int) error {
	codes, err := ws.decodeIvec(r, n, &v.bufCodes, depth)
	if err != nil {
		return err
	}
	for _, c := range codes {
		if uint64(c) >= uint64(nd) {
			return ErrMalformed
		}
	}
	v.codes = codes
	return nil
}

func (ws *Workspace) parseFvec(r *reader, v *vec, n, depth int) error {
	enc, err := r.u8()
	if err != nil {
		return err
	}
	switch enc {
	case encConst:
		b, err := r.take(8)
		if err != nil {
			return err
		}
		v.mode, v.cst = modeConst, query.Float64Cell(math.Float64frombits(binary.LittleEndian.Uint64(b)))
		return nil
	case encPlain:
		if err := r.align(); err != nil {
			return err
		}
		b, err := r.take(n * 8)
		if err != nil {
			return err
		}
		v.mode = modeDirect
		if view := float64View(b); view != nil {
			v.floats = view
			return nil
		}
		out := growF(&v.bufF, n)
		for i := range out {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(b[i*8:]))
		}
		v.floats = out
		return nil
	case encDict:
		nd, err := r.count(1, n)
		if err != nil {
			return err
		}
		b, err := r.take(nd * 8)
		if err != nil {
			return err
		}
		dict := growCells(&v.bufDict, nd)
		for i := range dict {
			dict[i] = query.Float64Cell(math.Float64frombits(binary.LittleEndian.Uint64(b[i*8:])))
		}
		if err := ws.decodeCodes(r, v, n, nd, depth+1); err != nil {
			return err
		}
		v.mode, v.dict = modeDict, dict
		return nil
	case encALP:
		e, err := r.u8()
		if err != nil || int(e) >= len(pow10) {
			return ErrMalformed
		}
		L := &ws.lvl[depth]
		ints, err := ws.decodeIvec(r, n, &L.a, depth+1)
		if err != nil {
			return err
		}
		nexc, err := r.count(0, n)
		if err != nil {
			return err
		}
		out := growF(&v.bufF, n)
		p := pow10[e]
		for i, m := range ints {
			out[i] = float64(m) / p
		}
		if nexc > 0 {
			pos, err := ws.decodeIvec(r, nexc, &L.b, depth+1)
			if err != nil {
				return err
			}
			vals, err := r.take(8 * nexc)
			if err != nil {
				return err
			}
			prev := int64(-1)
			for k, q := range pos {
				if q <= prev || q >= int64(n) {
					return ErrMalformed
				}
				out[q] = math.Float64frombits(binary.LittleEndian.Uint64(vals[k*8:]))
				prev = q
			}
		}
		v.mode, v.floats = modeDirect, out
		return nil
	}
	return ErrMalformed
}

func growF(s *[]float64, n int) []float64 {
	if cap(*s) < n {
		*s = make([]float64, n)
	}
	return (*s)[:n]
}

func growU32(s *[]uint32, n int) []uint32 {
	if cap(*s) < n {
		*s = make([]uint32, n)
	}
	return (*s)[:n]
}

// bytesCell builds and validates one cell of a bytes kind.
func (ws *Workspace) bytesCell(kind uint8, b []byte) (query.Cell, error) {
	switch kind {
	case kindStr:
		if ws.Validate && !utf8.Valid(b) {
			return query.Cell{}, ErrContent
		}
		return query.StringCell(byteview.String(b)), nil
	case kindStrRaw:
		c, err := query.ParseJSONCellInto(b, &ws.scratch)
		if err != nil || c.Kind() != query.TypeString {
			return query.Cell{}, ErrMalformed
		}
		return c, nil
	case kindNumText:
		c, err := query.NumberTextCell(b)
		if err != nil {
			return query.Cell{}, ErrMalformed
		}
		return c, nil
	default:
		if ws.Validate && !validJSONValue(b) {
			return query.Cell{}, ErrContent
		}
		return query.JSONValueCell(b), nil
	}
}

func validJSONValue(b []byte) bool {
	if len(b) == 0 {
		return true // a TypeJSON cell without a payload
	}
	return (b[0] == '{' || b[0] == '[') && vibejson.Valid(b)
}

// offsetsFromLens prefix-sums lens into offs (len n+1) and checks the total
// fits in avail bytes.
func offsetsFromLens(offs []uint32, lens []int64, avail int) (int, error) {
	sum := 0
	offs[0] = 0
	for i, l := range lens {
		if l < 0 || l > int64(avail-sum) {
			return 0, ErrMalformed
		}
		sum += int(l)
		offs[i+1] = uint32(sum)
	}
	return sum, nil
}

func (ws *Workspace) parseBvec(r *reader, v *vec, kind uint8, n, depth int) error {
	v.shaped = nil
	enc, err := r.u8()
	if err != nil {
		return err
	}
	switch enc {
	case encShaped:
		if kind != kindJSON {
			return ErrMalformed
		}
		return ws.parseShapedJSON(r, v, n)
	case encConst:
		l, err := r.count(0, len(r.b)-r.p)
		if err != nil {
			return err
		}
		b, err := r.take(l)
		if err != nil {
			return err
		}
		c, err := ws.bytesCell(kind, b)
		if err != nil {
			return err
		}
		v.mode, v.cst = modeConst, c
		return nil
	case encPlain, encOff32:
		var offs []uint32
		var data []byte
		if enc == encPlain {
			lens, err := ws.decodeIvec(r, n, &ws.lvl[depth].a, depth+1)
			if err != nil {
				return err
			}
			offs = growU32(&v.bufO, n+1)
			sum, err := offsetsFromLens(offs, lens, len(r.b)-r.p)
			if err != nil {
				return err
			}
			data, _ = r.take(sum)
		} else {
			if err := r.align(); err != nil {
				return err
			}
			ob, err := r.take(4 * (n + 1))
			if err != nil {
				return err
			}
			if offs = uint32View(ob); offs == nil {
				offs = growU32(&v.bufO, n+1)
				for i := range offs {
					offs[i] = binary.LittleEndian.Uint32(ob[i*4:])
				}
			}
			if offs[0] != 0 {
				return ErrMalformed
			}
			for i := 1; i <= n; i++ {
				if offs[i] < offs[i-1] {
					return ErrMalformed
				}
			}
			if data, err = r.take(int(offs[n])); err != nil {
				return err
			}
		}
		v.offs, v.data = offs, data
		switch kind {
		case kindStr:
			v.mode = modeDirect
			if ws.Validate && !validUTF8Pieces(data, offs) {
				return ErrContent
			}
		case kindJSON:
			v.mode = modeDirect
			if ws.Validate {
				for i := 0; i < n; i++ {
					if !validJSONValue(data[offs[i]:offs[i+1]]) {
						return ErrContent
					}
				}
			}
		default:
			cells := growCells(&v.bufCells, n)
			for i := range cells {
				c, err := ws.bytesCell(kind, data[offs[i]:offs[i+1]:offs[i+1]])
				if err != nil {
					return err
				}
				cells[i] = c
			}
			v.mode, v.cells = modeCells, cells
		}
		return nil
	case encTemplate:
		if kind != kindStr {
			return ErrMalformed
		}
		return ws.parseTemplate(r, v, n, depth)
	case encDict:
		nd, err := r.count(1, n)
		if err != nil {
			return err
		}
		lens, err := ws.decodeIvec(r, nd, &ws.lvl[depth].a, depth+1)
		if err != nil {
			return err
		}
		offs := growU32(&v.bufO, nd+1)
		sum, err := offsetsFromLens(offs, lens, len(r.b)-r.p)
		if err != nil {
			return err
		}
		data, _ := r.take(sum)
		dict := growCells(&v.bufDict, nd)
		for i := range dict {
			c, err := ws.bytesCell(kind, data[offs[i]:offs[i+1]:offs[i+1]])
			if err != nil {
				return err
			}
			dict[i] = c
		}
		if err := ws.decodeCodes(r, v, n, nd, depth+1); err != nil {
			return err
		}
		v.mode, v.dict = modeDict, dict
		return nil
	}
	return ErrMalformed
}

// validUTF8Pieces reports whether every data[offs[i]:offs[i+1]] is valid
// UTF-8: the concatenation is valid and no piece starts on a continuation
// byte.
func validUTF8Pieces(data []byte, offs []uint32) bool {
	if !utf8.Valid(data) {
		return false
	}
	for _, o := range offs[1 : len(offs)-1] {
		if int(o) < len(data) && data[o]&0xC0 == 0x80 {
			return false
		}
	}
	return true
}

// parseTemplate decodes a fixed-width digit template vector (see doc.go)
// into the vector's arena; cells then borrow the Workspace.
func (ws *Workspace) parseTemplate(r *reader, v *vec, n, depth int) error {
	start := r.p - 1
	w8, err := r.u8()
	if err != nil || w8 == 0 || w8 > maxTemplateLen {
		return ErrMalformed
	}
	width := int(w8)
	mask, err := r.take(bitmapLen(width))
	if err != nil {
		return err
	}
	if width&7 != 0 && mask[len(mask)-1]>>(width&7) != 0 {
		return ErrMalformed
	}
	tmpl, err := r.take(width)
	if err != nil {
		return err
	}
	var fpos, flen [maxTemplateLen]uint8
	nf := templateFields(mask, width, &fpos, &flen)
	nf8, err := r.u8()
	if err != nil || nf == 0 || int(nf8) != nf {
		return ErrMalformed
	}
	for p := 0; p < width; p++ {
		if mask[p>>3]>>(p&7)&1 != 0 && tmpl[p] != 0 {
			return ErrMalformed
		}
	}
	fields := growI(&v.bufI, nf*n)
	views := ws.fieldViews[:0]
	for f := 0; f < nf; f++ {
		seg := fields[f*n : (f+1)*n]
		vals, err := ws.decodeIvec(r, n, &seg, depth+1)
		if err != nil {
			return err
		}
		lim := uint64(pow10u[flen[f]])
		for _, x := range vals {
			if uint64(x) >= lim {
				return ErrMalformed
			}
		}
		views = append(views, vals)
	}
	ws.fieldViews = views
	if n*width > templateMaxRatio*(r.p-start) {
		return ErrLimit
	}
	total := n * width
	if cap(v.bufArena) < total {
		v.bufArena = make([]byte, total)
	}
	arena := v.bufArena[:total]
	// Stamp the template into every slot by doubling block copies.
	copy(arena, tmpl)
	for done := width; done < total; done *= 2 {
		copy(arena[done:], arena[:done])
	}
	// Field-major: one pass per field keeps each pass a tight loop.
	for f := 0; f < nf; f++ {
		vals := views[f]
		p0 := int(fpos[f])
		switch flen[f] {
		case 1:
			for i, x := range vals {
				arena[i*width+p0] = byte('0' + x)
			}
		case 2:
			for i, x := range vals {
				d := arena[i*width+p0 : i*width+p0+2]
				d[0], d[1] = digitPairs[2*x], digitPairs[2*x+1]
			}
		case 3:
			for i, x := range vals {
				d := arena[i*width+p0 : i*width+p0+3]
				h, l := x/100, x%100
				d[0], d[1], d[2] = byte('0'+h), digitPairs[2*l], digitPairs[2*l+1]
			}
		default:
			for i, x := range vals {
				d := arena[i*width+p0 : i*width+p0+4]
				h, l := x/100, x%100
				d[0], d[1], d[2], d[3] = digitPairs[2*h], digitPairs[2*h+1], digitPairs[2*l], digitPairs[2*l+1]
			}
		}
	}
	offs := growU32(&v.bufO, n+1)
	for i := range offs {
		offs[i] = uint32(i * width)
	}
	v.mode, v.offs, v.data = modeDirect, offs, arena
	return nil
}

// swarDigits8 renders x < 1e8 as eight ASCII digits, most significant digit
// in the lowest byte (so a little-endian store yields the text), with three
// lane-parallel multiply-shift divisions instead of eight divisions.
func swarDigits8(x uint64) uint64 {
	v := x/10000 | (x%10000)<<32
	q := ((v * 10486) >> 20) & 0x0000007F0000007F
	v = q | (v-q*100)<<16
	q = ((v * 103) >> 10) & 0x000F000F000F000F
	v = q | (v-q*10)<<8
	return v + 0x3030303030303030
}
