package colwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/numspell"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Builder accumulates rows column by column and encodes them as one batch. A
// Builder is reusable: Reset keeps every internal buffer, so after warm-up
// appending and encoding batches of a stable shape allocates nothing. By
// default variable-width values are copied in on Append, so source cells may
// be released immediately; see SetBorrow for the zero-copy mode.
// A Builder is not safe for concurrent use.
type Builder struct {
	cols    []colBuilder
	ncols   int
	borrow  bool
	pending [][]query.Cell // borrowed rows not yet split into columns
	enc     encoder
	lz      lz4.Compressor
	zbuf    []byte
	tmp     []byte
}

// SetBorrow selects whether later Append and AppendRow calls borrow instead
// of copy. A borrowing AppendRow keeps the cells slice itself, and every
// Append keeps the cells' variable-width bytes (string text, JSON and
// exact-number spellings): both must stay valid and unmodified until the
// Builder is Reset. In exchange the builder copies nothing: AppendRow is a
// slice append, rows are split into columns by one tight loop per column
// when the batch is encoded, and each value is read in place while choosing
// encodings and copied exactly once, straight into the output (or not at
// all when a dictionary, template, or constant encodes it). The setting
// persists across Reset and may change between appends.
func (b *Builder) SetBorrow(borrow bool) {
	b.flush()
	b.borrow = borrow
	for i := range b.cols {
		for j := range b.cols[i].bv {
			b.cols[i].bv[j].borrow = borrow
			if borrow {
				b.cols[i].bv[j].kill()
			}
		}
	}
}

// colBuilder holds one column's dense per-kind vectors plus its null bitmap.
type colBuilder struct {
	n      int      // rows appended
	nulls  []uint64 // bit set = NULL
	nnull  int
	tags   []uint8 // kind of each non-null value, in row order
	mask   uint16  // kinds present
	ints   []int64
	floats []float64
	fdec   int // floats whose spelling gave an exact decimal scale
	fscale int // largest such scale
	bools  []uint64
	nbool  int
	bv     [4]bytesAcc // kindStr, kindStrRaw, kindNumText, kindJSON
}

// bytesAcc holds one column's values of one bytes kind as string views in row
// order. Copied values live in the accumulator's slabs: chunks that never
// move once written (so views stay valid while later values arrive) and are
// kept across batches. Borrowed values view the caller's memory.
type bytesAcc struct {
	refs   []string
	total  int // sum of len(refs[i])
	copied int // values copied into slabs (all of them unless borrowing)
	borrow bool
	slab   []byte   // slab being filled (len = bytes used)
	slabs  [][]byte // every slab; slabs[k] for k < si hold their used bytes
	si     int

	// Incremental dictionary over copied values of at most 16 bytes: a
	// repeat stores a view of the first copy and its code instead of
	// copying again, and the encoder reuses the codes. It dies (dead) on the
	// first longer value or when the values look unique, using the same
	// give-up rules as the encoder's bytesDict, so the encoded output is
	// identical either way.
	dead       bool
	dbytes     int      // sum of dictionary value lengths
	dvals      []string // dictionary values in first-occurrence order
	codes      []int64  // code per value, parallel to refs
	dt         *accDict
	pendingVal bool
}

type accDict struct {
	hc     [accDictSlots]uint32 // len<<24 | code+1 (0 empty)
	k0, k1 [accDictSlots]uint64
}

// accDictMax bounds the incremental dictionary; larger dictionaries are
// still found by the encoder's own pass.
const (
	accDictMax   = 128
	accDictSlots = 2 * accDictMax
)

const (
	slabMin = 4 << 10
	slabMax = 1 << 20
)

func (a *bytesAcc) push(b []byte) { a.pushString(byteview.String(b)) }

func (a *bytesAcc) pushString(s string) {
	a.total += len(s)
	if a.borrow {
		a.refs = append(a.refs, s)
		return
	}
	if !a.dead {
		if len(s) > 16 {
			a.kill()
		} else if a.dictPush(s) {
			return
		}
	}
	if cap(a.slab)-len(a.slab) < len(s) {
		a.nextSlab(len(s))
	}
	a.copied++
	n := len(a.slab)
	a.slab = append(a.slab, s...)
	v := byteview.String(a.slab[n:len(a.slab):len(a.slab)])
	a.refs = append(a.refs, v)
	if a.pendingVal {
		a.dvals[len(a.dvals)-1] = v
		a.pendingVal = false
	}
}

// dictPush looks s (at most 16 bytes) up in the incremental dictionary. On
// a hit it records the code and a view of the stored copy and reports true.
// On a miss it records the new code and reports false (the caller copies s,
// which becomes the entry's stored value), or kills the dictionary.
func (a *bytesAcc) dictPush(s string) bool {
	t := a.dt
	if t == nil {
		t = new(accDict)
		a.dt = t
	}
	ln := uint32(len(s))
	w0, w1 := wordsUpTo16(stringBytes(s))
	slot := mixWords(w0^uint64(ln)<<56, w1) & (accDictSlots - 1)
	tag := ln << 24
	for {
		c := t.hc[slot]
		if c == 0 {
			break
		}
		if c&^(1<<24-1) == tag && t.k0[slot] == w0 && t.k1[slot] == w1 {
			code := c&(1<<24-1) - 1
			a.codes = append(a.codes, int64(code))
			a.refs = append(a.refs, a.dvals[code])
			return true
		}
		slot = (slot + 1) & (accDictSlots - 1)
	}
	nd, i := len(a.dvals), len(a.refs)
	if nd >= accDictMax || (i >= 64 && nd*4 > i*3) {
		a.kill()
		return false
	}
	t.hc[slot] = tag | uint32(nd+1)
	t.k0[slot], t.k1[slot] = w0, w1
	a.codes = append(a.codes, int64(nd))
	a.dbytes += len(s)
	// The stored copy is appended by the caller; fix up dvals there.
	a.dvals = append(a.dvals, "")
	a.pendingVal = true
	return false
}

func (a *bytesAcc) kill() {
	a.dead = true
	if a.dt != nil {
		clear(a.dt.hc[:])
	}
}

// nextSlab moves to the next retained slab with room for need bytes,
// allocating one (doubling, up to slabMax, or need) when none is left.
func (a *bytesAcc) nextSlab(need int) {
	if a.slab != nil {
		a.slabs[a.si] = a.slab // keep its used length for appendAll
		a.si++
	}
	for a.si < len(a.slabs) && cap(a.slabs[a.si]) < need {
		a.slabs[a.si] = a.slabs[a.si][:0] // skipped: holds nothing
		a.si++
	}
	if a.si == len(a.slabs) {
		size := slabMin
		if k := len(a.slabs); k > 0 {
			size = min(2*cap(a.slabs[k-1]), slabMax)
		}
		a.slabs = append(a.slabs, make([]byte, 0, max(size, need)))
	}
	a.slab = a.slabs[a.si][:0]
}

func (a *bytesAcc) reset() {
	if a.borrow {
		clear(a.refs) // do not keep borrowed memory reachable
	}
	a.refs = a.refs[:0]
	a.total, a.copied, a.si, a.slab = 0, 0, 0, nil
	if !a.dead && a.dt != nil {
		clear(a.dt.hc[:])
	}
	a.dead, a.dbytes, a.dvals, a.codes = a.borrow, 0, a.dvals[:0], a.codes[:0]
}

// dictLive reports whether the incremental dictionary covers every value.
func (a *bytesAcc) dictLive() bool {
	return !a.dead && !a.borrow && len(a.codes) == len(a.refs) && len(a.refs) != 0
}

func (c *colBuilder) reset() {
	c.n, c.nnull, c.mask, c.nbool, c.fdec, c.fscale = 0, 0, 0, 0, 0, 0
	c.nulls = c.nulls[:0]
	c.tags = c.tags[:0]
	c.ints = c.ints[:0]
	c.floats = c.floats[:0]
	c.bools = c.bools[:0]
	for i := range c.bv {
		c.bv[i].reset()
	}
}

// Reset starts a new batch of ncols columns, retaining buffers.
func (b *Builder) Reset(ncols int) {
	if ncols < 0 {
		ncols = 0
	}
	if cap(b.cols) < ncols {
		b.cols = append(b.cols[:cap(b.cols)], make([]colBuilder, ncols-cap(b.cols))...)
	}
	b.cols = b.cols[:ncols]
	b.ncols = ncols
	clear(b.pending)
	b.pending = b.pending[:0]
	for i := range b.cols {
		c := &b.cols[i]
		c.reset()
		for j := range c.bv {
			c.bv[j].borrow = b.borrow
		}
	}
}

// Cols returns the column count set by Reset.
func (b *Builder) Cols() int { return b.ncols }

// Rows returns the number of rows appended to column 0 (all columns must
// agree when AppendBatch runs).
func (b *Builder) Rows() int {
	if b.ncols == 0 {
		return 0
	}
	return b.cols[0].n + len(b.pending)
}

// flush splits the pending borrowed rows into the column builders, one
// column at a time over row tiles sized so a tile's cells (row-major, read
// once per column) stay in L2.
// cellBytes approximates sizeof(query.Cell) for tile sizing only.
const cellBytes = 56

func (b *Builder) flush() {
	if len(b.pending) == 0 {
		return
	}
	const tileBytes = 128 << 10
	tile := min(max(tileBytes/(max(b.ncols, 1)*cellBytes), 32), 1024)
	for t := 0; t < len(b.pending); t += tile {
		rows := b.pending[t:min(t+tile, len(b.pending))]
		for i := range b.cols {
			b.cols[i].appendRows(rows, i, &b.tmp)
		}
	}
	clear(b.pending)
	b.pending = b.pending[:0]
}

// AppendRow appends one row; len(cells) must equal Cols().
func (b *Builder) AppendRow(cells []query.Cell) error {
	if len(cells) != b.ncols {
		return ErrShape
	}
	if b.borrow {
		b.pending = append(b.pending, cells)
		return nil
	}
	cols := b.cols[:len(cells)]
	for i := range cells {
		cell, c := &cells[i], &cols[i]
		// Fast lanes: a column that has held one kind so far takes the next
		// value of that kind with a proven-canonical spelling inline.
		switch c.mask {
		case 1 << kindInt:
			if v, ok := cell.CanonicalInt64(); ok {
				c.n++
				c.ints = append(c.ints, v)
				continue
			}
		case 1 << kindStr:
			if text, ok := cell.CanonicalText(); ok {
				c.n++
				c.bv[0].pushString(text)
				continue
			}
		case 1 << kindFloat:
			if f, ok := cell.CanonicalFloat64(); ok {
				c.n++
				c.floats = append(c.floats, f)
				continue
			}
		case 1 << kindBool:
			if v, ok := cell.Bool(); ok {
				c.n++
				c.pushBool(v)
				continue
			}
		case 1 << kindJSON:
			if cell.Kind() == query.TypeJSON {
				c.n++
				c.bv[kindJSON-kindStr].push(cell.Payload())
				continue
			}
		case 1 << kindNumText:
			if cell.KnownNonCanonical() || cell.NumberRepr() == query.NumberExact {
				c.n++
				c.bv[kindNumText-kindStr].push(cell.Payload())
				continue
			}
		}
		c.append(cell, &b.tmp)
	}
	return nil
}

// Append appends c to column col.
func (b *Builder) Append(col int, c query.Cell) error {
	if uint(col) >= uint(b.ncols) {
		return ErrShape
	}
	b.flush()
	b.cols[col].append(&c, &b.tmp)
	return nil
}

// append classifies one cell and pushes it onto its kind's dense vector. The
// common shapes (a native or parser-proven canonical number, a string whose
// text views its own escape-free spelling) are decided from the cell header
// alone, without reading the value bytes.
func (c *colBuilder) append(cell *query.Cell, tmp *[]byte) {
	row := c.n
	c.n = row + 1
	var k uint8
	switch cell.Kind() {
	case query.TypeNumber:
		k = c.appendNumber(cell)
	case query.TypeString:
		text, _ := cell.Text()
		raw := cell.Payload()
		if cell.KnownCanonical() || textViewsSpelling(text, raw) {
			c.bv[0].pushString(text)
			k = kindStr
		} else {
			k = c.appendStringSlow(text, raw, tmp)
		}
	case query.TypeBool:
		v, _ := cell.Bool()
		c.pushBool(v)
		k = kindBool
	case query.TypeJSON:
		c.bv[kindJSON-kindStr].push(cell.Payload())
		k = kindJSON
	default: // TypeNull, missing, and the invalid zero Cell
		c.appendNull(row)
		return
	}
	// Per-value kinds are only materialized once a second kind shows up.
	if uint16(1)<<k != c.mask {
		c.noteKind(k, row)
	}
}

func (c *colBuilder) pushBool(v bool) {
	if c.nbool&63 == 0 {
		c.bools = append(c.bools, 0)
	}
	if v {
		c.bools[c.nbool>>6] |= 1 << (uint(c.nbool) & 63)
	}
	c.nbool++
}

// appendRows appends column col of every row. Runs of cells that fit the
// column's single kind so far go through per-kind loops that keep the
// destination vector in registers; anything else (a first or new kind, a
// spelling that needs checking) takes the general per-cell path.
func (c *colBuilder) appendRows(rows [][]query.Cell, col int, tmp *[]byte) {
	for i := 0; i < len(rows); {
		switch c.mask {
		case 1 << kindInt:
			i = c.intRun(rows, col, i)
		case 1 << kindStr:
			i = c.strRun(rows, col, i)
		case 1 << kindFloat:
			i = c.floatRun(rows, col, i)
		case 1 << kindBool:
			i = c.boolRun(rows, col, i)
		case 1 << kindJSON:
			i = c.jsonRun(rows, col, i)
		case 0:
			i = c.nullRun(rows, col, i)
		}
		if i < len(rows) {
			c.append(&rows[i][col], tmp)
			i++
		}
	}
}

func (c *colBuilder) intRun(rows [][]query.Cell, col, i int) int {
	ints, n := c.ints, c.n
	for ; i < len(rows); i++ {
		cell := &rows[i][col]
		v, ok := cell.CanonicalInt64()
		if !ok {
			if !cell.IsNull() {
				break
			}
			c.appendNull(n)
		} else {
			ints = append(ints, v)
		}
		n++
	}
	c.ints, c.n = ints, n
	return i
}

func (c *colBuilder) floatRun(rows [][]query.Cell, col, i int) int {
	floats, n := c.floats, c.n
	for ; i < len(rows); i++ {
		cell := &rows[i][col]
		f, ok := cell.CanonicalFloat64()
		if !ok {
			if !cell.IsNull() {
				break
			}
			c.appendNull(n)
		} else {
			floats = append(floats, f)
		}
		n++
	}
	c.floats, c.n = floats, n
	return i
}

// strRun is only entered while borrowing (a copying builder never defers
// rows), so values are views.
func (c *colBuilder) strRun(rows [][]query.Cell, col, i int) int {
	a := &c.bv[0]
	refs, total, n := a.refs, a.total, c.n
	for ; i < len(rows); i++ {
		cell := &rows[i][col]
		text, ok := cell.CanonicalText()
		if !ok {
			if !cell.IsNull() {
				break
			}
			c.appendNull(n)
		} else {
			refs = append(refs, text)
			total += len(text)
		}
		n++
	}
	a.refs, a.total, c.n = refs, total, n
	return i
}

func (c *colBuilder) boolRun(rows [][]query.Cell, col, i int) int {
	n := c.n
	for ; i < len(rows); i++ {
		cell := &rows[i][col]
		v, ok := cell.Bool()
		if !ok {
			if !cell.IsNull() {
				break
			}
			c.appendNull(n)
		} else {
			c.pushBool(v)
		}
		n++
	}
	c.n = n
	return i
}

func (c *colBuilder) jsonRun(rows [][]query.Cell, col, i int) int {
	a := &c.bv[kindJSON-kindStr]
	refs, total, n := a.refs, a.total, c.n
	for ; i < len(rows); i++ {
		cell := &rows[i][col]
		if cell.Kind() != query.TypeJSON {
			if !cell.IsNull() {
				break
			}
			c.appendNull(n)
		} else {
			raw := byteview.String(cell.Payload())
			refs = append(refs, raw)
			total += len(raw)
		}
		n++
	}
	a.refs, a.total, c.n = refs, total, n
	return i
}

func (c *colBuilder) nullRun(rows [][]query.Cell, col, i int) int {
	n := c.n
	for ; i < len(rows) && rows[i][col].IsNull(); i++ {
		c.appendNull(n)
		n++
	}
	c.n = n
	return i
}

// appendNull marks row NULL. The bitmap grows lazily (words past its length
// are zero), so null-free columns never touch it.
func (c *colBuilder) appendNull(row int) {
	w := row >> 6
	for len(c.nulls) <= w {
		c.nulls = append(c.nulls, 0)
	}
	c.nulls[w] |= 1 << (uint(row) & 63)
	c.nnull++
}

// noteKind records value kind k at row when it differs from the column's
// single kind so far.
func (c *colBuilder) noteKind(k uint8, row int) {
	if c.mask == 0 {
		c.mask = 1 << k
		return
	}
	if bits.OnesCount16(c.mask) == 1 {
		first := uint8(bits.TrailingZeros16(c.mask))
		for range row - c.nnull {
			c.tags = append(c.tags, first)
		}
	}
	c.tags = append(c.tags, k)
	c.mask |= 1 << k
}

func (c *colBuilder) appendStringSlow(text string, raw []byte, tmp *[]byte) uint8 {
	if raw == nil || (len(raw) == len(text)+2 && raw[0] == '"' && raw[len(raw)-1] == '"' &&
		byteview.String(raw[1:len(raw)-1]) == text) {
		c.bv[0].pushString(text)
		return kindStr
	}
	*tmp = query.StringCell(text).AppendJSON((*tmp)[:0])
	if bytes.Equal(*tmp, raw) {
		c.bv[0].pushString(text)
		return kindStr
	}
	c.bv[kindStrRaw-kindStr].push(raw)
	return kindStrRaw
}

func (c *colBuilder) appendNumber(cell *query.Cell) uint8 {
	raw := cell.Payload()
	switch cell.NumberRepr() {
	case query.NumberInteger:
		v, _ := cell.Int64()
		if raw != nil && !cell.KnownCanonical() && !canonicalInt(raw, v) {
			break
		}
		c.ints = append(c.ints, v)
		return kindInt
	case query.NumberFloat:
		f := math.Float64frombits(cell.NumberWord())
		if raw != nil && !cell.KnownCanonical() {
			if cell.KnownNonCanonical() {
				break
			}
			ok, scale := numspell.CanonicalFloat(raw, cell.NumberWord())
			if !ok {
				break
			}
			if scale >= 0 {
				c.fdec++
				c.fscale = max(c.fscale, scale)
			}
		}
		c.floats = append(c.floats, f)
		return kindFloat
	}
	c.bv[kindNumText-kindStr].push(raw)
	return kindNumText
}

// canonicalInt reports whether raw == strconv.FormatInt(v, 10). It checks
// the digit count against v's magnitude, then parses the digits with SWAR
// eight-digit steps (reading within the slice's capacity) and compares.
func canonicalInt(raw []byte, v int64) bool {
	u := uint64(v)
	if v < 0 {
		if len(raw) < 2 || raw[0] != '-' {
			return false
		}
		u = -u
		raw = raw[1:]
	}
	nd := decimalDigits(u)
	if len(raw) != nd {
		return false
	}
	if nd == 1 {
		return raw[0] == byte('0'+u)
	}
	if raw[0] == '0' {
		return false
	}
	if nd <= 8 && cap(raw) >= 8 {
		x, ok := swar8(raw[:8], nd)
		return ok && x == u
	}
	if nd <= 16 && cap(raw) >= nd+8 {
		hi, ok1 := swar8(raw[:8], nd-8)
		lo, ok2 := swar8(raw[nd-8:nd], 8)
		return ok1 && ok2 && hi*1e8+lo == u
	}
	for len(raw) >= 2 {
		q := u / 100
		r := u - q*100
		k := len(raw) - 2
		if raw[k] != digitPairs[2*r] || raw[k+1] != digitPairs[2*r+1] {
			return false
		}
		u = q
		raw = raw[:k]
	}
	return len(raw) == 0 || raw[0] == byte('0'+u)
}

// swar8 parses the first n (1..8) bytes of b[:8] as ASCII digits; the bytes
// after them are ignored.
func swar8(b []byte, n int) (uint64, bool) {
	x := binary.LittleEndian.Uint64(b)
	sh := uint(8-n) * 8
	x = x<<sh | 0x3030303030303030>>(64-sh)&(1<<sh-1)
	if sh == 0 {
		x = binary.LittleEndian.Uint64(b)
	}
	if (x&0xF0F0F0F0F0F0F0F0)|(((x+0x0606060606060606)&0xF0F0F0F0F0F0F0F0)>>4) != 0x3333333333333333 {
		return 0, false
	}
	x = (x & 0x0F0F0F0F0F0F0F0F) * 2561 >> 8
	x = (x & 0x00FF00FF00FF00FF) * 6553601 >> 16
	return (x & 0x0000FFFF0000FFFF) * 42949672960001 >> 32, true
}

const digitPairs = "00010203040506070809" +
	"10111213141516171819" +
	"20212223242526272829" +
	"30313233343536373839" +
	"40414243444546474849" +
	"50515253545556575859" +
	"60616263646566676869" +
	"70717273747576777879" +
	"80818283848586878889" +
	"90919293949596979899"

var pow10u = [...]uint64{1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19}

// decimalDigits returns the number of decimal digits of u (1 for 0).
func decimalDigits(u uint64) int {
	t := (bits.Len64(u) * 1233) >> 12
	d := t + 1
	if u < pow10u[t] {
		d--
	}
	return max(d, 1)
}

var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18}

// EncodedSizeHint returns a cheap upper-bound estimate of AppendBatch's output
// size for the rows appended so far (before compression). Callers use it to
// cut batches below Options.MaxBytes.
func (b *Builder) EncodedSizeHint() int {
	b.flush()
	n := headerSize
	for i := range b.cols {
		c := &b.cols[i]
		n += 8 + bitmapLen(c.n) + len(c.tags)
		n += 16 + 8*len(c.ints) + 16 + 8*len(c.floats) + 8 + c.nbool/8
		for j := range c.bv {
			if len(c.bv[j].refs) != 0 {
				n += 16 + c.bv[j].total + 4*len(c.bv[j].refs)
			}
		}
	}
	return n
}

// AppendBatch encodes the accumulated rows as one batch appended to dst. It
// does not reset the Builder. On error dst is returned unchanged in length.
func (b *Builder) AppendBatch(dst []byte, opts Options) ([]byte, error) {
	b.flush()
	maxRows := orDefault(opts.MaxRows, DefaultMaxRows)
	maxCols := min(orDefault(opts.MaxCols, DefaultMaxCols), maxColsFormat)
	maxBytes := orDefault(opts.MaxBytes, DefaultMaxBytes)
	rows := b.Rows()
	if b.ncols > maxCols || rows > maxRows || rows > math.MaxUint32 {
		return dst, ErrLimit
	}
	nw := (rows + 63) >> 6
	for i := range b.cols {
		c := &b.cols[i]
		if c.n != rows {
			return dst, ErrShape
		}
		for c.nnull > 0 && len(c.nulls) < nw {
			c.nulls = append(c.nulls, 0)
		}
	}
	start := len(dst)
	dst = append(dst, Version, 0)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(b.ncols))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rows))
	e := &b.enc
	e.start = start
	e.force = opts.forceBytesEnc
	for i := range b.cols {
		dst = e.appendColumn(dst, &b.cols[i], rows)
		if len(dst)-start > maxBytes {
			return dst[:start], ErrLimit
		}
	}
	body := len(dst) - start - headerSize
	thr := opts.CompressThreshold
	if thr == 0 {
		thr = DefaultCompressThreshold
	}
	if opts.Compression == CompressAuto && thr > 0 && body >= thr {
		saving := orDefault(opts.MinCompressSavingPct, DefaultMinCompressSaving)
		bound := lz4.CompressBlockBound(body)
		if cap(b.zbuf) < bound {
			b.zbuf = make([]byte, bound)
		}
		zn, err := b.lz.CompressBlock(dst[start+headerSize:], b.zbuf[:bound])
		if err == nil && zn > 0 && 4+zn <= body-body*saving/100 {
			dst = dst[:start+headerSize]
			dst[start+1] |= compLZ4
			dst = binary.LittleEndian.AppendUint32(dst, uint32(body))
			dst = append(dst, b.zbuf[:zn]...)
		}
	}
	return dst, nil
}
