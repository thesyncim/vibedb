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
// appending and encoding batches of a stable shape allocates nothing. Values
// are copied in on Append, so source cells may be released immediately.
// A Builder is not safe for concurrent use.
type Builder struct {
	cols  []colBuilder
	ncols int
	enc   encoder
	lz    lz4.Compressor
	zbuf  []byte
	tmp   []byte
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

type bytesAcc struct {
	data []byte
	ends []uint32
}

func (a *bytesAcc) push(b []byte) {
	a.data = append(a.data, b...)
	a.ends = append(a.ends, uint32(len(a.data)))
}

func (a *bytesAcc) pushString(s string) {
	a.data = append(a.data, s...)
	a.ends = append(a.ends, uint32(len(a.data)))
}

func (c *colBuilder) reset() {
	c.n, c.nnull, c.mask, c.nbool, c.fdec, c.fscale = 0, 0, 0, 0, 0, 0
	c.nulls = c.nulls[:0]
	c.tags = c.tags[:0]
	c.ints = c.ints[:0]
	c.floats = c.floats[:0]
	c.bools = c.bools[:0]
	for i := range c.bv {
		c.bv[i].data = c.bv[i].data[:0]
		c.bv[i].ends = c.bv[i].ends[:0]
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
	for i := range b.cols {
		b.cols[i].reset()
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
	return b.cols[0].n
}

// AppendRow appends one row; len(cells) must equal Cols().
func (b *Builder) AppendRow(cells []query.Cell) error {
	if len(cells) != b.ncols {
		return ErrShape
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
	n := headerSize
	for i := range b.cols {
		c := &b.cols[i]
		n += 8 + bitmapLen(c.n) + len(c.tags)
		n += 16 + 8*len(c.ints) + 16 + 8*len(c.floats) + 8 + c.nbool/8
		for j := range c.bv {
			if len(c.bv[j].ends) != 0 {
				n += 16 + len(c.bv[j].data) + 4*len(c.bv[j].ends)
			}
		}
	}
	return n
}

// AppendBatch encodes the accumulated rows as one batch appended to dst. It
// does not reset the Builder. On error dst is returned unchanged in length.
func (b *Builder) AppendBatch(dst []byte, opts Options) ([]byte, error) {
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
		for j := range c.bv {
			c.bv[j].data = withSlack(c.bv[j].data)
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
