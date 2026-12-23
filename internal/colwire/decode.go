package colwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"unsafe"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/query"
)

const maxInt = int(^uint(0) >> 1)

type reader struct {
	b   []byte
	off int
	bad bool
}

func (r *reader) u8() byte {
	if r.bad || r.off >= len(r.b) {
		r.bad = true
		return 0
	}
	v := r.b[r.off]
	r.off++
	return v
}

func (r *reader) uvarint() uint64 {
	if r.bad {
		return 0
	}
	if r.off < len(r.b) && r.b[r.off] < 0x80 {
		r.off++
		return uint64(r.b[r.off-1])
	}
	v, n := binary.Uvarint(r.b[r.off:])
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.off += n
	return v
}

func (r *reader) varint() int64 {
	if r.bad {
		return 0
	}
	v, n := binary.Varint(r.b[r.off:])
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.off += n
	return v
}

func (r *reader) bytes(n int) []byte {
	if r.bad || n < 0 || n > len(r.b)-r.off {
		r.bad = true
		return nil
	}
	v := r.b[r.off : r.off+n : r.off+n]
	r.off += n
	return v
}

// Decoder reads batches in place. Decode validates the whole batch and
// leaves every column as typed vectors over the batch bytes: integers are
// unpacked, strings stay where they arrived. Result cells are built only for
// the columns a caller asks for. Views and cells borrow the batch bytes and
// the decoder's buffers: they stay valid until the next Decode or Release
// and while the batch bytes are unchanged. A Decoder is reusable and
// allocates nothing once its buffers reach the batch size.
type Decoder struct {
	// MaxRows, when nonzero, refuses batches of more rows.
	MaxRows int
	// MaxBytes, when nonzero, refuses batches whose decoded vectors and
	// texts need more memory. Constant vectors, NULLs and nested arrays make
	// a small batch decode to a large one, so set it for untrusted input. A
	// row counts at least one byte, as it does in Encoder.Bound, and the
	// cells Column returns count too.
	MaxBytes int

	rows            int
	cols            []View
	ints            []int64
	used            int
	spent           int // bytes of MaxBytes used by this batch
	arena           []byte
	text            []byte
	kind            []query.Cell
	dict            []query.Cell
	forDeltaScratch []uint64
}

// View is one decoded column. Values of each kind are dense in row order
// over the rows of that kind.
type View struct {
	rows    int
	allNull bool
	bitmap  []byte // bit r set when row r is NULL; nil when none is
	kinds   []int64
	mask    uint8
	counts  [kindCount]int

	bools     []int64
	ints      []int64
	scales    []int64
	mantissas []int64
	strs      Strings
	spelled   Strings
	json      *JSONColumn // retained across batches; set when counts[kindJSON] != 0

	// Position of the next value append renders, per kind.
	at     [kindCount]int
	next   int
	seen   int
	render uint8

	cells []query.Cell
	built bool
}

// Strings is a vector of byte strings stored back to back. For JSON string
// values each element is the content between the quotes, and data[end] is
// always the closing quote.
type Strings struct {
	data   []byte
	ends   []int64 // element i is data[start(i):ends[i]]
	gap    int     // bytes between neighbours: 1 for quoted layouts
	codes  []int64 // dictionary codes into ends, or nil
	stride int     // fixed-width layout: element i at 1+i*stride, width stride-1
	n      int
}

// Len reports the number of strings.
func (s *Strings) Len() int { return s.n }

// At returns string i, borrowed from the batch.
func (s *Strings) At(i int) []byte {
	if s.stride != 0 {
		start := 1 + i*s.stride
		return s.data[start : start+s.stride-1]
	}
	if s.codes != nil {
		i = int(s.codes[i])
	}
	start := s.gap
	if i > 0 {
		start = int(s.ends[i-1]) + s.gap
	}
	return s.data[start:s.ends[i]]
}

// Rows reports the decoded batch's row count.
func (d *Decoder) Rows() int { return d.rows }

// Columns reports the decoded batch's column count.
func (d *Decoder) Columns() int { return len(d.cols) }

// View returns column i's typed vectors.
func (d *Decoder) View(i int) *View { return &d.cols[i] }

// AllNull reports whether every row is NULL.
func (v *View) AllNull() bool { return v.allNull }

// Nulls returns the NULL bitmap (bit r set when row r is NULL), nil when the
// column has no NULL.
func (v *View) Nulls() []byte { return v.bitmap }

// Kinds returns each non-null row's value kind when the column mixes kinds,
// else nil.
func (v *View) Kinds() []int64 { return v.kinds }

// Ints returns the integer values.
func (v *View) Ints() []int64 { return v.ints }

// Bools returns the boolean values as 0 or 1.
func (v *View) Bools() []int64 { return v.bools }

// Decimals returns the decimal values as mantissa/10^scale.
func (v *View) Decimals() (mantissas, scales []int64) { return v.mantissas, v.scales }

// Strings returns the JSON string values' contents.
func (v *View) Strings() *Strings { return &v.strs }

// JSON returns the object and array values, or nil when there is none.
func (v *View) JSON() *JSONColumn {
	if v.counts[kindJSON] == 0 {
		return nil
	}
	return v.json
}

// Rows reports the column's row count.
func (v *View) Rows() int { return v.rows }

// reset clears v for a new batch of rows, keeping its buffers.
func (v *View) reset(rows int) {
	cells, json := v.cells[:0], v.json
	*v = View{}
	v.rows, v.cells, v.json = rows, cells, json
}

// release drops every reference into the batch, keeping buffers.
func (v *View) release() {
	clear(v.cells[:cap(v.cells)])
	v.reset(0)
	if v.json != nil {
		v.json.release()
	}
}

// Spelled returns the values kept as JSON spellings.
func (v *View) Spelled() *Strings { return &v.spelled }

// Decode reads one batch from the front of src and returns the bytes after it.
func (d *Decoder) Decode(src []byte) ([]byte, error) {
	body, _, ok := openBatch(src)
	if !ok {
		return nil, ErrCorrupt
	}
	d.arena, d.text, d.spent = d.arena[:0], d.text[:0], 0
	if err := d.decodeBody(body); err != nil {
		d.fail()
		return nil, err
	}
	return src[batchHeader+len(body):], nil
}

// fail releases the batch and ends the stream: it cannot resume.
func (d *Decoder) fail() {
	d.Release()
	for i := range d.cols[:cap(d.cols)] {
		d.cols[:cap(d.cols)][i].json = nil
	}
}

// growCells returns the first n cells of buf, whose length covers every cell
// used since the last Release.
func growCells(buf *[]query.Cell, n int) []query.Cell {
	if cap(*buf) < n {
		*buf = make([]query.Cell, n)
	} else if len(*buf) < n {
		*buf = (*buf)[:n]
	}
	return (*buf)[:n]
}

// Release drops every reference the decoder holds into the last batch, so
// the batch bytes become unreachable once the caller drops them. Views and
// cells from the batch are invalid afterwards.
func (d *Decoder) Release() {
	for i := range d.cols[:cap(d.cols)] {
		d.cols[:cap(d.cols)][i].release()
	}
	clear(d.kind)
	clear(d.dict)
	d.kind, d.dict = d.kind[:0], d.dict[:0]
	d.rows = 0
	d.cols = d.cols[:0]
}

func (d *Decoder) decodeBody(src []byte) error {
	r := reader{b: src}
	form := r.uvarint()
	rows := form >> 1
	ncols := r.uvarint()
	// Every column costs at least its shape byte.
	if r.bad || ncols > uint64(len(src)) || rows > math.MaxInt32 ||
		(d.MaxBytes > 0 && rows > uint64(d.MaxBytes)) ||
		(d.MaxRows > 0 && rows > uint64(d.MaxRows)) {
		return ErrCorrupt
	}
	if form&1 != 0 {
		return d.decodePlainBody(&r, int(rows), int(ncols))
	}
	d.rows = int(rows)
	d.used = 0
	if cap(d.cols) < int(ncols) {
		next := make([]View, ncols)
		copy(next, d.cols[:cap(d.cols)])
		d.cols = next
	}
	d.cols = d.cols[:ncols]
	for i := range d.cols {
		v := &d.cols[i]
		v.reset(d.rows)
		if err := d.decodeColumn(&r, v, 0); err != nil {
			return err
		}
	}
	if r.off != len(src) {
		return ErrCorrupt
	}
	return nil
}

// spend counts n decoded bytes against MaxBytes and fails r beyond it.
func (d *Decoder) spend(r *reader, n int) bool {
	if n < 0 || (d.MaxBytes > 0 && n > d.MaxBytes-d.spent) {
		r.bad = true
		return false
	}
	d.spent += n
	return true
}

const cellBytes = int(unsafe.Sizeof(query.Cell{}))

func (d *Decoder) takeInts(r *reader, n int) []int64 {
	if n > maxInt/16 || !d.spend(r, 8*n) {
		r.bad = true
		return nil
	}
	if len(d.ints)-d.used < n {
		d.ints = make([]int64, max(2*len(d.ints), n, 1024))
		d.used = 0
	}
	out := d.ints[d.used : d.used+n : d.used+n]
	d.used += n
	return out
}

// reserve makes room for n more arena bytes without moving bytes earlier
// views already borrow.
func (d *Decoder) reserve(n int) {
	if cap(d.arena)-len(d.arena) < n {
		d.arena = make([]byte, 0, max(2*cap(d.arena), n))
	}
}

func (d *Decoder) decodeColumn(r *reader, v *View, depth int) error {
	rows := v.rows
	shape := r.u8()
	nullMode := shape & 3
	mask := shape >> 2
	if r.bad || nullMode > nullAll || mask >= 1<<kindCount {
		return ErrCorrupt
	}
	if nullMode == nullAll {
		if mask != 0 || rows == 0 {
			return ErrCorrupt
		}
		v.allNull = true
		return nil
	}
	nonNull := rows
	if nullMode == nullBitmap {
		bitmap := r.bytes((rows + 7) / 8)
		if r.bad {
			return ErrCorrupt
		}
		nulls := countSetBits(bitmap)
		if rows&7 != 0 && bitmap[len(bitmap)-1]>>(rows&7) != 0 {
			return ErrCorrupt
		}
		if nulls == 0 || nulls == rows {
			return ErrCorrupt
		}
		v.bitmap = bitmap
		nonNull = rows - nulls
	}
	if nonNull == 0 {
		if mask != 0 {
			return ErrCorrupt
		}
		return nil
	}
	if mask == 0 {
		return ErrCorrupt
	}
	v.mask = mask
	if bits.OnesCount8(mask) > 1 {
		v.kinds = d.readVec(r, nonNull)
		if r.bad {
			return ErrCorrupt
		}
		for _, k := range v.kinds {
			if uint64(k) >= kindCount || mask&(1<<k) == 0 {
				return ErrCorrupt
			}
			v.counts[k]++
		}
		for k := range v.counts {
			if mask&(1<<k) != 0 && v.counts[k] == 0 {
				return ErrCorrupt
			}
		}
	} else {
		v.counts[bits.TrailingZeros8(mask)] = nonNull
	}
	if n := v.counts[kindBool]; n != 0 {
		v.bools = d.readVec(r, n)
		for _, b := range v.bools {
			if uint64(b) > 1 {
				return ErrCorrupt
			}
		}
	}
	if n := v.counts[kindInt]; n != 0 {
		v.ints = d.readVec(r, n)
	}
	if n := v.counts[kindDecimal]; n != 0 {
		v.scales = d.readVec(r, n)
		v.mantissas = d.readVec(r, n)
		if r.bad {
			return ErrCorrupt
		}
		for i, m := range v.mantissas {
			if s := v.scales[i]; s < 1 || s > maxDecimalScale || m <= -(1<<53) || m >= 1<<53 {
				return ErrCorrupt
			}
		}
	}
	if n := v.counts[kindString]; n != 0 {
		if err := d.readStrings(r, &v.strs, n); err != nil {
			return err
		}
	}
	if n := v.counts[kindSpelled]; n != 0 {
		if err := d.readVarlen(r, &v.spelled, n); err != nil {
			return err
		}
	}
	if n := v.counts[kindJSON]; n != 0 {
		if err := d.readNode(r, v, n, depth); err != nil {
			return err
		}
	}
	if r.bad {
		return ErrCorrupt
	}
	return nil
}

// readSection returns a section of the given uncompressed size,
// decompressing into the arena.
func (d *Decoder) readSection(r *reader, size int) []byte {
	switch r.u8() {
	case sectionStored:
		return r.bytes(size)
	case sectionLZ4:
		n := r.uvarint()
		if r.bad || n > uint64(len(r.b)-r.off) || uint64(size) > n*255+16 || !d.spend(r, size) {
			r.bad = true
			return nil
		}
		src := r.bytes(int(n))
		d.reserve(size)
		start := len(d.arena)
		dst := d.arena[start : start+size]
		got, err := lz4.UncompressBlock(src, dst)
		if err != nil || got != size {
			r.bad = true
			return nil
		}
		d.arena = d.arena[:start+got]
		return d.arena[start : start+got : start+got]
	default:
		r.bad = true
		return nil
	}
}

// totalLength sums lengths, failing r when one is negative or the sum plus
// extra leaves the address space.
func totalLength(r *reader, lens []int64, extra int) int {
	total := int64(extra)
	for _, l := range lens {
		if l < 0 || l > int64(maxInt/2)-total {
			r.bad = true
			return 0
		}
		total += l
	}
	return int(total)
}

// quotedEnds turns lengths into end offsets over data laid out
// '"' s0 '"' s1 '"' ... and checks every separator.
func quotedEnds(lens []int64, data []byte) bool {
	if len(data) == 0 || data[0] != '"' {
		return false
	}
	pos := 1
	for i, l := range lens {
		if l < 0 || l >= int64(len(data)-pos) {
			return false
		}
		end := pos + int(l)
		if data[end] != '"' {
			return false
		}
		lens[i] = int64(end)
		pos = end + 1
	}
	return pos == len(data)
}

func (d *Decoder) readStrings(r *reader, s *Strings, n int) error {
	s.n = n
	s.gap = 1
	switch r.u8() {
	case strPlain:
		lens := d.readVec(r, n)
		data := d.readSection(r, totalLength(r, lens, n+1))
		if r.bad || !quotedEnds(lens, data) {
			return ErrCorrupt
		}
		s.data, s.ends = data, lens
		return nil
	case strDict:
		size := r.uvarint()
		if r.bad || size == 0 || size > uint64(n) {
			return ErrCorrupt
		}
		lens := d.readVec(r, int(size))
		data := d.readSection(r, totalLength(r, lens, int(size)+1))
		if r.bad || !quotedEnds(lens, data) {
			return ErrCorrupt
		}
		codes := d.readVec(r, n)
		if r.bad {
			return ErrCorrupt
		}
		for _, c := range codes {
			if uint64(c) >= size {
				return ErrCorrupt
			}
		}
		s.data, s.ends, s.codes = data, lens, codes
		return nil
	case strTemplate:
		return d.readTemplate(r, s, n)
	default:
		return ErrCorrupt
	}
}

func (d *Decoder) readTemplate(r *reader, s *Strings, n int) error {
	width := int(r.u8())
	tmpl := r.bytes(width)
	nchunks := int(r.u8())
	if r.bad || width == 0 {
		return ErrCorrupt
	}
	var digitPos [maxTemplateLen]uint8
	nd := 0
	for p, c := range tmpl {
		if c == '"' || c == '\\' || c < 0x20 {
			return ErrCorrupt
		}
		if c-'0' <= 9 {
			digitPos[nd] = uint8(p)
			nd++
		}
	}
	if nd == 0 || nchunks != (nd+templateChunk-1)/templateChunk {
		return ErrCorrupt
	}
	stride := width + 1
	if n > maxInt/512 || !d.spend(r, n*stride+1) {
		return ErrCorrupt
	}
	d.reserve(n*stride + 1)
	base := len(d.arena)
	d.arena = d.arena[:base+n*stride+1]
	text := d.arena[base : base+n*stride+1 : base+n*stride+1]
	text[0] = '"'
	for c := range nchunks {
		digits := int(r.u8())
		if r.bad || digits != min(templateChunk, nd-c*templateChunk) {
			return ErrCorrupt
		}
		vals := d.readVec(r, n)
		if r.bad {
			return ErrCorrupt
		}
		limit := pow10u64[digits]
		pos := digitPos[c*templateChunk : c*templateChunk+digits]
		off := 1
		if digits <= 8 {
			// Fast path: u < 1e8 guaranteed by u < limit, skipping 64-bit /1e8 and %1e8.
			for i, v := range vals {
				u := uint64(v)
				if u >= limit {
					return ErrCorrupt
				}
				row := text[off : off+stride]
				if c == 0 {
					if i == 0 {
						copy(row, tmpl)
						row[width] = '"'
					} else {
						copyRow(row, text[off-stride:off])
					}
				}
				word := spellDigits(uint32(u))
				for j := len(pos) - 1; j >= 0; j-- {
					row[pos[j]] = byte(word >> 56)
					word <<= 8
				}
				off += stride
			}
			continue
		}
		high, low := pos[:digits-8], pos[digits-8:]
		last := ^uint64(0)
		for i, v := range vals {
			u := uint64(v)
			if u >= limit {
				return ErrCorrupt
			}
			row := text[off : off+stride]
			q := u / 1e8
			rem := uint32(u - q*1e8)
			if c == 0 {
				// Neighbours mostly share their leading digits.
				if i == 0 {
					copy(row, tmpl)
					row[width] = '"'
				} else {
					copyRow(row, text[off-stride:off])
				}
			}
			if c != 0 || q != last {
				last = q
				for j := len(high) - 1; j >= 0; j-- {
					row[high[j]] = byte('0' + q%10)
					q /= 10
				}
			}
			word := spellDigits(rem) // the last in the top byte
			for j := len(low) - 1; j >= 0; j-- {
				row[low[j]] = byte(word >> 56)
				word <<= 8
			}
			off += stride
		}
	}
	s.data, s.stride = text, stride
	return nil
}

// copyRow copies src over dst, which has its length.
func copyRow(dst, src []byte) {
	if n := len(dst); n >= 16 && n <= 32 && len(src) == n {
		*(*[16]byte)(dst) = [16]byte(src)
		*(*[16]byte)(dst[n-16:]) = [16]byte(src[n-16:])
		return
	}
	copy(dst, src)
}

// spellDigits returns the eight decimal digits of v < 10^8 as text, the first
// in the lowest byte.
func spellDigits(v uint32) uint64 {
	hi, lo := uint64(v/10000), uint64(v%10000)
	w := hi | lo<<32
	h := (w * 10486 >> 20) & (0x7f<<32 | 0x7f) // each half over 100
	w = h | (w-100*h)<<16
	t := (w * 103 >> 10) & 0x000f000f000f000f // each quarter over 10
	return t | (w-10*t)<<8 | 0x3030303030303030
}

// readVarlen reads n values cut by lengths, with no separators.
func (d *Decoder) readVarlen(r *reader, s *Strings, n int) error {
	lens := d.readVec(r, n)
	data := d.readSection(r, totalLength(r, lens, 0))
	if r.bad {
		return ErrCorrupt
	}
	end := int64(0)
	for i, l := range lens {
		if l <= 0 || l > int64(len(data))-end {
			return ErrCorrupt
		}
		end += l
		lens[i] = end
	}
	if end != int64(len(data)) {
		return ErrCorrupt
	}
	s.n, s.data, s.ends, s.gap = n, data, lens, 0
	return nil
}

// Column returns column i as result cells, one per row, building them on
// first use.
func (d *Decoder) Column(i int) ([]query.Cell, error) {
	v := &d.cols[i]
	if v.built {
		return v.cells, nil
	}
	if d.MaxBytes > 0 && v.rows > (d.MaxBytes-d.spent)/cellBytes {
		return nil, ErrCorrupt
	}
	d.spent += v.rows * cellBytes
	cells := v.cells
	if cap(cells) < v.rows {
		cells = make([]query.Cell, v.rows)
	}
	cells = cells[:v.rows]
	v.cells = cells
	if err := d.buildCells(v, cells); err != nil {
		clear(cells)
		return nil, err
	}
	v.built = true
	return cells, nil
}

func (d *Decoder) buildCells(v *View, cells []query.Cell) error {
	if v.allNull {
		null := query.NullCell()
		for i := range cells {
			cells[i] = null
		}
		return nil
	}
	if v.rows == 0 {
		return nil
	}
	nonNull := v.rows
	if v.bitmap != nil {
		nonNull = 0
		for k := range v.counts {
			nonNull += v.counts[k]
		}
	}
	// One kind and no NULLs build straight into the column; otherwise each
	// kind builds its own run and rows gather from the runs.
	direct := v.kinds == nil && v.bitmap == nil
	out := cells
	if !direct {
		out = growCells(&d.kind, nonNull)
	}
	if direct && v.rows == 1 {
		switch v.mask {
		case 1 << kindInt:
			out[0] = query.Int64Cell(v.ints[0])
			return nil
		case 1 << kindDecimal:
			d.decimalCells(v, out)
			return nil
		case 1 << kindString:
			d.stringCells(&v.strs, out)
			return nil
		}
	}
	var starts [kindCount]int
	at := 0
	for k := 0; k < kindCount; k++ {
		n := v.counts[k]
		if n == 0 {
			continue
		}
		starts[k] = at
		seg := out[at : at+n]
		at += n
		var err error
		switch k {
		case kindBool:
			t, f := query.BoolCell(true), query.BoolCell(false)
			for i, b := range v.bools {
				seg[i] = f
				if b != 0 {
					seg[i] = t
				}
			}
		case kindInt:
			for i, x := range v.ints {
				seg[i] = query.Int64Cell(x)
			}
		case kindDecimal:
			d.decimalCells(v, seg)
		case kindString:
			d.stringCells(&v.strs, seg)
		case kindSpelled:
			err = d.spelledCells(&v.spelled, seg)
		case kindJSON:
			err = d.jsonCells(v, seg)
		}
		if err != nil {
			return err
		}
	}
	if direct {
		return nil
	}
	null := query.NullCell()
	j := 0
	for i := range cells {
		if v.bitmap != nil && v.bitmap[i>>3]>>(uint(i)&7)&1 != 0 {
			cells[i] = null
			continue
		}
		if v.kinds == nil {
			cells[i] = out[j]
		} else {
			k := v.kinds[j]
			cells[i] = out[starts[k]]
			starts[k]++
		}
		j++
	}
	return nil
}

const digitPairs = "00010203040506070809101112131415161718192021222324252627282930313233343536373839" +
	"40414243444546474849505152535455565758596061626364656667686970717273747576777879" +
	"8081828384858687888990919293949596979899"

var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

func (d *Decoder) decimalCells(v *View, out []query.Cell) {
	// Sign, up to maxDecimalScale+1 digits, and the point.
	d.reserve(len(out) * (maxDecimalScale + 3))
	for i, m := range v.mantissas {
		out[i] = d.decimalCell(m, int(v.scales[i]))
	}
}

// decimalCell spells m/10^scale into the arena, which has room for it.
func (d *Decoder) decimalCell(m int64, scale int) query.Cell {
	start := len(d.arena)
	d.arena = appendDecimal(d.arena, m, scale)
	raw := d.arena[start:len(d.arena):len(d.arena)]
	return query.FloatSpellingCell(float64(m)/pow10[scale], raw)
}

// appendDecimal spells m/10^scale with exactly scale fraction digits.
func appendDecimal(dst []byte, m int64, scale int) []byte {
	u := uint64(m)
	if m < 0 {
		dst = append(dst, '-')
		u = -u
	}
	unit := pow10u64[min(scale, len(pow10u64)-1)] // m is below the largest
	whole := u / unit
	dst = append(appendDigits(dst, whole, decimalDigits(whole)), '.')
	return appendDigits(dst, u-whole*unit, scale)
}

func (d *Decoder) stringCells(s *Strings, out []query.Cell) {
	switch {
	case s.stride != 0:
		n := len(out)
		if n == 0 {
			return
		}
		stride := s.stride
		data := s.data
		_ = data[n*stride]
		_ = out[n-1]
		start := 0
		for i := range n {
			end := start + stride + 1
			out[i] = query.QuotedStringCell(data[start:end:end])
			start += stride
		}
	case s.codes != nil:
		size := len(s.ends)
		dict := growCells(&d.dict, size)
		quotedStringCells(s.data, s.ends, dict)
		codes := s.codes
		if len(codes) == 0 {
			return
		}
		_ = out[len(codes)-1]
		for i, c := range codes {
			out[i] = dict[c]
		}
	default:
		quotedStringCells(s.data, s.ends, out)
	}
}

func quotedStringCells(data []byte, ends []int64, out []query.Cell) {
	n := len(ends)
	if n == 0 {
		return
	}
	_ = out[n-1]
	start := 0
	for i, end := range ends {
		e := int(end) + 1
		out[i] = query.QuotedStringCell(data[start:e:e])
		start = int(end)
	}
}

func (d *Decoder) spelledCells(s *Strings, out []query.Cell) error {
	start := 0
	for i, end := range s.ends {
		cell, err := query.ParseJSONCellInto(s.data[start:end:end], &d.text)
		if err != nil {
			return ErrCorrupt
		}
		out[i] = cell
		start = int(end)
	}
	return nil
}

func (d *Decoder) jsonCells(v *View, out []query.Cell) error {
	if text, ok := v.json.Text(); ok {
		for i := range out {
			out[i] = query.JSONValueCell(text.At(i))
		}
		return nil
	}
	v.rewind()
	limit := maxInt
	if d.MaxBytes > 0 {
		limit = len(d.text) + d.MaxBytes - d.spent
	}
	if d.flatRender(v.json, out, limit) {
		return nil
	}
	first := len(d.text)
	for i := range out {
		start := len(d.text)
		d.text = v.json.appendNext(d.text, limit)
		if len(d.text) > limit {
			return ErrCorrupt
		}
		out[i] = query.JSONValueCell(d.text[start:len(d.text):len(d.text)])
	}
	d.spent += len(d.text) - first
	return nil
}
