package colwire

import (
	"encoding/binary"
	"hash/crc32"
	"math/bits"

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
	// JSON decodes object and array values; nil reads their JSON spelling.
	JSON JSONCodec
	// MaxRows, when nonzero, refuses batches of more rows.
	MaxRows int

	rows  int
	cols  []View
	ints  []int64
	used  int
	arena []byte
	text  []byte
	kind  []query.Cell
	dict  []query.Cell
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
	json      Strings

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

// JSON returns the object and array values.
func (v *View) JSON() *Strings { return &v.json }

// Spelled returns the values kept as JSON spellings.
func (v *View) Spelled() *Strings { return &v.spelled }

// Decode reads one batch from the front of src and returns the bytes after it.
func (d *Decoder) Decode(src []byte) ([]byte, error) {
	if len(src) < batchHeader {
		return nil, ErrCorrupt
	}
	size := binary.LittleEndian.Uint32(src)
	if uint64(size) > uint64(len(src)-batchHeader) {
		return nil, ErrCorrupt
	}
	body := src[batchHeader : batchHeader+int(size) : batchHeader+int(size)]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(src[4:]) {
		return nil, ErrCorrupt
	}
	if err := d.decodeBody(body); err != nil {
		d.Release()
		return nil, err
	}
	return src[batchHeader+int(size):], nil
}

// Release drops every reference the decoder holds into the last batch, so
// the batch bytes become unreachable once the caller drops them. Views and
// cells from the batch are invalid afterwards.
func (d *Decoder) Release() {
	for i := range d.cols[:cap(d.cols)] {
		v := &d.cols[:cap(d.cols)][i]
		clear(v.cells[:cap(v.cells)])
		cells := v.cells[:0]
		*v = View{cells: cells}
	}
	clear(d.kind[:cap(d.kind)])
	clear(d.dict[:cap(d.dict)])
	d.rows = 0
	d.cols = d.cols[:0]
}

func (d *Decoder) decodeBody(src []byte) error {
	r := reader{b: src}
	rows := r.uvarint()
	ncols := r.uvarint()
	// Every column costs at least its shape byte.
	if r.bad || ncols > uint64(len(src)) || rows > uint64(maxInt)/64 ||
		(d.MaxRows > 0 && rows > uint64(d.MaxRows)) {
		return ErrCorrupt
	}
	d.rows = int(rows)
	d.arena = d.arena[:0]
	d.text = d.text[:0]
	d.used = 0
	if cap(d.cols) < int(ncols) {
		next := make([]View, ncols)
		copy(next, d.cols[:cap(d.cols)])
		d.cols = next
	}
	d.cols = d.cols[:ncols]
	for i := range d.cols {
		v := &d.cols[i]
		cells := v.cells[:0]
		*v = View{rows: d.rows, cells: cells}
		if err := d.decodeColumn(&r, v); err != nil {
			return err
		}
	}
	if r.off != len(src) {
		return ErrCorrupt
	}
	return nil
}

func (d *Decoder) takeInts(n int) []int64 {
	if len(d.ints)-d.used < n {
		d.ints = make([]int64, max(2*len(d.ints), d.used+n, 1024))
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

func (d *Decoder) decodeColumn(r *reader, v *View) error {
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
		nulls := 0
		for _, b := range bitmap {
			nulls += bits.OnesCount8(b)
		}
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
		if err := d.readVarlen(r, &v.json, n); err != nil {
			return err
		}
	}
	if r.bad {
		return ErrCorrupt
	}
	return nil
}

// readSection returns a section's bytes, decompressing into the arena.
func (d *Decoder) readSection(r *reader) []byte {
	mode := r.u8()
	n := int(r.uvarint())
	if r.bad || n < 0 {
		r.bad = true
		return nil
	}
	switch mode {
	case sectionStored:
		return r.bytes(n)
	case sectionLZ4:
		stored := r.uvarint()
		src := r.bytes(n)
		if r.bad || stored > uint64(n)*255+16 {
			r.bad = true
			return nil
		}
		d.reserve(int(stored))
		start := len(d.arena)
		dst := d.arena[start : start+int(stored)]
		got, err := lz4.UncompressBlock(src, dst)
		if err != nil || got != int(stored) {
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
		data := d.readSection(r)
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
		data := d.readSection(r)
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
	d.reserve(n*stride + 1)
	base := len(d.arena)
	d.arena = d.arena[:base+n*stride+1]
	text := d.arena[base : base+n*stride+1 : base+n*stride+1]
	text[0] = '"'
	for i := 0; i < n; i++ {
		row := text[1+i*stride : 1+i*stride+stride]
		copy(row, tmpl)
		row[width] = '"'
	}
	for c := 0; c < nchunks; c++ {
		digits := int(r.u8())
		if r.bad || digits != min(templateChunk, nd-c*templateChunk) {
			return ErrCorrupt
		}
		vals := d.readVec(r, n)
		if r.bad {
			return ErrCorrupt
		}
		pos := digitPos[c*templateChunk : c*templateChunk+digits]
		for i, v := range vals {
			if v < 0 {
				return ErrCorrupt
			}
			row := text[1+i*stride:]
			u := uint64(v)
			j := digits - 1
			for ; j >= 1; j -= 2 {
				q := u / 100
				r := u - q*100
				row[pos[j]] = digitPairs[2*r+1]
				row[pos[j-1]] = digitPairs[2*r]
				u = q
			}
			if j == 0 {
				row[pos[0]] = byte('0' + u%10)
				u /= 10
			}
			if u != 0 {
				return ErrCorrupt
			}
		}
	}
	s.data, s.stride = text, stride
	return nil
}

// readVarlen reads n values cut by lengths, with no separators.
func (d *Decoder) readVarlen(r *reader, s *Strings, n int) error {
	lens := d.readVec(r, n)
	data := d.readSection(r)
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
		if cap(d.kind) < nonNull {
			d.kind = make([]query.Cell, nonNull)
		}
		out = d.kind[:nonNull]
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
			err = d.jsonCells(&v.json, seg)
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
		s := v.scales[i]
		start := len(d.arena)
		d.arena = appendDecimal(d.arena, m, int(s))
		raw := d.arena[start:len(d.arena):len(d.arena)]
		out[i] = query.FloatSpellingCell(float64(m)/pow10[s], raw)
	}
}

// appendDecimal spells m/10^scale with exactly scale fraction digits.
func appendDecimal(dst []byte, m int64, scale int) []byte {
	u := uint64(m)
	if m < 0 {
		dst = append(dst, '-')
		u = -u
	}
	var buf [24]byte
	i := len(buf)
	for u != 0 || len(buf)-i <= scale {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	point := len(buf) - scale
	dst = append(dst, buf[i:point]...)
	dst = append(dst, '.')
	return append(dst, buf[point:]...)
}

func (d *Decoder) stringCells(s *Strings, out []query.Cell) {
	switch {
	case s.stride != 0:
		stride := s.stride
		for i := range out {
			start := i * stride
			out[i] = query.QuotedStringCell(s.data[start : start+stride+1 : start+stride+1])
		}
	case s.codes != nil:
		size := len(s.ends)
		if cap(d.dict) < size {
			d.dict = make([]query.Cell, size)
		}
		dict := d.dict[:size]
		quotedStringCells(s.data, s.ends, dict)
		for i, c := range s.codes {
			out[i] = dict[c]
		}
	default:
		quotedStringCells(s.data, s.ends, out)
	}
}

func quotedStringCells(data []byte, ends []int64, out []query.Cell) {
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

func (d *Decoder) jsonCells(s *Strings, out []query.Cell) error {
	start := 0
	for i, end := range s.ends {
		v := s.data[start:end:end]
		start = int(end)
		if d.JSON != nil {
			cell, err := d.JSON.Cell(v)
			if err != nil {
				return err
			}
			out[i] = cell
			continue
		}
		if v[0] != '{' && v[0] != '[' {
			return ErrCorrupt
		}
		out[i] = query.JSONValueCell(v)
	}
	return nil
}
