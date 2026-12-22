// Package colwire is the cluster's columnar result batch format: the bytes a
// shard sends the gateway for SQL result rows and that exchange producers send
// their consumers.
//
// A batch is self-delimiting and carries no column names; a stream sends its
// schema once. Each column picks its encodings per batch from what it holds,
// so a column the SQL layer types as JSON still travels as packed integers
// when every value in the batch is an integer.
//
// Layout (integers little-endian, varints as encoding/binary):
//
//	batch   = u32 body length, u32 CRC-32C of body, body
//	body    = uvarint rows, uvarint columns, column*
//	column  = u8 shape, [null bitmap], [kind vector], value set per kind
//	shape   = bits 0-1 null mode (0 none, 1 bitmap, 2 all null),
//	          bits 2-7 mask of the value kinds present among non-null rows
//	bitmap  = ceil(rows/8) bytes, bit r set when row r is NULL
//	kinds   = vector over non-null rows, present only when the mask has two
//	          or more kinds
//
// Value sets, each over the rows of that kind in row order:
//
//	bool    = vector of 0/1
//	int     = vector of values
//	decimal = vector of scales, vector of mantissas: value mantissa/10^scale,
//	          spelled with exactly scale fraction digits
//	string  = u8 mode, then
//	          plain:    vector of lengths, section '"' s0 '"' s1 '"' ... '"'
//	          dict:     uvarint size, vector of entry lengths, entry section
//	                    laid out as plain, vector of codes
//	          template: u8 length, template bytes, u8 last digits that are part
//	                    of the text, u8 chunk count, then per chunk u8 digit
//	                    count and vector of chunk values, which are seconds
//	                    or days when the count has chunkIsTime (calendar.go)
//	          number:   u8 length, prefix bytes, u8 length, suffix bytes,
//	                    vector of the numbers between them
//	spelled = vector of lengths, section of JSON spellings (values the
//	          typed sets cannot hold exactly)
//	json    = node of shredded object/array values (see appendNode), or
//	          their text: u8 2, vector of lengths, section
//
//	vector  = u8 mode, then FOR (mode 0-64 is the width: varint base, packed offsets),
//	          delta (varint first, varint min step, u8 width, packed steps),
//	          or RLE (uvarint runs, plain vector of values, plain vector of
//	          run lengths minus one)
//	section = u8 mode, then the bytes (mode 0 stored), uvarint compressed
//	          length and an LZ4 block (1), or a symbol table and codes (2, see
//	          symbols.go); the uncompressed length follows from the vectors
//	          before it
//
// Plain strings keep one quote between neighbours, so every string's exact
// JSON spelling, quotes included, is a view of the received buffer. Template
// strings hold fixed-pattern values such as ISO timestamps: the bytes common
// to every value once, and the digit positions as integers.
package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"math/rand/v2"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/query"
)

// Value kinds; a kind's mask bit is 1<<kind.
const (
	kindBool = iota
	kindInt
	kindDecimal
	kindString
	kindSpelled
	kindJSON
	kindCount
)

const (
	nullNone   = 0
	nullBitmap = 1
	nullAll    = 2

	strPlain    = 0
	strDict     = 1
	strTemplate = 2
	strNumber   = 3

	sectionStored  = 0
	sectionLZ4     = 1
	sectionSymbols = 2

	// maxDecimalDigits keeps every decimal mantissa below 2^53, where
	// mantissa/10^scale is the correctly rounded float64 of its spelling.
	maxDecimalDigits = 16
	maxDecimalScale  = 22
	maxTemplateLen   = 255
	templateChunk    = 18
	chunkIsTime      = 0x80 // in a chunk's digit count
	lz4MinSection    = 256
)

// ErrCorrupt reports a batch that does not follow the format.
var ErrCorrupt = errors.New("colwire: malformed batch")

// Options selects optional encodings.
type Options struct {
	// LZ4 compresses a string, spelled, or JSON section of at least 256 bytes
	// when that saves an eighth of it. It trades encode time for bytes.
	LZ4 bool
	// Shred splits object and array values into nested columns where that is
	// smaller than their JSON text. It trades encode time, a parse per value,
	// for bytes and for reading paths as typed columns. Without it a batch
	// carries the text; a Decoder reads both.
	Shred bool
	// Stream keeps the keys and shapes of shredded values across batches, so a
	// batch carries only those its predecessors did not. One Decoder must
	// then read every batch of the encoder in order. Reset starts a stream.
	Stream bool
}

type colBuilder struct {
	nulls     []uint64
	nullCount int
	mask      uint8
	kinds     []uint8 // per non-null row, only once two kinds appear
	nonNull   int
	bools     []int64
	ints      []int64
	scales    []int64
	mantissas []int64
	strLens   []int64
	strData   []byte // '"' s0 '"' s1 '"' ...
	strMinLen int
	strMaxLen int
	strHeld   uint8   // how string values are held: strHeld*
	strRepeat bool    // the previous batch's strings were best as a dictionary
	strCodes  []int64 // dictionary codes or template digits when not plain
	dict      strDictionary
	tmpl      digitTemplate
	spellLens []int64
	spellData []byte

	strSymbols, spellSymbols symbolMemory
	node                     *jsonNode // object and array values
	text                     *jsonText // the same values as text, top level columns only
}

// note records one non-null value of kind k. The per-row kind vector exists
// only once a second kind appears.
func (b *colBuilder) note(k uint8) {
	if b.mask == 1<<k {
		b.nonNull++
		return
	}
	b.noteSlow(k)
}

func (b *colBuilder) noteSlow(k uint8) {
	if b.mask == 0 {
		b.mask = 1 << k
		b.nonNull = 1
		return
	}
	if bits.OnesCount8(b.mask) == 1 {
		single := uint8(bits.TrailingZeros8(b.mask))
		b.kinds = b.kinds[:0]
		for range b.nonNull {
			b.kinds = append(b.kinds, single)
		}
	}
	b.kinds = append(b.kinds, k)
	b.mask |= 1 << k
	b.nonNull++
}

func (b *colBuilder) reset() {
	if b.nullCount+b.nonNull == 0 && len(b.strData) == 1 {
		return // already empty
	}
	b.nonNull = 0
	b.nulls = b.nulls[:0]
	b.nullCount = 0
	b.mask = 0
	b.kinds = b.kinds[:0]
	b.bools = b.bools[:0]
	b.ints = b.ints[:0]
	b.scales = b.scales[:0]
	b.mantissas = b.mantissas[:0]
	b.strLens = b.strLens[:0]
	b.strData = append(b.strData[:0], '"')
	b.strMinLen = 1 << 30
	b.strMaxLen = 0
	b.strHeld = strHeldPlain
	b.strCodes = b.strCodes[:0]
	b.spellLens = b.spellLens[:0]
	b.spellData = b.spellData[:0]
	if b.node != nil {
		b.node.reset()
	}
	if b.text != nil {
		b.text.lens = b.text.lens[:0]
		b.text.data = b.text.data[:0]
	}
}

// Encoder accumulates rows column by column and appends them as one batch.
// It is reusable and allocates nothing once its buffers reach the batch size.
type Encoder struct {
	opts  Options
	cols  []colBuilder
	rows  int
	bound int

	spell       []byte
	runVals     []int64
	runLens     []int64
	fixedDigits int // of the last template built
	residuals   []int64
	tmpInts     []int64
	codes       []int64
	dictLens    []int64
	dictData    []byte
	dictOffs    []uint32
	table       []uint32
	chunks      [][]int64
	// Plans computed while sizing the string layouts, reused when writing.
	chunkPlans   []vecPlan
	chunkTimes   []bool // chunk is a calendar count
	dictLensPlan vecPlan
	codesPlan    vecPlan
	lz4          lz4.Compressor
	lz4Buf       []byte
	seed         uint64
	remap        []int64
	shredder     shredder
	marks        []nodeMark
	invested     int // catalog bytes the reader keeps from this column
	jsonBuf      []byte
	numbers      numberStrings
	symbols      *symbolCoder
	stream       uint64 // counts Resets
	symbolsFrom  int    // smallest section to train a symbol table for
	noSymbols    bool   // leave this batch's sections without symbols
}

// NewEncoder returns an encoder for batches of columns columns.
func NewEncoder(columns int, opts Options) *Encoder {
	e := &Encoder{opts: opts, seed: rand.Uint64() | 1, symbolsFrom: minSymbolSection}
	e.Reset(columns)
	return e
}

// Reset discards buffered rows and sets the column count.
func (e *Encoder) Reset(columns int) {
	if cap(e.cols) < columns {
		next := make([]colBuilder, columns)
		copy(next, e.cols[:cap(e.cols)])
		e.cols = next
	}
	e.cols = e.cols[:columns]
	e.stream++
	for i := range e.cols {
		e.cols[i].reset()
		if e.opts.Stream {
			e.cols[i].node, e.cols[i].text = nil, nil
		}
	}
	e.rows = 0
	e.bound = batchOverhead(columns)
}

func batchOverhead(columns int) int {
	return batchHeader + 2*binary.MaxVarintLen64 + columns*columnOverhead
}

// batchHeader is the u32 body length and the u32 CRC-32C of the body.
const batchHeader = 8

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// columnOverhead bounds one column's fixed bytes: shape, null bitmap
// remainder, and the headers of every vector and section it can carry.
const columnOverhead = 160

// Rows reports the buffered row count.
func (e *Encoder) Rows() int { return e.rows }

// Columns reports the column count.
func (e *Encoder) Columns() int { return len(e.cols) }

// Bound reports an upper bound on the bytes AppendBatch would append now.
func (e *Encoder) Bound() int { return e.bound + (e.rows*len(e.cols)+7)/8 }

// EndRow completes the current row. Every column must have received exactly
// one cell since the previous EndRow.
func (e *Encoder) EndRow() { e.rows++ }

// AppendNull adds a NULL to column col of the current row.
func (e *Encoder) AppendNull(col int) { e.addNull(&e.cols[col]) }

// AppendInt64 adds an integer to column col of the current row.
func (e *Encoder) AppendInt64(col int, v int64) { e.addInt64(&e.cols[col], v) }

// AppendBool adds a boolean to column col of the current row.
func (e *Encoder) AppendBool(col int, v bool) { e.addBool(&e.cols[col], v) }

func (e *Encoder) addNull(b *colBuilder) {
	row := b.nullCount + b.nonNull
	w := row >> 6
	for len(b.nulls) <= w {
		b.nulls = append(b.nulls, 0)
	}
	b.nulls[w] |= 1 << (uint(row) & 63)
	b.nullCount++
	e.bound++
}

func (e *Encoder) addInt64(b *colBuilder, v int64) {
	b.note(kindInt)
	b.ints = append(b.ints, v)
	e.bound += 10
}

func (e *Encoder) addBool(b *colBuilder, v bool) {
	b.note(kindBool)
	x := int64(0)
	if v {
		x = 1
	}
	b.bools = append(b.bools, x)
	e.bound += 2
}

func (e *Encoder) addDecimal(b *colBuilder, mantissa int64, scale int) {
	b.note(kindDecimal)
	b.scales = append(b.scales, int64(scale))
	b.mantissas = append(b.mantissas, mantissa)
	e.bound += 12
}

// AppendCell adds c to column col of the current row.
func (e *Encoder) AppendCell(col int, c query.Cell) {
	b := &e.cols[col]
	switch c.Kind() {
	case query.TypeNull:
		e.AppendNull(col)
	case query.TypeBool:
		v, _ := c.Bool()
		e.AppendBool(col, v)
	case query.TypeNumber:
		raw := c.Payload()
		if v, ok := c.Int64(); ok {
			if raw == nil || canonicalInt(raw, v) {
				e.AppendInt64(col, v)
				return
			}
			e.addSpelled(b, raw)
			return
		}
		if raw == nil {
			e.spell = c.AppendJSON(e.spell[:0])
			raw = e.spell
		}
		if m, scale, ok := parseDecimal(raw); ok {
			e.addDecimal(b, m, scale)
			return
		}
		e.addSpelled(b, raw)
	case query.TypeString:
		if raw, ok := c.CleanSpelling(); ok {
			e.addString(b, raw)
			return
		}
		raw := c.Payload()
		if raw == nil {
			e.spell = c.AppendJSON(e.spell[:0])
			raw = e.spell
		}
		n := len(raw)
		if n >= 2 && raw[0] == '"' && raw[n-1] == '"' && bytes.IndexByte(raw[1:n-1], '\\') < 0 {
			e.addString(b, raw)
			return
		}
		e.addSpelled(b, raw)
	default:
		raw := c.Payload()
		if len(raw) == 0 || (raw[0] != '{' && raw[0] != '[') {
			e.addSpelled(b, c.AppendJSON(e.spell[:0]))
			return
		}
		e.addJSON(b, raw)
	}
}

// AppendSpelling adds the value whose JSON spelling is raw to column col of
// the current row, for callers that hold stored JSON rather than cells.
func (e *Encoder) AppendSpelling(col int, raw []byte) { e.addSpelling(&e.cols[col], raw) }

func (e *Encoder) addSpelling(b *colBuilder, raw []byte) {
	switch raw[0] {
	case 'n':
		e.addNull(b)
	case 't', 'f':
		e.addBool(b, raw[0] == 't')
	case '"':
		if bytes.IndexByte(raw, '\\') < 0 {
			e.addString(b, raw)
		} else {
			e.addSpelled(b, raw)
		}
	case '{', '[':
		e.addJSON(b, raw)
	default:
		e.addNumber(b, raw)
	}
}

// addString adds a string whose spelling raw has no escape sequence.
func (e *Encoder) addString(b *colBuilder, raw []byte) {
	if b.strHeld != strHeldPlain {
		b.flattenStrings()
	}
	b.note(kindString)
	n := len(raw) - 2
	b.strLens = append(b.strLens, int64(n))
	b.strData = append(b.strData, raw[1:]...)
	b.strMinLen = min(b.strMinLen, n)
	b.strMaxLen = max(b.strMaxLen, n)
	e.bound += n + 6
}

func (e *Encoder) addSpelled(b *colBuilder, raw []byte) {
	b.note(kindSpelled)
	b.spellLens = append(b.spellLens, int64(len(raw)))
	b.spellData = append(b.spellData, raw...)
	e.bound += len(raw) + 6
}

// canonicalInt reports whether raw, the JSON integer spelling of v, is v's
// canonical decimal spelling. JSON integers admit no leading zeros or plus
// sign, so only the length can differ: "-0".
func canonicalInt(raw []byte, v int64) bool {
	u := uint64(v)
	n := 0
	if v < 0 {
		u = -u
		n = 1
	}
	return len(raw) == n+decimalDigits(u)
}

var pow10u64 = [...]uint64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
	1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19}

func decimalDigits(u uint64) int {
	if u < 10 {
		return 1
	}
	d := (bits.Len64(u|1)*1233)>>12 + 1
	if u < pow10u64[d-1] {
		d--
	}
	return d
}

// parseDecimal splits a JSON number spelled -?(0|[1-9]d*).d+ into a mantissa
// and scale when the value is exactly mantissa/10^scale and the spelling is
// the one formatDecimal rebuilds.
func parseDecimal(raw []byte) (int64, int, bool) {
	i := 0
	negative := false
	if len(raw) != 0 && raw[0] == '-' {
		negative = true
		i = 1
	}
	if i >= len(raw) || raw[i]-'0' > 9 || (raw[i] == '0' && i+1 < len(raw) && raw[i+1] != '.') {
		return 0, 0, false
	}
	var u uint64
	dot := -1
	if len(raw) <= maxDecimalDigits+1 {
		for ; i < len(raw); i++ {
			if d := raw[i] - '0'; d <= 9 {
				u = u*10 + uint64(d)
			} else if raw[i] == '.' && dot < 0 {
				dot = i
			} else {
				return 0, 0, false
			}
		}
	}
	digits := 0
	for ; i < len(raw); i++ {
		c := raw[i]
		if d := c - '0'; d <= 9 {
			if u != 0 || d != 0 {
				digits++
			}
			if digits > maxDecimalDigits {
				return 0, 0, false
			}
			u = u*10 + uint64(d)
			continue
		}
		if c != '.' || dot >= 0 {
			return 0, 0, false
		}
		dot = i
	}
	scale := len(raw) - dot - 1
	if dot < 0 || scale == 0 || scale > maxDecimalScale || u >= 1<<53 || (negative && u == 0) {
		return 0, 0, false
	}
	m := int64(u)
	if negative {
		m = -m
	}
	return m, scale, true
}

// AppendBatch appends the buffered rows as one batch and resets the encoder
// for the next batch of the same columns.
func (e *Encoder) AppendBatch(dst []byte) []byte {
	head := len(dst)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0)
	dst = binary.AppendUvarint(dst, uint64(e.rows))
	dst = binary.AppendUvarint(dst, uint64(len(e.cols)))
	for i := range e.cols {
		dst = e.appendColumn(dst, &e.cols[i], e.rows)
		e.cols[i].reset()
	}
	body := dst[head+batchHeader:]
	binary.LittleEndian.PutUint32(dst[head:], uint32(len(body)))
	binary.LittleEndian.PutUint32(dst[head+4:], crc32.Checksum(body, castagnoli))
	e.rows = 0
	e.bound = batchOverhead(len(e.cols))
	return dst
}

func (e *Encoder) appendColumn(dst []byte, b *colBuilder, rows int) []byte {
	nullMode := byte(nullNone)
	switch {
	case rows != 0 && b.nullCount == rows:
		return append(dst, nullAll)
	case b.nullCount != 0:
		nullMode = nullBitmap
	}
	dst = append(dst, nullMode|b.mask<<2)
	if nullMode == nullBitmap {
		for len(b.nulls) < (rows+63)/64 {
			b.nulls = append(b.nulls, 0)
		}
		n := (rows + 7) / 8
		for i := 0; i < n; i++ {
			dst = append(dst, byte(b.nulls[i>>3]>>(uint(i&7)*8)))
		}
	}
	if bits.OnesCount8(b.mask) > 1 {
		kinds := e.ints64(len(b.kinds))
		for i, k := range b.kinds {
			kinds[i] = int64(k)
		}
		dst = e.appendVec(dst, kinds)
	}
	if len(b.bools) != 0 {
		dst = e.appendVec(dst, b.bools)
	}
	if len(b.ints) != 0 {
		dst = e.appendVec(dst, b.ints)
	}
	if len(b.mantissas) != 0 {
		dst = e.appendVec(dst, b.scales)
		dst = e.appendVec(dst, b.mantissas)
	}
	if len(b.strCodes) != 0 {
		dst = e.appendHeldStrings(dst, b)
	} else if len(b.strLens) != 0 {
		dst = e.appendStrings(dst, b)
	}
	if len(b.spellLens) != 0 {
		dst = e.appendVec(dst, b.spellLens)
		dst = e.appendSection(dst, b.spellData, &b.spellSymbols)
	}
	if b.mask&(1<<kindJSON) != 0 {
		if b.text != nil {
			return e.appendJSON(dst, b)
		}
		return e.appendNode(dst, b.node)
	}
	return dst
}

func (e *Encoder) ints64(n int) []int64 {
	if cap(e.tmpInts) < n {
		e.tmpInts = make([]int64, n)
	}
	return e.tmpInts[:n]
}

func (e *Encoder) codesSymbols(data []byte) bool {
	return len(data) >= e.symbolsFrom && !e.noSymbols
}

// appendSection appends data as a section. m is the memory of the column data
// belongs to.
func (e *Encoder) appendSection(dst, data []byte, m *symbolMemory) []byte {
	at := len(dst)
	coded := false
	if e.codesSymbols(data) {
		dst, coded = e.appendSymbols(dst, data, m)
	}
	if e.opts.LZ4 && len(data) >= lz4MinSection {
		need := lz4.CompressBlockBound(len(data))
		if cap(e.lz4Buf) < need {
			e.lz4Buf = make([]byte, need)
		}
		limit := len(data) - len(data)/8
		if coded {
			limit = len(dst) - at - 1 - binary.MaxVarintLen64
		}
		n, err := e.lz4.CompressBlock(data, e.lz4Buf[:need])
		if err == nil && n > 0 && n <= limit {
			dst = append(dst[:at], sectionLZ4)
			dst = binary.AppendUvarint(dst, uint64(n))
			return append(dst, e.lz4Buf[:n]...)
		}
	}
	if coded {
		return dst
	}
	dst = append(dst, sectionStored)
	return append(dst, data...)
}

func storedSectionSize(n int) int { return 1 + n }

// appendStrings picks the smallest of the plain, dictionary, and template
// layouts for the column's strings.
func (e *Encoder) appendStrings(dst []byte, b *colBuilder) []byte {
	count := len(b.strLens)
	if count < 4 {
		// Too few to repeat or share a pattern.
		dst = append(dst, strPlain)
		dst = e.appendVec(dst, b.strLens)
		return e.appendSection(dst, b.strData, &b.strSymbols)
	}
	lensPlan := e.planVec(b.strLens)
	plain := 1 + lensPlan.size + storedSectionSize(len(b.strData))
	best, mode := plain, strPlain
	if b.strMinLen == b.strMaxLen && b.strMinLen != 0 && b.strMinLen <= maxTemplateLen && count >= 8 {
		if size, ok := e.buildTemplate(b); ok && size < best {
			best, mode = size, strTemplate
		}
	}
	if mode == strPlain && count >= 8 {
		if size, ok := e.buildNumbers(b); ok && size < best {
			best, mode = size, strNumber
		}
	}
	dictSize, dictOK := e.buildDict(b, best)
	if dictOK && dictSize < best {
		mode = strDict
	}
	b.strRepeat = mode == strDict
	switch mode {
	case strTemplate:
		return e.appendTemplate(dst, b)
	case strNumber:
		return e.appendNumbers(dst, b)
	case strDict:
		dst = append(dst, strDict)
		dst = binary.AppendUvarint(dst, uint64(len(e.dictLens)))
		dst = e.appendPlanned(dst, e.dictLens, &e.dictLensPlan)
		dst = e.appendSection(dst, e.dictData, &b.strSymbols)
		return e.appendPlanned(dst, e.codes[:count], &e.codesPlan)
	default:
		dst = append(dst, strPlain)
		dst = e.appendPlanned(dst, b.strLens, &lensPlan)
		return e.appendSection(dst, b.strData, &b.strSymbols)
	}
}

// appendHeldStrings writes strings that arrived as codes. A dictionary whose
// entries mostly appear once goes through the general size comparison.
func (e *Encoder) appendHeldStrings(dst []byte, b *colBuilder) []byte {
	if b.strHeld == strHeldDigits {
		t := &b.tmpl
		if t.fixed != 0 || t.scale != 1 {
			for i, v := range b.strCodes {
				b.strCodes[i] = v*t.scale + t.fixed
			}
		}
		dst = append(dst, strTemplate, byte(len(t.text)))
		dst = append(dst, t.text...)
		dst = append(dst, 0, 1, byte(t.digits))
		return e.appendVec(dst, b.strCodes)
	}
	if 4*len(b.dict.lens) > 3*len(b.strCodes) {
		b.strRepeat = false
		b.flattenStrings()
		return e.appendStrings(dst, b)
	}
	dst = append(dst, strDict)
	dst = binary.AppendUvarint(dst, uint64(len(b.dict.lens)))
	dst = e.appendVec(dst, b.dict.lens)
	dst = e.appendSection(dst, b.dict.data, &b.strSymbols)
	return e.appendVec(dst, b.strCodes)
}

// buildDict fills e.dictLens, e.dictData, and e.codes and reports the
// dictionary layout's size. It gives up once the dictionary cannot beat
// limit bytes or a sample shows the strings rarely repeat.
func (e *Encoder) buildDict(b *colBuilder, limit int) (int, bool) {
	count := len(b.strLens)
	slots := 1 << bits.Len(uint(count*2))
	if cap(e.table) < slots {
		e.table = make([]uint32, slots)
	}
	table := e.table[:slots]
	clear(table)
	mask := uint32(slots - 1)
	if cap(e.codes) < count {
		e.codes = make([]int64, count)
	}
	codes := e.codes[:count]
	e.dictLens = e.dictLens[:0]
	e.dictOffs = e.dictOffs[:0]
	e.dictData = append(e.dictData[:0], '"')
	data := b.strData
	sample := min(count, 128)
	dictBytes := 0
	pos := 1
	for i, l := range b.strLens {
		s := data[pos : pos+int(l)]
		pos += int(l) + 1
		h := uint32(hashBytes(s, e.seed))
		slot := h & mask
		for {
			idx := table[slot]
			if idx == 0 {
				id := len(e.dictLens)
				table[slot] = uint32(id + 1)
				e.dictOffs = append(e.dictOffs, uint32(len(e.dictData)))
				e.dictLens = append(e.dictLens, l)
				e.dictData = append(e.dictData, s...)
				e.dictData = append(e.dictData, '"')
				dictBytes += int(l) + 1
				codes[i] = int64(id)
				break
			}
			id := int(idx - 1)
			off := e.dictOffs[id]
			if int(e.dictLens[id]) == len(s) && bytes.Equal(e.dictData[off:off+uint32(len(s))], s) {
				codes[i] = int64(id)
				break
			}
			slot = (slot + 1) & mask
		}
		distinct := len(e.dictLens)
		if i+1 == sample && distinct*4 > sample*3 {
			return 0, false
		}
		// Entry bytes alone already lose: codes cost at least one bit each.
		if dictBytes+(i+1)/8 >= limit {
			return 0, false
		}
	}
	e.dictLensPlan = e.planVec(e.dictLens)
	e.codesPlan = e.planVec(codes)
	size := 1 + uvarintLen(uint64(len(e.dictLens))) + e.dictLensPlan.size +
		storedSectionSize(len(e.dictData)) + e.codesPlan.size
	return size, true
}

// buildTemplate checks that every string shares one byte pattern apart from
// digit positions, fills e.chunks with the digits as integers, and reports
// the template layout's size.
func (e *Encoder) buildTemplate(b *colBuilder) (int, bool) {
	count := len(b.strLens)
	width := b.strMinLen
	data := b.strData
	tmpl := data[1 : 1+width]
	var digitPos [maxTemplateLen]uint8
	nd := 0
	for p := 0; p < width; p++ {
		if tmpl[p]-'0' <= 9 {
			digitPos[nd] = uint8(p)
			nd++
		}
	}
	if nd == 0 {
		return 0, false
	}
	stride := width + 1
	if !matchTemplate(data[1:], tmpl, stride, count) {
		return 0, false
	}
	// Digits at the end that never change, such as a time zone, stay text.
	digits := nd
	for nd > 1 && sameByte(data[1+int(digitPos[nd-1]):], stride, count) {
		nd--
	}
	e.fixedDigits = digits - nd
	nchunks := (nd + templateChunk - 1) / templateChunk
	for len(e.chunks) < nchunks {
		e.chunks = append(e.chunks, nil)
		e.chunkPlans = append(e.chunkPlans, vecPlan{})
		e.chunkTimes = append(e.chunkTimes, false)
	}
	for c := 0; c < nchunks; c++ {
		if cap(e.chunks[c]) < count {
			e.chunks[c] = make([]int64, count)
		}
		e.chunks[c] = e.chunks[c][:count]
		// Adjacent digits are read two at a time.
		digs := digitPos[c*templateChunk : min(nd, (c+1)*templateChunk)]
		var steps [templateChunk]digitStep
		n := 0
		for j := 0; j < len(digs); j++ {
			steps[n] = digitStep{at: int(digs[j])}
			if j+1 < len(digs) && digs[j+1] == digs[j]+1 {
				steps[n].pair = true
				j++
			}
			n++
		}
		for i := range e.chunks[c] {
			s := data[1+i*stride:][:width]
			v := int64(0)
			for _, step := range steps[:n] {
				if step.pair {
					v = v*100 + int64(s[step.at])*10 + int64(s[step.at+1]) - '0'*11
				} else {
					v = v*10 + int64(s[step.at]) - '0'
				}
			}
			e.chunks[c][i] = v
		}
	}
	size := 4 + width
	for c := 0; c < nchunks; c++ {
		digits := min(templateChunk, nd-c*templateChunk)
		e.chunkTimes[c] = c == 0 && linearize(e.chunks[c], digits)
		e.chunkPlans[c] = e.planVec(e.chunks[c])
		size += 1 + e.chunkPlans[c].size
	}
	return size, true
}

type digitStep struct {
	at   int
	pair bool
}

// matchTemplate reports whether each of count strings, stride bytes apart in
// data, equals tmpl everywhere but at tmpl's digits, where it has digits too.
func matchTemplate(data, tmpl []byte, stride, count int) bool {
	width := len(tmpl)
	if width < 8 {
		for i := range count {
			s := data[i*stride:][:width]
			for p, c := range tmpl {
				if c-'0' <= 9 && s[p]-'0' > 9 || c-'0' > 9 && s[p] != c {
					return false
				}
			}
		}
		return true
	}
	// Eight bytes at a time, the last word overlapping its predecessor.
	type word struct {
		at                      int
		text, literals, numbers uint64
	}
	var words [(maxTemplateLen + 7) / 8]word
	n := 0
	for at := 0; at < width; at += 8 {
		w := &words[n]
		n++
		w.at = min(at, width-8)
		w.text = binary.LittleEndian.Uint64(tmpl[w.at:])
		for p := range 8 {
			if tmpl[w.at+p]-'0' <= 9 {
				w.numbers |= 0x80 << (8 * p)
			} else {
				w.literals |= 0xFF << (8 * p)
			}
		}
	}
	for i := range count {
		s := data[i*stride:][:width]
		bad := uint64(0)
		for j := range words[:n] {
			w := &words[j]
			x := binary.LittleEndian.Uint64(s[w.at:])
			d := x ^ 0x3030303030303030
			// A digit leaves d's byte below 10, so adding 0x76 cannot reach 0x80.
			bad |= (x^w.text)&w.literals | (d&0x7F7F7F7F7F7F7F7F+0x7676767676767676|d)&w.numbers
		}
		if bad != 0 {
			return false
		}
	}
	return true
}

func (e *Encoder) appendTemplate(dst []byte, b *colBuilder) []byte {
	width := b.strMinLen
	nd := 0
	tmpl := b.strData[1 : 1+width]
	for _, c := range tmpl {
		if c-'0' <= 9 {
			nd++
		}
	}
	nd -= e.fixedDigits
	nchunks := (nd + templateChunk - 1) / templateChunk
	dst = append(dst, strTemplate, byte(width))
	dst = append(dst, tmpl...)
	dst = append(dst, byte(e.fixedDigits), byte(nchunks))
	for c := 0; c < nchunks; c++ {
		digits := min(templateChunk, nd-c*templateChunk)
		if e.chunkTimes[c] {
			digits |= chunkIsTime
		}
		dst = append(dst, byte(digits))
		dst = e.appendPlanned(dst, e.chunks[c], &e.chunkPlans[c])
	}
	return dst
}

// hashBytes is a seeded multiply-xor hash for dictionary probing; equal
// strings are confirmed by comparison, so it trades quality for speed. The
// per-encoder seed keeps crafted values from forcing long probe chains.
func hashBytes(s []byte, seed uint64) uint64 {
	const m = 0x9E3779B97F4A7C15
	n := len(s)
	h := seed ^ uint64(n)*m
	switch {
	case n > 16:
		for i := 0; i+8 < n; i += 8 {
			h = (h ^ binary.LittleEndian.Uint64(s[i:])) * m
			h ^= h >> 29
		}
		h = (h ^ binary.LittleEndian.Uint64(s[n-8:])) * m
	case n >= 8:
		h = (h ^ binary.LittleEndian.Uint64(s)) * m
		h = (h ^ h>>29 ^ binary.LittleEndian.Uint64(s[n-8:])) * m
	case n >= 4:
		h = (h ^ uint64(binary.LittleEndian.Uint32(s))<<32 ^ uint64(binary.LittleEndian.Uint32(s[n-4:]))) * m
	case n > 0:
		h = (h ^ uint64(s[0]) ^ uint64(s[n/2])<<8 ^ uint64(s[n-1])<<16) * m
	}
	h ^= h >> 32
	h *= m
	return h ^ h>>29
}

// sameByte reports whether count bytes stride apart are all data[0].
func sameByte(data []byte, stride, count int) bool {
	for i := range count {
		if data[i*stride] != data[0] {
			return false
		}
	}
	return true
}
