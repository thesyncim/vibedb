package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"net/netip"
)

// StructuralKind identifies the lossless binary representation chosen for a
// string column.
type StructuralKind uint8

const (
	// StructuralRaw stores row bytes directly with 16-row block offsets.
	StructuralRaw StructuralKind = iota
	// StructuralTimestamp stores uniform-format RFC3339/ISO-8601 timestamps as
	// FOR-delta bit-packed integer units with exact textual format metadata.
	StructuralTimestamp
	// StructuralUUID stores canonical 36-byte UUIDs as 16 raw bytes plus case
	// metadata (1 byte uniform, or a 1-bit/row bitmap when rows vary in case).
	StructuralUUID
	// StructuralIP stores canonical IPv4 (4 B/row) or IPv6 (16 B/row) addresses.
	StructuralIP
	// StructuralFSST stores strings compressed with a per-column FSST symbol
	// table (1..8 byte symbols, code 255 escape) and O(1) random-access decode.
	StructuralFSST
	// StructuralALP stores unquoted exact JSON decimal spellings compressed
	// with ALP1 (dominant scale + FOR / FOR-delta mantissas + exact raw
	// exceptions).
	StructuralALP
	// StructuralVRT1 stores fixed-schema VRT1 binary tuple streams using
	// byte-plane transposition (const / linear-step / dict16 / RLE / raw)
	// over the shared fixed prefix and FSST/raw over variable-length tails.
	StructuralVRT1
)

func (k StructuralKind) String() string {
	switch k {
	case StructuralRaw:
		return "raw"
	case StructuralTimestamp:
		return "timestamp"
	case StructuralUUID:
		return "uuid"
	case StructuralIP:
		return "ip"
	case StructuralFSST:
		return "fsst"
	case StructuralALP:
		return "alp"
	case StructuralVRT1:
		return "vrt1"
	default:
		return "unknown"
	}
}

const (
	structuralMagic0  = 'V'
	structuralMagic1  = 'S'
	structuralVersion = 1
	structuralHdrLen  = 8 // magic(2) + version(1) + kind(1) + rows(4)

	structuralOffsetBlockRows = 16
	structuralMaxRows         = 1 << 24 // 16M rows/column safety bound
)

var (
	// ErrStructuralCorrupt is returned when a structural column fails validation.
	ErrStructuralCorrupt = errors.New("storeio: corrupt structural column")
	// ErrStructuralRowOutOfRange is returned for an invalid row index.
	ErrStructuralRowOutOfRange = errors.New("storeio: structural row out of range")
	// ErrStructuralWrongKind is returned when calling a typed op on the wrong kind.
	ErrStructuralWrongKind = errors.New("storeio: structural column kind mismatch")
)

// StructuralColumn provides fail-closed O(1) random-access decoding and typed
// timestamp scans over an encoded string column without allocating per row.
type StructuralColumn struct {
	kind StructuralKind
	rows int
	raw  []byte // full encoded buffer

	// Raw offsets metadata.
	rawOff  rawOffsetIndex
	rawData []byte

	// Timestamp metadata.
	tsBase     int64
	tsScale    int64 // nanos per stored unit: 1e9, 1e6, 1e3, or 1
	tsWidth    uint8
	tsSep      byte
	tsFrac     uint8
	tsSuffix   []byte
	tsData     []byte
	tsMinDelta uint64
	tsMaxDelta uint64

	// UUID metadata.
	uuidCaseMode uint8 // 0=all lower, 1=all upper, 2=bitmap
	uuidCaseBits []byte
	uuidData     []byte

	// IP metadata.
	ipSize uint8 // 4 or 16
	ipData []byte

	// FSST metadata.
	fsst fsstDecoder

	// ALP exact JSON decimal metadata.
	alp ALPView

	// VRT1 byte-transposed binary tuple metadata.
	vrt structuralVRT1Meta
}

// Kind returns the encoding kind.
func (c *StructuralColumn) Kind() StructuralKind { return c.kind }

// Len returns the number of rows in the column.
func (c *StructuralColumn) Len() int { return c.rows }

// StructuralScratch holds reusable scratch buffers so repeated calls to
// EncodeStructuralStringsInto and DecodeAllInto perform zero allocations.
type StructuralScratch struct {
	rawBuf     []byte
	candBuf    []byte
	tsValues   []int64
	uuidRaws   []byte
	uuidBits   []byte
	ipRaws     []byte
	decodeEnds []int
	fsst       fsstScratch
	alp        ALPScratch
}

// EncodeStructuralStrings encodes rows with the smallest lossless
// representation among Timestamp, UUID, IP, FSST, and Raw.
func EncodeStructuralStrings(dst []byte, rows [][]byte) ([]byte, StructuralKind) {
	var scratch StructuralScratch
	return EncodeStructuralStringsInto(dst, rows, &scratch)
}

// EncodeStructuralStringsInto encodes rows using reusable scratch buffers so
// warm calls perform zero heap allocations.
func EncodeStructuralStringsInto(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if scratch == nil {
		var local StructuralScratch
		scratch = &local
	}
	if len(rows) == 0 {
		return encodeRawStructural(dst, rows), StructuralRaw
	}
	scratch.rawBuf = encodeRawStructural(scratch.rawBuf[:0], rows)
	bestLen := len(scratch.rawBuf)
	bestKind := StructuralRaw
	start := len(dst)

	if enc, ok := tryEncodeTimestamps(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralTimestamp
		}
	}
	if enc, ok := tryEncodeUUIDs(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralUUID
		}
	}
	if enc, ok := tryEncodeIPs(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralIP
		}
	}
	if bestKind == StructuralRaw {
		if enc, ok := tryEncodeFSST(scratch.candBuf[:0], rows, &scratch.fsst); ok {
			scratch.candBuf = enc
			if len(enc) < bestLen {
				dst = append(dst[:start], enc...)
				bestLen = len(enc)
				bestKind = StructuralFSST
			}
		}
	}
	if bestKind == StructuralRaw {
		dst = append(dst[:start], scratch.rawBuf...)
	}
	return dst, bestKind
}

// encodeStructuralBestInto tries structural encodings (Timestamp, UUID, IP,
// FSST) without building the raw fallback buffer, accepting a candidate only
// when its encoded size is strictly smaller than limit.
func encodeStructuralBestInto(dst []byte, rows [][]byte, limit int, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if len(rows) == 0 || limit <= structuralHdrLen {
		return dst, StructuralRaw
	}
	start := len(dst)
	bestLen := limit
	bestKind := StructuralRaw
	if enc, ok := tryEncodeTimestamps(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralTimestamp
		}
	}
	if enc, ok := tryEncodeUUIDs(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralUUID
		}
	}
	if enc, ok := tryEncodeIPs(scratch.candBuf[:0], rows, scratch); ok {
		scratch.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:start], enc...)
			bestLen = len(enc)
			bestKind = StructuralIP
		}
	}
	if bestKind == StructuralRaw {
		if enc, ok := tryEncodeFSST(scratch.candBuf[:0], rows, &scratch.fsst); ok {
			scratch.candBuf = enc
			if len(enc) < bestLen {
				dst = append(dst[:start], enc...)
				bestKind = StructuralFSST
			}
		}
	}
	return dst, bestKind
}

// DecodeStructuralColumn parses and strictly validates src. Any truncation,
// unknown version/kind, overflow, or trailing bytes fails closed.
func DecodeStructuralColumn(src []byte) (*StructuralColumn, error) {
	c := new(StructuralColumn)
	if err := DecodeStructuralColumnInto(c, src); err != nil {
		return nil, err
	}
	return c, nil
}

// DecodeStructuralColumnInto parses and strictly validates src into the
// caller-owned dst without allocating on the heap. Any truncation, unknown
// version/kind, overflow, or trailing bytes fails closed and resets dst.
func DecodeStructuralColumnInto(dst *StructuralColumn, src []byte) error {
	return openStructuralColumnInto(dst, src, true)
}

// openStructuralColumnInto parses src into caller-owned dst without heap
// allocation. When validate is false (admitted data), it skips full-column
// walks such as FSST byte validation.
func openStructuralColumnInto(dst *StructuralColumn, src []byte, validate bool) error {
	if dst == nil {
		return ErrStructuralCorrupt
	}
	dst.resetMetadata()
	if len(src) < structuralHdrLen ||
		src[0] != structuralMagic0 || src[1] != structuralMagic1 ||
		src[2] != structuralVersion {
		return ErrStructuralCorrupt
	}
	kind := StructuralKind(src[3])
	rowCount := binary.LittleEndian.Uint32(src[4:8])
	if rowCount > structuralMaxRows {
		return ErrStructuralCorrupt
	}
	dst.kind = kind
	dst.rows = int(rowCount)
	dst.raw = src
	body := src[structuralHdrLen:]
	var err error
	switch kind {
	case StructuralRaw:
		err = dst.parseRaw(body)
	case StructuralTimestamp:
		err = dst.parseTimestamp(body)
	case StructuralUUID:
		err = dst.parseUUID(body)
	case StructuralIP:
		err = dst.parseIP(body)
	case StructuralFSST:
		err = dst.parseFSSTMode(body, validate)
	case StructuralALP:
		err = dst.parseALP(body)
	case StructuralVRT1:
		err = dst.parseVRT1(body, validate)
	default:
		err = ErrStructuralCorrupt
	}
	if err != nil {
		dst.resetMetadata()
		return err
	}
	return nil
}

// resetMetadata clears all header, metadata, and slice references without
// zeroing the 2.3 KiB FSST symbol arrays on non-FSST decodes. parseFSST
// overwrites active entries [0:symCnt] and clears the unused tail.
func (c *StructuralColumn) resetMetadata() {
	c.kind = 0
	c.rows = 0
	c.raw = nil
	c.rawOff = rawOffsetIndex{}
	c.rawData = nil
	c.tsBase = 0
	c.tsScale = 0
	c.tsWidth = 0
	c.tsSep = 0
	c.tsFrac = 0
	c.tsSuffix = nil
	c.tsData = nil
	c.tsMinDelta = 0
	c.tsMaxDelta = 0
	c.uuidCaseMode = 0
	c.uuidCaseBits = nil
	c.uuidData = nil
	c.ipSize = 0
	c.ipData = nil
	c.fsst.symCnt = 0
	c.fsst.offsets = rawOffsetIndex{}
	c.fsst.data = nil
	c.alp = ALPView{}
	c.vrt = structuralVRT1Meta{}
}

func tryEncodeALP(dst []byte, rows [][]byte, sc *ALPScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return dst, false
	}
	for _, r := range rows {
		if len(r) == 0 || len(r) > 0xFFFF || (r[0] != '-' && (r[0] < '0' || r[0] > '9')) {
			return dst, false
		}
	}
	start := len(dst)
	dst = appendStructuralHeader(dst, StructuralALP, len(rows))
	var mode ALPMode
	dst, mode = EncodeALPDecimalStringsInto(dst, rows, false, sc)
	if mode != ALPModeDecimalFOR && mode != ALPModeDecimalDelta {
		return dst[:start], false
	}
	return dst, true
}

func (c *StructuralColumn) parseALP(body []byte) error {
	rest, err := OpenALP(body, &c.alp)
	if err != nil || len(rest) != 0 || c.alp.rows != c.rows ||
		(c.alp.mode != ALPModeDecimalFOR && c.alp.mode != ALPModeDecimalDelta) {
		return ErrStructuralCorrupt
	}
	return nil
}

// rowLen returns the exact decoded byte length of row without allocating.
func (c *StructuralColumn) rowLen(row int) (int, bool) {
	if row < 0 || row >= c.rows {
		return 0, false
	}
	switch c.kind {
	case StructuralRaw:
		s, e, err := c.rawOff.rowSpan(row, len(c.rawData))
		return e - s, err == nil
	case StructuralTimestamp:
		n := 19 + len(c.tsSuffix)
		if c.tsFrac > 0 {
			n += 1 + int(c.tsFrac)
		}
		return n, true
	case StructuralUUID:
		return 36, true
	case StructuralIP:
		var buf [40]byte
		sz := int(c.ipSize)
		off := row * sz
		if sz == 4 {
			var b [4]byte
			copy(b[:], c.ipData[off:off+4])
			return len(netip.AddrFrom4(b).AppendTo(buf[:0])), true
		}
		var b [16]byte
		copy(b[:], c.ipData[off:off+16])
		return len(netip.AddrFrom16(b).AppendTo(buf[:0])), true
	case StructuralFSST:
		s, e, err := c.fsst.offsets.rowSpan(row, len(c.fsst.data))
		if err != nil {
			return 0, false
		}
		return c.fsst.decodedLen(c.fsst.data[s:e]), true
	case StructuralALP:
		if idx := c.alp.findExcIndex(uint32(row)); idx >= 0 {
			return int(binary.LittleEndian.Uint16(c.alp.excLens[idx*2:])), true
		}
		var buf [64]byte
		b, err := c.alp.DecodeALPDecimalStringInto(buf[:0], row)
		return len(b), err == nil
	case StructuralVRT1:
		return c.vrt1RowLen(row)
	default:
		return 0, false
	}
}

// DecodeRow appends row's exact original UTF-8 bytes to dst.
func (c *StructuralColumn) DecodeRow(dst []byte, row int) ([]byte, error) {
	if row < 0 || row >= c.rows {
		return dst, ErrStructuralRowOutOfRange
	}
	switch c.kind {
	case StructuralRaw:
		s, e, err := c.rawOff.rowSpan(row, len(c.rawData))
		if err != nil {
			return dst, err
		}
		return append(dst, c.rawData[s:e]...), nil
	case StructuralTimestamp:
		delta := unpackBitsAt(c.tsData, row, c.tsWidth)
		nanos := c.tsBase + int64(delta)*c.tsScale
		return formatTimestamp(dst, nanos, c.tsSep, c.tsFrac, c.tsSuffix), nil
	case StructuralUUID:
		off := row * 16
		upper := c.uuidCaseMode == 1 ||
			(c.uuidCaseMode == 2 && (c.uuidCaseBits[row>>3]>>(uint(row)&7))&1 != 0)
		return formatUUID(dst, c.uuidData[off:off+16], upper), nil
	case StructuralIP:
		sz := int(c.ipSize)
		off := row * sz
		if sz == 4 {
			var b [4]byte
			copy(b[:], c.ipData[off:off+4])
			return netip.AddrFrom4(b).AppendTo(dst), nil
		}
		var b [16]byte
		copy(b[:], c.ipData[off:off+16])
		return netip.AddrFrom16(b).AppendTo(dst), nil
	case StructuralFSST:
		s, e, err := c.fsst.offsets.rowSpan(row, len(c.fsst.data))
		if err != nil {
			return dst, err
		}
		return c.fsst.decode(dst, c.fsst.data[s:e]), nil
	case StructuralALP:
		return c.alp.DecodeALPDecimalStringInto(dst, row)
	case StructuralVRT1:
		return c.decodeVRT1Row(dst, row)
	default:
		return dst, ErrStructuralCorrupt
	}
}

// DecodeAll decodes every row into dst and returns slices referencing dst.
func (c *StructuralColumn) DecodeAll(dst []byte, out [][]byte) ([]byte, [][]byte, error) {
	var scratch StructuralScratch
	return c.DecodeAllInto(dst, out, &scratch)
}

// DecodeAllInto decodes every row into dst using scratch so warm calls perform
// zero heap allocations.
func (c *StructuralColumn) DecodeAllInto(dst []byte, out [][]byte, scratch *StructuralScratch) ([]byte, [][]byte, error) {
	if cap(out) < c.rows {
		out = make([][]byte, c.rows)
	} else {
		out = out[:c.rows]
	}
	var ends []int
	if scratch != nil {
		if cap(scratch.decodeEnds) < c.rows {
			scratch.decodeEnds = make([]int, c.rows)
		}
		ends = scratch.decodeEnds[:c.rows]
	} else {
		ends = make([]int, c.rows)
	}
	dst = dst[:0]
	if c.kind == StructuralFSST && cap(dst) == 0 && c.rows > 0 {
		total := 0
		valid := true
		for i := range c.rows {
			s, e, err := c.fsst.offsets.rowSpan(i, len(c.fsst.data))
			if err != nil {
				valid = false
				break
			}
			total += c.fsst.decodedLen(c.fsst.data[s:e])
		}
		if valid && total >= 0 {
			dst = make([]byte, 0, total+8)
		}
	}
	for i := range c.rows {
		var err error
		if dst, err = c.DecodeRow(dst, i); err != nil {
			return dst, nil, err
		}
		ends[i] = len(dst)
	}
	start := 0
	for i, end := range ends {
		out[i] = dst[start:end]
		start = end
	}
	return dst, out, nil
}

// TimestampNanos returns row's Unix timestamp in nanoseconds.
func (c *StructuralColumn) TimestampNanos(row int) (int64, error) {
	if c.kind != StructuralTimestamp {
		return 0, ErrStructuralWrongKind
	}
	if row < 0 || row >= c.rows {
		return 0, ErrStructuralRowOutOfRange
	}
	delta := unpackBitsAt(c.tsData, row, c.tsWidth)
	return c.tsBase + int64(delta)*c.tsScale, nil
}

// CountTimestampEqual counts rows whose Unix nanosecond value equals target
// without parsing any timestamp strings.
func (c *StructuralColumn) CountTimestampEqual(target int64) (int, error) {
	return c.CountTimestampRange(target, target, true, true)
}

// CountTimestampRange counts rows in the specified nanosecond interval without
// parsing any timestamp strings. Uses SIMD kernels for matching bit widths.
func (c *StructuralColumn) CountTimestampRange(lo, hi int64, loIncl, hiIncl bool) (int, error) {
	if c.kind != StructuralTimestamp {
		return 0, ErrStructuralWrongKind
	}
	if c.rows == 0 {
		return 0, nil
	}
	// Convert nanosecond bounds into unit deltas relative to c.tsBase.
	loUnit, hiUnit, ok := c.clampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
	if !ok {
		return 0, nil
	}
	if c.tsWidth == 0 {
		// Every row equals delta 0.
		if loUnit == 0 && hiUnit >= 0 {
			return c.rows, nil
		}
		return 0, nil
	}
	if loUnit == 0 && hiUnit >= c.tsMaxDelta {
		return c.rows, nil
	}
	switch c.tsWidth {
	case 7:
		if loUnit == hiUnit {
			return countCompactPacked7EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked7BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 8:
		if loUnit == hiUnit {
			return countCompactPacked8EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked8BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 10:
		if loUnit == hiUnit {
			return countCompactPacked10EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked10BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 16:
		if loUnit == hiUnit {
			return countCompactPacked16EqualImpl(c.tsData, c.rows, loUnit), nil
		}
		return countCompactPacked16BetweenImpl(c.tsData, c.rows, loUnit, hiUnit+1), nil
	case 32:
		return countStructuralRangeU32Impl(c.tsData, c.rows, uint32(loUnit), uint32(hiUnit)), nil
	}
	return countPackedRangeScalar(c.tsData, c.rows, c.tsWidth, loUnit, hiUnit), nil
}

func (c *StructuralColumn) clampTimestampUnitBounds(lo, hi int64, loIncl, hiIncl bool) (uint64, uint64, bool) {
	// Work in signed delta space relative to tsBase using floor/ceil division
	// so non-aligned nanosecond bounds are exact.
	scale := c.tsScale
	var loDelta int64
	if !loIncl {
		if lo == 1<<63-1 {
			return 0, 0, false
		}
		lo++
	}
	if lo <= c.tsBase {
		loDelta = 0
	} else {
		diff := lo - c.tsBase
		loDelta = (diff + scale - 1) / scale
	}

	if !hiIncl {
		if hi == -1<<63 {
			return 0, 0, false
		}
		hi--
	}
	if hi < c.tsBase {
		return 0, 0, false
	}
	hiDelta := (hi - c.tsBase) / scale
	if hiDelta < loDelta {
		return 0, 0, false
	}
	if uint64(loDelta) > c.tsMaxDelta {
		return 0, 0, false
	}
	hiU := uint64(hiDelta)
	if hiU > c.tsMaxDelta {
		hiU = c.tsMaxDelta
	}
	return uint64(loDelta), hiU, true
}

// --- Shared header & compact 16-row block-indexed offset table ---

func appendStructuralHeader(dst []byte, kind StructuralKind, rows int) []byte {
	dst = append(dst, structuralMagic0, structuralMagic1, structuralVersion, byte(kind))
	return binary.LittleEndian.AppendUint32(dst, uint32(rows))
}

// rawOffsetIndex encodes per-row byte lengths using 16-row uint32 checkpoints
// plus uniform 1-, 2-, or 4-byte row lengths (1.25 B/row for typical strings).
type rawOffsetIndex struct {
	lenWidth uint8 // 1, 2, or 4
	rows     int
	bases    []byte // ceil(rows/16) * 4 bytes
	lens     []byte // rows * lenWidth bytes
}

func encodeRawOffsetsFromLens(dst []byte, lens []int) []byte {
	maxLen := 0
	for _, l := range lens {
		if l > maxLen {
			maxLen = l
		}
	}
	lenWidth := uint8(1)
	if maxLen > 0xFFFF {
		lenWidth = 4
	} else if maxLen > 0xFF {
		lenWidth = 2
	}
	dst = append(dst, lenWidth)
	blocks := (len(lens) + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	pos := uint32(0)
	for b := range blocks {
		dst = binary.LittleEndian.AppendUint32(dst, pos)
		end := min(len(lens), (b+1)*structuralOffsetBlockRows)
		for i := b * structuralOffsetBlockRows; i < end; i++ {
			pos += uint32(lens[i])
		}
	}
	switch lenWidth {
	case 1:
		for _, l := range lens {
			dst = append(dst, byte(l))
		}
	case 2:
		for _, l := range lens {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(l))
		}
	case 4:
		for _, l := range lens {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(l))
		}
	}
	return dst
}

func encodeRawOffsets(dst []byte, rows [][]byte) []byte {
	maxLen := 0
	for _, r := range rows {
		if len(r) > maxLen {
			maxLen = len(r)
		}
	}
	lenWidth := uint8(1)
	if maxLen > 0xFFFF {
		lenWidth = 4
	} else if maxLen > 0xFF {
		lenWidth = 2
	}
	dst = append(dst, lenWidth)
	blocks := (len(rows) + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	pos := uint32(0)
	for b := range blocks {
		dst = binary.LittleEndian.AppendUint32(dst, pos)
		end := min(len(rows), (b+1)*structuralOffsetBlockRows)
		for i := b * structuralOffsetBlockRows; i < end; i++ {
			pos += uint32(len(rows[i]))
		}
	}
	switch lenWidth {
	case 1:
		for _, r := range rows {
			dst = append(dst, byte(len(r)))
		}
	case 2:
		for _, r := range rows {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(r)))
		}
	case 4:
		for _, r := range rows {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(r)))
		}
	}
	return dst
}

func parseRawOffsets(src []byte, rows int) (rawOffsetIndex, []byte, error) {
	if len(src) < 1 {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	lenWidth := src[0]
	if lenWidth != 1 && lenWidth != 2 && lenWidth != 4 {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	src = src[1:]
	blocks := (rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	basesBytes := blocks * 4
	lensBytes := rows * int(lenWidth)
	if len(src) < basesBytes+lensBytes {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	idx := rawOffsetIndex{
		lenWidth: lenWidth,
		rows:     rows,
		bases:    src[:basesBytes],
		lens:     src[basesBytes : basesBytes+lensBytes],
	}
	return idx, src[basesBytes+lensBytes:], nil
}

func (idx rawOffsetIndex) rowSpan(row, dataLen int) (int, int, error) {
	block := row / structuralOffsetBlockRows
	startInBlock := block * structuralOffsetBlockRows
	off := uint64(binary.LittleEndian.Uint32(idx.bases[block*4:]))
	var rlen uint64
	switch idx.lenWidth {
	case 1:
		for i := startInBlock; i < row; i++ {
			off += uint64(idx.lens[i])
		}
		rlen = uint64(idx.lens[row])
	case 2:
		for i := startInBlock; i < row; i++ {
			off += uint64(binary.LittleEndian.Uint16(idx.lens[i*2:]))
		}
		rlen = uint64(binary.LittleEndian.Uint16(idx.lens[row*2:]))
	case 4:
		for i := startInBlock; i < row; i++ {
			off += uint64(binary.LittleEndian.Uint32(idx.lens[i*4:]))
		}
		rlen = uint64(binary.LittleEndian.Uint32(idx.lens[row*4:]))
	default:
		return 0, 0, ErrStructuralCorrupt
	}
	if off+rlen > uint64(dataLen) || off+rlen < off {
		return 0, 0, ErrStructuralCorrupt
	}
	return int(off), int(off + rlen), nil
}

func (idx rawOffsetIndex) validate(dataLen int) error {
	total := uint64(0)
	for i := range idx.rows {
		if i%structuralOffsetBlockRows == 0 {
			want := uint64(binary.LittleEndian.Uint32(idx.bases[(i/structuralOffsetBlockRows)*4:]))
			if want != total {
				return ErrStructuralCorrupt
			}
		}
		var rlen uint64
		switch idx.lenWidth {
		case 1:
			rlen = uint64(idx.lens[i])
		case 2:
			rlen = uint64(binary.LittleEndian.Uint16(idx.lens[i*2:]))
		case 4:
			rlen = uint64(binary.LittleEndian.Uint32(idx.lens[i*4:]))
		}
		if rlen > uint64(dataLen)-total {
			return ErrStructuralCorrupt
		}
		total += rlen
	}
	if total != uint64(dataLen) {
		return ErrStructuralCorrupt
	}
	return nil
}

// --- Raw fallback ---

func encodeRawStructural(dst []byte, rows [][]byte) []byte {
	dst = appendStructuralHeader(dst, StructuralRaw, len(rows))
	dst = encodeRawOffsets(dst, rows)
	for _, r := range rows {
		dst = append(dst, r...)
	}
	return dst
}

func (c *StructuralColumn) parseRaw(body []byte) error {
	idx, data, err := parseRawOffsets(body, c.rows)
	if err != nil {
		return err
	}
	if err := idx.validate(len(data)); err != nil {
		return err
	}
	c.rawOff, c.rawData = idx, data
	return nil
}

// --- Timestamp encoder/decoder (FOR-delta bit-packed) ---

func tryEncodeTimestamps(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	nanos, sep, frac, suffix, ok := parseTimestampStrict(rows[0])
	if !ok {
		return nil, false
	}
	scale := timestampUnitScale(frac)
	if cap(scratch.tsValues) < len(rows) {
		scratch.tsValues = make([]int64, len(rows))
	}
	values := scratch.tsValues[:len(rows)]
	values[0] = nanos
	minV, maxV := nanos, nanos
	for i := 1; i < len(rows); i++ {
		n, s2, f2, suf2, ok := parseTimestampStrict(rows[i])
		if !ok || s2 != sep || f2 != frac || !bytes.Equal(suf2, suffix) {
			return nil, false
		}
		values[i] = n
		if n < minV {
			minV = n
		}
		if n > maxV {
			maxV = n
		}
	}
	spanUnits := uint64(maxV-minV) / uint64(scale)
	width := uint8(bits.Len64(spanUnits))
	// Prefer byte-aligned/SIMD widths when close? No: exact minimum bit width
	// minimizes disk space while width 7, 8, 10, 16, 32 still hit SIMD kernels.
	dst = appendStructuralHeader(dst, StructuralTimestamp, len(rows))
	dst = append(dst, sep, frac, uint8(len(suffix)), width)
	dst = append(dst, suffix...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
	dst = binary.LittleEndian.AppendUint64(dst, spanUnits)
	if width > 0 {
		dst = packTimestampDeltas(dst, values, minV, uint64(scale), width)
	}
	return dst, true
}

func (c *StructuralColumn) parseTimestamp(body []byte) error {
	if len(body) < 4 {
		return ErrStructuralCorrupt
	}
	sep, frac, sufLen, width := body[0], body[1], int(body[2]), body[3]
	if (sep != 'T' && sep != ' ') || frac > 9 || width > 64 {
		return ErrStructuralCorrupt
	}
	body = body[4:]
	if len(body) < sufLen+16 {
		return ErrStructuralCorrupt
	}
	suffix := body[:sufLen]
	if !validTimestampSuffix(suffix) {
		return ErrStructuralCorrupt
	}
	body = body[sufLen:]
	base := int64(binary.LittleEndian.Uint64(body[0:8]))
	maxDelta := binary.LittleEndian.Uint64(body[8:16])
	data := body[16:]
	needBytes := packedByteLen(c.rows, width)
	if len(data) != needBytes {
		return ErrStructuralCorrupt
	}
	if width == 0 && maxDelta != 0 {
		return ErrStructuralCorrupt
	}
	if width > 0 && bits.Len64(maxDelta) > int(width) {
		return ErrStructuralCorrupt
	}
	scale := timestampUnitScale(frac)
	if base < 0 || maxDelta > 0 && uint64(1<<63-1-base)/uint64(scale) < maxDelta {
		return ErrStructuralCorrupt
	}
	c.tsBase = base
	c.tsScale = scale
	c.tsWidth = width
	c.tsSep = sep
	c.tsFrac = frac
	c.tsSuffix = suffix
	c.tsData = data
	c.tsMaxDelta = maxDelta
	return nil
}

func timestampUnitScale(frac uint8) int64 {
	switch {
	case frac == 0:
		return 1_000_000_000
	case frac <= 3:
		return 1_000_000
	case frac <= 6:
		return 1_000
	default:
		return 1
	}
}

func validTimestampSuffix(s []byte) bool {
	if len(s) == 1 && (s[0] == 'Z' || s[0] == 'z') {
		return true
	}
	if len(s) == 6 && (s[0] == '+' || s[0] == '-') && s[3] == ':' {
		hh, ok1 := parse2Digits(s[1], s[2])
		mm, ok2 := parse2Digits(s[4], s[5])
		return ok1 && ok2 && hh <= 23 && mm <= 59
	}
	return false
}

// parseTimestampStrict parses canonical RFC3339/ISO-8601 timestamps in years
// 1970..2261 without heap allocation or time.Parse overhead.
func parseTimestampStrict(b []byte) (nanos int64, sep byte, frac uint8, suffix []byte, ok bool) {
	if len(b) < 20 {
		return 0, 0, 0, nil, false
	}
	if b[4] != '-' || b[7] != '-' || b[13] != ':' || b[16] != ':' {
		return 0, 0, 0, nil, false
	}
	sep = b[10]
	if sep != 'T' && sep != ' ' {
		return 0, 0, 0, nil, false
	}
	year, ok := parse4Digits(b[0], b[1], b[2], b[3])
	if !ok || year < 1970 || year > 2261 {
		return 0, 0, 0, nil, false
	}
	month, ok := parse2Digits(b[5], b[6])
	if !ok || month < 1 || month > 12 {
		return 0, 0, 0, nil, false
	}
	day, ok := parse2Digits(b[8], b[9])
	if !ok || day < 1 || day > daysInMonth(year, month) {
		return 0, 0, 0, nil, false
	}
	hour, ok := parse2Digits(b[11], b[12])
	if !ok || hour > 23 {
		return 0, 0, 0, nil, false
	}
	minute, ok := parse2Digits(b[14], b[15])
	if !ok || minute > 59 {
		return 0, 0, 0, nil, false
	}
	second, ok := parse2Digits(b[17], b[18])
	if !ok || second > 59 {
		return 0, 0, 0, nil, false
	}
	at := 19
	var fracNanos int64
	if b[at] == '.' {
		at++
		start := at
		mult := int64(100_000_000)
		for at < len(b) && b[at] >= '0' && b[at] <= '9' {
			if at-start >= 9 {
				return 0, 0, 0, nil, false
			}
			fracNanos += int64(b[at]-'0') * mult
			mult /= 10
			at++
		}
		if at == start {
			return 0, 0, 0, nil, false
		}
		frac = uint8(at - start)
	}
	suffix = b[at:]
	if !validTimestampSuffix(suffix) {
		return 0, 0, 0, nil, false
	}
	// Apply exact timezone offset to compute true UTC Unix nanoseconds.
	var offsetSec int64
	if len(suffix) == 6 {
		hh, _ := parse2Digits(suffix[1], suffix[2])
		mm, _ := parse2Digits(suffix[4], suffix[5])
		offsetSec = int64(hh*3600 + mm*60)
		if suffix[0] == '-' {
			offsetSec = -offsetSec
		}
	}
	days := daysFromCivil(year, month, day)
	secs := days*86400 + int64(hour*3600+minute*60+second) - offsetSec
	nanos = secs*1_000_000_000 + fracNanos
	// Keep round-trip strictly within year 1970..2261 even after offset shift.
	localDays := (secs + offsetSec) / 86400
	if localDays < 0 || secs < 0 {
		return 0, 0, 0, nil, false
	}
	return nanos, sep, frac, suffix, true
}

func formatTimestamp(dst []byte, nanos int64, sep byte, frac uint8, suffix []byte) []byte {
	var offsetSec int64
	if len(suffix) == 6 {
		hh, _ := parse2Digits(suffix[1], suffix[2])
		mm, _ := parse2Digits(suffix[4], suffix[5])
		offsetSec = int64(hh*3600 + mm*60)
		if suffix[0] == '-' {
			offsetSec = -offsetSec
		}
	}
	secs := nanos / 1_000_000_000
	fracNanos := nanos % 1_000_000_000
	if fracNanos < 0 {
		secs--
		fracNanos += 1_000_000_000
	}
	local := secs + offsetSec
	days := local / 86400
	tod := local % 86400
	if tod < 0 {
		days--
		tod += 86400
	}
	year, month, day := civilFromDays(days)
	hour := tod / 3600
	minute := (tod % 3600) / 60
	second := tod % 60

	var buf [36]byte
	put4Digits(buf[0:4], year)
	buf[4] = '-'
	put2Digits(buf[5:7], month)
	buf[7] = '-'
	put2Digits(buf[8:10], day)
	buf[10] = sep
	put2Digits(buf[11:13], int(hour))
	buf[13] = ':'
	put2Digits(buf[14:16], int(minute))
	buf[16] = ':'
	put2Digits(buf[17:19], int(second))
	n := 19
	if frac > 0 {
		buf[n] = '.'
		n++
		var fbuf [9]byte
		v := fracNanos
		for i := 8; i >= 0; i-- {
			fbuf[i] = byte('0' + v%10)
			v /= 10
		}
		n += copy(buf[n:], fbuf[:frac])
	}
	dst = append(dst, buf[:n]...)
	return append(dst, suffix...)
}

func parse2Digits(a, b byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

func parse4Digits(a, b, c, d byte) (int, bool) {
	hi, ok1 := parse2Digits(a, b)
	lo, ok2 := parse2Digits(c, d)
	return hi*100 + lo, ok1 && ok2
}

func put2Digits(dst []byte, v int) {
	dst[0] = byte('0' + v/10)
	dst[1] = byte('0' + v%10)
}

func put4Digits(dst []byte, v int) {
	put2Digits(dst[0:2], v/100)
	put2Digits(dst[2:4], v%100)
}

func isLeapYear(y int) bool {
	return (y%4 == 0 && y%100 != 0) || y%400 == 0
}

func daysInMonth(y, m int) int {
	switch m {
	case 2:
		if isLeapYear(y) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	default:
		return 31
	}
}

// Howard Hinnant's civil-from-days / days-from-civil (exact Gregorian).
func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	yoe := y - era*400
	mp := m
	if m > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era*146097 + doe - 719468)
}

func civilFromDays(z int64) (y, m, d int) {
	z += 719468
	era := z / 146097
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = int(yoe + era*400)
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// --- Bit-packing helpers (little-endian bitstream, exact minimum width) ---

func packedByteLen(rows int, width uint8) int {
	if width == 0 || rows == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(width) + 7) >> 3)
}

func packTimestampDeltas(dst []byte, values []int64, base int64, scale uint64, width uint8) []byte {
	need := packedByteLen(len(values), width)
	start := len(dst)
	if cap(dst)-start < need {
		nd := make([]byte, start+need)
		copy(nd, dst)
		dst = nd
	} else {
		dst = dst[:start+need]
		clear(dst[start:])
	}
	out := dst[start : start+need]
	if width == 8 {
		for i, v := range values {
			out[i] = byte(uint64(v-base) / scale)
		}
		return dst
	}
	if width == 16 {
		for i, v := range values {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(uint64(v-base)/scale))
		}
		return dst
	}
	if width == 32 {
		for i, v := range values {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(uint64(v-base)/scale))
		}
		return dst
	}
	if width == 64 {
		for i, v := range values {
			binary.LittleEndian.PutUint64(out[i*8:], uint64(v-base)/scale)
		}
		return dst
	}
	var bitPos uint64
	for _, v := range values {
		d := uint64(v-base) / scale
		byteIdx := bitPos >> 3
		shift := uint(bitPos & 7)
		val := d << shift
		for b := 0; b < 8 && int(byteIdx)+b < len(out); b++ {
			out[int(byteIdx)+b] |= byte(val >> (b * 8))
		}
		if shift > 0 && int(byteIdx)+8 < len(out) {
			out[int(byteIdx)+8] |= byte(d >> (64 - shift))
		}
		bitPos += uint64(width)
	}
	return dst
}

func unpackBitsAt(data []byte, row int, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	if width == 8 {
		return uint64(data[row])
	}
	if width == 16 {
		return uint64(binary.LittleEndian.Uint16(data[row*2:]))
	}
	if width == 32 {
		return uint64(binary.LittleEndian.Uint32(data[row*4:]))
	}
	if width == 64 {
		return binary.LittleEndian.Uint64(data[row*8:])
	}
	bitPos := uint64(row) * uint64(width)
	byteIdx := int(bitPos >> 3)
	shift := uint(bitPos & 7)
	var v uint64
	avail := min(8, len(data)-byteIdx)
	for b := range avail {
		v |= uint64(data[byteIdx+b]) << (b * 8)
	}
	v >>= shift
	if shift+uint(width) > 64 && byteIdx+8 < len(data) {
		v |= uint64(data[byteIdx+8]) << (64 - shift)
	}
	if width < 64 {
		v &= 1<<uint(width) - 1
	}
	return v
}

func countPackedRangeScalar(data []byte, rows int, width uint8, lo, hi uint64) int {
	span := hi - lo
	matched := 0
	for i := range rows {
		if unpackBitsAt(data, i, width)-lo <= span {
			matched++
		}
	}
	return matched
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	span := hi - lo
	matched := 0
	for i := range rows {
		v := binary.LittleEndian.Uint32(data[i*4:])
		if v-lo <= span {
			matched++
		}
	}
	return matched
}

// --- UUID encoder/decoder (16 B/row + uniform or 1-bit/row case metadata) ---

const (
	hexLower = "0123456789abcdef"
	hexUpper = "0123456789ABCDEF"
)

func tryEncodeUUIDs(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	rawLen := len(rows) * 16
	if cap(scratch.uuidRaws) < rawLen {
		scratch.uuidRaws = make([]byte, rawLen)
	}
	raws := scratch.uuidRaws[:rawLen]
	bmLen := (len(rows) + 7) / 8
	if cap(scratch.uuidBits) < bmLen {
		scratch.uuidBits = make([]byte, bmLen)
	}
	caseBits := scratch.uuidBits[:bmLen]
	clear(caseBits)
	hasLower, hasUpper := false, false
	for i, row := range rows {
		upper, ok := parseUUIDStrict(raws[i*16:i*16+16], row)
		if !ok {
			return nil, false
		}
		if upper {
			hasUpper = true
			caseBits[i>>3] |= 1 << (uint(i) & 7)
		} else {
			hasLower = true
		}
	}
	mode := uint8(0)
	switch {
	case hasLower && hasUpper:
		mode = 2
	case hasUpper:
		mode = 1
	}
	dst = appendStructuralHeader(dst, StructuralUUID, len(rows))
	dst = append(dst, mode)
	if mode == 2 {
		dst = append(dst, caseBits...)
	}
	return append(dst, raws...), true
}

func (c *StructuralColumn) parseUUID(body []byte) error {
	if len(body) < 1 {
		return ErrStructuralCorrupt
	}
	mode := body[0]
	body = body[1:]
	if mode > 2 {
		return ErrStructuralCorrupt
	}
	if mode == 2 {
		bmBytes := (c.rows + 7) / 8
		if len(body) < bmBytes {
			return ErrStructuralCorrupt
		}
		c.uuidCaseBits = body[:bmBytes]
		body = body[bmBytes:]
	}
	if len(body) != c.rows*16 {
		return ErrStructuralCorrupt
	}
	c.uuidCaseMode = mode
	c.uuidData = body
	return nil
}

func parseUUIDStrict(dst, src []byte) (upper bool, ok bool) {
	if len(src) != 36 || src[8] != '-' || src[13] != '-' || src[18] != '-' || src[23] != '-' {
		return false, false
	}
	sawLower, sawUpper := false, false
	di := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			i++
			continue
		}
		hi, l1, u1, ok1 := parseHexNibble(src[i])
		lo, l2, u2, ok2 := parseHexNibble(src[i+1])
		if !ok1 || !ok2 {
			return false, false
		}
		sawLower = sawLower || l1 || l2
		sawUpper = sawUpper || u1 || u2
		if sawLower && sawUpper {
			return false, false // mixed case within one UUID: fail closed
		}
		dst[di] = hi<<4 | lo
		di++
		i += 2
	}
	return sawUpper, true
}

func parseHexNibble(c byte) (val byte, isLower, isUpper, ok bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', false, false, true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true, false, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, false, true, true
	default:
		return 0, false, false, false
	}
}

func formatUUID(dst, src []byte, upper bool) []byte {
	digits := hexLower
	if upper {
		digits = hexUpper
	}
	var buf [36]byte
	si := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			buf[i] = '-'
			i++
			continue
		}
		b := src[si]
		si++
		buf[i] = digits[b>>4]
		buf[i+1] = digits[b&15]
		i += 2
	}
	return append(dst, buf[:]...)
}

// --- IPv4 / IPv6 encoder/decoder (4 or 16 B/row, exact round-trip) ---

func tryEncodeIPs(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	first, ok := parseIPStrict(rows[0])
	if !ok {
		return nil, false
	}
	wantV4 := first.Is4()
	sz := 16
	if wantV4 {
		sz = 4
	}
	rawLen := len(rows) * sz
	if cap(scratch.ipRaws) < rawLen {
		scratch.ipRaws = make([]byte, rawLen)
	}
	raws := scratch.ipRaws[:rawLen]
	copy(raws[0:sz], first.AsSlice())
	for i := 1; i < len(rows); i++ {
		addr, ok := parseIPStrict(rows[i])
		if !ok || addr.Is4() != wantV4 {
			return nil, false
		}
		copy(raws[i*sz:i*sz+sz], addr.AsSlice())
	}
	dst = appendStructuralHeader(dst, StructuralIP, len(rows))
	dst = append(dst, uint8(sz))
	return append(dst, raws...), true
}

func parseIPStrict(b []byte) (netip.Addr, bool) {
	if len(b) < 2 || len(b) > 39 {
		return netip.Addr{}, false
	}
	if len(b) <= 15 {
		if a4, ok := parseIPv4Strict(b); ok {
			return netip.AddrFrom4(a4), true
		}
	}
	// Reject strings that cannot be canonical IPv6 (e.g. timestamps, UUIDs)
	// before calling netip.ParseAddr so invalid inputs never allocate an error.
	colons := 0
	for _, c := range b {
		switch {
		case c == ':':
			colons++
		case (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || c == '.':
		default:
			return netip.Addr{}, false
		}
	}
	if colons < 2 {
		return netip.Addr{}, false
	}
	addr, err := netip.ParseAddr(string(b))
	if err != nil || addr.Zone() != "" || addr.Is4In6() {
		return netip.Addr{}, false
	}
	// Verify canonical byte-for-byte round-trip (rejects leading zeros,
	// non-RFC-5952 IPv6 compression/uppercase).
	var buf [40]byte
	if !bytes.Equal(addr.AppendTo(buf[:0]), b) {
		return netip.Addr{}, false
	}
	return addr, true
}

func parseIPv4Strict(b []byte) ([4]byte, bool) {
	var out [4]byte
	at := 0
	for part := range 4 {
		if at >= len(b) {
			return out, false
		}
		c := b[at]
		if c < '0' || c > '9' {
			return out, false
		}
		v := int(c - '0')
		at++
		if v == 0 {
			if at < len(b) && b[at] >= '0' && b[at] <= '9' {
				return out, false // leading zero
			}
		} else {
			for at < len(b) && b[at] >= '0' && b[at] <= '9' {
				v = v*10 + int(b[at]-'0')
				if v > 255 {
					return out, false
				}
				at++
			}
		}
		out[part] = byte(v)
		if part < 3 {
			if at >= len(b) || b[at] != '.' {
				return out, false
			}
			at++
		}
	}
	return out, at == len(b)
}

func (c *StructuralColumn) parseIP(body []byte) error {
	if len(body) < 1 {
		return ErrStructuralCorrupt
	}
	sz := body[0]
	if sz != 4 && sz != 16 {
		return ErrStructuralCorrupt
	}
	data := body[1:]
	if len(data) != c.rows*int(sz) {
		return ErrStructuralCorrupt
	}
	c.ipSize = sz
	c.ipData = data
	return nil
}
