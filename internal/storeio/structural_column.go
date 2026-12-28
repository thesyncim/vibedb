package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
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

// hasStructuralHeader checks the fixed prefix before callers read the kind
// and row count. Each kind validates its own body.
func hasStructuralHeader(src []byte) bool {
	return len(src) >= structuralHdrLen && src[0] == structuralMagic0 &&
		src[1] == structuralMagic1 && src[2] == structuralVersion
}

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
	encoded, kind := encodeStructuralBestInto(dst, rows, len(scratch.rawBuf), scratch)
	if kind == StructuralRaw {
		return append(dst, scratch.rawBuf...), StructuralRaw
	}
	return encoded, kind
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
	return dst.open(src, true)
}

// open parses src using the column's storage. Already admitted data can
// skip full-column walks such as FSST code validation.
func (c *StructuralColumn) open(src []byte, validate bool) error {
	if c == nil {
		return ErrStructuralCorrupt
	}
	c.resetMetadata()
	if !hasStructuralHeader(src) {
		return ErrStructuralCorrupt
	}
	kind := StructuralKind(src[3])
	rowCount := binary.LittleEndian.Uint32(src[4:8])
	if rowCount > structuralMaxRows {
		return ErrStructuralCorrupt
	}
	c.kind = kind
	c.rows = int(rowCount)
	c.raw = src
	body := src[structuralHdrLen:]
	var err error
	switch kind {
	case StructuralRaw:
		err = c.parseRaw(body)
	case StructuralTimestamp:
		err = c.parseTimestamp(body)
	case StructuralUUID:
		err = c.parseUUID(body)
	case StructuralIP:
		err = c.parseIP(body)
	case StructuralFSST:
		err = c.parseFSSTMode(body, validate)
	case StructuralALP:
		err = c.parseALP(body)
	case StructuralVRT1:
		err = c.parseVRT1(body, validate)
	default:
		err = ErrStructuralCorrupt
	}
	if err != nil {
		c.resetMetadata()
		return err
	}
	return nil
}

// resetMetadata clears all header, metadata, and slice references without
// zeroing the 2.3 KiB FSST symbol arrays on non-FSST decodes. parseFSSTMode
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
	if uint64(rows) > 1<<32-1 {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	blocks := (uint64(rows) + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	basesBytes := blocks * 4
	lensBytes := uint64(rows) * uint64(lenWidth)
	if basesBytes+lensBytes > uint64(len(src)) {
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
