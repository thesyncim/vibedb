package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net/netip"

	"github.com/thesyncim/vibecodec/structural"
)

// StructuralKind identifies the lossless binary representation chosen for a
// string column.
type StructuralKind = structural.StructuralKind

const (
	StructuralRaw       = structural.StructuralRaw
	StructuralTimestamp = structural.StructuralTimestamp
	StructuralUUID      = structural.StructuralUUID
	StructuralIP        = structural.StructuralIP
	StructuralFSST      = structural.StructuralFSST
	StructuralALP       = structural.StructuralALP
	StructuralVRT1      = structural.StructuralVRT1
)

const (
	structuralMagic0  = 'V'
	structuralMagic1  = 'S'
	structuralVersion = 1
	structuralHdrLen  = 8

	structuralOffsetBlockRows = structural.OffsetBlockRows
	structuralMaxRows         = 1 << 24
)

var (
	ErrStructuralCorrupt       = structural.ErrStructuralCorrupt
	ErrStructuralRowOutOfRange = structural.ErrStructuralRowOutOfRange
	ErrStructuralWrongKind     = structural.ErrStructuralWrongKind
)

func mapStructuralErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, structural.ErrStructuralCorrupt):
		return ErrStructuralCorrupt
	case errors.Is(err, structural.ErrStructuralRowOutOfRange):
		return ErrStructuralRowOutOfRange
	case errors.Is(err, structural.ErrStructuralWrongKind):
		return ErrStructuralWrongKind
	default:
		return err
	}
}

func hasStructuralHeader(src []byte) bool {
	return len(src) >= structuralHdrLen &&
		src[0] == structuralMagic0 &&
		src[1] == structuralMagic1 &&
		src[2] == structuralVersion
}

// StructuralColumn wraps github.com/thesyncim/vibecodec/structural.StructuralColumn
// while exposing the lightweight metadata fields read directly by storeio's
// zero-alloc predicate pushdown and column_block_text.go fast paths.
type StructuralColumn struct {
	inner structural.StructuralColumn
	kind  StructuralKind
	rows  int
	raw   []byte

	// Timestamp metadata (read directly by compact_leaf_filter_predicate.go).
	tsBase     int64
	tsScale    int64
	tsWidth    uint8
	tsSep      byte
	tsFrac     uint8
	tsSuffix   []byte
	tsData     []byte
	tsMinDelta uint64
	tsMaxDelta uint64

	// UUID metadata.
	uuidData []byte

	// IP metadata.
	ipSize uint8
	ipData []byte

	// ALP exact JSON decimal metadata.
	alp ALPView

	// Raw / FSST metadata for rowLen size hints.
	rawOff  rawOffsetIndex
	rawData []byte
	fsst    fsstDecoder
}

func (c *StructuralColumn) Kind() StructuralKind { return c.kind }
func (c *StructuralColumn) Len() int             { return c.rows }

// StructuralScratch holds reusable scratch buffers for zero-alloc encoding and
// decoding backed by github.com/thesyncim/vibecodec/structural.
type StructuralScratch struct {
	inner structural.StructuralScratch
	fsst  fsstScratch
	alp   ALPScratch
	// Retained because compact_stream_codec.go and compact_primary_vrt1.go
	// reset or reuse these fields directly across probes.
	candBuf    []byte
	rawBuf     []byte
	tsValues   []int64
	uuidRaws   []byte
	uuidBits   []byte
	ipRaws     []byte
	decodeEnds []int
}

func EncodeStructuralStrings(dst []byte, rows [][]byte) ([]byte, StructuralKind) {
	return structural.EncodeStructuralStrings(dst, rows)
}

func EncodeStructuralStringsInto(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if scratch == nil {
		return structural.EncodeStructuralStringsInto(dst, rows, nil)
	}
	return structural.EncodeStructuralStringsInto(dst, rows, &scratch.inner)
}

func encodeStructuralBestInto(dst []byte, rows [][]byte, limit int, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if len(rows) == 0 || limit <= structuralHdrLen {
		return dst, StructuralRaw
	}
	enc, kind := EncodeStructuralStringsInto(dst[:0], rows, scratch)
	if kind == StructuralRaw || len(enc) >= limit {
		return dst, StructuralRaw
	}
	return enc, kind
}

func DecodeStructuralColumn(src []byte) (*StructuralColumn, error) {
	c := new(StructuralColumn)
	if err := DecodeStructuralColumnInto(c, src); err != nil {
		return nil, err
	}
	return c, nil
}

func DecodeStructuralColumnInto(dst *StructuralColumn, src []byte) error {
	return dst.open(src, true)
}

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
	if err := structural.DecodeStructuralColumnInto(&c.inner, src); err != nil {
		return mapStructuralErr(err)
	}
	c.kind = kind
	c.rows = int(rowCount)
	c.raw = src
	body := src[structuralHdrLen:]
	var err error
	switch kind {
	case StructuralRaw:
		c.rawOff, c.rawData, err = parseRawOffsets(body, c.rows)
	case StructuralTimestamp:
		err = c.parseTimestampMeta(body)
	case StructuralUUID:
		err = c.parseUUIDMeta(body)
	case StructuralIP:
		err = c.parseIPMeta(body)
	case StructuralFSST:
		err = c.parseFSSTMode(body, false)
	case StructuralALP:
		err = c.parseALP(body)
	case StructuralVRT1:
		// Decoded directly via c.inner.
	default:
		err = ErrStructuralCorrupt
	}
	if err != nil {
		c.resetMetadata()
		return err
	}
	_ = validate
	return nil
}

func (c *StructuralColumn) resetMetadata() {
	c.inner = structural.StructuralColumn{}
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
	c.uuidData = nil
	c.ipSize = 0
	c.ipData = nil
	c.fsst.symCnt = 0
	c.fsst.offsets = rawOffsetIndex{}
	c.fsst.data = nil
	c.alp = ALPView{}
}

func tryEncodeALP(dst []byte, rows [][]byte, sc *ALPScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return dst, false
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
	if err != nil || len(rest) != 0 || c.alp.Rows() != c.rows ||
		(c.alp.mode != ALPModeDecimalFOR && c.alp.mode != ALPModeDecimalDelta) {
		return ErrStructuralCorrupt
	}
	return nil
}

func (c *StructuralColumn) parseUUIDMeta(body []byte) error {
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
		body = body[bmBytes:]
	}
	if len(body) != c.rows*16 {
		return ErrStructuralCorrupt
	}
	c.uuidData = body
	return nil
}

func (c *StructuralColumn) parseIPMeta(body []byte) error {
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
			return int(c.alp.ExcLenAt(idx)), true
		}
		var buf [64]byte
		b, err := c.alp.DecodeALPDecimalStringInto(buf[:0], row)
		return len(b), err == nil
	case StructuralVRT1:
		var buf [256]byte
		b, err := c.inner.DecodeRow(buf[:0], row)
		return len(b), err == nil
	default:
		return 0, false
	}
}

func (c *StructuralColumn) DecodeRow(dst []byte, row int) ([]byte, error) {
	out, err := c.inner.DecodeRow(dst, row)
	return out, mapStructuralErr(err)
}

func (c *StructuralColumn) DecodeAll(dst []byte, out [][]byte) ([]byte, [][]byte, error) {
	b, rows, err := c.inner.DecodeAll(dst, out)
	return b, rows, mapStructuralErr(err)
}

func (c *StructuralColumn) DecodeAllInto(dst []byte, out [][]byte, scratch *StructuralScratch) ([]byte, [][]byte, error) {
	var stSc *structural.StructuralScratch
	if scratch != nil {
		stSc = &scratch.inner
	}
	b, rows, err := c.inner.DecodeAllInto(dst, out, stSc)
	return b, rows, mapStructuralErr(err)
}

func appendStructuralHeader(dst []byte, kind StructuralKind, rows int) []byte {
	dst = append(dst, structuralMagic0, structuralMagic1, structuralVersion, byte(kind))
	return binary.LittleEndian.AppendUint32(dst, uint32(rows))
}

// rawOffsetIndex encodes per-row byte lengths using 16-row uint32 checkpoints
// plus uniform 1-, 2-, or 4-byte row lengths.
type rawOffsetIndex struct {
	lenWidth uint8
	rows     int
	bases    []byte
	lens     []byte
}

func encodeRawOffsetsFromLens(dst []byte, lens []int) []byte {
	return structural.EncodeRawOffsetsFromLens(dst, lens)
}

func parseRawOffsets(src []byte, rows int) (rawOffsetIndex, []byte, error) {
	idx, rest, err := structural.ParseRawOffsets(src, rows)
	if err != nil {
		return rawOffsetIndex{}, nil, mapStructuralErr(err)
	}
	return rawOffsetIndex{
		lenWidth: idx.LenWidth(),
		rows:     idx.Rows(),
		bases:    idx.Bases(),
		lens:     idx.Lens(),
	}, rest, nil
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

func (idx rawOffsetIndex) rowLen(r int) int {
	switch idx.lenWidth {
	case 1:
		return int(idx.lens[r])
	case 2:
		return int(binary.LittleEndian.Uint16(idx.lens[r*2:]))
	case 4:
		return int(binary.LittleEndian.Uint32(idx.lens[r*4:]))
	default:
		return 0
	}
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
		rlen := uint64(idx.rowLen(i))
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

func tryEncodeTimestamps(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	if _, _, _, _, ok := parseTimestampStrict(rows[0]); !ok {
		return nil, false
	}
	enc, kind := EncodeStructuralStringsInto(dst, rows, scratch)
	if kind != StructuralTimestamp {
		return nil, false
	}
	return enc, true
}

func tryEncodeUUIDs(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	var tmp [16]byte
	if _, ok := parseUUIDStrict(tmp[:], rows[0]); !ok {
		return nil, false
	}
	enc, kind := EncodeStructuralStringsInto(dst, rows, scratch)
	if kind != StructuralUUID {
		return nil, false
	}
	return enc, true
}

func tryEncodeIPs(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	if _, ok := parseIPStrict(rows[0]); !ok {
		return nil, false
	}
	enc, kind := EncodeStructuralStringsInto(dst, rows, scratch)
	if kind != StructuralIP {
		return nil, false
	}
	return enc, true
}

const (
	hexLower = "0123456789abcdef"
	hexUpper = "0123456789ABCDEF"
)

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
			return false, false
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

func parseIPStrict(b []byte) (netip.Addr, bool) {
	if len(b) < 2 || len(b) > 39 {
		return netip.Addr{}, false
	}
	if len(b) <= 15 {
		if a4, ok := parseIPv4Strict(b); ok {
			return netip.AddrFrom4(a4), true
		}
	}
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
				return out, false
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
