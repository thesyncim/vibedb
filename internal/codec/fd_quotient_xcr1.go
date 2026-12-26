package codec

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// XCR1 is a lossless, columnar Functional-Dependency Quotient + Conditional
// rANS codec.
//
// Frame layout (dual Castagnoli CRC32C, fail-closed):
//
//	[0..3]                 magic "XCR1"
//	[4]                    version = 1
//	[5]                    flags = 0 (non-zero rejected)
//	[6..9]                 rows (uint32 LE)
//	[10..11]               colCount (uint16 LE)
//	[12..15]               bodyLen (uint32 LE)
//	[16..19]               headerCRC = crc32c([0..16])
//	[20..20+bodyLen)       body (per-column encoded blocks)
//	[20+bodyLen..+4)       bodyCRC = crc32c([20..20+bodyLen])
//
// Each column independently races Raw, direct VRA1 rANS, FOR (int64),
// Dictionary (bytes/int64), Categorical FD Quotient (parent -> modal_Y[x] +
// sparse exception bitmap + exception codes), and Conditional Numeric Near-FD
// Residual (parent -> modal_Y[x] + VRA1 ZigZag residuals) under a strict MDL
// byte-size gate. Incompressible columns fall back directly to Raw (~1.00x).
const (
	XCR1Magic   = "XCR1"
	XCR1Version = uint8(1)

	xcrHeaderLen  = 20
	xcrTrailerLen = 4
	xcrMinFrame   = xcrHeaderLen + xcrTrailerLen

	xcrNoParent     uint16 = 0xFFFF
	xcrMaxDictCard         = 4096
	xcrMaxCols             = 1024
	xcrMaxFDParents        = 6
)

// XCR1Kind identifies the logical column element type.
type XCR1Kind uint8

const (
	// XCR1Bytes stores variable- or fixed-length byte slices.
	XCR1Bytes XCR1Kind = 1
	// XCR1Int64 stores signed 64-bit integers.
	XCR1Int64 XCR1Kind = 2
)

// XCR1Mode identifies the winning encoding strategy for one column.
type XCR1Mode uint8

const (
	// XCR1ModeRaw stores values verbatim (with fixed-length fast path for bytes).
	XCR1ModeRaw XCR1Mode = 0
	// XCR1ModeRANS stores values compressed directly with VRA1 8-way rANS.
	XCR1ModeRANS XCR1Mode = 1
	// XCR1ModeFOR stores int64 values as base + packed/VRA1 unsigned deltas.
	XCR1ModeFOR XCR1Mode = 2
	// XCR1ModeDict stores values via a compact dictionary + 1/2/4-byte codes.
	XCR1ModeDict XCR1Mode = 3
	// XCR1ModeFDCat stores exact/near-exact FD values as parent -> modal_Y[x] +
	// optional exception bitmap and exception codes.
	XCR1ModeFDCat XCR1Mode = 4
	// XCR1ModeFDIntResidual stores int64 near-FD values as parent -> modal_Y[x] +
	// VRA1-compressed ZigZag residuals.
	XCR1ModeFDIntResidual XCR1Mode = 5
)

const (
	xcrFlagHasNulls uint8 = 1 << 0
	xcrRawFixedLen  uint8 = 1 << 0
	xcrStreamRANS   uint8 = 1 << 0
	xcrFDHasExc     uint8 = 1 << 0
	xcrFDExcBMRANS  uint8 = 1 << 1
	xcrFDExcVRA1    uint8 = 1 << 2
	xcrFDModalRANS  uint8 = 1 << 3
)

var (
	// ErrXCR1Corrupt indicates a malformed, truncated, out-of-bounds, or
	// CRC-mismatched XCR1 frame.
	ErrXCR1Corrupt = errors.New("codec: corrupt XCR1 frame")
	// ErrXCR1Input indicates invalid encoder input dimensions or column specs.
	ErrXCR1Input = errors.New("codec: invalid XCR1 input")

	xcrCRCTable = crc32c.Table
)

// XCR1Column describes one column in an XCR1 batch.
// Nulls, when non-empty, is an LSB-first 1-bit null bitmap of length (rows+7)/8
// where bit 1 indicates SQL NULL.
type XCR1Column struct {
	Kind  XCR1Kind
	Bytes [][]byte
	Ints  []int64
	Nulls []byte
}

// XCR1Decoded holds caller-owned reusable output buffers populated by
// DecodeXCR1Into with zero heap allocations once warmed.
type XCR1Decoded struct {
	Rows       int
	Cols       int
	Kinds      []XCR1Kind
	Modes      []XCR1Mode
	Parents    []uint16
	BytesData  [][][]byte
	ByteArena  []byte
	IntsData   [][]int64
	NullsData  [][]byte
	HasNulls   []bool
	arenaStart []int
}

// XCR1ColumnMeta summarizes the decoded metadata for a single column.
type XCR1ColumnMeta struct {
	Kind       XCR1Kind
	Mode       XCR1Mode
	Parent     uint16
	HasNulls   bool
	NullsOff   int
	NullsLen   int
	PayloadOff int
	PayloadLen int
}

// openInt64Map is a pointer-free flat open-addressed int64 -> uint32 map.
type openInt64Map struct {
	keys []int64
	vals []uint32
	used []byte
	len  int
}

func (m *openInt64Map) reset(hint int) {
	if hint < 16 {
		hint = 16
	}
	want := 1 << bits.Len(uint(hint*2-1))
	if want < 16 {
		want = 16
	}
	if len(m.keys) >= want {
		clear(m.used)
		m.len = 0
		return
	}
	if cap(m.keys) < want {
		m.keys = make([]int64, want)
		m.vals = make([]uint32, want)
		m.used = make([]byte, want)
	} else {
		m.keys = m.keys[:want]
		m.vals = m.vals[:want]
		m.used = m.used[:want]
		clear(m.used)
	}
	m.len = 0
}

func mixU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (m *openInt64Map) getOrInsert(k int64, next uint32) (uint32, bool) {
	if (m.len+1)*4 >= len(m.keys)*3 {
		m.grow()
	}
	mask := uint64(len(m.keys) - 1)
	slot := mixU64(uint64(k)) & mask
	for {
		if m.used[slot] == 0 {
			m.used[slot] = 1
			m.keys[slot] = k
			m.vals[slot] = next
			m.len++
			return next, true
		}
		if m.keys[slot] == k {
			return m.vals[slot], false
		}
		slot = (slot + 1) & mask
	}
}

func (m *openInt64Map) grow() {
	oldK, oldV, oldU := m.keys, m.vals, m.used
	newLen := len(oldK) * 2
	m.keys = make([]int64, newLen)
	m.vals = make([]uint32, newLen)
	m.used = make([]byte, newLen)
	mask := uint64(newLen - 1)
	for i := range oldU {
		if oldU[i] == 0 {
			continue
		}
		slot := mixU64(uint64(oldK[i])) & mask
		for m.used[slot] != 0 {
			slot = (slot + 1) & mask
		}
		m.used[slot] = 1
		m.keys[slot] = oldK[i]
		m.vals[slot] = oldV[i]
	}
}

// openPairMap counts (parentCode, childCode) pairs without Go maps.
type openPairMap struct {
	keys   []uint64
	counts []uint32
	used   []byte
	len    int
}

func (m *openPairMap) reset(hint int) {
	if hint < 32 {
		hint = 32
	}
	want := 1 << bits.Len(uint(hint*2-1))
	if len(m.keys) >= want {
		clear(m.used)
		m.len = 0
		return
	}
	if cap(m.keys) < want {
		m.keys = make([]uint64, want)
		m.counts = make([]uint32, want)
		m.used = make([]byte, want)
	} else {
		m.keys = m.keys[:want]
		m.counts = m.counts[:want]
		m.used = m.used[:want]
		clear(m.used)
	}
	m.len = 0
}

func (m *openPairMap) inc(p, c uint32) uint32 {
	if (m.len+1)*4 >= len(m.keys)*3 {
		m.grow()
	}
	k := (uint64(p) << 32) | uint64(c)
	mask := uint64(len(m.keys) - 1)
	slot := mixU64(k) & mask
	for {
		if m.used[slot] == 0 {
			m.used[slot] = 1
			m.keys[slot] = k
			m.counts[slot] = 1
			m.len++
			return 1
		}
		if m.keys[slot] == k {
			m.counts[slot]++
			return m.counts[slot]
		}
		slot = (slot + 1) & mask
	}
}

func (m *openPairMap) grow() {
	oldK, oldC, oldU := m.keys, m.counts, m.used
	newLen := len(oldK) * 2
	m.keys = make([]uint64, newLen)
	m.counts = make([]uint32, newLen)
	m.used = make([]byte, newLen)
	mask := uint64(newLen - 1)
	for i := range oldU {
		if oldU[i] == 0 {
			continue
		}
		slot := mixU64(oldK[i]) & mask
		for m.used[slot] != 0 {
			slot = (slot + 1) & mask
		}
		m.used[slot] = 1
		m.keys[slot] = oldK[i]
		m.counts[slot] = oldC[i]
	}
}

// XCR1Scratch holds caller-owned reusable state for zero-alloc encoding,
// decoding, and point reads. One XCR1Scratch serves one goroutine at a time.
type XCR1Scratch struct {
	rans storeio.RANSScratch

	byteDict bytemap.Table[uint32]
	intDict  openInt64Map
	dictSlab bytemap.OrderedSlab
	intVals  []int64
	pairMap  openPairMap

	// Per-column state retained across calls for FD discovery.
	colDictOK []bool
	colCards  []uint32
	colCodes  [][]uint32
	colNulls  [][]byte

	// Encoding scratch buffers.
	rawBuf      []byte
	trialBuf    []byte
	bestBuf     []byte
	dictBuf     []byte
	codeBuf     []byte
	nullBuf     []byte
	excBM       []byte
	excBMBuf    []byte
	excCodeBuf  []byte
	excRawBuf   []byte
	modalBuf    []byte
	modalRawBuf []byte
	resBuf      []byte
	modalCodes  []uint32
	modalCounts []uint32
	modalInts   []int64

	// Decode / point-read scratch buffers.
	metas   []XCR1ColumnMeta
	decTmp  []byte
	decTmp2 []byte
	decTmp3 []byte
	ptDict  []uint32
	ptModal []uint32
	ptIntD  []int64
	ptIntM  []int64
	ptNull  []byte
	ptCodes [][]uint32
	ptDec   XCR1Decoded
}

func (sc *XCR1Scratch) ensureCols(ncols int) {
	if cap(sc.colDictOK) < ncols {
		sc.colDictOK = make([]bool, ncols)
		sc.colCards = make([]uint32, ncols)
		sc.colCodes = make([][]uint32, ncols)
		sc.colNulls = make([][]byte, ncols)
		sc.ptCodes = make([][]uint32, ncols)
	} else {
		sc.colDictOK = sc.colDictOK[:ncols]
		sc.colCards = sc.colCards[:ncols]
		sc.colCodes = sc.colCodes[:ncols]
		sc.colNulls = sc.colNulls[:ncols]
		sc.ptCodes = sc.ptCodes[:ncols]
	}
	for i := range ncols {
		sc.colDictOK[i] = false
		sc.colCards[i] = 0
		sc.colCodes[i] = sc.colCodes[i][:0]
		sc.colNulls[i] = nil
	}
}

func ensureU32Slice(s []uint32, n int) []uint32 {
	if cap(s) < n {
		return make([]uint32, n)
	}
	return s[:n]
}

func ensureI64Slice(s []int64, n int) []int64 {
	if cap(s) < n {
		return make([]int64, n)
	}
	return s[:n]
}

func ensureByteSlice(s []byte, n int) []byte {
	if cap(s) < n {
		return make([]byte, n)
	}
	return s[:n]
}

func codeWidthBytes(card uint32) int {
	if card <= 256 {
		return 1
	}
	if card <= 65536 {
		return 2
	}
	return 4
}

func packU32Width(dst []byte, vals []uint32, wb int) []byte {
	n := len(vals)
	out := ensureByteSlice(dst[:0], n*wb)
	switch wb {
	case 1:
		for i, v := range vals {
			out[i] = byte(v)
		}
	case 2:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
	default:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
	}
	return out
}

func unpackU32Width(dst []uint32, src []byte, n, wb int, maxVal uint32) ([]uint32, error) {
	if wb != 1 && wb != 2 && wb != 4 {
		return dst, ErrXCR1Corrupt
	}
	if uint64(n)*uint64(wb) != uint64(len(src)) {
		return dst, ErrXCR1Corrupt
	}
	out := ensureU32Slice(dst, n)
	switch wb {
	case 1:
		for i := range n {
			v := uint32(src[i])
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	case 2:
		for i := range n {
			v := uint32(binary.LittleEndian.Uint16(src[i*2:]))
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	default:
		for i := range n {
			v := binary.LittleEndian.Uint32(src[i*4:])
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	}
	return out, nil
}

func isNullAt(nulls []byte, row int) bool {
	return len(nulls) > 0 && (nulls[row>>3]&(1<<uint(row&7))) != 0
}

func zigzagEncode64(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

// EncodeXCR1Into encodes cols (all sharing the same row count) into an XCR1
// frame appended to dst[:0]. When sc is non-nil and warmed, encoding performs
// zero heap allocations.
func EncodeXCR1Into(dst []byte, cols []XCR1Column, sc *XCR1Scratch) ([]byte, error) {
	if len(cols) == 0 || len(cols) > xcrMaxCols {
		return dst, ErrXCR1Input
	}
	rows := colRowCount(cols[0])
	if rows < 0 || uint64(rows) > math.MaxUint32 {
		return dst, ErrXCR1Input
	}
	nullBytes := (rows + 7) >> 3
	for i := range cols {
		c := &cols[i]
		if c.Kind != XCR1Bytes && c.Kind != XCR1Int64 {
			return dst, ErrXCR1Input
		}
		if colRowCount(*c) != rows {
			return dst, ErrXCR1Input
		}
		if len(c.Nulls) != 0 && len(c.Nulls) != nullBytes {
			return dst, ErrXCR1Input
		}
	}
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	sc.ensureCols(len(cols))

	out := ensureByteSlice(dst[:0], xcrHeaderLen)
	out = out[:xcrHeaderLen]
	bodyStart := len(out)

	for ci := range cols {
		var err error
		out, err = encodeOneXCR1Col(out, ci, rows, &cols[ci], sc)
		if err != nil {
			return dst, err
		}
	}

	bodyLen := len(out) - bodyStart
	if uint64(bodyLen) > math.MaxUint32 {
		return dst, ErrXCR1Input
	}

	copy(out[0:4], XCR1Magic)
	out[4] = XCR1Version
	out[5] = 0
	binary.LittleEndian.PutUint32(out[6:10], uint32(rows))
	binary.LittleEndian.PutUint16(out[10:12], uint16(len(cols)))
	binary.LittleEndian.PutUint32(out[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(out[16:20], crc32.Checksum(out[0:16], xcrCRCTable))

	bodyCRC := crc32.Checksum(out[bodyStart:], xcrCRCTable)
	out = binary.LittleEndian.AppendUint32(out, bodyCRC)
	return out, nil
}

func colRowCount(c XCR1Column) int {
	if c.Kind == XCR1Bytes {
		return len(c.Bytes)
	}
	return len(c.Ints)
}

func encodeOneXCR1Col(out []byte, ci, rows int, col *XCR1Column, sc *XCR1Scratch) ([]byte, error) {
	hasNulls := hasAnyNull(col.Nulls)
	flags := uint8(0)
	var nullsEnc []byte
	if hasNulls {
		flags |= xcrFlagHasNulls
		sc.nullBuf = sc.nullBuf[:0]
		var err error
		sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], col.Nulls, &sc.rans)
		if err == nil && len(sc.trialBuf) < len(col.Nulls) {
			sc.nullBuf = append(sc.nullBuf, sc.trialBuf...)
		} else {
			sc.nullBuf = append(sc.nullBuf, col.Nulls...)
		}
		nullsEnc = sc.nullBuf
		sc.colNulls[ci] = col.Nulls
	}

	var bestMode XCR1Mode
	bestParent := xcrNoParent
	sc.bestBuf = sc.bestBuf[:0]

	if col.Kind == XCR1Bytes {
		bestMode, bestParent = encodeBestXCR1Bytes(ci, rows, col.Bytes, col.Nulls, sc)
	} else {
		bestMode, bestParent = encodeBestXCR1Int64(ci, rows, col.Ints, col.Nulls, sc)
	}

	// Column header:
	//   [0]      kind (1B)
	//   [1]      mode (1B)
	//   [2]      flags (1B)
	//   [3..4]   parentCol (uint16 LE)
	//   [5..8]   payloadLen (uint32 LE)
	//   if hasNulls: [u32 nullsEncLen][nullsEnc]
	//   [payload]
	out = append(out, byte(col.Kind), byte(bestMode), flags)
	out = binary.LittleEndian.AppendUint16(out, bestParent)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(sc.bestBuf)))
	if hasNulls {
		out = binary.LittleEndian.AppendUint32(out, uint32(len(nullsEnc)))
		out = append(out, nullsEnc...)
	}
	out = append(out, sc.bestBuf...)
	return out, nil
}

func hasAnyNull(nulls []byte) bool {
	for _, b := range nulls {
		if b != 0 {
			return true
		}
	}
	return false
}

func replaceBest(bestMode *XCR1Mode, bestParent *uint16, bestBuf *[]byte, mode XCR1Mode, parent uint16, cand []byte) {
	if len(*bestBuf) == 0 || len(cand) < len(*bestBuf) {
		*bestMode = mode
		*bestParent = parent
		*bestBuf = append((*bestBuf)[:0], cand...)
	}
}

func encodeBestXCR1Bytes(ci, rows int, vals [][]byte, nulls []byte, sc *XCR1Scratch) (XCR1Mode, uint16) {
	// 1. Build Raw candidate (with fixed-length fast path -> ~1.00x on SHA256).
	allSameLen := true
	firstLen := 0
	if rows > 0 {
		firstLen = len(vals[0])
	}
	rawDataBytes := 0
	for i := range rows {
		if len(vals[i]) != firstLen {
			allSameLen = false
		}
		rawDataBytes += len(vals[i])
	}
	sc.rawBuf = sc.rawBuf[:0]
	if allSameLen {
		sc.rawBuf = append(sc.rawBuf, xcrRawFixedLen)
		sc.rawBuf = binary.LittleEndian.AppendUint32(sc.rawBuf, uint32(firstLen))
		for i := range rows {
			sc.rawBuf = append(sc.rawBuf, vals[i]...)
		}
	} else {
		sc.rawBuf = append(sc.rawBuf, 0)
		for i := range rows {
			sc.rawBuf = binary.LittleEndian.AppendUint32(sc.rawBuf, uint32(len(vals[i])))
		}
		for i := range rows {
			sc.rawBuf = append(sc.rawBuf, vals[i]...)
		}
	}
	bestMode := XCR1ModeRaw
	bestParent := xcrNoParent
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2. Direct VRA1 over raw payload.
	if comp, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans); err == nil {
		sc.trialBuf = comp
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeRANS, xcrNoParent, sc.trialBuf)
	}

	// 3. Dictionary build via pointer-free bytemap.Table[uint32].
	if rows > 0 && buildBytesDict(ci, rows, vals, nulls, sc) {
		card := sc.colCards[ci]
		codes := sc.colCodes[ci]

		// Encode dictionary entries.
		sc.dictBuf = sc.dictBuf[:0]
		sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, card)
		sc.modalRawBuf = sc.modalRawBuf[:0]
		for d := range int(card) {
			b := sc.dictSlab.Get(d)
			sc.modalRawBuf = binary.LittleEndian.AppendUint32(sc.modalRawBuf, uint32(len(b)))
			sc.modalRawBuf = append(sc.modalRawBuf, b...)
		}
		if dc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.modalRawBuf, &sc.rans); err == nil && len(dc) < len(sc.modalRawBuf) {
			sc.trialBuf = dc
			sc.dictBuf = append(sc.dictBuf, xcrStreamRANS)
			sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, uint32(len(dc)))
			sc.dictBuf = append(sc.dictBuf, dc...)
		} else {
			sc.dictBuf = append(sc.dictBuf, 0)
			sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, uint32(len(sc.modalRawBuf)))
			sc.dictBuf = append(sc.dictBuf, sc.modalRawBuf...)
		}

		// Encode flat dict codes (raw vs VRA1).
		wb := codeWidthBytes(card)
		sc.codeBuf = packU32Width(sc.codeBuf, codes, wb)
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = append(sc.resBuf, sc.dictBuf...)
		if cc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.codeBuf, &sc.rans); err == nil && len(cc) < len(sc.codeBuf) {
			sc.trialBuf = cc
			sc.resBuf = append(sc.resBuf, xcrStreamRANS, byte(wb))
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(cc)))
			sc.resBuf = append(sc.resBuf, cc...)
		} else {
			sc.resBuf = append(sc.resBuf, 0, byte(wb))
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.codeBuf)))
			sc.resBuf = append(sc.resBuf, sc.codeBuf...)
		}
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeDict, xcrNoParent, sc.resBuf)

		// 4. Categorical FD Quotient against earlier dictionary-coded parents.
		tryBestFDCat(ci, rows, card, codes, nulls, &bestMode, &bestParent, sc)
	}
	if bestMode != XCR1ModeDict && bestMode != XCR1ModeFDCat {
		sc.colDictOK[ci] = false
	}
	return bestMode, bestParent
}

func buildBytesDict(ci, rows int, vals [][]byte, nulls []byte, sc *XCR1Scratch) bool {
	sc.byteDict.Reset()
	sc.dictSlab.Reset()
	codes := ensureU32Slice(sc.colCodes[ci], rows)
	hasNulls := len(nulls) > 0
	for i := range rows {
		if hasNulls && isNullAt(nulls, i) {
			codes[i] = 0
			continue
		}
		b := vals[i]
		nextID := uint32(sc.dictSlab.Len())
		if nextID < xcrMaxDictCard {
			id, inserted := sc.byteDict.GetOrPut(b, nextID)
			if inserted {
				sc.dictSlab.Append(b)
			}
			codes[i] = id
			continue
		}
		if id, ok := sc.byteDict.Get(b); ok {
			codes[i] = id
			continue
		}
		sc.colCodes[ci] = codes[:0]
		sc.colDictOK[ci] = false
		return false
	}
	if sc.dictSlab.Len() == 0 {
		sc.dictSlab.Append(nil)
	}
	sc.colCodes[ci] = codes
	sc.colCards[ci] = uint32(sc.dictSlab.Len())
	sc.colDictOK[ci] = true
	return true
}

func encodeBestXCR1Int64(ci, rows int, vals []int64, nulls []byte, sc *XCR1Scratch) (XCR1Mode, uint16) {
	// 1. Raw int64 LE.
	sc.rawBuf = ensureByteSlice(sc.rawBuf[:0], rows*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(sc.rawBuf[i*8:], uint64(v))
	}
	bestMode := XCR1ModeRaw
	bestParent := xcrNoParent
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2. Direct VRA1.
	if comp, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans); err == nil {
		sc.trialBuf = comp
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeRANS, xcrNoParent, sc.trialBuf)
	}

	// 3. FOR (min-base + 0/1/2/4/8 byte width, raw vs VRA1).
	var forMinV, forMaxV int64
	if rows > 0 {
		minV, maxV := vals[0], vals[0]
		for _, v := range vals[1:] {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		forMinV, forMaxV = minV, maxV
		span := uint64(maxV) - uint64(minV)
		wb := uintWidthBytes(span)
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = binary.LittleEndian.AppendUint64(sc.resBuf, uint64(minV))
		sc.resBuf = append(sc.resBuf, byte(wb))
		if wb > 0 {
			sc.codeBuf = ensureByteSlice(sc.codeBuf[:0], rows*wb)
			putUintDeltas(sc.codeBuf, vals, minV, wb)
			if len(sc.codeBuf) > 32 {
				if cc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.codeBuf, &sc.rans); err == nil && len(cc) < len(sc.codeBuf) {
					sc.trialBuf = cc
					sc.resBuf = append(sc.resBuf, xcrStreamRANS)
					sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(cc)))
					sc.resBuf = append(sc.resBuf, cc...)
				} else {
					sc.resBuf = append(sc.resBuf, 0)
					sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.codeBuf)))
					sc.resBuf = append(sc.resBuf, sc.codeBuf...)
				}
			} else {
				sc.resBuf = append(sc.resBuf, 0)
				sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.codeBuf)))
				sc.resBuf = append(sc.resBuf, sc.codeBuf...)
			}
		}
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeFOR, xcrNoParent, sc.resBuf)
	}

	// 4. Dictionary + FD Quotient (categorical) when NDV <= xcrMaxDictCard.
	if rows > 0 && buildInt64Dict(ci, rows, vals, nulls, sc) {
		card := sc.colCards[ci]
		codes := sc.colCodes[ci]

		sc.dictBuf = sc.dictBuf[:0]
		sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, card)
		sc.modalRawBuf = ensureByteSlice(sc.modalRawBuf[:0], int(card)*8)
		for d := range int(card) {
			binary.LittleEndian.PutUint64(sc.modalRawBuf[d*8:], uint64(sc.intVals[d]))
		}
		if dc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.modalRawBuf, &sc.rans); err == nil && len(dc) < len(sc.modalRawBuf) {
			sc.trialBuf = dc
			sc.dictBuf = append(sc.dictBuf, xcrStreamRANS)
			sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, uint32(len(dc)))
			sc.dictBuf = append(sc.dictBuf, dc...)
		} else {
			sc.dictBuf = append(sc.dictBuf, 0)
			sc.dictBuf = binary.LittleEndian.AppendUint32(sc.dictBuf, uint32(len(sc.modalRawBuf)))
			sc.dictBuf = append(sc.dictBuf, sc.modalRawBuf...)
		}

		wb := codeWidthBytes(card)
		sc.codeBuf = packU32Width(sc.codeBuf, codes, wb)
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = append(sc.resBuf, sc.dictBuf...)
		if cc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.codeBuf, &sc.rans); err == nil && len(cc) < len(sc.codeBuf) {
			sc.trialBuf = cc
			sc.resBuf = append(sc.resBuf, xcrStreamRANS, byte(wb))
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(cc)))
			sc.resBuf = append(sc.resBuf, cc...)
		} else {
			sc.resBuf = append(sc.resBuf, 0, byte(wb))
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.codeBuf)))
			sc.resBuf = append(sc.resBuf, sc.codeBuf...)
		}
		replaceBest(&bestMode, &bestParent, &sc.bestBuf, XCR1ModeDict, xcrNoParent, sc.resBuf)

		// Categorical FD Quotient (e.g. endpoint -> status_code, city -> tz_offset).
		tryBestFDCat(ci, rows, card, codes, nulls, &bestMode, &bestParent, sc)
	}

	// 5. Numeric Near-FD Residual: Y - modal_Y[X] + VRA1(ZigZag).
	// Runs independently of child dictionary cardinality using Boyer-Moore
	// majority voting per parent code so noisy numeric FDs (>4096 distinct
	// values, e.g. sku -> modal_price +/- jitter) still compress directly.
	if rows > 0 {
		tryBestFDIntResidual(ci, rows, vals, nulls, &bestMode, &bestParent, sc)
	}
	// Publish parent codes only when the winning mode reconstructs them on decode.
	switch bestMode {
	case XCR1ModeDict, XCR1ModeFDCat:
		// colCodes/colCards already populated by buildInt64Dict.
	case XCR1ModeFOR:
		if rows > 0 {
			if span := uint64(forMaxV) - uint64(forMinV); span < xcrMaxDictCard {
				codes := ensureU32Slice(sc.colCodes[ci], rows)
				for i, v := range vals {
					codes[i] = uint32(uint64(v) - uint64(forMinV))
				}
				sc.colCodes[ci] = codes
				sc.colCards[ci] = uint32(span + 1)
				sc.colDictOK[ci] = true
			} else {
				sc.colDictOK[ci] = false
			}
		} else {
			sc.colDictOK[ci] = false
		}
	default:
		sc.colDictOK[ci] = false
	}
	return bestMode, bestParent
}

func uintWidthBytes(span uint64) int {
	switch {
	case span == 0:
		return 0
	case span <= 0xFF:
		return 1
	case span <= 0xFFFF:
		return 2
	case span <= 0xFFFFFFFF:
		return 4
	default:
		return 8
	}
}

func putUintDeltas(dst []byte, vals []int64, minV int64, wb int) {
	switch wb {
	case 1:
		for i, v := range vals {
			dst[i] = byte(uint64(v) - uint64(minV))
		}
	case 2:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(dst[i*2:], uint16(uint64(v)-uint64(minV)))
		}
	case 4:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(dst[i*4:], uint32(uint64(v)-uint64(minV)))
		}
	default:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], uint64(v)-uint64(minV))
		}
	}
}

func buildInt64Dict(ci, rows int, vals []int64, nulls []byte, sc *XCR1Scratch) bool {
	sc.intDict.reset(min(rows, xcrMaxDictCard))
	sc.intVals = sc.intVals[:0]
	codes := ensureU32Slice(sc.colCodes[ci], rows)
	hasNulls := len(nulls) > 0
	for i := range rows {
		if hasNulls && isNullAt(nulls, i) {
			codes[i] = 0
			continue
		}
		v := vals[i]
		next := uint32(len(sc.intVals))
		id, inserted := sc.intDict.getOrInsert(v, next)
		if inserted {
			if next >= xcrMaxDictCard {
				sc.colCodes[ci] = codes[:0]
				sc.colDictOK[ci] = false
				return false
			}
			sc.intVals = append(sc.intVals, v)
		}
		codes[i] = id
	}
	if len(sc.intVals) == 0 {
		sc.intVals = append(sc.intVals, 0)
	}
	sc.colCodes[ci] = codes
	sc.colCards[ci] = uint32(len(sc.intVals))
	sc.colDictOK[ci] = true
	return true
}

// tryBestFDCat evaluates up to xcrMaxFDParents earlier dictionary-coded columns
// and encodes the child column as modal_Y[parentCode] + sparse exception bitmap
// + exception codes whenever strictly smaller than the current best candidate.
func tryBestFDCat(ci, rows int, cardY uint32, yCodes []uint32, yNulls []byte, bestMode *XCR1Mode, bestParent *uint16, sc *XCR1Scratch) {
	tried := 0
	wb := codeWidthBytes(cardY)
	bmBytes := (rows + 7) >> 3
	hasYN := len(yNulls) > 0
	for p := ci - 1; p >= 0 && tried < xcrMaxFDParents; p-- {
		if !sc.colDictOK[p] {
			continue
		}
		cardX := sc.colCards[p]
		if cardX <= 1 || cardX > xcrMaxDictCard {
			continue
		}
		tried++
		xCodes := sc.colCodes[p]
		xNulls := sc.colNulls[p]
		hasXN := len(xNulls) > 0

		// Fast strided Boyer-Moore sample pre-screen (no hash table) to reject
		// uncorrelated parents before allocating/probing openPairMap.
		sc.modalCodes = ensureU32Slice(sc.modalCodes, int(cardX))
		sc.modalCounts = ensureU32Slice(sc.modalCounts, int(cardX))
		if cardY > 1 && rows >= 1024 {
			step := (rows / 512) | 1
			clear(sc.modalCodes)
			clear(sc.modalCounts)
			sampN := 0
			for i := 0; i < rows; i += step {
				if (hasYN && isNullAt(yNulls, i)) || (hasXN && isNullAt(xNulls, i)) {
					continue
				}
				x := xCodes[i]
				y := yCodes[i]
				if sc.modalCounts[x] == 0 {
					sc.modalCodes[x] = y
					sc.modalCounts[x] = 1
				} else if sc.modalCodes[x] == y {
					sc.modalCounts[x]++
				} else {
					sc.modalCounts[x]--
				}
				sampN++
			}
			if sampN >= 64 {
				hits := 0
				for i := 0; i < rows; i += step {
					if hasYN && isNullAt(yNulls, i) {
						continue
					}
					if yCodes[i] == sc.modalCodes[xCodes[i]] {
						hits++
					}
				}
				// Require >=20% sample hit rate (full gate requires >=60%).
				if hits*5 < sampN {
					continue
				}
			}
		}

		// Find modal Y code for each X code using flat openPairMap (zero Go maps).
		clear(sc.modalCodes)
		clear(sc.modalCounts)
		if cardY > 1 {
			sc.pairMap.reset(int(cardX) * 2)
			for i := range rows {
				if (hasYN && isNullAt(yNulls, i)) || (hasXN && isNullAt(xNulls, i)) {
					continue
				}
				x := xCodes[i]
				y := yCodes[i]
				cnt := sc.pairMap.inc(x, y)
				if cnt > sc.modalCounts[x] {
					sc.modalCounts[x] = cnt
					sc.modalCodes[x] = y
				}
			}
		}

		// Quick match-rate gate before encoding streams.
		matches := 0
		for i := range rows {
			if hasYN && isNullAt(yNulls, i) {
				matches++
				continue
			}
			if yCodes[i] == sc.modalCodes[xCodes[i]] {
				matches++
			}
		}
		if matches*10 < rows*6 {
			continue
		}

		// Build exception bitmap + dense exception codes (no row indices needed).
		sc.excBM = ensureByteSlice(sc.excBM[:0], bmBytes)
		clear(sc.excBM)
		sc.excRawBuf = sc.excRawBuf[:0]
		excCount := 0
		for i := range rows {
			if hasYN && isNullAt(yNulls, i) {
				continue
			}
			y := yCodes[i]
			if y != sc.modalCodes[xCodes[i]] {
				sc.excBM[i>>3] |= 1 << uint(i&7)
				excCount++
				switch wb {
				case 1:
					sc.excRawBuf = append(sc.excRawBuf, byte(y))
				case 2:
					sc.excRawBuf = binary.LittleEndian.AppendUint16(sc.excRawBuf, uint16(y))
				default:
					sc.excRawBuf = binary.LittleEndian.AppendUint32(sc.excRawBuf, y)
				}
			}
		}

		fdFlags := uint8(0)
		// Encode modal table (raw vs VRA1).
		sc.modalRawBuf = packU32Width(sc.modalRawBuf, sc.modalCodes[:cardX], wb)
		sc.modalBuf = sc.modalBuf[:0]
		if mc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.modalRawBuf, &sc.rans); err == nil && len(mc) < len(sc.modalRawBuf) {
			sc.trialBuf = mc
			fdFlags |= xcrFDModalRANS
			sc.modalBuf = append(sc.modalBuf, mc...)
		} else {
			sc.modalBuf = append(sc.modalBuf, sc.modalRawBuf...)
		}

		sc.excBMBuf = sc.excBMBuf[:0]
		sc.excCodeBuf = sc.excCodeBuf[:0]
		if excCount > 0 {
			fdFlags |= xcrFDHasExc
			if bc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.excBM, &sc.rans); err == nil && len(bc) < len(sc.excBM) {
				sc.trialBuf = bc
				fdFlags |= xcrFDExcBMRANS
				sc.excBMBuf = append(sc.excBMBuf, bc...)
			} else {
				sc.excBMBuf = append(sc.excBMBuf, sc.excBM...)
			}
			if ec, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.excRawBuf, &sc.rans); err == nil && len(ec) < len(sc.excRawBuf) {
				sc.trialBuf = ec
				fdFlags |= xcrFDExcVRA1
				sc.excCodeBuf = append(sc.excCodeBuf, ec...)
			} else {
				sc.excCodeBuf = append(sc.excCodeBuf, sc.excRawBuf...)
			}
		}

		// Layout: [dictBuf][u8 fdFlags][u8 wb][u32 modalLen][modalBuf]
		//         if hasExc: [u32 excCount][u32 bmLen][excBMBuf][u32 excLen][excCodeBuf]
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = append(sc.resBuf, sc.dictBuf...)
		sc.resBuf = append(sc.resBuf, fdFlags, byte(wb))
		sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.modalBuf)))
		sc.resBuf = append(sc.resBuf, sc.modalBuf...)
		if excCount > 0 {
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(excCount))
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.excBMBuf)))
			sc.resBuf = append(sc.resBuf, sc.excBMBuf...)
			sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.excCodeBuf)))
			sc.resBuf = append(sc.resBuf, sc.excCodeBuf...)
		}
		replaceBest(bestMode, bestParent, &sc.bestBuf, XCR1ModeFDCat, uint16(p), sc.resBuf)
	}
}

// tryBestFDIntResidual encodes int64 values as modal_Y[parentCode] + ZigZag
// varint residuals compressed via VRA1 (ideal for numeric near-FDs like
// sku -> modal_price +/- jitter). Uses O(cardX) Boyer-Moore majority voting so
// it works for arbitrary child cardinality without hash tables.
// Ranks candidate parents by total raw ZigZag-varint byte length and runs rANS
// only on the top 2 parents to avoid redundant entropy passes.
func tryBestFDIntResidual(ci, rows int, vals []int64, yNulls []byte, bestMode *XCR1Mode, bestParent *uint16, sc *XCR1Scratch) {
	type cand struct {
		parent   int
		estBytes uint64
	}
	var top [2]cand
	top[0].parent = -1
	top[1].parent = -1
	top[0].estBytes = math.MaxUint64
	top[1].estBytes = math.MaxUint64

	tried := 0
	hasYN := len(yNulls) > 0
	for p := ci - 1; p >= 0 && tried < xcrMaxFDParents; p-- {
		if !sc.colDictOK[p] {
			continue
		}
		cardX := sc.colCards[p]
		if cardX <= 1 || cardX > xcrMaxDictCard {
			continue
		}
		tried++
		xCodes := sc.colCodes[p]
		xNulls := sc.colNulls[p]
		hasXN := len(xNulls) > 0

		sc.modalInts = ensureI64Slice(sc.modalInts, int(cardX))
		sc.modalCounts = ensureU32Slice(sc.modalCounts, int(cardX))
		clear(sc.modalInts)
		clear(sc.modalCounts)
		for i := range rows {
			if (hasYN && isNullAt(yNulls, i)) || (hasXN && isNullAt(xNulls, i)) {
				continue
			}
			x := xCodes[i]
			v := vals[i]
			if sc.modalCounts[x] == 0 {
				sc.modalInts[x] = v
				sc.modalCounts[x] = 1
			} else if sc.modalInts[x] == v {
				sc.modalCounts[x]++
			} else {
				sc.modalCounts[x]--
			}
		}

		// Score by exact ZigZag-varint byte length + modal table size.
		var est uint64 = uint64(cardX) * 8
		for i := range rows {
			if hasYN && isNullAt(yNulls, i) {
				est++
				continue
			}
			zz := zigzagEncode64(vals[i] - sc.modalInts[xCodes[i]])
			if zz < 0x80 {
				est++
			} else {
				est += uint64((bits.Len64(zz) + 6) / 7)
			}
		}
		if est < top[0].estBytes {
			top[1] = top[0]
			top[0] = cand{parent: p, estBytes: est}
		} else if est < top[1].estBytes {
			top[1] = cand{parent: p, estBytes: est}
		}
	}

	for _, c := range top {
		if c.parent < 0 {
			continue
		}
		p := c.parent
		cardX := sc.colCards[p]
		xCodes := sc.colCodes[p]
		xNulls := sc.colNulls[p]
		hasXN := len(xNulls) > 0

		// Recompute O(cardX) Boyer-Moore majority vote for winning candidate.
		sc.modalInts = ensureI64Slice(sc.modalInts, int(cardX))
		sc.modalCounts = ensureU32Slice(sc.modalCounts, int(cardX))
		clear(sc.modalInts)
		clear(sc.modalCounts)
		for i := range rows {
			if (hasYN && isNullAt(yNulls, i)) || (hasXN && isNullAt(xNulls, i)) {
				continue
			}
			x := xCodes[i]
			v := vals[i]
			if sc.modalCounts[x] == 0 {
				sc.modalInts[x] = v
				sc.modalCounts[x] = 1
			} else if sc.modalInts[x] == v {
				sc.modalCounts[x]++
			} else {
				sc.modalCounts[x]--
			}
		}

		// Encode ZigZag varint residuals.
		sc.excRawBuf = sc.excRawBuf[:0]
		for i := range rows {
			if hasYN && isNullAt(yNulls, i) {
				sc.excRawBuf = append(sc.excRawBuf, 0)
				continue
			}
			delta := vals[i] - sc.modalInts[xCodes[i]]
			sc.excRawBuf = binary.AppendUvarint(sc.excRawBuf, zigzagEncode64(delta))
		}
		rc, _, err := storeio.EncodeRANSInto(sc.trialBuf[:0], sc.excRawBuf, &sc.rans)
		if err != nil {
			continue
		}
		sc.trialBuf = rc

		// Serialize modal int64s (raw vs VRA1).
		sc.modalRawBuf = ensureByteSlice(sc.modalRawBuf[:0], int(cardX)*8)
		for x := range int(cardX) {
			binary.LittleEndian.PutUint64(sc.modalRawBuf[x*8:], uint64(sc.modalInts[x]))
		}
		mFlag := uint8(0)
		sc.modalBuf = sc.modalBuf[:0]
		if len(sc.modalRawBuf) > 32 {
			if mc, _, merr := storeio.EncodeRANSInto(sc.codeBuf[:0], sc.modalRawBuf, &sc.rans); merr == nil && len(mc) < len(sc.modalRawBuf) {
				sc.codeBuf = mc
				mFlag = xcrStreamRANS
				sc.modalBuf = append(sc.modalBuf, mc...)
			} else {
				sc.modalBuf = append(sc.modalBuf, sc.modalRawBuf...)
			}
		} else {
			sc.modalBuf = append(sc.modalBuf, sc.modalRawBuf...)
		}

		// Layout: [u8 mFlag][u32 modalLen][modalBuf][u32 resLen][VRA1(res)]
		sc.resBuf = sc.resBuf[:0]
		sc.resBuf = append(sc.resBuf, mFlag)
		sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.modalBuf)))
		sc.resBuf = append(sc.resBuf, sc.modalBuf...)
		sc.resBuf = binary.LittleEndian.AppendUint32(sc.resBuf, uint32(len(sc.trialBuf)))
		sc.resBuf = append(sc.resBuf, sc.trialBuf...)
		replaceBest(bestMode, bestParent, &sc.bestBuf, XCR1ModeFDIntResidual, uint16(p), sc.resBuf)
	}
}

// ParseXCR1Header validates magic, version, flags, exact frame length, dual
// Castagnoli CRC32C checksums, and populates metas with column offsets.
func ParseXCR1Header(frame []byte, metasDst []XCR1ColumnMeta) (rows, ncols int, metas []XCR1ColumnMeta, err error) {
	if len(frame) < xcrMinFrame {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	if frame[0] != XCR1Magic[0] || frame[1] != XCR1Magic[1] || frame[2] != XCR1Magic[2] || frame[3] != XCR1Magic[3] {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	if frame[4] != XCR1Version || frame[5] != 0 {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(frame[16:20])
	if crc32.Checksum(frame[0:16], xcrCRCTable) != wantHdrCRC {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	rowsU := binary.LittleEndian.Uint32(frame[6:10])
	ncolsU := binary.LittleEndian.Uint16(frame[10:12])
	bodyLen := binary.LittleEndian.Uint32(frame[12:16])
	if ncolsU == 0 || int(ncolsU) > xcrMaxCols {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	expectedTotal := uint64(xcrHeaderLen) + uint64(bodyLen) + uint64(xcrTrailerLen)
	if uint64(len(frame)) != expectedTotal {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	bodyEnd := xcrHeaderLen + int(bodyLen)
	wantBodyCRC := binary.LittleEndian.Uint32(frame[bodyEnd:])
	if crc32.Checksum(frame[xcrHeaderLen:bodyEnd], xcrCRCTable) != wantBodyCRC {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}

	rows = int(rowsU)
	ncols = int(ncolsU)
	if cap(metasDst) < ncols {
		metas = make([]XCR1ColumnMeta, ncols)
	} else {
		metas = metasDst[:ncols]
	}

	pos := xcrHeaderLen
	for ci := range ncols {
		if pos+9 > bodyEnd {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		kind := XCR1Kind(frame[pos])
		mode := XCR1Mode(frame[pos+1])
		flags := frame[pos+2]
		parent := binary.LittleEndian.Uint16(frame[pos+3 : pos+5])
		payLen := binary.LittleEndian.Uint32(frame[pos+5 : pos+9])
		pos += 9

		if kind != XCR1Bytes && kind != XCR1Int64 {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if mode > XCR1ModeFDIntResidual || (flags&^xcrFlagHasNulls) != 0 {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if parent != xcrNoParent && int(parent) >= ci {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if (mode == XCR1ModeFDCat || mode == XCR1ModeFDIntResidual) && parent == xcrNoParent {
			return 0, 0, metas, ErrXCR1Corrupt
		}

		m := XCR1ColumnMeta{
			Kind:     kind,
			Mode:     mode,
			Parent:   parent,
			HasNulls: (flags & xcrFlagHasNulls) != 0,
		}
		if m.HasNulls {
			if pos+4 > bodyEnd {
				return 0, 0, metas, ErrXCR1Corrupt
			}
			nl := binary.LittleEndian.Uint32(frame[pos : pos+4])
			pos += 4
			if uint64(nl) > uint64(bodyEnd-pos) {
				return 0, 0, metas, ErrXCR1Corrupt
			}
			m.NullsOff = pos
			m.NullsLen = int(nl)
			pos += int(nl)
		}
		if uint64(payLen) > uint64(bodyEnd-pos) {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		m.PayloadOff = pos
		m.PayloadLen = int(payLen)
		pos += int(payLen)
		metas[ci] = m
	}
	if pos != bodyEnd {
		return 0, 0, metas, ErrXCR1Corrupt
	}
	return rows, ncols, metas, nil
}

// DecodeXCR1Into validates and decodes all columns of frame into caller-owned
// dst with zero heap allocations once warmed.
func DecodeXCR1Into(dst *XCR1Decoded, frame []byte, sc *XCR1Scratch) error {
	if dst == nil {
		return ErrXCR1Input
	}
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	rows, ncols, metas, err := ParseXCR1Header(frame, sc.metas)
	sc.metas = metas
	if err != nil {
		return err
	}
	prepareDecoded(dst, rows, ncols)
	sc.ensureCols(ncols)
	nullBytes := (rows + 7) >> 3

	for ci := range ncols {
		m := metas[ci]
		dst.Kinds[ci] = m.Kind
		dst.Modes[ci] = m.Mode
		dst.Parents[ci] = m.Parent
		dst.HasNulls[ci] = m.HasNulls
		if m.HasNulls {
			nb, err := decodeNullsInto(dst.NullsData[ci], frame[m.NullsOff:m.NullsOff+m.NullsLen], nullBytes, &sc.rans)
			if err != nil {
				return err
			}
			dst.NullsData[ci] = nb
		} else {
			dst.NullsData[ci] = dst.NullsData[ci][:0]
		}
		pay := frame[m.PayloadOff : m.PayloadOff+m.PayloadLen]
		if m.Kind == XCR1Bytes {
			if err := decodeXCR1BytesCol(dst, ci, rows, m, pay, sc); err != nil {
				return err
			}
		} else {
			if err := decodeXCR1Int64Col(dst, ci, rows, m, pay, sc); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareDecoded(dst *XCR1Decoded, rows, ncols int) {
	dst.Rows = rows
	dst.Cols = ncols
	if cap(dst.Kinds) < ncols {
		dst.Kinds = make([]XCR1Kind, ncols)
		dst.Modes = make([]XCR1Mode, ncols)
		dst.Parents = make([]uint16, ncols)
		dst.HasNulls = make([]bool, ncols)
		dst.BytesData = make([][][]byte, ncols)
		dst.IntsData = make([][]int64, ncols)
		dst.NullsData = make([][]byte, ncols)
		dst.arenaStart = make([]int, ncols)
	} else {
		dst.Kinds = dst.Kinds[:ncols]
		dst.Modes = dst.Modes[:ncols]
		dst.Parents = dst.Parents[:ncols]
		dst.HasNulls = dst.HasNulls[:ncols]
		dst.BytesData = dst.BytesData[:ncols]
		dst.IntsData = dst.IntsData[:ncols]
		dst.NullsData = dst.NullsData[:ncols]
		dst.arenaStart = dst.arenaStart[:ncols]
	}
	dst.ByteArena = dst.ByteArena[:0]
}

func decodeNullsInto(dst, enc []byte, want int, rsc *storeio.RANSScratch) ([]byte, error) {
	if len(enc) == want {
		out := ensureByteSlice(dst, want)
		copy(out, enc)
		return out, nil
	}
	if len(enc) >= 4 && string(enc[:4]) == "VRA1" {
		out, _, err := storeio.DecodeRANSInto(dst[:0], enc, want, rsc)
		if err != nil || len(out) != want {
			return out, ErrXCR1Corrupt
		}
		return out, nil
	}
	return dst, ErrXCR1Corrupt
}

func decodeXCR1RawBytesInto(dst *XCR1Decoded, ci, rows int, raw []byte) error {
	if len(raw) < 1 {
		return ErrXCR1Corrupt
	}
	if cap(dst.BytesData[ci]) < rows {
		dst.BytesData[ci] = make([][]byte, rows)
	} else {
		dst.BytesData[ci] = dst.BytesData[ci][:rows]
	}
	out := dst.BytesData[ci]
	if raw[0] == xcrRawFixedLen {
		if len(raw) < 5 {
			return ErrXCR1Corrupt
		}
		flen := int(binary.LittleEndian.Uint32(raw[1:5]))
		data := raw[5:]
		if uint64(rows)*uint64(flen) != uint64(len(data)) {
			return ErrXCR1Corrupt
		}
		base := len(dst.ByteArena)
		dst.ByteArena = append(dst.ByteArena, data...)
		for i := range rows {
			off := base + i*flen
			out[i] = dst.ByteArena[off : off+flen : off+flen]
		}
		return nil
	}
	if raw[0] != 0 || uint64(rows)*4 > uint64(len(raw)-1) {
		return ErrXCR1Corrupt
	}
	hdr := raw[1 : 1+rows*4]
	data := raw[1+rows*4:]
	total := 0
	for i := range rows {
		total += int(binary.LittleEndian.Uint32(hdr[i*4:]))
	}
	if total != len(data) {
		return ErrXCR1Corrupt
	}
	base := len(dst.ByteArena)
	dst.ByteArena = append(dst.ByteArena, data...)
	cur := base
	for i := range rows {
		l := int(binary.LittleEndian.Uint32(hdr[i*4:]))
		out[i] = dst.ByteArena[cur : cur+l : cur+l]
		cur += l
	}
	return nil
}

func decodeBytesDictStream(pay []byte, sc *XCR1Scratch) (card uint32, rest []byte, err error) {
	if len(pay) < 9 {
		return 0, nil, ErrXCR1Corrupt
	}
	card = binary.LittleEndian.Uint32(pay[0:4])
	if card == 0 || card > xcrMaxDictCard {
		return 0, nil, ErrXCR1Corrupt
	}
	dFlag := pay[4]
	dLen := binary.LittleEndian.Uint32(pay[5:9])
	if uint64(dLen) > uint64(len(pay)-9) {
		return 0, nil, ErrXCR1Corrupt
	}
	dRaw := pay[9 : 9+int(dLen)]
	rest = pay[9+int(dLen):]
	if dFlag == xcrStreamRANS {
		dRaw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], dRaw, 1<<28, &sc.rans)
		sc.decTmp = dRaw
		if err != nil {
			return 0, nil, ErrXCR1Corrupt
		}
	} else if dFlag != 0 {
		return 0, nil, ErrXCR1Corrupt
	}
	sc.dictSlab.Reset()
	pos := 0
	for range int(card) {
		if pos+4 > len(dRaw) {
			return 0, nil, ErrXCR1Corrupt
		}
		l := int(binary.LittleEndian.Uint32(dRaw[pos : pos+4]))
		pos += 4
		if l > len(dRaw)-pos {
			return 0, nil, ErrXCR1Corrupt
		}
		sc.dictSlab.Append(dRaw[pos : pos+l])
		pos += l
	}
	if pos != len(dRaw) {
		return 0, nil, ErrXCR1Corrupt
	}
	return card, rest, nil
}

func decodeIntDictStream(pay []byte, sc *XCR1Scratch) (card uint32, rest []byte, err error) {
	if len(pay) < 9 {
		return 0, nil, ErrXCR1Corrupt
	}
	card = binary.LittleEndian.Uint32(pay[0:4])
	if card == 0 || card > xcrMaxDictCard {
		return 0, nil, ErrXCR1Corrupt
	}
	dFlag := pay[4]
	dLen := binary.LittleEndian.Uint32(pay[5:9])
	if uint64(dLen) > uint64(len(pay)-9) {
		return 0, nil, ErrXCR1Corrupt
	}
	dRaw := pay[9 : 9+int(dLen)]
	rest = pay[9+int(dLen):]
	wantBytes := int(card) * 8
	if dFlag == xcrStreamRANS {
		dRaw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], dRaw, wantBytes, &sc.rans)
		sc.decTmp = dRaw
		if err != nil {
			return 0, nil, ErrXCR1Corrupt
		}
	} else if dFlag != 0 {
		return 0, nil, ErrXCR1Corrupt
	}
	if len(dRaw) != wantBytes {
		return 0, nil, ErrXCR1Corrupt
	}
	sc.intVals = ensureI64Slice(sc.intVals, int(card))
	for i := range int(card) {
		sc.intVals[i] = int64(binary.LittleEndian.Uint64(dRaw[i*8:]))
	}
	return card, rest, nil
}

func decodeFDCodes(dst []uint32, rows int, card uint32, parentCodes []uint32, rest []byte, sc *XCR1Scratch) ([]uint32, error) {
	if len(rest) < 6 {
		return dst, ErrXCR1Corrupt
	}
	fdFlags := rest[0]
	wb := int(rest[1])
	modalLen := binary.LittleEndian.Uint32(rest[2:6])
	pos := 6
	if uint64(modalLen) > uint64(len(rest)-pos) {
		return dst, ErrXCR1Corrupt
	}
	mRaw := rest[pos : pos+int(modalLen)]
	pos += int(modalLen)
	if (fdFlags & xcrFDModalRANS) != 0 {
		var err error
		mRaw, _, err = storeio.DecodeRANSInto(sc.decTmp2[:0], mRaw, xcrMaxDictCard*4, &sc.rans)
		sc.decTmp2 = mRaw
		if err != nil {
			return dst, ErrXCR1Corrupt
		}
	}
	if wb != 1 && wb != 2 && wb != 4 || len(mRaw)%wb != 0 {
		return dst, ErrXCR1Corrupt
	}
	cardX := len(mRaw) / wb
	modal, err := unpackU32Width(sc.modalCodes, mRaw, cardX, wb, card)
	sc.modalCodes = modal
	if err != nil {
		return dst, err
	}

	out := ensureU32Slice(dst, rows)
	if (fdFlags & xcrFDHasExc) == 0 {
		if pos != len(rest) {
			return out, ErrXCR1Corrupt
		}
		for i := range rows {
			px := int(parentCodes[i])
			if px >= cardX {
				return out, ErrXCR1Corrupt
			}
			out[i] = modal[px]
		}
		return out, nil
	}

	if pos+8 > len(rest) {
		return out, ErrXCR1Corrupt
	}
	excCount := int(binary.LittleEndian.Uint32(rest[pos : pos+4]))
	bmLen := binary.LittleEndian.Uint32(rest[pos+4 : pos+8])
	pos += 8
	if uint64(bmLen) > uint64(len(rest)-pos) {
		return out, ErrXCR1Corrupt
	}
	bm := rest[pos : pos+int(bmLen)]
	pos += int(bmLen)
	wantBM := (rows + 7) >> 3
	if (fdFlags & xcrFDExcBMRANS) != 0 {
		bm, _, err = storeio.DecodeRANSInto(sc.decTmp3[:0], bm, wantBM, &sc.rans)
		sc.decTmp3 = bm
		if err != nil {
			return out, ErrXCR1Corrupt
		}
	}
	if len(bm) != wantBM {
		return out, ErrXCR1Corrupt
	}

	if pos+4 > len(rest) {
		return out, ErrXCR1Corrupt
	}
	excLen := binary.LittleEndian.Uint32(rest[pos : pos+4])
	pos += 4
	if uint64(excLen) > uint64(len(rest)-pos) || pos+int(excLen) != len(rest) {
		return out, ErrXCR1Corrupt
	}
	excRaw := rest[pos:]
	if (fdFlags & xcrFDExcVRA1) != 0 {
		excRaw, _, err = storeio.DecodeRANSInto(sc.excRawBuf[:0], excRaw, excCount*wb, &sc.rans)
		sc.excRawBuf = excRaw
		if err != nil {
			return out, ErrXCR1Corrupt
		}
	}
	excCodes, err := unpackU32Width(sc.ptModal, excRaw, excCount, wb, card)
	sc.ptModal = excCodes
	if err != nil {
		return out, err
	}

	// Fast unrolled bitmap scan: zero-bytes emit 8 modal lookups without branching.
	ei := 0
	nFull := rows &^ 7
	for i := 0; i < nFull; i += 8 {
		b := bm[i>>3]
		if b == 0 {
			for k := range 8 {
				px := int(parentCodes[i+k])
				if px >= cardX {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = modal[px]
			}
			continue
		}
		for k := range 8 {
			if (b & (1 << uint(k))) != 0 {
				if ei >= excCount {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = excCodes[ei]
				ei++
			} else {
				px := int(parentCodes[i+k])
				if px >= cardX {
					return out, ErrXCR1Corrupt
				}
				out[i+k] = modal[px]
			}
		}
	}
	for i := nFull; i < rows; i++ {
		if (bm[i>>3] & (1 << uint(i&7))) != 0 {
			if ei >= excCount {
				return out, ErrXCR1Corrupt
			}
			out[i] = excCodes[ei]
			ei++
		} else {
			px := int(parentCodes[i])
			if px >= cardX {
				return out, ErrXCR1Corrupt
			}
			out[i] = modal[px]
		}
	}
	if ei != excCount {
		return out, ErrXCR1Corrupt
	}
	return out, nil
}

func decodeDictCodesStream(dst []uint32, rows int, card uint32, rest []byte, sc *XCR1Scratch) ([]uint32, error) {
	if len(rest) < 6 {
		return dst, ErrXCR1Corrupt
	}
	cFlag := rest[0]
	wb := int(rest[1])
	cLen := binary.LittleEndian.Uint32(rest[2:6])
	if uint64(cLen) != uint64(len(rest)-6) {
		return dst, ErrXCR1Corrupt
	}
	cRaw := rest[6:]
	if cFlag == xcrStreamRANS {
		var err error
		cRaw, _, err = storeio.DecodeRANSInto(sc.decTmp2[:0], cRaw, rows*wb, &sc.rans)
		sc.decTmp2 = cRaw
		if err != nil {
			return dst, ErrXCR1Corrupt
		}
	} else if cFlag != 0 {
		return dst, ErrXCR1Corrupt
	}
	return unpackU32Width(dst, cRaw, rows, wb, card)
}

func materializeBytesFromDict(dst *XCR1Decoded, ci, rows int, codes []uint32, sc *XCR1Scratch) {
	if cap(dst.BytesData[ci]) < rows {
		dst.BytesData[ci] = make([][]byte, rows)
	} else {
		dst.BytesData[ci] = dst.BytesData[ci][:rows]
	}
	dictLen := sc.dictSlab.Len()
	base := len(dst.ByteArena)
	// Append each dict entry once so 65k rows share compact dictionary storage.
	if dictLen > 0 {
		totalDict := sc.dictSlab.Bytes()
		dst.ByteArena = ensureGrow(dst.ByteArena, base+totalDict)
		for d := range dictLen {
			dst.ByteArena = append(dst.ByteArena, sc.dictSlab.Get(d)...)
		}
	}
	out := dst.BytesData[ci]
	off := base
	sc.ptDict = ensureU32Slice(sc.ptDict, dictLen+1)
	for d := range dictLen {
		sc.ptDict[d] = uint32(off)
		off += len(sc.dictSlab.Get(d))
	}
	sc.ptDict[dictLen] = uint32(off)
	for i := range rows {
		c := codes[i]
		s, e := sc.ptDict[c], sc.ptDict[c+1]
		out[i] = dst.ByteArena[s:e:e]
	}
}

func ensureGrow(b []byte, need int) []byte {
	if cap(b) >= need {
		return b
	}
	nb := make([]byte, len(b), need)
	copy(nb, b)
	return nb
}

func decodeXCR1BytesCol(dst *XCR1Decoded, ci, rows int, m XCR1ColumnMeta, pay []byte, sc *XCR1Scratch) error {
	switch m.Mode {
	case XCR1ModeRaw:
		return decodeXCR1RawBytesInto(dst, ci, rows, pay)
	case XCR1ModeRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.decTmp[:0], pay, 1<<28, &sc.rans)
		sc.decTmp = raw
		if err != nil {
			return ErrXCR1Corrupt
		}
		return decodeXCR1RawBytesInto(dst, ci, rows, raw)
	case XCR1ModeDict:
		card, rest, err := decodeBytesDictStream(pay, sc)
		if err != nil {
			return err
		}
		codes, err := decodeDictCodesStream(sc.colCodes[ci], rows, card, rest, sc)
		sc.colCodes[ci] = codes
		if err != nil {
			return err
		}
		sc.colCards[ci] = card
		sc.colDictOK[ci] = true
		materializeBytesFromDict(dst, ci, rows, codes, sc)
		return nil
	case XCR1ModeFDCat:
		p := int(m.Parent)
		if p >= ci || !sc.colDictOK[p] {
			return ErrXCR1Corrupt
		}
		card, rest, err := decodeBytesDictStream(pay, sc)
		if err != nil {
			return err
		}
		codes, err := decodeFDCodes(sc.colCodes[ci], rows, card, sc.colCodes[p], rest, sc)
		sc.colCodes[ci] = codes
		if err != nil {
			return err
		}
		sc.colCards[ci] = card
		sc.colDictOK[ci] = true
		materializeBytesFromDict(dst, ci, rows, codes, sc)
		return nil
	default:
		return ErrXCR1Corrupt
	}
}

func decodeXCR1Int64Col(dst *XCR1Decoded, ci, rows int, m XCR1ColumnMeta, pay []byte, sc *XCR1Scratch) error {
	out := ensureI64Slice(dst.IntsData[ci], rows)
	dst.IntsData[ci] = out
	switch m.Mode {
	case XCR1ModeRaw:
		if len(pay) != rows*8 {
			return ErrXCR1Corrupt
		}
		for i := range rows {
			out[i] = int64(binary.LittleEndian.Uint64(pay[i*8:]))
		}
		return nil
	case XCR1ModeRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.decTmp[:0], pay, rows*8, &sc.rans)
		sc.decTmp = raw
		if err != nil || len(raw) != rows*8 {
			return ErrXCR1Corrupt
		}
		for i := range rows {
			out[i] = int64(binary.LittleEndian.Uint64(raw[i*8:]))
		}
		return nil
	case XCR1ModeFOR:
		if len(pay) < 9 {
			return ErrXCR1Corrupt
		}
		minV := int64(binary.LittleEndian.Uint64(pay[0:8]))
		wb := int(pay[8])
		if wb == 0 {
			if len(pay) != 9 {
				return ErrXCR1Corrupt
			}
			for i := range rows {
				out[i] = minV
			}
			return nil
		}
		if len(pay) < 14 {
			return ErrXCR1Corrupt
		}
		cFlag := pay[9]
		cLen := binary.LittleEndian.Uint32(pay[10:14])
		if uint64(cLen) != uint64(len(pay)-14) {
			return ErrXCR1Corrupt
		}
		raw := pay[14:]
		if cFlag == xcrStreamRANS {
			var err error
			raw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], raw, rows*wb, &sc.rans)
			sc.decTmp = raw
			if err != nil {
				return ErrXCR1Corrupt
			}
		} else if cFlag != 0 {
			return ErrXCR1Corrupt
		}
		if len(raw) != rows*wb {
			return ErrXCR1Corrupt
		}
		unpackIntDeltas(out, raw, minV, wb)
		if rows > 0 {
			maxD := uint64(0)
			for i := range rows {
				if d := uint64(out[i]) - uint64(minV); d > maxD {
					maxD = d
				}
			}
			if maxD < xcrMaxDictCard {
				codes := ensureU32Slice(sc.colCodes[ci], rows)
				for i := range rows {
					codes[i] = uint32(uint64(out[i]) - uint64(minV))
				}
				sc.colCodes[ci] = codes
				sc.colCards[ci] = uint32(maxD + 1)
				sc.colDictOK[ci] = true
			}
		}
		return nil
	case XCR1ModeDict:
		card, rest, err := decodeIntDictStream(pay, sc)
		if err != nil {
			return err
		}
		codes, err := decodeDictCodesStream(sc.colCodes[ci], rows, card, rest, sc)
		sc.colCodes[ci] = codes
		if err != nil {
			return err
		}
		sc.colCards[ci] = card
		sc.colDictOK[ci] = true
		for i := range rows {
			out[i] = sc.intVals[codes[i]]
		}
		return nil
	case XCR1ModeFDCat:
		p := int(m.Parent)
		if p >= ci || !sc.colDictOK[p] {
			return ErrXCR1Corrupt
		}
		card, rest, err := decodeIntDictStream(pay, sc)
		if err != nil {
			return err
		}
		codes, err := decodeFDCodes(sc.colCodes[ci], rows, card, sc.colCodes[p], rest, sc)
		sc.colCodes[ci] = codes
		if err != nil {
			return err
		}
		sc.colCards[ci] = card
		sc.colDictOK[ci] = true
		for i := range rows {
			out[i] = sc.intVals[codes[i]]
		}
		return nil
	case XCR1ModeFDIntResidual:
		p := int(m.Parent)
		if p >= ci || !sc.colDictOK[p] {
			return ErrXCR1Corrupt
		}
		if len(pay) < 9 {
			return ErrXCR1Corrupt
		}
		mFlag := pay[0]
		mLen := binary.LittleEndian.Uint32(pay[1:5])
		pos := 5
		if uint64(mLen) > uint64(len(pay)-pos) {
			return ErrXCR1Corrupt
		}
		mRaw := pay[pos : pos+int(mLen)]
		pos += int(mLen)
		if mFlag == xcrStreamRANS {
			var err error
			mRaw, _, err = storeio.DecodeRANSInto(sc.decTmp[:0], mRaw, xcrMaxDictCard*8, &sc.rans)
			sc.decTmp = mRaw
			if err != nil {
				return ErrXCR1Corrupt
			}
		} else if mFlag != 0 {
			return ErrXCR1Corrupt
		}
		if len(mRaw)%8 != 0 {
			return ErrXCR1Corrupt
		}
		cardX := len(mRaw) / 8
		sc.modalInts = ensureI64Slice(sc.modalInts, cardX)
		for x := range cardX {
			sc.modalInts[x] = int64(binary.LittleEndian.Uint64(mRaw[x*8:]))
		}
		if pos+4 > len(pay) {
			return ErrXCR1Corrupt
		}
		rLen := binary.LittleEndian.Uint32(pay[pos : pos+4])
		pos += 4
		if uint64(rLen) != uint64(len(pay)-pos) {
			return ErrXCR1Corrupt
		}
		resRaw, _, err := storeio.DecodeRANSInto(sc.decTmp2[:0], pay[pos:], rows*10, &sc.rans)
		sc.decTmp2 = resRaw
		if err != nil {
			return ErrXCR1Corrupt
		}
		pCodes := sc.colCodes[p]
		rpos := 0
		for i := range rows {
			px := int(pCodes[i])
			if px >= cardX {
				return ErrXCR1Corrupt
			}
			u, n := binary.Uvarint(resRaw[rpos:])
			if n <= 0 {
				return ErrXCR1Corrupt
			}
			rpos += n
			out[i] = sc.modalInts[px] + zigzagDecode64(u)
		}
		if rpos != len(resRaw) {
			return ErrXCR1Corrupt
		}
		return nil
	default:
		return ErrXCR1Corrupt
	}
}

func unpackIntDeltas(dst []int64, raw []byte, minV int64, wb int) {
	switch wb {
	case 1:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(raw[i]))
		}
	case 2:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(binary.LittleEndian.Uint16(raw[i*2:])))
		}
	case 4:
		for i := range dst {
			dst[i] = int64(uint64(minV) + uint64(binary.LittleEndian.Uint32(raw[i*4:])))
		}
	default:
		for i := range dst {
			dst[i] = int64(uint64(minV) + binary.LittleEndian.Uint64(raw[i*8:]))
		}
	}
}

// DecodeXCR1RowAt validates frame and returns a single cell (colIdx, rowIdx)
// without materializing unrelated columns. Slices returned alias sc's scratch
// buffers until the next call using sc.
func DecodeXCR1RowAt(frame []byte, colIdx, rowIdx int, sc *XCR1Scratch) (b []byte, v int64, isNull bool, err error) {
	if sc == nil {
		sc = &XCR1Scratch{}
	}
	rows, ncols, metas, err := ParseXCR1Header(frame, sc.metas)
	sc.metas = metas
	if err != nil {
		return nil, 0, false, err
	}
	if colIdx < 0 || colIdx >= ncols || rowIdx < 0 || rowIdx >= rows {
		return nil, 0, false, ErrXCR1Corrupt
	}
	m := metas[colIdx]
	if m.HasNulls {
		nb, nerr := decodeNullsInto(sc.ptNull, frame[m.NullsOff:m.NullsOff+m.NullsLen], (rows+7)>>3, &sc.rans)
		sc.ptNull = nb
		if nerr != nil {
			return nil, 0, false, nerr
		}
		if isNullAt(nb, rowIdx) {
			return nil, 0, true, nil
		}
	}
	// Resolve only the ancestor chain required for colIdx.
	var need [xcrMaxCols]bool
	cur := colIdx
	for {
		need[cur] = true
		p := metas[cur].Parent
		if p == xcrNoParent {
			break
		}
		cur = int(p)
	}
	// Fast direct O(1) point reads for raw fixed-length bytes and raw int64.
	if metas[colIdx].Mode == XCR1ModeRaw {
		pay := frame[m.PayloadOff : m.PayloadOff+m.PayloadLen]
		if m.Kind == XCR1Bytes && len(pay) >= 5 && pay[0] == xcrRawFixedLen {
			flen := int(binary.LittleEndian.Uint32(pay[1:5]))
			off := 5 + rowIdx*flen
			if uint64(rows)*uint64(flen) != uint64(len(pay)-5) || off+flen > len(pay) {
				return nil, 0, false, ErrXCR1Corrupt
			}
			return pay[off : off+flen : off+flen], 0, false, nil
		}
		if m.Kind == XCR1Int64 {
			if len(pay) != rows*8 {
				return nil, 0, false, ErrXCR1Corrupt
			}
			return nil, int64(binary.LittleEndian.Uint64(pay[rowIdx*8:])), false, nil
		}
	}

	prepareDecoded(&sc.ptDec, rows, ncols)
	sc.ensureCols(ncols)
	for ci := 0; ci <= colIdx; ci++ {
		if !need[ci] {
			continue
		}
		cm := metas[ci]
		pay := frame[cm.PayloadOff : cm.PayloadOff+cm.PayloadLen]
		if cm.Kind == XCR1Bytes {
			err = decodeXCR1BytesCol(&sc.ptDec, ci, rows, cm, pay, sc)
		} else {
			err = decodeXCR1Int64Col(&sc.ptDec, ci, rows, cm, pay, sc)
		}
		if err != nil {
			return nil, 0, false, err
		}
	}
	if m.Kind == XCR1Bytes {
		return sc.ptDec.BytesData[colIdx][rowIdx], 0, false, nil
	}
	return nil, sc.ptDec.IntsData[colIdx][rowIdx], false, nil
}
