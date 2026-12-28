package codec

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// FormulaMagic identifies an FRL1 cross-column formula synthesis frame.
	FormulaMagic = "FRL1"
	// FormulaVersion is the canonical FRL1 format version.
	FormulaVersion uint8 = 1

	frlHeaderLen    = 24
	frlDirLen       = 24
	frlMaxCols      = 128
	frlMaxRows      = 1 << 22
	frlSampleMax    = 64
	frlNoCol        = uint8(0xFF)
	frlMaxAffixLen  = 64
	frlMaxExcPctNum = 25 // reject string concat if > 25% exceptions
	frlMaxStrBytes  = 256 << 20
	frlMaxDictStr   = 8192
)

var (
	// ErrFormulaCorrupt reports any magic, version, CRC32C, bounds, or DAG error.
	ErrFormulaCorrupt = errors.New("codec: corrupt FRL1 formula frame")
	// ErrFormulaInvalid reports malformed encoder input.
	ErrFormulaInvalid = errors.New("codec: invalid FRL1 encode input")
	// ErrFormulaRange reports an out-of-range column or row index on decode.
	ErrFormulaRange = errors.New("codec: FRL1 index out of range")
)

// FormulaColKind identifies the logical column type inside an FRL1 frame.
type FormulaColKind uint8

const (
	FormulaInt64 FormulaColKind = iota + 1
	FormulaBytes
)

// FormulaOp identifies the synthesized encoding for one column.
type FormulaOp uint8

const (
	OpIntRaw      FormulaOp = 0
	OpIntRANS     FormulaOp = 1
	OpIntAdd      FormulaOp = 2 // C = A + B + res
	OpIntSub      FormulaOp = 3 // C = A - B + res
	OpIntMul      FormulaOp = 4 // C = A * B + res
	OpIntRational FormulaOp = 5 // C = (A*num + bias)/den + res
	OpIntOLS      FormulaOp = 6 // C = slope*A + intercept + res
	OpIntFOR      FormulaOp = 7 // Frame-of-Reference bitpacked uint64 offsets

	OpStrRaw      FormulaOp = 10
	OpStrRANS     FormulaOp = 11
	OpStrConcat   FormulaOp = 12 // S_c = prefix + S_a + sep + S_b + suffix (+ exc patches)
	OpStrFixedRaw FormulaOp = 13 // Fixed-width raw bytes (paramA = length)
	OpStrDict     FormulaOp = 14 // Dictionary + bitpacked codes
)

var formulaOpNames = [...]string{
	OpIntRaw: "int_raw", OpIntRANS: "int_rans", OpIntAdd: "A+B", OpIntSub: "A-B",
	OpIntMul: "A*B", OpIntRational: "(A*num+bias)/den", OpIntOLS: "OLS(A)", OpIntFOR: "int_for",
	OpStrRaw: "str_raw", OpStrRANS: "str_rans", OpStrConcat: "str_concat",
	OpStrFixedRaw: "str_fixed", OpStrDict: "str_dict",
}

// String returns a human-readable operator name.
func (op FormulaOp) String() string {
	if int(op) < len(formulaOpNames) && formulaOpNames[op] != "" {
		return formulaOpNames[op]
	}
	return "unknown"
}

// FormulaColumn supplies one dense column to EncodeFormulaInto.
type FormulaColumn struct {
	Kind  FormulaColKind
	Ints  []int64
	Bytes [][]byte
}

// FormulaColMeta summarizes the chosen encoding and parents for one column.
type FormulaColMeta struct {
	Kind   FormulaColKind
	Op     FormulaOp
	ColA   int // -1 if none
	ColB   int // -1 if none
	Bytes  int
	ParamA int64
	ParamB int64
}

// FormulaScratch owns caller-reusable working memory for zero-alloc warm
// encoding and decoding. One FormulaScratch serves one goroutine at a time.
type FormulaScratch struct {
	rans            storeio.RANSScratch
	rawBuf          []byte
	resBuf          []byte
	trialBuf        []byte
	bestBuf         []byte
	bodyBuf         []byte
	dictWork        []uint32
	excOffs         []uint32
	excData         []byte
	excBM           []byte
	ints            [][]int64
	strColBuf       [][]byte
	strCache        [][]byte
	strCacheValid   []bool
	strCacheHdrCRC  uint32
	strCacheBodyCRC uint32
	strCacheLen     int
	strCacheCols    int
}

type frlColDesc struct {
	// Affixes, exceptions and dictionary entries borrow the frame body.
	prefix      []byte
	sep         []byte
	suffix      []byte
	excBM       []byte
	excOffsRaw  []byte
	excData     []byte
	dictOffsRaw []byte
	dictData    []byte
	dictCodes   []byte
	paramA      int64
	paramB      int64
	dataOff     uint32
	dataLen     uint32
	excCount    uint32
	dictCount   uint32
	kind        FormulaColKind
	op          FormulaOp
	colA        uint8
	colB        uint8
	dictBW      uint8
}

// FormulaFrame is a validated, read-only view over an FRL1 frame.
type FormulaFrame struct {
	raw      []byte
	body     []byte
	hdrCRC   uint32
	bodyCRC  uint32
	colCount int
	rows     int
	cols     [frlMaxCols]frlColDesc
}

// RowCount returns the logical row count.
func (f *FormulaFrame) RowCount() int { return f.rows }

// ColCount returns the column count.
func (f *FormulaFrame) ColCount() int { return f.colCount }

// ColumnMeta returns the synthesized descriptor for column col.
func (f *FormulaFrame) ColumnMeta(col int) (FormulaColMeta, bool) {
	if f == nil || col < 0 || col >= f.colCount {
		return FormulaColMeta{}, false
	}
	d := &f.cols[col]
	parent := func(p uint8) int {
		if p == frlNoCol {
			return -1
		}
		return int(p)
	}
	return FormulaColMeta{Kind: d.kind, Op: d.op, ColA: parent(d.colA), ColB: parent(d.colB), Bytes: int(d.dataLen), ParamA: d.paramA, ParamB: d.paramB}, true
}

// frlPackBits writes unsigned deltas from base. Dictionary codes use base zero.
func frlPackBits[T int64 | uint32](dst []byte, vals []T, base uint64, bw int) []byte {
	return packBitsInto(dst, vals, base, uint8(bw))
}

func frlReadPacked(buf []byte, row, bw int) uint64 {
	return readPackedU64(buf, uint64(row), uint8(bw))
}

func frlRationalPred(a, num, den, bias int64) int64 {
	if den == 0 {
		return bias
	}
	return (a*num + bias) / den
}

// --- Open & Zero-Alloc Decode -----------------------------------------------

func validateRawStrLayout(p []byte, rows int) bool {
	if rows == 0 {
		return len(p) == 0
	}
	offBase := (rows + 1) * 4
	return len(p) >= offBase && validateOffsetTable(p[:offBase], rows, uint32(len(p)-offBase))
}

// OpenFormulaFrame strictly validates an FRL1 frame (magic, version, dual
// Castagnoli CRC32C, opcode/type integrity, DAG parent indices < col, contiguous
// offsets, affix & exception bounds) and returns a read-only view.
func OpenFormulaFrame(data []byte) (*FormulaFrame, error) {
	if !validFrameHeader(data, FormulaMagic, FormulaVersion, frlHeaderLen) || data[5] != 0 || binary.LittleEndian.Uint32(data[16:20]) != 0 {
		return nil, ErrFormulaCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(data[6:8]))
	rowsU := binary.LittleEndian.Uint32(data[8:12])
	if nCols <= 0 || nCols > frlMaxCols || rowsU > frlMaxRows {
		return nil, ErrFormulaCorrupt
	}
	body, ok := checkedFrameBody(data, frlHeaderLen, binary.LittleEndian.Uint32(data[12:16]))
	if !ok {
		return nil, ErrFormulaCorrupt
	}
	hdrCRC := binary.LittleEndian.Uint32(data[20:24])
	bodyCRC := binary.LittleEndian.Uint32(data[len(data)-frameCRCLen:])
	bodyLen := uint64(len(body))
	dirLen := uint64(nCols) * frlDirLen
	if bodyLen < dirLen {
		return nil, ErrFormulaCorrupt
	}

	f := &FormulaFrame{
		raw: data, body: body, hdrCRC: hdrCRC, bodyCRC: bodyCRC,
		colCount: nCols, rows: int(rowsU),
	}
	cursor := dirLen
	for c := range nCols {
		de := body[c*frlDirLen : (c+1)*frlDirLen]
		kind := FormulaColKind(de[0])
		op := FormulaOp(de[1])
		colA := de[2]
		colB := de[3]
		off := uint64(binary.LittleEndian.Uint32(de[4:8]))
		dLen := uint64(binary.LittleEndian.Uint32(de[8:12]))
		paramA := int64(binary.LittleEndian.Uint64(de[12:20]))
		paramB := int64(binary.LittleEndian.Uint32(de[20:24]))
		if op == OpIntOLS {
			paramB = int64(int32(binary.LittleEndian.Uint32(de[20:24])))
		}
		if off != cursor || off+dLen > bodyLen {
			return nil, ErrFormulaCorrupt
		}
		cursor += dLen
		p := body[off : off+dLen]

		noParents := colA == frlNoCol && colB == frlNoCol
		switch kind {
		case FormulaInt64:
			parentOK := colA != frlNoCol && int(colA) < c && f.cols[colA].kind == FormulaInt64
			switch op {
			case OpIntRaw:
				if !noParents || dLen != uint64(rowsU)*8 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntRANS:
				if !noParents || (rowsU > 0 && dLen == 0) {
					return nil, ErrFormulaCorrupt
				}
			case OpIntFOR:
				if !noParents || paramB < 0 || paramB > 56 || dLen != (uint64(rowsU)*uint64(paramB)+7)>>3 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntAdd, OpIntSub, OpIntMul:
				if !parentOK || colB == frlNoCol || int(colB) >= c || f.cols[colB].kind != FormulaInt64 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntRational:
				if !parentOK || colB != frlNoCol || (paramB>>16) <= 0 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntOLS:
				if !parentOK || colB != frlNoCol {
					return nil, ErrFormulaCorrupt
				}
			default:
				return nil, ErrFormulaCorrupt
			}
		case FormulaBytes:
			switch op {
			case OpStrRaw:
				if !noParents || !validateRawStrLayout(p, int(rowsU)) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrRANS:
				if !noParents || (rowsU > 0 && dLen == 0) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrFixedRaw:
				if !noParents || paramA < 0 || uint64(rowsU)*uint64(paramA) != dLen {
					return nil, ErrFormulaCorrupt
				}
			case OpStrDict:
				if !noParents || (rowsU > 0 && len(p) < 12) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrConcat:
				if colA == frlNoCol || int(colA) >= c || f.cols[colA].kind != FormulaBytes ||
					(colB != frlNoCol && (int(colB) >= c || f.cols[colB].kind != FormulaBytes)) {
					return nil, ErrFormulaCorrupt
				}
			default:
				return nil, ErrFormulaCorrupt
			}
		default:
			return nil, ErrFormulaCorrupt
		}

		d := frlColDesc{
			kind: kind, op: op, colA: colA, colB: colB,
			dataOff: uint32(off), dataLen: uint32(dLen), paramA: paramA, paramB: paramB,
		}
		if op == OpStrDict && rowsU > 0 {
			if len(p) < 12 || p[5] != 0 || p[6] != 0 || p[7] != 0 {
				return nil, ErrFormulaCorrupt
			}
			dictCount := binary.LittleEndian.Uint32(p[0:4])
			bw := p[4]
			if dictCount == 0 || dictCount > frlMaxDictStr || bw > 13 {
				return nil, ErrFormulaCorrupt
			}
			wantBW := uint8(0)
			if dictCount > 1 {
				wantBW = uint8(bits.Len(uint(dictCount - 1)))
			}
			if bw != wantBW {
				return nil, ErrFormulaCorrupt
			}
			offsBytes := (int(dictCount) + 1) * 4
			packedLen := (int(rowsU)*int(bw) + 7) >> 3
			if 8+offsBytes+packedLen > len(p) {
				return nil, ErrFormulaCorrupt
			}
			d.dictCount = dictCount
			d.dictBW = bw
			d.dictOffsRaw = p[8 : 8+offsBytes]
			dataEnd := len(p) - packedLen
			d.dictData = p[8+offsBytes : dataEnd]
			d.dictCodes = p[dataEnd:]
			if !validateOffsetTable(d.dictOffsRaw, int(dictCount), uint32(len(d.dictData))) {
				return nil, ErrFormulaCorrupt
			}
		}
		if op == OpStrConcat && rowsU > 0 {
			if len(p) < 10 {
				return nil, ErrFormulaCorrupt
			}
			pL := int(binary.LittleEndian.Uint16(p[0:2]))
			sL := int(binary.LittleEndian.Uint16(p[2:4]))
			xL := int(binary.LittleEndian.Uint16(p[4:6]))
			pos := 6
			if pos+pL+sL+xL+4 > len(p) {
				return nil, ErrFormulaCorrupt
			}
			d.prefix = p[pos : pos+pL]
			pos += pL
			d.sep = p[pos : pos+sL]
			pos += sL
			d.suffix = p[pos : pos+xL]
			pos += xL
			d.excCount = binary.LittleEndian.Uint32(p[pos : pos+4])
			pos += 4
			if d.excCount > rowsU {
				return nil, ErrFormulaCorrupt
			}
			if d.excCount > 0 {
				bmLen := (int(rowsU) + 7) >> 3
				offsBytes := (int(d.excCount) + 1) * 4
				if pos+bmLen+offsBytes > len(p) {
					return nil, ErrFormulaCorrupt
				}
				d.excBM = p[pos : pos+bmLen]
				pos += bmLen
				d.excOffsRaw = p[pos : pos+offsBytes]
				pos += offsBytes
				d.excData = p[pos:]
				if !validateOffsetTable(d.excOffsRaw, int(d.excCount), uint32(len(d.excData))) {
					return nil, ErrFormulaCorrupt
				}
			} else if pos != len(p) {
				return nil, ErrFormulaCorrupt
			}
		}
		f.cols[c] = d
	}
	if cursor != bodyLen {
		return nil, ErrFormulaCorrupt
	}
	return f, nil
}

// DecodeInt64At evaluates exact integer formula column col at row in O(1) with
// zero allocations. Returns false if the column carries a residual stream.
func (f *FormulaFrame) DecodeInt64At(col, row int) (int64, bool) {
	if f == nil || col < 0 || col >= f.colCount || row < 0 || row >= f.rows {
		return 0, false
	}
	d := &f.cols[col]
	if d.kind != FormulaInt64 {
		return 0, false
	}
	switch d.op {
	case OpIntRaw:
		return int64(binary.LittleEndian.Uint64(f.body[int(d.dataOff)+row*8:])), true
	case OpIntFOR:
		idx := frlReadPacked(f.body[d.dataOff:d.dataOff+d.dataLen], row, int(d.paramB))
		return int64(uint64(d.paramA) + idx), true
	case OpIntAdd, OpIntSub, OpIntMul, OpIntRational, OpIntOLS:
		if d.dataLen != 0 {
			return 0, false
		}
		a, ok := f.DecodeInt64At(int(d.colA), row)
		if !ok {
			return 0, false
		}
		if d.op == OpIntRational {
			den := d.paramB >> 16
			bias := d.paramB & 0xffff
			return frlRationalPred(a, d.paramA, den, bias), true
		}
		if d.op == OpIntOLS {
			return d.paramA*a + d.paramB, true
		}
		b, ok := f.DecodeInt64At(int(d.colB), row)
		if !ok {
			return 0, false
		}
		switch d.op {
		case OpIntAdd:
			return a + b, true
		case OpIntSub:
			return a - b, true
		default:
			return a * b, true
		}
	default:
		return 0, false
	}
}

// DecodeInt64ColumnInto decodes an integer column (resolving any formula chain
// and VRA1 residual stream) into dst[:0] with 0 B/op, 0 allocs/op warm.
func (f *FormulaFrame) DecodeInt64ColumnInto(dst []int64, col int, sc *FormulaScratch) ([]int64, error) {
	if f == nil || col < 0 || col >= f.colCount || f.cols[col].kind != FormulaInt64 {
		return dst[:0], ErrFormulaRange
	}
	if sc == nil {
		sc = &FormulaScratch{}
	}
	if cap(sc.ints) < f.colCount {
		sc.ints = make([][]int64, f.colCount)
	}
	return f.decodeIntColCached(dst, col, sc)
}

func (f *FormulaFrame) decodeIntColCached(dst []int64, col int, sc *FormulaScratch) ([]int64, error) {
	d := &f.cols[col]
	n := f.rows
	dst = slices.Grow(dst[:0], n)[:n]
	if n == 0 {
		return dst, nil
	}
	payload := f.body[d.dataOff : d.dataOff+d.dataLen]
	switch d.op {
	case OpIntRaw:
		if len(payload) != n*8 {
			return dst[:0], ErrFormulaCorrupt
		}
		readInt64sLE(dst, payload)
		return dst, nil
	case OpIntFOR:
		bw := int(d.paramB)
		base := uint64(d.paramA)
		for i := range n {
			dst[i] = int64(base + frlReadPacked(payload, i, bw))
		}
		return dst, nil
	case OpIntRANS:
		var err error
		sc.rawBuf, _, err = storeio.DecodeRANSInto(sc.rawBuf[:0], payload, n*8, &sc.rans)
		if err != nil || len(sc.rawBuf) != n*8 {
			return dst[:0], ErrFormulaCorrupt
		}
		readInt64sLE(dst, sc.rawBuf)
		return dst, nil
	case OpIntAdd, OpIntSub, OpIntMul, OpIntRational, OpIntOLS:
		var err error
		sc.ints[d.colA], err = f.decodeIntColCached(sc.ints[d.colA], int(d.colA), sc)
		if err != nil {
			return dst[:0], err
		}
		va := sc.ints[d.colA]
		if d.op == OpIntRational {
			den := d.paramB >> 16
			bias := d.paramB & 0xffff
			for i := range n {
				dst[i] = frlRationalPred(va[i], d.paramA, den, bias)
			}
		} else if d.op == OpIntOLS {
			for i := range n {
				dst[i] = d.paramA*va[i] + d.paramB
			}
		} else {
			sc.ints[d.colB], err = f.decodeIntColCached(sc.ints[d.colB], int(d.colB), sc)
			if err != nil {
				return dst[:0], err
			}
			vb := sc.ints[d.colB]
			switch d.op {
			case OpIntAdd:
				for i := range n {
					dst[i] = va[i] + vb[i]
				}
			case OpIntSub:
				for i := range n {
					dst[i] = va[i] - vb[i]
				}
			case OpIntMul:
				for i := range n {
					dst[i] = va[i] * vb[i]
				}
			}
		}
		if d.dataLen > 0 {
			sc.resBuf, _, err = storeio.DecodeRANSInto(sc.resBuf[:0], payload, n*10, &sc.rans)
			if err != nil {
				return dst[:0], ErrFormulaCorrupt
			}
			off := 0
			for i := range n {
				u, k := binary.Uvarint(sc.resBuf[off:])
				if k <= 0 {
					return dst[:0], ErrFormulaCorrupt
				}
				off += k
				dst[i] += zigzagDecode64(u)
			}
			if off != len(sc.resBuf) {
				return dst[:0], ErrFormulaCorrupt
			}
		}
		return dst, nil
	default:
		return dst[:0], ErrFormulaCorrupt
	}
}

func (f *FormulaFrame) ensureStrScratch(sc *FormulaScratch) {
	if cap(sc.strColBuf) < f.colCount {
		sc.strColBuf = make([][]byte, f.colCount)
	}
	if cap(sc.strCache) < f.colCount {
		sc.strCache = make([][]byte, f.colCount)
	}
	if cap(sc.strCacheValid) < f.colCount {
		sc.strCacheValid = make([]bool, f.colCount)
	}
	if sc.strCacheHdrCRC != f.hdrCRC || sc.strCacheBodyCRC != f.bodyCRC ||
		sc.strCacheLen != len(f.raw) || sc.strCacheCols != f.colCount {
		clear(sc.strCacheValid[:f.colCount])
		sc.strCacheHdrCRC, sc.strCacheBodyCRC, sc.strCacheLen, sc.strCacheCols = f.hdrCRC, f.bodyCRC, len(f.raw), f.colCount
	}
}

func (f *FormulaFrame) decodeRawStrAt(dst, p []byte, row int) []byte {
	s, e := binary.LittleEndian.Uint32(p[row*4:]), binary.LittleEndian.Uint32(p[(row+1)*4:])
	offBase := (f.rows + 1) * 4
	return append(dst[:0], p[offBase+int(s):offBase+int(e)]...)
}

// DecodeBytesAtInto reconstructs string cell (col, row) straight into dst[:0]
// with 0 B/op, 0 allocs/op warm (including OpStrRANS parents cached in sc).
func (f *FormulaFrame) DecodeBytesAtInto(dst []byte, col, row int, sc *FormulaScratch) ([]byte, error) {
	if f == nil || col < 0 || col >= f.colCount || row < 0 || row >= f.rows || f.cols[col].kind != FormulaBytes {
		return dst[:0], ErrFormulaRange
	}
	d := &f.cols[col]
	switch d.op {
	case OpStrRaw:
		return f.decodeRawStrAt(dst, f.body[d.dataOff:d.dataOff+d.dataLen], row), nil
	case OpStrFixedRaw:
		p, L := f.body[d.dataOff:d.dataOff+d.dataLen], int(d.paramA)
		return append(dst[:0], p[row*L:(row+1)*L]...), nil
	case OpStrDict:
		var idx uint32
		if d.dictBW > 0 {
			idx = uint32(frlReadPacked(d.dictCodes, row, int(d.dictBW)))
		}
		if idx >= d.dictCount {
			return dst[:0], ErrFormulaCorrupt
		}
		s, e := binary.LittleEndian.Uint32(d.dictOffsRaw[idx*4:]), binary.LittleEndian.Uint32(d.dictOffsRaw[(idx+1)*4:])
		return append(dst[:0], d.dictData[s:e]...), nil
	case OpStrRANS:
		if sc == nil {
			sc = &FormulaScratch{}
		}
		f.ensureStrScratch(sc)
		if !sc.strCacheValid[col] {
			var err error
			sc.strCache[col], _, err = storeio.DecodeRANSInto(sc.strCache[col][:0], f.body[d.dataOff:d.dataOff+d.dataLen], frlMaxStrBytes, &sc.rans)
			if err != nil || !validateRawStrLayout(sc.strCache[col], f.rows) {
				return dst[:0], ErrFormulaCorrupt
			}
			sc.strCacheValid[col] = true
		}
		return f.decodeRawStrAt(dst, sc.strCache[col], row), nil
	case OpStrConcat:
		if d.excCount > 0 && (d.excBM[row>>3]>>uint(row&7))&1 != 0 {
			rank, full := 0, row>>3
			for i := range full {
				rank += bits.OnesCount8(d.excBM[i])
			}
			rank += bits.OnesCount8(d.excBM[full] & byte((1<<uint(row&7))-1))
			s, e := binary.LittleEndian.Uint32(d.excOffsRaw[rank*4:]), binary.LittleEndian.Uint32(d.excOffsRaw[(rank+1)*4:])
			return append(dst[:0], d.excData[s:e]...), nil
		}
		if sc == nil {
			sc = &FormulaScratch{}
		}
		f.ensureStrScratch(sc)
		var err error
		if sc.strColBuf[d.colA], err = f.DecodeBytesAtInto(sc.strColBuf[d.colA][:0], int(d.colA), row, sc); err != nil {
			return dst[:0], err
		}
		if d.colB != frlNoCol {
			if sc.strColBuf[d.colB], err = f.DecodeBytesAtInto(sc.strColBuf[d.colB][:0], int(d.colB), row, sc); err != nil {
				return dst[:0], err
			}
		}
		out := append(append(dst[:0], d.prefix...), sc.strColBuf[d.colA]...)
		if d.colB != frlNoCol {
			out = append(append(out, d.sep...), sc.strColBuf[d.colB]...)
		}
		return append(out, d.suffix...), nil
	default:
		return dst[:0], ErrFormulaCorrupt
	}
}
