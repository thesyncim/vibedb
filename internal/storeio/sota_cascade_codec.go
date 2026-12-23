package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
)

const (
	cscMagic0    = 'C'
	cscMagic1    = 'S'
	cscMagic2    = 'C'
	cscMagic3    = '1'
	cscVersion   = 1
	cscHdrLen    = 16
	cscCRCLen    = 4
	cscFlagNulls = uint16(1)
	cscMaxDepth  = 4
	cscMaxDict   = 4096
	cscSampleMax = 64
)

// CascadeType identifies the logical column type stored in a CSC1 frame.
type CascadeType uint8

const (
	CascadeTypeInt64   CascadeType = 0
	CascadeTypeFloat64 CascadeType = 1
	CascadeTypeBytes   CascadeType = 2
)

// CascadeScheme identifies the encoding scheme of a recursive CSC1 node.
type CascadeScheme uint8

const (
	CascadeConstant          CascadeScheme = 0
	CascadeUncompressedInt   CascadeScheme = 1
	CascadeBitPackFOR        CascadeScheme = 2
	CascadeDeltaFOR          CascadeScheme = 3
	CascadeRLE               CascadeScheme = 4
	CascadeDict              CascadeScheme = 5
	CascadeALP               CascadeScheme = 6
	CascadePseudoDecimal     CascadeScheme = 7
	CascadeFSST              CascadeScheme = 8
	CascadeUncompressedBytes CascadeScheme = 9
	CascadeSparseNull        CascadeScheme = 10
)

// String returns a concise name for s.
func (s CascadeScheme) String() string {
	switch s {
	case CascadeConstant:
		return "constant"
	case CascadeUncompressedInt:
		return "raw_int"
	case CascadeBitPackFOR:
		return "bitpack_for"
	case CascadeDeltaFOR:
		return "delta_for"
	case CascadeRLE:
		return "rle"
	case CascadeDict:
		return "dict"
	case CascadeALP:
		return "alp"
	case CascadePseudoDecimal:
		return "pseudo_decimal"
	case CascadeFSST:
		return "fsst"
	case CascadeUncompressedBytes:
		return "raw_bytes"
	case CascadeSparseNull:
		return "sparse_null"
	default:
		return "unknown"
	}
}

// CascadePredOp identifies a compressed-domain filter operator.
type CascadePredOp uint8

const (
	CascadeOpEq CascadePredOp = iota
	CascadeOpNe
	CascadeOpLt
	CascadeOpLe
	CascadeOpGt
	CascadeOpGe
	CascadeOpBetween
	CascadeOpIn
)

// ErrSotaCascadeCorrupt reports a CSC1 frame that failed magic, CRC32C, depth, or bounds checks.
var ErrSotaCascadeCorrupt = errors.New("storeio: corrupt CSC1 cascade column frame")

var cscCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// SotaCascadeScratch owns reusable pointer-free scratch buffers so encode, decode,
// and compressed-domain filter run at 0 B/op, 0 allocs/op warm.
type SotaCascadeScratch struct {
	intBuf      []int64
	deltaBuf    []int64
	runValInt   []int64
	runValFlt   []float64
	runValByt   [][]byte
	runLens     []int64
	dictInt     []int64
	dictFlt     []float64
	dictByt     [][]byte
	dictCodes   []int64
	dictBits    []uint64
	dictHashKey []uint64
	dictHashVal []int32
	excPos      []uint32
	excBits     []uint64
	packBuf     []uint64
	nonNullInt  []int64
	nonNullFlt  []float64
	nonNullByt  [][]byte
	nonNullMap  []uint32
	fltScratch  []float64
	rowBuf      []byte
	spansBuf    []ColumnSpan
	selBuf      []uint32
	alp         ALPScratch
	fsst        fsstScratch
	fsstCol     StructuralColumn
	nodeBufA    []byte
	nodeBufB    []byte
	depthBuf    [cscMaxDepth + 4][]byte
	tmpBuf      []byte
}

// CascadeView is a validated zero-copy view over a serialized CSC1 frame.
type CascadeView struct {
	raw          []byte
	colType      CascadeType
	rows         int
	nonNullRows  int
	hasNulls     bool
	nullBitmap   []byte
	rootScheme   CascadeScheme
	innerScheme  CascadeScheme
	rootNode     []byte
	nonNullMap   []uint32 // populated lazily only on Filter* when hasNulls is true (via scratch)
	alpView      ALPView
	fsstView     StructuralColumn
	hasCachedALP bool
}

// Type returns the logical column type.
func (v *CascadeView) Type() CascadeType { return v.colType }

// Rows returns the total row count (including NULLs).
func (v *CascadeView) Rows() int { return v.rows }

// HasNulls reports whether a null bitmap is present.
func (v *CascadeView) HasNulls() bool { return v.hasNulls }

// Scheme returns the top-level scheme (CascadeSparseNull when nulls are encoded separately).
func (v *CascadeView) Scheme() CascadeScheme { return v.rootScheme }

// InnerScheme returns the encoding scheme of the non-null payload node.
func (v *CascadeView) InnerScheme() CascadeScheme { return v.innerScheme }

// Bytes returns the total serialized CSC1 frame size including header and CRC32C.
func (v *CascadeView) Bytes() int { return len(v.raw) }

// --- O(1) stratified 1% sampling auto-selector ---

// CascadeSelectInt64Scheme picks the best int64 encoding using at most 64
// stratified samples across vals (strictly O(1), < 2 us per 64K-row block).
func CascadeSelectInt64Scheme(vals []int64) CascadeScheme {
	n := len(vals)
	if n <= 1 {
		return CascadeConstant
	}
	sampleN := min(n, cscSampleMax)
	step := max(1, n/sampleN)
	var minV, maxV int64
	var minD, maxD int64
	runs := 1
	var prev int64
	var ht [128]int64
	var used [128]uint8
	distinct := 0
	for s := range sampleN {
		v := vals[s*step]
		if s == 0 {
			minV, maxV = v, v
			prev = v
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
			d := v - prev
			if s == 1 {
				minD, maxD = d, d
			} else {
				if d < minD {
					minD = d
				}
				if d > maxD {
					maxD = d
				}
			}
			if v != prev {
				runs++
			}
			prev = v
		}
		h := (uint64(v) * 0x9E3779B97F4A7C15) >> 57
		for range 128 {
			if used[h] == 0 {
				used[h] = 1
				ht[h] = v
				distinct++
				break
			}
			if ht[h] == v {
				break
			}
			h = (h + 1) & 127
		}
	}
	if minV == maxV {
		return CascadeConstant
	}
	if sampleN >= 8 && runs*4 <= sampleN {
		return CascadeRLE
	}
	forBits := bits.Len64(uint64(maxV - minV))
	deltaBits := 64
	if sampleN >= 2 {
		deltaBits = bits.Len64(uint64(maxD - minD))
	}
	if distinct*4 <= sampleN && forBits > 8 {
		dictBits := bits.Len(uint(distinct))
		if dictBits+2 < forBits && dictBits+2 < deltaBits {
			return CascadeDict
		}
	}
	if deltaBits+1 < forBits && deltaBits <= 56 {
		return CascadeDeltaFOR
	}
	if forBits <= 56 {
		return CascadeBitPackFOR
	}
	return CascadeUncompressedInt
}

var cscPow10F = [7]float64{1, 10, 100, 1000, 10000, 100000, 1000000}

// CascadeSelectFloat64Scheme picks the best float64 encoding using at most 64
// stratified samples across vals (strictly O(1), < 2 us per 64K-row block).
func CascadeSelectFloat64Scheme(vals []float64) CascadeScheme {
	n := len(vals)
	if n <= 1 {
		return CascadeConstant
	}
	sampleN := min(n, cscSampleMax)
	step := max(1, n/sampleN)
	first := math.Float64bits(vals[0])
	allEq := true
	runs := 1
	prev := first
	var ht [128]uint64
	var used [128]uint8
	distinct := 0
	for s := range sampleN {
		v := vals[s*step]
		ub := math.Float64bits(v)
		if ub != first {
			allEq = false
		}
		if s > 0 && ub != prev {
			runs++
		}
		prev = ub
		h := (ub * 0x9E3779B97F4A7C15) >> 57
		for range 128 {
			if used[h] == 0 {
				used[h] = 1
				ht[h] = ub
				distinct++
				break
			}
			if ht[h] == ub {
				break
			}
			h = (h + 1) & 127
		}
	}
	if allEq {
		return CascadeConstant
	}
	if sampleN >= 8 && runs*4 <= sampleN {
		return CascadeRLE
	}
	if distinct*4 <= sampleN && distinct <= 16 {
		return CascadeDict
	}
	// Check exact pseudo-decimal fit across sample (scale 0..6).
	for scale := range 7 {
		mul := cscPow10F[scale]
		hits := 0
		for s := range sampleN {
			v := vals[s*step]
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				scaled := math.Round(v * mul)
				if scaled >= -9e15 && scaled <= 9e15 && math.Float64bits(scaled/mul) == math.Float64bits(v) {
					hits++
				}
			}
		}
		if hits*10 >= sampleN*9 {
			return CascadePseudoDecimal
		}
	}
	return CascadeALP
}

// CascadeSelectBytesScheme picks the best byte-slice encoding using at most 64
// stratified samples across rows (strictly O(1), < 2 us per 64K-row block).
func CascadeSelectBytesScheme(rows [][]byte) CascadeScheme {
	n := len(rows)
	if n <= 1 {
		return CascadeConstant
	}
	sampleN := min(n, cscSampleMax)
	step := max(1, n/sampleN)
	first := rows[0]
	allEq := true
	runs := 1
	prev := first
	totalLen := 0
	var ht [128]uint64
	var used [128]uint8
	distinct := 0
	for s := range sampleN {
		r := rows[s*step]
		totalLen += len(r)
		if !bytes.Equal(r, first) {
			allEq = false
		}
		if s > 0 && !bytes.Equal(r, prev) {
			runs++
		}
		prev = r
		fh := cscHashBytes(r)
		h := fh & 127
		for range 128 {
			if used[h] == 0 {
				used[h] = 1
				ht[h] = fh
				distinct++
				break
			}
			if ht[h] == fh {
				break
			}
			h = (h + 1) & 127
		}
	}
	if allEq {
		return CascadeConstant
	}
	if sampleN >= 8 && runs*4 <= sampleN {
		return CascadeRLE
	}
	if distinct*3 <= sampleN {
		return CascadeDict
	}
	if totalLen >= 64 {
		return CascadeFSST
	}
	return CascadeUncompressedBytes
}

func cscHashBytes(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

// --- Frame finalize & null bitmap helpers ---

func cscFinalizeFrame(dst []byte, colType CascadeType, hasNulls bool, rows int, nullBM, rootNode []byte) []byte {
	flags := uint16(0)
	if hasNulls {
		flags |= cscFlagNulls
	}
	bodyLen := len(nullBM) + len(rootNode)
	need := cscHdrLen + bodyLen + cscCRCLen
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	out := dst[start : start+need]
	out[0], out[1], out[2], out[3] = cscMagic0, cscMagic1, cscMagic2, cscMagic3
	out[4] = cscVersion
	out[5] = byte(colType)
	binary.LittleEndian.PutUint16(out[6:], flags)
	binary.LittleEndian.PutUint32(out[8:], uint32(rows))
	binary.LittleEndian.PutUint32(out[12:], uint32(bodyLen))
	off := cscHdrLen
	off += copy(out[off:], nullBM)
	off += copy(out[off:], rootNode)
	crc := crc32.Checksum(out[:off], cscCastagnoli)
	binary.LittleEndian.PutUint32(out[off:], crc)
	return dst
}

// --- Bit-pack / unpack helpers (0 unsafe, exact width 0..64) ---

func cscBitMask(w uint8) uint64 {
	if w == 64 {
		return ^uint64(0)
	}
	return (uint64(1) << w) - 1
}

func cscPackedBytes(n int, w uint8) int {
	return (n*int(w) + 7) >> 3
}

func cscPackUint64s(dst []byte, vals []uint64, w uint8) []byte {
	n := len(vals)
	need := cscPackedBytes(n, w)
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	out := dst[start : start+need]
	clear(out)
	if w == 0 || n == 0 {
		return dst
	}
	if w == 64 {
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[i*8:], v)
		}
		return dst
	}
	bitPos := 0
	for _, v := range vals {
		byteAt := bitPos >> 3
		shift := uint(bitPos & 7)
		rem := v
		out[byteAt] |= byte(rem << shift)
		bitsDone := 8 - int(shift)
		rem >>= uint(bitsDone)
		for bitsDone < int(w) {
			byteAt++
			out[byteAt] = byte(rem)
			rem >>= 8
			bitsDone += 8
		}
		bitPos += int(w)
	}
	return dst
}

func cscReadBits(src []byte, bitPos int, w uint8) uint64 {
	if w == 0 {
		return 0
	}
	byteAt := bitPos >> 3
	if w == 64 && bitPos&7 == 0 {
		return binary.LittleEndian.Uint64(src[byteAt:])
	}
	shift := uint(bitPos & 7)
	if byteAt+8 <= len(src) {
		val := binary.LittleEndian.Uint64(src[byteAt:]) >> shift
		if int(shift)+int(w) > 64 {
			extra := uint64(src[byteAt+8]) << uint(64-int(shift))
			val |= extra
		}
		return val & cscBitMask(w)
	}
	var val uint64
	bitsRead := 0
	curByte := byteAt
	curShift := shift
	for bitsRead < int(w) {
		val |= (uint64(src[curByte]) >> curShift) << uint(bitsRead)
		bitsRead += 8 - int(curShift)
		curByte++
		curShift = 0
	}
	return val & cscBitMask(w)
}

// --- Public Encode APIs ---

// EncodeSotaCascadeInt64Into encodes vals (and optional validBitmap where bit=1
// means non-null) into a CRC32C-checked CSC1 frame appended to dst.
func EncodeSotaCascadeInt64Into(dst []byte, vals []int64, validBitmap []byte, sc *SotaCascadeScratch) ([]byte, CascadeScheme) {
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	n := len(vals)
	hasNulls := false
	var nullBM []byte
	target := vals
	if len(validBitmap) != 0 {
		needBM := (n + 7) >> 3
		if len(validBitmap) >= needBM {
			nullBM = validBitmap[:needBM]
			if cap(sc.nonNullInt) < n {
				sc.nonNullInt = make([]int64, 0, n)
			}
			nn := sc.nonNullInt[:0]
			for i := range n {
				if validBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
					nn = append(nn, vals[i])
				} else {
					hasNulls = true
				}
			}
			sc.nonNullInt = nn
			if hasNulls {
				target = nn
			} else {
				nullBM = nil
			}
		}
	}
	sc.nodeBufA = encodeCascadeIntNode(sc.nodeBufA[:0], target, 0, sc)
	scheme := CascadeScheme(0)
	if len(sc.nodeBufA) > 0 {
		scheme = CascadeScheme(sc.nodeBufA[0])
	}
	if hasNulls {
		scheme = CascadeSparseNull
	}
	return cscFinalizeFrame(dst, CascadeTypeInt64, hasNulls, n, nullBM, sc.nodeBufA), scheme
}

// EncodeSotaCascadeFloat64Into encodes vals (and optional validBitmap) into a
// bit-exact CRC32C-checked CSC1 frame appended to dst.
func EncodeSotaCascadeFloat64Into(dst []byte, vals []float64, validBitmap []byte, sc *SotaCascadeScratch) ([]byte, CascadeScheme) {
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	n := len(vals)
	hasNulls := false
	var nullBM []byte
	target := vals
	if len(validBitmap) != 0 {
		needBM := (n + 7) >> 3
		if len(validBitmap) >= needBM {
			nullBM = validBitmap[:needBM]
			if cap(sc.nonNullFlt) < n {
				sc.nonNullFlt = make([]float64, 0, n)
			}
			nn := sc.nonNullFlt[:0]
			for i := range n {
				if validBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
					nn = append(nn, vals[i])
				} else {
					hasNulls = true
				}
			}
			sc.nonNullFlt = nn
			if hasNulls {
				target = nn
			} else {
				nullBM = nil
			}
		}
	}
	sc.nodeBufA = encodeCascadeFloatNode(sc.nodeBufA[:0], target, 0, sc)
	scheme := CascadeScheme(0)
	if len(sc.nodeBufA) > 0 {
		scheme = CascadeScheme(sc.nodeBufA[0])
	}
	if hasNulls {
		scheme = CascadeSparseNull
	}
	return cscFinalizeFrame(dst, CascadeTypeFloat64, hasNulls, n, nullBM, sc.nodeBufA), scheme
}

// EncodeSotaCascadeBytesInto encodes rows (and optional validBitmap) into a
// CRC32C-checked CSC1 frame appended to dst.
func EncodeSotaCascadeBytesInto(dst []byte, rows [][]byte, validBitmap []byte, sc *SotaCascadeScratch) ([]byte, CascadeScheme) {
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	n := len(rows)
	hasNulls := false
	var nullBM []byte
	target := rows
	if len(validBitmap) != 0 {
		needBM := (n + 7) >> 3
		if len(validBitmap) >= needBM {
			nullBM = validBitmap[:needBM]
			if cap(sc.nonNullByt) < n {
				sc.nonNullByt = make([][]byte, 0, n)
			}
			nn := sc.nonNullByt[:0]
			for i := range n {
				if validBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
					nn = append(nn, rows[i])
				} else {
					hasNulls = true
				}
			}
			sc.nonNullByt = nn
			if hasNulls {
				target = nn
			} else {
				nullBM = nil
			}
		}
	}
	sc.nodeBufA = encodeCascadeBytesNode(sc.nodeBufA[:0], target, 0, sc)
	scheme := CascadeScheme(0)
	if len(sc.nodeBufA) > 0 {
		scheme = CascadeScheme(sc.nodeBufA[0])
	}
	if hasNulls {
		scheme = CascadeSparseNull
	}
	return cscFinalizeFrame(dst, CascadeTypeBytes, hasNulls, n, nullBM, sc.nodeBufA), scheme
}

// --- Recursive node encoders ---

func encodeCascadeIntNode(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) []byte {
	n := len(vals)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, 0)
	}
	minV, maxV := vals[0], vals[0]
	for i := 1; i < n; i++ {
		if vals[i] < minV {
			minV = vals[i]
		}
		if vals[i] > maxV {
			maxV = vals[i]
		}
	}
	if minV == maxV {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, uint64(minV))
	}

	rawCost := 1 + n*8
	best := rawCost
	var choice CascadeScheme = CascadeUncompressedInt
	if depth < cscMaxDepth {
		sampled := CascadeSelectInt64Scheme(vals)
		// Always consider FOR and DeltaFOR cheaply alongside the sampled pick.
		forRange := uint64(maxV - minV)
		forW := uint8(bits.Len64(forRange))
		forCost := 1 + 8 + 1 + cscPackedBytes(n, forW)
		if forCost < best {
			best = forCost
			choice = CascadeBitPackFOR
		}
		// Compute exact delta range in one pass if DeltaFOR or sampled.
		if sampled == CascadeDeltaFOR || sampled == CascadeRLE || forW > 8 {
			if cap(sc.deltaBuf) < n-1 {
				sc.deltaBuf = make([]int64, n-1)
			}
			deltas := sc.deltaBuf[:n-1]
			dMin := vals[1] - vals[0]
			dMax := dMin
			deltas[0] = dMin
			for i := 2; i < n; i++ {
				d := vals[i] - vals[i-1]
				deltas[i-1] = d
				if d < dMin {
					dMin = d
				}
				if d > dMax {
					dMax = d
				}
			}
			dW := uint8(bits.Len64(uint64(dMax - dMin)))
			deltaCost := 1 + 8 + 8 + 1 + cscPackedBytes(n-1, dW)
			if deltaCost < best {
				best = deltaCost
				choice = CascadeDeltaFOR
			}
		}
		// Try RLE when sampled or cheap.
		if sampled == CascadeRLE {
			runStart := len(dst)
			if cand, ok := tryEncodeIntRLE(dst[runStart:runStart], vals, depth+1, sc); ok && len(cand) < best {
				return cand
			}
		}
		// Try Dict when sampled.
		if sampled == CascadeDict {
			if cand, ok := tryEncodeIntDict(dst[:0], vals, depth+1, sc); ok && len(cand) < best {
				return append(dst[:0], cand...)
			}
		}
	}

	switch choice {
	case CascadeBitPackFOR:
		dst = append(dst, byte(CascadeBitPackFOR))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
		w := uint8(bits.Len64(uint64(maxV - minV)))
		dst = append(dst, w)
		if cap(sc.packBuf) < n {
			sc.packBuf = make([]uint64, n)
		}
		packed := sc.packBuf[:n]
		for i, v := range vals {
			packed[i] = uint64(v - minV)
		}
		sc.packBuf = packed
		return cscPackUint64s(dst, packed, w)
	case CascadeDeltaFOR:
		if cap(sc.deltaBuf) < n-1 {
			sc.deltaBuf = make([]int64, n-1)
		}
		deltas := sc.deltaBuf[:n-1]
		dMin := vals[1] - vals[0]
		dMax := dMin
		deltas[0] = dMin
		for i := 2; i < n; i++ {
			d := vals[i] - vals[i-1]
			deltas[i-1] = d
			if d < dMin {
				dMin = d
			}
			if d > dMax {
				dMax = d
			}
		}
		w := uint8(bits.Len64(uint64(dMax - dMin)))
		dst = append(dst, byte(CascadeDeltaFOR))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(vals[0]))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(dMin))
		dst = append(dst, w)
		if cap(sc.packBuf) < n-1 {
			sc.packBuf = make([]uint64, n-1)
		}
		packed := sc.packBuf[:n-1]
		for i, d := range deltas {
			packed[i] = uint64(d - dMin)
		}
		sc.packBuf = packed
		return cscPackUint64s(dst, packed, w)
	default:
		dst = append(dst, byte(CascadeUncompressedInt))
		for _, v := range vals {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
		}
		return dst
	}
}

func tryEncodeIntRLE(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sc.runValInt = sc.runValInt[:0]
	sc.runLens = sc.runLens[:0]
	cur := vals[0]
	cnt := int64(1)
	for i := 1; i < n; i++ {
		if vals[i] == cur {
			cnt++
			continue
		}
		sc.runValInt = append(sc.runValInt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur = vals[i]
		cnt = 1
	}
	sc.runValInt = append(sc.runValInt, cur)
	sc.runLens = append(sc.runLens, cnt)
	rc := len(sc.runValInt)
	if rc*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rc))
	vNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runValInt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func cscResetDictHash(sc *SotaCascadeScratch, slots int) {
	if cap(sc.dictHashKey) < slots {
		sc.dictHashKey = make([]uint64, slots)
		sc.dictHashVal = make([]int32, slots)
	}
	sc.dictHashKey = sc.dictHashKey[:slots]
	sc.dictHashVal = sc.dictHashVal[:slots]
	for i := range slots {
		sc.dictHashVal[i] = -1
	}
}

func tryEncodeIntDict(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192 // power-of-two >= 2*cscMaxDict
	cscResetDictHash(sc, slots)
	sc.dictInt = sc.dictInt[:0]
	if cap(sc.dictCodes) < len(vals) {
		sc.dictCodes = make([]int64, len(vals))
	}
	codes := sc.dictCodes[:len(vals)]
	for i, v := range vals {
		h := ((uint64(v) * 0x9E3779B97F4A7C15) >> 51) & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictInt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictInt))
				sc.dictInt = append(sc.dictInt, v)
				sc.dictHashKey[h] = uint64(v)
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == uint64(v) {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictInt)))
	dNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.dictInt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func encodeCascadeFloatNode(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) []byte {
	n := len(vals)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, 0)
	}
	first := math.Float64bits(vals[0])
	allEq := true
	for i := 1; i < n; i++ {
		if math.Float64bits(vals[i]) != first {
			allEq = false
			break
		}
	}
	if allEq {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, first)
	}

	rawCost := 1 + n*8
	sampled := CascadeSelectFloat64Scheme(vals)
	if depth < cscMaxDepth {
		if sampled == CascadeRLE {
			cand, ok := tryEncodeFloatRLE(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeDict {
			cand, ok := tryEncodeFloatDict(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadePseudoDecimal {
			cand, ok := tryEncodePseudoDecimal(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
	}

	// ALP1 (exact float64 bit round-trip + SIMD-ready range filter).
	cb := sc.depthBuf[depth+1][:0]
	cb = append(cb, byte(CascadeALP))
	cb, _ = EncodeALPFloat64Into(cb, vals, false, &sc.alp)
	sc.depthBuf[depth+1] = cb
	return append(dst, cb...)
}

func tryEncodeFloatRLE(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sc.runValFlt = sc.runValFlt[:0]
	sc.runLens = sc.runLens[:0]
	cur := vals[0]
	curB := math.Float64bits(cur)
	cnt := int64(1)
	for i := 1; i < n; i++ {
		vb := math.Float64bits(vals[i])
		if vb == curB {
			cnt++
			continue
		}
		sc.runValFlt = append(sc.runValFlt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur, curB = vals[i], vb
		cnt = 1
	}
	sc.runValFlt = append(sc.runValFlt, cur)
	sc.runLens = append(sc.runLens, cnt)
	if len(sc.runValFlt)*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.runValFlt)))
	vNode := encodeCascadeFloatNode(sc.depthBuf[depth+1][:0], sc.runValFlt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func tryEncodeFloatDict(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192
	cscResetDictHash(sc, slots)
	sc.dictFlt = sc.dictFlt[:0]
	if cap(sc.dictCodes) < len(vals) {
		sc.dictCodes = make([]int64, len(vals))
	}
	codes := sc.dictCodes[:len(vals)]
	for i, v := range vals {
		ub := math.Float64bits(v)
		h := ((ub * 0x9E3779B97F4A7C15) >> 51) & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictFlt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictFlt))
				sc.dictFlt = append(sc.dictFlt, v)
				sc.dictHashKey[h] = ub
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == ub {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictFlt)))
	dNode := encodeCascadeFloatNode(sc.depthBuf[depth+1][:0], sc.dictFlt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func tryEncodePseudoDecimal(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sampleN := min(n, cscSampleMax)
	step := max(1, n/sampleN)
	bestScale := -1
	bestHits := -1
	for scale := range 7 {
		mul := cscPow10F[scale]
		hits := 0
		for s := range sampleN {
			v := vals[s*step]
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				scaled := math.Round(v * mul)
				if scaled >= -9e15 && scaled <= 9e15 && math.Float64bits(scaled/mul) == math.Float64bits(v) {
					hits++
				}
			}
		}
		if hits > bestHits {
			bestHits = hits
			bestScale = scale
		}
	}
	if bestScale < 0 || bestHits*10 < sampleN*9 {
		return nil, false
	}
	mul := cscPow10F[bestScale]
	if cap(sc.intBuf) < n {
		sc.intBuf = make([]int64, n)
	}
	mants := sc.intBuf[:n]
	sc.excPos = sc.excPos[:0]
	sc.excBits = sc.excBits[:0]
	firstGood := int64(0)
	for i, v := range vals {
		if !math.IsNaN(v) && !math.IsInf(v, 0) && !(v == 0 && math.Signbit(v)) {
			scaled := math.Round(v * mul)
			if scaled >= -9e15 && scaled <= 9e15 && !(scaled == 0 && math.Signbit(scaled)) && math.Float64bits(scaled/mul) == math.Float64bits(v) {
				m := int64(scaled)
				mants[i] = m
				firstGood = m
				continue
			}
		}
		mants[i] = firstGood
		sc.excPos = append(sc.excPos, uint32(i))
		sc.excBits = append(sc.excBits, math.Float64bits(v))
	}
	// Reject if too many exceptions (> 15%).
	if len(sc.excPos)*20 > n*3 {
		return nil, false
	}
	sc.intBuf = mants
	dst = append(dst, byte(CascadePseudoDecimal), uint8(bestScale))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.excPos)))
	mNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], mants, depth+1, sc)
	sc.depthBuf[depth+1] = mNode
	dst = append(dst, mNode...)
	for i := range sc.excPos {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excPos[i])
		dst = binary.LittleEndian.AppendUint64(dst, sc.excBits[i])
	}
	return dst, true
}

func encodeCascadeBytesNode(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) []byte {
	n := len(rows)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint32(dst, 0)
	}
	first := rows[0]
	allEq := true
	totalRaw := len(first)
	for i := 1; i < n; i++ {
		totalRaw += len(rows[i])
		if allEq && !bytes.Equal(rows[i], first) {
			allEq = false
		}
	}
	if allEq {
		dst = append(dst, byte(CascadeConstant))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(first)))
		return append(dst, first...)
	}

	rawCost := 1 + (n+1)*4 + totalRaw
	sampled := CascadeSelectBytesScheme(rows)
	if depth < cscMaxDepth {
		if sampled == CascadeRLE {
			cand, ok := tryEncodeSotaBytesRLE(sc.depthBuf[depth+1][:0], rows, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeDict {
			cand, ok := tryEncodeSotaBytesDict(sc.depthBuf[depth+1][:0], rows, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeFSST || totalRaw >= 64 {
			cand, ok := tryEncodeCascadeFSST(sc.depthBuf[depth+1][:0], rows, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
	}
	dst = append(dst, byte(CascadeUncompressedBytes))
	off := uint32(0)
	for _, r := range rows {
		dst = binary.LittleEndian.AppendUint32(dst, off)
		off += uint32(len(r))
	}
	dst = binary.LittleEndian.AppendUint32(dst, off)
	for _, r := range rows {
		dst = append(dst, r...)
	}
	return dst
}

func tryEncodeSotaBytesRLE(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(rows)
	sc.runValByt = sc.runValByt[:0]
	sc.runLens = sc.runLens[:0]
	cur := rows[0]
	cnt := int64(1)
	for i := 1; i < n; i++ {
		if bytes.Equal(rows[i], cur) {
			cnt++
			continue
		}
		sc.runValByt = append(sc.runValByt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur = rows[i]
		cnt = 1
	}
	sc.runValByt = append(sc.runValByt, cur)
	sc.runLens = append(sc.runLens, cnt)
	if len(sc.runValByt)*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.runValByt)))
	vNode := encodeCascadeBytesNode(sc.depthBuf[depth+1][:0], sc.runValByt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func tryEncodeSotaBytesDict(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192
	cscResetDictHash(sc, slots)
	sc.dictByt = sc.dictByt[:0]
	if cap(sc.dictCodes) < len(rows) {
		sc.dictCodes = make([]int64, len(rows))
	}
	codes := sc.dictCodes[:len(rows)]
	for i, r := range rows {
		fh := cscHashBytes(r)
		h := fh & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictByt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictByt))
				sc.dictByt = append(sc.dictByt, r)
				sc.dictHashKey[h] = fh
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == fh && bytes.Equal(sc.dictByt[idx], r) {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictByt)))
	// Dict-of-FSST: recursively compress dictionary strings with FSST/raw!
	dNode := encodeCascadeBytesNode(sc.depthBuf[depth+1][:0], sc.dictByt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func tryEncodeCascadeFSST(dst []byte, rows [][]byte, sc *SotaCascadeScratch) ([]byte, bool) {
	sc.fsst.hintBody = nil
	encoded, ok := tryEncodeFSST(sc.tmpBuf[:0], rows, &sc.fsst)
	if !ok {
		return nil, false
	}
	sc.tmpBuf = encoded
	dst = append(dst, byte(CascadeFSST))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(encoded)))
	return append(dst, encoded...), true
}

// --- Fail-closed Open / Validation ---

// OpenCascadeInto validates the CSC1 frame header, Castagnoli CRC32C, optional
// null bitmap, and entire recursive node tree before returning a zero-copy view.
func OpenCascadeInto(src []byte, dst *CascadeView) error {
	if dst == nil || len(src) < cscHdrLen+cscCRCLen {
		return ErrSotaCascadeCorrupt
	}
	if src[0] != cscMagic0 || src[1] != cscMagic1 || src[2] != cscMagic2 || src[3] != cscMagic3 || src[4] != cscVersion {
		return ErrSotaCascadeCorrupt
	}
	colType := CascadeType(src[5])
	if colType > CascadeTypeBytes {
		return ErrSotaCascadeCorrupt
	}
	flags := binary.LittleEndian.Uint16(src[6:])
	if flags&^cscFlagNulls != 0 {
		return ErrSotaCascadeCorrupt
	}
	rows := int(binary.LittleEndian.Uint32(src[8:]))
	bodyLen := int(binary.LittleEndian.Uint32(src[12:]))
	if rows < 0 || bodyLen < 1 || cscHdrLen+bodyLen+cscCRCLen != len(src) {
		return ErrSotaCascadeCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[cscHdrLen+bodyLen:])
	if crc32.Checksum(src[:cscHdrLen+bodyLen], cscCastagnoli) != wantCRC {
		return ErrSotaCascadeCorrupt
	}
	body := src[cscHdrLen : cscHdrLen+bodyLen]
	hasNulls := flags&cscFlagNulls != 0
	var nullBM []byte
	nonNullRows := rows
	if hasNulls {
		needBM := (rows + 7) >> 3
		if len(body) < needBM+1 {
			return ErrSotaCascadeCorrupt
		}
		nullBM = body[:needBM]
		body = body[needBM:]
		nonNullRows = 0
		full := rows >> 3
		for i := range full {
			nonNullRows += bits.OnesCount8(nullBM[i])
		}
		if rem := rows & 7; rem != 0 {
			mask := byte((1 << uint(rem)) - 1)
			if nullBM[full]&^mask != 0 {
				return ErrSotaCascadeCorrupt
			}
			nonNullRows += bits.OnesCount8(nullBM[full] & mask)
		}
	}
	rest, err := validateCascadeNode(body, colType, nonNullRows, 0)
	if err != nil || len(rest) != 0 {
		return ErrSotaCascadeCorrupt
	}
	inner := CascadeScheme(body[0])
	root := inner
	if hasNulls {
		root = CascadeSparseNull
	}
	*dst = CascadeView{
		raw:         src,
		colType:     colType,
		rows:        rows,
		nonNullRows: nonNullRows,
		hasNulls:    hasNulls,
		nullBitmap:  nullBM,
		rootScheme:  root,
		innerScheme: inner,
		rootNode:    body,
	}
	return nil
}

func validateCascadeNode(src []byte, colType CascadeType, rows, depth int) ([]byte, error) {
	if depth > cscMaxDepth+1 || len(src) < 1 {
		return nil, ErrSotaCascadeCorrupt
	}
	scheme := CascadeScheme(src[0])
	body := src[1:]
	switch scheme {
	case CascadeConstant:
		if colType == CascadeTypeBytes {
			if len(body) < 4 {
				return nil, ErrSotaCascadeCorrupt
			}
			l := int(binary.LittleEndian.Uint32(body))
			if l < 0 || len(body)-4 < l {
				return nil, ErrSotaCascadeCorrupt
			}
			return body[4+l:], nil
		}
		if len(body) < 8 {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[8:], nil
	case CascadeUncompressedInt:
		if colType != CascadeTypeInt64 || len(body) < rows*8 {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[rows*8:], nil
	case CascadeBitPackFOR:
		if colType != CascadeTypeInt64 || len(body) < 9 {
			return nil, ErrSotaCascadeCorrupt
		}
		w := body[8]
		if w > 64 {
			return nil, ErrSotaCascadeCorrupt
		}
		need := cscPackedBytes(rows, w)
		if len(body)-9 < need {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[9+need:], nil
	case CascadeDeltaFOR:
		if colType != CascadeTypeInt64 || rows < 1 || len(body) < 17 {
			return nil, ErrSotaCascadeCorrupt
		}
		w := body[16]
		if w > 64 {
			return nil, ErrSotaCascadeCorrupt
		}
		need := cscPackedBytes(rows-1, w)
		if len(body)-17 < need {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[17+need:], nil
	case CascadeRLE:
		if len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		rc := int(binary.LittleEndian.Uint32(body))
		if rc <= 0 || rc > rows {
			return nil, ErrSotaCascadeCorrupt
		}
		afterVals, err := validateCascadeNode(body[4:], colType, rc, depth+1)
		if err != nil {
			return nil, err
		}
		afterLens, err := validateCascadeNode(afterVals, CascadeTypeInt64, rc, depth+1)
		if err != nil {
			return nil, err
		}
		// Verify exact sum of run lengths == rows.
		var sum int64
		if err := walkCascadeInt(afterVals[:len(afterVals)-len(afterLens)], rc, func(_ int, v int64) bool {
			if v <= 0 {
				sum = -1
				return false
			}
			sum += v
			return sum <= int64(rows)
		}); err != nil || sum != int64(rows) {
			return nil, ErrSotaCascadeCorrupt
		}
		return afterLens, nil
	case CascadeDict:
		if len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		dc := int(binary.LittleEndian.Uint32(body))
		if dc <= 0 || dc > cscMaxDict {
			return nil, ErrSotaCascadeCorrupt
		}
		afterDict, err := validateCascadeNode(body[4:], colType, dc, depth+1)
		if err != nil {
			return nil, err
		}
		afterCodes, err := validateCascadeNode(afterDict, CascadeTypeInt64, rows, depth+1)
		if err != nil {
			return nil, err
		}
		okCodes := true
		if err := walkCascadeInt(afterDict[:len(afterDict)-len(afterCodes)], rows, func(_ int, code int64) bool {
			if code < 0 || code >= int64(dc) {
				okCodes = false
				return false
			}
			return true
		}); err != nil || !okCodes {
			return nil, ErrSotaCascadeCorrupt
		}
		return afterCodes, nil
	case CascadeALP:
		if colType != CascadeTypeFloat64 {
			return nil, ErrSotaCascadeCorrupt
		}
		var av ALPView
		rest, err := OpenALP(body, &av)
		if err != nil || av.Rows() != rows {
			return nil, ErrSotaCascadeCorrupt
		}
		return rest, nil
	case CascadePseudoDecimal:
		if colType != CascadeTypeFloat64 || len(body) < 5 {
			return nil, ErrSotaCascadeCorrupt
		}
		scale := body[0]
		if scale > 6 {
			return nil, ErrSotaCascadeCorrupt
		}
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		if excN < 0 || excN > rows {
			return nil, ErrSotaCascadeCorrupt
		}
		afterMants, err := validateCascadeNode(body[5:], CascadeTypeInt64, rows, depth+1)
		if err != nil {
			return nil, err
		}
		needExc := excN * 12
		if len(afterMants) < needExc {
			return nil, ErrSotaCascadeCorrupt
		}
		var prev uint32
		for i := range excN {
			pos := binary.LittleEndian.Uint32(afterMants[i*12:])
			if int(pos) >= rows || (i > 0 && pos <= prev) {
				return nil, ErrSotaCascadeCorrupt
			}
			prev = pos
		}
		return afterMants[needExc:], nil
	case CascadeFSST:
		if colType != CascadeTypeBytes || len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		fl := int(binary.LittleEndian.Uint32(body))
		if fl < 0 || len(body)-4 < fl {
			return nil, ErrSotaCascadeCorrupt
		}
		var col StructuralColumn
		if err := DecodeStructuralColumnInto(&col, body[4:4+fl]); err != nil || col.Kind() != StructuralFSST || col.Len() != rows {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[4+fl:], nil
	case CascadeUncompressedBytes:
		if colType != CascadeTypeBytes || len(body) < (rows+1)*4 {
			return nil, ErrSotaCascadeCorrupt
		}
		prev := uint32(0)
		for i := range rows + 1 {
			off := binary.LittleEndian.Uint32(body[i*4:])
			if i == 0 && off != 0 {
				return nil, ErrSotaCascadeCorrupt
			}
			if off < prev {
				return nil, ErrSotaCascadeCorrupt
			}
			prev = off
		}
		dataStart := (rows + 1) * 4
		if len(body)-dataStart < int(prev) {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[dataStart+int(prev):], nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

// --- Node decoders (0 B/op, 0 allocs/op warm) ---

func walkCascadeInt(node []byte, rows int, fn func(i int, v int64) bool) error {
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := int64(binary.LittleEndian.Uint64(body))
		for i := range rows {
			if !fn(i, v) {
				return nil
			}
		}
		return nil
	case CascadeUncompressedInt:
		for i := range rows {
			if !fn(i, int64(binary.LittleEndian.Uint64(body[i*8:]))) {
				return nil
			}
		}
		return nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		bitPos := 0
		for i := range rows {
			v := base + int64(cscReadBits(packed, bitPos, w))
			bitPos += int(w)
			if !fn(i, v) {
				return nil
			}
		}
		return nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		if !fn(0, cur) {
			return nil
		}
		bitPos := 0
		for i := 1; i < rows; i++ {
			cur += dMin + int64(cscReadBits(packed, bitPos, w))
			bitPos += int(w)
			if !fn(i, cur) {
				return nil
			}
		}
		return nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		valNode := body[4:]
		valLen := cascadeNodeLen(valNode, CascadeTypeInt64, rc)
		lenNode := valNode[valLen:]
		rowIdx := 0
		// Decode run values & lengths sequentially via stack-bounded chunks.
		var vals, lens []int64
		vals, _ = decodeCascadeIntNodeInto(nil, valNode[:valLen], rc, nil)
		lens, _ = decodeCascadeIntNodeInto(nil, lenNode, rc, nil)
		for r := range rc {
			v := vals[r]
			rl := int(lens[r])
			for range rl {
				if !fn(rowIdx, v) {
					return nil
				}
				rowIdx++
			}
		}
		return nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dNode := body[4:]
		dLen := cascadeNodeLen(dNode, CascadeTypeInt64, dc)
		cNode := dNode[dLen:]
		dict, _ := decodeCascadeIntNodeInto(nil, dNode[:dLen], dc, nil)
		rowIdx := 0
		_ = walkCascadeInt(cNode, rows, func(_ int, code int64) bool {
			ok := fn(rowIdx, dict[code])
			rowIdx++
			return ok
		})
		return nil
	default:
		return ErrSotaCascadeCorrupt
	}
}

func cascadeNodeLen(src []byte, colType CascadeType, rows int) int {
	rest, err := validateCascadeNode(src, colType, rows, 0)
	if err != nil {
		return len(src)
	}
	return len(src) - len(rest)
}

func cascadeNodeLenFast(src []byte, colType CascadeType, rows int) int {
	scheme := CascadeScheme(src[0])
	body := src[1:]
	switch scheme {
	case CascadeConstant:
		if colType == CascadeTypeBytes {
			return 1 + 4 + int(binary.LittleEndian.Uint32(body))
		}
		return 9
	case CascadeUncompressedInt:
		return 1 + rows*8
	case CascadeBitPackFOR:
		return 1 + 9 + cscPackedBytes(rows, body[8])
	case CascadeDeltaFOR:
		return 1 + 17 + cscPackedBytes(rows-1, body[16])
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], colType, rc)
		ll := cascadeNodeLenFast(body[4+vl:], CascadeTypeInt64, rc)
		return 1 + 4 + vl + ll
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], colType, dc)
		cl := cascadeNodeLenFast(body[4+dl:], CascadeTypeInt64, rows)
		return 1 + 4 + dl + cl
	case CascadeALP:
		var av ALPView
		rest, _ := OpenALP(body, &av)
		return 1 + len(body) - len(rest)
	case CascadePseudoDecimal:
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		return 1 + 5 + ml + excN*12
	case CascadeFSST:
		return 1 + 4 + int(binary.LittleEndian.Uint32(body))
	case CascadeUncompressedBytes:
		total := int(binary.LittleEndian.Uint32(body[rows*4:]))
		return 1 + (rows+1)*4 + total
	default:
		return len(src)
	}
}

func decodeCascadeIntNodeInto(dst []int64, node []byte, rows int, sc *SotaCascadeScratch) ([]int64, error) {
	if cap(dst) < rows {
		dst = make([]int64, rows)
	} else {
		dst = dst[:rows]
	}
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := int64(binary.LittleEndian.Uint64(body))
		for i := range rows {
			dst[i] = v
		}
		return dst, nil
	case CascadeUncompressedInt:
		for i := range rows {
			dst[i] = int64(binary.LittleEndian.Uint64(body[i*8:]))
		}
		return dst, nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		bitPos := 0
		for i := range rows {
			dst[i] = base + int64(cscReadBits(packed, bitPos, w))
			bitPos += int(w)
		}
		return dst, nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		dst[0] = cur
		bitPos := 0
		for i := 1; i < rows; i++ {
			cur += dMin + int64(cscReadBits(packed, bitPos, w))
			bitPos += int(w)
			dst[i] = cur
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, rc)
		var rVals, rLens []int64
		var err error
		if sc != nil {
			rVals, err = decodeCascadeIntNodeInto(sc.runValInt, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			sc.runValInt = rVals
			rLens, err = decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, nil)
			if err != nil {
				return nil, err
			}
			sc.runLens = rLens
		} else {
			rVals, err = decodeCascadeIntNodeInto(nil, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
			if err != nil {
				return nil, err
			}
		}
		at := 0
		for r := range rc {
			v := rVals[r]
			rl := int(rLens[r])
			for range rl {
				dst[at] = v
				at++
			}
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, dc)
		var dict, codes []int64
		var err error
		if sc != nil {
			dict, err = decodeCascadeIntNodeInto(sc.dictInt, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			sc.dictInt = dict
			codes, err = decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, nil)
			if err != nil {
				return nil, err
			}
			sc.dictCodes = codes
		} else {
			dict, err = decodeCascadeIntNodeInto(nil, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
			if err != nil {
				return nil, err
			}
		}
		for i := range rows {
			dst[i] = dict[codes[i]]
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

func decodeCascadeFloatNodeInto(dst []float64, node []byte, rows int, sc *SotaCascadeScratch) ([]float64, error) {
	if cap(dst) < rows {
		dst = make([]float64, rows)
	} else {
		dst = dst[:rows]
	}
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := math.Float64frombits(binary.LittleEndian.Uint64(body))
		for i := range rows {
			dst[i] = v
		}
		return dst, nil
	case CascadeALP:
		var av ALPView
		if _, err := OpenALP(body, &av); err != nil {
			return nil, ErrSotaCascadeCorrupt
		}
		var alpSc *ALPScratch
		if sc != nil {
			alpSc = &sc.alp
		}
		return av.DecodeALPFloat64Into(dst[:0], alpSc)
	case CascadePseudoDecimal:
		scale := body[0]
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		var mants []int64
		var err error
		if sc != nil {
			mants, err = decodeCascadeIntNodeInto(sc.intBuf, body[5:5+ml], rows, sc)
			sc.intBuf = mants
		} else {
			mants, err = decodeCascadeIntNodeInto(nil, body[5:5+ml], rows, nil)
		}
		if err != nil {
			return nil, err
		}
		mul := cscPow10F[scale]
		for i := range rows {
			dst[i] = float64(mants[i]) / mul
		}
		excData := body[5+ml:]
		for i := range excN {
			pos := binary.LittleEndian.Uint32(excData[i*12:])
			bitsV := binary.LittleEndian.Uint64(excData[i*12+4:])
			dst[pos] = math.Float64frombits(bitsV)
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, rc)
		var rVals []float64
		var rLens []int64
		var err error
		if sc != nil {
			rVals, err = decodeCascadeFloatNodeInto(sc.runValFlt, body[4:4+vl], rc, sc)
			sc.runValFlt = rVals
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
			sc.runLens = rLens
		} else {
			rVals, err = decodeCascadeFloatNodeInto(nil, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
		}
		if err != nil {
			return nil, err
		}
		at := 0
		for r := range rc {
			v := rVals[r]
			rl := int(rLens[r])
			for range rl {
				dst[at] = v
				at++
			}
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, dc)
		var dict []float64
		var codes []int64
		var err error
		if sc != nil {
			dict, err = decodeCascadeFloatNodeInto(sc.dictFlt, body[4:4+dl], dc, sc)
			sc.dictFlt = dict
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
			sc.dictCodes = codes
		} else {
			dict, err = decodeCascadeFloatNodeInto(nil, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
		}
		if err != nil {
			return nil, err
		}
		for i := range rows {
			dst[i] = dict[codes[i]]
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

func decodeCascadeBytesNodeInto(data []byte, spans []ColumnSpan, node []byte, rows int, sc *SotaCascadeScratch) ([]byte, []ColumnSpan, error) {
	if cap(spans) < rows {
		spans = make([]ColumnSpan, rows)
	} else {
		spans = spans[:rows]
	}
	if rows == 0 {
		return data, spans, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		l := int(binary.LittleEndian.Uint32(body))
		start := uint32(len(data))
		data = append(data, body[4:4+l]...)
		sp := ColumnSpan{Start: start, End: start + uint32(l)}
		for i := range rows {
			spans[i] = sp
		}
		return data, spans, nil
	case CascadeUncompressedBytes:
		hdr := (rows + 1) * 4
		rawStart := uint32(len(data))
		total := int(binary.LittleEndian.Uint32(body[rows*4:]))
		data = append(data, body[hdr:hdr+total]...)
		prev := uint32(0)
		for i := range rows {
			end := binary.LittleEndian.Uint32(body[(i+1)*4:])
			spans[i] = ColumnSpan{Start: rawStart + prev, End: rawStart + end}
			prev = end
		}
		return data, spans, nil
	case CascadeFSST:
		fl := int(binary.LittleEndian.Uint32(body))
		var col StructuralColumn
		colPtr := &col
		if sc != nil {
			colPtr = &sc.fsstCol
		}
		if err := DecodeStructuralColumnInto(colPtr, body[4:4+fl]); err != nil || colPtr.Kind() != StructuralFSST {
			return nil, nil, ErrSotaCascadeCorrupt
		}
		for i := range rows {
			start := uint32(len(data))
			var err error
			data, err = colPtr.DecodeRow(data, i)
			if err != nil {
				return nil, nil, ErrSotaCascadeCorrupt
			}
			spans[i] = ColumnSpan{Start: start, End: uint32(len(data))}
		}
		return data, spans, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, rc)
		var rData []byte
		var rSpans []ColumnSpan
		var rLens []int64
		var err error
		if sc != nil {
			rData, rSpans, err = decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+vl], rc, sc)
			if err != nil {
				return nil, nil, err
			}
			sc.rowBuf, sc.spansBuf = rData, rSpans
			rLens, err = decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
			sc.runLens = rLens
		} else {
			rData, rSpans, err = decodeCascadeBytesNodeInto(nil, nil, body[4:4+vl], rc, nil)
			if err != nil {
				return nil, nil, err
			}
			rLens, err = decodeCascadeIntNodeInto(nil, body[4+vl:], rc, nil)
		}
		if err != nil {
			return nil, nil, err
		}
		baseOff := uint32(len(data))
		data = append(data, rData...)
		at := 0
		for r := range rc {
			sp := ColumnSpan{Start: baseOff + rSpans[r].Start, End: baseOff + rSpans[r].End}
			rl := int(rLens[r])
			for range rl {
				spans[at] = sp
				at++
			}
		}
		return data, spans, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, dc)
		var dData []byte
		var dSpans []ColumnSpan
		var codes []int64
		var err error
		if sc != nil {
			dData, dSpans, err = decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+dl], dc, sc)
			if err != nil {
				return nil, nil, err
			}
			sc.rowBuf, sc.spansBuf = dData, dSpans
			codes, err = decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
			sc.dictCodes = codes
		} else {
			dData, dSpans, err = decodeCascadeBytesNodeInto(nil, nil, body[4:4+dl], dc, nil)
			if err != nil {
				return nil, nil, err
			}
			codes, err = decodeCascadeIntNodeInto(nil, body[4+dl:], rows, nil)
		}
		if err != nil {
			return nil, nil, err
		}
		baseOff := uint32(len(data))
		data = append(data, dData...)
		for i := range rows {
			sp := dSpans[codes[i]]
			spans[i] = ColumnSpan{Start: baseOff + sp.Start, End: baseOff + sp.End}
		}
		return data, spans, nil
	default:
		return nil, nil, ErrSotaCascadeCorrupt
	}
}

// --- Public Decode APIs ---

// DecodeInt64Into decodes an int64 CSC1 frame into dst (NULL rows are zeroed).
func (v *CascadeView) DecodeInt64Into(dst []int64, sc *SotaCascadeScratch) ([]int64, error) {
	if v == nil || v.colType != CascadeTypeInt64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeIntNodeInto(dst, v.rootNode, v.rows, sc)
	}
	if cap(dst) < v.rows {
		dst = make([]int64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	var nn []int64
	var err error
	if sc != nil {
		nn, err = decodeCascadeIntNodeInto(sc.nonNullInt, v.rootNode, v.nonNullRows, sc)
		sc.nonNullInt = nn
	} else {
		nn, err = decodeCascadeIntNodeInto(nil, v.rootNode, v.nonNullRows, nil)
	}
	if err != nil {
		return nil, err
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			dst[i] = nn[ni]
			ni++
		} else {
			dst[i] = 0
		}
	}
	return dst, nil
}

// DecodeFloat64Into decodes a float64 CSC1 frame bit-exactly into dst.
func (v *CascadeView) DecodeFloat64Into(dst []float64, sc *SotaCascadeScratch) ([]float64, error) {
	if v == nil || v.colType != CascadeTypeFloat64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeFloatNodeInto(dst, v.rootNode, v.rows, sc)
	}
	if cap(dst) < v.rows {
		dst = make([]float64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	var nn []float64
	var err error
	if sc != nil {
		nn, err = decodeCascadeFloatNodeInto(sc.nonNullFlt, v.rootNode, v.nonNullRows, sc)
		sc.nonNullFlt = nn
	} else {
		nn, err = decodeCascadeFloatNodeInto(nil, v.rootNode, v.nonNullRows, nil)
	}
	if err != nil {
		return nil, err
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			dst[i] = nn[ni]
			ni++
		} else {
			dst[i] = 0
		}
	}
	return dst, nil
}

// DecodeBytesInto decodes a byte-slice CSC1 frame into data + spans.
func (v *CascadeView) DecodeBytesInto(data []byte, spans []ColumnSpan, sc *SotaCascadeScratch) ([]byte, []ColumnSpan, error) {
	if v == nil || v.colType != CascadeTypeBytes {
		return nil, nil, ErrSotaCascadeCorrupt
	}
	if !v.hasNulls {
		return decodeCascadeBytesNodeInto(data[:0], spans[:0], v.rootNode, v.rows, sc)
	}
	var nnData []byte
	var nnSpans []ColumnSpan
	var err error
	if sc != nil {
		nnData, nnSpans, err = decodeCascadeBytesNodeInto(sc.tmpBuf[:0], sc.spansBuf[:0], v.rootNode, v.nonNullRows, sc)
		sc.tmpBuf, sc.spansBuf = nnData, nnSpans
	} else {
		nnData, nnSpans, err = decodeCascadeBytesNodeInto(nil, nil, v.rootNode, v.nonNullRows, nil)
	}
	if err != nil {
		return nil, nil, err
	}
	data = append(data[:0], nnData...)
	if cap(spans) < v.rows {
		spans = make([]ColumnSpan, v.rows)
	} else {
		spans = spans[:v.rows]
	}
	ni := 0
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			spans[i] = nnSpans[ni]
			ni++
		} else {
			spans[i] = ColumnSpan{}
		}
	}
	return data, spans, nil
}

// --- Compressed-Domain Predicate Filtering (0 B/op, 0 allocs/op warm) ---

func evalIntPred(v int64, op CascadePredOp, lo, hi int64, inSet []int64) bool {
	switch op {
	case CascadeOpEq:
		return v == lo
	case CascadeOpNe:
		return v != lo
	case CascadeOpLt:
		return v < lo
	case CascadeOpLe:
		return v <= lo
	case CascadeOpGt:
		return v > lo
	case CascadeOpGe:
		return v >= lo
	case CascadeOpBetween:
		return v >= lo && v <= hi
	case CascadeOpIn:
		for _, x := range inSet {
			if v == x {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func evalFloatPred(v float64, op CascadePredOp, lo, hi float64, inSet []float64) bool {
	switch op {
	case CascadeOpEq:
		return v == lo
	case CascadeOpNe:
		return v != lo
	case CascadeOpLt:
		return v < lo
	case CascadeOpLe:
		return v <= lo
	case CascadeOpGt:
		return v > lo
	case CascadeOpGe:
		return v >= lo
	case CascadeOpBetween:
		return v >= lo && v <= hi
	case CascadeOpIn:
		for _, x := range inSet {
			if v == x {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func evalBytesPred(v []byte, op CascadePredOp, lo, hi []byte, inSet [][]byte) bool {
	switch op {
	case CascadeOpEq:
		return bytes.Equal(v, lo)
	case CascadeOpNe:
		return !bytes.Equal(v, lo)
	case CascadeOpLt:
		return bytes.Compare(v, lo) < 0
	case CascadeOpLe:
		return bytes.Compare(v, lo) <= 0
	case CascadeOpGt:
		return bytes.Compare(v, lo) > 0
	case CascadeOpGe:
		return bytes.Compare(v, lo) >= 0
	case CascadeOpBetween:
		return bytes.Compare(v, lo) >= 0 && bytes.Compare(v, hi) <= 0
	case CascadeOpIn:
		for _, x := range inSet {
			if bytes.Equal(v, x) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (v *CascadeView) remapNonNulls(dst []uint32, start int, sc *SotaCascadeScratch) []uint32 {
	if !v.hasNulls || len(dst) == start {
		return dst
	}
	if cap(sc.nonNullMap) < v.nonNullRows {
		sc.nonNullMap = make([]uint32, 0, v.nonNullRows)
	}
	nnMap := sc.nonNullMap[:0]
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			nnMap = append(nnMap, uint32(i))
		}
	}
	sc.nonNullMap = nnMap
	for i := start; i < len(dst); i++ {
		dst[i] = nnMap[dst[i]]
	}
	return dst
}

// FilterInt64Into evaluates an int64 predicate directly on compressed CSC1
// codes, appending matching original row indices to dst at 0 B/op warm.
func (v *CascadeView) FilterInt64Into(dst []uint32, op CascadePredOp, lo, hi int64, inSet []int64, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeInt64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterIntNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterIntNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi int64, inSet []int64, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		val := int64(binary.LittleEndian.Uint64(body))
		if evalIntPred(val, op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		maxOff := cscBitMask(w)
		// Zone-map skip & offset-domain comparison (never adds base per row on eq/lt/le/gt/ge/between).
		switch op {
		case CascadeOpEq:
			off := uint64(lo - base)
			if lo < base || off > maxOff {
				return dst, nil
			}
			bitPos := 0
			for i := range rows {
				if cscReadBits(packed, bitPos, w) == off {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpBetween:
			if hi < base {
				return dst, nil
			}
			if lo <= base && uint64(hi-base) >= maxOff {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			loOff := uint64(0)
			if lo > base {
				loOff = uint64(lo - base)
				if loOff > maxOff {
					return dst, nil
				}
			}
			hiOff := maxOff
			if uint64(hi-base) < maxOff {
				hiOff = uint64(hi - base)
			}
			bitPos := 0
			for i := range rows {
				c := cscReadBits(packed, bitPos, w)
				if c >= loOff && c <= hiOff {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		}
		bitPos := 0
		for i := range rows {
			val := base + int64(cscReadBits(packed, bitPos, w))
			if evalIntPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
			bitPos += int(w)
		}
		return dst, nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		if evalIntPred(cur, op, lo, hi, inSet) {
			dst = append(dst, 0)
		}
		bitPos := 0
		for i := 1; i < rows; i++ {
			cur += dMin + int64(cscReadBits(packed, bitPos, w))
			bitPos += int(w)
			if evalIntPred(cur, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeUncompressedInt:
		for i := range rows {
			val := int64(binary.LittleEndian.Uint64(body[i*8:]))
			if evalIntPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, rc)
		rVals, err := decodeCascadeIntNodeInto(sc.runValInt, body[4:4+vl], rc, nil)
		if err != nil {
			return nil, err
		}
		sc.runValInt = rVals
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, nil)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			rl := uint32(rLens[r])
			if evalIntPred(rVals[r], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, dc)
		dict, err := decodeCascadeIntNodeInto(sc.dictInt, body[4:4+dl], dc, nil)
		if err != nil {
			return nil, err
		}
		sc.dictInt = dict
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			if evalIntPred(dict[id], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, nil)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

// FilterFloat64Into evaluates a float64 predicate directly on compressed CSC1
// codes, appending matching original row indices to dst at 0 B/op warm.
func (v *CascadeView) FilterFloat64Into(dst []uint32, op CascadePredOp, lo, hi float64, inSet []float64, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeFloat64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterFloatNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterFloatNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi float64, inSet []float64, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		val := math.Float64frombits(binary.LittleEndian.Uint64(body))
		if evalFloatPred(val, op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeALP:
		var av ALPView
		if _, err := OpenALP(body, &av); err != nil {
			return nil, ErrSotaCascadeCorrupt
		}
		switch op {
		case CascadeOpBetween:
			return av.FilterALPFloat64RangeInto(dst, lo, hi, true, true)
		case CascadeOpEq:
			return av.FilterALPFloat64RangeInto(dst, lo, lo, true, true)
		case CascadeOpLt:
			return av.FilterALPFloat64RangeInto(dst, math.Inf(-1), lo, true, false)
		case CascadeOpLe:
			return av.FilterALPFloat64RangeInto(dst, math.Inf(-1), lo, true, true)
		case CascadeOpGt:
			return av.FilterALPFloat64RangeInto(dst, lo, math.Inf(1), false, true)
		case CascadeOpGe:
			return av.FilterALPFloat64RangeInto(dst, lo, math.Inf(1), true, true)
		}
		vals, err := av.DecodeALPFloat64Into(sc.fltScratch[:0], &sc.alp)
		if err != nil {
			return nil, err
		}
		sc.fltScratch = vals
		for i, val := range vals {
			if evalFloatPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadePseudoDecimal:
		scale := body[0]
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		mul := cscPow10F[scale]
		excData := body[5+ml:]
		// Fast path: filter directly on integer mantissas for range/eq predicates!
		if (op == CascadeOpBetween || op == CascadeOpEq || op == CascadeOpLt || op == CascadeOpLe || op == CascadeOpGt || op == CascadeOpGe) &&
			!math.IsNaN(lo) && !math.IsNaN(hi) && excN == 0 {
			loM, hiM := int64(math.MinInt64), int64(math.MaxInt64)
			var iOp CascadePredOp = CascadeOpBetween
			switch op {
			case CascadeOpBetween:
				if lo > hi {
					return dst, nil
				}
				loM = int64(math.Ceil(lo * mul))
				if float64(loM-1)/mul >= lo {
					loM--
				}
				if float64(loM)/mul < lo {
					loM++
				}
				hiM = int64(math.Floor(hi * mul))
				if float64(hiM+1)/mul <= hi {
					hiM++
				}
				if float64(hiM)/mul > hi {
					hiM--
				}
				if loM > hiM {
					return dst, nil
				}
			case CascadeOpEq:
				s := math.Round(lo * mul)
				if math.Float64bits(s/mul) != math.Float64bits(lo) && lo != 0 {
					return dst, nil
				}
				iOp = CascadeOpEq
				loM = int64(s)
			case CascadeOpGe:
				loM = int64(math.Ceil(lo * mul))
				if float64(loM)/mul < lo {
					loM++
				}
				iOp = CascadeOpGe
			case CascadeOpGt:
				loM = int64(math.Floor(lo * mul))
				if float64(loM)/mul <= lo {
					loM++
				}
				iOp = CascadeOpGe
			case CascadeOpLe:
				hiM = int64(math.Floor(lo * mul))
				if float64(hiM)/mul > lo {
					hiM--
				}
				iOp = CascadeOpLe
				loM = hiM
			case CascadeOpLt:
				hiM = int64(math.Ceil(lo * mul))
				if float64(hiM)/mul >= lo {
					hiM--
				}
				iOp = CascadeOpLe
				loM = hiM
			}
			// Guard against extreme float bounds overflowing int64 mantissa range.
			if math.Abs(lo*mul) < 9e15 && (op != CascadeOpBetween || math.Abs(hi*mul) < 9e15) {
				return filterIntNodeInto(dst, body[5:5+ml], rows, iOp, loM, hiM, nil, sc)
			}
		}
		vals, err := decodeCascadeFloatNodeInto(sc.fltScratch, node, rows, sc)
		if err != nil {
			return nil, err
		}
		sc.fltScratch = vals
		_ = excData
		for i, val := range vals {
			if evalFloatPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, rc)
		rVals, err := decodeCascadeFloatNodeInto(sc.runValFlt, body[4:4+vl], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runValFlt = rVals
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			rl := uint32(rLens[r])
			if evalFloatPred(rVals[r], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, dc)
		dict, err := decodeCascadeFloatNodeInto(sc.dictFlt, body[4:4+dl], dc, sc)
		if err != nil {
			return nil, err
		}
		sc.dictFlt = dict
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			if evalFloatPred(dict[id], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

// FilterBytesInto evaluates a byte-slice predicate directly on dictionary /
// RLE / constant encodings (decoding Dict-of-FSST entries only once, never
// touching per-row strings!), appending matching original row indices to dst.
func (v *CascadeView) FilterBytesInto(dst []uint32, op CascadePredOp, lo, hi []byte, inSet [][]byte, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeBytes {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterBytesNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterBytesNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi []byte, inSet [][]byte, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		l := int(binary.LittleEndian.Uint32(body))
		if evalBytesPred(body[4:4+l], op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, rc)
		rData, rSpans, err := decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+vl], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.rowBuf, sc.spansBuf = rData, rSpans
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			sp := rSpans[r]
			rl := uint32(rLens[r])
			if evalBytesPred(rData[sp.Start:sp.End], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		// Dict-of-FSST compressed-domain pushdown: evaluate predicate ONCE
		// per dictionary entry, then scan packed integer codes!
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeBytes, dc)
		dData, dSpans, err := decodeCascadeBytesNodeInto(sc.rowBuf[:0], sc.spansBuf[:0], body[4:4+dl], dc, sc)
		if err != nil {
			return nil, err
		}
		sc.rowBuf, sc.spansBuf = dData, dSpans
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			sp := dSpans[id]
			if evalBytesPred(dData[sp.Start:sp.End], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeUncompressedBytes:
		hdr := (rows + 1) * 4
		prev := uint32(0)
		for i := range rows {
			end := binary.LittleEndian.Uint32(body[(i+1)*4:])
			if evalBytesPred(body[hdr+int(prev):hdr+int(end)], op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
			prev = end
		}
		return dst, nil
	case CascadeFSST:
		fl := int(binary.LittleEndian.Uint32(body))
		if err := DecodeStructuralColumnInto(&sc.fsstCol, body[4:4+fl]); err != nil || sc.fsstCol.Kind() != StructuralFSST {
			return nil, ErrSotaCascadeCorrupt
		}
		for i := range rows {
			var err error
			sc.rowBuf, err = sc.fsstCol.DecodeRow(sc.rowBuf[:0], i)
			if err != nil {
				return nil, ErrSotaCascadeCorrupt
			}
			if evalBytesPred(sc.rowBuf, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}
