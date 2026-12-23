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

// SotaCascadeScratch owns reusable pointer-free scratch buffers so encode, decode,
// and compressed-domain filter run at 0 B/op, 0 allocs/op warm.
type SotaCascadeScratch struct {
	intBuf       []int64
	deltaBuf     []int64
	runValInt    []int64
	runValFlt    []float64
	runValByt    [][]byte
	runLens      []int64
	dictInt      []int64
	dictFlt      []float64
	dictByt      [][]byte
	dictCodes    []int64
	dictBits     []uint64
	dictHashKey  []uint64
	dictHashVal  []int32
	excPos       []uint32
	excBits      []uint64
	packBuf      []uint64
	nonNullInt   []int64
	nonNullFlt   []float64
	nonNullByt   [][]byte
	nonNullMap   []uint32
	fltScratch   []float64
	rowBuf       []byte
	spansBuf     []ColumnSpan
	nnDataBuf    []byte
	nnSpansBuf   []ColumnSpan
	depthRowBuf  [cscMaxDepth + 4][]byte
	depthSpanBuf [cscMaxDepth + 4][]ColumnSpan
	depthLensBuf [cscMaxDepth + 4][]int64
	selBuf       []uint32
	alp          ALPScratch
	fsst         fsstScratch
	fsstCol      StructuralColumn
	nodeBufA     []byte
	nodeBufB     []byte
	depthBuf     [cscMaxDepth + 4][]byte
	tmpBuf       []byte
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
		fh := cascadeFNV1a(r)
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
	crc := crc32.Checksum(out[:off], cascadeCRCTable)
	binary.LittleEndian.PutUint32(out[off:], crc)
	return dst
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
