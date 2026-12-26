package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// ALP1 implements Adaptive Lossless Floating-Point and Exact Decimal Spelling
// compression (SIGMOD 2024 ALP) as a self-delimiting, fail-closed, optionally
// CRC32C-checked columnar format with zero-alloc encode/decode/range-filter.
//
// Header (16 bytes, little-endian):
//
//	magic("ALP1", 4B) | version(u8=1) | mode(u8) | flags(u8) | reserved(u8=0) |
//	rows(u32) | body_len(u32)
//
// When flags & alpFlagHasCRC != 0, a 4-byte Castagnoli CRC32C over header+body
// immediately follows the body.
const (
	alpMagic0   = 'A'
	alpMagic1   = 'L'
	alpMagic2   = 'P'
	alpMagic3   = '1'
	alpVersion  = 1
	alpHdrLen   = 16
	alpCRCLen   = 4
	alpMaxRows  = 1 << 24
	alpMaxExp   = 18
	alpMaxScale = 18

	alpFlagHasCRC = 1 << 0
)

// ALPMode identifies the internal lossless encoding chosen inside an ALP1 block.
type ALPMode uint8

const (
	// ALPModeFloat64Raw stores raw little-endian IEEE-754 float64 values.
	ALPModeFloat64Raw ALPMode = iota
	// ALPModeFloat64FOR stores ALP-scaled int64 values with FOR bit-packing.
	ALPModeFloat64FOR
	// ALPModeFloat64Delta stores ALP-scaled int64 values with FOR-delta packing.
	ALPModeFloat64Delta
	// ALPModeDecimalRaw stores length-prefixed exact raw JSON decimal spellings.
	ALPModeDecimalRaw
	// ALPModeDecimalFOR stores exact decimal mantissas with FOR bit-packing.
	ALPModeDecimalFOR
	// ALPModeDecimalDelta stores exact decimal mantissas with FOR-delta packing.
	ALPModeDecimalDelta
)

// ALPDecimal represents the exact decimal number Mant * 10^(-Scale).
type ALPDecimal struct {
	Mant  int64
	Scale uint8
}

var (
	// ErrALPCorrupt reports a malformed, truncated, or CRC-mismatched ALP1 block.
	ErrALPCorrupt = errors.New("storeio: corrupt ALP1 block")
	// ErrALPWrongMode reports calling a float64 op on a decimal block or vice versa.
	ErrALPWrongMode = errors.New("storeio: ALP1 mode mismatch")
)

var (
	alpCastagnoli = crc32c.Table
	alpPow10      = [19]float64{
		1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
		1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
	}
	alpIntPow10 = [19]int64{
		1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
		10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
		1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000, 1_000_000_000_000_000_000,
	}
)

const alpMaxExactInt float64 = 1 << 53 // 9007199254740992

// ALPScratch holds reusable workspace buffers so repeated encode and decode
// calls perform zero heap allocations warm.
type ALPScratch struct {
	encoded  []int64
	deltas   []int64
	excPos   []uint32
	excBits  []uint64
	excBytes []byte
	excLens  []uint16
	packed   []byte
	bestBuf  []byte
	candBuf  []byte
	scaleCnt [alpMaxScale + 2]int
	decWork  []int64
}

// ALPView is a strictly validated, zero-alloc view over an encoded ALP1 block.
type ALPView struct {
	mode     ALPMode
	flags    uint8
	rows     int
	exp      uint8
	fac      uint8
	scale    uint8
	width    uint8
	posWidth uint8 // 2 when rows <= 65536, else 4
	base     int64
	dBase    int64
	minVal   int64
	maxVal   int64
	excCount int
	packed   []byte
	excPos   []byte
	excBits  []byte // float64 modes: excCount * 8
	excLens  []byte // decimal modes: excCount * 2
	excData  []byte // decimal modes: concatenated raw spellings
	raw      []byte // full body slice
}

// Mode returns the ALP1 encoding mode.
func (v *ALPView) Mode() ALPMode { return v.mode }

// Rows returns the row count.
func (v *ALPView) Rows() int { return v.rows }

// Exceptions returns the exception count stored outside the integer array.
func (v *ALPView) Exceptions() int { return v.excCount }

// Scale returns the dominant decimal scale (decimal modes) or exp (float64 modes).
func (v *ALPView) Scale() uint8 {
	if v.mode >= ALPModeDecimalRaw {
		return v.scale
	}
	return v.exp
}

func alpReconstruct(q int64, exp, fac uint8) float64 {
	f := float64(q)
	if fac > 0 {
		f *= alpPow10[fac]
	}
	if exp > 0 {
		f /= alpPow10[exp]
	}
	return f
}

func alpEncodeOne(v float64, exp, fac uint8) (int64, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	scaled := v
	if exp > 0 {
		scaled *= alpPow10[exp]
	}
	if fac > 0 {
		scaled /= alpPow10[fac]
	}
	if math.IsNaN(scaled) || math.IsInf(scaled, 0) || scaled < -alpMaxExactInt || scaled > alpMaxExactInt {
		return 0, false
	}
	q := int64(math.RoundToEven(scaled))
	if math.Float64bits(alpReconstruct(q, exp, fac)) != math.Float64bits(v) {
		return 0, false
	}
	return q, true
}

func alpChooseBestExpFac(vals []float64) (bestExp, bestFac uint8, ok bool) {
	n := len(vals)
	if n == 0 {
		return 0, 0, false
	}
	// Sample up to 64 evenly spaced rows (matching SIGMOD 2024 ALP sampling).
	const sampleCap = 64
	step := max(1, n/sampleCap)
	bestExc := n + 1
	bestWidth := 65
	bestFound := false
	for exp := uint8(0); exp <= 12; exp++ {
		for fac := uint8(0); fac <= exp; fac++ {
			exc := 0
			sampled := 0
			var mn, mx int64
			hasVal := false
			for i := 0; i < n; i += step {
				sampled++
				q, good := alpEncodeOne(vals[i], exp, fac)
				if !good {
					exc++
					continue
				}
				if !hasVal {
					mn, mx = q, q
					hasVal = true
				} else {
					if q < mn {
						mn = q
					}
					if q > mx {
						mx = q
					}
				}
			}
			// Skip combinations with >50% exceptions on sample.
			if !hasVal || exc*2 > sampled {
				continue
			}
			span := uint64(mx) - uint64(mn)
			w := bits.Len64(span)
			// Score: estimated total bits per sampled value.
			if !bestFound || exc < bestExc || (exc == bestExc && (w < bestWidth || (w == bestWidth && exp < bestExp))) {
				bestExc = exc
				bestWidth = w
				bestExp = exp
				bestFac = fac
				bestFound = true
			}
			if exc == 0 && w <= 24 {
				// Early exit only after checking fac for this exp; prefer smallest exp with 0 exc.
				return exp, fac, true
			}
		}
	}
	return bestExp, bestFac, bestFound
}

func alpPosWidth(rows int) uint8 {
	if rows <= 65536 {
		return 2
	}
	return 4
}

func appendALPHeader(dst []byte, mode ALPMode, flags uint8, rows, bodyLen int) int {
	start := len(dst)
	dst = append(dst, alpMagic0, alpMagic1, alpMagic2, alpMagic3, alpVersion, byte(mode), flags, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rows))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(bodyLen))
	return start
}

func finalizeALPFrame(dst []byte, start int, mode ALPMode, flags uint8, rows int, body []byte) []byte {
	dst = dst[:start]
	dst = slices.Grow(dst, alpHdrLen+len(body)+alpCRCLen)
	dst = append(dst, alpMagic0, alpMagic1, alpMagic2, alpMagic3, alpVersion, byte(mode), flags, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rows))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = append(dst, body...)
	if flags&alpFlagHasCRC != 0 {
		sum := crc32.Checksum(dst[start:start+alpHdrLen+len(body)], alpCastagnoli)
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}
	return dst
}

// EncodeALPFloat64Into encodes vals losslessly into dst using ALP1 (choosing the
// smallest among FOR, FOR-delta, and raw IEEE-754). Bit-for-bit exact including
// -0.0, NaN payloads, ±Inf, and subnormals. Zero heap allocations warm.
func EncodeALPFloat64Into(dst []byte, vals []float64, withCRC bool, scratch *ALPScratch) ([]byte, ALPMode) {
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	var flags uint8
	if withCRC {
		flags = alpFlagHasCRC
	}
	n := len(vals)
	start := len(dst)
	if n == 0 {
		return finalizeALPFrame(dst, start, ALPModeFloat64Raw, flags, 0, nil), ALPModeFloat64Raw
	}

	rawLen := n * 8
	bestMode := ALPModeFloat64Raw
	bestLen := rawLen

	if exp, fac, ok := alpChooseBestExpFac(vals); ok {
		enc := alpGrowI64(scratch.encoded, n)
		scratch.encoded = enc
		scratch.excPos = scratch.excPos[:0]
		scratch.excBits = scratch.excBits[:0]
		var mn, mx int64
		hasValid := false
		for i, v := range vals {
			q, good := alpEncodeOne(v, exp, fac)
			if !good {
				scratch.excPos = append(scratch.excPos, uint32(i))
				scratch.excBits = append(scratch.excBits, math.Float64bits(v))
				continue
			}
			enc[i] = q
			if !hasValid {
				mn, mx = q, q
				hasValid = true
			} else {
				if q < mn {
					mn = q
				}
				if q > mx {
					mx = q
				}
			}
		}
		if hasValid {
			// Replace exception slots with mn so packed delta range stays minimal.
			for _, p := range scratch.excPos {
				enc[p] = mn
			}
			pw := alpPosWidth(n)
			excCount := len(scratch.excPos)

			// Candidate 1: FOR bitpacking.
			span := uint64(mx) - uint64(mn)
			bwFOR := bits.Len64(span)
			if bwFOR < 64 {
				packedLen := columnbatch.PackedByteLen(n, bwFOR)
				hdr := 1 + 1 + 1 + 4 + 8 + 8 + 8 // exp,fac,width,excCount,base,min,max
				candLen := hdr + packedLen + excCount*(int(pw)+8)
				if candLen < bestLen {
					buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
					buf = append(buf, exp, fac, uint8(bwFOR))
					buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
					scratch.packed = alpGrowBytes(scratch.packed, packedLen)
					buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], enc, mn, bwFOR)...)
					buf = appendALPFloatExc(buf, scratch.excPos, scratch.excBits, pw)
					scratch.bestBuf = buf
					bestMode = ALPModeFloat64FOR
					bestLen = len(buf)
				}
			}

			// Candidate 2: FOR-delta bitpacking (wins on monotonic sensors/prices).
			if n >= 2 {
				deltas := alpGrowI64(scratch.deltas, n-1)
				scratch.deltas = deltas
				first := enc[0]
				prev := first
				var dmn, dmx int64
				overflow := false
				for i := 1; i < n; i++ {
					d := enc[i] - prev
					prev = enc[i]
					deltas[i-1] = d
					if i == 1 {
						dmn, dmx = d, d
					} else {
						if d < dmn {
							dmn = d
						}
						if d > dmx {
							dmx = d
						}
					}
				}
				dspan := uint64(dmx) - uint64(dmn)
				bwDelta := bits.Len64(dspan)
				if !overflow && bwDelta < 64 {
					packedLen := columnbatch.PackedByteLen(n-1, bwDelta)
					hdr := 1 + 1 + 1 + 4 + 8 + 8 + 8 + 8 // exp,fac,width,excCount,base,dBase,min,max
					candLen := hdr + packedLen + excCount*(int(pw)+8)
					if candLen < bestLen {
						buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
						buf = append(buf, exp, fac, uint8(bwDelta))
						buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(first))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(dmn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
						scratch.packed = alpGrowBytes(scratch.packed, packedLen)
						buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], deltas, dmn, bwDelta)...)
						buf = appendALPFloatExc(buf, scratch.excPos, scratch.excBits, pw)
						scratch.bestBuf = buf
						bestMode = ALPModeFloat64Delta
						bestLen = len(buf)
					}
				}
			}
		}
	}

	if bestMode == ALPModeFloat64Raw {
		buf := alpGrowBytes(scratch.bestBuf, rawLen)[:rawLen]
		for i, v := range vals {
			binary.LittleEndian.PutUint64(buf[i*8:], math.Float64bits(v))
		}
		scratch.bestBuf = buf
		return finalizeALPFrame(dst, start, ALPModeFloat64Raw, flags, n, buf), ALPModeFloat64Raw
	}
	return finalizeALPFrame(dst, start, bestMode, flags, n, scratch.bestBuf), bestMode
}

func appendALPFloatExc(dst []byte, pos []uint32, bitsArr []uint64, pw uint8) []byte {
	if pw == 2 {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(p))
		}
	} else {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint32(dst, p)
		}
	}
	for _, b := range bitsArr {
		dst = binary.LittleEndian.AppendUint64(dst, b)
	}
	return dst
}

// OpenALP parses and strictly validates an ALP1 block into caller-owned v with
// zero heap allocations. Rejects bad magic/version/flags, unknown modes,
// truncation, trailing bytes, CRC mismatch, unsorted/duplicate exception
// indices, width >= 64, and out-of-range exp/fac/scale.
func OpenALP(src []byte, dst *ALPView) (rest []byte, err error) {
	if dst == nil || len(src) < alpHdrLen ||
		src[0] != alpMagic0 || src[1] != alpMagic1 || src[2] != alpMagic2 || src[3] != alpMagic3 ||
		src[4] != alpVersion || src[7] != 0 {
		return nil, ErrALPCorrupt
	}
	mode := ALPMode(src[5])
	flags := src[6]
	if flags&^alpFlagHasCRC != 0 {
		return nil, ErrALPCorrupt
	}
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	bodyLenU := binary.LittleEndian.Uint32(src[12:16])
	if rowsU > alpMaxRows {
		return nil, ErrALPCorrupt
	}
	totalLen := uint64(alpHdrLen) + uint64(bodyLenU)
	if flags&alpFlagHasCRC != 0 {
		totalLen += alpCRCLen
	}
	if totalLen > uint64(len(src)) {
		return nil, ErrALPCorrupt
	}
	if flags&alpFlagHasCRC != 0 {
		want := binary.LittleEndian.Uint32(src[alpHdrLen+int(bodyLenU) : int(totalLen)])
		got := crc32.Checksum(src[:alpHdrLen+int(bodyLenU)], alpCastagnoli)
		if got != want {
			return nil, ErrALPCorrupt
		}
	}
	body := src[alpHdrLen : alpHdrLen+int(bodyLenU) : alpHdrLen+int(bodyLenU)]
	rows := int(rowsU)
	v := ALPView{
		mode:     mode,
		flags:    flags,
		rows:     rows,
		posWidth: alpPosWidth(rows),
		raw:      body,
	}

	switch mode {
	case ALPModeFloat64Raw:
		if uint64(rows)*8 != uint64(len(body)) {
			return nil, ErrALPCorrupt
		}
	case ALPModeFloat64FOR, ALPModeFloat64Delta:
		if rows == 0 {
			return nil, ErrALPCorrupt
		}
		isDelta := mode == ALPModeFloat64Delta
		if isDelta && rows < 2 {
			return nil, ErrALPCorrupt
		}
		hdr := 27 // exp(1)+fac(1)+width(1)+excCount(4)+base(8)+min(8)+max(8)=31
		if isDelta {
			hdr = 39 // +dBase(8)
		} else {
			hdr = 31
		}
		if len(body) < hdr {
			return nil, ErrALPCorrupt
		}
		v.exp = body[0]
		v.fac = body[1]
		v.width = body[2]
		excCountU := binary.LittleEndian.Uint32(body[3:7])
		if v.exp > alpMaxExp || v.fac > v.exp || v.width >= 64 || uint64(excCountU) > uint64(rows) {
			return nil, ErrALPCorrupt
		}
		v.excCount = int(excCountU)
		v.base = int64(binary.LittleEndian.Uint64(body[7:15]))
		off := 15
		if isDelta {
			v.dBase = int64(binary.LittleEndian.Uint64(body[off : off+8]))
			off += 8
		}
		v.minVal = int64(binary.LittleEndian.Uint64(body[off : off+8]))
		v.maxVal = int64(binary.LittleEndian.Uint64(body[off+8 : off+16]))
		off += 16
		if v.minVal > v.maxVal {
			return nil, ErrALPCorrupt
		}
		count := rows
		if isDelta {
			count = rows - 1
		}
		packedLen := columnbatch.PackedByteLen(count, int(v.width))
		excPosLen := uint64(v.excCount) * uint64(v.posWidth)
		excBitsLen := uint64(v.excCount) * 8
		if uint64(off)+uint64(packedLen)+excPosLen+excBitsLen != uint64(len(body)) {
			return nil, ErrALPCorrupt
		}
		v.packed = body[off : off+packedLen]
		off += packedLen
		v.excPos = body[off : off+int(excPosLen)]
		off += int(excPosLen)
		v.excBits = body[off : off+int(excBitsLen)]
		if !validateExcPositions(v.excPos, v.excCount, rows, v.posWidth) {
			return nil, ErrALPCorrupt
		}
	case ALPModeDecimalRaw:
		off := 0
		for range rows {
			if off+2 > len(body) {
				return nil, ErrALPCorrupt
			}
			l := int(binary.LittleEndian.Uint16(body[off : off+2]))
			off += 2
			if l > len(body)-off {
				return nil, ErrALPCorrupt
			}
			off += l
		}
		if off != len(body) {
			return nil, ErrALPCorrupt
		}
	case ALPModeDecimalFOR, ALPModeDecimalDelta:
		if rows == 0 {
			return nil, ErrALPCorrupt
		}
		isDelta := mode == ALPModeDecimalDelta
		if isDelta && rows < 2 {
			return nil, ErrALPCorrupt
		}
		hdr := 30 // scale(1)+width(1)+excCount(4)+base(8)+min(8)+max(8)
		if isDelta {
			hdr = 38 // +dBase(8)
		}
		if len(body) < hdr {
			return nil, ErrALPCorrupt
		}
		v.scale = body[0]
		v.width = body[1]
		excCountU := binary.LittleEndian.Uint32(body[2:6])
		if v.scale > alpMaxScale || v.width >= 64 || uint64(excCountU) > uint64(rows) {
			return nil, ErrALPCorrupt
		}
		v.excCount = int(excCountU)
		v.base = int64(binary.LittleEndian.Uint64(body[6:14]))
		off := 14
		if isDelta {
			v.dBase = int64(binary.LittleEndian.Uint64(body[off : off+8]))
			off += 8
		}
		v.minVal = int64(binary.LittleEndian.Uint64(body[off : off+8]))
		v.maxVal = int64(binary.LittleEndian.Uint64(body[off+8 : off+16]))
		off += 16
		if v.minVal > v.maxVal {
			return nil, ErrALPCorrupt
		}
		count := rows
		if isDelta {
			count = rows - 1
		}
		packedLen := columnbatch.PackedByteLen(count, int(v.width))
		excPosLen := uint64(v.excCount) * uint64(v.posWidth)
		excLensLen := uint64(v.excCount) * 2
		if uint64(off)+uint64(packedLen)+excPosLen+excLensLen > uint64(len(body)) {
			return nil, ErrALPCorrupt
		}
		v.packed = body[off : off+packedLen]
		off += packedLen
		v.excPos = body[off : off+int(excPosLen)]
		off += int(excPosLen)
		v.excLens = body[off : off+int(excLensLen)]
		off += int(excLensLen)
		v.excData = body[off:]
		if !validateExcPositions(v.excPos, v.excCount, rows, v.posWidth) {
			return nil, ErrALPCorrupt
		}
		sum := uint64(0)
		for i := range v.excCount {
			sum += uint64(binary.LittleEndian.Uint16(v.excLens[i*2:]))
		}
		if sum != uint64(len(v.excData)) {
			return nil, ErrALPCorrupt
		}
	default:
		return nil, ErrALPCorrupt
	}

	*dst = v
	return src[int(totalLen):], nil
}

func validateExcPositions(posBytes []byte, excCount, rows int, pw uint8) bool {
	var prev uint32
	for i := range excCount {
		var p uint32
		if pw == 2 {
			p = uint32(binary.LittleEndian.Uint16(posBytes[i*2:]))
		} else {
			p = binary.LittleEndian.Uint32(posBytes[i*4:])
		}
		if int(p) >= rows || (i > 0 && p <= prev) {
			return false
		}
		prev = p
	}
	return true
}

func (v *ALPView) excPosAt(i int) uint32 {
	if v.posWidth == 2 {
		return uint32(binary.LittleEndian.Uint16(v.excPos[i*2:]))
	}
	return binary.LittleEndian.Uint32(v.excPos[i*4:])
}

// DecodeALPFloat64Into decodes all float64 values into dst (reusing capacity)
// using SIMD kernels when GOEXPERIMENT=simd is active. Zero allocs warm.
func (v *ALPView) DecodeALPFloat64Into(dst []float64, scratch *ALPScratch) ([]float64, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return dst[:0], ErrALPWrongMode
	}
	n := v.rows
	if cap(dst) < n {
		dst = make([]float64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		return dst, nil
	}
	if v.mode == ALPModeFloat64Raw {
		for i := range n {
			dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:]))
		}
		return dst, nil
	}
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	work := alpGrowI64(scratch.decWork, n)
	scratch.decWork = work
	if v.mode == ALPModeFloat64FOR {
		columnbatch.UnpackFORInt64(work, v.packed, v.base, int(v.width))
	} else {
		work[0] = v.base
		columnbatch.UnpackFORInt64(work[1:], v.packed, v.dBase, int(v.width))
		for i := 1; i < n; i++ {
			work[i] += work[i-1]
		}
	}
	alpInt64ToFloat64Impl(dst, work, v.exp, v.fac)
	for i := range v.excCount {
		p := v.excPosAt(i)
		dst[p] = math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
	}
	return dst, nil
}

func alpInt64ToFloat64Scalar(dst []float64, src []int64, exp, fac uint8) {
	switch {
	case exp == 0 && fac == 0:
		for i, q := range src {
			dst[i] = float64(q)
		}
	case fac == 0:
		d := alpPow10[exp]
		for i, q := range src {
			dst[i] = float64(q) / d
		}
	case exp == 0:
		m := alpPow10[fac]
		for i, q := range src {
			dst[i] = float64(q) * m
		}
	default:
		m := alpPow10[fac]
		d := alpPow10[exp]
		for i, q := range src {
			dst[i] = float64(q) * m / d
		}
	}
}

func alpSatisfiesLo(x, lo float64, incl bool) bool {
	if math.IsNaN(x) {
		return false
	}
	return x > lo || (incl && x == lo)
}

func alpSatisfiesHi(x, hi float64, incl bool) bool {
	if math.IsNaN(x) {
		return false
	}
	return x < hi || (incl && x == hi)
}

func alpInFloatRange(x, lo, hi float64, loIncl, hiIncl bool) bool {
	return alpSatisfiesLo(x, lo, loIncl) && alpSatisfiesHi(x, hi, hiIncl)
}

func (v *ALPView) floatRangeIntBounds(lo, hi float64, loIncl, hiIncl bool) (qLo, qHi int64, all, none bool) {
	if math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, 0, false, true
	}
	minRec := alpReconstruct(v.minVal, v.exp, v.fac)
	maxRec := alpReconstruct(v.maxVal, v.exp, v.fac)
	if !alpSatisfiesLo(maxRec, lo, loIncl) || !alpSatisfiesHi(minRec, hi, hiIncl) {
		return 0, 0, false, true
	}
	if alpSatisfiesLo(minRec, lo, loIncl) && alpSatisfiesHi(maxRec, hi, hiIncl) {
		return v.minVal, v.maxVal, true, false
	}
	// Estimate qLo / qHi using scaled float bounds, then tighten strictly with alpReconstruct.
	est := func(x float64) float64 {
		if v.exp > 0 {
			x *= alpPow10[v.exp]
		}
		if v.fac > 0 {
			x /= alpPow10[v.fac]
		}
		return x
	}
	if alpSatisfiesLo(minRec, lo, loIncl) {
		qLo = v.minVal
	} else {
		f := est(lo)
		switch {
		case math.IsInf(f, -1) || f <= float64(v.minVal):
			qLo = v.minVal
		case math.IsInf(f, 1) || f >= float64(v.maxVal):
			qLo = v.maxVal
		default:
			qLo = int64(math.Floor(f))
		}
		if qLo < v.minVal {
			qLo = v.minVal
		}
		for steps := 0; qLo <= v.maxVal && !alpSatisfiesLo(alpReconstruct(qLo, v.exp, v.fac), lo, loIncl); steps++ {
			if qLo == math.MaxInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				// Binary search over [qLo, v.maxVal] to avoid spinning on large float64 ULPs.
				l, r := qLo, v.maxVal
				found := false
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesLo(alpReconstruct(mid, v.exp, v.fac), lo, loIncl) {
						found = true
						qLo = mid
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					} else {
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					}
				}
				if !found {
					return 0, 0, false, true
				}
				break
			}
			qLo++
		}
		for steps := 0; qLo > v.minVal && alpSatisfiesLo(alpReconstruct(qLo-1, v.exp, v.fac), lo, loIncl); steps++ {
			if steps >= 64 {
				l, r := v.minVal, qLo-1
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesLo(alpReconstruct(mid, v.exp, v.fac), lo, loIncl) {
						qLo = mid
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					} else {
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					}
				}
				break
			}
			qLo--
		}
	}
	if alpSatisfiesHi(maxRec, hi, hiIncl) {
		qHi = v.maxVal
	} else {
		f := est(hi)
		switch {
		case math.IsInf(f, 1) || f >= float64(v.maxVal):
			qHi = v.maxVal
		case math.IsInf(f, -1) || f <= float64(v.minVal):
			qHi = v.minVal
		default:
			qHi = int64(math.Ceil(f))
		}
		if qHi > v.maxVal {
			qHi = v.maxVal
		}
		for steps := 0; qHi >= v.minVal && !alpSatisfiesHi(alpReconstruct(qHi, v.exp, v.fac), hi, hiIncl); steps++ {
			if qHi == math.MinInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				l, r := v.minVal, qHi
				found := false
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesHi(alpReconstruct(mid, v.exp, v.fac), hi, hiIncl) {
						found = true
						qHi = mid
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					} else {
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					}
				}
				if !found {
					return 0, 0, false, true
				}
				break
			}
			qHi--
		}
		for steps := 0; qHi < v.maxVal && alpSatisfiesHi(alpReconstruct(qHi+1, v.exp, v.fac), hi, hiIncl); steps++ {
			if steps >= 64 {
				l, r := qHi+1, v.maxVal
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesHi(alpReconstruct(mid, v.exp, v.fac), hi, hiIncl) {
						qHi = mid
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					} else {
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					}
				}
				break
			}
			qHi++
		}
	}
	if qLo > qHi {
		return 0, 0, false, true
	}
	return qLo, qHi, false, false
}

func alpCountRangeInt64Scalar(src []int64, loU, span uint64) int {
	matched := 0
	i := 0
	for ; i+4 <= len(src); i += 4 {
		if uint64(src[i])-loU <= span {
			matched++
		}
		if uint64(src[i+1])-loU <= span {
			matched++
		}
		if uint64(src[i+2])-loU <= span {
			matched++
		}
		if uint64(src[i+3])-loU <= span {
			matched++
		}
	}
	for ; i < len(src); i++ {
		if uint64(src[i])-loU <= span {
			matched++
		}
	}
	return matched
}

// alpFilterRangeInt64Into appends matching row indices (start+i) where
// uint64(src[i])-loU <= span into dst using a branchless stack staging buffer
// (zero heap allocations when cap(dst) >= matches, zero per-match cap check).
func alpFilterRangeInt64Into(dst []uint32, src []int64, start uint32, loU, span uint64) []uint32 {
	var hits [256]uint32
	for off := 0; off < len(src); off += len(hits) {
		chunk := src[off:min(off+len(hits), len(src))]
		base := start + uint32(off)
		h := 0
		i := 0
		n := len(chunk)
		for ; i+4 <= n; i += 4 {
			hits[h] = base + uint32(i)
			if uint64(chunk[i])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+1)
			if uint64(chunk[i+1])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+2)
			if uint64(chunk[i+2])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+3)
			if uint64(chunk[i+3])-loU <= span {
				h++
			}
		}
		for ; i < n; i++ {
			hits[h] = base + uint32(i)
			if uint64(chunk[i])-loU <= span {
				h++
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst
}

// CountALPFloat64Range counts rows in [lo, hi] directly over compressed integer
// payloads (plus the tiny exception list) with zero float multiplies and zero
// heap allocations warm.
func (v *ALPView) CountALPFloat64Range(lo, hi float64, loIncl, hiIncl bool) (int, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return 0, ErrALPWrongMode
	}
	if v.rows == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, nil
	}
	if v.mode == ALPModeFloat64Raw {
		matched := 0
		for i := range v.rows {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	qLo, qHi, all, none := v.floatRangeIntBounds(lo, hi, loIncl, hiIncl)
	if none {
		matched := 0
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	if all {
		matched := v.rows - v.excCount
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	span := uint64(qHi) - uint64(qLo)
	loU := uint64(qLo)
	matched := 0
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	if v.mode == ALPModeFloat64FOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			if nextExc >= uint32(start+n) {
				matched += alpCountRangeInt64SIMD(buf[:n], loU, span)
				continue
			}
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
					if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
						matched++
					}
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				if uint64(buf[i])-loU <= span {
					matched++
				}
			}
		}
		return matched, nil
	}
	// Delta mode.
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[0:8]))
		if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			matched++
		}
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		matched++
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		if nextExc >= uint32(start+1+n) {
			for i := range n {
				val += buf[i]
				if uint64(val)-loU <= span {
					matched++
				}
			}
			continue
		}
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					matched++
				}
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			if uint64(val)-loU <= span {
				matched++
			}
		}
	}
	return matched, nil
}

// FilterALPFloat64RangeInto appends ascending row indices whose float64 value
// falls in [lo, hi] directly into dst[:0], filtering packed integers with zero
// float multiplies and checking exceptions inline. Zero heap allocations warm.
func (v *ALPView) FilterALPFloat64RangeInto(dst []uint32, lo, hi float64, loIncl, hiIncl bool) ([]uint32, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return dst[:0], ErrALPWrongMode
	}
	dst = dst[:0]
	if v.rows == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return dst, nil
	}
	if v.mode == ALPModeFloat64Raw {
		var hits [256]uint32
		h := 0
		for i := range v.rows {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:]))
			hits[h] = uint32(i)
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				h++
				if h == len(hits) {
					dst = append(dst, hits[:]...)
					h = 0
				}
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
		return dst, nil
	}
	qLo, qHi, all, none := v.floatRangeIntBounds(lo, hi, loIncl, hiIncl)
	if none {
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				dst = append(dst, v.excPosAt(i))
			}
		}
		return dst, nil
	}
	if all {
		excAt := 0
		nextExc := uint32(math.MaxUint32)
		if v.excCount > 0 {
			nextExc = v.excPosAt(0)
		}
		for r := range uint32(v.rows) {
			if r == nextExc {
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					dst = append(dst, r)
				}
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			dst = append(dst, r)
		}
		return dst, nil
	}
	span := uint64(qHi) - uint64(qLo)
	loU := uint64(qLo)
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	var hits [256]uint32
	if v.mode == ALPModeFloat64FOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			if nextExc >= uint32(start+n) {
				dst = alpFilterRangeInt64Into(dst, buf[:n], uint32(start), loU, span)
				continue
			}
			h := 0
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
					if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
						hits[h] = row
						h++
					}
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				hits[h] = row
				if uint64(buf[i])-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
		}
		return dst, nil
	}
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[0:8]))
		if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			dst = append(dst, 0)
		}
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		dst = append(dst, 0)
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		h := 0
		if nextExc >= uint32(start+1+n) {
			for i := range n {
				val += buf[i]
				hits[h] = uint32(start + i + 1)
				if uint64(val)-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
			continue
		}
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					hits[h] = row
					h++
				}
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			hits[h] = row
			if uint64(val)-loU <= span {
				h++
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst, nil
}

// --- Exact JSON Decimal Spelling ALP ---

// parseCanonicalDecimalStrict parses a canonical JSON decimal spelling without
// allocation. Rejects scientific notation, leading '+', leading zeros (except
// "0"), "-0" / "-0.00", trailing decimal points, or mantissas >= 10^18 so
// formatCanonicalDecimal(mant, scale) reproduces the exact input bytes.
func parseCanonicalDecimalStrict(b []byte) (mant int64, scale uint8, ok bool) {
	if len(b) == 0 || len(b) > 22 {
		return 0, 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, 0, false
		}
	}
	intStart := i
	var m int64
	digits := 0
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		if digits >= 18 {
			return 0, 0, false
		}
		m = m*10 + int64(b[i]-'0')
		digits++
		i++
	}
	intDigits := i - intStart
	if intDigits == 0 || (intDigits > 1 && b[intStart] == '0') {
		return 0, 0, false
	}
	if i < len(b) {
		if b[i] != '.' {
			return 0, 0, false
		}
		i++
		fracStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			if digits >= 18 {
				return 0, 0, false
			}
			m = m*10 + int64(b[i]-'0')
			digits++
			i++
		}
		fracDigits := i - fracStart
		if fracDigits == 0 || fracDigits > alpMaxScale || i != len(b) {
			return 0, 0, false
		}
		scale = uint8(fracDigits)
	}
	if neg {
		if m == 0 {
			return 0, 0, false // preserve "-0" / "-0.00" verbatim in exceptions
		}
		m = -m
	}
	return m, scale, true
}

func formatCanonicalDecimal(dst []byte, mant int64, scale uint8) []byte {
	var buf [32]byte
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = 0 - u
	}
	// Render digits right-to-left.
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u > 0 {
			pos--
			buf[pos] = byte('0' + u%10)
			u /= 10
		}
	}
	if scale > 0 {
		s := int(scale)
		for len(buf)-pos <= s {
			pos--
			buf[pos] = '0'
		}
		split := len(buf) - s
		if neg {
			dst = append(dst, '-')
		}
		dst = append(dst, buf[pos:split]...)
		dst = append(dst, '.')
		return append(dst, buf[split:]...)
	}
	if neg {
		dst = append(dst, '-')
	}
	return append(dst, buf[pos:]...)
}

// EncodeALPDecimalStringsInto encodes exact JSON decimal spellings losslessly
// into dst using ALP1 (dominant scale + FOR / FOR-delta mantissas + exact raw
// exceptions, falling back to raw spellings if smaller). 100% byte-for-byte
// lossless and zero heap allocations warm.
func EncodeALPDecimalStringsInto(dst []byte, rows [][]byte, withCRC bool, scratch *ALPScratch) ([]byte, ALPMode) {
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	var flags uint8
	if withCRC {
		flags = alpFlagHasCRC
	}
	n := len(rows)
	start := len(dst)
	if n == 0 {
		return finalizeALPFrame(dst, start, ALPModeDecimalRaw, flags, 0, nil), ALPModeDecimalRaw
	}

	// Measure raw size and count dominant canonical decimal scale.
	clear(scratch.scaleCnt[:])
	rawLen := n * 2
	for _, r := range rows {
		rawLen += len(r)
		if _, sc, ok := parseCanonicalDecimalStrict(r); ok {
			scratch.scaleCnt[sc]++
		} else {
			scratch.scaleCnt[alpMaxScale+1]++
		}
	}
	bestScale := uint8(0)
	bestCount := 0
	for sc := uint8(0); sc <= alpMaxScale; sc++ {
		if scratch.scaleCnt[sc] > bestCount {
			bestCount = scratch.scaleCnt[sc]
			bestScale = sc
		}
	}

	bestMode := ALPModeDecimalRaw
	bestLen := rawLen

	if bestCount > 0 && bestCount*2 >= n {
		enc := alpGrowI64(scratch.encoded, n)
		scratch.encoded = enc
		scratch.excPos = scratch.excPos[:0]
		scratch.excLens = scratch.excLens[:0]
		scratch.excBytes = scratch.excBytes[:0]
		var mn, mx int64
		hasValid := false
		for i, r := range rows {
			m, sc, ok := parseCanonicalDecimalStrict(r)
			if !ok || sc != bestScale {
				scratch.excPos = append(scratch.excPos, uint32(i))
				scratch.excLens = append(scratch.excLens, uint16(len(r)))
				scratch.excBytes = append(scratch.excBytes, r...)
				continue
			}
			enc[i] = m
			if !hasValid {
				mn, mx = m, m
				hasValid = true
			} else {
				if m < mn {
					mn = m
				}
				if m > mx {
					mx = m
				}
			}
		}
		if hasValid {
			for _, p := range scratch.excPos {
				enc[p] = mn
			}
			pw := alpPosWidth(n)
			excCount := len(scratch.excPos)
			excTotal := excCount*(int(pw)+2) + len(scratch.excBytes)

			// Candidate 1: FOR mantissas.
			bwFOR := bits.Len64(uint64(mx) - uint64(mn))
			if bwFOR < 64 {
				packedLen := columnbatch.PackedByteLen(n, bwFOR)
				candLen := 30 + packedLen + excTotal
				if candLen < bestLen {
					buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
					buf = append(buf, bestScale, uint8(bwFOR))
					buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
					scratch.packed = alpGrowBytes(scratch.packed, packedLen)
					buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], enc, mn, bwFOR)...)
					buf = appendALPDecimalExc(buf, scratch.excPos, scratch.excLens, scratch.excBytes, pw)
					scratch.bestBuf = buf
					bestMode = ALPModeDecimalFOR
					bestLen = len(buf)
				}
			}

			// Candidate 2: FOR-delta mantissas.
			if n >= 2 {
				deltas := alpGrowI64(scratch.deltas, n-1)
				scratch.deltas = deltas
				first := enc[0]
				prev := first
				var dmn, dmx int64
				for i := 1; i < n; i++ {
					d := enc[i] - prev
					prev = enc[i]
					deltas[i-1] = d
					if i == 1 {
						dmn, dmx = d, d
					} else {
						if d < dmn {
							dmn = d
						}
						if d > dmx {
							dmx = d
						}
					}
				}
				bwDelta := bits.Len64(uint64(dmx) - uint64(dmn))
				if bwDelta < 64 {
					packedLen := columnbatch.PackedByteLen(n-1, bwDelta)
					candLen := 38 + packedLen + excTotal
					if candLen < bestLen {
						buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
						buf = append(buf, bestScale, uint8(bwDelta))
						buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(first))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(dmn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
						scratch.packed = alpGrowBytes(scratch.packed, packedLen)
						buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], deltas, dmn, bwDelta)...)
						buf = appendALPDecimalExc(buf, scratch.excPos, scratch.excLens, scratch.excBytes, pw)
						scratch.bestBuf = buf
						bestMode = ALPModeDecimalDelta
						bestLen = len(buf)
					}
				}
			}
		}
	}

	if bestMode == ALPModeDecimalRaw {
		buf := alpGrowBytes(scratch.bestBuf, rawLen)[:0]
		for _, r := range rows {
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(r)))
			buf = append(buf, r...)
		}
		scratch.bestBuf = buf
		return finalizeALPFrame(dst, start, ALPModeDecimalRaw, flags, n, buf), ALPModeDecimalRaw
	}
	return finalizeALPFrame(dst, start, bestMode, flags, n, scratch.bestBuf), bestMode
}

func appendALPDecimalExc(dst []byte, pos []uint32, lens []uint16, data []byte, pw uint8) []byte {
	if pw == 2 {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(p))
		}
	} else {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint32(dst, p)
		}
	}
	for _, l := range lens {
		dst = binary.LittleEndian.AppendUint16(dst, l)
	}
	return append(dst, data...)
}

// DecodeALPDecimalStringInto appends row's exact original JSON spelling to dst
// with zero heap allocations.
func (v *ALPView) DecodeALPDecimalStringInto(dst []byte, row int) ([]byte, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return dst, ErrALPWrongMode
	}
	if row < 0 || row >= v.rows {
		return dst, ErrALPCorrupt
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for r := range row {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			off += 2 + l
			_ = r
		}
		l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
		return append(dst, v.raw[off+2:off+2+l]...), nil
	}
	// Check exception list with binary search.
	if idx := v.findExcIndex(uint32(row)); idx >= 0 {
		off := 0
		for i := range idx {
			off += int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
		}
		l := int(binary.LittleEndian.Uint16(v.excLens[idx*2:]))
		return append(dst, v.excData[off:off+l]...), nil
	}
	if v.mode == ALPModeDecimalFOR {
		var one [1]int64
		w := int(v.width)
		at := (row / 8) * w
		skip := row & 7
		var tmp [8]int64
		bn := columnbatch.PackedByteLen(skip+1, w)
		columnbatch.UnpackFORInt64(tmp[:skip+1], v.packed[at:at+bn], v.base, w)
		one[0] = tmp[skip]
		return formatCanonicalDecimal(dst, one[0], v.scale), nil
	}
	// Delta mode: accumulate up to row.
	w := int(v.width)
	val := v.base
	var buf [64]int64
	for start := 0; start < row; start += len(buf) {
		n := min(len(buf), row-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		for i := range n {
			val += buf[i]
		}
	}
	return formatCanonicalDecimal(dst, val, v.scale), nil
}

// DecodeAllALPDecimalStringsInto decodes all exact JSON spellings into data
// (contiguous buffer) and spans (slice of [start,end] ranges) with zero allocs warm.
func (v *ALPView) DecodeAllALPDecimalStringsInto(data []byte, spans []ColumnSpan, scratch *ALPScratch) ([]byte, []ColumnSpan, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return data[:0], spans[:0], ErrALPWrongMode
	}
	data = data[:0]
	n := v.rows
	if cap(spans) < n {
		spans = make([]ColumnSpan, n)
	} else {
		spans = spans[:n]
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for i := range n {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			s := len(data)
			data = append(data, v.raw[off+2:off+2+l]...)
			spans[i] = ColumnSpan{Start: uint32(s), End: uint32(len(data))}
			off += 2 + l
		}
		return data, spans, nil
	}
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	work := alpGrowI64(scratch.decWork, n)
	scratch.decWork = work
	if v.mode == ALPModeDecimalFOR {
		columnbatch.UnpackFORInt64(work, v.packed, v.base, int(v.width))
	} else {
		work[0] = v.base
		columnbatch.UnpackFORInt64(work[1:], v.packed, v.dBase, int(v.width))
		for i := 1; i < n; i++ {
			work[i] += work[i-1]
		}
	}
	excAt := 0
	excOff := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	for i := range n {
		s := len(data)
		if uint32(i) == nextExc {
			l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
			data = append(data, v.excData[excOff:excOff+l]...)
			excOff += l
			excAt++
			if excAt < v.excCount {
				nextExc = v.excPosAt(excAt)
			} else {
				nextExc = math.MaxUint32
			}
		} else {
			data = formatCanonicalDecimal(data, work[i], v.scale)
		}
		spans[i] = ColumnSpan{Start: uint32(s), End: uint32(len(data))}
	}
	return data, spans, nil
}

func (v *ALPView) findExcIndex(row uint32) int {
	lo, hi := 0, v.excCount
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		p := v.excPosAt(mid)
		if p == row {
			return mid
		}
		if p < row {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return -1
}

// alignDecimalBound converts exact decimal bound d into an integer mantissa bound
// at targetScale (returning ok=false when d falls outside [minV, maxV] or the
// interval becomes empty).
func alignDecimalBoundLo(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	if d.Scale > alpMaxScale {
		return 0, false
	}
	var m int64
	if targetScale >= d.Scale {
		diff := int(targetScale - d.Scale)
		mult := alpIntPow10[diff]
		// Overflow-safe check.
		if d.Mant > 0 && d.Mant > math.MaxInt64/mult {
			return 0, false
		}
		if d.Mant < 0 && d.Mant < math.MinInt64/mult {
			return minV, true
		}
		m = d.Mant * mult
		if !incl {
			if m == math.MaxInt64 {
				return 0, false
			}
			m++
		}
	} else {
		diff := int(d.Scale - targetScale)
		div := alpIntPow10[diff]
		q := d.Mant / div
		r := d.Mant % div
		if r > 0 {
			m = q + 1
		} else if r < 0 {
			m = q
		} else {
			m = q
			if !incl {
				if m == math.MaxInt64 {
					return 0, false
				}
				m++
			}
		}
	}
	if m > maxV {
		return 0, false
	}
	if m < minV {
		return minV, true
	}
	return m, true
}

func alignDecimalBoundHi(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	if d.Scale > alpMaxScale {
		return 0, false
	}
	var m int64
	if targetScale >= d.Scale {
		diff := int(targetScale - d.Scale)
		mult := alpIntPow10[diff]
		if d.Mant > 0 && d.Mant > math.MaxInt64/mult {
			return maxV, true
		}
		if d.Mant < 0 && d.Mant < math.MinInt64/mult {
			return 0, false
		}
		m = d.Mant * mult
		if !incl {
			if m == math.MinInt64 {
				return 0, false
			}
			m--
		}
	} else {
		diff := int(d.Scale - targetScale)
		div := alpIntPow10[diff]
		q := d.Mant / div
		r := d.Mant % div
		if r < 0 {
			m = q - 1
		} else if r > 0 {
			m = q
		} else {
			m = q
			if !incl {
				if m == math.MinInt64 {
					return 0, false
				}
				m--
			}
		}
	}
	if m < minV {
		return 0, false
	}
	if m > maxV {
		return maxV, true
	}
	return m, true
}

func decimalSpellingInRange(raw []byte, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	if m, sc, ok := parseCanonicalDecimalStrict(raw); ok {
		return decimalValInRange(m, sc, lo, hi, loIncl, hiIncl)
	}
	// Fallback for scientific notation, "-0.00", trailing zeros, or >18 digits.
	f, err := strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
	if err != nil || math.IsNaN(f) {
		return false
	}
	loF := float64(lo.Mant) / alpPow10[lo.Scale]
	hiF := float64(hi.Mant) / alpPow10[hi.Scale]
	return alpInFloatRange(f, loF, hiF, loIncl, hiIncl)
}

func decimalValInRange(m int64, sc uint8, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	cmp := func(a ALPDecimal, b ALPDecimal) int {
		if a.Scale == b.Scale {
			if a.Mant < b.Mant {
				return -1
			}
			if a.Mant > b.Mant {
				return 1
			}
			return 0
		}
		if a.Scale < b.Scale {
			diff := int(b.Scale - a.Scale)
			if diff <= alpMaxScale {
				mult := alpIntPow10[diff]
				if a.Mant >= 0 && a.Mant <= math.MaxInt64/mult {
					am := a.Mant * mult
					if am < b.Mant {
						return -1
					}
					if am > b.Mant {
						return 1
					}
					return 0
				}
				if a.Mant < 0 && a.Mant >= math.MinInt64/mult {
					am := a.Mant * mult
					if am < b.Mant {
						return -1
					}
					if am > b.Mant {
						return 1
					}
					return 0
				}
			}
		} else {
			diff := int(a.Scale - b.Scale)
			if diff <= alpMaxScale {
				mult := alpIntPow10[diff]
				if b.Mant >= 0 && b.Mant <= math.MaxInt64/mult {
					bm := b.Mant * mult
					if a.Mant < bm {
						return -1
					}
					if a.Mant > bm {
						return 1
					}
					return 0
				}
				if b.Mant < 0 && b.Mant >= math.MinInt64/mult {
					bm := b.Mant * mult
					if a.Mant < bm {
						return -1
					}
					if a.Mant > bm {
						return 1
					}
					return 0
				}
			}
		}
		af := float64(a.Mant) / alpPow10[a.Scale]
		bf := float64(b.Mant) / alpPow10[b.Scale]
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	}
	cur := ALPDecimal{Mant: m, Scale: sc}
	cl := cmp(cur, lo)
	if cl < 0 || (!loIncl && cl == 0) {
		return false
	}
	ch := cmp(cur, hi)
	return ch < 0 || (hiIncl && ch == 0)
}

// FilterALPDecimalRangeInto appends ascending row indices whose exact decimal
// value lies in [lo, hi] directly into dst[:0], comparing packed integer
// mantissas directly with zero ASCII formatting and zero heap allocations warm.
func (v *ALPView) FilterALPDecimalRangeInto(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return dst[:0], ErrALPWrongMode
	}
	dst = dst[:0]
	if v.rows == 0 || lo.Scale > alpMaxScale || hi.Scale > alpMaxScale {
		return dst, nil
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for i := range v.rows {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			if decimalSpellingInRange(v.raw[off+2:off+2+l], lo, hi, loIncl, hiIncl) {
				dst = append(dst, uint32(i))
			}
			off += 2 + l
		}
		return dst, nil
	}
	mLo, okLo := alignDecimalBoundLo(lo, v.scale, loIncl, v.minVal, v.maxVal)
	mHi, okHi := alignDecimalBoundHi(hi, v.scale, hiIncl, v.minVal, v.maxVal)
	if !okLo || !okHi || mLo > mHi {
		// Check only exceptions.
		excOff := 0
		for i := range v.excCount {
			l := int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
			if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
				dst = append(dst, v.excPosAt(i))
			}
			excOff += l
		}
		return dst, nil
	}
	if mLo == v.minVal && mHi == v.maxVal {
		excAt := 0
		excOff := 0
		nextExc := uint32(math.MaxUint32)
		if v.excCount > 0 {
			nextExc = v.excPosAt(0)
		}
		for r := range uint32(v.rows) {
			if r == nextExc {
				l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
				if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
					dst = append(dst, r)
				}
				excOff += l
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			dst = append(dst, r)
		}
		return dst, nil
	}
	span := uint64(mHi) - uint64(mLo)
	loU := uint64(mLo)
	excAt := 0
	excOff := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	var hits [256]uint32
	if v.mode == ALPModeDecimalFOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			if nextExc >= uint32(start+n) {
				dst = alpFilterRangeInt64Into(dst, buf[:n], uint32(start), loU, span)
				continue
			}
			h := 0
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
					if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
						hits[h] = row
						h++
					}
					excOff += l
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				hits[h] = row
				if uint64(buf[i])-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
		}
		return dst, nil
	}
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		l := int(binary.LittleEndian.Uint16(v.excLens[0:2]))
		if decimalSpellingInRange(v.excData[:l], lo, hi, loIncl, hiIncl) {
			dst = append(dst, 0)
		}
		excOff += l
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		dst = append(dst, 0)
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		h := 0
		if nextExc >= uint32(start+1+n) {
			for i := range n {
				val += buf[i]
				hits[h] = uint32(start + i + 1)
				if uint64(val)-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
			continue
		}
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
				if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
					hits[h] = row
					h++
				}
				excOff += l
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			hits[h] = row
			if uint64(val)-loU <= span {
				h++
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst, nil
}

func alpGrowI64(s []int64, n int) []int64 {
	if cap(s) < n {
		return make([]int64, n)
	}
	return s[:n]
}

func alpGrowBytes(s []byte, n int) []byte {
	if cap(s) < n {
		return make([]byte, n)
	}
	return s[:n]
}
