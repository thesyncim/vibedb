package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/crc32c"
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

func appendALPExcPos(dst []byte, pos []uint32, pw uint8) []byte {
	if pw == 2 {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(p))
		}
		return dst
	}
	for _, p := range pos {
		dst = binary.LittleEndian.AppendUint32(dst, p)
	}
	return dst
}

func appendALPFloatExc(dst []byte, pos []uint32, bitsArr []uint64, pw uint8) []byte {
	dst = appendALPExcPos(dst, pos, pw)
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
