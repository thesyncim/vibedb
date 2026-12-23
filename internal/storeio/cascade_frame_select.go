package storeio

import (
	"bytes"
	"errors"
	"math"
	"math/bits"

	"github.com/pierrec/lz4/v4"
)

// VPC2 implements a ClickHouse/DuckDB-style per-column optimal codec cascade
// with a <5 us sampling-based selector, Castagnoli CRC32C integrity trailer,
// optional LZ4 outer wrap (applied only when >= 10% smaller), no unsafe, and
// strict 0 B/op, 0 allocs/op warm encode and decode via caller-owned scratch.
//
// Supported codecs:
//   - Const: single constant value for the whole chunk
//   - RLE: (value, runLen) pairs (bit-exact for float64)
//   - DoubleDelta: second-order wrapping delta + signed FOR + bitpack (timestamps/counters)
//   - DeltaFOR: first-order wrapping delta + signed FOR + bitpack (sorted IDs, IPs)
//   - Gorilla: bit-exact Gorilla/Chimp XOR lossless float64 (-0.0, NaN payloads, +-Inf, subnormals)
//   - Dict: open-addressed dictionary + bitpacked codes (low/mid-cardinality ints, floats, strings)
//   - Raw: byte-aligned raw values / length-prefixed offsets
//
// Frame layout (little-endian):
//
//	header (24 bytes):
//	  [0..3]   magic      = "VPC2"
//	  [4]      version    = 1
//	  [5]      colKind    (0=Int64, 1=Float64, 2=Bytes)
//	  [6]      codec      (CascadeCodec)
//	  [7]      flags      (bit0 = LZ4 outer wrap; bits 1..7 must be 0)
//	  [8..11]  rowCount   uint32
//	  [12..15] rawBodyLen uint32 (uncompressed codec body length)
//	  [16..19] storedLen  uint32 (wire body length; == rawBodyLen when !LZ4)
//	  [20..23] reserved   uint32 (must be 0)
//	body (storedLen bytes)
//	trailer (4 bytes): Castagnoli CRC32C over header + body
const (
	vpc2Magic0 = 'V'
	vpc2Magic1 = 'P'
	vpc2Magic2 = 'C'
	vpc2Magic3 = '2'

	vpc2Version      uint8  = 1
	vpc2HeaderLen           = 24
	vpc2TrailerLen          = 4
	vpc2FlagLZ4      uint8  = 1 << 0
	vpc2FlagRANS     uint8  = 1 << 1
	vpc2MaxRows      uint32 = 1 << 20
	vpc2MaxFrameLen  uint32 = 64 << 20
	vpc2MaxRawBody   uint32 = 64 << 20
	vpc2MaxStrBytes  uint32 = 16 << 20
	vpc2MaxDictCount        = 1 << 16 // up to 65,536 unique dictionary entries
	vpc2DictHashSize        = 1 << 17 // power of 2, <= 50% load

	// Sampling selector: 8 mini-runs of 8 contiguous rows = 64 rows total (strictly O(1)).
	vpc2SampleRuns   = 8
	vpc2SampleRunLen = 8
	vpc2SampleMax    = vpc2SampleRuns * vpc2SampleRunLen
)

var (
	// ErrCascadeCorrupt reports a truncated, bit-flipped, CRC-mismatched, or structurally invalid VPC2 frame.
	ErrCascadeCorrupt = errors.New("storeio: corrupt VPC2 codec cascade frame")
	// ErrCascadeLimit reports an oversized row count, string length, or frame size.
	ErrCascadeLimit = errors.New("storeio: VPC2 codec cascade limit exceeded")
	// ErrCascadeInvalid reports invalid caller input.
	ErrCascadeInvalid = errors.New("storeio: invalid VPC2 codec cascade input")
)

// CascadeColKind identifies the logical column element type.
type CascadeColKind uint8

const (
	CascadeColInt64   CascadeColKind = 0
	CascadeColFloat64 CascadeColKind = 1
	CascadeColBytes   CascadeColKind = 2
)

// CascadeCodec identifies the inner column compression codec.
type CascadeCodec uint8

const (
	CascadeCodecRaw         CascadeCodec = 0
	CascadeCodecConst       CascadeCodec = 1
	CascadeCodecRLE         CascadeCodec = 2
	CascadeCodecDeltaFOR    CascadeCodec = 3
	CascadeCodecDoubleDelta CascadeCodec = 4
	CascadeCodecGorilla     CascadeCodec = 5
	CascadeCodecDict        CascadeCodec = 6
	CascadeCodecFixedRaw    CascadeCodec = 7
	CascadeCodecFixedHex    CascadeCodec = 8
	CascadeCodecALP         CascadeCodec = 9
)

// String returns a human-readable codec name.
func (c CascadeCodec) String() string {
	switch c {
	case CascadeCodecRaw:
		return "raw"
	case CascadeCodecConst:
		return "const"
	case CascadeCodecRLE:
		return "rle"
	case CascadeCodecDeltaFOR:
		return "delta_for"
	case CascadeCodecDoubleDelta:
		return "double_delta"
	case CascadeCodecGorilla:
		return "gorilla_xor"
	case CascadeCodecDict:
		return "dict"
	case CascadeCodecFixedRaw:
		return "fixed_raw"
	case CascadeCodecFixedHex:
		return "fixed_hex"
	case CascadeCodecALP:
		return "alp"
	default:
		return "unknown"
	}
}

type vpc2DictSlot struct {
	hash  uint64
	entry int32
	used  uint8
	_     [3]byte
}

type vpc2Span struct {
	off uint32
	len uint32
}

// CascadeScratch holds reusable caller-owned buffers so encoding, decoding, and
// sampling selection execute with 0 B/op, 0 allocs/op warm and no unsafe.
type CascadeScratch struct {
	bodyBuf   []byte
	rawBuf    []byte
	lz4Buf    []byte
	lz4Comp   lz4.Compressor
	ransBuf   []byte
	rans      RANSScratch
	alpBuf    []byte
	alp       ALPScratch
	hexBuf    []byte
	u64Buf    []uint64
	packBuf   []uint64
	codes     []uint32
	dictU64   []uint64
	dictSpans []vpc2Span
	dictSlots [vpc2DictHashSize]vpc2DictSlot
	dictUsed  []uint32

	// Tiny fixed O(1) sampling buffers for <5 us codec selection.
	sampU64    [vpc2SampleMax]uint64
	sampBytes  [vpc2SampleMax][]byte
	sampHashes [vpc2SampleMax]uint64
}

func (s *CascadeScratch) resetDict() {
	for _, idx := range s.dictUsed {
		s.dictSlots[idx].used = 0
	}
	s.dictUsed = s.dictUsed[:0]
	s.dictU64 = s.dictU64[:0]
	s.dictSpans = s.dictSpans[:0]
}

// samplePositions fills runStart[0..numRuns) covering up to 8 mini-runs of 8 contiguous
// rows evenly distributed across [0, n).
func sampleInt64MiniRuns(vals []int64, out []uint64) (numRuns int, total int) {
	n := len(vals)
	if n <= vpc2SampleMax {
		for i := range n {
			out[i] = uint64(vals[i])
		}
		return 1, n
	}
	stride := (n - vpc2SampleRunLen) / (vpc2SampleRuns - 1)
	if stride < vpc2SampleRunLen {
		stride = vpc2SampleRunLen
	}
	pos := 0
	for r := range vpc2SampleRuns {
		start := r * stride
		if start+vpc2SampleRunLen > n {
			start = n - vpc2SampleRunLen
		}
		for j := range vpc2SampleRunLen {
			out[pos] = uint64(vals[start+j])
			pos++
		}
	}
	return vpc2SampleRuns, pos
}

func sampleFloat64MiniRuns(vals []float64, out []uint64) (numRuns int, total int) {
	n := len(vals)
	if n <= vpc2SampleMax {
		for i := range n {
			out[i] = math.Float64bits(vals[i])
		}
		return 1, n
	}
	stride := (n - vpc2SampleRunLen) / (vpc2SampleRuns - 1)
	if stride < vpc2SampleRunLen {
		stride = vpc2SampleRunLen
	}
	pos := 0
	for r := range vpc2SampleRuns {
		start := r * stride
		if start+vpc2SampleRunLen > n {
			start = n - vpc2SampleRunLen
		}
		for j := range vpc2SampleRunLen {
			out[pos] = math.Float64bits(vals[start+j])
			pos++
		}
	}
	return vpc2SampleRuns, pos
}

func sampleBytesMiniRuns(vals [][]byte, out [][]byte, hashes []uint64) (numRuns int, total int) {
	n := len(vals)
	if n <= vpc2SampleMax {
		for i := range n {
			out[i] = vals[i]
			hashes[i] = cascadeFNV1a(vals[i])
		}
		return 1, n
	}
	stride := (n - vpc2SampleRunLen) / (vpc2SampleRuns - 1)
	if stride < vpc2SampleRunLen {
		stride = vpc2SampleRunLen
	}
	pos := 0
	for r := range vpc2SampleRuns {
		start := r * stride
		if start+vpc2SampleRunLen > n {
			start = n - vpc2SampleRunLen
		}
		for j := range vpc2SampleRunLen {
			b := vals[start+j]
			out[pos] = b
			hashes[pos] = cascadeFNV1a(b)
			pos++
		}
	}
	return vpc2SampleRuns, pos
}

// SelectInt64Codec chooses the estimated smallest codec for vals in <5 us
// using O(1) mini-run sampling (zero allocations).
func SelectInt64Codec(vals []int64, scratch *CascadeScratch) CascadeCodec {
	n := len(vals)
	if n <= 1 {
		if n == 1 {
			return CascadeCodecConst
		}
		return CascadeCodecRaw
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	numRuns, m := sampleInt64MiniRuns(vals, scratch.sampU64[:])
	s := scratch.sampU64[:m]

	first := s[0]
	allSame := true
	unique := 0
	var uniqBuf [vpc2SampleMax]uint64
	for i := range m {
		v := s[i]
		if v != first {
			allSame = false
		}
		found := false
		for j := range unique {
			if uniqBuf[j] == v {
				found = true
				break
			}
		}
		if !found {
			uniqBuf[unique] = v
			unique++
		}
	}
	if allSame {
		return CascadeCodecConst
	}

	// Estimate per-row bits across sampled mini-runs.
	runLen := m
	if numRuns > 1 {
		runLen = vpc2SampleRunLen
	}
	runs := 0
	adjPairs := 0
	ddPairs := 0
	hasD, hasDD := false, false
	var minD, maxD, minDD, maxDD int64
	for r := range numRuns {
		base := r * runLen
		end := min(base+runLen, m)
		runs++
		for i := base + 1; i < end; i++ {
			if s[i] != s[i-1] {
				runs++
			}
			d := int64(s[i] - s[i-1])
			if !hasD {
				minD, maxD = d, d
				hasD = true
			} else {
				if d < minD {
					minD = d
				}
				if d > maxD {
					maxD = d
				}
			}
			adjPairs++
			if i >= base+2 {
				prevD := int64(s[i-1] - s[i-2])
				dd := d - prevD
				if !hasDD {
					minDD, maxDD = dd, dd
					hasDD = true
				} else {
					if dd < minDD {
						minDD = dd
					}
					if dd > maxDD {
						maxDD = dd
					}
				}
				ddPairs++
			}
		}
	}

	bestCodec := CascadeCodecRaw
	bestBits := 64.0

	// Estimate RLE bits/row.
	if adjPairs > 0 {
		transitions := float64(runs-numRuns) / float64(adjPairs)
		rleBits := transitions * 96.0 // (val 8B + len 4B) = 96 bits per run
		if rleBits < bestBits {
			bestBits = rleBits
			bestCodec = CascadeCodecRLE
		}
	}
	// Estimate DeltaFOR bits/row.
	if hasD {
		dw := float64(bits.Len64(uint64(maxD) - uint64(minD)))
		if dw+0.25 < bestBits {
			bestBits = dw + 0.25
			bestCodec = CascadeCodecDeltaFOR
		}
	}
	// Estimate DoubleDelta bits/row (bias slightly in favor when tied on jittered timestamps).
	if ddPairs > 0 && hasDD {
		ddw := float64(bits.Len64(uint64(maxDD) - uint64(minDD)))
		if ddw+0.20 < bestBits {
			bestBits = ddw + 0.20
			bestCodec = CascadeCodecDoubleDelta
		}
	}
	// Estimate Dict bits/row (when sample cardinality suggests <= 50% unique).
	if unique*2 <= m {
		cw := float64(bits.Len(uint(max(1, unique-1))))
		// Amortized dict entry cost scaled conservatively.
		dictBits := cw + (float64(unique)*64.0)/float64(max(1, m))
		if dictBits < bestBits {
			bestCodec = CascadeCodecDict
		}
	}
	return bestCodec
}

// SelectFloat64Codec chooses the estimated smallest bit-exact codec for vals in <5 us.
func SelectFloat64Codec(vals []float64, scratch *CascadeScratch) CascadeCodec {
	n := len(vals)
	if n <= 1 {
		if n == 1 {
			return CascadeCodecConst
		}
		return CascadeCodecRaw
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	numRuns, m := sampleFloat64MiniRuns(vals, scratch.sampU64[:])
	s := scratch.sampU64[:m]

	first := s[0]
	allSame := true
	unique := 0
	var uniqBuf [vpc2SampleMax]uint64
	for i := range m {
		v := s[i]
		if v != first {
			allSame = false
		}
		found := false
		for j := range unique {
			if uniqBuf[j] == v {
				found = true
				break
			}
		}
		if !found {
			uniqBuf[unique] = v
			unique++
		}
	}
	if allSame {
		return CascadeCodecConst
	}

	runLen := m
	if numRuns > 1 {
		runLen = vpc2SampleRunLen
	}
	runs := 0
	adjPairs := 0
	gorillaBits := 0.0
	for r := range numRuns {
		base := r * runLen
		end := min(base+runLen, m)
		runs++
		prevLead, prevTrail, prevSig := 255, 0, 0
		for i := base + 1; i < end; i++ {
			if s[i] != s[i-1] {
				runs++
			}
			adjPairs++
			xor := s[i] ^ s[i-1]
			if xor == 0 {
				gorillaBits += 1.0
				continue
			}
			lead := min(bits.LeadingZeros64(xor), 31)
			trail := bits.TrailingZeros64(xor)
			sig := 64 - lead - trail
			if prevLead != 255 && lead >= prevLead && trail >= prevTrail {
				gorillaBits += 2.0 + float64(prevSig)
			} else {
				gorillaBits += 2.0 + 5.0 + 6.0 + float64(sig)
				prevLead, prevTrail, prevSig = lead, trail, sig
			}
		}
	}

	bestCodec := CascadeCodecRaw
	bestBits := 63.0 // slight margin vs Raw so ties favor memcpy-speed Raw

	if adjPairs > 0 {
		transitions := float64(runs-numRuns) / float64(adjPairs)
		rleBits := transitions * 96.0
		if rleBits < bestBits {
			bestBits = rleBits
			bestCodec = CascadeCodecRLE
		}
		avgGorilla := gorillaBits / float64(adjPairs)
		if avgGorilla < bestBits {
			bestBits = avgGorilla
			bestCodec = CascadeCodecGorilla
		}
	}
	if unique*2 <= m {
		cw := float64(bits.Len(uint(max(1, unique-1))))
		dictBits := cw + (float64(unique)*64.0)/float64(max(1, m))
		if dictBits < bestBits {
			bestCodec = CascadeCodecDict
		}
	}
	return bestCodec
}

// SelectBytesCodec chooses the estimated smallest codec for vals in <5 us.
func SelectBytesCodec(vals [][]byte, scratch *CascadeScratch) CascadeCodec {
	n := len(vals)
	if n <= 1 {
		if n == 1 {
			return CascadeCodecConst
		}
		return CascadeCodecRaw
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	numRuns, m := sampleBytesMiniRuns(vals, scratch.sampBytes[:], scratch.sampHashes[:])
	s := scratch.sampBytes[:m]
	hs := scratch.sampHashes[:m]

	first := s[0]
	allSame := true
	unique := 0
	var uniqIdx [vpc2SampleMax]int
	var uniqBytes int
	var totalBytes int
	for i := range m {
		totalBytes += len(s[i])
		if !bytes.Equal(s[i], first) {
			allSame = false
		}
		found := false
		for j := range unique {
			idx := uniqIdx[j]
			if hs[idx] == hs[i] && bytes.Equal(s[idx], s[i]) {
				found = true
				break
			}
		}
		if !found {
			uniqIdx[unique] = i
			uniqBytes += len(s[i])
			unique++
		}
	}
	if allSame {
		return CascadeCodecConst
	}

	runLen := m
	if numRuns > 1 {
		runLen = vpc2SampleRunLen
	}
	runs := 0
	adjPairs := 0
	for r := range numRuns {
		base := r * runLen
		end := min(base+runLen, m)
		runs++
		for i := base + 1; i < end; i++ {
			if hs[i] != hs[i-1] || !bytes.Equal(s[i], s[i-1]) {
				runs++
			}
			adjPairs++
		}
	}

	avgLen := float64(totalBytes) / float64(m)
	rawBits := (4.0 + avgLen) * 8.0
	bestCodec := CascadeCodecRaw
	bestBits := rawBits

	if adjPairs > 0 {
		transitions := float64(runs-numRuns) / float64(adjPairs)
		rleBits := transitions * (8.0 + avgLen) * 8.0
		if rleBits < bestBits*0.95 {
			bestBits = rleBits
			bestCodec = CascadeCodecRLE
		}
	}
	if unique*3 <= m*2 {
		cw := float64(bits.Len(uint(max(1, unique-1))))
		dictBits := cw + (float64(uniqBytes)+float64(unique)*4.0)*8.0/float64(m)
		if dictBits < bestBits {
			bestCodec = CascadeCodecDict
		}
	}
	return bestCodec
}

// --- Encode / Decode Public APIs ---

// EncodeCascadeInt64Into encodes vals using the optimal codec cascade + optional
// LZ4 outer wrap (only when >= 10% smaller) + Castagnoli CRC32C trailer.
// Zero unsafe; 0 B/op, 0 allocs/op warm when dst and scratch are reused.
