package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/pierrec/lz4/v4"
)

// VPC2 implements a ClickHouse/DuckDB-style per-column optimal codec cascade
// with a <5 us sampling-based selector, Castagnoli CRC32C integrity trailer,
// optional LZ4 outer wrap (applied only when >= 10% smaller), zero unsafe, and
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
	vpc2CRCTable = crc32.MakeTable(crc32.Castagnoli)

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
// sampling selection execute with 0 B/op, 0 allocs/op warm and zero unsafe.
type CascadeScratch struct {
	bodyBuf   []byte
	rawBuf    []byte
	lz4Buf    []byte
	lz4Comp   lz4.Compressor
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
			hashes[i] = vpc2FNV1a(vals[i])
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
			hashes[pos] = vpc2FNV1a(b)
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
func EncodeCascadeInt64Into(dst []byte, vals []int64, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColInt64, CascadeCodecRaw, 0, nil, scratch)
	}

	// Copy to uint64 view inside scratch (0 allocs warm).
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	for i := range n {
		u[i] = uint64(vals[i])
	}
	scratch.u64Buf = u

	choice := SelectInt64Codec(vals, scratch)
	body, codec := encodeU64WithFallback(scratch, u, choice, true)
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColInt64, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeInt64Into validates header, CRC32C, optional LZ4 unwrap, and
// codec invariants, decoding into reusable dst (0 B/op, 0 allocs/op warm).
func DecodeCascadeInt64Into(dst []int64, frame []byte, scratch *CascadeScratch) ([]int64, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColInt64, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	if err := decodeU64Body(u, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	scratch.u64Buf = u
	dst = slices.Grow(dst[:0], n)[:n]
	for i := range n {
		dst[i] = int64(u[i])
	}
	return dst, codec, nil
}

// EncodeCascadeFloat64Into encodes vals bit-exactly (preserving -0.0, NaN
// payloads, +-Inf, and subnormals) using the optimal codec cascade + optional
// LZ4 outer wrap (>= 10% smaller) + Castagnoli CRC32C trailer.
func EncodeCascadeFloat64Into(dst []byte, vals []float64, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColFloat64, CascadeCodecRaw, 0, nil, scratch)
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	for i := range n {
		u[i] = math.Float64bits(vals[i])
	}
	scratch.u64Buf = u

	choice := SelectFloat64Codec(vals, scratch)
	body, codec := encodeF64WithFallback(scratch, u, choice)
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColFloat64, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeFloat64Into validates header, CRC32C, optional LZ4 unwrap, and
// codec invariants, restoring bit-exact float64 values into reusable dst.
func DecodeCascadeFloat64Into(dst []float64, frame []byte, scratch *CascadeScratch) ([]float64, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColFloat64, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	if err := decodeU64Body(u, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	scratch.u64Buf = u
	dst = slices.Grow(dst[:0], n)[:n]
	for i := range n {
		dst[i] = math.Float64frombits(u[i])
	}
	return dst, codec, nil
}

// EncodeCascadeBytesInto encodes byte slices using Const/RLE/Dict/Raw +
// optional LZ4 outer wrap (>= 10% smaller) + Castagnoli CRC32C trailer.
func EncodeCascadeBytesInto(dst []byte, vals [][]byte, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColBytes, CascadeCodecRaw, 0, nil, scratch)
	}
	for i := range n {
		if uint64(len(vals[i])) > uint64(vpc2MaxStrBytes) {
			return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
		}
	}
	choice := SelectBytesCodec(vals, scratch)
	body, codec, err := encodeBytesWithFallback(scratch, vals, choice)
	if err != nil {
		return dst[:0], CascadeCodecRaw, false, err
	}
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColBytes, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeBytesViewInto validates header, CRC32C, optional LZ4 unwrap, and
// codec invariants, returning borrowed slices into frame (or scratch.rawBuf
// when LZ4-wrapped). Zero unsafe; 0 B/op, 0 allocs/op warm.
func DecodeCascadeBytesViewInto(dst [][]byte, frame []byte, scratch *CascadeScratch) ([][]byte, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColBytes, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	dst = slices.Grow(dst[:0], n)[:n]
	if err := decodeBytesBody(dst, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	return dst, codec, nil
}

// --- Frame Framing & LZ4 Outer Wrap ---

func finalizeVPC2Frame(dst []byte, kind CascadeColKind, codec CascadeCodec, rows uint32, body []byte, _ *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	total := uint64(vpc2HeaderLen) + uint64(len(body)) + uint64(vpc2TrailerLen)
	if total > uint64(vpc2MaxFrameLen) || uint64(len(body)) > uint64(vpc2MaxRawBody) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	dst = slices.Grow(dst[:0], int(total))
	dst = append(dst, vpc2Magic0, vpc2Magic1, vpc2Magic2, vpc2Magic3, vpc2Version, uint8(kind), uint8(codec), 0)
	dst = binary.LittleEndian.AppendUint32(dst, rows)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = append(dst, body...)
	crc := crc32.Checksum(dst, vpc2CRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, codec, false, nil
}

func finalizeVPC2FrameWithLZ4(dst []byte, kind CascadeColKind, codec CascadeCodec, rows uint32, rawBody []byte, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	rawLen := len(rawBody)
	if uint64(rawLen) > uint64(vpc2MaxRawBody) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	stored := rawBody
	var flags uint8
	lz4Wrapped := false
	// Attempt optional LZ4 outer wrap only when payload is large enough to amortize LZ4.
	if rawLen >= 64 {
		bound := lz4.CompressBlockBound(rawLen)
		if cap(scratch.lz4Buf) < bound {
			scratch.lz4Buf = make([]byte, bound)
		} else {
			scratch.lz4Buf = scratch.lz4Buf[:bound]
		}
		compLen, compErr := scratch.lz4Comp.CompressBlock(rawBody, scratch.lz4Buf)
		// Only accept LZ4 outer wrap when strictly >= 10% smaller.
		if compErr == nil && compLen > 0 && uint64(compLen)*10 <= uint64(rawLen)*9 {
			stored = scratch.lz4Buf[:compLen]
			flags = vpc2FlagLZ4
			lz4Wrapped = true
		}
	}
	total := uint64(vpc2HeaderLen) + uint64(len(stored)) + uint64(vpc2TrailerLen)
	if total > uint64(vpc2MaxFrameLen) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	dst = slices.Grow(dst[:0], int(total))
	dst = append(dst, vpc2Magic0, vpc2Magic1, vpc2Magic2, vpc2Magic3, vpc2Version, uint8(kind), uint8(codec), flags)
	dst = binary.LittleEndian.AppendUint32(dst, rows)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rawLen))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(stored)))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = append(dst, stored...)
	crc := crc32.Checksum(dst, vpc2CRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, codec, lz4Wrapped, nil
}

func openVPC2Frame(frame []byte, wantKind CascadeColKind, scratch *CascadeScratch) (CascadeCodec, int, []byte, error) {
	if len(frame) < vpc2HeaderLen+vpc2TrailerLen || uint64(len(frame)) > uint64(vpc2MaxFrameLen) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if frame[0] != vpc2Magic0 || frame[1] != vpc2Magic1 || frame[2] != vpc2Magic2 || frame[3] != vpc2Magic3 {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if frame[4] != vpc2Version || CascadeColKind(frame[5]) != wantKind {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	codec := CascadeCodec(frame[6])
	flags := frame[7]
	if flags&^vpc2FlagLZ4 != 0 {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if binary.LittleEndian.Uint32(frame[20:24]) != 0 {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	rows := binary.LittleEndian.Uint32(frame[8:12])
	rawLen := binary.LittleEndian.Uint32(frame[12:16])
	storedLen := binary.LittleEndian.Uint32(frame[16:20])
	if rows > vpc2MaxRows || rawLen > vpc2MaxRawBody || storedLen > vpc2MaxFrameLen {
		return CascadeCodecRaw, 0, nil, ErrCascadeLimit
	}
	if uint64(vpc2HeaderLen)+uint64(storedLen)+uint64(vpc2TrailerLen) != uint64(len(frame)) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if flags&vpc2FlagLZ4 == 0 && storedLen != rawLen {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}

	// Verify Castagnoli CRC32C integrity trailer before trusting any payload bytes.
	payloadEnd := len(frame) - vpc2TrailerLen
	wantCRC := binary.LittleEndian.Uint32(frame[payloadEnd:])
	if gotCRC := crc32.Checksum(frame[:payloadEnd], vpc2CRCTable); gotCRC != wantCRC {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}

	stored := frame[vpc2HeaderLen:payloadEnd]
	if flags&vpc2FlagLZ4 == 0 {
		return codec, int(rows), stored, nil
	}
	if cap(scratch.rawBuf) < int(rawLen) {
		scratch.rawBuf = make([]byte, int(rawLen))
	} else {
		scratch.rawBuf = scratch.rawBuf[:int(rawLen)]
	}
	uncomp, err := lz4.UncompressBlock(stored, scratch.rawBuf)
	if err != nil || uncomp != int(rawLen) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	return codec, int(rows), scratch.rawBuf, nil
}

// --- Int64 / Float64 Codecs ---

func encodeU64WithFallback(scratch *CascadeScratch, vals []uint64, choice CascadeCodec, _ bool) ([]byte, CascadeCodec) {
	n := len(vals)
	rawSize := n * 8
	var ok bool
	buf := scratch.bodyBuf[:0]
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeU64Const(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeU64RLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE
		}
	case CascadeCodecDoubleDelta:
		if buf, ok = tryEncodeU64DoubleDelta(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDoubleDelta
		}
	case CascadeCodecDeltaFOR:
		if buf, ok = tryEncodeU64DeltaFOR(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDeltaFOR
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeU64Dict(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDict
		}
	}
	// If sampling picked a codec that didn't beat Raw on the full chunk, fall back cleanly.
	buf = encodeU64Raw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw
}

func encodeF64WithFallback(scratch *CascadeScratch, vals []uint64, choice CascadeCodec) ([]byte, CascadeCodec) {
	n := len(vals)
	rawSize := n * 8
	var ok bool
	buf := scratch.bodyBuf[:0]
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeU64Const(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeU64RLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE
		}
	case CascadeCodecGorilla:
		if buf, ok = tryEncodeGorillaXOR(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecGorilla
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeU64Dict(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDict
		}
	}
	buf = encodeU64Raw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw
}

func tryEncodeU64Const(dst []byte, vals []uint64) ([]byte, bool) {
	first := vals[0]
	for i := 1; i < len(vals); i++ {
		if vals[i] != first {
			return dst[:0], false
		}
	}
	return binary.LittleEndian.AppendUint64(dst[:0], first), true
}

func tryEncodeU64RLE(dst []byte, vals []uint64, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0) // placeholder runCount
	cur := vals[0]
	cnt := uint32(1)
	runs := uint32(0)
	for i := 1; i < n; i++ {
		if vals[i] == cur {
			cnt++
			continue
		}
		if len(dst)+12 >= maxBytes {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint64(dst, cur)
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		runs++
		cur = vals[i]
		cnt = 1
	}
	if len(dst)+12 >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst, cur)
	dst = binary.LittleEndian.AppendUint32(dst, cnt)
	runs++
	binary.LittleEndian.PutUint32(dst[0:4], runs)
	return dst, true
}

func tryEncodeU64DeltaFOR(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n < 2 {
		return dst[:0], false
	}
	first := vals[0]
	d0 := int64(vals[1] - first)
	minD, maxD := d0, d0
	for i := 2; i < n; i++ {
		d := int64(vals[i] - vals[i-1])
		if d < minD {
			minD = d
		}
		if d > maxD {
			maxD = d
		}
	}
	baseD := uint64(minD)
	width := bits.Len64(uint64(maxD) - uint64(minD))
	total := 17 + vpc2PackedBytes(n-1, width)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst[:0], first)
	dst = binary.LittleEndian.AppendUint64(dst, baseD)
	dst = append(dst, uint8(width))
	if width == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
	for i := 1; i < n; i++ {
		pack[i-1] = (vals[i] - vals[i-1]) - baseD
	}
	scratch.packBuf = pack
	return vpc2AppendBitpacked(dst, pack, width), true
}

func tryEncodeU64DoubleDelta(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n < 3 {
		return tryEncodeU64DeltaFOR(dst, vals, scratch, maxBytes)
	}
	first := vals[0]
	firstD := vals[1] - first
	prevD := firstD
	dd0 := int64((vals[2] - vals[1]) - prevD)
	minDD, maxDD := dd0, dd0
	prevD = vals[2] - vals[1]
	for i := 3; i < n; i++ {
		d := vals[i] - vals[i-1]
		dd := int64(d - prevD)
		if dd < minDD {
			minDD = dd
		}
		if dd > maxDD {
			maxDD = dd
		}
		prevD = d
	}
	baseDD := uint64(minDD)
	width := bits.Len64(uint64(maxDD) - uint64(minDD))
	total := 25 + vpc2PackedBytes(n-2, width)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst[:0], first)
	dst = binary.LittleEndian.AppendUint64(dst, firstD)
	dst = binary.LittleEndian.AppendUint64(dst, baseDD)
	dst = append(dst, uint8(width))
	if width == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n-2)[:n-2]
	prevD = firstD
	for i := 2; i < n; i++ {
		d := vals[i] - vals[i-1]
		pack[i-2] = (d - prevD) - baseDD
		prevD = d
	}
	scratch.packBuf = pack
	return vpc2AppendBitpacked(dst, pack, width), true
}

// tryEncodeGorillaXOR encodes bit-exact float64 values using Gorilla/Chimp XOR
// windowing (LSB-first safe bit writer, zero unsafe).
func tryEncodeGorillaXOR(dst []byte, vals []uint64, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint64(dst[:0], vals[0])
	if n == 1 {
		return dst, true
	}
	var bw vpc2BitWriter
	bw.buf = dst
	prev := vals[0]
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		cur := vals[i]
		xor := cur ^ prev
		prev = cur
		if xor == 0 {
			bw.writeBits(0, 1)
		} else {
			lead := min(bits.LeadingZeros64(xor), 31)
			trail := bits.TrailingZeros64(xor)
			sig := 64 - lead - trail
			if prevLead != 255 && lead >= prevLead && trail >= prevTrail {
				bw.writeBits(1, 2) // control bits: 1 (nonzero), 0 (reuse window) LSB-first
				bw.writeBits(xor>>uint(prevTrail), prevSig)
			} else {
				bw.writeBits(3, 2) // control bits: 1 (nonzero), 1 (new window) LSB-first
				bw.writeBits(uint64(lead), 5)
				bw.writeBits(uint64(sig-1), 6)
				bw.writeBits(xor>>uint(trail), sig)
				prevLead, prevTrail, prevSig = lead, trail, sig
			}
		}
		if len(bw.buf)+9 >= maxBytes {
			return dst[:0], false
		}
	}
	out := bw.flush()
	if len(out) >= maxBytes {
		return dst[:0], false
	}
	return out, true
}

func tryEncodeU64Dict(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	scratch.resetDict()
	codes := slices.Grow(scratch.codes[:0], n)[:n]
	mask := uint64(vpc2DictHashSize - 1)
	for i := range n {
		v := vals[i]
		h := vpc2Mix64(v)
		pos := h & mask
		for {
			slot := &scratch.dictSlots[pos]
			if slot.used == 0 {
				if len(scratch.dictU64) >= vpc2MaxDictCount {
					scratch.codes = codes
					return dst[:0], false
				}
				idx := int32(len(scratch.dictU64))
				scratch.dictU64 = append(scratch.dictU64, v)
				slot.hash = h
				slot.entry = idx
				slot.used = 1
				scratch.dictUsed = append(scratch.dictUsed, uint32(pos))
				codes[i] = uint32(idx)
				break
			}
			if slot.hash == h && scratch.dictU64[slot.entry] == v {
				codes[i] = uint32(slot.entry)
				break
			}
			pos = (pos + 1) & mask
		}
	}
	scratch.codes = codes
	dc := len(scratch.dictU64)
	cw := bits.Len(uint(max(1, dc-1)))
	total := 4 + dc*8 + 1 + vpc2PackedBytes(n, cw)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(dc))
	for i := range dc {
		dst = binary.LittleEndian.AppendUint64(dst, scratch.dictU64[i])
	}
	dst = append(dst, uint8(cw))
	if cw == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n)[:n]
	for i := range n {
		pack[i] = uint64(codes[i])
	}
	scratch.packBuf = pack
	return vpc2AppendBitpacked(dst, pack, cw), true
}

func encodeU64Raw(dst []byte, vals []uint64) []byte {
	n := len(vals)
	dst = appendZeroTail(dst[:0], n*8)
	for i := range n {
		binary.LittleEndian.PutUint64(dst[i*8:], vals[i])
	}
	return dst
}

func decodeU64Body(dst []uint64, src []byte, codec CascadeCodec, scratch *CascadeScratch) error {
	n := len(dst)
	switch codec {
	case CascadeCodecConst:
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		v := binary.LittleEndian.Uint64(src)
		for i := range n {
			dst[i] = v
		}
		return nil

	case CascadeCodecRaw:
		if uint64(len(src)) != uint64(n)*8 {
			return ErrCascadeCorrupt
		}
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
		return nil

	case CascadeCodecRLE:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) || uint64(len(src)-4) != uint64(runs)*12 {
			return ErrCascadeCorrupt
		}
		pos := 4
		out := 0
		for range runs {
			val := binary.LittleEndian.Uint64(src[pos : pos+8])
			cnt := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
			pos += 12
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) {
				return ErrCascadeCorrupt
			}
			end := out + int(cnt)
			for i := out; i < end; i++ {
				dst[i] = val
			}
			out = end
		}
		if out != n {
			return ErrCascadeCorrupt
		}
		return nil

	case CascadeCodecDeltaFOR:
		if len(src) < 17 {
			return ErrCascadeCorrupt
		}
		first := binary.LittleEndian.Uint64(src[0:8])
		baseD := binary.LittleEndian.Uint64(src[8:16])
		width := int(src[16])
		if width > 64 || n < 2 {
			return ErrCascadeCorrupt
		}
		packed := src[17:]
		dst[0] = first
		if width == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			cur := first
			for i := 1; i < n; i++ {
				cur += baseD
				dst[i] = cur
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		if err := vpc2UnpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		cur := first
		for i := 1; i < n; i++ {
			cur += baseD + pack[i-1]
			dst[i] = cur
		}
		return nil

	case CascadeCodecDoubleDelta:
		if n < 3 {
			return decodeU64Body(dst, src, CascadeCodecDeltaFOR, scratch)
		}
		if len(src) < 25 {
			return ErrCascadeCorrupt
		}
		first := binary.LittleEndian.Uint64(src[0:8])
		firstD := binary.LittleEndian.Uint64(src[8:16])
		baseDD := binary.LittleEndian.Uint64(src[16:24])
		width := int(src[24])
		if width > 64 {
			return ErrCascadeCorrupt
		}
		packed := src[25:]
		dst[0] = first
		dst[1] = first + firstD
		prevD := firstD
		cur := dst[1]
		if width == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			for i := 2; i < n; i++ {
				d := prevD + baseDD
				cur += d
				dst[i] = cur
				prevD = d
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-2)[:n-2]
		if err := vpc2UnpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := 2; i < n; i++ {
			d := prevD + baseDD + pack[i-2]
			cur += d
			dst[i] = cur
			prevD = d
		}
		return nil

	case CascadeCodecGorilla:
		return decodeGorillaU64Into(dst, src, n)

	case CascadeCodecDict:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		dc := binary.LittleEndian.Uint32(src[0:4])
		if dc == 0 || dc > vpc2MaxDictCount {
			return ErrCascadeCorrupt
		}
		tableEnd := uint64(4) + uint64(dc)*8
		if tableEnd+1 > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		dictU := slices.Grow(scratch.dictU64[:0], int(dc))[:int(dc)]
		for i := range int(dc) {
			dictU[i] = binary.LittleEndian.Uint64(src[4+i*8:])
		}
		scratch.dictU64 = dictU
		cw := int(src[int(tableEnd)])
		if cw != bits.Len(uint(dc-1)) {
			return ErrCascadeCorrupt
		}
		packed := src[int(tableEnd)+1:]
		if cw == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			v := dictU[0]
			for i := range n {
				dst[i] = v
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := vpc2UnpackBitpacked(pack, packed, cw); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := range n {
			code := pack[i]
			if code >= uint64(dc) {
				return ErrCascadeCorrupt
			}
			dst[i] = dictU[code]
		}
		return nil

	default:
		return ErrCascadeCorrupt
	}
}

// --- Bytes Codecs ---

func encodeBytesWithFallback(scratch *CascadeScratch, vals [][]byte, choice CascadeCodec) ([]byte, CascadeCodec, error) {
	n := len(vals)
	rawSize := (n + 1) * 4
	for i := range n {
		rawSize += len(vals[i])
	}
	var ok bool
	buf := scratch.bodyBuf[:0]
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeBytesConst(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst, nil
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeBytesRLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE, nil
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeBytesDict(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDict, nil
		}
	}
	buf = encodeBytesRaw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw, nil
}

func tryEncodeBytesConst(dst []byte, vals [][]byte) ([]byte, bool) {
	first := vals[0]
	for i := 1; i < len(vals); i++ {
		if !bytes.Equal(vals[i], first) {
			return dst[:0], false
		}
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(len(first)))
	return append(dst, first...), true
}

func tryEncodeBytesRLE(dst []byte, vals [][]byte, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0)
	cur := vals[0]
	cnt := uint32(1)
	runs := uint32(0)
	for i := 1; i < n; i++ {
		if bytes.Equal(vals[i], cur) {
			cnt++
			continue
		}
		if len(dst)+8+len(cur) >= maxBytes {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
		dst = append(dst, cur...)
		runs++
		cur = vals[i]
		cnt = 1
	}
	if len(dst)+8+len(cur) >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst, cnt)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
	dst = append(dst, cur...)
	runs++
	binary.LittleEndian.PutUint32(dst[0:4], runs)
	return dst, true
}

func tryEncodeBytesDict(dst []byte, vals [][]byte, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	scratch.resetDict()
	codes := slices.Grow(scratch.codes[:0], n)[:n]
	mask := uint64(vpc2DictHashSize - 1)
	dictBytesLen := 0
	for i := range n {
		s := vals[i]
		h := vpc2FNV1a(s)
		pos := h & mask
		for {
			slot := &scratch.dictSlots[pos]
			if slot.used == 0 {
				if len(scratch.dictSpans) >= vpc2MaxDictCount || dictBytesLen+len(s) >= maxBytes {
					scratch.codes = codes
					return dst[:0], false
				}
				idx := int32(len(scratch.dictSpans))
				scratch.dictSpans = append(scratch.dictSpans, vpc2Span{off: uint32(i), len: uint32(len(s))})
				dictBytesLen += len(s)
				slot.hash = h
				slot.entry = idx
				slot.used = 1
				scratch.dictUsed = append(scratch.dictUsed, uint32(pos))
				codes[i] = uint32(idx)
				break
			}
			if slot.hash == h && bytes.Equal(vals[scratch.dictSpans[slot.entry].off], s) {
				codes[i] = uint32(slot.entry)
				break
			}
			pos = (pos + 1) & mask
		}
	}
	scratch.codes = codes
	dc := len(scratch.dictSpans)
	cw := bits.Len(uint(max(1, dc-1)))
	total := 4 + (dc+1)*4 + dictBytesLen + 1 + vpc2PackedBytes(n, cw)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(dc))
	var off uint32
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	for _, sp := range scratch.dictSpans {
		off += sp.len
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for _, sp := range scratch.dictSpans {
		dst = append(dst, vals[sp.off]...)
	}
	dst = append(dst, uint8(cw))
	if cw == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n)[:n]
	for i := range n {
		pack[i] = uint64(codes[i])
	}
	scratch.packBuf = pack
	return vpc2AppendBitpacked(dst, pack, cw), true
}

func encodeBytesRaw(dst []byte, vals [][]byte) []byte {
	n := len(vals)
	var off uint32
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0)
	for i := range n {
		off += uint32(len(vals[i]))
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for i := range n {
		dst = append(dst, vals[i]...)
	}
	return dst
}

func decodeBytesBody(dst [][]byte, src []byte, codec CascadeCodec, scratch *CascadeScratch) error {
	n := len(dst)
	switch codec {
	case CascadeCodecConst:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		ln := binary.LittleEndian.Uint32(src[0:4])
		if uint64(ln) > uint64(vpc2MaxStrBytes) || uint64(4)+uint64(ln) != uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		v := src[4 : 4+ln : 4+ln]
		for i := range n {
			dst[i] = v
		}
		return nil

	case CascadeCodecRLE:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) {
			return ErrCascadeCorrupt
		}
		pos := 4
		out := 0
		for range runs {
			if uint64(pos)+8 > uint64(len(src)) {
				return ErrCascadeCorrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			ln := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) ||
				uint64(ln) > uint64(vpc2MaxStrBytes) || uint64(pos)+uint64(ln) > uint64(len(src)) {
				return ErrCascadeCorrupt
			}
			v := src[pos : pos+int(ln) : pos+int(ln)]
			pos += int(ln)
			end := out + int(cnt)
			for i := out; i < end; i++ {
				dst[i] = v
			}
			out = end
		}
		if out != n || pos != len(src) {
			return ErrCascadeCorrupt
		}
		return nil

	case CascadeCodecDict:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		dc := binary.LittleEndian.Uint32(src[0:4])
		if dc == 0 || dc > vpc2MaxDictCount {
			return ErrCascadeCorrupt
		}
		offBytes := uint64(dc+1) * 4
		if uint64(4)+offBytes > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		offSec := src[4 : 4+int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrCascadeCorrupt
		}
		totalBytes := binary.LittleEndian.Uint32(offSec[dc*4 : dc*4+4])
		dataStart := uint64(4) + offBytes
		if dataStart+uint64(totalBytes)+1 > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		dictData := src[dataStart : dataStart+uint64(totalBytes)]
		spans := slices.Grow(scratch.dictSpans[:0], int(dc))[:int(dc)]
		prev := uint32(0)
		for i := range int(dc) {
			end := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if end < prev || end > totalBytes || uint64(end-prev) > uint64(vpc2MaxStrBytes) {
				return ErrCascadeCorrupt
			}
			spans[i] = vpc2Span{off: prev, len: end - prev}
			prev = end
		}
		scratch.dictSpans = spans
		widthPos := int(dataStart + uint64(totalBytes))
		cw := int(src[widthPos])
		if cw != bits.Len(uint(dc-1)) {
			return ErrCascadeCorrupt
		}
		packed := src[widthPos+1:]
		if cw == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			sp := spans[0]
			v := dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
			for i := range n {
				dst[i] = v
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := vpc2UnpackBitpacked(pack, packed, cw); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := range n {
			code := pack[i]
			if code >= uint64(dc) {
				return ErrCascadeCorrupt
			}
			sp := spans[code]
			dst[i] = dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
		}
		return nil

	case CascadeCodecRaw:
		offBytes := uint64(n+1) * 4
		if offBytes > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		offSec := src[0:int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrCascadeCorrupt
		}
		rawBytes := src[int(offBytes):]
		rawLen := uint32(len(rawBytes))
		prev := uint32(0)
		for i := range n {
			end := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if end < prev || end > rawLen || uint64(end-prev) > uint64(vpc2MaxStrBytes) {
				return ErrCascadeCorrupt
			}
			dst[i] = rawBytes[prev:end:end]
			prev = end
		}
		if prev != rawLen {
			return ErrCascadeCorrupt
		}
		return nil

	default:
		return ErrCascadeCorrupt
	}
}

// --- Safe Bit Writer / Reader & Bitpackers (zero unsafe) ---

type vpc2BitWriter struct {
	buf     []byte
	acc     uint64
	accBits int
}

func (w *vpc2BitWriter) writeBits(val uint64, width int) {
	if width <= 0 {
		return
	}
	if width < 64 {
		val &= (uint64(1) << uint(width)) - 1
	}
	rem := 64 - w.accBits
	w.acc |= val << uint(w.accBits)
	if width > rem {
		w.buf = binary.LittleEndian.AppendUint64(w.buf, w.acc)
		w.acc = val >> uint(rem)
		w.accBits = width - rem
		return
	}
	w.accBits += width
	for w.accBits >= 8 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.accBits -= 8
	}
}

func (w *vpc2BitWriter) flush() []byte {
	for w.accBits > 0 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.accBits -= 8
	}
	return w.buf
}

type vpc2BitReader struct {
	src     []byte
	pos     int
	acc     uint64
	accBits int
}

func (r *vpc2BitReader) readBits(width int) (uint64, bool) {
	if width <= 0 {
		return 0, true
	}
	for r.accBits <= 56 && r.pos < len(r.src) {
		r.acc |= uint64(r.src[r.pos]) << uint(r.accBits)
		r.pos++
		r.accBits += 8
	}
	if r.accBits >= width {
		var val uint64
		if width == 64 {
			val = r.acc
			r.acc = 0
		} else {
			val = r.acc & ((uint64(1) << uint(width)) - 1)
			r.acc >>= uint(width)
		}
		r.accBits -= width
		return val, true
	}
	// Boundary spanning >56 bits across the 9th byte.
	val := r.acc
	have := r.accBits
	r.acc = 0
	r.accBits = 0
	for have < width {
		if r.pos >= len(r.src) {
			return 0, false
		}
		b := uint64(r.src[r.pos])
		r.pos++
		need := width - have
		if need >= 8 {
			val |= b << uint(have)
			have += 8
		} else {
			val |= (b & ((1 << uint(need)) - 1)) << uint(have)
			r.acc = b >> uint(need)
			r.accBits = 8 - need
			have = width
		}
	}
	return val, true
}

func (r *vpc2BitReader) doneZero() bool {
	return r.pos == len(r.src) && r.acc == 0
}

func vpc2PackedBytes(n, width int) int {
	if n <= 0 || width <= 0 {
		return 0
	}
	return int((uint64(n)*uint64(width) + 7) >> 3)
}

func vpc2AppendBitpacked(dst []byte, vals []uint64, width int) []byte {
	n := len(vals)
	if n == 0 || width == 0 {
		return dst
	}
	totalBytes := vpc2PackedBytes(n, width)
	start := len(dst)
	dst = appendZeroTail(dst, totalBytes)
	buf := dst[start:]
	switch width {
	case 8:
		for i := range n {
			buf[i] = byte(vals[i])
		}
	case 16:
		for i := range n {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(vals[i]))
		}
	case 32:
		for i := range n {
			binary.LittleEndian.PutUint32(buf[i*4:], uint32(vals[i]))
		}
	case 64:
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			v := vals[i] & mask
			rem := 64 - accBits
			acc |= v << uint(accBits)
			if width > rem {
				binary.LittleEndian.PutUint64(buf[pos:], acc)
				pos += 8
				acc = v >> uint(rem)
				accBits = width - rem
			} else {
				accBits += width
				for accBits >= 8 {
					buf[pos] = byte(acc)
					pos++
					acc >>= 8
					accBits -= 8
				}
			}
		}
		for accBits > 0 {
			buf[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	return dst
}

func vpc2UnpackBitpacked(dst []uint64, src []byte, width int) error {
	n := len(dst)
	if width <= 0 || width > 64 {
		return ErrCascadeCorrupt
	}
	if uint64(len(src)) != uint64(vpc2PackedBytes(n, width)) {
		return ErrCascadeCorrupt
	}
	if n == 0 {
		return nil
	}
	switch width {
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			for accBits <= 56 && pos < len(src) {
				acc |= uint64(src[pos]) << uint(accBits)
				pos++
				accBits += 8
			}
			if accBits < width {
				val := acc
				have := accBits
				acc = 0
				accBits = 0
				for have < width {
					if pos >= len(src) {
						return ErrCascadeCorrupt
					}
					b := uint64(src[pos])
					pos++
					need := width - have
					if need >= 8 {
						val |= b << uint(have)
						have += 8
					} else {
						val |= (b & ((1 << uint(need)) - 1)) << uint(have)
						acc = b >> uint(need)
						accBits = 8 - need
						have = width
					}
				}
				dst[i] = val
				continue
			}
			dst[i] = acc & mask
			acc >>= uint(width)
			accBits -= width
		}
		if pos != len(src) || acc != 0 {
			return ErrCascadeCorrupt
		}
	}
	return nil
}

func vpc2Mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func vpc2FNV1a(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func decodeGorillaU64Into(dst []uint64, src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	dst[0] = prev
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := vpc2BitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			dst[i] = prev
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(prevTrail)
			dst[i] = prev
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(trail)
			dst[i] = prev
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func decodeGorillaFloat64Into(dst []float64, src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	dst[0] = math.Float64frombits(prev)
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := vpc2BitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			dst[i] = math.Float64frombits(prev)
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(prevTrail)
			dst[i] = math.Float64frombits(prev)
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(trail)
			dst[i] = math.Float64frombits(prev)
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func validateGorillaStream(src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := vpc2BitReader{src: src[8:]}
	prevLead, prevSig := 255, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			if _, ok := br.readBits(prevSig); !ok {
				return ErrCascadeCorrupt
			}
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			if _, ok := br.readBits(sig); !ok {
				return ErrCascadeCorrupt
			}
			prevLead, prevSig = lead, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func decodeGorillaAt(src []byte, row int) (uint64, bool) {
	if len(src) < 8 || row < 0 {
		return 0, false
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	if row == 0 {
		return prev, true
	}
	br := vpc2BitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i <= row; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return 0, false
		}
		if b0 == 0 {
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return 0, false
		}
		if b1 == 0 {
			if prevLead == 255 {
				return 0, false
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return 0, false
			}
			prev ^= bitsVal << uint(prevTrail)
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return 0, false
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return 0, false
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return 0, false
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return 0, false
			}
			prev ^= bitsVal << uint(trail)
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	return prev, true
}

func decodeDoubleDeltaAt(src []byte, row int) (uint64, bool) {
	if len(src) < 25 || row < 0 {
		return 0, false
	}
	first := binary.LittleEndian.Uint64(src[0:8])
	if row == 0 {
		return first, true
	}
	firstD := binary.LittleEndian.Uint64(src[8:16])
	cur := first + firstD
	if row == 1 {
		return cur, true
	}
	baseDD := binary.LittleEndian.Uint64(src[16:24])
	width := int(src[24])
	prevD := firstD
	if width == 0 {
		for i := 2; i <= row; i++ {
			d := prevD + baseDD
			cur += d
			prevD = d
		}
		return cur, true
	}
	br := vpc2BitReader{src: src[25:]}
	for i := 2; i <= row; i++ {
		dd, ok := br.readBits(width)
		if !ok {
			return 0, false
		}
		d := prevD + baseDD + dd
		cur += d
		prevD = d
	}
	return cur, true
}

// Keep unused imports silent if none.
var _ = fmt.Sprintf
