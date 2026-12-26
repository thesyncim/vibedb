package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
)

const (
	// VRA1 frame layout:
	//   [0..3]       magic "VRA1"
	//   [4]          mode (RANSModeRaw/Const/RANS/DeltaRANS/XorRANS)
	//   [5]          flags (0; any non-zero bit rejected fail-closed)
	//   [6..9]       origLen (uint32 LE)
	//   [10..end-4]  mode payload
	//   [end-4..end] Castagnoli CRC32C (uint32 LE) over [0..end-4]
	ransMagic      = "VRA1"
	ransHeaderSize = 10
	ransCRCSize    = 4
	ransMinFrame   = ransHeaderSize + ransCRCSize

	ransProbBits = 12
	ransScale    = 1 << ransProbBits // 4096
	ransMask     = ransScale - 1
	ransL        = uint32(1) << 16 // 65536; state invariant [ransL, 2^32-1]
	ransLanes    = 8
)

var (
	// ErrRANSCorrupt indicates a malformed, truncated, or CRC-mismatched VRA1 frame.
	ErrRANSCorrupt = errors.New("storeio: corrupt VRA1 rANS frame")
	// ErrRANSInputLimit indicates an input exceeding the uint32 frame or caller limit.
	ErrRANSInputLimit = errors.New("storeio: VRA1 rANS length exceeds limit")
	// ransCRCTable is the immutable Castagnoli CRC32C table shared by all callers.
	ransCRCTable = crc32c.Table
)

// RANSMode identifies the VRA1 payload encoding mode.
type RANSMode uint8

const (
	// RANSModeRaw stores incompressible bytes verbatim.
	RANSModeRaw RANSMode = iota
	// RANSModeConst encodes a uniform single-symbol run in 1 byte.
	RANSModeConst
	// RANSModeRANS encodes bytes directly with 8-way interleaved table-driven rANS.
	RANSModeRANS
	// RANSModeDeltaRANS applies byte-wise order-1 delta pre-conditioning before rANS.
	RANSModeDeltaRANS
	// RANSModeXorRANS applies byte-wise order-1 XOR pre-conditioning before rANS.
	RANSModeXorRANS
)

// RANSScratch holds caller-owned reusable working memory for zero-allocation
// synchronous VRA1 encoding and decoding.
//
// Thread-safety: one RANSScratch serves one goroutine at a time.
type RANSScratch struct {
	counts    [256]uint32
	freqs     [256]uint16
	cumFreq   [256]uint16
	rcp       [256]uint64
	symList   [256]uint8
	decTab    [ransScale]uint32 // L1-resident: (sym<<24)|(bias<<12)|freq
	revStream []uint16
	work      []byte
	trial     []byte
	cand      []byte
}

// EncodeRANSInto encodes src into a CRC32C-protected VRA1 frame appended to dst,
// automatically choosing the smallest of raw, const, direct rANS, order-1
// delta+rANS, and order-1 XOR+rANS. When sc is non-nil and warmed, encoding
// performs zero heap allocations.
func EncodeRANSInto(dst, src []byte, sc *RANSScratch) ([]byte, RANSMode, error) {
	if uint64(len(src)) > math.MaxUint32 {
		return dst, RANSModeRaw, ErrRANSInputLimit
	}
	if sc == nil {
		sc = &RANSScratch{}
	}
	n := len(src)
	if n == 0 {
		base := len(dst)
		out := appendRANSHeader(dst, RANSModeRaw, 0)
		return appendRANSCRC(out, out[base:]), RANSModeRaw, nil
	}

	// Fast uniform/constant check.
	if isUniformBytes(src) {
		base := len(dst)
		out := appendRANSHeader(dst, RANSModeConst, uint32(n))
		out = append(out, src[0])
		return appendRANSCRC(out, out[base:]), RANSModeConst, nil
	}

	// Small inputs rarely pay back the frequency table header.
	if n < 32 {
		return appendRANSRaw(dst, src), RANSModeRaw, nil
	}

	bestMode := RANSModeRaw
	bestLen := ransHeaderSize + n + ransCRCSize
	sc.trial = sc.trial[:0]

	// Candidate 1: direct rANS.
	if cand, ok := tryEncodeRANSMode(sc.cand[:0], src, RANSModeRANS, n, sc); ok {
		sc.cand = cand
		if len(cand) < bestLen {
			bestLen = len(cand)
			bestMode = RANSModeRANS
			sc.trial, sc.cand = sc.cand, sc.trial
		}
	}

	if cap(sc.work) < n {
		sc.work = make([]byte, n)
	}
	work := sc.work[:n]

	// Candidate 2: order-1 byte delta + rANS.
	fillRANSDelta(work, src)
	if cand, ok := tryEncodeRANSMode(sc.cand[:0], work, RANSModeDeltaRANS, n, sc); ok {
		sc.cand = cand
		if len(cand) < bestLen {
			bestLen = len(cand)
			bestMode = RANSModeDeltaRANS
			sc.trial, sc.cand = sc.cand, sc.trial
		}
	}

	// Candidate 3: order-1 byte XOR + rANS.
	fillRANSXor(work, src)
	if cand, ok := tryEncodeRANSMode(sc.cand[:0], work, RANSModeXorRANS, n, sc); ok {
		sc.cand = cand
		if len(cand) < bestLen {
			bestLen = len(cand)
			bestMode = RANSModeXorRANS
			sc.trial, sc.cand = sc.cand, sc.trial
		}
	}

	if bestMode == RANSModeRaw {
		return appendRANSRaw(dst, src), RANSModeRaw, nil
	}
	return append(dst, sc.trial[:bestLen]...), bestMode, nil
}

// EncodeRANSModeInto encodes src using the explicitly requested mode (used for
// deterministic testing and caller-selected pre-conditioning).
func EncodeRANSModeInto(dst, src []byte, mode RANSMode, sc *RANSScratch) ([]byte, error) {
	if uint64(len(src)) > math.MaxUint32 {
		return dst, ErrRANSInputLimit
	}
	if sc == nil {
		sc = &RANSScratch{}
	}
	n := len(src)
	switch mode {
	case RANSModeRaw:
		return appendRANSRaw(dst, src), nil
	case RANSModeConst:
		if n == 0 || !isUniformBytes(src) {
			return dst, ErrRANSCorrupt
		}
		base := len(dst)
		out := appendRANSHeader(dst, RANSModeConst, uint32(n))
		out = append(out, src[0])
		return appendRANSCRC(out, out[base:]), nil
	case RANSModeRANS:
		out, ok := tryEncodeRANSMode(dst, src, RANSModeRANS, n, sc)
		if !ok {
			return appendRANSRaw(dst, src), nil
		}
		return out, nil
	case RANSModeDeltaRANS:
		if cap(sc.work) < n {
			sc.work = make([]byte, n)
		}
		work := sc.work[:n]
		fillRANSDelta(work, src)
		out, ok := tryEncodeRANSMode(dst, work, RANSModeDeltaRANS, n, sc)
		if !ok {
			return appendRANSRaw(dst, src), nil
		}
		return out, nil
	case RANSModeXorRANS:
		if cap(sc.work) < n {
			sc.work = make([]byte, n)
		}
		work := sc.work[:n]
		fillRANSXor(work, src)
		out, ok := tryEncodeRANSMode(dst, work, RANSModeXorRANS, n, sc)
		if !ok {
			return appendRANSRaw(dst, src), nil
		}
		return out, nil
	default:
		return dst, ErrRANSCorrupt
	}
}

func isUniformBytes(src []byte) bool {
	if len(src) == 0 {
		return false
	}
	first := src[0]
	for i := 1; i < len(src); i++ {
		if src[i] != first {
			return false
		}
	}
	return true
}

func fillRANSDelta(dst, src []byte) {
	if len(src) == 0 {
		return
	}
	dst[0] = src[0]
	for i := 1; i < len(src); i++ {
		dst[i] = src[i] - src[i-1]
	}
}

func fillRANSXor(dst, src []byte) {
	if len(src) == 0 {
		return
	}
	dst[0] = src[0]
	for i := 1; i < len(src); i++ {
		dst[i] = src[i] ^ src[i-1]
	}
}

func appendRANSRaw(dst, src []byte) []byte {
	base := len(dst)
	out := appendRANSHeader(dst, RANSModeRaw, uint32(len(src)))
	out = append(out, src...)
	return appendRANSCRC(out, out[base:])
}

func appendRANSHeader(dst []byte, mode RANSMode, origLen uint32) []byte {
	var hdr [ransHeaderSize]byte
	copy(hdr[0:4], ransMagic)
	hdr[4] = byte(mode)
	hdr[5] = 0 // flags
	binary.LittleEndian.PutUint32(hdr[6:10], origLen)
	return append(dst, hdr[:]...)
}

func appendRANSCRC(dst, frameBody []byte) []byte {
	crc := crc32.Checksum(frameBody, ransCRCTable)
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], crc)
	return append(dst, b[:]...)
}

func tryEncodeRANSMode(dst, data []byte, mode RANSMode, origLen int, sc *RANSScratch) ([]byte, bool) {
	if origLen == 0 {
		return dst, false
	}
	clear(sc.counts[:])
	for _, b := range data {
		sc.counts[b]++
	}
	numSyms := normalizeRANSFreqs(&sc.counts, &sc.freqs, &sc.cumFreq, &sc.symList, origLen)
	if numSyms < 2 {
		return dst, false
	}
	// Precompute 64-bit reciprocal multipliers for branchless division-free encode:
	//   q = bits.Mul64(x, rcp[s]) >> 32  (for x < 2^32, freq in [1, 4095]).
	// Using (2^32 / freq) with +1 fixup guarantees exact unsigned floor division.
	for i := range numSyms {
		s := sc.symList[i]
		f := uint64(sc.freqs[s])
		sc.rcp[s] = (uint64(1)<<32 + f - 1) / f
	}

	// Reserve worst-case uint16 stream capacity (<= len(data) uint16 words).
	if cap(sc.revStream) < origLen+16 {
		sc.revStream = make([]uint16, 0, origLen+16)
	}
	rev := sc.revStream[:0]

	var states [ransLanes]uint32
	for l := range ransLanes {
		states[l] = ransL
	}

	// rANS is LIFO: encode strictly backward so decoder consumes symbols forward
	// from index 0..origLen-1 in lane order (i & 7).
	for i := origLen - 1; i >= 0; i-- {
		lane := i & (ransLanes - 1)
		s := data[i]
		freq := uint32(sc.freqs[s])
		xMax := freq << (16 + (16 - ransProbBits)) // freq << 20
		x := states[lane]
		if x >= xMax {
			rev = append(rev, uint16(x))
			x >>= 16
		}
		// Exact quotient q = x / freq via reciprocal multiply.
		q := uint32((uint64(x) * sc.rcp[s]) >> 32)
		if q*freq > x {
			q--
		}
		r := x - q*freq
		states[lane] = (q << ransProbBits) + uint32(sc.cumFreq[s]) + r
	}
	sc.revStream = rev

	base := len(dst)
	out := appendRANSHeader(dst, mode, uint32(origLen))
	var ns [2]byte
	binary.LittleEndian.PutUint16(ns[:], uint16(numSyms))
	out = append(out, ns[:]...)
	for i := range numSyms {
		s := sc.symList[i]
		var ent [3]byte
		ent[0] = s
		binary.LittleEndian.PutUint16(ent[1:3], sc.freqs[s])
		out = append(out, ent[:]...)
	}
	var stBuf [ransLanes * 4]byte
	for l := range ransLanes {
		binary.LittleEndian.PutUint32(stBuf[l*4:l*4+4], states[l])
	}
	out = append(out, stBuf[:]...)
	var wc [4]byte
	binary.LittleEndian.PutUint32(wc[:], uint32(len(rev)))
	out = append(out, wc[:]...)
	// Emit uint16 words in reverse so decoder reads sequentially forward.
	startStream := len(out)
	need := len(rev) * 2
	if cap(out)-startStream < need {
		grown := make([]byte, startStream, startStream+need+ransCRCSize)
		copy(grown, out)
		out = grown
	}
	out = out[:startStream+need]
	for i := range rev {
		binary.LittleEndian.PutUint16(out[startStream+i*2:startStream+i*2+2], rev[len(rev)-1-i])
	}
	out = appendRANSCRC(out, out[base:])
	return out[base:], true
}

// normalizeRANSFreqs deterministically scales non-zero symbol counts into
// 12-bit frequencies summing exactly to ransScale (4096), guaranteeing every
// occurring symbol has frequency >= 1.
func normalizeRANSFreqs(
	counts *[256]uint32,
	freqs *[256]uint16,
	cumFreq *[256]uint16,
	symList *[256]uint8,
	total int,
) int {
	clear(freqs[:])
	numSyms := 0
	sum := 0
	maxIdx := -1
	maxFreq := uint16(0)
	for s := range 256 {
		c := counts[s]
		if c == 0 {
			continue
		}
		symList[numSyms] = uint8(s)
		numSyms++
		f := uint16((uint64(c) * ransScale) / uint64(total))
		if f == 0 {
			f = 1
		}
		freqs[s] = f
		sum += int(f)
		if f > maxFreq {
			maxFreq = f
			maxIdx = s
		}
	}
	if numSyms < 2 {
		return numSyms
	}
	// Adjust residual against largest frequency bucket(s), preserving freq >= 1.
	diff := ransScale - sum
	if diff > 0 {
		freqs[maxIdx] += uint16(diff)
	} else if diff < 0 {
		rem := -diff
		for rem > 0 {
			best := -1
			bestF := uint16(1)
			for i := range numSyms {
				s := symList[i]
				if freqs[s] > bestF {
					bestF = freqs[s]
					best = int(s)
				}
			}
			if best < 0 {
				break
			}
			take := int(freqs[best] - 1)
			if take > rem {
				take = rem
			}
			freqs[best] -= uint16(take)
			rem -= take
		}
	}
	cum := uint16(0)
	for i := range numSyms {
		s := symList[i]
		cumFreq[s] = cum
		cum += freqs[s]
	}
	return numSyms
}
