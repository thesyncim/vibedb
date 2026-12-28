package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/memlife"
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

const ransPoolMaxScratch = 1 << 20

var ransScratchPool = memlife.NewPool(nil, (*RANSScratch).resetForPool)

func (sc *RANSScratch) resetForPool() bool {
	sc.revStream = memlife.ReuseCap(sc.revStream, ransPoolMaxScratch)
	sc.work = memlife.ReuseBytes(sc.work, ransPoolMaxScratch)
	sc.trial = memlife.ReuseBytes(sc.trial, ransPoolMaxScratch)
	sc.cand = memlife.ReuseBytes(sc.cand, ransPoolMaxScratch)
	return true
}

func (sc *RANSScratch) acquire() (*RANSScratch, bool) {
	if sc != nil {
		return sc, false
	}
	return ransScratchPool.Get(), true
}

func (sc *RANSScratch) release(pooled bool) {
	if !pooled {
		return
	}
	ransScratchPool.Put(sc)
}

// EncodeRANSInto encodes src into a CRC32C-protected VRA1 frame appended to dst,
// automatically choosing the smallest of raw, const, direct rANS, order-1
// delta+rANS, and order-1 XOR+rANS. When sc is non-nil and warmed, encoding
// performs zero heap allocations.
func EncodeRANSInto(dst, src []byte, sc *RANSScratch) ([]byte, RANSMode, error) {
	if uint64(len(src)) > math.MaxUint32 {
		return dst, RANSModeRaw, ErrRANSInputLimit
	}
	n := len(src)
	if n == 0 {
		base := len(dst)
		out := appendRANSHeader(dst, RANSModeRaw, 0)
		return appendRANSCRC(out, out[base:]), RANSModeRaw, nil
	}

	// Fast uniform/constant check.
	if isUniformBytes(src) {
		return appendRANSConst(dst, uint32(n), src[0]), RANSModeConst, nil
	}

	// Small inputs rarely pay back the frequency table header.
	if n < 32 {
		return appendRANSRaw(dst, src), RANSModeRaw, nil
	}

	sc, pooled := sc.acquire()
	defer sc.release(pooled)

	bestMode := RANSModeRaw
	bestLen := ransHeaderSize + n + ransCRCSize
	sc.trial = sc.trial[:0]

	// Candidate 1: direct rANS.
	bestLen, bestMode = tryRANSCandidate(bestLen, bestMode, src, RANSModeRANS, n, sc)

	work := sc.workBuf(n)

	// Candidate 2: order-1 byte delta + rANS.
	fillRANSDelta(work, src)
	bestLen, bestMode = tryRANSCandidate(bestLen, bestMode, work, RANSModeDeltaRANS, n, sc)

	// Candidate 3: order-1 byte XOR + rANS.
	fillRANSXor(work, src)
	bestLen, bestMode = tryRANSCandidate(bestLen, bestMode, work, RANSModeXorRANS, n, sc)

	if bestMode == RANSModeRaw {
		return appendRANSRaw(dst, src), RANSModeRaw, nil
	}
	return append(dst, sc.trial[:bestLen]...), bestMode, nil
}

func (sc *RANSScratch) workBuf(n int) []byte {
	if cap(sc.work) < n {
		sc.work = make([]byte, n)
	}
	return sc.work[:n]
}

func tryRANSCandidate(bestLen int, bestMode RANSMode, data []byte, mode RANSMode, n int, sc *RANSScratch) (int, RANSMode) {
	if cand, ok := tryEncodeRANSMode(sc.cand[:0], data, mode, n, sc); ok {
		sc.cand = cand
		if len(cand) < bestLen {
			sc.trial, sc.cand = sc.cand, sc.trial
			return len(cand), mode
		}
	}
	return bestLen, bestMode
}

func encodeRANSPrecondInto(dst, src []byte, mode RANSMode, fill func(dst, src []byte), sc *RANSScratch) []byte {
	work := sc.workBuf(len(src))
	fill(work, src)
	if out, ok := tryEncodeRANSMode(dst, work, mode, len(src), sc); ok {
		return out
	}
	return appendRANSRaw(dst, src)
}

// EncodeRANSModeInto encodes src using the explicitly requested mode (used for
// deterministic testing and caller-selected pre-conditioning).
func EncodeRANSModeInto(dst, src []byte, mode RANSMode, sc *RANSScratch) ([]byte, error) {
	if uint64(len(src)) > math.MaxUint32 {
		return dst, ErrRANSInputLimit
	}
	sc, pooled := sc.acquire()
	defer sc.release(pooled)
	n := len(src)
	switch mode {
	case RANSModeRaw:
		return appendRANSRaw(dst, src), nil
	case RANSModeConst:
		if n == 0 || !isUniformBytes(src) {
			return dst, ErrRANSCorrupt
		}
		return appendRANSConst(dst, uint32(n), src[0]), nil
	case RANSModeRANS:
		out, ok := tryEncodeRANSMode(dst, src, RANSModeRANS, n, sc)
		if !ok {
			return appendRANSRaw(dst, src), nil
		}
		return out, nil
	case RANSModeDeltaRANS:
		return encodeRANSPrecondInto(dst, src, RANSModeDeltaRANS, fillRANSDelta, sc), nil
	case RANSModeXorRANS:
		return encodeRANSPrecondInto(dst, src, RANSModeXorRANS, fillRANSXor, sc), nil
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

func appendRANSConst(dst []byte, n uint32, val byte) []byte {
	base := len(dst)
	out := appendRANSHeader(dst, RANSModeConst, n)
	out = append(out, val)
	return appendRANSCRC(out, out[base:])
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

	// Reserve worst-case uint16 stream capacity (at most 1 word per symbol).
	if cap(sc.revStream) < origLen {
		sc.revStream = make([]uint16, origLen)
	}
	rev := sc.revStream[:origLen]
	revLen := 0

	var s0, s1, s2, s3, s4, s5, s6, s7 uint32 = ransL, ransL, ransL, ransL, ransL, ransL, ransL, ransL
	rcpTab := &sc.rcp
	freqTab := &sc.freqs
	cumTab := &sc.cumFreq

	// rANS is LIFO: encode strictly backward so decoder consumes symbols forward
	// from index 0..origLen-1 in lane order (i & 7).
	i := origLen - 1
	if rem := i & 7; rem != 7 {
		states := [ransLanes]uint32{s0, s1, s2, s3, s4, s5, s6, s7}
		for ; i >= 0; i-- {
			lane := i & 7
			s := data[i]
			freq := uint32(freqTab[s])
			x := states[lane]
			if x >= freq<<20 {
				rev[revLen] = uint16(x)
				revLen++
				x >>= 16
			}
			q := uint32((uint64(x) * rcpTab[s]) >> 32)
			if q*freq > x {
				q--
			}
			states[lane] = (q << ransProbBits) + uint32(cumTab[s]) + (x - q*freq)
			if lane == 0 {
				i--
				break
			}
		}
		s0, s1, s2, s3, s4, s5, s6, s7 = states[0], states[1], states[2], states[3], states[4], states[5], states[6], states[7]
	}
	for ; i >= 7; i -= 8 {
		block := data[i-7 : i+1]
		{
			s := block[7]
			freq := uint32(freqTab[s])
			if s7 >= freq<<20 {
				rev[revLen] = uint16(s7)
				revLen++
				s7 >>= 16
			}
			q := uint32((uint64(s7) * rcpTab[s]) >> 32)
			if q*freq > s7 {
				q--
			}
			s7 = (q << ransProbBits) + uint32(cumTab[s]) + (s7 - q*freq)
		}
		{
			s := block[6]
			freq := uint32(freqTab[s])
			if s6 >= freq<<20 {
				rev[revLen] = uint16(s6)
				revLen++
				s6 >>= 16
			}
			q := uint32((uint64(s6) * rcpTab[s]) >> 32)
			if q*freq > s6 {
				q--
			}
			s6 = (q << ransProbBits) + uint32(cumTab[s]) + (s6 - q*freq)
		}
		{
			s := block[5]
			freq := uint32(freqTab[s])
			if s5 >= freq<<20 {
				rev[revLen] = uint16(s5)
				revLen++
				s5 >>= 16
			}
			q := uint32((uint64(s5) * rcpTab[s]) >> 32)
			if q*freq > s5 {
				q--
			}
			s5 = (q << ransProbBits) + uint32(cumTab[s]) + (s5 - q*freq)
		}
		{
			s := block[4]
			freq := uint32(freqTab[s])
			if s4 >= freq<<20 {
				rev[revLen] = uint16(s4)
				revLen++
				s4 >>= 16
			}
			q := uint32((uint64(s4) * rcpTab[s]) >> 32)
			if q*freq > s4 {
				q--
			}
			s4 = (q << ransProbBits) + uint32(cumTab[s]) + (s4 - q*freq)
		}
		{
			s := block[3]
			freq := uint32(freqTab[s])
			if s3 >= freq<<20 {
				rev[revLen] = uint16(s3)
				revLen++
				s3 >>= 16
			}
			q := uint32((uint64(s3) * rcpTab[s]) >> 32)
			if q*freq > s3 {
				q--
			}
			s3 = (q << ransProbBits) + uint32(cumTab[s]) + (s3 - q*freq)
		}
		{
			s := block[2]
			freq := uint32(freqTab[s])
			if s2 >= freq<<20 {
				rev[revLen] = uint16(s2)
				revLen++
				s2 >>= 16
			}
			q := uint32((uint64(s2) * rcpTab[s]) >> 32)
			if q*freq > s2 {
				q--
			}
			s2 = (q << ransProbBits) + uint32(cumTab[s]) + (s2 - q*freq)
		}
		{
			s := block[1]
			freq := uint32(freqTab[s])
			if s1 >= freq<<20 {
				rev[revLen] = uint16(s1)
				revLen++
				s1 >>= 16
			}
			q := uint32((uint64(s1) * rcpTab[s]) >> 32)
			if q*freq > s1 {
				q--
			}
			s1 = (q << ransProbBits) + uint32(cumTab[s]) + (s1 - q*freq)
		}
		{
			s := block[0]
			freq := uint32(freqTab[s])
			if s0 >= freq<<20 {
				rev[revLen] = uint16(s0)
				revLen++
				s0 >>= 16
			}
			q := uint32((uint64(s0) * rcpTab[s]) >> 32)
			if q*freq > s0 {
				q--
			}
			s0 = (q << ransProbBits) + uint32(cumTab[s]) + (s0 - q*freq)
		}
	}
	rev = rev[:revLen]
	sc.revStream = rev

	base := len(dst)
	needStream := revLen * 2
	totalFrame := ransHeaderSize + 2 + numSyms*3 + ransLanes*4 + 4 + needStream + ransCRCSize
	out := dst
	if cap(out)-base < totalFrame {
		grown := make([]byte, base, base+totalFrame)
		copy(grown, out)
		out = grown
	}
	out = out[:base+totalFrame]
	pos := base
	copy(out[pos:pos+4], ransMagic)
	out[pos+4] = byte(mode)
	out[pos+5] = 0 // flags
	binary.LittleEndian.PutUint32(out[pos+6:pos+10], uint32(origLen))
	pos += ransHeaderSize
	binary.LittleEndian.PutUint16(out[pos:pos+2], uint16(numSyms))
	pos += 2
	for i := range numSyms {
		s := sc.symList[i]
		out[pos] = s
		binary.LittleEndian.PutUint16(out[pos+1:pos+3], freqTab[s])
		pos += 3
	}
	binary.LittleEndian.PutUint32(out[pos:pos+4], s0)
	binary.LittleEndian.PutUint32(out[pos+4:pos+8], s1)
	binary.LittleEndian.PutUint32(out[pos+8:pos+12], s2)
	binary.LittleEndian.PutUint32(out[pos+12:pos+16], s3)
	binary.LittleEndian.PutUint32(out[pos+16:pos+20], s4)
	binary.LittleEndian.PutUint32(out[pos+20:pos+24], s5)
	binary.LittleEndian.PutUint32(out[pos+24:pos+28], s6)
	binary.LittleEndian.PutUint32(out[pos+28:pos+32], s7)
	pos += ransLanes * 4
	binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(revLen))
	pos += 4
	// Emit uint16 words in reverse so decoder reads sequentially forward.
	streamOut := out[pos : pos+needStream]
	for i, j := 0, revLen-1; i < revLen; i, j = i+1, j-1 {
		binary.LittleEndian.PutUint16(streamOut[i*2:], rev[j])
	}
	pos += needStream
	crc := crc32.Checksum(out[base:pos], ransCRCTable)
	binary.LittleEndian.PutUint32(out[pos:pos+ransCRCSize], crc)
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
