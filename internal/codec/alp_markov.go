package codec

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// ALPMagic identifies a lossless AFM1 float64 codec frame.
	ALPMagic = "AFM1"
	// ALPVersion is the canonical AFM1 frame version.
	ALPVersion uint8 = 1

	afmHdrLen = 24

	afmModeRaw           uint8 = 0
	afmModeConst         uint8 = 1
	afmModeRANS          uint8 = 2
	afmModeByteXORRANS   uint8 = 3
	afmModeByteDeltaRANS uint8 = 4
	afmModeALP           uint8 = 5

	afmSubFOR      uint8 = 0
	afmSubDeltaFOR uint8 = 1

	alpMaxExp = 18
)

var (
	// ErrALPCorrupt reports any magic, version, CRC32C, or bounds failure.
	ErrALPCorrupt = errors.New("codec: corrupt AFM1 float64 frame")
	// ErrALPRange reports an out-of-range row index.
	ErrALPRange = errors.New("codec: AFM1 row index out of range")

	alpPow10 = [alpMaxExp + 1]float64{
		1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
		1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
	}
)

// ALPMode identifies the winning MDL strategy stored in an ALPFrame.
type ALPMode uint8

// ALPFrame is an immutable, validated read view over an AFM1 frame.
// Safe for concurrent reads across goroutines.
type ALPFrame struct {
	body         []byte
	forBase      uint64
	count        uint32
	patchCount   uint32
	dataOff      uint32
	dataLen      uint32
	patchIdxOff  uint32
	patchBitsOff uint32
	mode         uint8
	exp          uint8
	fac          uint8
	subMode      uint8
	forWidth     uint8 // bit width if bitPacked else byte width
	bitPacked    bool
	ransEncoded  bool
}

// Count returns the number of float64 values in the frame.
func (f *ALPFrame) Count() int { return int(f.count) }

// Mode returns the MDL-selected encoding mode byte.
func (f *ALPFrame) Mode() ALPMode { return ALPMode(f.mode) }

// Params returns the selected ALP (exp, fac) parameters and exception patch count.
func (f *ALPFrame) Params() (exp, fac uint8, patches uint32) {
	return f.exp, f.fac, f.patchCount
}

// ALPDecodeScratch holds caller-owned reusable buffers for 0 B/op, 0 allocs/op
// warm decoding. Not safe for concurrent use by multiple goroutines.
type ALPDecodeScratch struct {
	rans storeio.RANSScratch
	tmp  []byte
}

func alpEncodeVal(v float64, exp, fac uint8) (int64, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	// Scale using exact decimal powers: v * 10^exp / 10^fac == v * 10^(exp-fac).
	scale := alpPow10[exp-fac]
	sv := v * scale
	if sv > 9e15 || sv < -9e15 {
		return 0, false
	}
	enc := int64(math.RoundToEven(sv))
	dec := alpDecodeVal(enc, exp, fac)
	// Exact IEEE-754 bit comparison preserves -0.0, subnormals, and every mantissa bit.
	if math.Float64bits(dec) != math.Float64bits(v) {
		return 0, false
	}
	return enc, true
}

func alpDecodeVal(enc int64, exp, fac uint8) float64 {
	return float64(enc) / alpPow10[exp-fac]
}

// alpEncodeScratch holds pooled reusable buffers for zero-alloc warm AFM1 encoding.
type alpEncodeScratch struct {
	rans       storeio.RANSScratch
	raw        []byte
	tx         []byte
	bestBody   []byte
	ransBuf    []byte
	encs       []int64
	deltas     []int64
	patchIdx   []uint32
	patchBits  []uint64
	alpBest    []byte
	alpTrial   []byte
	deltasU    []uint64
	packedData []byte
	byteRaw    []byte
	comp       []byte
	streamOut  []byte
}

const alpPoolMaxBytes = 1 << 20

var alpEncodePool = memlife.NewPool(nil, (*alpEncodeScratch).resetForPool)

func (sc *alpEncodeScratch) resetForPool() bool {
	// Every rANS input is bounded by the raw byte count. Drop the entire
	// encoder, including the private rANS workspace, after larger frames.
	if cap(sc.raw) > alpPoolMaxBytes {
		*sc = alpEncodeScratch{}
		return false
	}
	sc.raw = memlife.ReuseBytes(sc.raw, alpPoolMaxBytes)
	sc.tx = memlife.ReuseBytes(sc.tx, alpPoolMaxBytes)
	sc.bestBody = memlife.ReuseBytes(sc.bestBody, alpPoolMaxBytes)
	sc.ransBuf = memlife.ReuseBytes(sc.ransBuf, alpPoolMaxBytes)
	sc.alpBest = memlife.ReuseBytes(sc.alpBest, alpPoolMaxBytes)
	sc.alpTrial = memlife.ReuseBytes(sc.alpTrial, alpPoolMaxBytes)
	sc.packedData = memlife.ReuseBytes(sc.packedData, alpPoolMaxBytes)
	sc.byteRaw = memlife.ReuseBytes(sc.byteRaw, alpPoolMaxBytes)
	sc.comp = memlife.ReuseBytes(sc.comp, alpPoolMaxBytes)
	sc.streamOut = memlife.ReuseBytes(sc.streamOut, alpPoolMaxBytes)
	sc.encs = memlife.ReuseCap(sc.encs, alpPoolMaxBytes/8)
	sc.deltas = memlife.ReuseCap(sc.deltas, alpPoolMaxBytes/8)
	sc.deltasU = memlife.ReuseCap(sc.deltasU, alpPoolMaxBytes/8)
	sc.patchIdx = memlife.ReuseCap(sc.patchIdx, alpPoolMaxBytes/4)
	sc.patchBits = memlife.ReuseCap(sc.patchBits, alpPoolMaxBytes/8)
	return true
}

// MarshalALPInto encodes vals into a bit-exact, Castagnoli CRC32C-protected
// AFM1 frame appended to dst[:0]. Strict MDL selection guarantees the output
// never exceeds raw (8*len(vals) + 28 bytes).
func MarshalALPInto(dst []byte, vals []float64) []byte {
	n := len(vals)
	if n == 0 {
		out := growBytes(dst, afmHdrLen+frameCRCLen)
		writeAFMHdr(out, afmModeRaw, 0, 0, 0, 0, 0)
		return out
	}

	// Fast constant check (bit-exact so -0.0 vs +0.0 and NaN payloads stay exact).
	b0 := math.Float64bits(vals[0])
	allConst := true
	for i := 1; i < n; i++ {
		if math.Float64bits(vals[i]) != b0 {
			allConst = false
			break
		}
	}
	if allConst {
		out := growBytes(dst, afmHdrLen+8+frameCRCLen)
		binary.LittleEndian.PutUint64(out[afmHdrLen:], b0)
		writeAFMHdr(out, afmModeConst, 0, 0, uint32(n), 0, 8)
		return out
	}

	sc := alpEncodePool.Get()
	defer alpEncodePool.Put(sc)
	return sc.marshalInto(dst, vals)
}

func (sc *alpEncodeScratch) marshalInto(dst []byte, vals []float64) []byte {
	n := len(vals)
	raw := growBytes(sc.raw, n*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(raw[i*8:], math.Float64bits(v))
	}
	sc.raw = raw
	bestBody := growBytes(sc.bestBody, len(raw))
	copy(bestBody, raw)
	bestMode := afmModeRaw
	var bestExp, bestFac uint8
	var bestPatches uint32

	consider := func(mode, exp, fac uint8, patches uint32, body []byte) {
		if len(body) > 0 && len(body) < len(bestBody) {
			bestMode, bestExp, bestFac, bestPatches = mode, exp, fac, patches
			bestBody = append(bestBody[:0], body...)
		}
	}

	// Candidate 1: direct VRA1 over raw IEEE-754 bytes.
	if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], raw, &sc.rans); err == nil {
		sc.ransBuf = c
		consider(afmModeRANS, 0, 0, 0, c)
	}

	// Candidate 2: byte-transposed order-1 XOR + VRA1.
	if n > 1 {
		tx := growBytes(sc.tx, n*8)
		sc.tx = tx
		transposeXORBytes(tx, raw, n, false)
		if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], tx, &sc.rans); err == nil {
			sc.ransBuf = c
			consider(afmModeByteXORRANS, 0, 0, 0, c)
		}
		transposeXORBytes(tx, raw, n, true)
		if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], tx, &sc.rans); err == nil {
			sc.ransBuf = c
			consider(afmModeByteDeltaRANS, 0, 0, 0, c)
		}
	}

	// Candidate 3: Lossless ALP decimal scaling + FOR/Delta-FOR + VRA1 + exact bit patches.
	if body, exp, fac, pCnt, ok := sc.tryEncode(vals); ok {
		consider(afmModeALP, exp, fac, pCnt, body)
	}
	sc.bestBody = bestBody

	out := growBytes(dst, afmHdrLen+len(bestBody)+frameCRCLen)
	copy(out[afmHdrLen:], bestBody)
	writeAFMHdr(out, bestMode, bestExp, bestFac, uint32(n), bestPatches, uint32(len(bestBody)))
	return out
}

func transposeXORBytes(dst, raw []byte, n int, delta bool) {
	for lane := range 8 {
		base := lane * n
		prev := raw[lane]
		dst[base] = prev
		for i := 1; i < n; i++ {
			cur := raw[i*8+lane]
			if delta {
				dst[base+i] = cur - prev
			} else {
				dst[base+i] = cur ^ prev
			}
			prev = cur
		}
	}
}

type alpCand struct {
	exp  uint8
	fac  uint8
	hits int
}

func (sc *alpEncodeScratch) tryEncode(vals []float64) ([]byte, uint8, uint8, uint32, bool) {
	n := len(vals)
	sampleLen := min(n, 64)
	step := max(1, n/sampleLen)

	// Rank (exp, fac) pairs on evenly spaced sample; prefer smallest exp-fac diff.
	var top [3]alpCand
	for d := uint8(0); d <= 12; d++ {
		hits := 0
		for si := 0; si < n; si += step {
			if _, ok := alpEncodeVal(vals[si], d, 0); ok {
				hits++
			}
		}
		if hits == 0 {
			continue
		}
		c := alpCand{exp: d, fac: 0, hits: hits}
		for slot := range 3 {
			if c.hits > top[slot].hits {
				top[slot], c = c, top[slot]
			}
		}
	}
	if top[0].hits < sampleLen/4 {
		return nil, 0, 0, 0, false
	}

	haveBest := false
	var bestExp, bestFac uint8
	var bestPatches uint32
	encs := resizeScratch(sc.encs, n)
	deltas := resizeScratch(sc.deltas, n)
	sc.encs = encs
	sc.deltas = deltas
	patchIdx := sc.patchIdx[:0]
	patchBits := sc.patchBits[:0]
	best := sc.alpBest[:0]

	for _, cand := range top {
		if cand.hits == 0 {
			continue
		}
		patchIdx = patchIdx[:0]
		patchBits = patchBits[:0]
		fillVal := int64(0)
		haveFill := false
		for i, v := range vals {
			if ev, ok := alpEncodeVal(v, cand.exp, cand.fac); ok {
				encs[i] = ev
				if !haveFill {
					fillVal = ev
					haveFill = true
				}
			} else {
				encs[i] = fillVal // keep exception slots inside value domain
				patchIdx = append(patchIdx, uint32(i))
				patchBits = append(patchBits, math.Float64bits(v))
			}
		}
		// Backfill leading exceptions with first valid value to prevent range blowup.
		if haveFill && len(patchIdx) > 0 && patchIdx[0] == 0 {
			for _, pi := range patchIdx {
				if encs[pi] == 0 {
					encs[pi] = fillVal
				} else {
					break
				}
			}
		}
		// Skip if too many exceptions (patch overhead = 12 B/row!).
		if len(patchIdx)*12 >= n*6 {
			continue
		}
		// Race subFOR vs subDeltaFOR.
		for _, sub := range [2]uint8{afmSubFOR, afmSubDeltaFOR} {
			src := encs
			if sub == afmSubDeltaFOR {
				deltas[0] = encs[0]
				for i := 1; i < n; i++ {
					deltas[i] = encs[i] - encs[i-1]
				}
				src = deltas
			}
			pay := sc.encodeIntStream(src, sub)
			// Append exact patch table: [patchIdx u32...][patchBits u64...].
			total := len(pay) + len(patchIdx)*12
			if haveBest && total >= len(best) {
				continue
			}
			buf := growBytes(sc.alpTrial, total)
			copy(buf, pay)
			po := len(pay)
			for i, pi := range patchIdx {
				binary.LittleEndian.PutUint32(buf[po+i*4:], pi)
			}
			bo := po + len(patchIdx)*4
			for i, pb := range patchBits {
				binary.LittleEndian.PutUint64(buf[bo+i*8:], pb)
			}
			sc.alpTrial = buf
			best = append(best[:0], buf...)
			haveBest = true
			bestExp, bestFac, bestPatches = cand.exp, cand.fac, uint32(len(patchIdx))
		}
	}
	sc.patchIdx = patchIdx
	sc.patchBits = patchBits
	sc.alpBest = best
	if !haveBest {
		return nil, 0, 0, 0, false
	}
	return best, bestExp, bestFac, bestPatches, true
}

// encodeIntStream encodes src as [subMode:1][flags:1][base:8][width:1][dataLen:4][data].
// flags bit0 = bit-packed, bit1 = VRA1-compressed byte-aligned deltas.
func (sc *alpEncodeScratch) encodeIntStream(src []int64, subMode uint8) []byte {
	n := len(src)
	mn, mx := src[0], src[0]
	for _, v := range src[1:] {
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	span := uint64(mx) - uint64(mn)
	bw := uint8(bits.Len64(span))
	wb := uint8((int(bw) + 7) / 8)

	out := growBytes(sc.streamOut, 15)[:15]
	out[0] = subMode
	binary.LittleEndian.PutUint64(out[2:10], uint64(mn))
	if wb == 0 {
		out[1], out[10] = 0, 0
		binary.LittleEndian.PutUint32(out[11:15], 0)
		sc.streamOut = out
		return out
	}

	// Candidate A: exact bit-packed deltas.
	bpLen := int(packedByteLen(uint64(n), bw))
	bestFlags := uint8(0x01)
	bestWidth := bw
	deltasU := resizeScratch(sc.deltasU, n)
	for i, v := range src {
		deltasU[i] = uint64(v) - uint64(mn)
	}
	sc.deltasU = deltasU
	packed := slices.Grow(sc.packedData[:0], bpLen)[:0]
	packed = appendPackedU64(packed, deltasU, bw)
	sc.packedData = packed
	bestData := packed

	// Candidate B: byte-aligned deltas + VRA1.
	byteRaw := growBytes(sc.byteRaw, n*int(wb))
	for i, d := range deltasU {
		off := i * int(wb)
		for b := range int(wb) {
			byteRaw[off+b] = byte(d >> (uint(b) * 8))
		}
	}
	sc.byteRaw = byteRaw
	if comp, _, err := storeio.EncodeRANSInto(sc.comp[:0], byteRaw, &sc.rans); err == nil {
		sc.comp = comp
		if len(comp) < len(bestData) {
			bestFlags = 0x02
			bestWidth = wb
			bestData = comp
		}
	}
	if bestFlags == 0x01 && len(byteRaw) < len(bestData) {
		bestFlags = 0x00
		bestWidth = wb
		bestData = byteRaw
	}

	out[1] = bestFlags
	out[10] = bestWidth
	binary.LittleEndian.PutUint32(out[11:15], uint32(len(bestData)))
	out = append(out, bestData...)
	sc.streamOut = out
	return out
}

func writeAFMHdr(out []byte, mode, exp, fac uint8, count, patches, bodyLen uint32) {
	copy(out[0:4], ALPMagic)
	out[4], out[5], out[6], out[7] = ALPVersion, mode, exp, fac
	binary.LittleEndian.PutUint32(out[8:12], count)
	binary.LittleEndian.PutUint32(out[12:16], patches)
	binary.LittleEndian.PutUint32(out[16:20], bodyLen)
	putFrameCRCs(out, afmHdrLen)
}

// OpenALPFrame strictly validates an AFM1 frame (magic, version, header/body
// Castagnoli CRC32C, bounds) and returns an immutable read view.
func OpenALPFrame(data []byte) (*ALPFrame, error) {
	f := &ALPFrame{}
	if err := f.open(data); err != nil {
		return nil, err
	}
	return f, nil
}

// open validates an AFM1 frame into a caller-provided ALPFrame
// value so CTR1 -> AFM1 warm decoding performs zero heap allocations.
func (f *ALPFrame) open(data []byte) error {
	if f == nil || !validFrameHeader(data, ALPMagic, ALPVersion, afmHdrLen) {
		return ErrALPCorrupt
	}
	mode, exp, fac := data[5], data[6], data[7]
	count := binary.LittleEndian.Uint32(data[8:12])
	patchCount := binary.LittleEndian.Uint32(data[12:16])
	bodyLen := binary.LittleEndian.Uint32(data[16:20])
	if mode > afmModeALP || exp > alpMaxExp || fac > exp || patchCount > count {
		return ErrALPCorrupt
	}
	body, ok := checkedFrameBody(data, afmHdrLen, bodyLen)
	if !ok {
		return ErrALPCorrupt
	}
	*f = ALPFrame{body: body, mode: mode, exp: exp, fac: fac, count: count, patchCount: patchCount}
	switch mode {
	case afmModeRaw:
		if uint64(count)*8 != uint64(bodyLen) {
			return ErrALPCorrupt
		}
	case afmModeConst:
		if count > 0 && bodyLen != 8 {
			return ErrALPCorrupt
		}
	case afmModeALP:
		if len(body) < 15 {
			return ErrALPCorrupt
		}
		f.subMode = body[0]
		flags := body[1]
		if f.subMode > afmSubDeltaFOR || flags&^0x03 != 0 {
			return ErrALPCorrupt
		}
		f.bitPacked = flags&0x01 != 0
		f.ransEncoded = flags&0x02 != 0
		if f.bitPacked && f.ransEncoded {
			return ErrALPCorrupt
		}
		f.forBase = binary.LittleEndian.Uint64(body[2:10])
		f.forWidth = body[10]
		f.dataLen = binary.LittleEndian.Uint32(body[11:15])
		f.dataOff = 15
		if uint64(f.dataOff)+uint64(f.dataLen)+uint64(patchCount)*12 != uint64(bodyLen) {
			return ErrALPCorrupt
		}
		if f.forWidth == 0 {
			if f.dataLen != 0 || f.bitPacked || f.ransEncoded {
				return ErrALPCorrupt
			}
		} else if f.bitPacked {
			if f.forWidth > 64 || uint64(f.dataLen) < packedByteLen(uint64(count), f.forWidth) {
				return ErrALPCorrupt
			}
		} else if f.forWidth > 8 || (!f.ransEncoded && uint64(f.dataLen) != uint64(count)*uint64(f.forWidth)) {
			return ErrALPCorrupt
		}
		f.patchIdxOff = f.dataOff + f.dataLen
		f.patchBitsOff = f.patchIdxOff + patchCount*4
	}
	return nil
}

// DecodeALPBatchInto decodes all float64 values bit-exact into dst[:0],
// achieving 0 B/op, 0 allocs/op warm when dst and sc are reused.
func (f *ALPFrame) DecodeALPBatchInto(dst []float64, sc *ALPDecodeScratch) ([]float64, error) {
	if sc == nil {
		sc = &ALPDecodeScratch{}
	}
	n := int(f.count)
	out := resizeScratch(dst, n)
	if n == 0 {
		return out, nil
	}
	switch f.mode {
	case afmModeRaw:
		for i := range n {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(f.body[i*8:]))
		}
		return out, nil
	case afmModeConst:
		v := math.Float64frombits(binary.LittleEndian.Uint64(f.body[0:8]))
		for i := range n {
			out[i] = v
		}
		return out, nil
	case afmModeRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], f.body, n*8, &sc.rans)
		if err != nil || len(raw) != n*8 {
			return out[:0], ErrALPCorrupt
		}
		sc.tmp = raw
		for i := range n {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(raw[i*8:]))
		}
		return out, nil
	case afmModeByteXORRANS, afmModeByteDeltaRANS:
		tr, _, err := storeio.DecodeRANSInto(sc.tmp[:0], f.body, n*8, &sc.rans)
		if err != nil || len(tr) != n*8 {
			return out[:0], ErrALPCorrupt
		}
		sc.tmp = tr
		// Decode directly into out via 8-byte stack assembly to avoid an extra slice.
		var raw8 [8]byte
		isDelta := f.mode == afmModeByteDeltaRANS
		for i := range n {
			if i == 0 {
				for lane := range 8 {
					raw8[lane] = tr[lane*n]
				}
			} else {
				for lane := range 8 {
					if isDelta {
						raw8[lane] += tr[lane*n+i]
					} else {
						raw8[lane] ^= tr[lane*n+i]
					}
				}
			}
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(raw8[:]))
		}
		return out, nil
	case afmModeALP:
		data := f.body[f.dataOff : f.dataOff+f.dataLen]
		scale := alpPow10[f.exp-f.fac]
		if f.forWidth == 0 {
			if f.subMode == afmSubDeltaFOR {
				v := int64(f.forBase)
				for i := range n {
					out[i] = float64(v) / scale
					v += int64(f.forBase)
				}
			} else {
				v := float64(int64(f.forBase)) / scale
				for i := range n {
					out[i] = v
				}
			}
		} else if f.bitPacked {
			bw := f.forWidth
			if bw > 64 || uint64(len(data)) < packedByteLen(uint64(n), bw) {
				return out[:0], ErrALPCorrupt
			}
			base := f.forBase
			if bw <= 57 {
				// Streaming LE64 bit-reader: single load+shift+mask per element
				// with zero per-row bounds checks while 8 bytes remain in data.
				mask := (uint64(1) << bw) - 1
				srcLen := len(data)
				var bitPos uint64
				if f.subMode == afmSubFOR {
					i := 0
					for i < n {
						bytePos := int(bitPos >> 3)
						if bytePos+8 > srcLen {
							break
						}
						d := (binary.LittleEndian.Uint64(data[bytePos:]) >> uint(bitPos&7)) & mask
						out[i] = float64(int64(base+d)) / scale
						bitPos += uint64(bw)
						i++
					}
					for ; i < n; i++ {
						out[i] = float64(int64(base+readPackedU64(data, uint64(i), bw))) / scale
					}
				} else {
					d0 := readPackedU64(data, 0, bw)
					acc := int64(base + d0)
					out[0] = float64(acc) / scale
					bitPos = uint64(bw)
					i := 1
					for i < n {
						bytePos := int(bitPos >> 3)
						if bytePos+8 > srcLen {
							break
						}
						d := (binary.LittleEndian.Uint64(data[bytePos:]) >> uint(bitPos&7)) & mask
						acc += int64(base + d)
						out[i] = float64(acc) / scale
						bitPos += uint64(bw)
						i++
					}
					for ; i < n; i++ {
						acc += int64(base + readPackedU64(data, uint64(i), bw))
						out[i] = float64(acc) / scale
					}
				}
			} else if f.subMode == afmSubFOR {
				for i := range n {
					out[i] = float64(int64(base+readPackedU64(data, uint64(i), bw))) / scale
				}
			} else {
				acc := int64(base + readPackedU64(data, 0, bw))
				out[0] = float64(acc) / scale
				for i := 1; i < n; i++ {
					acc += int64(base + readPackedU64(data, uint64(i), bw))
					out[i] = float64(acc) / scale
				}
			}
		} else {
			wb := int(f.forWidth)
			if wb > 8 {
				return out[:0], ErrALPCorrupt
			}
			raw := data
			if f.ransEncoded {
				var err error
				raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], data, n*wb, &sc.rans)
				if err != nil || len(raw) != n*wb {
					return out[:0], ErrALPCorrupt
				}
				sc.tmp = raw
			} else if len(raw) != n*wb {
				return out[:0], ErrALPCorrupt
			}
			base := f.forBase
			if f.subMode == afmSubFOR {
				switch wb {
				case 1:
					_ = raw[n-1]
					for i := range n {
						out[i] = float64(int64(base+uint64(raw[i]))) / scale
					}
				case 2:
					_ = raw[n*2-1]
					for i := range n {
						out[i] = float64(int64(base+uint64(binary.LittleEndian.Uint16(raw[i*2:])))) / scale
					}
				case 4:
					_ = raw[n*4-1]
					for i := range n {
						out[i] = float64(int64(base+uint64(binary.LittleEndian.Uint32(raw[i*4:])))) / scale
					}
				case 8:
					_ = raw[n*8-1]
					for i := range n {
						out[i] = float64(int64(base+binary.LittleEndian.Uint64(raw[i*8:]))) / scale
					}
				default:
					for i := range n {
						var d uint64
						off := i * wb
						for b := range wb {
							d |= uint64(raw[off+b]) << (uint(b) * 8)
						}
						out[i] = float64(int64(base+d)) / scale
					}
				}
			} else {
				switch wb {
				case 1:
					_ = raw[n-1]
					acc := int64(base + uint64(raw[0]))
					out[0] = float64(acc) / scale
					for i := 1; i < n; i++ {
						acc += int64(base + uint64(raw[i]))
						out[i] = float64(acc) / scale
					}
				case 2:
					_ = raw[n*2-1]
					acc := int64(base + uint64(binary.LittleEndian.Uint16(raw[0:])))
					out[0] = float64(acc) / scale
					for i := 1; i < n; i++ {
						acc += int64(base + uint64(binary.LittleEndian.Uint16(raw[i*2:])))
						out[i] = float64(acc) / scale
					}
				case 4:
					_ = raw[n*4-1]
					acc := int64(base + uint64(binary.LittleEndian.Uint32(raw[0:])))
					out[0] = float64(acc) / scale
					for i := 1; i < n; i++ {
						acc += int64(base + uint64(binary.LittleEndian.Uint32(raw[i*4:])))
						out[i] = float64(acc) / scale
					}
				case 8:
					_ = raw[n*8-1]
					acc := int64(base + binary.LittleEndian.Uint64(raw[0:]))
					out[0] = float64(acc) / scale
					for i := 1; i < n; i++ {
						acc += int64(base + binary.LittleEndian.Uint64(raw[i*8:]))
						out[i] = float64(acc) / scale
					}
				default:
					var d0 uint64
					for b := range wb {
						d0 |= uint64(raw[b]) << (uint(b) * 8)
					}
					acc := int64(base + d0)
					out[0] = float64(acc) / scale
					for i := 1; i < n; i++ {
						var d uint64
						off := i * wb
						for b := range wb {
							d |= uint64(raw[off+b]) << (uint(b) * 8)
						}
						acc += int64(base + d)
						out[i] = float64(acc) / scale
					}
				}
			}
		}
		// Apply exact IEEE-754 bit-pattern exception patches.
		for p := range int(f.patchCount) {
			idx := binary.LittleEndian.Uint32(f.body[int(f.patchIdxOff)+p*4:])
			if idx >= f.count {
				return out[:0], ErrALPCorrupt
			}
			bitsV := binary.LittleEndian.Uint64(f.body[int(f.patchBitsOff)+p*8:])
			out[idx] = math.Float64frombits(bitsV)
		}
		return out, nil
	}
	return out[:0], ErrALPCorrupt
}

// DecodeALPAtInto returns the exact float64 value at row with 0 B/op, 0 allocs/op
// warm. O(1) (plus O(log patches) if patched) for Raw, Const, and ALP-FOR modes.
func (f *ALPFrame) DecodeALPAtInto(row int, sc *ALPDecodeScratch) (float64, error) {
	if row < 0 || uint32(row) >= f.count {
		return 0, ErrALPRange
	}
	switch f.mode {
	case afmModeRaw:
		return math.Float64frombits(binary.LittleEndian.Uint64(f.body[row*8:])), nil
	case afmModeConst:
		return math.Float64frombits(binary.LittleEndian.Uint64(f.body[0:8])), nil
	case afmModeALP:
		if f.subMode == afmSubFOR && !f.ransEncoded {
			// Check sorted exception patch list via binary search.
			lo, hi := 0, int(f.patchCount)
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				idx := int(binary.LittleEndian.Uint32(f.body[int(f.patchIdxOff)+mid*4:]))
				if idx < row {
					lo = mid + 1
				} else if idx > row {
					hi = mid
				} else {
					return math.Float64frombits(binary.LittleEndian.Uint64(f.body[int(f.patchBitsOff)+mid*8:])), nil
				}
			}
			data := f.body[f.dataOff : f.dataOff+f.dataLen]
			var enc int64
			if f.forWidth == 0 {
				enc = int64(f.forBase)
			} else if f.bitPacked {
				enc = int64(f.forBase + readPackedU64(data, uint64(row), f.forWidth))
			} else {
				wb := int(f.forWidth)
				var d uint64
				off := row * wb
				for b := range wb {
					d |= uint64(data[off+b]) << (uint(b) * 8)
				}
				enc = int64(f.forBase + d)
			}
			return alpDecodeVal(enc, f.exp, f.fac), nil
		}
	}
	// Fallback for stream-entropy modes.
	vals, err := f.DecodeALPBatchInto(nil, sc)
	if err != nil {
		return 0, err
	}
	return vals[row], nil
}
