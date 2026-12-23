package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

const (
	rosettaMagic0 = 'D'
	rosettaMagic1 = 'R'
	rosettaMagic2 = 'F'
	rosettaMagic3 = '1'
	rosettaVer    = 1

	rosettaHeaderLen = 40
	rosettaDirLen    = 16
	rosettaCRCLen    = 4

	rosettaDefaultBitsPerKey = 16
	rosettaMaxBitsPerKey     = 64
	rosettaMaxHashFuncs      = 12
	rosettaMaxFileBytes      = 256 << 20
	rosettaMaxDoubtDepth     = 6
)

// RosettaOptions configures Dyadic Rosetta Range Filter (DRF1) construction.
type RosettaOptions struct {
	// BitsPerKey targets total Bloom filter bits per unique key across all
	// active dyadic levels. Zero selects rosettaDefaultBitsPerKey (16).
	BitsPerKey int
}

var (
	// ErrRosettaCorrupt is returned when a DRF1 block fails framing, CRC32C,
	// bounds, ordering, or overflow validation.
	ErrRosettaCorrupt = errors.New("storeio: corrupt DRF1 rosetta filter")
	// ErrRosettaOptions is returned for invalid RosettaOptions.
	ErrRosettaOptions = errors.New("storeio: invalid DRF1 rosetta options")
	// ErrRosettaUnsorted is returned when keys passed to BuildRosettaFilterInto
	// are not sorted in ascending order.
	ErrRosettaUnsorted = errors.New("storeio: DRF1 input keys must be sorted")
)

type rosettaLevelView struct {
	shift    uint8
	hashes   uint8
	bitCount uint64 // always byte-aligned (multiple of 8) and >= 8
	distinct uint32
	bits     []byte
}

// RosettaFilterView is a zero-copy, pointer-free validated view over a DRF1
// dyadic range filter. Concurrent reads are safe and warm queries perform zero
// heap allocations.
type RosettaFilterView struct {
	raw         []byte
	keyCount    uint32
	minKey      uint64
	maxKey      uint64
	levelMask   uint64
	levels      [64]rosettaLevelView // indexed directly by shift (0..63)
	active      [64]uint8            // active shifts in strictly ascending order
	activeCount int
	verified    bool
}

// KeyCount returns the number of unique keys encoded in the filter.
func (v *RosettaFilterView) KeyCount() int {
	if v == nil || !v.verified {
		return 0
	}
	return int(v.keyCount)
}

// SizeBytes returns the encoded byte length including header and CRC32C.
func (v *RosettaFilterView) SizeBytes() int {
	if v == nil || !v.verified {
		return 0
	}
	return len(v.raw)
}

// BitsPerKey returns total encoded bits per unique key.
func (v *RosettaFilterView) BitsPerKey() float64 {
	if v == nil || !v.verified || v.keyCount == 0 {
		return 0
	}
	return float64(len(v.raw)*8) / float64(v.keyCount)
}

// LevelCount returns the number of active dyadic Bloom levels.
func (v *RosettaFilterView) LevelCount() int {
	if v == nil || !v.verified {
		return 0
	}
	return v.activeCount
}

// RosettaOrderKeyInt64 maps a signed int64 into an order-preserving uint64.
func RosettaOrderKeyInt64(v int64) uint64 {
	return uint64(v) ^ (1 << 63)
}

func normalizeRosettaOptions(opt RosettaOptions) (RosettaOptions, error) {
	if opt.BitsPerKey == 0 {
		opt.BitsPerKey = rosettaDefaultBitsPerKey
	} else if opt.BitsPerKey < 4 || opt.BitsPerKey > rosettaMaxBitsPerKey {
		return opt, fmt.Errorf("%w: BitsPerKey=%d out of [4,%d]", ErrRosettaOptions, opt.BitsPerKey, rosettaMaxBitsPerKey)
	}
	return opt, nil
}

func rosettaHashPair(prefix uint64, shift uint8) (h1, h2 uint64) {
	x := prefix ^ (uint64(shift)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	h1 = x

	y := x + 0x9e3779b97f4a7c15
	y ^= y >> 30
	y *= 0x9e3779b97f4a7c15
	y ^= y >> 27
	y *= 0xbf58476d1ce4e5b9
	y ^= y >> 31
	h2 = y | 1
	return h1, h2
}

func rosettaBitIndex(h, bitCount uint64) uint64 {
	hi, _ := bits.Mul64(h, bitCount)
	return hi
}

func rosettaOptimalHashes(bitCount, distinct uint32) uint8 {
	if distinct == 0 || bitCount == 0 {
		return 1
	}
	k := int(math.Round((float64(bitCount) / float64(distinct)) * math.Ln2))
	if k < 1 {
		k = 1
	} else if k > rosettaMaxHashFuncs {
		k = rosettaMaxHashFuncs
	}
	return uint8(k)
}

func alignByteBitsU32(n uint64) uint32 {
	if n <= 8 {
		return 8
	}
	const maxBits = uint64(rosettaMaxFileBytes) * 8
	if n > maxBits {
		return uint32(maxBits)
	}
	return uint32((n + 7) &^ 7)
}

func countDistinctShifted(unique []uint64, shift uint8) uint32 {
	if len(unique) == 0 {
		return 0
	}
	count := uint32(1)
	prev := unique[0] >> shift
	for i := 1; i < len(unique); i++ {
		cur := unique[i] >> shift
		if cur != prev {
			count++
			prev = cur
		}
	}
	return count
}

type rosettaBuildLevel struct {
	shift    uint8
	hashes   uint8
	bitCount uint32
	distinct uint32
	bits     []byte
}

type rosettaPlanEntry struct {
	shift    uint8
	distinct uint32
	bits     uint64
}

func planRosettaLevels(unique []uint64, distinct *[64]uint32, topShift int, bitsPerKey int) []rosettaPlanEntry {
	n := uint64(len(unique))
	totalBudget := n * uint64(bitsPerKey)
	minKey, maxKey := unique[0], unique[len(unique)-1]

	// Highest shift where nearly all keys remain distinct (>= 95%).
	sepThreshold := (n * 19) / 20
	if sepThreshold < 2 {
		sepThreshold = n
	}
	sepShift := 0
	for s := 0; s <= topShift; s++ {
		if uint64(distinct[s]) >= sepThreshold {
			sepShift = s
		}
	}

	var plan []rosettaPlanEntry
	var upperUsed uint64

	// Add up to 2 sparse upper levels where cardinality shrinks sharply (<= n/8).
	// For clustered distributions this rejects inter-cluster gaps at ~0.3–0.6 bpk
	// while reserving >= 93% of the budget for dense separating levels.
	upperCap := totalBudget / 16
	upperAdded := 0
	lastUpperDistinct := uint64(0)
	for s := sepShift + 1; s <= topShift && upperAdded < 2; s++ {
		d := distinct[s]
		if d < 2 || uint64(d)*8 > n {
			continue
		}
		if upperAdded > 0 && uint64(d)*4 > lastUpperDistinct {
			continue
		}
		b := uint64(d) * 12
		if d < 16 {
			b = uint64(d) * 8
		}
		if upperUsed+b > upperCap {
			continue
		}
		plan = append(plan, rosettaPlanEntry{shift: uint8(s), distinct: d, bits: b})
		upperUsed += b
		lastUpperDistinct = uint64(d)
		upperAdded++
	}

	remBudget := totalBudget - upperUsed
	var chosen [64]bool
	var denseCount int
	addDense := func(s int) {
		if s < 0 || s > 63 || chosen[s] {
			return
		}
		chosen[s] = true
		denseCount++
	}

	// Pick top range guard below avgGap/4 so buckets are mostly empty across
	// uniform, timestamp, and dense sequential distributions alike.
	meanGap := (maxKey - minKey) / n
	meanGapShift := 0
	if meanGap > 0 {
		meanGapShift = 63 - bits.LeadingZeros64(meanGap)
	}
	rHi := sepShift
	if meanGapShift >= 2 && meanGapShift-2 < rHi {
		rHi = meanGapShift - 2
	} else if rHi > 1 && uint64(distinct[rHi]) == n && uint64(distinct[rHi-1]) == n {
		rHi--
	}

	addDense(0)
	if rHi >= 1 {
		addDense(rHi)
	}
	if rHi >= 3 {
		step := max(2, rHi/4)
		addDense(rHi - step)
	} else if rHi == 2 {
		addDense(1)
	}

	// Weight bits to favor the range guards (rMid, rHi) while keeping shift 0
	// strong for point queries and small adjacent ranges. Because Bloom FPR is
	// multiplicative across independent levels, point queries get the FULL
	// combined BitsPerKey exponent while empty windows multiply rMid * rHi.
	var totalWeight uint64
	var weight [64]uint64
	for s := 0; s <= 63; s++ {
		if !chosen[s] {
			continue
		}
		w := uint64(2)
		if s == 0 && denseCount > 1 {
			w = 1
		}
		weight[s] = w
		totalWeight += w
	}
	for s := 0; s <= 63; s++ {
		if !chosen[s] {
			continue
		}
		b := (remBudget * weight[s]) / totalWeight
		plan = append(plan, rosettaPlanEntry{shift: uint8(s), distinct: distinct[s], bits: b})
	}

	// Sort plan by strictly ascending shift.
	for i := 1; i < len(plan); i++ {
		j := i
		for j > 0 && plan[j-1].shift > plan[j].shift {
			plan[j-1], plan[j] = plan[j], plan[j-1]
			j--
		}
	}
	return plan
}

// BuildRosettaFilterInto encodes sorted uint64 keys (deduplicating adjacent
// duplicates) into a canonical, Castagnoli CRC32C-verified DRF1 dyadic range
// filter appended to dst.
func BuildRosettaFilterInto(dst []byte, keys []uint64, opt RosettaOptions) ([]byte, error) {
	opt, err := normalizeRosettaOptions(opt)
	if err != nil {
		return dst, err
	}
	unique := make([]uint64, 0, len(keys))
	for i, k := range keys {
		if i > 0 {
			if k < keys[i-1] {
				return dst, ErrRosettaUnsorted
			}
			if k == keys[i-1] {
				continue
			}
		}
		unique = append(unique, k)
	}

	var minKey, maxKey uint64
	var levels []rosettaBuildLevel
	var levelMask uint64

	if len(unique) > 0 {
		minKey = unique[0]
		maxKey = unique[len(unique)-1]
	}

	if len(unique) > 1 {
		topShift := 63 - bits.LeadingZeros64(minKey^maxKey)
		var distinct [64]uint32
		for s := 0; s <= topShift; s++ {
			distinct[s] = countDistinctShifted(unique, uint8(s))
		}
		plan := planRosettaLevels(unique, &distinct, topShift, opt.BitsPerKey)
		levels = make([]rosettaBuildLevel, 0, len(plan))
		for _, pe := range plan {
			bc := alignByteBitsU32(pe.bits)
			hashes := rosettaOptimalHashes(bc, pe.distinct)
			bm := make([]byte, bc/8)
			bc64 := uint64(bc)
			var prev uint64
			for i, k := range unique {
				p := k >> pe.shift
				if i > 0 && p == prev {
					continue
				}
				prev = p
				h1, h2 := rosettaHashPair(p, pe.shift)
				for h := uint8(0); h < hashes; h++ {
					pos := rosettaBitIndex(h1+uint64(h)*h2, bc64)
					bm[pos>>3] |= 1 << (uint(pos) & 7)
				}
			}
			levels = append(levels, rosettaBuildLevel{
				shift:    pe.shift,
				hashes:   hashes,
				bitCount: bc,
				distinct: pe.distinct,
				bits:     bm,
			})
			levelMask |= uint64(1) << pe.shift
		}
	}

	var payloadLen uint64
	for i := range levels {
		payloadLen += uint64(len(levels[i].bits))
	}
	dirLen := uint64(len(levels)) * uint64(rosettaDirLen)
	total := uint64(rosettaHeaderLen) + dirLen + payloadLen + uint64(rosettaCRCLen)
	if total > uint64(rosettaMaxFileBytes) {
		return dst, fmt.Errorf("%w: encoded size %d exceeds limit", ErrRosettaCorrupt, total)
	}

	start := len(dst)
	var hdr [rosettaHeaderLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = rosettaMagic0, rosettaMagic1, rosettaMagic2, rosettaMagic3
	hdr[4] = rosettaVer
	hdr[5] = 0
	hdr[6] = uint8(len(levels))
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(unique)))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(payloadLen))
	binary.LittleEndian.PutUint64(hdr[16:24], minKey)
	binary.LittleEndian.PutUint64(hdr[24:32], maxKey)
	binary.LittleEndian.PutUint64(hdr[32:40], levelMask)
	dst = append(dst, hdr[:]...)

	var bitOff uint32
	var dent [rosettaDirLen]byte
	for i := range levels {
		lv := &levels[i]
		dent[0] = lv.shift
		dent[1] = lv.hashes
		dent[2], dent[3] = 0, 0
		binary.LittleEndian.PutUint32(dent[4:8], bitOff)
		binary.LittleEndian.PutUint32(dent[8:12], lv.bitCount)
		binary.LittleEndian.PutUint32(dent[12:16], lv.distinct)
		dst = append(dst, dent[:]...)
		bitOff += uint32(len(lv.bits))
	}
	for i := range levels {
		dst = append(dst, levels[i].bits...)
	}

	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// BuildRosettaInt64FilterInto maps signed int64 keys into order-preserving
// uint64 values and builds a canonical DRF1 filter.
func BuildRosettaInt64FilterInto(dst []byte, keys []int64, opt RosettaOptions) ([]byte, error) {
	mapped := make([]uint64, len(keys))
	for i, k := range keys {
		if i > 0 && k < keys[i-1] {
			return dst, ErrRosettaUnsorted
		}
		mapped[i] = RosettaOrderKeyInt64(k)
	}
	return BuildRosettaFilterInto(dst, mapped, opt)
}

// OpenRosettaFilterInto validates raw fail-closed (magic, version, reserved
// bytes, levelMask consistency, exact byte length, byte-aligned Bloom sizes,
// Castagnoli CRC32C) and populates a zero-copy view in dst with zero allocs.
func OpenRosettaFilterInto(raw []byte, dst *RosettaFilterView) error {
	if dst == nil || len(raw) < rosettaHeaderLen+rosettaCRCLen || len(raw) > rosettaMaxFileBytes {
		return ErrRosettaCorrupt
	}
	if raw[0] != rosettaMagic0 || raw[1] != rosettaMagic1 || raw[2] != rosettaMagic2 || raw[3] != rosettaMagic3 {
		return ErrRosettaCorrupt
	}
	if raw[4] != rosettaVer || raw[5] != 0 || raw[7] != 0 {
		return ErrRosettaCorrupt
	}
	levelCount := int(raw[6])
	if levelCount > 64 {
		return ErrRosettaCorrupt
	}
	keyCount := binary.LittleEndian.Uint32(raw[8:12])
	payloadLen := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	minKey := binary.LittleEndian.Uint64(raw[16:24])
	maxKey := binary.LittleEndian.Uint64(raw[24:32])
	levelMask := binary.LittleEndian.Uint64(raw[32:40])

	if bits.OnesCount64(levelMask) != levelCount {
		return ErrRosettaCorrupt
	}
	if keyCount > 0 && minKey > maxKey {
		return ErrRosettaCorrupt
	}
	if keyCount <= 1 && levelCount != 0 {
		return ErrRosettaCorrupt
	}

	dirLen := uint64(levelCount) * uint64(rosettaDirLen)
	expected := uint64(rosettaHeaderLen) + dirLen + payloadLen + uint64(rosettaCRCLen)
	if expected != uint64(len(raw)) {
		return ErrRosettaCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-rosettaCRCLen:])
	if PageChecksum(raw[:len(raw)-rosettaCRCLen]) != wantCRC {
		return ErrRosettaCorrupt
	}

	var v RosettaFilterView
	v.raw = raw
	v.keyCount = keyCount
	v.minKey = minKey
	v.maxKey = maxKey
	v.levelMask = levelMask
	v.activeCount = levelCount

	payloadOff := rosettaHeaderLen + int(dirLen)
	var cursor uint64
	var seenMask uint64
	for i := 0; i < levelCount; i++ {
		d := raw[rosettaHeaderLen+i*rosettaDirLen:]
		shift := d[0]
		hashes := d[1]
		if d[2] != 0 || d[3] != 0 || shift >= 64 || hashes == 0 || hashes > rosettaMaxHashFuncs {
			return ErrRosettaCorrupt
		}
		if i > 0 && shift <= v.active[i-1] {
			return ErrRosettaCorrupt
		}
		off := uint64(binary.LittleEndian.Uint32(d[4:8]))
		bitCount := binary.LittleEndian.Uint32(d[8:12])
		distinct := binary.LittleEndian.Uint32(d[12:16])
		if bitCount < 8 || (bitCount&7) != 0 || distinct == 0 {
			return ErrRosettaCorrupt
		}
		byteLen := uint64(bitCount / 8)
		if off != cursor || off+byteLen > payloadLen {
			return ErrRosettaCorrupt
		}
		v.levels[shift] = rosettaLevelView{
			shift:    shift,
			hashes:   hashes,
			bitCount: uint64(bitCount),
			distinct: distinct,
			bits:     raw[payloadOff+int(off) : payloadOff+int(off+byteLen)],
		}
		v.active[i] = shift
		seenMask |= uint64(1) << shift
		cursor += byteLen
	}
	if cursor != payloadLen || seenMask != levelMask {
		return ErrRosettaCorrupt
	}
	v.verified = true
	*dst = v
	return nil
}
