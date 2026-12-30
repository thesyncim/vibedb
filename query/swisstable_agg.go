package query

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibekit/swissagg"
)

const (
	swissGroupWidth = 16
	swissCtrlEmpty  = byte(0x80)
	swissMaxLoadNum = 7
	swissMaxLoadDen = 8
	swissMaskMul    = uint64(0x0102040810204080)
	swissSWAROnes   = uint64(0x0101010101010101)
	swissSWARHighs  = uint64(0x8080808080808080)

	swissDefaultSeed = uint64(0xa0761d6478bd642f)
	swissHashK1      = uint64(0xe7037ed1a0b428db)
	swissHashK2      = uint64(0x8ebc6af09c88c6e3)
	swissHashK3      = uint64(0x589965cc75374cc3)
	swissHashK4      = uint64(0x1d8e4e27c47d124f)
)

// ErrSwissKeyArenaFull is returned if a SwissBytesAgg key arena exceeds 4 GiB.
var ErrSwissKeyArenaFull = swissagg.ErrSwissKeyArenaFull

type (
	SwissAgg      = swissagg.SwissAgg
	SwissInt64Agg = swissagg.SwissInt64Agg
)

// NewSwissInt64Agg constructs an empty pointer-free SwissInt64Agg sized for
// capHint distinct groups without rehashing.
func NewSwissInt64Agg(capHint int, trackMinMax bool) *SwissInt64Agg {
	return swissagg.NewSwissInt64Agg(capHint, trackMinMax)
}

var swissEmptyCtrl = [swissGroupWidth]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

func fillSwissCtrlEmpty(ctrl []byte) {
	if len(ctrl) == 0 {
		return
	}
	copy(ctrl, swissEmptyCtrl[:])
	for bp := len(swissEmptyCtrl); bp < len(ctrl); bp *= 2 {
		copy(ctrl[bp:], ctrl[:bp])
	}
}

func swissMatchH2Sparse(ctrl *[16]byte, h2 byte) (uint64, uint64) {
	const swarLows = uint64(0x7f7f7f7f7f7f7f7f)
	rep := swissSWAROnes * uint64(h2)
	x0 := binary.LittleEndian.Uint64(ctrl[0:8]) ^ rep
	x1 := binary.LittleEndian.Uint64(ctrl[8:16]) ^ rep
	m0 := ^(((x0 & swarLows) + swarLows) | x0) & swissSWARHighs
	m1 := ^(((x1 & swarLows) + swarLows) | x1) & swissSWARHighs
	return m0, m1
}

func swissPackSWAR(m0, m1 uint64) uint16 {
	b0 := ((m0 >> 7) * swissMaskMul) >> 56
	b1 := ((m1 >> 7) * swissMaskMul) >> 56
	return uint16(b0 | (b1 << 8))
}

func swissMatchH2SWAR(ctrl *[16]byte, h2 byte) uint16 {
	return swissPackSWAR(swissMatchH2Sparse(ctrl, h2))
}

func swissMatchEmptySWAR(ctrl *[16]byte) uint16 {
	m0 := binary.LittleEndian.Uint64(ctrl[0:8]) & swissSWARHighs
	m1 := binary.LittleEndian.Uint64(ctrl[8:16]) & swissSWARHighs
	return swissPackSWAR(m0, m1)
}

func swissMix64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func swissHashInt64(k int64, seed uint64) uint64 {
	return swissMix64(uint64(k)^seed, swissHashK1)
}

func swissHashBytes(b []byte, seed uint64) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*swissHashK1
	i := 0
	for n-i >= 16 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[i+8:])
		h = swissMix64(a^swissHashK2, c^h)
		i += 16
	}
	if n-i >= 8 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[n-8:])
		h = swissMix64(a^swissHashK3, c^h)
	} else if n-i >= 4 {
		a := uint64(binary.LittleEndian.Uint32(b[i:]))
		c := uint64(binary.LittleEndian.Uint32(b[n-4:]))
		h = swissMix64(a^swissHashK3, c^h)
	} else if i < n {
		var tail uint64
		for k := i; k < n; k++ {
			tail = (tail << 8) | uint64(b[k])
		}
		h = swissMix64(tail^swissHashK4, h)
	}
	return swissMix64(h, h^swissHashK2)
}

func swissGroupCountForCapHint(capHint int) int {
	if capHint <= 0 {
		return 1
	}
	needSlots := (capHint*swissMaxLoadDen + swissMaxLoadNum - 1) / swissMaxLoadNum
	groups := 1
	for groups*swissGroupWidth < needSlots {
		groups <<= 1
	}
	return groups
}

// swissAggBase holds the pointer-free control bytes, aggregate slabs, and NULL
// group retained for SwissBytesAgg tests.
type swissAggBase struct {
	ctrl      []byte
	counts    []uint64
	valCounts []uint64
	sums      []int64
	mins      []int64
	maxs      []int64

	cap       int
	groupMask uint64
	maxLoad   int
	seed      uint64
	hasNull   bool
	nullAgg   SwissAgg
	trackMM   bool
}

func (b *swissAggBase) allocCtrl(groups int) int {
	c := groups * swissGroupWidth
	ctrl := make([]byte, c+swissGroupWidth)
	fillSwissCtrlEmpty(ctrl)
	b.ctrl = ctrl
	b.cap = c
	b.groupMask = uint64(groups - 1)
	b.maxLoad = (c * swissMaxLoadNum) / swissMaxLoadDen
	return c
}

func (b *swissAggBase) setCtrl(idx int, h2 byte) {
	b.ctrl[idx] = h2
	if idx < swissGroupWidth {
		b.ctrl[b.cap+idx] = h2
	}
}

func (b *swissAggBase) insertEmpty(h uint64) int {
	h2 := byte(h & 0x7f)
	g := (h >> 7) & b.groupMask
	for step := uint64(1); ; step++ {
		base := int(g * swissGroupWidth)
		if off, ok := swissFirstEmpty((*[16]byte)(b.ctrl[base:])); ok {
			idx := base + off
			b.setCtrl(idx, h2)
			return idx
		}
		g = (g + step) & b.groupMask
	}
}

func (b *swissAggBase) SetSeed(seed uint64) { b.seed = seed }

func (b *swissAggBase) LookupNull() (SwissAgg, bool) {
	if !b.hasNull {
		return SwissAgg{}, false
	}
	return b.nullAgg, true
}

func (b *swissAggBase) resetBase() {
	fillSwissCtrlEmpty(b.ctrl)
	b.hasNull = false
	b.nullAgg = SwissAgg{}
}

func (b *swissAggBase) aggAt(idx, vcLen int) SwissAgg {
	a := SwissAgg{Count: b.counts[idx], ValCount: b.counts[idx], Sum: b.sums[idx]}
	if len(b.valCounts) == vcLen {
		a.ValCount = b.valCounts[idx]
	}
	if b.trackMM && a.ValCount > 0 {
		a.Min, a.Max = b.mins[idx], b.maxs[idx]
	}
	return a
}

func (b *swissAggBase) updateVal(idx, vcLen int, val int64) {
	b.counts[idx]++
	hasVC := len(b.valCounts) == vcLen
	if hasVC && b.valCounts[idx] == 0 {
		b.sums[idx] = val
		if b.trackMM {
			b.mins[idx], b.maxs[idx] = val, val
		}
		b.valCounts[idx] = 1
		return
	}
	if hasVC {
		b.valCounts[idx]++
	}
	b.sums[idx] += val
	if b.trackMM {
		b.mins[idx] = min(b.mins[idx], val)
		b.maxs[idx] = max(b.maxs[idx], val)
	}
}

func swissProbe(ctrl []byte, groupMask, h uint64, insert bool, match func(cand int) bool) (cand, empty int, found bool) {
	h2 := byte(h & 0x7f)
	g := (h >> 7) & groupMask
	step := uint64(1)
	for {
		base := int(g) * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for m0 != 0 {
				cand = base + (bits.TrailingZeros64(m0) >> 3)
				if match(cand) {
					return cand, 0, true
				}
				m0 &= m0 - 1
			}
			for m1 != 0 {
				cand = base + 8 + (bits.TrailingZeros64(m1) >> 3)
				if match(cand) {
					return cand, 0, true
				}
				m1 &= m1 - 1
			}
		} else {
			for m := swissMatchH2(grp, h2); m != 0; m &= m - 1 {
				cand = base + bits.TrailingZeros16(m)
				if match(cand) {
					return cand, 0, true
				}
			}
		}
		if insert {
			if off, ok := swissFirstEmpty(grp); ok {
				return 0, base + off, false
			}
		} else if swissHasEmpty(grp) {
			return 0, 0, false
		}
		g = (g + step) & groupMask
		step++
	}
}

func swissRowIsNull(bits []uint64, row int) bool {
	return bits != nil && (bits[row>>6]>>(uint(row)&63))&1 != 0
}

func swissAddNullAgg(hasNull *bool, agg *SwissAgg, vals []int64, row int, valNull bool) {
	*hasNull = true
	agg.Count++
	if valNull {
		return
	}
	v := vals[row]
	if agg.ValCount == 0 {
		agg.Sum, agg.Min, agg.Max = v, v, v
	} else {
		agg.Sum += v
		agg.Min = min(agg.Min, v)
		agg.Max = max(agg.Max, v)
	}
	agg.ValCount++
}
