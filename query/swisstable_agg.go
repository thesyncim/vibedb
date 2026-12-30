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
