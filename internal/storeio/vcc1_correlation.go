package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/vcd1"
	"github.com/thesyncim/vibecodec/vdf1"
)

// VCC1 wraps github.com/thesyncim/vibecodec/vcd1 and vibecodec/vdf1 for the
// two cross-column correlation codecs (VCD1 and VDF1) with inner VRP1 null
// bitmap and dictionary BSI integration.
const (
	vcdHdrLen = vcd1.HeaderLen
	vfdHdrLen = vdf1.HeaderLen
	vfdCRCLen = vdf1.TrailerLen

	// VFDNullCode is the sentinel dictionary code representing SQL NULL in VDF1.
	VFDNullCode uint32 = vdf1.NullCode

	// DefaultVFDMaxExcPct bounds exception rate for functional-dependency folding.
	DefaultVFDMaxExcPct = vdf1.DefaultMaxExcPct

	// VCCMaxCols bounds the column count inside a multi-column VCC MST frame.
	VCCMaxCols = vcd1.MaxCols

	// Canonical physical column encodings shared by the VCC MST engine and CBO bridge.
	VCCEncIntConst      uint8 = vcd1.EncIntConst
	VCCEncIntFOR        uint8 = vcd1.EncIntFOR
	VCCEncIntAffine     uint8 = vcd1.EncIntAffine
	VCCEncStrRaw        uint8 = vcd1.EncStrRaw
	VCCEncStrDict       uint8 = vcd1.EncStrDict
	VCCEncStrFDFromDict uint8 = vcd1.EncStrFDFromDict
)

// VCCScratch is the canonical alias for reusable correlation codec scratch.
type VCCScratch = VCC1Scratch

var (
	// ErrVCC1Corrupt is returned when a VCD1 or VDF1 block fails framing,
	// CRC32C, bounds, monotonicity, or inner VRP1 checks.
	ErrVCC1Corrupt = errors.New("storeio: corrupt VCC1 cross-column block")
	// ErrVCC1NoBenefit is returned when cross-column encoding fails to beat
	// independent encoding or exceeds the exception threshold.
	ErrVCC1NoBenefit = errors.New("storeio: VCC1 correlation does not improve storage")
)

// VCC1Scratch holds caller-owned reusable scratch for zero-alloc encode,
// decode, and zero-decode FD predicate operations.
type VCC1Scratch struct {
	inner    vcd1.Scratch
	excBuf   []byte
	rp       RoaringScratch
	bsi      BSIScratch
	dict     DictBSIScratch
	matchIDs []int64
	baseRaw  []byte
	baseView RoaringView
	excIDs   []uint32
	addIDs   []uint32
	remIDs   []uint32
}

// --- VCD1: Cross-Column Delta (colB = colA + FOR_delta + PFOR exceptions) ---

// CrossDeltaView is a zero-copy, pointer-free validated view over a VCD1 block.
type CrossDeltaView struct {
	inner  vcd1.View
	nullBM RoaringView
}

// Rows returns the logical row count.
func (v *CrossDeltaView) Rows() int { return v.inner.Rows() }

// BitWidth returns the packed delta bit width (0 for constant offset).
func (v *CrossDeltaView) BitWidth() int { return v.inner.BitWidth() }

// MinDelta returns the FOR baseline offset (colB - colA).
func (v *CrossDeltaView) MinDelta() int64 { return v.inner.MinDelta() }

// ExceptionCount returns the number of PFOR outlier rows.
func (v *CrossDeltaView) ExceptionCount() int { return v.inner.ExceptionCount() }

// Bytes returns the serialized byte length of the VCD1 block.
func (v *CrossDeltaView) Bytes() int { return v.inner.Bytes() }

// HasNulls reports whether colB carries a NULL bitmap.
func (v *CrossDeltaView) HasNulls() bool { return v.inner.HasNulls() }

// NullBM returns the validated NULL row bitmap (empty if !HasNulls()).
func (v *CrossDeltaView) NullBM() *RoaringView { return &v.nullBM }

func vccPackedBytes(rows int, bw uint8) int {
	if bw == 0 || rows == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(bw) + 7) >> 3)
}

func mapVCD1Err(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, vcd1.ErrNoBenefit):
		return ErrVCC1NoBenefit
	case errors.Is(err, vcd1.ErrCorrupt):
		return ErrVCC1Corrupt
	case errors.Is(err, vcd1.ErrLengthMismatch):
		return errors.New("storeio: BuildCrossDeltaInto length mismatch")
	default:
		return err
	}
}

// BuildCrossDeltaInto encodes colB relative to colA using PFOR-selected
// bitwidth minimizing (packed + exceptions) bytes. Returns ErrVCC1NoBenefit
// when cross-column delta encoding fails to compress below 8 B/row (or
// caller's maxBytes when maxBytes > 0).
func BuildCrossDeltaInto(
	dst []byte,
	colA, colB []int64,
	validB []bool,
	maxBytes int,
	sc *VCC1Scratch,
) ([]byte, error) {
	if len(colA) != len(colB) || (len(validB) != 0 && len(validB) != len(colB)) {
		return dst, errors.New("storeio: BuildCrossDeltaInto length mismatch")
	}
	if len(colB) == 0 {
		out, err := vcd1.BuildInto(dst, colA, colB, validB, nil, maxBytes, nil)
		return out, mapVCD1Err(err)
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}
	var nullVRP []byte
	if len(validB) != 0 {
		sc.excIDs = vcd1.CollectNullIDs(sc.excIDs, validB)
		if len(sc.excIDs) > 0 {
			var err error
			sc.baseRaw, err = BuildVRP1Into(sc.baseRaw[:0], sc.excIDs, &sc.rp)
			if err != nil {
				return dst, err
			}
			nullVRP = sc.baseRaw
		}
	}
	out, err := vcd1.BuildInto(dst, colA, colB, validB, nullVRP, maxBytes, &sc.inner)
	if err != nil {
		return dst, mapVCD1Err(err)
	}
	return out, nil
}

// OpenVCD1Into validates raw fail-closed (magic, version, flags, CRC32C,
// section lengths, strictly ascending exception rowIDs, and inner null VRP1).
func OpenVCD1Into(raw []byte, dst *CrossDeltaView) error {
	if dst == nil {
		return ErrVCC1Corrupt
	}
	var inner vcd1.View
	if err := vcd1.OpenInto(raw, &inner); err != nil {
		return ErrVCC1Corrupt
	}
	var nullBM RoaringView
	if inner.HasNulls() {
		if err := OpenVRP1Into(inner.NullBytes(), &nullBM); err != nil {
			return ErrVCC1Corrupt
		}
	}
	dst.inner = inner
	dst.nullBM = nullBM
	return nil
}

// DecodeInto reconstructs colB = colA + minDelta + delta using NEON/AVX2 SIMD
// add (GOEXPERIMENT=simd) or exact scalar fallback (nosimd), then patches any
// PFOR exceptions. Allocates 0 B/op, 0 allocs/op warm.
func (v *CrossDeltaView) DecodeInto(dst, colA []int64, sc *VCC1Scratch) ([]int64, error) {
	var inner *vcd1.Scratch
	if sc != nil {
		inner = &sc.inner
	}
	return v.inner.DecodeInto(dst, colA, inner)
}

func vccAddConstImpl(dst, colA []int64, offset int64) {
	vcd1.AddConst(dst, colA, offset)
}

func vccAddDeltaImpl(dst, colA, delta []int64, minDelta int64) {
	vcd1.AddDelta(dst, colA, delta, minDelta)
}
