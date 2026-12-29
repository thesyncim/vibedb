package storeio

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibecodec/vdf1"
)

// --- VDF1: Functional-Dependency Dictionary Folding ---

// FuncDepView is a zero-copy, pointer-free validated view over a VDF1 block.
type FuncDepView struct {
	inner vdf1.View
}

// Rows returns the logical row count.
func (v *FuncDepView) Rows() int { return v.inner.Rows() }

// CardA returns determinant dictionary cardinality.
func (v *FuncDepView) CardA() int { return v.inner.CardA() }

// CardB returns dependent dictionary cardinality.
func (v *FuncDepView) CardB() int { return v.inner.CardB() }

// ExceptionCount returns the number of rows deviating from fdMap[codeA].
func (v *FuncDepView) ExceptionCount() int { return v.inner.ExceptionCount() }

// Bytes returns the serialized byte length of the VDF1 block.
func (v *FuncDepView) Bytes() int { return v.inner.Bytes() }

// MappedCode returns the default colB dictionary code (or VFDNullCode) for codeA.
func (v *FuncDepView) MappedCode(codeA int) uint32 { return v.inner.MappedCode(codeA) }

// EntryB returns dependent dictionary entry i as a zero-copy byte slice.
func (v *FuncDepView) EntryB(i int) []byte { return v.inner.EntryB(i) }

// LookupB returns the dictionary code for val in colB, or (-1, false) if absent.
func (v *FuncDepView) LookupB(val []byte) (int, bool) { return v.inner.LookupB(val) }

// LookupRowCode returns colB's dictionary code (or VFDNullCode) for rowID given
// colA's code at rowID (or VFDNullCode if colA is NULL). 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) LookupRowCode(rowID, codeA uint32) uint32 {
	return v.inner.LookupRowCode(rowID, codeA)
}

// DecodeCodesInto decodes colB's dictionary codes from colA's codes in one pass,
// patching sparse sorted exceptions directly. 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) DecodeCodesInto(dst, codesA []uint32) ([]uint32, error) {
	return v.inner.DecodeCodesInto(dst, codesA)
}

// BuildFuncDepInto builds a VDF1 block expressing colB as a function of
// determinant dictA's codes (0..cardA-1 or VFDNullCode for NULL in colA).
// Returns ErrVCC1NoBenefit if exceptions exceed maxExcPct (default 5%).
func BuildFuncDepInto(
	dst []byte,
	codesA []uint32,
	cardA int,
	valsB [][]byte,
	validB []bool,
	maxExcPct int,
) ([]byte, error) {
	out, err := vdf1.BuildInto(dst, codesA, cardA, valsB, validB, maxExcPct)
	if err != nil {
		if errors.Is(err, vdf1.ErrNoBenefit) {
			return dst, ErrVCC1NoBenefit
		}
		if errors.Is(err, vdf1.ErrCorrupt) {
			return dst, ErrVCC1Corrupt
		}
		return dst, err
	}
	return out, nil
}

// OpenVFD1Into validates raw fail-closed (magic, version, flags, CRC32C,
// section sizes, fdMap bounds, strict ascending dictB order, and strictly
// ascending exception rowIDs with valid codes).
func OpenVFD1Into(raw []byte, dst *FuncDepView) error {
	if dst == nil {
		return ErrVCC1Corrupt
	}
	if err := vdf1.OpenInto(raw, &dst.inner); err != nil {
		return ErrVCC1Corrupt
	}
	return nil
}

// FilterEqViaDictAInto evaluates WHERE colB = target directly over determinant
// dictA's VBD1 BSI1 index + VDF1's sparse exception list WITHOUT ever decoding
// colB rows. Allocates 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) FilterEqViaDictAInto(
	dst []byte,
	dictA *DictBSIView,
	target []byte,
	mask *RoaringView,
	sc *VCC1Scratch,
) ([]byte, error) {
	if v == nil || dictA == nil || v.inner.CardB() == 0 || v.inner.Rows() == 0 {
		return EmptyVRP1Into(dst), nil
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}
	targetCode, found := v.inner.LookupB(target)
	if !found {
		return EmptyVRP1Into(dst), nil
	}
	tCode := uint32(targetCode)

	// Collect determinant codes in ascending order that default to targetCode.
	sc.matchIDs = sc.matchIDs[:0]
	cardA := uint32(v.inner.CardA())
	for ca := uint32(0); ca < cardA; ca++ {
		if v.inner.MappedCode(int(ca)) == tCode {
			sc.matchIDs = append(sc.matchIDs, int64(ca))
		}
	}
	excCount := v.inner.ExceptionCount()
	excLen := excCount * 8
	if cap(sc.excBuf) < excLen {
		sc.excBuf = make([]byte, excLen)
	}
	excRaw := sc.excBuf[:excLen]
	for i := range excCount {
		rowID, codeB := v.inner.ExceptionAt(i)
		off := i * 8
		binary.LittleEndian.PutUint32(excRaw[off:off+4], rowID)
		binary.LittleEndian.PutUint32(excRaw[off+4:off+8], codeB)
	}
	return dictA.FilterIDsWithExceptionsInto(dst, uint32(v.inner.Rows()), sc.matchIDs, tCode, excRaw, mask, &sc.dict)
}
