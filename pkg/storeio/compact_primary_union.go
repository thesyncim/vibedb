package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/compactprimary"
)

const (
	compactPrimaryHasUnion   = compactprimary.FlagHasUnion
	compactShapeUnion        = compactprimary.ShapeUnion
	compactShapeUnionDictTpl = compactprimary.ShapeUnionDictTpl

	unionMaskRaw        = compactprimary.UnionMaskRaw
	unionMaskDict       = compactprimary.UnionMaskDict
	unionMaskAllPresent = compactprimary.UnionMaskAllPresent
	unionFlagHasKV      = compactprimary.UnionFlagHasKV
	unionKVThreshold    = compactprimary.UnionKVThreshold

	compactUnionMaxCols = compactprimary.UnionMaxCols
)

func parseASCIIUint(b []byte) (int, bool) {
	return compactprimary.ParseASCIIUint(b)
}

type compactPrimaryUnionView struct {
	inner        compactprimary.UnionView
	rows         int
	cols         int
	maskMode     uint8
	hasKV        bool
	varCols      int
	varMaskBytes int
	dictCount    int
	dictWidth    int
	keyData      []byte
	always       []byte
	dictTable    []byte
	maskCodes    []byte
	streamRaw    []byte
}

func fromCPUnionView(u compactprimary.UnionView) compactPrimaryUnionView {
	return compactPrimaryUnionView{
		inner: u, rows: u.Rows, cols: u.Cols, maskMode: u.MaskMode, hasKV: u.HasKV,
		varCols: u.VarCols, varMaskBytes: u.VarMaskBytes, dictCount: u.DictCount,
		dictWidth: u.DictWidth, keyData: u.KeyData, always: u.Always,
		dictTable: u.DictTable, maskCodes: u.MaskCodes, streamRaw: u.StreamRaw,
	}
}

type unionKVView struct {
	inner  compactprimary.UnionKVView
	total  int
	counts compactStreamView
	keys   compactStreamView
	vals   compactStreamView
}

func (v *CompactPrimaryStripeView) isUnionShape(shape int) bool {
	if !v.hasUnion {
		return false
	}
	raw, ok := v.shapeRawSlice(shape)
	return ok && len(raw) >= compactPrimaryShapeHeader &&
		(raw[6] == compactShapeUnion || raw[6] == compactShapeUnionDictTpl)
}

func (v *CompactPrimaryStripeView) unionShapeEntry(shape int) (compactPrimaryUnionView, bool) {
	if !v.hasUnion {
		return compactPrimaryUnionView{}, false
	}
	raw, ok := v.shapeRawSlice(shape)
	if !ok {
		return compactPrimaryUnionView{}, false
	}
	u, ok := compactprimary.OpenUnionShape(raw, v.dict.rawTableDict(), v.hasTableDict)
	return fromCPUnionView(u), ok
}

func (u *compactPrimaryUnionView) rowMask(row int) []byte {
	return u.inner.RowMask(row)
}

func (u *compactPrimaryUnionView) colAlways(col int) bool {
	return u.inner.ColAlways(col)
}

func (u *compactPrimaryUnionView) bitAt(mask []byte, varIdx int) bool {
	return u.inner.BitAt(mask, varIdx)
}

func (u *compactPrimaryUnionView) nextKey(keyCursor int) (quoted []byte, next int, ok bool) {
	return u.inner.NextKey(keyCursor)
}

func (u *compactPrimaryUnionView) denseOrdinal(row, varIdx int) int {
	return u.inner.DenseOrdinal(row, varIdx)
}

func (v *CompactPrimaryStripeView) validUnionStreamFlags(kind uint8) bool {
	return compactprimary.ValidUnionStreamFlags(kind, v.payload[11])
}

func (v *CompactPrimaryStripeView) validateUnionShape(shape, expectedRows int) error {
	raw, ok := v.shapeRawSlice(shape)
	if !ok {
		return ErrCommonPrimaryLeafCorrupt
	}
	err := compactprimary.ValidateUnionShape(raw, expectedRows, v.payload[11], v.dict.rawTableDict())
	if errors.Is(err, compactprimary.ErrCorrupt) && !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		return errors.Join(ErrCommonPrimaryLeafCorrupt, err)
	}
	return err
}

func openUnionKVWithDict(raw []byte, rows int, dict *TableDict) (unionKVView, bool) {
	kv, ok := compactprimary.OpenUnionKVWithDict(raw, rows, dict.rawTableDict())
	return unionKVView{
		inner:  kv,
		total:  kv.Total,
		counts: compactStreamViewFromCodec(kv.Counts, dict),
		keys:   compactStreamViewFromCodec(kv.Keys, dict),
		vals:   compactStreamViewFromCodec(kv.Vals, dict),
	}, ok
}

func (kv *unionKVView) countAt(row int, buf *[32]byte) (int, bool) {
	return kv.inner.CountAt(row, buf)
}

func (kv *unionKVView) rowRange(row int) (start, count int, ok bool) {
	return kv.inner.RowRange(row)
}

func (v *CompactPrimaryStripeView) appendValueUnion(dst []byte, shape, ordinal int) ([]byte, bool) {
	u, ok := v.unionShapeEntry(shape)
	if !ok {
		return dst, false
	}
	return u.inner.AppendValue(dst, ordinal, v.dict.rawTableDict())
}

func (v *CompactPrimaryStripeView) valueLengthUnion(shape, ordinal int) (int, bool) {
	u, ok := v.unionShapeEntry(shape)
	if !ok {
		return 0, false
	}
	return u.inner.ValueLength(ordinal, v.dict.rawTableDict())
}
