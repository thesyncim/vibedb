package storeio

import (
	"github.com/thesyncim/vibedb-corpus/postings"
	"github.com/thesyncim/vibedb-corpus/smartskip"
	"github.com/thesyncim/vibedb-corpus/zonemap"
)

// Aliases for github.com/thesyncim/vibedb-corpus/postings (VRP1, BSI1, VBD1).
type (
	RoaringKind      = postings.RoaringKind
	RoaringView      = postings.RoaringView
	RoaringScratch   = postings.RoaringScratch
	BSIScratch       = postings.BSIScratch
	BSIView          = postings.BSIView
	BSITopKEntry     = postings.BSITopKEntry
	BSITopKScratch   = postings.BSITopKScratch
	DictBSIScratch   = postings.DictBSIScratch
	DictBSIView      = postings.DictBSIView
	CompoundDictOp   = postings.CompoundDictOp
	CompoundDictPred = postings.CompoundDictPred
	CompoundIntPred  = postings.CompoundIntPred
)

const (
	RoaringArray          = postings.RoaringArray
	RoaringBitmap         = postings.RoaringBitmap
	RoaringRun            = postings.RoaringRun
	RoaringEliasFano      = postings.RoaringEliasFano
	DefaultDictBSIMaxCard = postings.DefaultDictBSIMaxCard
	DictOpEq              = postings.DictOpEq
	DictOpPrefix          = postings.DictOpPrefix
	DictOpInSorted        = postings.DictOpInSorted
)

var (
	ErrVRP1Corrupt  = postings.ErrVRP1Corrupt
	ErrBSI1Corrupt  = postings.ErrBSI1Corrupt
	ErrVBD1Corrupt  = postings.ErrVBD1Corrupt
	ErrVBD1HighCard = postings.ErrVBD1HighCard
)

// Thin direct wrappers (not var funcs) preserve Go inlining and escape analysis for 0 allocs/op.
func BuildVRP1Into(dst []byte, ids []uint32, sc *RoaringScratch) ([]byte, error) {
	return postings.BuildVRP1Into(dst, ids, sc)
}
func EmptyVRP1Into(dst []byte) []byte { return postings.EmptyVRP1Into(dst) }
func OpenVRP1Into(src []byte, dst *RoaringView) error {
	return postings.OpenVRP1Into(src, dst)
}
func CountAnd(a, b *RoaringView) uint64 { return postings.CountAnd(a, b) }
func AndInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	return postings.AndInto(dst, a, b, sc)
}
func OrInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	return postings.OrInto(dst, a, b, sc)
}
func AndNotInto(dst []byte, a, b *RoaringView, sc *RoaringScratch) ([]byte, error) {
	return postings.AndNotInto(dst, a, b, sc)
}
func IntersectManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	return postings.IntersectManyInto(dst, views, sc)
}
func UnionManyInto(dst []byte, views []*RoaringView, sc *BSIScratch) ([]byte, error) {
	return postings.UnionManyInto(dst, views, sc)
}
func BuildBSIInto(dst []byte, vals []int64, valid []bool, sc *BSIScratch) ([]byte, error) {
	return postings.BuildBSIInto(dst, vals, valid, sc)
}
func OpenBSIInto(src []byte, dst *BSIView) error { return postings.OpenBSIInto(src, dst) }
func BuildDictBSIInto(dst []byte, vals [][]byte, valid []bool, maxCard int, sc *DictBSIScratch) ([]byte, error) {
	return postings.BuildDictBSIInto(dst, vals, valid, maxCard, sc)
}
func BuildDictBSIFromStringsInto(dst []byte, vals []string, valid []bool, maxCard int, sc *DictBSIScratch) ([]byte, error) {
	return postings.BuildDictBSIFromStringsInto(dst, vals, valid, maxCard, sc)
}
func OpenVBD1Into(raw []byte, dst *DictBSIView) error { return postings.OpenVBD1Into(raw, dst) }
func CompoundCountSum(dictPreds []CompoundDictPred, intPreds []CompoundIntPred, agg *BSIView, sc *BSITopKScratch) (matchCount uint64, sum int64, sumNonNull, sumOK bool) {
	return postings.CompoundCountSum(dictPreds, intPreds, agg, sc)
}
func CompoundCountDistinct(dictPreds []CompoundDictPred, intPreds []CompoundIntPred, target *DictBSIView, sc *BSITopKScratch) uint64 {
	return postings.CompoundCountDistinct(dictPreds, intPreds, target, sc)
}

// Aliases for github.com/thesyncim/vibedb-corpus/smartskip (VSK1, VTT1).
type (
	VSK1FilterKind       = smartskip.VSK1FilterKind
	VSK1Config           = smartskip.VSK1Config
	VSK1ColInput         = smartskip.VSK1ColInput
	VSK1LeafInput        = smartskip.VSK1LeafInput
	VSK1Builder          = smartskip.VSK1Builder
	VSK1View             = smartskip.VSK1View
	VSK1TokenScratch     = smartskip.VSK1TokenScratch
	VSK1TokenTrigramView = smartskip.VSK1TokenTrigramView
)

const (
	VSK1FlagHilbert          = smartskip.VSK1FlagHilbert
	VSK1FilterNone           = smartskip.VSK1FilterNone
	VSK1FilterSingle         = smartskip.VSK1FilterSingle
	VSK1FilterFuse8          = smartskip.VSK1FilterFuse8
	VSK1FilterFuse16         = smartskip.VSK1FilterFuse16
	VSK1FilterTokenFuse8     = smartskip.VSK1FilterTokenFuse8
	VSK1FilterTrigramFuse8   = smartskip.VSK1FilterTrigramFuse8
	VSK1ColHasNull           = smartskip.VSK1ColHasNull
	VSK1ColAllNull           = smartskip.VSK1ColAllNull
	VSK1ColIsStringHash      = smartskip.VSK1ColIsStringHash
	VSK1ColHasFoldToASCII    = smartskip.VSK1ColHasFoldToASCII
	VSK1TokenMinLen          = smartskip.VSK1TokenMinLen
	VSK1TTFlagHasToken       = smartskip.VSK1TTFlagHasToken
	VSK1TTFlagHasTrigram     = smartskip.VSK1TTFlagHasTrigram
	VSK1TTFlagHasFoldToASCII = smartskip.VSK1TTFlagHasFoldToASCII
	VSK1TTFlagAllNull        = smartskip.VSK1TTFlagAllNull
)

var ErrVSK1Corrupt = smartskip.ErrVSK1Corrupt

func NewVSK1Builder(cfg VSK1Config) (*VSK1Builder, error) { return smartskip.NewVSK1Builder(cfg) }
func OpenVSK1ZeroCopy(src []byte) (*VSK1View, error)      { return smartskip.OpenVSK1ZeroCopy(src) }
func EncodeTokenTrigramFilterInto(dst []byte, values [][]byte, wantTokens, wantTrigrams bool, scratch *VSK1TokenScratch) ([]byte, error) {
	return smartskip.EncodeTokenTrigramFilterInto(dst, values, wantTokens, wantTrigrams, scratch)
}
func DecodeTokenTrigramFilter(src []byte) (VSK1TokenTrigramView, error) {
	return smartskip.DecodeTokenTrigramFilter(src)
}
func TokenTrigramMayContainTokens(view VSK1TokenTrigramView, tokens [][]byte) bool {
	return smartskip.TokenTrigramMayContainTokens(view, tokens)
}
func TokenTrigramMayContainTrigrams(view VSK1TokenTrigramView, needle []byte, caseInsensitive bool) bool {
	return smartskip.TokenTrigramMayContainTrigrams(view, needle, caseInsensitive)
}
func TokenTrigramMayContainLike(view VSK1TokenTrigramView, pattern []byte, caseInsensitive bool) bool {
	return smartskip.TokenTrigramMayContainLike(view, pattern, caseInsensitive)
}

// Aliases for github.com/thesyncim/vibedb-corpus/zonemap (LeafZone, VZM1).
type (
	LeafZoneKind    = zonemap.LeafZoneKind
	LeafZone        = zonemap.LeafZone
	LeafZoneBuilder = zonemap.LeafZoneBuilder
	LeafZoneColSpec = zonemap.LeafZoneColSpec
	LeafZoneTable   = zonemap.LeafZoneTable
	LeafZoneOp      = zonemap.LeafZoneOp
	LeafZoneExpr    = zonemap.LeafZoneExpr
	LeafZonePruner  = zonemap.LeafZonePruner
)

const (
	LeafZoneSize         = zonemap.LeafZoneSize
	LeafZoneNone         = zonemap.LeafZoneNone
	LeafZoneInt          = zonemap.LeafZoneInt
	LeafZoneBytes        = zonemap.LeafZoneBytes
	LeafZoneFlagPresent  = zonemap.LeafZoneFlagPresent
	LeafZoneFlagHasNull  = zonemap.LeafZoneFlagHasNull
	LeafZoneFlagAllNull  = zonemap.LeafZoneFlagAllNull
	LeafZoneFlagConstant = zonemap.LeafZoneFlagConstant
	LeafZoneFlagHasBloom = zonemap.LeafZoneFlagHasBloom
	LeafZoneOpIntEq      = zonemap.LeafZoneOpIntEq
	LeafZoneOpIntRange   = zonemap.LeafZoneOpIntRange
	LeafZoneOpIntLt      = zonemap.LeafZoneOpIntLt
	LeafZoneOpIntLe      = zonemap.LeafZoneOpIntLe
	LeafZoneOpIntGt      = zonemap.LeafZoneOpIntGt
	LeafZoneOpIntGe      = zonemap.LeafZoneOpIntGe
	LeafZoneOpIntIn      = zonemap.LeafZoneOpIntIn
	LeafZoneOpBytesEq    = zonemap.LeafZoneOpBytesEq
	LeafZoneOpBytesRange = zonemap.LeafZoneOpBytesRange
	LeafZoneOpBytesIn    = zonemap.LeafZoneOpBytesIn
	LeafZoneOpIsNull     = zonemap.LeafZoneOpIsNull
	LeafZoneOpNotNull    = zonemap.LeafZoneOpNotNull
	LeafZoneOpAnd        = zonemap.LeafZoneOpAnd
	LeafZoneOpOr         = zonemap.LeafZoneOpOr
)

var ErrLeafZoneCorrupt = zonemap.ErrLeafZoneCorrupt

func DecodeLeafZone(src []byte, kind LeafZoneKind, flags uint8) (LeafZone, bool) {
	return zonemap.DecodeLeafZone(src, kind, flags)
}
func FilterLeafZonesIntRange(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	return zonemap.FilterLeafZonesIntRange(mins, maxs, lo, hi, out)
}
func FilterLeafZonesIntEq(mins, maxs []int64, blooms []uint64, target int64, out []uint32) []uint32 {
	return zonemap.FilterLeafZonesIntEq(mins, maxs, blooms, target, out)
}
func NewLeafZoneTable(cols []LeafZoneColSpec, leafCap int) (*LeafZoneTable, error) {
	return zonemap.NewLeafZoneTable(cols, leafCap)
}
func DecodeVZM1Into(src []byte, dst *LeafZoneTable) error {
	return zonemap.DecodeVZM1Into(src, dst)
}
func ZoneIntEq(col int, v int64) LeafZoneExpr           { return zonemap.ZoneIntEq(col, v) }
func ZoneIntBetween(col int, lo, hi int64) LeafZoneExpr { return zonemap.ZoneIntBetween(col, lo, hi) }
func ZoneIntRange(col int, lo, hi int64, loIncl, hiIncl bool) LeafZoneExpr {
	return zonemap.ZoneIntRange(col, lo, hi, loIncl, hiIncl)
}
func ZoneIntLt(col int, v int64) LeafZoneExpr            { return zonemap.ZoneIntLt(col, v) }
func ZoneIntLe(col int, v int64) LeafZoneExpr            { return zonemap.ZoneIntLe(col, v) }
func ZoneIntGt(col int, v int64) LeafZoneExpr            { return zonemap.ZoneIntGt(col, v) }
func ZoneIntGe(col int, v int64) LeafZoneExpr            { return zonemap.ZoneIntGe(col, v) }
func ZoneIntIn(col int, vals []int64) LeafZoneExpr       { return zonemap.ZoneIntIn(col, vals) }
func ZoneBytesEq(col int, v []byte) LeafZoneExpr         { return zonemap.ZoneBytesEq(col, v) }
func ZoneBytesRange(col int, lo, hi []byte) LeafZoneExpr { return zonemap.ZoneBytesRange(col, lo, hi) }
func ZoneBytesIn(col int, vals [][]byte) LeafZoneExpr    { return zonemap.ZoneBytesIn(col, vals) }
func ZoneIsNull(col int) LeafZoneExpr                    { return zonemap.ZoneIsNull(col) }
func ZoneNotNull(col int) LeafZoneExpr                   { return zonemap.ZoneNotNull(col) }
func ZoneAnd(children ...LeafZoneExpr) LeafZoneExpr      { return zonemap.ZoneAnd(children...) }
func ZoneOr(children ...LeafZoneExpr) LeafZoneExpr       { return zonemap.ZoneOr(children...) }
