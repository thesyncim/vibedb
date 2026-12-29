package storeio

import (
	"bytes"
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/alp"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	alpHdrLen   = alp.HeaderLen
	alpMaxScale = 18
)

// ALPMode identifies the internal lossless encoding chosen inside an ALP1 block.
type ALPMode = alp.ALPMode

const (
	ALPModeFloat64Raw   = alp.ALPModeFloat64Raw
	ALPModeFloat64FOR   = alp.ALPModeFloat64FOR
	ALPModeFloat64Delta = alp.ALPModeFloat64Delta
	ALPModeDecimalRaw   = alp.ALPModeDecimalRaw
	ALPModeDecimalFOR   = alp.ALPModeDecimalFOR
	ALPModeDecimalDelta = alp.ALPModeDecimalDelta
)

// ALPDecimal represents the exact decimal number Mant * 10^(-Scale).
// Defined locally (rather than aliased) so existing unkeyed literals across
// storeio packages pass go vet's composites check.
type ALPDecimal struct {
	Mant  int64
	Scale uint8
}

func toALPDecimal(d ALPDecimal) alp.ALPDecimal {
	return alp.ALPDecimal{Mant: d.Mant, Scale: d.Scale}
}

const alpSpanPoolMaxCap = 4096

var alpSpanPool = memlife.NewPool(
	func() *[]alp.ColumnSpan {
		s := make([]alp.ColumnSpan, 0, 256)
		return &s
	},
	func(sp *[]alp.ColumnSpan) bool {
		if cap(*sp) > alpSpanPoolMaxCap {
			return false
		}
		*sp = (*sp)[:0]
		return true
	},
)

// ALPScratch holds reusable encoder/decoder scratch buffers backed by
// github.com/thesyncim/vibecodec/alp.
type ALPScratch = alp.ALPScratch

var (
	ErrALPCorrupt   = alp.ErrALPCorrupt
	ErrALPWrongMode = alp.ErrALPWrongMode
)

var (
	alpPow10 = [19]float64{
		1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
		1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
	}
	alpIntPow10 = [19]int64{
		1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
		10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000, 100_000_000_000_000,
		1_000_000_000_000_000, 10_000_000_000_000_000, 100_000_000_000_000_000, 1_000_000_000_000_000_000,
	}
)

// ALPView wraps vibecodec/alp.ALPView while caching scalar/slice header fields
// accessed directly by storeio hot-path leaf scanners.
type ALPView struct {
	inner    alp.ALPView
	mode     ALPMode
	rows     int
	scale    uint8
	width    uint8
	base     int64
	dBase    int64
	minVal   int64
	maxVal   int64
	excCount int
	packed   []byte
}

func (v *ALPView) syncFromInner() {
	v.mode = v.inner.Mode()
	v.rows = v.inner.Rows()
	v.scale = v.inner.Scale()
	v.width = v.inner.Width()
	v.base = v.inner.Base()
	v.dBase = v.inner.DeltaBase()
	v.minVal = v.inner.MinVal()
	v.maxVal = v.inner.MaxVal()
	v.excCount = v.inner.Exceptions()
	v.packed = v.inner.Packed()
}

func EncodeALPFloat64Into(dst []byte, vals []float64, withCRC bool, sc *ALPScratch) ([]byte, ALPMode) {
	return alp.EncodeALPFloat64Into(dst, vals, withCRC, sc)
}

func EncodeALPDecimalStringsInto(dst []byte, rows [][]byte, withCRC bool, sc *ALPScratch) ([]byte, ALPMode) {
	return alp.EncodeALPDecimalStringsInto(dst, rows, withCRC, sc)
}

func OpenALP(src []byte, dst *ALPView) ([]byte, error) {
	if dst == nil {
		var tmp alp.ALPView
		return alp.OpenALP(src, &tmp)
	}
	rest, err := alp.OpenALP(src, &dst.inner)
	if err != nil {
		*dst = ALPView{}
		return nil, err
	}
	dst.syncFromInner()
	return rest, nil
}

func (v *ALPView) Mode() ALPMode    { return v.inner.Mode() }
func (v *ALPView) Rows() int        { return v.inner.Rows() }
func (v *ALPView) Exceptions() int  { return v.inner.Exceptions() }
func (v *ALPView) Scale() uint8     { return v.inner.Scale() }
func (v *ALPView) Width() uint8     { return v.inner.Width() }
func (v *ALPView) Base() int64      { return v.inner.Base() }
func (v *ALPView) DeltaBase() int64 { return v.inner.DeltaBase() }
func (v *ALPView) MinVal() int64    { return v.inner.MinVal() }
func (v *ALPView) MaxVal() int64    { return v.inner.MaxVal() }
func (v *ALPView) Packed() []byte   { return v.inner.Packed() }
func (v *ALPView) ExcPosAt(i int) uint32 {
	return v.inner.ExcPosAt(i)
}
func (v *ALPView) ExcLenAt(i int) uint16 {
	return v.inner.ExcLenAt(i)
}
func (v *ALPView) FindExcIndex(row uint32) int {
	return v.inner.FindExcIndex(row)
}
func (v *ALPView) excPosAt(i int) uint32 {
	return v.inner.ExcPosAt(i)
}
func (v *ALPView) findExcIndex(row uint32) int {
	return v.inner.FindExcIndex(row)
}

func (v *ALPView) DecodeALPFloat64Into(dst []float64, sc *ALPScratch) ([]float64, error) {
	return v.inner.DecodeALPFloat64Into(dst, sc)
}

func (v *ALPView) DecodeALPDecimalStringInto(dst []byte, row int) ([]byte, error) {
	return v.inner.DecodeALPDecimalStringInto(dst, row)
}

func (v *ALPView) DecodeAllALPDecimalStringsInto(data []byte, spans []ColumnSpan, sc *ALPScratch) ([]byte, []ColumnSpan, error) {
	bp := alpSpanPool.Get()
	var tmp []alp.ColumnSpan
	var err error
	data, tmp, err = v.inner.DecodeAllALPDecimalStringsInto(data, (*bp)[:0], sc)
	*bp = tmp[:0]
	if err != nil {
		alpSpanPool.Put(bp)
		return data, spans[:0], err
	}
	if cap(spans) < len(tmp) {
		spans = make([]ColumnSpan, len(tmp))
	} else {
		spans = spans[:len(tmp)]
	}
	for i, sp := range tmp {
		spans[i] = ColumnSpan{Start: sp.Start, End: sp.End}
	}
	alpSpanPool.Put(bp)
	return data, spans, nil
}

func (v *ALPView) FilterALPDecimalRangeInto(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	return v.inner.FilterALPDecimalRangeInto(dst, toALPDecimal(lo), toALPDecimal(hi), loIncl, hiIncl)
}

func (v *ALPView) CountALPDecimalRange(lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	return v.inner.CountALPDecimalRange(toALPDecimal(lo), toALPDecimal(hi), loIncl, hiIncl)
}

func (v *ALPView) countDecimalRange(lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	return v.inner.CountALPDecimalRange(toALPDecimal(lo), toALPDecimal(hi), loIncl, hiIncl)
}

func (v *ALPView) FilterALPFloat64RangeInto(dst []uint32, lo, hi float64, loIncl, hiIncl bool) ([]uint32, error) {
	return v.inner.FilterALPFloat64RangeInto(dst, lo, hi, loIncl, hiIncl)
}

func (v *ALPView) CountALPFloat64Range(lo, hi float64, loIncl, hiIncl bool) (int, error) {
	return v.inner.CountALPFloat64Range(lo, hi, loIncl, hiIncl)
}

func formatCanonicalDecimal(dst []byte, mant int64, scale uint8) []byte {
	return alp.FormatCanonicalDecimal(dst, mant, scale)
}

func alpCountRangeInt64SIMD(src []int64, loU, span uint64) int {
	return alp.CountRangeInt64(src, loU, span)
}

// decimalSpellingInRange checks whether raw JSON decimal bytes fall within
// [lo, hi] with zero allocations on canonical spellings.
func decimalSpellingInRange(raw []byte, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	if m, sc, ok := parseCanonicalDecimalStrict(raw); ok {
		return decimalValInRange(m, sc, lo, hi, loIncl, hiIncl)
	}
	f, err := strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
	if err != nil || math.IsNaN(f) {
		return false
	}
	loF := float64(lo.Mant) / alpPow10[lo.Scale]
	hiF := float64(hi.Mant) / alpPow10[hi.Scale]
	return (f > loF || (loIncl && f == loF)) && (f < hiF || (hiIncl && f == hiF))
}

func parseCanonicalDecimalStrict(b []byte) (mant int64, scale uint8, ok bool) {
	if len(b) == 0 || len(b) > 22 {
		return 0, 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, 0, false
		}
	}
	intStart := i
	var m int64
	digits := 0
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		if digits >= 18 {
			return 0, 0, false
		}
		m = m*10 + int64(b[i]-'0')
		digits++
		i++
	}
	intDigits := i - intStart
	if intDigits == 0 || (intDigits > 1 && b[intStart] == '0') {
		return 0, 0, false
	}
	if i < len(b) {
		if b[i] != '.' {
			return 0, 0, false
		}
		i++
		fracStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			if digits >= 18 {
				return 0, 0, false
			}
			m = m*10 + int64(b[i]-'0')
			digits++
			i++
		}
		fracDigits := i - fracStart
		if fracDigits == 0 || fracDigits > alpMaxScale || i != len(b) {
			return 0, 0, false
		}
		scale = uint8(fracDigits)
	}
	if neg {
		if m == 0 {
			return 0, 0, false
		}
		m = -m
	}
	return m, scale, true
}

func decimalValInRange(m int64, sc uint8, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	cur := ALPDecimal{Mant: m, Scale: sc}
	cl := cmpALPDecimal(cur, lo)
	if cl < 0 || (!loIncl && cl == 0) {
		return false
	}
	ch := cmpALPDecimal(cur, hi)
	return ch < 0 || (hiIncl && ch == 0)
}

func cmpALPDecimal(a, b ALPDecimal) int {
	switch {
	case a.Scale == b.Scale:
		return cmpInt64(a.Mant, b.Mant)
	case a.Scale < b.Scale:
		if am, dir := scaleDecimalMant(a.Mant, int(b.Scale-a.Scale)); dir == 0 {
			return cmpInt64(am, b.Mant)
		} else {
			return dir
		}
	default:
		if bm, dir := scaleDecimalMant(b.Mant, int(a.Scale-b.Scale)); dir == 0 {
			return cmpInt64(a.Mant, bm)
		} else {
			return -dir
		}
	}
}

func scaleDecimalMant(m int64, diff int) (int64, int) {
	if diff <= alpMaxScale {
		mult := alpIntPow10[diff]
		if m >= 0 && m <= math.MaxInt64/mult {
			return m * mult, 0
		}
		if m < 0 && m >= math.MinInt64/mult {
			return m * mult, 0
		}
	}
	if m < 0 {
		return 0, -1
	}
	return 0, 1
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
