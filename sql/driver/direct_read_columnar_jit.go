package driver

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	durableJITPromoteRows = exprjit.MorselRows // 4096 rows amortizes Tier-2 compile on call #1
	durableJITPromoteHits = 2                  // repeated shapes promote on call #2
)

// durableExprProg wraps an IR-verified expression program with hotness-gated
// tiered execution:
//   - Tier-0 stencil matches dispatch immediately into SharedExprJIT (~19 ns).
//   - One-shot cold shapes on < 4096 rows run zero-alloc EvalInterpreted so
//     thousands of distinct ad-hoc queries never pay ~58 us W^X compile stalls
//     or churn the shared 4 MiB CodeCache.
//   - Repeated queries (call #2) and large scans (>= 4096 rows) promote into
//     SharedExprJIT (Tier-1 literal-lifted templates + Tier-2 native SIMD).
type durableExprProg struct {
	prog        exprjit.Program
	colRanges   [exprjit.MaxCols]exprjit.ColRange
	valid       bool
	needsRanges bool
	isTier0     bool
	promoted    bool
	hits        uint32
}

func progHasRangeNarrowingOp(p *exprjit.Program) bool {
	for i := range p.Nodes {
		switch p.Nodes[i].Op {
		case exprjit.OpMul, exprjit.OpDivConst, exprjit.OpModConst:
			return true
		}
	}
	return false
}

// quantizeDurableColRange snaps a sound [lo, hi] slab interval to one of five
// coarse canonical buckets so Fingerprint() stays cache-stable across minor
// writes while remaining strictly sound (bucket.Min <= lo <= hi <= bucket.Max).
func quantizeDurableColRange(lo, hi int64) (exprjit.ColRange, bool) {
	switch {
	case lo >= 0 && hi <= math.MaxInt16:
		return exprjit.ColRange{Min: 0, Max: math.MaxInt16}, true
	case lo >= 0 && hi <= math.MaxInt32:
		return exprjit.ColRange{Min: 0, Max: math.MaxInt32}, true
	case lo >= 0 && hi <= math.MaxUint32:
		return exprjit.ColRange{Min: 0, Max: math.MaxUint32}, true
	case lo >= math.MinInt16 && hi <= math.MaxInt16:
		return exprjit.ColRange{Min: math.MinInt16, Max: math.MaxInt16}, true
	case lo >= math.MinInt32 && hi <= math.MaxInt32:
		return exprjit.ColRange{Min: math.MinInt32, Max: math.MaxInt32}, true
	default:
		return exprjit.ColRange{}, false
	}
}

func (d *durableExprProg) init(p exprjit.Program) bool {
	if _, err := exprjit.VerifyIR(&p); err != nil {
		*d = durableExprProg{}
		return false
	}
	d.prog = p
	d.colRanges = [exprjit.MaxCols]exprjit.ColRange{}
	d.valid = true
	d.needsRanges = progHasRangeNarrowingOp(&p)
	d.isTier0 = query.SharedExprJIT().MatchesStencil(&d.prog)
	d.promoted = false
	d.hits = 0
	return true
}

// applyDurableColRangesToProg attaches quantized non-null int64 slab bounds to
// prog when the program contains range-narrowing ops (OpMul / OpDivConst /
// OpModConst). Allocates zero bytes and leaves prog.ColRanges == nil when no
// bucket applies so Fingerprint() stays bit-exact invariant.
func applyDurableColRangesToProg(prog *exprjit.Program, buf *[exprjit.MaxCols]exprjit.ColRange, cc *directColumnarCache, cols []int) (changed bool) {
	if prog == nil || buf == nil || cc == nil || !progHasRangeNarrowingOp(prog) {
		return false
	}
	var next [exprjit.MaxCols]exprjit.ColRange
	var mask uint32
	for i, pos := range cols {
		if i >= prog.NumCols || i >= exprjit.MaxCols || pos < 0 || pos >= len(cc.cols) {
			continue
		}
		col := cc.cols[pos]
		// CRITICAL SOUNDNESS: require !col.hasNulls so every row in
		// col.ints[:cc.rows] contributed to [col.loI64, col.hiI64].
		if col != nil && col.typ == columnbatch.TypeInt64 && col.hasMinMax && !col.hasNulls {
			if r, ok := quantizeDurableColRange(col.loI64, col.hiI64); ok {
				next[i] = r
				mask |= uint32(1) << uint(i)
			}
		}
	}
	changed = mask != prog.ColRangeMask
	if !changed {
		for m := mask; m != 0; m &= m - 1 {
			i := bits.TrailingZeros32(m)
			if next[i] != buf[i] {
				changed = true
				break
			}
		}
	}
	if !changed {
		return false
	}
	*buf = next
	prog.ColRangeMask = mask
	if mask == 0 {
		prog.ColRanges = nil
	} else {
		prog.ColRanges = buf[:prog.NumCols]
	}
	return true
}

// applyColRanges attaches quantized non-null int64 slab bounds to d.prog when
// the program contains range-narrowing ops (OpMul / OpDivConst / OpModConst).
// It allocates zero bytes and preserves d.prog.ColRanges == nil when no bucket
// applies so Fingerprint() stays bit-exact invariant.
func (d *durableExprProg) applyColRanges(cc *directColumnarCache, cols []int) {
	if !d.valid || !d.needsRanges || cc == nil {
		return
	}
	if applyDurableColRangesToProg(&d.prog, &d.colRanges, cc, cols) {
		d.isTier0 = query.SharedExprJIT().MatchesStencil(&d.prog)
	}
}

func (d *durableExprProg) clear() {
	*d = durableExprProg{}
}

func (d *durableExprProg) active() bool {
	return d != nil && d.valid
}

func (d *durableExprProg) eval(in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	if !d.valid {
		return exprjit.ErrBounds
	}
	if d.isTier0 || d.promoted {
		return query.SharedExprJIT().Eval(&d.prog, in, res)
	}
	if d.hits < durableJITPromoteHits {
		d.hits++
	}
	if in.RowCount >= durableJITPromoteRows || d.hits >= durableJITPromoteHits {
		d.promoted = true
		return query.SharedExprJIT().Eval(&d.prog, in, res)
	}
	return exprjit.EvalInterpreted(&d.prog, in, res)
}
