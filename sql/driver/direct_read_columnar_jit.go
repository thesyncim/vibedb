package driver

import (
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
	prog     exprjit.Program
	valid    bool
	isTier0  bool
	promoted bool
	hits     uint32
}

func (d *durableExprProg) init(p exprjit.Program) bool {
	if _, err := exprjit.VerifyIR(&p); err != nil {
		*d = durableExprProg{}
		return false
	}
	d.prog = p
	d.valid = true
	d.isTier0 = query.SharedExprJIT().MatchesStencil(&d.prog)
	d.promoted = false
	d.hits = 0
	return true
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
