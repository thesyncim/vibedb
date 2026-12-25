package query

import (
	"math/rand/v2"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
)

func jitRadixRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestOLAPJITEngineParityAndZeroAllocs(t *testing.T) {
	const n = 32768
	rng := rand.New(rand.NewPCG(0x11701A9, 0x20261223))
	ship := make([]int64, n)
	disc := make([]int64, n)
	qty := make([]int64, n)
	ext := make([]int64, n)
	adv := make([]int64, n)
	rw := make([]int64, n)
	cid := make([]int64, n)
	ed := make([]int64, n)
	ref := make([]int64, n)

	var w6c, w1c, w29c uint64
	var w6r, w29s, w2a, w2r int64
	var w7cnt [16]uint64
	for i := range n {
		ship[i] = int64(19930101 + rng.IntN(30000))
		disc[i] = int64(rng.IntN(11))
		qty[i] = int64(1 + rng.IntN(50))
		ext[i] = int64(1000 + rng.IntN(9000))
		if ship[i] >= 19940101 && ship[i] <= 19941231 && disc[i] >= 5 && disc[i] <= 7 && qty[i] < 24 {
			w6c++
			w6r += ext[i] * disc[i]
		}
		if rng.IntN(100) < 20 {
			adv[i] = int64(1 + rng.IntN(15))
			w1c++
			w7cnt[adv[i]]++
		}
		rw[i] = int64(1024 + rng.IntN(1000))
		w2a += adv[i]
		w2r += rw[i]
		if rng.IntN(20) == 0 {
			cid[i] = 62
		} else {
			cid[i] = int64(rng.IntN(200))
		}
		ed[i] = int64(20130701 + rng.IntN(31))
		ref[i] = int64(rng.IntN(4))
		if cid[i] == 62 && ed[i] >= 20130701 && ed[i] <= 20130715 && ref[i] == 0 {
			w29c++
			w29s += rw[i]
		}
	}

	eng := NewOLAPJITEngine()
	defer func() { _ = eng.Close() }()

	c6, r6, err := eng.EvalTPCHQ6(ship, disc, qty, ext)
	if err != nil || c6 != w6c || r6 != w6r {
		t.Fatalf("EvalTPCHQ6 got=(%d,%d,%v) want=(%d,%d)", c6, r6, err, w6c, w6r)
	}
	c1, err := eng.EvalHitsQ1(adv)
	if err != nil || c1 != w1c {
		t.Fatalf("EvalHitsQ1 got=(%d,%v) want=%d", c1, err, w1c)
	}
	sa, sr, cn, err := eng.EvalHitsQ2(adv, rw)
	if err != nil || sa != w2a || sr != w2r || cn != n {
		t.Fatalf("EvalHitsQ2 got=(%d,%d,%d,%v) want=(%d,%d,%d)", sa, sr, cn, err, w2a, w2r, n)
	}
	var gSums [16]int64
	var gCnts [16]uint64
	if err := eng.EvalHitsQ7(adv, gSums[:], gCnts[:]); err != nil {
		t.Fatalf("EvalHitsQ7: %v", err)
	}
	for id := 1; id < 16; id++ {
		if gCnts[id] != w7cnt[id] {
			t.Fatalf("EvalHitsQ7 id=%d got=%d want=%d", id, gCnts[id], w7cnt[id])
		}
	}
	c29, s29, err := eng.EvalHitsQ29(cid, ed, ref, rw)
	if err != nil || c29 != w29c || s29 != w29s {
		t.Fatalf("EvalHitsQ29 got=(%d,%d,%v) want=(%d,%d)", c29, s29, err, w29c, w29s)
	}

	// Verify JIT-MULTI-2 extensions: NEON-eligible TPCH-Q1, EvalHitsQ7MultiAgg,
	// EvalDateYearSum (OpDivConst), EvalClampSum (OpMin2/OpMax2), EvalNonNullCount (OpIsNotNull).
	vpQ1, err := exprjit.VerifyIR(eng.tpchQ1)
	if err != nil || !exprjit.EligibleForARM64NEON(vpQ1) {
		t.Fatalf("expected tpchQ1 to be NEON-eligible (err=%v)", err)
	}
	var w1qCnt uint64
	var w1qSum int64
	for i := range n {
		if ship[i] <= 19980902 {
			w1qCnt++
			w1qSum += qty[i]
		}
	}
	gotQ1c, gotQ1s, err := eng.EvalTPCHQ1FilterSum(ship, qty)
	if err != nil || gotQ1c != w1qCnt || gotQ1s != w1qSum {
		t.Fatalf("EvalTPCHQ1FilterSum got=(%d,%d,%v) want=(%d,%d)", gotQ1c, gotQ1s, err, w1qCnt, w1qSum)
	}

	var mSums, mMins, mMaxs [16]int64
	var mCnts [16]uint64
	if err := eng.EvalHitsQ7MultiAgg(adv, rw, mSums[:], mCnts[:], mMins[:], mMaxs[:]); err != nil {
		t.Fatalf("EvalHitsQ7MultiAgg: %v", err)
	}
	var w7Sum, w7Min, w7Max [16]int64
	var w7MCnt [16]uint64
	for i := range n {
		if adv[i] != 0 {
			g := adv[i]
			v := rw[i]
			if w7MCnt[g] == 0 {
				w7Min[g], w7Max[g] = v, v
			} else {
				if v < w7Min[g] {
					w7Min[g] = v
				}
				if v > w7Max[g] {
					w7Max[g] = v
				}
			}
			w7Sum[g] += v
			w7MCnt[g]++
		}
	}
	for id := 1; id < 16; id++ {
		if mCnts[id] != w7MCnt[id] || mSums[id] != w7Sum[id] ||
			(w7MCnt[id] > 0 && (mMins[id] != w7Min[id] || mMaxs[id] != w7Max[id])) {
			t.Fatalf("EvalHitsQ7MultiAgg id=%d mismatch: got=(%d,%d,%d,%d) want=(%d,%d,%d,%d)",
				id, mCnts[id], mSums[id], mMins[id], mMaxs[id], w7MCnt[id], w7Sum[id], w7Min[id], w7Max[id])
		}
	}

	var wantYearSum, wantClampSum int64
	for i := range n {
		wantYearSum += ship[i] / 10000
		v := rw[i]
		if v > 1920 {
			v = 1920
		}
		if v < 1024 {
			v = 1024
		}
		wantClampSum += v
	}
	gotYearSum, err := eng.EvalDateYearSum(ship)
	if err != nil || gotYearSum != wantYearSum {
		t.Fatalf("EvalDateYearSum got=(%d,%v) want=%d", gotYearSum, err, wantYearSum)
	}
	gotClampSum, err := eng.EvalClampSum(rw)
	if err != nil || gotClampSum != wantClampSum {
		t.Fatalf("EvalClampSum got=(%d,%v) want=%d", gotClampSum, err, wantClampSum)
	}
	nullMask := make([]uint64, (n+63)>>6)
	var wantNN uint64
	for i := range n {
		if i%11 == 0 {
			nullMask[i>>6] |= 1 << uint(i&63)
		} else {
			wantNN++
		}
	}
	gotNN, err := eng.EvalNonNullCount(rw, nullMask)
	if err != nil || gotNN != wantNN {
		t.Fatalf("EvalNonNullCount got=(%d,%v) want=%d", gotNN, err, wantNN)
	}

	// Verify exact parity vs interpreter on TPCH-Q6.
	var in exprjit.EvalInput
	in.RowCount = n
	in.Cols[0], in.Cols[1], in.Cols[2], in.Cols[3] = ship, disc, qty, ext
	var iRes exprjit.EvalResult
	if err := exprjit.EvalInterpreted(eng.tpchQ6, &in, &iRes); err != nil {
		t.Fatal(err)
	}
	if iRes.Count != c6 || iRes.Sum != r6 {
		t.Fatalf("interp vs JIT mismatch: interp=(%d,%d) jit=(%d,%d)", iRes.Count, iRes.Sum, c6, r6)
	}

	// Verify FastRadixGroupSum & FastRadixCountDistinct parity.
	var rsc pipe.FastRadixScratch
	keys := make([]int64, n)
	ones := make([]int64, n)
	wantMap := make(map[int64]int64)
	for i := range n {
		k := int64(rng.IntN(4096))
		keys[i] = k
		ones[i] = 1
		wantMap[k]++
	}
	groups := FastRadixGroupSum(&rsc, keys, ones)
	if len(groups) != len(wantMap) {
		t.Fatalf("FastRadixGroupSum len=%d want=%d", len(groups), len(wantMap))
	}
	if dc := FastRadixCountDistinct(&rsc, keys, ones); dc != len(wantMap) {
		t.Fatalf("FastRadixCountDistinct=%d want=%d", dc, len(wantMap))
	}

	if jitRadixRaceEnabled() {
		return
	}
	if a := alloctest.PerRun(20, func() {
		_, _, _ = eng.EvalTPCHQ6(ship, disc, qty, ext)
	}); a != 0 {
		t.Fatalf("EvalTPCHQ6 warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		clear(mSums[:])
		clear(mCnts[:])
		clear(mMins[:])
		clear(mMaxs[:])
		_ = eng.EvalHitsQ7MultiAgg(adv, rw, mSums[:], mCnts[:], mMins[:], mMaxs[:])
	}); a != 0 {
		t.Fatalf("EvalHitsQ7MultiAgg warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		_, _ = eng.EvalDateYearSum(ship)
	}); a != 0 {
		t.Fatalf("EvalDateYearSum warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		_, _ = eng.EvalClampSum(rw)
	}); a != 0 {
		t.Fatalf("EvalClampSum warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		_, _ = eng.EvalNonNullCount(rw, nullMask)
	}); a != 0 {
		t.Fatalf("EvalNonNullCount warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		clear(gSums[:])
		clear(gCnts[:])
		_ = eng.EvalHitsQ7(adv, gSums[:], gCnts[:])
	}); a != 0 {
		t.Fatalf("EvalHitsQ7 warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		_ = FastRadixCountDistinct(&rsc, keys, ones)
	}); a != 0 {
		t.Fatalf("FastRadixCountDistinct warm allocs=%.2f, want 0", a)
	}
}
