package query

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func fse256ToBig(a FSEInt256) *big.Int {
	neg := a.IsNeg()
	mag := a
	if neg {
		mag = a.Neg()
	}
	res := new(big.Int)
	for i := 3; i >= 0; i-- {
		res.Lsh(res, 64)
		res.Or(res, new(big.Int).SetUint64(mag.W[i]))
	}
	if neg {
		res.Neg(res)
	}
	return res
}

func TestFSEInt256Arithmetic(t *testing.T) {
	edges := []int64{0, 1, -1, 2, -2, 1<<32 - 1, -(1 << 32), math.MaxInt64, math.MinInt64}
	for _, a := range edges {
		fa := FSEInt256FromI64(a)
		ba := big.NewInt(a)
		if fse256ToBig(fa).Cmp(ba) != 0 {
			t.Fatalf("fromI64(%d) mismatch", a)
		}
		if got, err := fa.Int64(); err != nil || got != a {
			t.Fatalf("Int64(%d) = (%d, %v)", a, got, err)
		}
		for _, b := range edges {
			fb := FSEInt256FromI64(b)
			bb := big.NewInt(b)

			gotAdd := fse256ToBig(fa.Add(fb))
			wantAdd := new(big.Int).Add(ba, bb)
			if gotAdd.Cmp(wantAdd) != 0 {
				t.Fatalf("%d + %d: got %s want %s", a, b, gotAdd, wantAdd)
			}
			gotSub := fse256ToBig(fa.Sub(fb))
			wantSub := new(big.Int).Sub(ba, bb)
			if gotSub.Cmp(wantSub) != 0 {
				t.Fatalf("%d - %d: got %s want %s", a, b, gotSub, wantSub)
			}
			gotMul := fse256ToBig(FSEMulI64I64To256(a, b))
			wantMul := new(big.Int).Mul(ba, bb)
			if gotMul.Cmp(wantMul) != 0 {
				t.Fatalf("%d * %d: got %s want %s", a, b, gotMul, wantMul)
			}
			// Multiply 128-bit product by 128-bit product (full 256-bit stress).
			p1 := FSEMulI64I64To256(a, b)
			bp1 := wantMul
			gotMul2 := fse256ToBig(p1.Mul(p1))
			wantMul2 := new(big.Int).Mul(bp1, bp1)
			if gotMul2.Cmp(wantMul2) != 0 {
				t.Fatalf("(%d*%d)^2: got %s want %s", a, b, gotMul2, wantMul2)
			}
			gotU64 := fse256ToBig(p1.MulU64(math.MaxUint64))
			wantU64 := new(big.Int).Mul(bp1, new(big.Int).SetUint64(math.MaxUint64))
			if gotU64.Cmp(wantU64) != 0 {
				t.Fatalf("(%d*%d)*MaxUint64: got %s want %s", a, b, gotU64, wantU64)
			}
		}
	}
	// Overflow checks on Int64/Int128.
	huge := FSEMulI64I64To256(math.MinInt64, math.MinInt64)
	if _, err := huge.Int64(); err != ErrFSEOverflow {
		t.Fatalf("huge.Int64() err = %v, want ErrFSEOverflow", err)
	}
	tooBig128 := huge.MulU64(4)
	if _, err := tooBig128.Int128(); err != ErrFSEOverflow {
		t.Fatalf("tooBig128.Int128() err = %v, want ErrFSEOverflow", err)
	}
}

func fseGenRelation(rng *rand.Rand, maxRows, keyDomain int, withVals, extremeVals bool) FSERelation {
	n := 0
	if maxRows > 0 {
		n = rng.IntN(maxRows + 1)
	}
	r := FSERelation{
		Keys: make([]int64, n),
	}
	if rng.IntN(2) == 0 {
		r.KeyNulls = make([]uint8, n)
	}
	if withVals {
		r.Vals = make([]int64, n)
		if rng.IntN(2) == 0 {
			r.ValNulls = make([]uint8, n)
		}
	}
	skew := rng.IntN(3) == 0
	for i := range n {
		k := int64(rng.IntN(keyDomain) - keyDomain/2)
		if skew && rng.IntN(3) != 0 {
			k = 0 // hot key skew
		}
		r.Keys[i] = k
		if len(r.KeyNulls) != 0 && rng.IntN(6) == 0 {
			r.KeyNulls[i] = 1
		}
		if withVals {
			v := rng.Int64N(2001) - 1000
			if extremeVals && rng.IntN(8) == 0 {
				switch rng.IntN(3) {
				case 0:
					v = math.MinInt64
				case 1:
					v = math.MaxInt64
				default:
					v = math.MinInt64 + int64(rng.IntN(5))
				}
			}
			r.Vals[i] = v
			if len(r.ValNulls) != 0 && rng.IntN(5) == 0 {
				r.ValNulls[i] = 1
			}
		}
	}
	return r
}

func fseMaterializeStar(a, b, c *FSERelation) FSEJoinAggResult {
	var res FSEJoinAggResult
	for ia, ka := range a.Keys {
		if len(a.KeyNulls) != 0 && a.KeyNulls[ia] != 0 {
			continue
		}
		for ib, kb := range b.Keys {
			if len(b.KeyNulls) != 0 && b.KeyNulls[ib] != 0 || kb != ka {
				continue
			}
			bv := b.Vals[ib]
			bHas := len(b.ValNulls) == 0 || b.ValNulls[ib] == 0
			for ic, kc := range c.Keys {
				if len(c.KeyNulls) != 0 && c.KeyNulls[ic] != 0 || kc != ka {
					continue
				}
				cv := c.Vals[ic]
				cHas := len(c.ValNulls) == 0 || c.ValNulls[ic] == 0
				res.RowCount = res.RowCount.AddI64(1)
				res.AggB.addRow(bv, bHas)
				res.AggC.addRow(cv, cHas)
				if bHas && cHas {
					res.BilinearCount = res.BilinearCount.AddI64(1)
					res.BilinearSum = res.BilinearSum.Add(FSEMulI64I64To256(bv, cv))
					res.Cofactor.N = res.Cofactor.N.AddI64(1)
					res.Cofactor.SX = res.Cofactor.SX.AddI64(bv)
					res.Cofactor.SY = res.Cofactor.SY.AddI64(cv)
					res.Cofactor.SXX = res.Cofactor.SXX.Add(FSEMulI64I64To256(bv, bv))
					res.Cofactor.SXY = res.Cofactor.SXY.Add(FSEMulI64I64To256(bv, cv))
					res.Cofactor.SYY = res.Cofactor.SYY.Add(FSEMulI64I64To256(cv, cv))
				}
			}
		}
	}
	return res
}

func fseMaterializeChain(b *FSERelation, a *FSEChainBridge, c *FSERelation) FSEJoinAggResult {
	var res FSEJoinAggResult
	for ia := range a.LeftKeys {
		if len(a.LeftKeyNulls) != 0 && a.LeftKeyNulls[ia] != 0 {
			continue
		}
		if len(a.RightKeyNulls) != 0 && a.RightKeyNulls[ia] != 0 {
			continue
		}
		lk := a.LeftKeys[ia]
		rk := a.RightKeys[ia]
		for ib, kb := range b.Keys {
			if len(b.KeyNulls) != 0 && b.KeyNulls[ib] != 0 || kb != lk {
				continue
			}
			bv := b.Vals[ib]
			bHas := len(b.ValNulls) == 0 || b.ValNulls[ib] == 0
			for ic, kc := range c.Keys {
				if len(c.KeyNulls) != 0 && c.KeyNulls[ic] != 0 || kc != rk {
					continue
				}
				cv := c.Vals[ic]
				cHas := len(c.ValNulls) == 0 || c.ValNulls[ic] == 0
				res.RowCount = res.RowCount.AddI64(1)
				res.AggB.addRow(bv, bHas)
				res.AggC.addRow(cv, cHas)
				if bHas && cHas {
					res.BilinearCount = res.BilinearCount.AddI64(1)
					res.BilinearSum = res.BilinearSum.Add(FSEMulI64I64To256(bv, cv))
					res.Cofactor.N = res.Cofactor.N.AddI64(1)
					res.Cofactor.SX = res.Cofactor.SX.AddI64(bv)
					res.Cofactor.SY = res.Cofactor.SY.AddI64(cv)
					res.Cofactor.SXX = res.Cofactor.SXX.Add(FSEMulI64I64To256(bv, bv))
					res.Cofactor.SXY = res.Cofactor.SXY.Add(FSEMulI64I64To256(bv, cv))
					res.Cofactor.SYY = res.Cofactor.SYY.Add(FSEMulI64I64To256(cv, cv))
				}
			}
		}
	}
	return res
}

func TestFSE1RandomizedParity1500(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 1337))
	var scratch FSEScratch

	// 500 random star joins (scalar + grouped).
	for trial := range 500 {
		kd := 1 + rng.IntN(6)
		extreme := trial%5 == 0
		a := fseGenRelation(rng, 14, kd, false, false)
		b := fseGenRelation(rng, 14, kd, true, extreme)
		c := fseGenRelation(rng, 14, kd, true, extreme)
		if trial%17 == 0 {
			// Disjoint keys check.
			for i := range c.Keys {
				c.Keys[i] += 1000
			}
		}
		got, err := FSEStarJoinAgg(&a, &b, &c, &scratch)
		if err != nil {
			t.Fatalf("star trial %d: %v", trial, err)
		}
		want := fseMaterializeStar(&a, &b, &c)
		if got != want {
			t.Fatalf("star trial %d mismatch:\n got %+v\nwant %+v", trial, got, want)
		}

		// Grouped by custom group key on A.
		aGrp := make([]int64, len(a.Keys))
		aGrpNull := make([]uint8, len(a.Keys))
		for i := range aGrp {
			aGrp[i] = int64(rng.IntN(4) - 1)
			if rng.IntN(6) == 0 {
				aGrpNull[i] = 1
			}
		}
		gotGrp, err := FSEStarJoinAggGrouped(&a, &b, &c, aGrp, aGrpNull, &scratch)
		if err != nil {
			t.Fatalf("star grouped trial %d: %v", trial, err)
		}
		type gk struct {
			k      int64
			isNull bool
		}
		wantMap := map[gk]FSEJoinAggResult{}
		for ia, ka := range a.Keys {
			if len(a.KeyNulls) != 0 && a.KeyNulls[ia] != 0 {
				continue
			}
			singleA := FSERelation{Keys: []int64{ka}}
			part := fseMaterializeStar(&singleA, &b, &c)
			if part.RowCount.IsZero() {
				continue
			}
			g := gk{k: aGrp[ia], isNull: aGrpNull[ia] != 0}
			if g.isNull {
				g.k = 0
			}
			cur := wantMap[g]
			cur.RowCount = cur.RowCount.Add(part.RowCount)
			cur.AggB.addScaled(part.AggB, 1)
			cur.AggC.addScaled(part.AggC, 1)
			cur.BilinearCount = cur.BilinearCount.Add(part.BilinearCount)
			cur.BilinearSum = cur.BilinearSum.Add(part.BilinearSum)
			cur.Cofactor = cur.Cofactor.Add(part.Cofactor)
			wantMap[g] = cur
		}
		if len(gotGrp) != len(wantMap) {
			t.Fatalf("star grouped trial %d len = %d want %d", trial, len(gotGrp), len(wantMap))
		}
		for _, e := range gotGrp {
			g := gk{k: e.GroupKey, isNull: e.IsNull}
			if w, ok := wantMap[g]; !ok || e.Result != w {
				t.Fatalf("star grouped trial %d group %+v:\n got %+v\nwant %+v", trial, g, e.Result, w)
			}
		}
	}

	// 500 random chain joins (scalar + grouped).
	for trial := range 500 {
		kd := 1 + rng.IntN(6)
		extreme := trial%5 == 0
		b := fseGenRelation(rng, 14, kd, true, extreme)
		c := fseGenRelation(rng, 14, kd, true, extreme)
		na := rng.IntN(15)
		a := FSEChainBridge{
			LeftKeys:  make([]int64, na),
			RightKeys: make([]int64, na),
			Groups:    make([]int64, na),
		}
		if rng.IntN(2) == 0 {
			a.LeftKeyNulls = make([]uint8, na)
		}
		if rng.IntN(2) == 0 {
			a.RightKeyNulls = make([]uint8, na)
		}
		if rng.IntN(2) == 0 {
			a.GroupNulls = make([]uint8, na)
		}
		for i := range na {
			a.LeftKeys[i] = int64(rng.IntN(kd) - kd/2)
			a.RightKeys[i] = int64(rng.IntN(kd) - kd/2)
			a.Groups[i] = int64(rng.IntN(4))
			if len(a.LeftKeyNulls) != 0 && rng.IntN(6) == 0 {
				a.LeftKeyNulls[i] = 1
			}
			if len(a.RightKeyNulls) != 0 && rng.IntN(6) == 0 {
				a.RightKeyNulls[i] = 1
			}
			if len(a.GroupNulls) != 0 && rng.IntN(6) == 0 {
				a.GroupNulls[i] = 1
			}
		}
		got, err := FSEChainJoinAgg(&b, &a, &c, &scratch)
		if err != nil {
			t.Fatalf("chain trial %d: %v", trial, err)
		}
		want := fseMaterializeChain(&b, &a, &c)
		if got != want {
			t.Fatalf("chain trial %d mismatch:\n got %+v\nwant %+v", trial, got, want)
		}

		gotGrp, err := FSEChainJoinAggGrouped(&b, &a, &c, &scratch)
		if err != nil {
			t.Fatalf("chain grouped trial %d: %v", trial, err)
		}
		type gk struct {
			k      int64
			isNull bool
		}
		wantMap := map[gk]FSEJoinAggResult{}
		for ia := range a.LeftKeys {
			if len(a.LeftKeyNulls) != 0 && a.LeftKeyNulls[ia] != 0 {
				continue
			}
			if len(a.RightKeyNulls) != 0 && a.RightKeyNulls[ia] != 0 {
				continue
			}
			subA := FSEChainBridge{
				LeftKeys:  []int64{a.LeftKeys[ia]},
				RightKeys: []int64{a.RightKeys[ia]},
			}
			part := fseMaterializeChain(&b, &subA, &c)
			if part.RowCount.IsZero() {
				continue
			}
			g := gk{k: a.Groups[ia], isNull: len(a.GroupNulls) != 0 && a.GroupNulls[ia] != 0}
			if g.isNull {
				g.k = 0
			}
			cur := wantMap[g]
			cur.RowCount = cur.RowCount.Add(part.RowCount)
			cur.AggB.addScaled(part.AggB, 1)
			cur.AggC.addScaled(part.AggC, 1)
			cur.BilinearCount = cur.BilinearCount.Add(part.BilinearCount)
			cur.BilinearSum = cur.BilinearSum.Add(part.BilinearSum)
			cur.Cofactor = cur.Cofactor.Add(part.Cofactor)
			wantMap[g] = cur
		}
		if len(gotGrp) != len(wantMap) {
			t.Fatalf("chain grouped trial %d len = %d want %d", trial, len(gotGrp), len(wantMap))
		}
		for _, e := range gotGrp {
			g := gk{k: e.GroupKey, isNull: e.IsNull}
			if w, ok := wantMap[g]; !ok || e.Result != w {
				t.Fatalf("chain grouped trial %d group %+v:\n got %+v\nwant %+v", trial, g, e.Result, w)
			}
		}
	}

	// 500 random m-way chain joins (m in 2..6).
	for trial := range 500 {
		m := 2 + rng.IntN(5) // 2..6 tables
		kd := 1 + rng.IntN(4)
		r0 := fseGenRelation(rng, 6, kd, true, trial%7 == 0)
		rLast := fseGenRelation(rng, 6, kd, false, false)
		bridges := make([]FSEChainBridge, m-2)
		for bi := range bridges {
			nb := rng.IntN(7)
			br := FSEChainBridge{
				LeftKeys:  make([]int64, nb),
				RightKeys: make([]int64, nb),
			}
			if rng.IntN(2) == 0 {
				br.LeftKeyNulls = make([]uint8, nb)
			}
			if rng.IntN(2) == 0 {
				br.RightKeyNulls = make([]uint8, nb)
			}
			for i := range nb {
				br.LeftKeys[i] = int64(rng.IntN(kd))
				br.RightKeys[i] = int64(rng.IntN(kd))
				if len(br.LeftKeyNulls) != 0 && rng.IntN(6) == 0 {
					br.LeftKeyNulls[i] = 1
				}
				if len(br.RightKeyNulls) != 0 && rng.IntN(6) == 0 {
					br.RightKeyNulls[i] = 1
				}
			}
			bridges[bi] = br
		}
		// Match key domain for r0/rLast.
		for i := range r0.Keys {
			r0.Keys[i] = int64(rng.IntN(kd))
		}
		for i := range rLast.Keys {
			rLast.Keys[i] = int64(rng.IntN(kd))
		}

		got, err := FSEMWayChainAgg(&r0, bridges, &rLast, &scratch)
		if err != nil {
			t.Fatalf("mway trial %d (m=%d): %v", trial, m, err)
		}

		// Brute-force recursive oracle.
		var want FSEMWayChainResult
		var dfs func(depth int, key int64, r0Val int64, r0HasVal bool)
		dfs = func(depth int, key int64, r0Val int64, r0HasVal bool) {
			if depth == len(bridges) {
				for i, lk := range rLast.Keys {
					if len(rLast.KeyNulls) != 0 && rLast.KeyNulls[i] != 0 || lk != key {
						continue
					}
					want.RowCount = want.RowCount.AddI64(1)
					if r0HasVal {
						want.Count = want.Count.AddI64(1)
						want.Sum = want.Sum.AddI64(r0Val)
						if !want.HasValue {
							want.Min = r0Val
							want.Max = r0Val
							want.HasValue = true
						} else {
							if r0Val < want.Min {
								want.Min = r0Val
							}
							if r0Val > want.Max {
								want.Max = r0Val
							}
						}
					}
				}
				return
			}
			br := &bridges[depth]
			for i := range br.LeftKeys {
				if (len(br.LeftKeyNulls) != 0 && br.LeftKeyNulls[i] != 0) ||
					(len(br.RightKeyNulls) != 0 && br.RightKeyNulls[i] != 0) ||
					br.LeftKeys[i] != key {
					continue
				}
				dfs(depth+1, br.RightKeys[i], r0Val, r0HasVal)
			}
		}
		for i, k := range r0.Keys {
			if len(r0.KeyNulls) != 0 && r0.KeyNulls[i] != 0 {
				continue
			}
			hasVal := len(r0.ValNulls) == 0 || r0.ValNulls[i] == 0
			dfs(0, k, r0.Vals[i], hasVal)
		}
		if got != want {
			t.Fatalf("mway trial %d (m=%d) mismatch:\n got %+v\nwant %+v", trial, m, got, want)
		}
	}
}

func TestFSE1RegressionCancellation(t *testing.T) {
	// Huge shifted x values destroy naive float64 sum-of-squares, whereas
	// exact 256-bit cofactor arithmetic retains full precision.
	const base = int64(1_000_000_000)
	const n = 50
	a := FSERelation{Keys: make([]int64, n)}
	b := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	c := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	for i := range n {
		k := int64(i)
		a.Keys[i] = k
		b.Keys[i] = k
		c.Keys[i] = k
		x := base + int64(i)
		b.Vals[i] = x
		c.Vals[i] = 3*x - 7
	}
	var scratch FSEScratch
	res, err := FSEStarJoinAgg(&a, &b, &c, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	reg, ok := res.Cofactor.LinearRegression()
	if !ok || !reg.HasSlope || !reg.HasCorr {
		t.Fatal("expected valid regression")
	}
	if math.Abs(reg.Slope-3.0) > 1e-12 {
		t.Fatalf("slope = %.15f, want 3.0", reg.Slope)
	}
	if math.Abs(reg.Intercept-(-7.0)) > 1e-3 {
		t.Fatalf("intercept = %.6f, want -7.0", reg.Intercept)
	}
	if math.Abs(reg.PearsonR-1.0) > 1e-12 {
		t.Fatalf("pearsonR = %.15f, want 1.0", reg.PearsonR)
	}
}

func TestFSE1ZeroAllocsWarm(t *testing.T) {
	const n = 256
	a := FSERelation{Keys: make([]int64, n)}
	b := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	c := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	aGrp := make([]int64, n)
	bridge := FSEChainBridge{
		LeftKeys:  make([]int64, n),
		RightKeys: make([]int64, n),
		Groups:    make([]int64, n),
	}
	for i := range n {
		a.Keys[i] = int64(i % 16)
		aGrp[i] = int64(i % 8)
		b.Keys[i] = int64(i % 16)
		b.Vals[i] = int64(i*3 - 100)
		c.Keys[i] = int64(i % 16)
		c.Vals[i] = int64(i*7 + 50)
		bridge.LeftKeys[i] = int64(i % 16)
		bridge.RightKeys[i] = int64((i + 3) % 16)
		bridge.Groups[i] = int64(i % 8)
	}
	bridges := []FSEChainBridge{bridge, bridge}
	var scratch FSEScratch

	// Warm all scratch buffers.
	if _, err := FSEStarJoinAgg(&a, &b, &c, &scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := FSEStarJoinAggGrouped(&a, &b, &c, aGrp, nil, &scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := FSEChainJoinAgg(&b, &bridge, &c, &scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := FSEChainJoinAggGrouped(&b, &bridge, &c, &scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := FSEMWayChainAgg(&b, bridges, &c, &scratch); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		fn   func()
	}{
		{"star_scalar", func() {
			if _, err := FSEStarJoinAgg(&a, &b, &c, &scratch); err != nil {
				t.Fatal(err)
			}
		}},
		{"star_grouped", func() {
			if _, err := FSEStarJoinAggGrouped(&a, &b, &c, aGrp, nil, &scratch); err != nil {
				t.Fatal(err)
			}
		}},
		{"chain_scalar", func() {
			if _, err := FSEChainJoinAgg(&b, &bridge, &c, &scratch); err != nil {
				t.Fatal(err)
			}
		}},
		{"chain_grouped", func() {
			if _, err := FSEChainJoinAggGrouped(&b, &bridge, &c, &scratch); err != nil {
				t.Fatal(err)
			}
		}},
		{"mway_4table_chain", func() {
			if _, err := FSEMWayChainAgg(&b, bridges, &c, &scratch); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range checks {
		if allocs := alloctest.PerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
}

var fseBenchSink FSEJoinAggResult
var fseBenchMWaySink FSEMWayChainResult

// BenchmarkFSE1 compares FSE1 linear-time factorized semi-ring execution
// against materialized nested-loop join execution on many-to-many star/chain
// joins.
func BenchmarkFSE1(b *testing.B) {
	// 500 rows per table across 5 keys -> 5 * 100^3 = 5,000,000 joined rows!
	const n = 500
	const keys = 5
	a := FSERelation{Keys: make([]int64, n)}
	bRel := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	cRel := FSERelation{Keys: make([]int64, n), Vals: make([]int64, n)}
	bridge := FSEChainBridge{
		LeftKeys:  make([]int64, n),
		RightKeys: make([]int64, n),
	}
	for i := range n {
		k := int64(i % keys)
		a.Keys[i] = k
		bRel.Keys[i] = k
		bRel.Vals[i] = int64(i*3 - 250)
		cRel.Keys[i] = k
		cRel.Vals[i] = int64(i*5 + 100)
		bridge.LeftKeys[i] = k
		bridge.RightKeys[i] = int64((i + 1) % keys)
	}
	const joinedRows = 5_000_000.0
	var scratch FSEScratch

	b.Run("Star_5M_FSE1", func(b *testing.B) {
		if _, err := FSEStarJoinAgg(&a, &bRel, &cRel, &scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := FSEStarJoinAgg(&a, &bRel, &cRel, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			fseBenchSink = res
		}
		b.ReportMetric(joinedRows*float64(b.N)/b.Elapsed().Seconds(), "joined_rows/s")
	})

	b.Run("Star_5M_Materialized", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fseBenchSink = fseMaterializeStar(&a, &bRel, &cRel)
		}
		b.ReportMetric(joinedRows*float64(b.N)/b.Elapsed().Seconds(), "joined_rows/s")
	})

	b.Run("Chain_5M_FSE1", func(b *testing.B) {
		if _, err := FSEChainJoinAgg(&bRel, &bridge, &cRel, &scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := FSEChainJoinAgg(&bRel, &bridge, &cRel, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			fseBenchSink = res
		}
		b.ReportMetric(joinedRows*float64(b.N)/b.Elapsed().Seconds(), "joined_rows/s")
	})

	b.Run("Chain_5M_Materialized", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fseBenchSink = fseMaterializeChain(&bRel, &bridge, &cRel)
		}
		b.ReportMetric(joinedRows*float64(b.N)/b.Elapsed().Seconds(), "joined_rows/s")
	})

	// 4-way chain join: 500 rows/table, 5 keys -> 5 * 100^4 = 500,000,000 virtual joined rows!
	bridges := []FSEChainBridge{bridge, bridge}
	b.Run("Chain4Way_500M_FSE1", func(b *testing.B) {
		if _, err := FSEMWayChainAgg(&bRel, bridges, &cRel, &scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := FSEMWayChainAgg(&bRel, bridges, &cRel, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			fseBenchMWaySink = res
		}
		b.ReportMetric(500_000_000.0*float64(b.N)/b.Elapsed().Seconds(), "joined_rows/s")
	})
}
