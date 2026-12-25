package query

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func bruteForceAntiJoin(op AntiJoinOp, lhs, rhs AntiJoinRelation) []uint32 {
	var out []uint32
	scoped := len(lhs.TenantIDs) > 0 || len(rhs.TenantIDs) > 0
	for i := range len(lhs.Keys) {
		lValid := len(lhs.Valid) == 0 || lhs.Valid[i]
		lTidValid := !scoped || len(lhs.TenantValid) == 0 || lhs.TenantValid[i]

		matched := false
		sawNullInPartition := false
		partitionNonEmpty := false

		for j := range len(rhs.Keys) {
			if scoped {
				rTidValid := len(rhs.TenantValid) == 0 || rhs.TenantValid[j]
				if !lTidValid || !rTidValid || lhs.TenantIDs[i] != rhs.TenantIDs[j] {
					continue
				}
			}
			partitionNonEmpty = true
			rValid := len(rhs.Valid) == 0 || rhs.Valid[j]
			if !rValid {
				sawNullInPartition = true
				continue
			}
			if lValid && lhs.Keys[i] == rhs.Keys[j] {
				matched = true
			}
		}

		switch op {
		case AntiJoinNotExists, AntiJoinLeftIsNull:
			if !matched {
				out = append(out, uint32(i))
			}
		case AntiJoinNotIn:
			if !partitionNonEmpty {
				out = append(out, uint32(i))
			} else if !sawNullInPartition && lValid && !matched {
				out = append(out, uint32(i))
			}
		}
	}
	return out
}

func TestAntiJoinParityAndSQL3VL(t *testing.T) {
	ops := []AntiJoinOp{AntiJoinNotExists, AntiJoinNotIn, AntiJoinLeftIsNull}
	var sc AntiJoinScratch
	var got []uint32

	cases := []struct {
		name string
		lhs  AntiJoinRelation
		rhs  AntiJoinRelation
	}{
		{
			name: "empty_lhs",
			lhs:  AntiJoinRelation{},
			rhs:  AntiJoinRelation{Keys: []int64{1, 2, 3}},
		},
		{
			name: "empty_rhs_with_null_probe",
			lhs:  AntiJoinRelation{Keys: []int64{1, 0, 2}, Valid: []bool{true, false, true}},
			rhs:  AntiJoinRelation{},
		},
		{
			name: "dense_bitmap_no_nulls_dups",
			lhs:  AntiJoinRelation{Keys: []int64{0, 1, 2, 3, 4, 5, 1, 6, 100, -5}},
			rhs:  AntiJoinRelation{Keys: []int64{1, 3, 3, 5, 5, 5}},
		},
		{
			name: "dense_bitmap_null_probe",
			lhs:  AntiJoinRelation{Keys: []int64{10, 0, 20, 0, 30}, Valid: []bool{true, false, true, false, true}},
			rhs:  AntiJoinRelation{Keys: []int64{10, 25, 40}},
		},
		{
			name: "rhs_contains_null_3vl",
			lhs:  AntiJoinRelation{Keys: []int64{10, 20, 0}, Valid: []bool{true, true, false}},
			rhs:  AntiJoinRelation{Keys: []int64{10, 0, 30}, Valid: []bool{true, false, true}},
		},
		{
			name: "rhs_all_nulls",
			lhs:  AntiJoinRelation{Keys: []int64{1, 2, 0}, Valid: []bool{true, true, false}},
			rhs:  AntiJoinRelation{Keys: []int64{0, 0}, Valid: []bool{false, false}},
		},
		{
			name: "wide_hash_negative_and_extremes",
			lhs: AntiJoinRelation{
				Keys:  []int64{-9_000_000_000_000, -1, 0, 1, 9_000_000_000_000, 42, 0},
				Valid: []bool{true, true, true, true, true, true, false},
			},
			rhs: AntiJoinRelation{
				Keys:  []int64{-9_000_000_000_000, 9_000_000_000_000, 42, 42},
				Valid: []bool{true, true, true, true},
			},
		},
		{
			name: "tenant_scoped_mixed_nulls",
			lhs: AntiJoinRelation{
				Keys:        []int64{1, 2, 0, 1, 2, 0, 1, 0, 5},
				Valid:       []bool{true, true, false, true, true, false, true, false, true},
				TenantIDs:   []int64{1, 1, 1, 2, 2, 2, 3, 3, 0},
				TenantValid: []bool{true, true, true, true, true, true, true, true, false},
			},
			rhs: AntiJoinRelation{
				Keys:        []int64{1, 0, 1, 2},
				Valid:       []bool{true, false, true, true},
				TenantIDs:   []int64{1, 1, 2, 2},
				TenantValid: []bool{true, true, true, true},
			},
		},
		{
			name: "tenant_scoped_rhs_null_tenant",
			lhs: AntiJoinRelation{
				Keys:      []int64{1, 2, 3},
				TenantIDs: []int64{10, 10, 20},
			},
			rhs: AntiJoinRelation{
				Keys:        []int64{1, 2, 0},
				Valid:       []bool{true, true, false},
				TenantIDs:   []int64{10, 0, 0},
				TenantValid: []bool{true, false, false},
			},
		},
	}

	for _, tc := range cases {
		for _, op := range ops {
			want := bruteForceAntiJoin(op, tc.lhs, tc.rhs)
			var err error
			got, _, err = EvalAntiJoinInto(got[:0], op, tc.lhs, tc.rhs, &sc)
			if err != nil {
				t.Fatalf("%s op=%d: unexpected error: %v", tc.name, op, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s op=%d: got %v, want %v", tc.name, op, got, want)
			}
		}
	}

	// Randomized multi-tenant and wide-key parity sweep.
	rng := rand.New(rand.NewPCG(101, 202))
	for trial := range 200 {
		ln := rng.IntN(64)
		rn := rng.IntN(48)
		scoped := trial%2 == 0
		lKeys := make([]int64, ln)
		lVal := make([]bool, ln)
		rKeys := make([]int64, rn)
		rVal := make([]bool, rn)
		var lTid, rTid []int64
		var lTidV, rTidV []bool
		if scoped {
			lTid = make([]int64, ln)
			lTidV = make([]bool, ln)
			rTid = make([]int64, rn)
			rTidV = make([]bool, rn)
		}
		keyScale := int64(20)
		if trial%3 == 0 {
			keyScale = 1_000_000_000
		}
		for i := range ln {
			lKeys[i] = rng.Int64N(keyScale) - keyScale/2
			lVal[i] = rng.IntN(10) != 0
			if scoped {
				lTid[i] = int64(rng.IntN(4))
				lTidV[i] = rng.IntN(12) != 0
			}
		}
		for i := range rn {
			rKeys[i] = rng.Int64N(keyScale) - keyScale/2
			rVal[i] = rng.IntN(15) != 0
			if scoped {
				rTid[i] = int64(rng.IntN(4))
				rTidV[i] = rng.IntN(12) != 0
			}
		}
		lhs := AntiJoinRelation{Keys: lKeys, Valid: lVal, TenantIDs: lTid, TenantValid: lTidV}
		rhs := AntiJoinRelation{Keys: rKeys, Valid: rVal, TenantIDs: rTid, TenantValid: rTidV}
		for _, op := range ops {
			want := bruteForceAntiJoin(op, lhs, rhs)
			var err error
			got, _, err = EvalAntiJoinInto(got[:0], op, lhs, rhs, &sc)
			if err != nil {
				t.Fatalf("trial=%d op=%d: %v", trial, op, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("trial=%d op=%d scoped=%v: got %v want %v", trial, op, scoped, got, want)
			}
		}
	}
}

func makeEntitiesAndMemberships(rows, tenants, accounts, members int, seed uint64) (EntitiesColumnar, MembershipsColumnar) {
	rng := rand.New(rand.NewPCG(seed, seed^0x5a5a))
	e := EntitiesColumnar{
		TenantID:       make([]int64, rows),
		EntityID:       make([]int64, rows),
		PublicFlag:     make([]bool, rows),
		LastEventAt:    make([]int64, rows),
		LastEventValid: make([]bool, rows),
		CreatedAt:      make([]int64, rows),
		CreatedValid:   make([]bool, rows),
	}
	var pubOrder []uint32
	for r := range rows {
		e.TenantID[r] = int64(1 + rng.IntN(tenants))
		e.EntityID[r] = int64(1000 + r)
		e.PublicFlag[r] = rng.IntN(5) == 0 // 20% public
		if rng.IntN(6) != 0 {
			e.LastEventAt[r] = int64(1_700_000_000 + rng.IntN(5000))
			e.LastEventValid[r] = true
		}
		if rng.IntN(12) != 0 {
			e.CreatedAt[r] = int64(1_700_000_000 + rng.IntN(5000))
			e.CreatedValid[r] = true
		}
		if e.PublicFlag[r] {
			pubOrder = append(pubOrder, uint32(r))
		}
	}
	slices.SortFunc(pubOrder, func(a, b uint32) int {
		aTS, aNull := greatestTS(&e, int(a))
		bTS, bNull := greatestTS(&e, int(b))
		if orUnionBetter(aTS, aNull, e.EntityID[a], bTS, bNull, e.EntityID[b]) {
			return -1
		}
		if orUnionBetter(bTS, bNull, e.EntityID[b], aTS, aNull, e.EntityID[a]) {
			return 1
		}
		return 0
	})
	e.PublicOrder = pubOrder

	m := MembershipsColumnar{
		TenantID:  make([]int64, members),
		AccountID: make([]int64, members),
		EntityID:  make([]int64, members),
	}
	for i := range members {
		r := rng.IntN(rows)
		m.TenantID[i] = e.TenantID[r]
		m.AccountID[i] = int64(1 + rng.IntN(accounts))
		m.EntityID[i] = e.EntityID[r]
		if i%17 == 0 && i > 0 {
			// Inject duplicate membership rows.
			m.TenantID[i] = m.TenantID[i-1]
			m.AccountID[i] = m.AccountID[i-1]
			m.EntityID[i] = m.EntityID[i-1]
		}
	}
	return e, m
}

func bruteForceOrUnionTopK(e EntitiesColumnar, m MembershipsColumnar, req OrUnionTopKRequest) []OrUnionTopKRow {
	if req.Limit <= 0 {
		return nil
	}
	memberSet := make(map[int64]bool)
	for i := range len(m.EntityID) {
		if m.TenantID[i] == req.TenantID && m.AccountID[i] == req.AccountID {
			memberSet[m.EntityID[i]] = true
		}
	}
	var cands []OrUnionTopKRow
	for r := range len(e.EntityID) {
		if e.TenantID[r] != req.TenantID {
			continue
		}
		isMem := memberSet[e.EntityID[r]]
		isPub := e.PublicFlag[r]
		if !isMem && !isPub {
			continue
		}
		ts, isNull := greatestTS(&e, r)
		cands = append(cands, OrUnionTopKRow{
			RowIdx:    uint32(r),
			EntityID:  e.EntityID[r],
			SortTS:    ts,
			SortNull:  isNull,
			ViaMember: isMem,
			ViaPublic: isPub,
		})
	}
	slices.SortFunc(cands, func(a, b OrUnionTopKRow) int {
		if orUnionBetter(a.SortTS, a.SortNull, a.EntityID, b.SortTS, b.SortNull, b.EntityID) {
			return -1
		}
		if orUnionBetter(b.SortTS, b.SortNull, b.EntityID, a.SortTS, a.SortNull, a.EntityID) {
			return 1
		}
		return 0
	})
	if len(cands) > req.Limit {
		cands = cands[:req.Limit]
	}
	return cands
}

func TestOrUnionTopKParityAndEdgeCases(t *testing.T) {
	e, m := makeEntitiesAndMemberships(2048, 4, 16, 4096, 777)

	var scIndexed OrUnionTopKScratch
	if err := scIndexed.BuildEntityIndex(e); err != nil {
		t.Fatal(err)
	}
	if err := scIndexed.BuildMemberIndex(m); err != nil {
		t.Fatal(err)
	}
	var scScan OrUnionTopKScratch
	eNoOrder := e
	eNoOrder.PublicOrder = nil

	var gotIdx, gotScan []OrUnionTopKRow
	for _, tenant := range []int64{1, 2, 3, 4, 99} {
		for _, acct := range []int64{1, 5, 16, 99} {
			for _, limit := range []int{0, 1, 5, 20, 100, 5000} {
				req := OrUnionTopKRequest{TenantID: tenant, AccountID: acct, Limit: limit}
				want := bruteForceOrUnionTopK(e, m, req)

				var err error
				var stIdx, stScan OrUnionTopKStats
				gotIdx, stIdx, err = EvalOrUnionTopKInto(gotIdx[:0], e, m, req, &scIndexed)
				if err != nil {
					t.Fatalf("indexed req=%+v: %v", req, err)
				}
				gotScan, stScan, err = EvalOrUnionTopKInto(gotScan[:0], eNoOrder, m, req, &scScan)
				if err != nil {
					t.Fatalf("scan req=%+v: %v", req, err)
				}
				if limit > 0 && !stIdx.UsedDualBranch {
					t.Fatalf("expected dual branch for indexed req=%+v", req)
				}
				if stScan.UsedDualBranch {
					t.Fatalf("unexpected dual branch for scan req=%+v", req)
				}
				if len(gotIdx) != len(want) || len(gotScan) != len(want) {
					t.Fatalf("req=%+v len mismatch: idx=%d scan=%d want=%d", req, len(gotIdx), len(gotScan), len(want))
				}
				for i := range want {
					if gotIdx[i].EntityID != want[i].EntityID || gotIdx[i].SortTS != want[i].SortTS || gotIdx[i].SortNull != want[i].SortNull {
						t.Fatalf("idx req=%+v row %d: got %+v want %+v", req, i, gotIdx[i], want[i])
					}
					if gotScan[i].EntityID != want[i].EntityID || gotScan[i].SortTS != want[i].SortTS || gotScan[i].SortNull != want[i].SortNull {
						t.Fatalf("scan req=%+v row %d: got %+v want %+v", req, i, gotScan[i], want[i])
					}
				}
			}
		}
	}

	// Explicit tie + both-NULL GREATEST check.
	tieE := EntitiesColumnar{
		TenantID:       []int64{1, 1, 1, 1},
		EntityID:       []int64{10, 20, 30, 40},
		PublicFlag:     []bool{true, true, true, false},
		LastEventAt:    []int64{0, 100, 100, 0},
		LastEventValid: []bool{false, true, true, false},
		CreatedAt:      []int64{0, 50, 100, 0},
		CreatedValid:   []bool{false, true, true, false},
		PublicOrder:    []uint32{2, 1, 0},
	}
	tieM := MembershipsColumnar{
		TenantID:  []int64{1, 1},
		AccountID: []int64{7, 7},
		EntityID:  []int64{40, 20}, // 20 is BOTH member and public -> must appear once!
	}
	var tieSc OrUnionTopKScratch
	if err := tieSc.BuildEntityIndex(tieE); err != nil {
		t.Fatal(err)
	}
	tieGot, st, err := EvalOrUnionTopKInto(nil, tieE, tieM, OrUnionTopKRequest{TenantID: 1, AccountID: 7, Limit: 10}, &tieSc)
	if err != nil {
		t.Fatal(err)
	}
	wantIDs := []int64{30, 20, 40, 10} // (100,30), (100,20), (NULL,40), (NULL,10)
	if len(tieGot) != len(wantIDs) {
		t.Fatalf("tie len=%d want=%d (%+v)", len(tieGot), len(wantIDs), tieGot)
	}
	for i, wid := range wantIDs {
		if tieGot[i].EntityID != wid {
			t.Fatalf("tie[%d]: got %d want %d", i, tieGot[i].EntityID, wid)
		}
	}
	if st.DedupSkipped != 1 {
		t.Fatalf("expected 1 dedup skip for entity 20, got %d", st.DedupSkipped)
	}
}

func TestAntiJoinAndOrUnionTopKZeroAllocsWarm(t *testing.T) {
	// 1) Anti-join dense bitmap + wide hash + tenant-scoped 0.00 allocs/run.
	const n = 16_384
	rng := rand.New(rand.NewPCG(33, 44))
	denseL := AntiJoinRelation{Keys: make([]int64, n)}
	denseR := AntiJoinRelation{Keys: make([]int64, 2048)}
	wideL := AntiJoinRelation{Keys: make([]int64, n)}
	wideR := AntiJoinRelation{Keys: make([]int64, 2048)}
	scopedL := AntiJoinRelation{Keys: make([]int64, n), TenantIDs: make([]int64, n)}
	scopedR := AntiJoinRelation{Keys: make([]int64, 2048), TenantIDs: make([]int64, 2048)}
	for i := range n {
		denseL.Keys[i] = int64(rng.IntN(50_000))
		wideL.Keys[i] = rng.Int64()
		scopedL.Keys[i] = rng.Int64()
		scopedL.TenantIDs[i] = int64(1 + i%8)
	}
	for i := range 2048 {
		denseR.Keys[i] = int64(rng.IntN(50_000))
		wideR.Keys[i] = rng.Int64()
		scopedR.Keys[i] = scopedL.Keys[i*4]
		scopedR.TenantIDs[i] = scopedL.TenantIDs[i*4]
	}

	var ajSc AntiJoinScratch
	dst := make([]uint32, 0, n)
	checkAJ := func(name string, op AntiJoinOp, l, r AntiJoinRelation) {
		t.Helper()
		var err error
		dst, _, err = EvalAntiJoinInto(dst[:0], op, l, r, &ajSc)
		if err != nil {
			t.Fatal(err)
		}
		if a := alloctest.PerRun(50, func() {
			dst, _, err = EvalAntiJoinInto(dst[:0], op, l, r, &ajSc)
			if err != nil {
				panic(err)
			}
		}); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", name, a)
		}
	}
	checkAJ("AntiJoin_Bitmap_NotExists", AntiJoinNotExists, denseL, denseR)
	checkAJ("AntiJoin_Bitmap_NotIn", AntiJoinNotIn, denseL, denseR)
	checkAJ("AntiJoin_Hash_LeftIsNull", AntiJoinLeftIsNull, wideL, wideR)
	checkAJ("AntiJoin_Scoped_NotIn", AntiJoinNotIn, scopedL, scopedR)

	// 2) OR-UNION Top-K dual-branch + scan 0.00 allocs/run.
	e, m := makeEntitiesAndMemberships(16_384, 8, 64, 32_768, 999)
	req := OrUnionTopKRequest{TenantID: 1, AccountID: 3, Limit: 20}
	var scIdx, scScan OrUnionTopKScratch
	if err := scIdx.BuildEntityIndex(e); err != nil {
		t.Fatal(err)
	}
	if err := scIdx.BuildMemberIndex(m); err != nil {
		t.Fatal(err)
	}
	eNoOrder := e
	eNoOrder.PublicOrder = nil
	out := make([]OrUnionTopKRow, 0, 20)

	var err error
	out, _, err = EvalOrUnionTopKInto(out[:0], e, m, req, &scIdx)
	if err != nil {
		t.Fatal(err)
	}
	if a := alloctest.PerRun(50, func() {
		out, _, err = EvalOrUnionTopKInto(out[:0], e, m, req, &scIdx)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("OrUnionTopK_DualBranch: got %.2f allocs/run, want 0", a)
	}

	out, _, err = EvalOrUnionTopKInto(out[:0], eNoOrder, m, req, &scScan)
	if err != nil {
		t.Fatal(err)
	}
	if a := alloctest.PerRun(50, func() {
		out, _, err = EvalOrUnionTopKInto(out[:0], eNoOrder, m, req, &scScan)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("OrUnionTopK_ScanCutoff: got %.2f allocs/run, want 0", a)
	}
}

func BenchmarkAntiJoinAndOrUnionTopK(b *testing.B) {
	const lhsN = 100_000
	const rhsN = 10_000
	rng := rand.New(rand.NewPCG(1234, 5678))
	denseL := AntiJoinRelation{Keys: make([]int64, lhsN)}
	denseR := AntiJoinRelation{Keys: make([]int64, rhsN)}
	wideL := AntiJoinRelation{Keys: make([]int64, lhsN)}
	wideR := AntiJoinRelation{Keys: make([]int64, rhsN)}
	for i := range lhsN {
		denseL.Keys[i] = int64(rng.IntN(200_000))
		wideL.Keys[i] = rng.Int64()
	}
	for i := range rhsN {
		denseR.Keys[i] = int64(rng.IntN(200_000))
		wideR.Keys[i] = wideL.Keys[i*5]
	}

	var ajSc AntiJoinScratch
	dst := make([]uint32, 0, lhsN)
	dst, _, _ = EvalAntiJoinInto(dst[:0], AntiJoinNotExists, denseL, denseR, &ajSc)

	b.Run("AntiJoin_Bitmap_100k_10k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _, _ = EvalAntiJoinInto(dst[:0], AntiJoinNotExists, denseL, denseR, &ajSc)
		}
	})
	dst, _, _ = EvalAntiJoinInto(dst[:0], AntiJoinNotIn, wideL, wideR, &ajSc)
	b.Run("AntiJoin_Hash_100k_10k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _, _ = EvalAntiJoinInto(dst[:0], AntiJoinNotIn, wideL, wideR, &ajSc)
		}
	})
	b.Run("AntiJoin_BruteForce_4k_512", func(b *testing.B) {
		sl := AntiJoinRelation{Keys: wideL.Keys[:4096]}
		sr := AntiJoinRelation{Keys: wideR.Keys[:512]}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = bruteForceAntiJoin(AntiJoinNotIn, sl, sr)
		}
	})

	e, m := makeEntitiesAndMemberships(100_000, 16, 128, 200_000, 4242)
	req := OrUnionTopKRequest{TenantID: 1, AccountID: 7, Limit: 20}
	var scIdx, scScan OrUnionTopKScratch
	if err := scIdx.BuildEntityIndex(e); err != nil {
		b.Fatal(err)
	}
	if err := scIdx.BuildMemberIndex(m); err != nil {
		b.Fatal(err)
	}
	eNoOrder := e
	eNoOrder.PublicOrder = nil
	out := make([]OrUnionTopKRow, 0, 20)
	var stIdx OrUnionTopKStats
	out, stIdx, _ = EvalOrUnionTopKInto(out[:0], e, m, req, &scIdx)
	b.Logf("OrUnionTopK 100k entities / 200k memberships: dualBranch out=%d memScan=%d pubScan=%d scored=%d dedup=%d earlyExits=%d",
		len(out), stIdx.MembersScanned, stIdx.PublicScanned, stIdx.EntitiesScored, stIdx.DedupSkipped, stIdx.EarlyExits)

	b.Run("OrUnionTopK_DualBranch_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, _, _ = EvalOrUnionTopKInto(out[:0], e, m, req, &scIdx)
		}
	})
	out, _, _ = EvalOrUnionTopKInto(out[:0], eNoOrder, m, req, &scScan)
	b.Run("OrUnionTopK_ScanCutoff_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, _, _ = EvalOrUnionTopKInto(out[:0], eNoOrder, m, req, &scScan)
		}
	})
	b.Run("OrUnionTopK_BruteForce_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = bruteForceOrUnionTopK(e, m, req)
		}
	})
}
