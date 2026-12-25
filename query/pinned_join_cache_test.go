package query

import (
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestPinnedDimStructsPointerFree(t *testing.T) {
	if got := unsafe.Sizeof(pinnedDimKeyMeta{}); got != 24 {
		t.Fatalf("sizeof(pinnedDimKeyMeta) = %d, want 24", got)
	}
	if typeHasPointer(reflect.TypeOf(pinnedDimKeyMeta{})) {
		t.Fatal("pinnedDimKeyMeta contains a Go pointer")
	}
	if typeHasPointer(reflect.TypeOf(joinBloomBlock{})) {
		t.Fatal("joinBloomBlock contains a Go pointer")
	}
	// Verify every backing slice element type of PinnedDimTable is 100% noscan.
	elemTypes := []struct {
		name string
		typ  reflect.Type
	}{
		{"buckets", reflect.TypeOf(int32(0))},
		{"next", reflect.TypeOf(int32(0))},
		{"rows", reflect.TypeOf(uint64(0))},
		{"intKeys", reflect.TypeOf(int64(0))},
		{"keyMeta", reflect.TypeOf(pinnedDimKeyMeta{})},
		{"keyBytes", reflect.TypeOf(byte(0))},
		{"bloom.blocks", reflect.TypeOf(joinBloomBlock{})},
	}
	for _, tc := range elemTypes {
		if typeHasPointer(tc.typ) {
			t.Fatalf("PinnedDimTable.%s element type %s contains a Go pointer", tc.name, tc.typ)
		}
	}
}

func TestPinnedDimJoinCacheLifecycleAndInvalidation(t *testing.T) {
	cache := NewPinnedDimJoinCache(4)
	keys := make([]int64, 512)
	rows := make([]uint64, 512)
	for i := range keys {
		keys[i] = int64(i * 3)
		rows[i] = uint64(i + 1000)
	}

	k1g1 := PinnedDimCacheKey{TableID: 1, VisibleGen: 1, KeyColMask: 0x1}
	k1g2 := PinnedDimCacheKey{TableID: 1, VisibleGen: 2, KeyColMask: 0x1}
	k1m2 := PinnedDimCacheKey{TableID: 1, VisibleGen: 2, KeyColMask: 0x3}
	k2g1 := PinnedDimCacheKey{TableID: 2, VisibleGen: 1, KeyColMask: 0x1}

	if got := cache.Lookup(k1g1); got != nil {
		t.Fatal("expected miss on empty cache")
	}
	tbl1, hit, err := cache.GetOrBuildInt64(k1g1, keys, rows)
	if err != nil {
		t.Fatal(err)
	}
	if hit {
		t.Fatal("expected cold build on first call")
	}
	if !tbl1.BloomActive() || tbl1.BloomInserted() != uint64(len(keys)) {
		t.Fatalf("expected active Bloom with %d keys, got active=%v inserted=%d",
			len(keys), tbl1.BloomActive(), tbl1.BloomInserted())
	}

	tbl1Hit, hit, err := cache.GetOrBuildInt64(k1g1, keys, rows)
	if err != nil {
		t.Fatal(err)
	}
	if !hit || tbl1Hit != tbl1 {
		t.Fatal("expected cache hit returning exact same immutable table pointer")
	}
	if cache.BuildCount() != 1 {
		t.Fatalf("BuildCount = %d, want 1", cache.BuildCount())
	}

	// Publish additional generations and column masks.
	_, hit, err = cache.GetOrBuildInt64(k1g2, keys, rows)
	if err != nil || hit {
		t.Fatalf("expected cold build for k1g2, hit=%v err=%v", hit, err)
	}
	_, hit, err = cache.GetOrBuildInt64(k1m2, keys, rows)
	if err != nil || hit {
		t.Fatalf("expected cold build for k1m2, hit=%v err=%v", hit, err)
	}
	tbl2, hit, err := cache.GetOrBuildInt64(k2g1, keys, rows)
	if err != nil || hit {
		t.Fatalf("expected cold build for k2g1, hit=%v err=%v", hit, err)
	}
	if cache.Len() != 4 {
		t.Fatalf("Len = %d, want 4", cache.Len())
	}

	// Invalidate stale generations of table 1 (< 2): k1g1 gone, k1g2/k1m2/k2g1 remain.
	if rem := cache.InvalidateTableBefore(1, 2); rem != 1 {
		t.Fatalf("InvalidateTableBefore removed %d, want 1", rem)
	}
	if cache.Lookup(k1g1) != nil {
		t.Fatal("expected k1g1 invalidated")
	}
	if cache.Lookup(k1g2) == nil || cache.Lookup(k1m2) == nil || cache.Lookup(k2g1) != tbl2 {
		t.Fatal("expected k1g2, k1m2, k2g1 to remain valid")
	}
	// Previously obtained immutable pointer remains completely readable.
	if row, ok := tbl1.ProbeInt64(keys[17]); !ok || row != rows[17] {
		t.Fatalf("held immutable tbl1 probe = (%d,%v), want (%d,true)", row, ok, rows[17])
	}

	// Invalidate all entries of table 1 atomically.
	if rem := cache.InvalidateTable(1); rem != 2 {
		t.Fatalf("InvalidateTable(1) removed %d, want 2", rem)
	}
	if cache.Lookup(k1g2) != nil || cache.Lookup(k1m2) != nil {
		t.Fatal("expected all table 1 entries invalidated")
	}
	if cache.Lookup(k2g1) != tbl2 {
		t.Fatal("expected table 2 untouched")
	}

	// Eviction bound test (maxEntries = 4).
	for i := range 6 {
		k := PinnedDimCacheKey{TableID: uint64(10 + i), VisibleGen: 1, KeyColMask: 1}
		if _, _, err := cache.GetOrBuildInt64(k, keys[:8], rows[:8]); err != nil {
			t.Fatal(err)
		}
	}
	if cache.Len() != 4 {
		t.Fatalf("Len after eviction = %d, want 4", cache.Len())
	}
	if cache.EvictionCount() < 3 {
		t.Fatalf("EvictionCount = %d, want >= 3", cache.EvictionCount())
	}
	if rem := cache.InvalidateAll(); rem != 4 {
		t.Fatalf("InvalidateAll removed %d, want 4", rem)
	}
	if cache.Len() != 0 {
		t.Fatalf("Len after InvalidateAll = %d, want 0", cache.Len())
	}
}

func TestPinnedDimTableParityAndExactNumbers(t *testing.T) {
	// 1. Int64 fast path with duplicates + Bloom enabled (>= 256 entries).
	const n = 2048
	keys := make([]int64, n)
	rows := make([]uint64, n)
	want := make(map[int64][]uint64, n)
	for i := range n {
		k := int64(i % 512) // 4 rows per key
		keys[i] = k
		rows[i] = uint64(i)
		want[k] = append(want[k], uint64(i))
	}
	tbl, err := BuildPinnedDimTableFromInt64(
		PinnedDimCacheKey{TableID: 7, VisibleGen: 3, KeyColMask: 1},
		keys, rows, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !tbl.AllInt64() || !tbl.BloomActive() {
		t.Fatalf("expected allInt64=true bloom=true, got %v %v", tbl.AllInt64(), tbl.BloomActive())
	}

	var gotRows []uint64
	for k, exp := range want {
		if !tbl.HasInt64(k) {
			t.Fatalf("HasInt64(%d) = false, want true", k)
		}
		first, ok := tbl.ProbeInt64(k)
		if !ok || first != exp[0] {
			t.Fatalf("ProbeInt64(%d) = (%d,%v), want (%d,true)", k, first, ok, exp[0])
		}
		gotRows = tbl.AppendMatchesInt64(gotRows[:0], k)
		if !slices.Equal(gotRows, exp) {
			t.Fatalf("AppendMatchesInt64(%d) = %v, want %v (ascending order)", k, gotRows, exp)
		}
	}

	// Verify SIMD batch Bloom probe parity + low false-positive rate.
	probeKeys := make([]int64, 4096)
	wantMatched := 0
	for i := range probeKeys {
		if i%4 == 0 {
			probeKeys[i] = int64(i % 512)
			wantMatched++
		} else {
			probeKeys[i] = int64(100_000 + i)
		}
	}
	var sc PinnedDimProbeScratch
	matched := tbl.ProbeInt64Batch(probeKeys, &sc)
	if matched != wantMatched {
		t.Fatalf("ProbeInt64Batch matched=%d, want %d", matched, wantMatched)
	}
	for i, k := range probeKeys {
		exp, ok := want[k]
		if sc.outFound[i] != ok {
			t.Fatalf("probe[%d] key=%d outFound=%v, want %v", i, k, sc.outFound[i], ok)
		}
		if ok && sc.outRows[i] != exp[0] {
			t.Fatalf("probe[%d] key=%d outRow=%d, want %d", i, k, sc.outRows[i], exp[0])
		}
	}

	// 2. General typed scalars: NULL, bool, string, canonical exact numbers (1 == 1.0 == 10e-1, 0 == -0, 1.25 == 1.2500).
	dimScalars := []scalar{
		{kind: kindNull},
		{kind: kindNumber, isInt: true, ival: 1},
		{kind: kindNumber, num: []byte("1.0")},
		{kind: kindNumber, num: []byte("10e-1")},
		{kind: kindNumber, num: []byte("1.25")},
		{kind: kindNumber, num: []byte("-0")},
		{kind: kindString, sval: "alpha"},
		{kind: kindString, sval: "alpha"},
		{kind: kindBool, bval: true},
	}
	dimRows := make([]uint64, len(dimScalars))
	for i := range dimRows {
		dimRows[i] = uint64(i * 10)
	}
	// Pad with enough strings to also exercise Bloom on general scalar path.
	for i := range 300 {
		dimScalars = append(dimScalars, scalar{kind: kindString, sval: fmt.Sprintf("pad-%d", i)})
		dimRows = append(dimRows, uint64(1000+i))
	}

	stbl, err := BuildPinnedDimTableFromScalars(
		PinnedDimCacheKey{TableID: 8, VisibleGen: 1, KeyColMask: 2},
		dimScalars, dimRows, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if stbl.AllInt64() {
		t.Fatal("expected mixed scalar table allInt64=false")
	}
	if stbl.HasScalar(scalar{kind: kindNull}) {
		t.Fatal("NULL must never match")
	}
	gotRows = stbl.AppendMatchesScalar(gotRows[:0], scalar{kind: kindNumber, isInt: true, ival: 1})
	if !slices.Equal(gotRows, []uint64{10, 20, 30}) {
		t.Fatalf("numeric 1 vs 1.0 vs 10e-1 matches = %v, want [10 20 30]", gotRows)
	}
	gotRows = stbl.AppendMatchesScalar(gotRows[:0], scalar{kind: kindNumber, num: []byte("1.2500")})
	if !slices.Equal(gotRows, []uint64{40}) {
		t.Fatalf("decimal 1.25 vs 1.2500 matches = %v, want [40]", gotRows)
	}
	gotRows = stbl.AppendMatchesScalar(gotRows[:0], scalar{kind: kindNumber, isInt: true, ival: 0})
	if !slices.Equal(gotRows, []uint64{50}) {
		t.Fatalf("zero vs -0 matches = %v, want [50]", gotRows)
	}
	gotRows = stbl.AppendMatchesScalar(gotRows[:0], scalar{kind: kindString, sval: "alpha"})
	if !slices.Equal(gotRows, []uint64{60, 70}) {
		t.Fatalf("string alpha matches = %v, want [60 70]", gotRows)
	}
	if !stbl.HasScalar(scalar{kind: kindBool, bval: true}) || stbl.HasScalar(scalar{kind: kindBool, bval: false}) {
		t.Fatal("bool matching mismatch")
	}

	// Verify Bloom false-positive rate over 10,000 absent int64 keys.
	var fp int
	const absent = 10_000
	for i := range absent {
		h := hashExactJoinInt64(tbl.seed, int64(5_000_000+i))
		blk := &tbl.bloom.blocks[uint32(h>>32)&tbl.bloom.mask]
		if joinBloomTestBlock(blk, uint32(h)) {
			fp++
		}
	}
	fpRate := float64(fp) / float64(absent)
	t.Logf("bloom_fp_rate=%.4f%% (%d/%d) table_bytes=%d", fpRate*100, fp, absent, tbl.ApproxBytes())
	if fpRate > 0.01 {
		t.Fatalf("unexpectedly high Bloom FP rate: %.4f", fpRate)
	}
}

func TestPinnedDimJoinCacheConcurrentRace(t *testing.T) {
	cache := NewPinnedDimJoinCache(8)
	keys := make([]int64, 512)
	rows := make([]uint64, 512)
	for i := range keys {
		keys[i] = int64(i)
		rows[i] = uint64(i * 2)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	// 8 concurrent lock-free readers.
	for r := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var sc PinnedDimProbeScratch
			probe := []int64{int64(id), int64(id + 100), 999999}
			for iter := 0; !stop.Load() || iter < 100; iter++ {
				k := PinnedDimCacheKey{TableID: uint64(1 + iter%3), VisibleGen: uint64(1 + iter%4), KeyColMask: 1}
				tbl := cache.Lookup(k)
				if tbl == nil {
					continue
				}
				if row, ok := tbl.ProbeInt64(int64(id)); !ok || row != uint64(id*2) {
					t.Errorf("reader %d bad probe: (%d,%v)", id, row, ok)
					return
				}
				if m := tbl.ProbeInt64Batch(probe, &sc); m != 2 {
					t.Errorf("reader %d bad batch match count: %d", id, m)
					return
				}
			}
		}(r)
	}

	// Writer publishing generations & performing atomic invalidations.
	for gen := uint64(1); gen <= 40; gen++ {
		for tblID := uint64(1); tblID <= 3; tblID++ {
			k := PinnedDimCacheKey{TableID: tblID, VisibleGen: gen, KeyColMask: 1}
			if _, _, err := cache.GetOrBuildInt64(k, keys, rows); err != nil {
				t.Fatal(err)
			}
		}
		if gen%4 == 0 {
			cache.InvalidateTableBefore(1, gen-1)
		}
		if gen%7 == 0 {
			cache.InvalidateTable(2)
		}
		if gen%15 == 0 {
			cache.InvalidateAll()
		}
		runtime.Gosched()
	}
	stop.Store(true)
	wg.Wait()
}

func TestPinnedDimJoinCacheWarmZeroAllocs(t *testing.T) {
	cache := NewPinnedDimJoinCache(8)
	keys := make([]int64, 2048)
	rows := make([]uint64, 2048)
	for i := range keys {
		keys[i] = int64(i)
		rows[i] = uint64(i + 10)
	}
	ck := PinnedDimCacheKey{TableID: 1, VisibleGen: 1, KeyColMask: 1}
	tbl, _, err := cache.GetOrBuildInt64(ck, keys, rows)
	if err != nil {
		t.Fatal(err)
	}
	probeKeys := make([]int64, 256)
	for i := range probeKeys {
		if i%4 == 0 {
			probeKeys[i] = int64(i)
		} else {
			probeKeys[i] = int64(50000 + i)
		}
	}
	var sc PinnedDimProbeScratch
	dst := make([]uint64, 0, 16)
	_ = tbl.ProbeInt64Batch(probeKeys, &sc)

	checks := []struct {
		name string
		fn   func()
	}{
		{"Lookup", func() { _ = cache.Lookup(ck) }},
		{"GetOrBuildHit", func() {
			t2, hit, _ := cache.GetOrBuildInt64(ck, keys, rows)
			if !hit || t2 != tbl {
				panic("expected hit")
			}
		}},
		{"HasInt64", func() { _ = tbl.HasInt64(42) }},
		{"ProbeInt64", func() { _, _ = tbl.ProbeInt64(42) }},
		{"AppendMatchesInt64", func() { dst = tbl.AppendMatchesInt64(dst[:0], 42) }},
		{"ProbeInt64Batch", func() { _ = tbl.ProbeInt64Batch(probeKeys, &sc) }},
	}
	for _, tc := range checks {
		allocs := alloctest.PerRun(100, tc.fn)
		if allocs != 0 {
			t.Fatalf("%s allocated %.2f times/run, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkPinnedDimJoinColdBuildVsWarmHit(b *testing.B) {
	const dimN = 10_000
	keys := make([]int64, dimN)
	rows := make([]uint64, dimN)
	for i := range dimN {
		keys[i] = int64(i)
		rows[i] = uint64(i)
	}
	probeKeys := make([]int64, 1024)
	for i := range probeKeys {
		if i%10 == 0 {
			probeKeys[i] = int64(i % dimN)
		} else {
			probeKeys[i] = int64(dimN + i + 1)
		}
	}
	ck := PinnedDimCacheKey{TableID: 1, VisibleGen: 42, KeyColMask: 1}

	b.Run("ColdBuildAndProbe", func(b *testing.B) {
		var sc PinnedDimProbeScratch
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			tbl, err := BuildPinnedDimTableFromInt64(ck, keys, rows, true)
			if err != nil {
				b.Fatal(err)
			}
			_ = tbl.ProbeInt64Batch(probeKeys, &sc)
		}
	})

	b.Run("WarmCacheHitAndProbe", func(b *testing.B) {
		cache := NewPinnedDimJoinCache(8)
		if _, _, err := cache.GetOrBuildInt64(ck, keys, rows); err != nil {
			b.Fatal(err)
		}
		var sc PinnedDimProbeScratch
		tbl := cache.Lookup(ck)
		_ = tbl.ProbeInt64Batch(probeKeys, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			hitTbl := cache.Lookup(ck)
			_ = hitTbl.ProbeInt64Batch(probeKeys, &sc)
		}
	})
}

func BenchmarkPinnedDimProbeBatchBloomVsNoBloom(b *testing.B) {
	const dimN = 32_768
	keys := make([]int64, dimN)
	rows := make([]uint64, dimN)
	for i := range dimN {
		keys[i] = int64(i * 2)
		rows[i] = uint64(i)
	}
	probeKeys := make([]int64, 2048)
	for i := range probeKeys {
		if i%20 == 0 {
			probeKeys[i] = int64((i % dimN) * 2)
		} else {
			probeKeys[i] = int64(dimN*4 + i)
		}
	}
	ck := PinnedDimCacheKey{TableID: 9, VisibleGen: 1, KeyColMask: 1}
	withBloom, err := BuildPinnedDimTableFromInt64(ck, keys, rows, true)
	if err != nil {
		b.Fatal(err)
	}
	noBloom, err := BuildPinnedDimTableFromInt64(ck, keys, rows, false)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("NoBloom", func(b *testing.B) {
		var sc PinnedDimProbeScratch
		_ = noBloom.ProbeInt64Batch(probeKeys, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = noBloom.ProbeInt64Batch(probeKeys, &sc)
		}
	})
	b.Run("SIMDBloom", func(b *testing.B) {
		var sc PinnedDimProbeScratch
		_ = withBloom.ProbeInt64Batch(probeKeys, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = withBloom.ProbeInt64Batch(probeKeys, &sc)
		}
	})
}

func BenchmarkPinnedDimCacheLookupParallel(b *testing.B) {
	cache := NewPinnedDimJoinCache(16)
	keys := make([]int64, 512)
	rows := make([]uint64, 512)
	ck := PinnedDimCacheKey{TableID: 3, VisibleGen: 7, KeyColMask: 1}
	if _, _, err := cache.GetOrBuildInt64(ck, keys, rows); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if cache.Lookup(ck) == nil {
				b.Fatal("unexpected miss")
			}
		}
	})
}
