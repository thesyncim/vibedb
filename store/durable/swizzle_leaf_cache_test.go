package durable

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildVRS1TestPKIndex(t testing.TB, pks []int64) *TableVRS1Index {
	t.Helper()
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "v", Kind: TypedColInt64},
	})
	if err != nil {
		t.Fatal(err)
	}
	tuples := make([][]byte, len(pks))
	var vals [2]TypedValue
	for i, pk := range pks {
		vals[0] = TypedValue{Kind: TypedColInt64, Int64: pk}
		vals[1] = TypedValue{Kind: TypedColInt64, Int64: pk * 3}
		enc, err := EncodeTypedTupleInto(nil, schema, vals[:])
		if err != nil {
			t.Fatal(err)
		}
		tuples[i] = enc
	}
	var sc TypedTupleStripeScratch
	idx, err := BuildTableVRS1FromTuples(SnapshotIdentity{Generation: 1}, schema, 0, tuples, &sc)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestTableVRS1PGMParityAndZeroAllocs(t *testing.T) {
	cases := []struct {
		name    string
		pks     []int64
		wantPGM bool
	}{
		{name: "empty", pks: nil, wantPGM: false},
		{name: "single", pks: []int64{42}, wantPGM: false},
		{name: "small_fallback", pks: []int64{-10, -2, 0, 5, 9, 100, 101}, wantPGM: false},
		{name: "dense_256", pks: func() []int64 {
			s := make([]int64, 256)
			for i := range s {
				s[i] = int64(i)
			}
			return s
		}(), wantPGM: true},
		{name: "negative_and_gapped_1024", pks: func() []int64 {
			s := make([]int64, 1024)
			v := int64(-500_000)
			for i := range s {
				v += int64(1 + (i*13)%97)
				if i%37 == 0 {
					v += 10_000
				}
				s[i] = v
			}
			return s
		}(), wantPGM: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := buildVRS1TestPKIndex(t, tc.pks)
			if idx.HasPGMIndex() != tc.wantPGM {
				t.Fatalf("HasPGMIndex=%v want %v (rows=%d)", idx.HasPGMIndex(), tc.wantPGM, len(tc.pks))
			}

			// Exact point parity vs sort.Search (hits, misses, out-of-bounds, extrema).
			probes := []int64{math.MinInt64, -1_000_000, -10, -1, 0, 1, 42, 100, 500_000, math.MaxInt64}
			for i, pk := range tc.pks {
				if i%7 == 0 || i == 0 || i == len(tc.pks)-1 {
					probes = append(probes, pk, pk-1, pk+1)
				}
			}
			for _, q := range probes {
				gotPos, gotOK, err := idx.LookupInt64Key(q)
				if err != nil {
					t.Fatalf("LookupInt64Key(%d): %v", q, err)
				}
				wantPos := sort.Search(len(tc.pks), func(i int) bool { return tc.pks[i] >= q })
				wantOK := wantPos < len(tc.pks) && tc.pks[wantPos] == q
				if !wantOK {
					wantPos = -1
				}
				if gotPos != wantPos || gotOK != wantOK {
					t.Fatalf("LookupInt64Key(%d): got (%d,%v) want (%d,%v)", q, gotPos, gotOK, wantPos, wantOK)
				}
			}

			// Exact range parity vs sort.Search (including inverted & MaxInt64 bounds).
			rngBounds := [][2]int64{
				{math.MinInt64, math.MaxInt64},
				{math.MinInt64, -1},
				{0, math.MaxInt64},
				{100, 50}, // inverted
				{math.MaxInt64, math.MaxInt64},
			}
			if len(tc.pks) > 0 {
				rngBounds = append(rngBounds,
					[2]int64{tc.pks[0], tc.pks[len(tc.pks)-1]},
					[2]int64{tc.pks[len(tc.pks)/3], tc.pks[(2*len(tc.pks))/3]},
					[2]int64{tc.pks[0] - 1, tc.pks[0] + 5},
				)
			}
			for _, rb := range rngBounds {
				gotLo, gotHi, err := idx.LookupInt64Range(rb[0], rb[1])
				if err != nil {
					t.Fatalf("LookupInt64Range(%v): %v", rb, err)
				}
				wantLo, wantHi := 0, 0
				if rb[1] >= rb[0] {
					wantLo = sort.Search(len(tc.pks), func(i int) bool { return tc.pks[i] >= rb[0] })
					wantHi = sort.Search(len(tc.pks), func(i int) bool { return tc.pks[i] > rb[1] })
				}
				if gotLo != wantLo || gotHi != wantHi {
					t.Fatalf("LookupInt64Range(%v): got [%d,%d) want [%d,%d)", rb, gotLo, gotHi, wantLo, wantHi)
				}
			}

			if tc.wantPGM {
				t.Logf("%s: VLI2 PGM bytes=%d (%.2f B/key)", tc.name, idx.PGMBytes(), float64(idx.PGMBytes())/float64(len(tc.pks)))
				target := tc.pks[len(tc.pks)/2]
				loKey, hiKey := tc.pks[len(tc.pks)/4], tc.pks[(3*len(tc.pks))/4]
				if a := alloctest.PerRun(100, func() {
					_, _, _ = idx.LookupInt64Key(target)
				}); a != 0 {
					t.Fatalf("LookupInt64Key warm allocs: got %.2f, want 0", a)
				}
				if a := alloctest.PerRun(100, func() {
					_, _, _ = idx.LookupInt64Range(loKey, hiKey)
				}); a != 0 {
					t.Fatalf("LookupInt64Range warm allocs: got %.2f, want 0", a)
				}
			}
		})
	}
}

func TestSwizzleLeafCacheCoolingEvictionRaceAndZeroAllocs(t *testing.T) {
	type leafBlock struct {
		pageID uint64
		data   [16]int64
	}
	var evicted atomic.Uint64
	cache := NewSwizzleLeafCache[leafBlock](8, 800, func(pageID uint64, val *leafBlock) {
		evicted.Add(1)
	})

	// Install 4 blocks (800 B budget, 200 B each).
	handles := make([]storeio.SwizzleHandle, 12)
	for i := range 4 {
		b := &leafBlock{pageID: uint64(i + 1)}
		b.data[0] = int64(i * 100)
		h, err := cache.Install(uint64(i+1), b, 200)
		if err != nil {
			t.Fatalf("Install(%d): %v", i+1, err)
		}
		handles[i] = h
	}
	// Pin block 0 so clock cooling skips it.
	if _, ok := cache.PinHandle(handles[0]); !ok {
		t.Fatal("PinHandle(0) failed")
	}

	// Installing more blocks must trigger cooling + eviction of unpinned blocks.
	for i := 4; i < 12; i++ {
		b := &leafBlock{pageID: uint64(i + 1)}
		b.data[0] = int64(i * 100)
		h, err := cache.Install(uint64(i+1), b, 200)
		if err != nil {
			t.Fatalf("Install(%d): %v", i+1, err)
		}
		handles[i] = h
	}
	st := cache.Stats()
	if st.Evictions == 0 || evicted.Load() == 0 {
		t.Fatalf("expected synchronous clock evictions, stats=%+v evicted=%d", st, evicted.Load())
	}
	// Pinned block 0 must still be resident.
	if p, ok := cache.LookupHandle(handles[0]); !ok || p.pageID != 1 {
		t.Fatalf("pinned block 0 lost: ok=%v p=%+v", ok, p)
	}
	// Stale handle lookup must fail closed.
	if _, ok := cache.LookupHandle(handles[1]); ok {
		t.Fatal("expected evicted handle[1] to fail stale check")
	}
	cache.UnpinHandle(handles[0])

	// Zero-alloc warm hit gate on LookupHandle.
	hot := handles[11]
	if _, ok := cache.LookupHandle(hot); !ok {
		t.Fatal("expected newest handle resident")
	}
	if a := alloctest.PerRun(200, func() {
		if _, ok := cache.LookupHandle(hot); !ok {
			panic("unexpected miss")
		}
	}); a != 0 {
		t.Fatalf("LookupHandle warm allocs: got %.2f, want 0", a)
	}

	// Concurrent -race stress: readers hit LookupHandle/LookupByPageID while
	// writers cycle Install under tight byte budget.
	var wg sync.WaitGroup
	for r := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 2000 {
				_, _, _ = cache.LookupByPageID(uint64(1 + (i+id)%12))
				_, _ = cache.LookupHandle(handles[(i+id)%len(handles)])
			}
		}(r)
	}
	for i := range 200 {
		b := &leafBlock{pageID: uint64(100 + i%16)}
		_, _ = cache.Install(b.pageID, b, 200)
	}
	wg.Wait()
}

func TestSwizzleLeafCachePinnedReplaceEvictionKeepsLiveIndex(t *testing.T) {
	type leafBlock struct{ version int }
	cache := NewSwizzleLeafCache[leafBlock](4, 400, nil)
	oldNode := &leafBlock{version: 10}
	newNode := &leafBlock{version: 20}
	oldH, err := cache.Install(42, oldNode, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.PinHandle(oldH); !ok {
		t.Fatal("PinHandle(oldH) failed")
	}
	// Replace page 42 while oldNode is pinned; oldNode remains resident in dir.
	newH, err := cache.Install(42, newNode, 100)
	if err != nil {
		t.Fatal(err)
	}
	cache.UnpinHandle(oldH)
	if _, ok := cache.EvictHandle(oldH); !ok {
		t.Fatal("EvictHandle(oldH) should evict the unpinned replaced handle")
	}
	got, gotH, ok := cache.LookupByPageID(42)
	if !ok || gotH != newH || got != newNode {
		t.Fatalf("LookupByPageID(42) after evicting replaced handle = (%v, %+v, %v), want (%p, %+v, true)",
			got, gotH, ok, newNode, newH)
	}
}

func BenchmarkVRS1LookupAndSwizzleCache(b *testing.B) {
	for _, n := range []int{10_000, 262_144} {
		pks := make([]int64, n)
		v := int64(-1000)
		for i := range n {
			v += int64(1 + (i*17)%11)
			pks[i] = v
		}
		idx := buildVRS1TestPKIndex(b, pks)
		probes := make([]int64, 1024)
		for i := range probes {
			probes[i] = pks[(i*997)%n]
		}
		b.Run(formatBenchName("FindPK_VLI2", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				_, _, _ = idx.LookupInt64Key(probes[i&1023])
			}
		})
		b.Run(formatBenchName("FindPK_sortSearch", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				q := probes[i&1023]
				pos := sort.Search(len(pks), func(j int) bool { return pks[j] >= q })
				_ = pos
			}
		})
		b.Run(formatBenchName("RangePK_VLI2", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				lo := probes[i&1023]
				_, _, _ = idx.LookupInt64Range(lo, lo+500)
			}
		})
		b.Run(formatBenchName("RangePK_sortSearch", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				lo := probes[i&1023]
				hi := lo + 500
				l := sort.Search(len(pks), func(j int) bool { return pks[j] >= lo })
				r := sort.Search(len(pks), func(j int) bool { return pks[j] > hi })
				_ = l + r
			}
		})
	}

	type dummyLeaf struct{ v uint64 }
	cache := NewSwizzleLeafCache[dummyLeaf](256, 256*64, nil)
	m := make(map[uint64]*dummyLeaf, 256)
	handles := make([]storeio.SwizzleHandle, 256)
	for i := range 256 {
		pid := uint64(i + 1)
		leaf := &dummyLeaf{v: pid}
		h, err := cache.Install(pid, leaf, 64)
		if err != nil {
			b.Fatal(err)
		}
		handles[i] = h
		m[pid] = leaf
	}
	b.Run("SwizzleLeafCache_LookupHandle", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			_, _ = cache.LookupHandle(handles[i&255])
		}
	})
	b.Run("GoMap_LookupUint64", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			_ = m[uint64(1+(i&255))]
		}
	})
}

func formatBenchName(prefix string, n int) string {
	switch n {
	case 10_000:
		return prefix + "_10k"
	case 262_144:
		return prefix + "_262k"
	default:
		return prefix
	}
}
