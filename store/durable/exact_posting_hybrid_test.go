package durable

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func naiveSorted(ids []uint32) []uint32 {
	out := slices.Clone(ids)
	slices.Sort(out)
	return slices.Compact(out)
}

func naiveAnd(a, b []uint32) []uint32 {
	var out []uint32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] < b[j] {
			i++
		} else if a[i] > b[j] {
			j++
		} else {
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func naiveOr(a, b []uint32) []uint32 {
	out := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] < b[j] {
			out = append(out, a[i])
			i++
		} else if a[i] > b[j] {
			out = append(out, b[j])
			j++
		} else {
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

func naiveAndNot(a, b []uint32) []uint32 {
	var out []uint32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i] < b[j] {
			out = append(out, a[i])
			i++
		} else if a[i] > b[j] {
			j++
		} else {
			i++
			j++
		}
	}
	return append(out, a[i:]...)
}

func assertDocSetEqual(t *testing.T, s *ExactPostingSet, want []uint32, label string) {
	t.Helper()
	got := s.AppendTo(nil)
	if s.Len() != uint64(len(want)) {
		t.Fatalf("%s: Len()=%d want=%d (got len=%d)", label, s.Len(), len(want), len(got))
	}
	if !slices.Equal(got, want) {
		limit := min(min(len(got), len(want)), 16)
		t.Fatalf("%s: mismatch len(got)=%d len(want)=%d head got=%v want=%v",
			label, len(got), len(want), got[:limit], want[:limit])
	}
}

func buildForcedArray(ids []uint32) *ExactPostingSet {
	var s ExactPostingSet
	for _, id := range ids {
		s.Add(id)
	}
	return &s
}

func buildForcedRun(ids []uint32) *ExactPostingSet {
	sorted := naiveSorted(ids)
	var s ExactPostingSet
	i := 0
	for i < len(sorted) {
		j := i
		for j+1 < len(sorted) && sorted[j+1] == sorted[j]+1 {
			j++
		}
		s.AddRange(sorted[i], sorted[j])
		i = j + 1
	}
	return &s
}

func buildForcedBitset(chunkKey uint16, ids []uint32) *ExactPostingSet {
	var s ExactPostingSet
	var bs [postingBitsetWords]uint64
	var card uint32
	base := uint32(chunkKey) << 16
	for _, id := range naiveSorted(ids) {
		if id>>16 != uint32(chunkKey) {
			continue
		}
		low := uint16(id)
		w := low >> 6
		m := uint64(1) << uint(low&63)
		if bs[w]&m == 0 {
			bs[w] |= m
			card++
		}
	}
	if card > 0 {
		s.pushBitset(chunkKey, &bs, card)
	}
	_ = base
	return &s
}

func TestExactPostingAllContainerPairs(t *testing.T) {
	rng := rand.New(rand.NewSource(101))
	makeIDs := func(kind string) []uint32 {
		switch kind {
		case "array":
			m := make(map[uint32]bool)
			for len(m) < 300 {
				m[uint32(rng.Intn(65536))] = true
			}
			out := make([]uint32, 0, len(m))
			for id := range m {
				out = append(out, id)
			}
			// Always exercise chunk boundary endpoints.
			out = append(out, 0, 63, 64, 4095, 65535)
			return naiveSorted(out)
		case "run":
			var out []uint32
			for i := uint32(0); i < 50; i++ {
				out = append(out, i)
			}
			for i := uint32(1000); i < 6000; i++ {
				out = append(out, i)
			}
			for i := uint32(65500); i <= 65535; i++ {
				out = append(out, i)
			}
			return naiveSorted(out)
		case "bitset":
			var out []uint32
			for i := uint32(0); i < 65536; i += 7 {
				out = append(out, i)
			}
			out = append(out, 0, 63, 64, 4096, 65535)
			return naiveSorted(out)
		default:
			t.Fatalf("unknown kind %s", kind)
			return nil
		}
	}

	build := func(kind string, ids []uint32) *ExactPostingSet {
		switch kind {
		case "array":
			return buildForcedArray(ids)
		case "run":
			return buildForcedRun(ids)
		case "bitset":
			return buildForcedBitset(0, ids)
		}
		return nil
	}

	kinds := []string{"array", "run", "bitset"}
	var dst ExactPostingSet
	for _, ka := range kinds {
		aIDs := makeIDs(ka)
		a := build(ka, aIDs)
		for _, kb := range kinds {
			bIDs := makeIDs(kb)
			b := build(kb, bIDs)
			pair := ka + "_x_" + kb

			wantAnd := naiveAnd(aIDs, bIDs)
			AndInto(&dst, a, b)
			assertDocSetEqual(t, &dst, wantAnd, "AndInto/"+pair)
			if got := AndCount(a, b); got != uint64(len(wantAnd)) {
				t.Fatalf("AndCount/%s = %d want %d", pair, got, len(wantAnd))
			}

			wantOr := naiveOr(aIDs, bIDs)
			OrInto(&dst, a, b)
			assertDocSetEqual(t, &dst, wantOr, "OrInto/"+pair)

			wantNot := naiveAndNot(aIDs, bIDs)
			AndNotInto(&dst, a, b)
			assertDocSetEqual(t, &dst, wantNot, "AndNotInto/"+pair)

			// Verify Optimize preserves exact membership.
			dst.Optimize()
			assertDocSetEqual(t, &dst, wantNot, "Optimize/"+pair)
		}
	}
}

func TestExactPostingBoundariesAndMorphing(t *testing.T) {
	var s ExactPostingSet
	boundaries := []uint32{0, 1, 63, 64, 4095, 4096, 65534, 65535, 65536, 131071, 131072, math.MaxUint32 - 1, math.MaxUint32}
	for _, id := range boundaries {
		s.Add(id)
		s.Add(id) // idempotent duplicate
	}
	assertDocSetEqual(t, &s, boundaries, "boundaries")
	for _, id := range boundaries {
		if !s.Contains(id) {
			t.Fatalf("expected Contains(%d)=true", id)
		}
	}
	if s.Contains(2) || s.Contains(65537) {
		t.Fatalf("unexpected false positive")
	}

	// Cross array -> bitset threshold at 4097 non-contiguous values.
	var morph ExactPostingSet
	var want []uint32
	for i := uint32(0); i < 4100; i++ {
		v := i * 2
		morph.Add(v)
		want = append(want, v)
	}
	ac, rc, bc := morph.ChunkStats()
	if ac != 0 || rc != 0 || bc != 1 {
		t.Fatalf("expected 1 bitset chunk after 4100 sparse adds, got arr=%d run=%d bit=%d", ac, rc, bc)
	}
	assertDocSetEqual(t, &morph, want, "array_to_bitset")

	// Contiguous range should morph to 1 Run chunk (4 bytes payload + 2B key).
	var full ExactPostingSet
	full.AddRange(0, 65535)
	ac, rc, bc = full.ChunkStats()
	if ac != 0 || rc != 1 || bc != 0 {
		t.Fatalf("expected 1 run chunk, got arr=%d run=%d bit=%d", ac, rc, bc)
	}
	if mem := full.MemoryBytes(); mem != 6 {
		t.Fatalf("full 65536-doc run MemoryBytes=%d, want 6", mem)
	}

	// Remove middle, start, end of run and verify exact split/coalescing.
	full.Remove(0)
	full.Remove(65535)
	full.Remove(1000)
	if full.Contains(0) || full.Contains(65535) || full.Contains(1000) || !full.Contains(999) || !full.Contains(1001) {
		t.Fatalf("run Remove edge error")
	}
	if full.Len() != 65533 {
		t.Fatalf("full.Len()=%d want 65533", full.Len())
	}

	// Optimize morphs sparse run back to array.
	var sparse ExactPostingSet
	sparse.AddRange(10, 10)
	sparse.AddRange(20, 20)
	sparse.AddRange(30, 30)
	sparse.Optimize()
	ac, rc, bc = sparse.ChunkStats()
	if ac != 1 || rc != 0 || bc != 0 {
		t.Fatalf("expected sparse run to morph to array, got arr=%d run=%d bit=%d", ac, rc, bc)
	}
	assertDocSetEqual(t, &sparse, []uint32{10, 20, 30}, "run_to_array")

	// Optimize morphs dense contiguous bitset to run.
	var denseRun ExactPostingSet
	var denseIDs []uint32
	for i := uint32(1000); i < 10000; i++ {
		denseIDs = append(denseIDs, i)
	}
	denseRun.AddSorted(denseIDs)
	ac, rc, bc = denseRun.ChunkStats()
	if ac != 0 || rc != 1 || bc != 0 {
		t.Fatalf("expected contiguous AddSorted to produce 1 run chunk, got arr=%d run=%d bit=%d", ac, rc, bc)
	}
	assertDocSetEqual(t, &denseRun, denseIDs, "sorted_run")

	// Bitset -> Run via Optimize.
	bsRun := buildForcedBitset(0, denseIDs)
	bsRun.Optimize()
	ac, rc, bc = bsRun.ChunkStats()
	if ac != 0 || rc != 1 || bc != 0 {
		t.Fatalf("expected bitset->run after Optimize, got arr=%d run=%d bit=%d", ac, rc, bc)
	}
	assertDocSetEqual(t, bsRun, denseIDs, "bitset_to_run")
}

func TestExactPostingMultiChunkFuzzParity(t *testing.T) {
	rng := rand.New(rand.NewSource(20261224))
	var dst ExactPostingSet
	var sc ExactPostingScratch

	randSet := func() (*ExactPostingSet, []uint32) {
		var s ExactPostingSet
		var ids []uint32
		chunks := 1 + rng.Intn(4)
		for ck := 0; ck < chunks; ck++ {
			base := uint32(ck) << 16
			switch rng.Intn(3) {
			case 0: // array
				cnt := rng.Intn(200)
				for range cnt {
					id := base | uint32(rng.Intn(65536))
					s.Add(id)
					ids = append(ids, id)
				}
			case 1: // run
				runs := 1 + rng.Intn(6)
				for range runs {
					lo := uint32(rng.Intn(65000))
					hi := lo + uint32(rng.Intn(535))
					if hi > 65535 {
						hi = 65535
					}
					s.AddRange(base|lo, base|hi)
					for v := lo; v <= hi; v++ {
						ids = append(ids, base|v)
					}
				}
			case 2: // dense bitset
				step := uint32(2 + rng.Intn(10))
				start := uint32(rng.Intn(int(step)))
				var chunkIDs []uint32
				for v := start; v < 65536; v += step {
					chunkIDs = append(chunkIDs, base|v)
					ids = append(ids, base|v)
				}
				s.AddSorted(chunkIDs)
			}
		}
		if rng.Intn(2) == 0 {
			s.Optimize()
		}
		return &s, naiveSorted(ids)
	}

	for trial := range 120 {
		nSets := 2 + rng.Intn(4)
		sets := make([]*ExactPostingSet, nSets)
		raws := make([][]uint32, nSets)
		for i := range nSets {
			sets[i], raws[i] = randSet()
		}

		// Pairwise AND/OR/ANDNOT/AndCount
		AndInto(&dst, sets[0], sets[1])
		wantAnd := naiveAnd(raws[0], raws[1])
		assertDocSetEqual(t, &dst, wantAnd, "fuzz_and")
		if got := AndCount(sets[0], sets[1]); got != uint64(len(wantAnd)) {
			t.Fatalf("trial %d AndCount=%d want=%d", trial, got, len(wantAnd))
		}
		OrInto(&dst, sets[0], sets[1])
		assertDocSetEqual(t, &dst, naiveOr(raws[0], raws[1]), "fuzz_or")
		AndNotInto(&dst, sets[0], sets[1])
		assertDocSetEqual(t, &dst, naiveAndNot(raws[0], raws[1]), "fuzz_andnot")

		// Multi-way IntersectAllInto + IntersectAllCount
		wantMulti := raws[0]
		for i := 1; i < nSets; i++ {
			wantMulti = naiveAnd(wantMulti, raws[i])
		}
		cnt := sc.IntersectAllInto(&dst, sets)
		if cnt != uint64(len(wantMulti)) {
			t.Fatalf("trial %d IntersectAllInto count=%d want=%d", trial, cnt, len(wantMulti))
		}
		assertDocSetEqual(t, &dst, wantMulti, "fuzz_multi")
		if c2 := sc.IntersectAllCount(sets); c2 != uint64(len(wantMulti)) {
			t.Fatalf("trial %d IntersectAllCount=%d want=%d", trial, c2, len(wantMulti))
		}
	}
}

func buildWorkload3Way(nDocs int) (tenant, status, region *ExactPostingSet, rawT, rawS, rawR []uint32) {
	rng := rand.New(rand.NewSource(777))
	tenant = &ExactPostingSet{}
	status = &ExactPostingSet{}
	region = &ExactPostingSet{}

	// tenant_id = 1: clustered blocks (ideal for Run containers).
	for start := 0; start < nDocs; start += 25_000 {
		end := min(start+12_000-1, nDocs-1)
		tenant.AddRange(uint32(start), uint32(end))
		for id := start; id <= end; id++ {
			rawT = append(rawT, uint32(id))
		}
	}
	tenant.Optimize()

	// status = 'active': ~50% uniformly distributed (ideal for Bitset containers).
	for id := range nDocs {
		if rng.Intn(2) == 0 {
			rawS = append(rawS, uint32(id))
		}
	}
	status.AddSorted(rawS)

	// region = 'us-east': ~2% sparse (ideal for Array containers).
	for id := range nDocs {
		if rng.Intn(50) == 0 {
			rawR = append(rawR, uint32(id))
		}
	}
	region.AddSorted(rawR)
	return tenant, status, region, rawT, rawS, rawR
}

func TestExactPostingCompressionAndZeroAllocsWarm(t *testing.T) {
	const nDocs = 1_000_000
	tenant, status, region, rawT, rawS, rawR := buildWorkload3Way(nDocs)

	tArr, tRun, tBit := tenant.ChunkStats()
	sArr, sRun, sBit := status.ChunkStats()
	rArr, rRun, rBit := region.ChunkStats()
	t.Logf("tenant (clustered): arr=%d run=%d bit=%d mem=%d B vs raw=%d B (%.1fx smaller)",
		tArr, tRun, tBit, tenant.MemoryBytes(), len(rawT)*4, float64(len(rawT)*4)/float64(tenant.MemoryBytes()))
	t.Logf("status (dense 50%%): arr=%d run=%d bit=%d mem=%d B vs raw=%d B (%.1fx smaller)",
		sArr, sRun, sBit, status.MemoryBytes(), len(rawS)*4, float64(len(rawS)*4)/float64(status.MemoryBytes()))
	t.Logf("region (sparse 2%%): arr=%d run=%d bit=%d mem=%d B vs raw=%d B (%.1fx smaller)",
		rArr, rRun, rBit, region.MemoryBytes(), len(rawR)*4, float64(len(rawR)*4)/float64(region.MemoryBytes()))

	if tRun == 0 || sBit == 0 || rArr == 0 {
		t.Fatalf("expected all 3 container kinds active across workload")
	}

	var dst ExactPostingSet
	var sc ExactPostingScratch
	sets := []*ExactPostingSet{tenant, status, region}

	want := naiveAnd(naiveAnd(rawT, rawS), rawR)
	gotCnt := sc.IntersectAllInto(&dst, sets)
	if gotCnt != uint64(len(want)) {
		t.Fatalf("3-way count=%d want=%d", gotCnt, len(want))
	}
	assertDocSetEqual(t, &dst, want, "workload_3way")

	checkZero := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := alloctest.PerRun(50, fn); a != 0 {
			t.Fatalf("%s: allocs/run=%.2f, want 0", name, a)
		}
	}
	checkZero("AndInto", func() { AndInto(&dst, tenant, status) })
	checkZero("OrInto", func() { OrInto(&dst, tenant, region) })
	checkZero("AndNotInto", func() { AndNotInto(&dst, status, tenant) })
	checkZero("AndCount", func() { _ = AndCount(status, tenant) })
	checkZero("IntersectAllInto", func() { _ = sc.IntersectAllInto(&dst, sets) })
	checkZero("IntersectAllCount", func() { _ = sc.IntersectAllCount(sets) })
}

func BenchmarkExactPosting3Way(b *testing.B) {
	const nDocs = 1_000_000
	tenant, status, region, rawT, rawS, rawR := buildWorkload3Way(nDocs)
	sets := []*ExactPostingSet{tenant, status, region}

	b.Run("NaiveSortedSlice", func(b *testing.B) {
		b.ReportAllocs()
		var out []uint32
		b.ResetTimer()
		for b.Loop() {
			tmp := naiveAnd(rawR, rawT)
			out = naiveAnd(tmp, rawS)
		}
		_ = out
	})
	b.Run("HybridIntersectAllInto", func(b *testing.B) {
		var sc ExactPostingScratch
		var dst ExactPostingSet
		sc.IntersectAllInto(&dst, sets)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = sc.IntersectAllInto(&dst, sets)
		}
	})
	b.Run("HybridIntersectAllCount", func(b *testing.B) {
		var sc ExactPostingScratch
		_ = sc.IntersectAllCount(sets)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = sc.IntersectAllCount(sets)
		}
	})
}
