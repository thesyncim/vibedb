package query

import (
	"cmp"
	"math"
	"slices"
	"testing"
)

func makeEntitiesFixture(numChunks, rowsPerChunk int) *EntityPageTable {
	chunks := make([]EntityPageChunk, numChunks)
	for ci := range numChunks {
		tids := make([]int64, rowsPerChunk)
		eids := make([]int64, rowsPerChunk)
		last := make([]int64, rowsPerChunk)
		lastV := make([]bool, rowsPerChunk)
		created := make([]int64, rowsPerChunk)
		createdV := make([]bool, rowsPerChunk)
		baseTS := int64(ci+1) * 100_000
		for r := range rowsPerChunk {
			tids[r] = int64(1 + (r % 8))
			// Deliberate timestamp ties & both-NULL / one-NULL rows to verify exact parity.
			eids[r] = int64(ci*rowsPerChunk+r) + 1
			if r%50 == 0 {
				// Both NULL
				lastV[r] = false
				createdV[r] = false
			} else if r%17 == 0 {
				// Only created_at non-null
				lastV[r] = false
				createdV[r] = true
				created[r] = baseTS + int64((r%20)*100)
			} else if r%13 == 0 {
				// Only last_event_at non-null
				lastV[r] = true
				last[r] = baseTS + int64((r%20)*100)
				createdV[r] = false
			} else {
				lastV[r] = true
				createdV[r] = true
				created[r] = baseTS + int64((r%20)*100)
				if r%3 == 0 {
					last[r] = created[r] + 50
				} else {
					last[r] = created[r] - 50
				}
			}
		}
		chunks[ci] = EntityPageChunk{
			TenantID:       tids,
			EntityID:       eids,
			LastEventAt:    last,
			LastEventValid: lastV,
			CreatedAt:      created,
			CreatedValid:   createdV,
		}
	}
	return NewEntityPageTable(chunks)
}

func fullScanKeysetReference(t *EntityPageTable, q KeysetQuery) []KeysetRow {
	var all []KeysetRow
	for ci := range t.Chunks {
		c := &t.Chunks[ci]
		for r := range len(c.EntityID) {
			tid := c.TenantID[r]
			if q.HasTenantFilter && tid != q.TenantID {
				continue
			}
			ts, isNull := c.effectiveTS(r)
			row := KeysetRow{
				TS:       ts,
				TSNull:   isNull,
				EntityID: c.EntityID[r],
				TenantID: tid,
				ChunkIdx: uint32(ci),
				LocalRow: uint32(r),
			}
			if !keysetAfterCursor(row, &q) {
				continue
			}
			all = append(all, row)
		}
	}
	slices.SortFunc(all, func(a, b KeysetRow) int {
		if keysetRowLess(a, b, q.Dir, q.NullsLast) {
			return -1
		}
		if keysetRowLess(b, a, q.Dir, q.NullsLast) {
			return 1
		}
		return cmp.Compare(a.EntityID, b.EntityID)
	})
	if len(all) > q.Limit {
		all = all[:q.Limit]
	}
	return all
}

func TestKeysetCursorPaginationExactParity(t *testing.T) {
	tbl := makeEntitiesFixture(24, 128)
	modes := []struct {
		name      string
		dir       KeysetDir
		nullsLast bool
	}{
		{"DESC_NULLS_LAST", KeysetDesc, true},
		{"DESC_NULLS_FIRST", KeysetDesc, false},
		{"ASC_NULLS_LAST", KeysetAsc, true},
		{"ASC_NULLS_FIRST", KeysetAsc, false},
	}

	for _, m := range modes {
		for _, tenantFilter := range []bool{false, true} {
			// Full multi-page traversal equality against unpaginated full scan.
			baseQ := KeysetQuery{
				Dir:             m.dir,
				NullsLast:       m.nullsLast,
				HasTenantFilter: tenantFilter,
				TenantID:        3,
				Limit:           100_000,
			}
			wantAll := fullScanKeysetReference(tbl, baseQ)
			if len(wantAll) == 0 {
				t.Fatalf("empty fixture for %s", m.name)
			}

			var gotAll []KeysetRow
			var page []KeysetRow
			var sc KeysetScratch
			cursor := KeysetCursor{}
			pages := 0
			totalPruned := 0
			totalChunks := 0

			for {
				pq := baseQ
				pq.Limit = 23 // awkward prime page size hits chunk & tie boundaries
				pq.Cursor = cursor
				var st KeysetStats
				page, st = tbl.ExecuteKeysetPageInto(pq, page[:0], &sc)
				wantPage := fullScanKeysetReference(tbl, pq)
				if len(page) != len(wantPage) {
					t.Fatalf("%s tenant=%t page=%d len=%d want=%d", m.name, tenantFilter, pages, len(page), len(wantPage))
				}
				for i := range wantPage {
					if page[i] != wantPage[i] {
						t.Fatalf("%s tenant=%t page=%d row=%d got=%+v want=%+v", m.name, tenantFilter, pages, i, page[i], wantPage[i])
					}
				}
				totalPruned += st.ChunksPruned
				totalChunks += st.ChunksTotal
				if len(page) == 0 {
					break
				}
				gotAll = append(gotAll, page...)
				last := page[len(page)-1]
				cursor = KeysetCursor{HasCursor: true, TS: last.TS, TSNull: last.TSNull, EntityID: last.EntityID}
				pages++
				if pages > 1000 {
					t.Fatalf("%s did not terminate", m.name)
				}
			}
			if len(gotAll) != len(wantAll) {
				t.Fatalf("%s tenant=%t total rows=%d want=%d", m.name, tenantFilter, len(gotAll), len(wantAll))
			}
			for i := range wantAll {
				if gotAll[i] != wantAll[i] {
					t.Fatalf("%s tenant=%t mismatch at %d: got=%+v want=%+v", m.name, tenantFilter, i, gotAll[i], wantAll[i])
				}
			}
			if totalChunks > 0 {
				t.Logf("%s tenant=%t: %d rows across %d pages, %.1f%% chunks pruned",
					m.name, tenantFilter, len(gotAll), pages, 100*float64(totalPruned)/float64(totalChunks))
			}
		}
	}

	// Empty table & limit=0 edge cases.
	empty := NewEntityPageTable(nil)
	if out, _ := empty.ExecuteKeysetPageInto(KeysetQuery{Limit: 10}, nil, nil); len(out) != 0 {
		t.Fatal("expected empty result on empty table")
	}
	if out, _ := tbl.ExecuteKeysetPageInto(KeysetQuery{Limit: 0}, nil, nil); len(out) != 0 {
		t.Fatal("expected empty result for limit=0")
	}
}

func TestCompositeKeySetBatchINParityAndEdges(t *testing.T) {
	// Include MinInt64/MaxInt64 and duplicate keys to verify no sentinel collisions & dedup.
	inKeys := []CompositeKey{
		{math.MinInt64, math.MaxInt64},
		{math.MaxInt64, math.MinInt64},
		{0, 0},
		{1, 10},
		{1, 10}, // duplicate
		{2, 20},
		{3, 30},
	}
	for _, size := range []int{len(inKeys), 64} {
		keys := make([]CompositeKey, size)
		copy(keys, inKeys)
		for i := len(inKeys); i < size; i++ {
			keys[i] = CompositeKey{K1: int64(i % 8), K2: int64(i * 13)}
		}
		var set CompositeKeySet
		set.BuildInto(keys)

		// Reference map for exact parity.
		ref := make(map[CompositeKey]bool, len(keys))
		for _, k := range keys {
			ref[k] = true
		}
		if set.Len() != len(ref) {
			t.Fatalf("size=%d: len=%d want=%d", size, set.Len(), len(ref))
		}

		const batch = 2048
		k1s := make([]int64, batch)
		k2s := make([]int64, batch)
		for i := range batch {
			if i%5 == 0 {
				pick := keys[i%len(keys)]
				k1s[i], k2s[i] = pick.K1, pick.K2
			} else {
				k1s[i] = int64(i % 17)
				k2s[i] = int64(i * 7)
			}
		}
		var want []uint32
		for i := range batch {
			if ref[CompositeKey{K1: k1s[i], K2: k2s[i]}] {
				want = append(want, uint32(i))
			}
		}
		got := set.FilterBatchInto(k1s, k2s, nil)
		if len(got) != len(want) {
			t.Fatalf("size=%d: got=%d want=%d", size, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("size=%d: idx[%d]=%d want=%d", size, i, got[i], want[i])
			}
		}
	}

	// Empty IN set edge case.
	var empty CompositeKeySet
	empty.BuildInto(nil)
	if empty.Len() != 0 || empty.Contains(0, 0) {
		t.Fatal("empty set must not match")
	}
	if out := empty.FilterBatchInto([]int64{1, 2}, []int64{3, 4}, nil); len(out) != 0 {
		t.Fatal("empty set batch filter must return empty")
	}
}

func TestKeysetAndBatchINZeroAllocsWarm(t *testing.T) {
	tbl := makeEntitiesFixture(64, 512)
	q := KeysetQuery{
		Dir:             KeysetDesc,
		NullsLast:       true,
		HasTenantFilter: true,
		TenantID:        2,
		Limit:           25,
	}
	page := make([]KeysetRow, 0, 25)
	var sc KeysetScratch

	smallKeys := make([]CompositeKey, 12)
	largeKeys := make([]CompositeKey, 128)
	for i := range smallKeys {
		smallKeys[i] = CompositeKey{K1: int64(i % 4), K2: int64(i * 10)}
	}
	for i := range largeKeys {
		largeKeys[i] = CompositeKey{K1: int64(i % 8), K2: int64(i * 10)}
	}
	const batch = 4096
	k1s := make([]int64, batch)
	k2s := make([]int64, batch)
	for i := range batch {
		k1s[i] = int64(i % 16)
		k2s[i] = int64((i * 3) % 500)
	}
	var smallSet, largeSet CompositeKeySet
	smallSet.BuildInto(smallKeys)
	largeSet.BuildInto(largeKeys)
	idxBuf := make([]uint32, 0, batch)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("ExecuteKeysetPageInto", func() {
		page, _ = tbl.ExecuteKeysetPageInto(q, page[:0], &sc)
		if len(page) != 25 {
			panic("short page")
		}
	})
	check("CompositeKeySet_BuildInto_small", func() {
		smallSet.BuildInto(smallKeys)
	})
	check("CompositeKeySet_FilterBatch_small", func() {
		idxBuf = smallSet.FilterBatchInto(k1s, k2s, idxBuf[:0])
	})
	check("CompositeKeySet_FilterBatch_large", func() {
		idxBuf = largeSet.FilterBatchInto(k1s, k2s, idxBuf[:0])
	})
}

func BenchmarkKeysetAndBatchIN(b *testing.B) {
	// 256 chunks x 512 rows = 131,072 entities.
	tbl := makeEntitiesFixture(256, 512)
	q := KeysetQuery{
		Dir:             KeysetDesc,
		NullsLast:       true,
		HasTenantFilter: true,
		TenantID:        2,
		Limit:           50,
	}
	page := make([]KeysetRow, 0, 50)
	var sc KeysetScratch

	b.Run("KeysetPage_PrunedTop50", func(b *testing.B) {
		var st KeysetStats
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			page, st = tbl.ExecuteKeysetPageInto(q, page[:0], &sc)
		}
		b.ReportMetric(float64(st.ChunksPruned)/float64(st.ChunksTotal)*100, "pruned_%")
	})
	b.Run("KeysetPage_FullScanRef", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = fullScanKeysetReference(tbl, q)
		}
	})

	const batch = 16_384
	k1s := make([]int64, batch)
	k2s := make([]int64, batch)
	for i := range batch {
		k1s[i] = int64(i % 16)
		k2s[i] = int64((i * 7919) % 5000)
	}
	inSmall := make([]CompositeKey, 16)
	for i := range inSmall {
		inSmall[i] = CompositeKey{K1: int64(i % 8), K2: int64(i * 100)}
	}
	var setSmall CompositeKeySet
	setSmall.BuildInto(inSmall)
	idxBuf := make([]uint32, 0, batch)

	b.Run("BatchIN_16_BloomHash", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(batch * 16)
		b.ResetTimer()
		for range b.N {
			idxBuf = setSmall.FilterBatchInto(k1s, k2s, idxBuf[:0])
		}
	})
	refMap := make(map[CompositeKey]struct{}, len(inSmall))
	for _, k := range inSmall {
		refMap[k] = struct{}{}
	}
	b.Run("BatchIN_16_GoMapRef", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(batch * 16)
		b.ResetTimer()
		for range b.N {
			idxBuf = idxBuf[:0]
			for i := range batch {
				if _, ok := refMap[CompositeKey{K1: k1s[i], K2: k2s[i]}]; ok {
					idxBuf = append(idxBuf, uint32(i))
				}
			}
		}
	})
}
