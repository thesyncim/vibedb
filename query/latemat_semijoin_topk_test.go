package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// naiveJoinedRow materializes full row state upfront to serve as an exact SQL
// parity oracle and benchmark baseline for full row-join + filter + sort.
type naiveJoinedRow struct {
	rowID       uint32
	entityID    uint64
	tenantID    uint32
	kind        uint16
	attrBits    uint64
	attrPairs   []AttrPair
	disabled    *bool
	hidden      *bool
	deleted     *bool
	lastEventAt *int64
	createdAt   *int64
	sortValid   bool
	sortEventAt int64
	payload     EntityPayload
}

func naiveOptBool(valid, val []uint64, row uint32) *bool {
	if valid != nil && !entityBitIsSet(valid, row) {
		return nil
	}
	b := entityBitIsSet(val, row)
	return &b
}

func naiveOptInt64(valid []uint64, vals []int64, row uint32) *int64 {
	if int(row) >= len(vals) {
		return nil
	}
	if valid != nil && !entityBitIsSet(valid, row) {
		return nil
	}
	v := vals[row]
	return &v
}

func naiveFullRowJoinFilterSort(
	entities *EntityColumns,
	candidateRows []uint32,
	q SemiJoinTopKQuery,
) []MaterializedEntity {
	if entities == nil || len(candidateRows) == 0 || q.Limit <= 0 {
		return nil
	}
	offset := max(0, q.Offset)
	seen := make(map[uint32]struct{})
	joined := make([]naiveJoinedRow, 0, len(candidateRows))
	for _, row := range candidateRows {
		if int(row) >= entities.RowCount {
			continue
		}
		if q.Deduplicate {
			if _, dup := seen[row]; dup {
				continue
			}
			seen[row] = struct{}{}
		}
		var pairs []AttrPair
		if int(row)+1 < len(entities.AttrKVOffs) {
			pairs = slices.Clone(entities.AttrKVData[entities.AttrKVOffs[row]:entities.AttrKVOffs[row+1]])
		}
		jr := naiveJoinedRow{
			rowID:       row,
			entityID:    entities.EntityID[row],
			tenantID:    entities.TenantID[row],
			kind:        entities.Kind[row],
			attrBits:    entities.AttrBits[row],
			attrPairs:   pairs,
			disabled:    naiveOptBool(entities.DisabledValid, entities.DisabledTrue, row),
			hidden:      naiveOptBool(entities.HiddenValid, entities.HiddenTrue, row),
			deleted:     naiveOptBool(entities.DeletedValid, entities.DeletedTrue, row),
			lastEventAt: naiveOptInt64(entities.LastEventAtValid, entities.LastEventAt, row),
			createdAt:   naiveOptInt64(entities.CreatedAtValid, entities.CreatedAt, row),
		}
		if int(row) < len(entities.Payload) {
			jr.payload = entities.Payload[row]
		}
		if jr.tenantID != q.TenantID {
			continue
		}
		if q.HasKind && jr.kind != q.Kind {
			continue
		}
		if q.RequireNotDisabled && jr.disabled != nil && *jr.disabled {
			continue
		}
		if q.RequireNotHidden && jr.hidden != nil && *jr.hidden {
			continue
		}
		if q.RequireNotDeleted && jr.deleted != nil && *jr.deleted {
			continue
		}
		if (jr.attrBits & q.RequiredAttrBits) != q.RequiredAttrBits {
			continue
		}
		if len(q.RequiredAttrPairs) > 0 {
			allFound := true
			for _, req := range q.RequiredAttrPairs {
				if !slices.Contains(jr.attrPairs, req) {
					allFound = false
					break
				}
			}
			if !allFound {
				continue
			}
		}
		// Exact SQL GREATEST(last_event_at, created_at).
		switch {
		case jr.lastEventAt != nil && jr.createdAt != nil:
			jr.sortValid = true
			jr.sortEventAt = max(*jr.lastEventAt, *jr.createdAt)
		case jr.lastEventAt != nil:
			jr.sortValid = true
			jr.sortEventAt = *jr.lastEventAt
		case jr.createdAt != nil:
			jr.sortValid = true
			jr.sortEventAt = *jr.createdAt
		}
		joined = append(joined, jr)
	}
	slices.SortFunc(joined, func(a, b naiveJoinedRow) int {
		if a.sortValid != b.sortValid {
			if a.sortValid {
				return -1
			}
			return 1
		}
		if a.sortValid && a.sortEventAt != b.sortEventAt {
			if a.sortEventAt > b.sortEventAt {
				return -1
			}
			return 1
		}
		if a.entityID < b.entityID {
			return -1
		}
		if a.entityID > b.entityID {
			return 1
		}
		return 0
	})
	if len(joined) <= offset {
		return nil
	}
	end := min(len(joined), offset+q.Limit)
	out := make([]MaterializedEntity, end-offset)
	for i := offset; i < end; i++ {
		jr := joined[i]
		out[i-offset] = MaterializedEntity{
			RowID:       jr.rowID,
			EntityID:    jr.entityID,
			TenantID:    jr.tenantID,
			Kind:        jr.kind,
			SortValid:   jr.sortValid,
			SortEventAt: jr.sortEventAt,
			Payload:     jr.payload,
		}
	}
	return out
}

func makeSyntheticEntitiesAndMemberships(
	entityCount, memberCount int,
	seed uint64,
) (*EntityColumns, *MembershipIndex, []uint32) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	words := (entityCount + 63) / 64

	e := &EntityColumns{
		RowCount:         entityCount,
		EntityID:         make([]uint64, entityCount),
		TenantID:         make([]uint32, entityCount),
		Kind:             make([]uint16, entityCount),
		AttrBits:         make([]uint64, entityCount),
		AttrKVOffs:       make([]uint32, entityCount+1),
		AttrKVData:       make([]AttrPair, 0, entityCount*2),
		DisabledValid:    make([]uint64, words),
		DisabledTrue:     make([]uint64, words),
		HiddenValid:      make([]uint64, words),
		HiddenTrue:       make([]uint64, words),
		DeletedValid:     make([]uint64, words),
		DeletedTrue:      make([]uint64, words),
		LastEventAt:      make([]int64, entityCount),
		LastEventAtValid: make([]uint64, words),
		CreatedAt:        make([]int64, entityCount),
		CreatedAtValid:   make([]uint64, words),
		Payload:          make([]EntityPayload, entityCount),
	}

	for r := range entityCount {
		e.EntityID[r] = uint64(10_000 + r)
		// 90% tenant 1, 10% tenant 2 for realistic multi-tenant isolation checks.
		if r%10 == 0 {
			e.TenantID[r] = 2
		} else {
			e.TenantID[r] = 1
		}
		e.Kind[r] = uint16(r % 4)
		e.AttrBits[r] = uint64(rng.Uint32() & 0xFF)
		if r%3 == 0 {
			e.AttrBits[r] |= 1 << 0
		}
		if r%5 == 0 {
			e.AttrBits[r] |= 1 << 1
		}

		// Two sorted KV pairs per entity.
		e.AttrKVOffs[r] = uint32(len(e.AttrKVData))
		e.AttrKVData = append(e.AttrKVData,
			AttrPair{Key: 1, Val: uint32(r % 8)},
			AttrPair{Key: 2, Val: uint32(r % 3)},
		)

		// Mix of false, true, and NULL for disabled, hidden, deleted.
		switch r % 7 {
		case 0: // NULL
		case 1: // true
			SetBit(e.DisabledValid, r)
			SetBit(e.DisabledTrue, r)
		default: // false
			SetBit(e.DisabledValid, r)
		}
		switch r % 9 {
		case 0: // NULL
		case 2: // true
			SetBit(e.HiddenValid, r)
			SetBit(e.HiddenTrue, r)
		default: // false
			SetBit(e.HiddenValid, r)
		}
		switch r % 13 {
		case 0: // NULL
		case 3: // true (soft deleted)
			SetBit(e.DeletedValid, r)
			SetBit(e.DeletedTrue, r)
		default: // false
			SetBit(e.DeletedValid, r)
		}

		// Exercise all 4 GREATEST NULL combinations plus ties.
		switch r % 11 {
		case 0:
			// both NULL
		case 1:
			// only last_event_at non-null
			SetBit(e.LastEventAtValid, r)
			e.LastEventAt[r] = int64(rng.IntN(1_000_000))
		case 2:
			// only created_at non-null
			SetBit(e.CreatedAtValid, r)
			e.CreatedAt[r] = int64(rng.IntN(1_000_000))
		case 3:
			// intentional timestamp ties
			SetBit(e.LastEventAtValid, r)
			SetBit(e.CreatedAtValid, r)
			e.LastEventAt[r] = 500_000
			e.CreatedAt[r] = 400_000
		default:
			SetBit(e.LastEventAtValid, r)
			SetBit(e.CreatedAtValid, r)
			e.LastEventAt[r] = int64(rng.IntN(1_000_000))
			e.CreatedAt[r] = int64(rng.IntN(1_000_000))
		}
		e.Payload[r] = EntityPayload{
			Title:    fmt.Sprintf("entity-%d", r),
			Metadata: "compact-payload",
			Region:   "us-east-1",
			Score:    float64(r%100) * 0.5,
			Extra0:   uint64(r),
			Extra1:   uint64(r) * 3,
		}
	}
	e.AttrKVOffs[entityCount] = uint32(len(e.AttrKVData))

	// Build power-user membership slice with shuffled entityRowIDs.
	perm := rng.Perm(entityCount)
	if memberCount > entityCount {
		memberCount = entityCount
	}
	entries := make([]MembershipEntry, memberCount)
	candRows := make([]uint32, memberCount)
	for i := range memberCount {
		rowID := uint32(perm[i])
		candRows[i] = rowID
		entries[i] = MembershipEntry{
			TenantID:    1,
			AccountID:   42,
			EntityRowID: rowID,
		}
	}
	return e, BuildMembershipIndex(entries), candRows
}

func assertMaterializedEntitiesEqual(t *testing.T, label string, got, want []MaterializedEntity) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s len mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s row %d mismatch:\n  got =%+v\n  want=%+v", label, i, got[i], want[i])
		}
	}
}

func TestLateMatSemiJoinTopKParityAndEdgeCases(t *testing.T) {
	entities, idx, cand := makeSyntheticEntitiesAndMemberships(2048, 800, 12345)
	var sc SemiJoinTopKScratch

	// Verify CSR MembershipIndex lookup.
	lookedUp := idx.Lookup(1, 42)
	if len(lookedUp) != len(cand) {
		t.Fatalf("MembershipIndex lookup len=%d want=%d", len(lookedUp), len(cand))
	}
	if got := idx.Lookup(2, 42); len(got) != 0 {
		t.Fatalf("expected tenant isolation empty result, got %d rows", len(got))
	}

	// Deterministic edge-case matrix.
	cases := []struct {
		name string
		rows []uint32
		q    SemiJoinTopKQuery
	}{
		{
			name: "empty_candidates",
			rows: nil,
			q:    SemiJoinTopKQuery{TenantID: 1, Limit: 10},
		},
		{
			name: "zero_limit",
			rows: cand,
			q:    SemiJoinTopKQuery{TenantID: 1, Limit: 0},
		},
		{
			name: "offset_beyond_matches",
			rows: cand[:50],
			q:    SemiJoinTopKQuery{TenantID: 1, HasKind: true, Kind: 1, Limit: 10, Offset: 1000},
		},
		{
			name: "is_not_true_3vl_and_greatest_nulls",
			rows: cand,
			q: SemiJoinTopKQuery{
				TenantID:           1,
				RequireNotDisabled: true,
				RequireNotHidden:   true,
				RequireNotDeleted:  true,
				Limit:              30,
			},
		},
		{
			name: "kind_and_attr_bits_and_pairs_with_offset",
			rows: cand,
			q: SemiJoinTopKQuery{
				TenantID:           1,
				HasKind:            true,
				Kind:               2,
				RequiredAttrBits:   1 << 0,
				RequiredAttrPairs:  []AttrPair{{Key: 1, Val: 2}, {Key: 2, Val: 2}},
				RequireNotDisabled: true,
				RequireNotHidden:   true,
				RequireNotDeleted:  true,
				Limit:              15,
				Offset:             7,
			},
		},
		{
			name: "duplicates_and_oob_rowids",
			rows: append(append(slices.Clone(cand[:200]), cand[:200]...), uint32(999_999)),
			q: SemiJoinTopKQuery{
				TenantID:           1,
				RequireNotDisabled: true,
				RequireNotHidden:   true,
				Deduplicate:        true,
				Limit:              25,
				Offset:             3,
			},
		},
		{
			name: "limit_exceeds_matches",
			rows: cand[:30],
			q: SemiJoinTopKQuery{
				TenantID:           1,
				HasKind:            true,
				Kind:               0,
				RequireNotDisabled: true,
				RequireNotHidden:   true,
				Limit:              500,
			},
		},
	}

	for _, tc := range cases {
		want := naiveFullRowJoinFilterSort(entities, tc.rows, tc.q)
		got := LateMatSemiJoinTopK(entities, tc.rows, tc.q, &sc)
		assertMaterializedEntitiesEqual(t, tc.name, got, want)
	}

	// Verify 500 randomized queries match naive full row-join + filter + sort identically.
	rng := rand.New(rand.NewPCG(777, 888))
	for i := range 500 {
		subLen := rng.IntN(len(cand) + 1)
		q := SemiJoinTopKQuery{
			TenantID:           uint32(1 + rng.IntN(2)),
			HasKind:            rng.IntN(2) == 0,
			Kind:               uint16(rng.IntN(4)),
			RequireNotDisabled: rng.IntN(2) == 0,
			RequireNotHidden:   rng.IntN(2) == 0,
			RequireNotDeleted:  rng.IntN(2) == 0,
			Deduplicate:        rng.IntN(2) == 0,
			Limit:              rng.IntN(40),
			Offset:             rng.IntN(25),
		}
		if rng.IntN(2) == 0 {
			q.RequiredAttrBits = uint64(1 << uint(rng.IntN(2)))
		}
		if rng.IntN(3) == 0 {
			q.RequiredAttrPairs = []AttrPair{{Key: 1, Val: uint32(rng.IntN(8))}}
		}
		rows := cand[:subLen]
		if q.Deduplicate && subLen > 10 {
			rows = append(slices.Clone(rows), rows[:10]...)
		}
		want := naiveFullRowJoinFilterSort(entities, rows, q)
		got := LateMatSemiJoinTopK(entities, rows, q, &sc)
		assertMaterializedEntitiesEqual(t, fmt.Sprintf("rand_%d", i), got, want)
	}
}

func TestLateMatSemiJoinTopKZeroAllocs(t *testing.T) {
	entities, idx, _ := makeSyntheticEntitiesAndMemberships(50_000, 10_000, 2026)
	var sc SemiJoinTopKScratch

	qNoDup := SemiJoinTopKQuery{
		TenantID:           1,
		HasKind:            true,
		Kind:               1,
		RequiredAttrBits:   1 << 0,
		RequireNotDisabled: true,
		RequireNotHidden:   true,
		RequireNotDeleted:  true,
		Limit:              30,
	}
	// Warm scratch.
	_ = LookupAndLateMatSemiJoinTopK(entities, idx, 42, qNoDup, &sc)
	allocs := alloctest.PerRun(200, func() {
		res := LookupAndLateMatSemiJoinTopK(entities, idx, 42, qNoDup, &sc)
		if len(res) != 30 {
			t.Fatalf("unexpected len %d", len(res))
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run warm (no dedup), got %.2f", allocs)
	}

	qDedup := qNoDup
	qDedup.Deduplicate = true
	qDedup.RequiredAttrPairs = []AttrPair{{Key: 1, Val: 1}}
	qDedup.Offset = 5
	_ = LookupAndLateMatSemiJoinTopK(entities, idx, 42, qDedup, &sc)
	allocsDedup := alloctest.PerRun(200, func() {
		_ = LookupAndLateMatSemiJoinTopK(entities, idx, 42, qDedup, &sc)
	})
	if allocsDedup != 0 {
		t.Fatalf("expected 0 allocs/run warm (dedup+pairs+offset), got %.2f", allocsDedup)
	}
}

func BenchmarkLateMatSemiJoinTopK(b *testing.B) {
	// Power-user benchmark: 50,000 memberships across 500,000 entities, LIMIT 30.
	const (
		entityCount = 500_000
		memberCount = 50_000
	)
	entities, idx, cand := makeSyntheticEntitiesAndMemberships(entityCount, memberCount, 314159)
	q := SemiJoinTopKQuery{
		TenantID:           1,
		HasKind:            true,
		Kind:               1,
		RequiredAttrBits:   1 << 0,
		RequireNotDisabled: true,
		RequireNotHidden:   true,
		RequireNotDeleted:  true,
		Limit:              30,
	}

	b.Run("latemat_50k_of_500k_limit30", func(b *testing.B) {
		var sc SemiJoinTopKScratch
		_ = LookupAndLateMatSemiJoinTopK(entities, idx, 42, q, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res := LookupAndLateMatSemiJoinTopK(entities, idx, 42, q, &sc)
			if len(res) != 30 {
				b.Fatalf("len=%d", len(res))
			}
		}
	})

	b.Run("latemat_dedup_pairs_50k_of_500k_limit30", func(b *testing.B) {
		qd := q
		qd.Deduplicate = true
		qd.RequiredAttrPairs = []AttrPair{{Key: 1, Val: 1}}
		var sc SemiJoinTopKScratch
		_ = LookupAndLateMatSemiJoinTopK(entities, idx, 42, qd, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res := LookupAndLateMatSemiJoinTopK(entities, idx, 42, qd, &sc)
			if len(res) != 30 {
				b.Fatalf("len=%d", len(res))
			}
		}
	})

	b.Run("naive_full_join_sort_50k_of_500k_limit30", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res := naiveFullRowJoinFilterSort(entities, cand, q)
			if len(res) != 30 {
				b.Fatalf("len=%d", len(res))
			}
		}
	})

	b.Run("latemat_selective_100_of_500k_limit30", func(b *testing.B) {
		var sc SemiJoinTopKScratch
		sub := cand[:100]
		_ = LateMatSemiJoinTopK(entities, sub, q, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = LateMatSemiJoinTopK(entities, sub, q, &sc)
		}
	})
}
