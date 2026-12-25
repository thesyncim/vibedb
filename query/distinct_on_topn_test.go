package query

import (
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func makeTopNWorkload(numRows, numGroups int, includeNulls bool, seed uint64) []TopNInputRow {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	rows := make([]TopNInputRow, numRows)
	for i := range numRows {
		gNull := includeNulls && (i%97 == 0)
		var gk uint64
		if !gNull {
			gk = uint64(rng.IntN(numGroups)) + 1
		}
		sNull := includeNulls && (i%19 == 0)
		tNull := includeNulls && (i%13 == 0)
		rows[i] = TopNInputRow{
			GroupKey:  gk,
			GroupNull: gNull,
			Entry: TopNEntry{
				SortKey:    int64(rng.IntN(50)), // intentional ties
				TieBreaker: int64(rng.IntN(20)), // intentional ties
				RowID:      uint64(i),
				PayloadID:  uint64(i*7 + 3),
				SortNull:   sNull,
				TieNull:    tNull,
			},
		}
	}
	return rows
}

func assertTopNParity(t *testing.T, label string, rows []TopNInputRow, cfg GroupTopNConfig) {
	t.Helper()
	want := ReferenceDistinctOnTopN(rows, cfg, nil)
	op := NewGroupTopN(cfg)
	for i := range rows {
		r := rows[i]
		if r.GroupNull {
			op.ObserveNullGroup(r.Entry)
		} else {
			op.Observe(r.GroupKey, r.Entry)
		}
	}
	got := op.EmitInto(make([]TopNOutputRow, 0, len(want)))
	if len(got) != len(want) {
		t.Fatalf("%s: len(got)=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: row %d mismatch:\n got=%+v\nwant=%+v", label, i, got[i], want[i])
		}
	}
	// Verify O(1) Reset + second pass matches bit-for-bit.
	op.Reset()
	for i := range rows {
		r := rows[i]
		if r.GroupNull {
			op.ObserveNullGroup(r.Entry)
		} else {
			op.Observe(r.GroupKey, r.Entry)
		}
	}
	got2 := op.EmitInto(got[:0])
	if len(got2) != len(want) {
		t.Fatalf("%s (pass 2): len=%d want=%d", label, len(got2), len(want))
	}
	for i := range want {
		if got2[i] != want[i] {
			t.Fatalf("%s (pass 2): row %d mismatch", label, i)
		}
	}
}

func TestDistinctOnAndPerGroupTopNParity(t *testing.T) {
	rows := makeTopNWorkload(5000, 64, true, 42)
	// Generic relational schema patterns: entities/accounts/memberships/profiles.
	cases := []struct {
		name string
		cfg  GroupTopNConfig
	}{
		{
			name: "distinct_on_entities_last_event_desc_default_nulls",
			cfg:  GroupTopNConfig{LimitPerGroup: 1, Sort: TopNSortSpec{Desc: true}},
		},
		{
			name: "distinct_on_accounts_created_asc_nulls_first",
			cfg: GroupTopNConfig{
				LimitPerGroup: 1,
				Sort:          TopNSortSpec{Desc: false, NullsFirst: true, NullsExplicit: true},
			},
		},
		{
			name: "distinct_on_profiles_last_event_desc_nulls_last_tie_asc",
			cfg: GroupTopNConfig{
				LimitPerGroup: 1,
				Sort:          TopNSortSpec{Desc: true, NullsFirst: false, NullsExplicit: true},
				UseTieBreaker: true,
				Tie:           TopNSortSpec{Desc: false, NullsFirst: false, NullsExplicit: true},
			},
		},
		{
			name: "per_group_top3_memberships_desc_nulls_last_tie_desc_nulls_first",
			cfg: GroupTopNConfig{
				LimitPerGroup: 3,
				Sort:          TopNSortSpec{Desc: true, NullsFirst: false, NullsExplicit: true},
				UseTieBreaker: true,
				Tie:           TopNSortSpec{Desc: true, NullsFirst: true, NullsExplicit: true},
				GroupDesc:     true,
			},
		},
		{
			name: "per_group_top5_tenant_entities_asc_group_nulls_first",
			cfg: GroupTopNConfig{
				LimitPerGroup:    5,
				Sort:             TopNSortSpec{Desc: false},
				UseTieBreaker:    true,
				Tie:              TopNSortSpec{Desc: false},
				GroupNullsFirst:  true,
				GroupNullsExplic: true,
			},
		},
		{
			name: "per_group_top10_exceeds_small_partitions",
			cfg: GroupTopNConfig{
				LimitPerGroup: 10,
				Sort:          TopNSortSpec{Desc: true},
				UseTieBreaker: true,
				Tie:           TopNSortSpec{Desc: true},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertTopNParity(t, tc.name, rows, tc.cfg)
		})
	}
}

func TestDistinctOnAndPerGroupTopNWarmZeroAllocs(t *testing.T) {
	rows := makeTopNWorkload(4096, 128, true, 99)
	for _, limit := range []int{1, 5} {
		cfg := GroupTopNConfig{
			LimitPerGroup:  limit,
			Sort:           TopNSortSpec{Desc: true, NullsFirst: false, NullsExplicit: true},
			UseTieBreaker:  true,
			Tie:            TopNSortSpec{Desc: false, NullsFirst: false, NullsExplicit: true},
			ExpectedGroups: 128,
		}
		op := NewGroupTopN(cfg)
		out := make([]TopNOutputRow, 0, 129*limit)
		// Warmup once so table/heap slices are sized.
		for i := range rows {
			r := rows[i]
			if r.GroupNull {
				op.ObserveNullGroup(r.Entry)
			} else {
				op.Observe(r.GroupKey, r.Entry)
			}
		}
		out = op.EmitInto(out[:0])
		if len(out) == 0 {
			t.Fatal("expected output rows")
		}
		allocs := alloctest.PerRun(200, func() {
			op.Reset()
			for i := range rows {
				r := rows[i]
				if r.GroupNull {
					op.ObserveNullGroup(r.Entry)
				} else {
					op.Observe(r.GroupKey, r.Entry)
				}
			}
			out = op.EmitInto(out[:0])
		})
		if allocs != 0 {
			t.Fatalf("limit=%d warm allocs/run = %.2f, want 0", limit, allocs)
		}
	}
}

func TestDistinctOnAndTopNTableGrowthAndResetWrap(t *testing.T) {
	rows := makeTopNWorkload(2000, 300, true, 7)
	cfg := GroupTopNConfig{
		LimitPerGroup: 3,
		Sort:          TopNSortSpec{Desc: true},
		UseTieBreaker: true,
		Tie:           TopNSortSpec{Desc: true},
	}
	assertTopNParity(t, "dynamic_grow", rows, cfg)

	// Force generation counter wraparound cleanly.
	op := NewGroupTopN(GroupTopNConfig{LimitPerGroup: 1, ExpectedGroups: 32})
	op.gen = ^uint32(0)
	op.Observe(1, TopNEntry{SortKey: 100, RowID: 1})
	op.Reset()
	if op.gen != 1 || op.GroupCount() != 0 {
		t.Fatalf("wraparound reset failed: gen=%d count=%d", op.gen, op.GroupCount())
	}
	op.Observe(1, TopNEntry{SortKey: 5, RowID: 2})
	out := op.EmitInto(nil)
	if len(out) != 1 || out[0].Entry.SortKey != 5 {
		t.Fatalf("post-wrap emit mismatch: %+v", out)
	}
}

func BenchmarkDistinctOnStreamingVsSort(b *testing.B) {
	rows := makeTopNWorkload(50_000, 256, true, 123)
	cfg := GroupTopNConfig{
		LimitPerGroup:  1,
		Sort:           TopNSortSpec{Desc: true, NullsFirst: false, NullsExplicit: true},
		UseTieBreaker:  true,
		Tie:            TopNSortSpec{Desc: false},
		ExpectedGroups: 256,
	}
	b.Run("streaming_distinct_on", func(b *testing.B) {
		op := NewGroupTopN(cfg)
		out := make([]TopNOutputRow, 0, 512)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			op.Reset()
			for i := range rows {
				r := rows[i]
				if r.GroupNull {
					op.ObserveNullGroup(r.Entry)
				} else {
					op.Observe(r.GroupKey, r.Entry)
				}
			}
			out = op.EmitInto(out[:0])
		}
		if len(out) == 0 {
			b.Fatal("unreachable")
		}
	})
	b.Run("reference_full_sort", func(b *testing.B) {
		out := make([]TopNOutputRow, 0, 512)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out = ReferenceDistinctOnTopN(rows, cfg, out[:0])
		}
		if len(out) == 0 {
			b.Fatal("unreachable")
		}
	})
}

func BenchmarkPerGroupTop5StreamingVsSort(b *testing.B) {
	rows := makeTopNWorkload(50_000, 256, true, 456)
	cfg := GroupTopNConfig{
		LimitPerGroup:  5,
		Sort:           TopNSortSpec{Desc: true, NullsFirst: false, NullsExplicit: true},
		UseTieBreaker:  true,
		Tie:            TopNSortSpec{Desc: false},
		ExpectedGroups: 256,
	}
	b.Run("streaming_top5", func(b *testing.B) {
		op := NewGroupTopN(cfg)
		out := make([]TopNOutputRow, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			op.Reset()
			for i := range rows {
				r := rows[i]
				if r.GroupNull {
					op.ObserveNullGroup(r.Entry)
				} else {
					op.Observe(r.GroupKey, r.Entry)
				}
			}
			out = op.EmitInto(out[:0])
		}
		if len(out) == 0 {
			b.Fatal("unreachable")
		}
	})
	b.Run("reference_full_sort", func(b *testing.B) {
		out := make([]TopNOutputRow, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out = ReferenceDistinctOnTopN(rows, cfg, out[:0])
		}
		if len(out) == 0 {
			b.Fatal("unreachable")
		}
	})
}
