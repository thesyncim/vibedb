package gateway

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
)

func buildSortedEntityShards(numShards, rowsPerShard int, desc bool) []DistShardRows {
	shards := make([]DistShardRows, numShards)
	for s := range numShards {
		rows := make([]DistRow, rowsPerShard)
		// Stagger watermark windows so trailing shards are prunable by zone map.
		base := int64((numShards - s) * 100000)
		for i := range rowsPerShard {
			ts := base - int64(i*17)
			if !desc {
				ts = int64(s*100000 + i*17)
			}
			rows[i] = DistRow{
				Key:          int64(s*rowsPerShard + i),
				SortKey:      ts,
				PartitionKey: int64((s*rowsPerShard + i) % 128),
				Payload:      int64(s*1000 + i),
			}
		}
		minS, maxS := rows[0].SortKey, rows[0].SortKey
		for i := 1; i < len(rows); i++ {
			if rows[i].SortKey < minS {
				minS = rows[i].SortKey
			}
			if rows[i].SortKey > maxS {
				maxS = rows[i].SortKey
			}
		}
		shards[s] = DistShardRows{
			Zone: DistShardZoneMap{
				ShardID:    s,
				MinSort:    minS,
				MaxSort:    maxS,
				RowCount:   len(rows),
				SortedDesc: desc,
			},
			Rows: rows,
		}
	}
	return shards
}

func refCentralTopK(shards []DistShardRows, limit int, desc bool) []DistRow {
	var all []DistRow
	for _, sh := range shards {
		all = append(all, sh.Rows...)
	}
	slices.SortFunc(all, func(a, b DistRow) int {
		if distSortBefore(a, b, desc) {
			return -1
		}
		if distSortBefore(b, a, desc) {
			return 1
		}
		return 0
	})
	if limit < len(all) {
		all = all[:limit]
	}
	return all
}

func TestDistTopKMergeParityPruningAndZeroAlloc(t *testing.T) {
	for _, desc := range []bool{true, false} {
		shards := buildSortedEntityShards(16, 256, desc)
		// Inject NULL sort keys at the tail of one shard to verify NULLS LAST.
		shards[3].Rows[len(shards[3].Rows)-1].NullSort = true
		shards[3].Zone.HasNullSort = true

		merger := NewDistTopKMerge(16, 64)
		got, rep := merger.Execute(shards, 50, desc)
		want := refCentralTopK(shards, 50, desc)

		if len(got) != len(want) {
			t.Fatalf("desc=%v len=%d want=%d", desc, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("desc=%v row[%d]=%+v want=%+v", desc, i, got[i], want[i])
			}
		}
		if rep.ShardsPruned < 14 {
			t.Fatalf("desc=%v expected >=14 pruned shards, got %+v", desc, rep)
		}
		if rep.WireBytesSaved <= 0 || rep.WireSavedPct < 80 {
			t.Fatalf("desc=%v expected >80%% wire savings, got %+v", desc, rep)
		}

		// Warm 0.00 allocs/run check including EXPLAIN FormatInto.
		explainBuf := make([]byte, 0, 256)
		allocs := testing.AllocsPerRun(50, func() {
			_, r := merger.Execute(shards, 50, desc)
			explainBuf = r.FormatInto(explainBuf[:0])
		})
		if allocs != 0 {
			t.Fatalf("desc=%v DistTopKMerge warm allocs=%.2f, want 0", desc, allocs)
		}
		if !bytes.Contains(explainBuf, []byte("strategy=ZonePrunedLoserTree")) {
			t.Fatalf("missing strategy in explain: %s", explainBuf)
		}
	}

	// Overlapping shards with ties on SortKey must still match centralized reference.
	rng := rand.New(rand.NewPCG(7, 42))
	shards := make([]DistShardRows, 8)
	for s := range 8 {
		rows := make([]DistRow, 64)
		for i := range 64 {
			rows[i] = DistRow{
				Key:     int64(s*100 + rng.IntN(200)),
				SortKey: int64(rng.IntN(20)),
				Payload: int64(s*1000 + i),
			}
		}
		slices.SortFunc(rows, func(a, b DistRow) int {
			if distSortBefore(a, b, true) {
				return -1
			}
			if distSortBefore(b, a, true) {
				return 1
			}
			return 0
		})
		shards[s] = DistShardRows{
			Zone: DistShardZoneMap{
				ShardID:    s,
				MinSort:    rows[len(rows)-1].SortKey,
				MaxSort:    rows[0].SortKey,
				RowCount:   len(rows),
				SortedDesc: true,
			},
			Rows: rows,
		}
	}
	merger := NewDistTopKMerge(8, 40)
	got, _ := merger.Execute(shards, 40, true)
	want := refCentralTopK(shards, 40, true)
	if !slices.Equal(got, want) {
		t.Fatalf("overlapping tie-break mismatch:\ngot=%v\nwant=%v", got[:5], want[:5])
	}
}

func refSemiAntiJoin(leftShards, rightShards []DistShardRows, params DistSemiJoinParams) []DistRow {
	rSet := make(map[int64]struct{})
	rHasNull := false
	for _, sh := range rightShards {
		for _, r := range sh.Rows {
			if r.NullKey {
				rHasNull = true
				continue
			}
			rSet[r.Key] = struct{}{}
		}
	}
	if params.Kind == DistJoinAnti && params.NullSafeNotIn && rHasNull {
		return nil
	}
	var out []DistRow
	for _, sh := range leftShards {
		for _, l := range sh.Rows {
			if l.NullKey {
				if params.Kind == DistJoinAnti && !params.NullSafeNotIn {
					out = append(out, l)
				}
				continue
			}
			_, ok := rSet[l.Key]
			if (params.Kind == DistJoinSemi && ok) || (params.Kind == DistJoinAnti && !ok) {
				out = append(out, l)
			}
		}
	}
	slices.SortFunc(out, func(a, b DistRow) int {
		if a.Payload != b.Payload {
			if a.Payload < b.Payload {
				return -1
			}
			return 1
		}
		return 0
	})
	return out
}

func TestDistSemiAntiJoinStrategiesAnd3VLNulls(t *testing.T) {
	leftShards := make([]DistShardRows, 4)
	rightShards := make([]DistShardRows, 4)
	for s := range 4 {
		var ls, rs []DistRow
		for i := range 25 {
			k := int64(s*25 + i)
			ls = append(ls, DistRow{Key: k, Payload: k})
			if i%3 == 0 {
				rs = append(rs, DistRow{Key: k, Payload: k})
			}
			// Duplicate right keys must NOT duplicate left rows in semi-join.
			if i%6 == 0 {
				rs = append(rs, DistRow{Key: k, Payload: k + 10000})
			}
		}
		// Inject NULL key on left shard 0.
		if s == 0 {
			ls = append(ls, DistRow{Key: 999, NullKey: true, Payload: 99999})
		}
		leftShards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(ls), IsColocated: true}, Rows: ls}
		rightShards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(rs), IsColocated: true}, Rows: rs}
	}

	op := NewDistSemiAntiJoin(128, 8, 256)
	strategies := []DistJoinStrategy{DistJoinCoLocated, DistJoinBroadcastBitmap, DistJoinRepartitionHash}
	cases := []struct {
		name      string
		kind      DistSemiJoinKind
		nullSafe  bool
		rightNull bool
	}{
		{"Semi_NoRightNull", DistJoinSemi, false, false},
		{"Anti_NotExists_NoRightNull", DistJoinAnti, false, false},
		{"Anti_NotIn_NoRightNull", DistJoinAnti, true, false},
		{"Semi_WithRightNull", DistJoinSemi, false, true},
		{"Anti_NotExists_WithRightNull", DistJoinAnti, false, true},
		{"Anti_NotIn_WithRightNull_3VL", DistJoinAnti, true, true},
	}

	for _, tc := range cases {
		rs := make([]DistShardRows, len(rightShards))
		copy(rs, rightShards)
		if tc.rightNull {
			rs[2].Rows = append(slices.Clone(rs[2].Rows), DistRow{Key: -1, NullKey: true, Payload: 77777})
		}
		for _, strat := range strategies {
			params := DistSemiJoinParams{
				Kind:          tc.kind,
				NullSafeNotIn: tc.nullSafe,
				IsColocated:   strat == DistJoinCoLocated,
				ForceStrategy: strat,
			}
			got, rep := op.Execute(leftShards, rs, params)
			gotSorted := slices.Clone(got)
			slices.SortFunc(gotSorted, func(a, b DistRow) int {
				if a.Payload != b.Payload {
					if a.Payload < b.Payload {
						return -1
					}
					return 1
				}
				return 0
			})
			want := refSemiAntiJoin(leftShards, rs, params)
			if !slices.Equal(gotSorted, want) {
				t.Fatalf("%s/%s mismatch: got=%d want=%d", tc.name, strat, len(gotSorted), len(want))
			}
			if tc.name == "Anti_NotIn_WithRightNull_3VL" && len(gotSorted) != 0 {
				t.Fatalf("SQL 3VL NOT IN with right NULL must return 0 rows, got %d", len(gotSorted))
			}
			if rep.Strategy != strat.String() {
				t.Fatalf("explain strategy=%q want=%q", rep.Strategy, strat.String())
			}
		}
	}

	// Verify auto cost selector chooses CoLocated when IsColocated=true,
	// BroadcastBitmap for small right, and RepartitionHash for large non-colocated right.
	if got := op.ChooseStrategy(leftShards, rightShards, DistSemiJoinParams{IsColocated: true}); got != DistJoinCoLocated {
		t.Fatalf("auto colocated = %s", got)
	}
	if got := op.ChooseStrategy(leftShards, rightShards, DistSemiJoinParams{}); got != DistJoinBroadcastBitmap {
		t.Fatalf("auto small right = %s", got)
	}
	bigRight := make([]DistShardRows, 8)
	bigLeft := make([]DistShardRows, 8)
	for s := range 8 {
		bigLeft[s] = DistShardRows{Rows: make([]DistRow, 1000)}
		bigRight[s] = DistShardRows{Rows: make([]DistRow, 1000)}
	}
	if got := op.ChooseStrategy(bigLeft, bigRight, DistSemiJoinParams{BroadcastThresholdRows: 100}); got != DistJoinRepartitionHash {
		t.Fatalf("auto large right = %s", got)
	}

	// Warm 0.00 allocs/run check across all 3 strategies.
	for _, strat := range strategies {
		params := DistSemiJoinParams{Kind: DistJoinSemi, IsColocated: strat == DistJoinCoLocated, ForceStrategy: strat}
		op.Execute(leftShards, rightShards, params)
		allocs := testing.AllocsPerRun(50, func() {
			_, _ = op.Execute(leftShards, rightShards, params)
		})
		if allocs != 0 {
			t.Fatalf("DistSemiAntiJoin/%s warm allocs=%.2f, want 0", strat, allocs)
		}
	}
}

func refPartitionTopN(shards []DistShardRows, topN int, desc bool) []DistRow {
	groups := make(map[int64][]DistRow)
	for _, sh := range shards {
		for _, r := range sh.Rows {
			groups[r.PartitionKey] = append(groups[r.PartitionKey], r)
		}
	}
	var out []DistRow
	for _, rows := range groups {
		slices.SortFunc(rows, func(a, b DistRow) int {
			if distSortBefore(a, b, desc) {
				return -1
			}
			if distSortBefore(b, a, desc) {
				return 1
			}
			return 0
		})
		if topN < len(rows) {
			rows = rows[:topN]
		}
		out = append(out, rows...)
	}
	slices.SortFunc(out, func(a, b DistRow) int {
		if a.PartitionKey != b.PartitionKey {
			if a.PartitionKey < b.PartitionKey {
				return -1
			}
			return 1
		}
		if distSortBefore(a, b, desc) {
			return -1
		}
		if distSortBefore(b, a, desc) {
			return 1
		}
		return 0
	})
	return out
}

func TestDistPartitionTopNParityAndZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 101))
	shards := make([]DistShardRows, 8)
	for s := range 8 {
		rows := make([]DistRow, 128)
		for i := range 128 {
			rows[i] = DistRow{
				Key:          int64(s*1000 + i),
				PartitionKey: int64(rng.IntN(24)), // tenant_id / entity_id partition
				SortKey:      int64(rng.IntN(10000)),
				NullSort:     rng.IntN(15) == 0,
				Payload:      int64(i),
			}
		}
		shards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(rows)}, Rows: rows}
	}

	op := NewDistPartitionTopN(64, 3)
	for _, tc := range []struct {
		topN int
		desc bool
	}{
		{1, true},  // DISTINCT ON ... DESC
		{1, false}, // DISTINCT ON ... ASC
		{3, true},  // PARTITION BY ... Top-3 DESC
	} {
		got, rep := op.Execute(shards, tc.topN, tc.desc)
		want := refPartitionTopN(shards, tc.topN, tc.desc)
		if !slices.Equal(got, want) {
			t.Fatalf("topN=%d desc=%v mismatch: got=%d want=%d", tc.topN, tc.desc, len(got), len(want))
		}
		if rep.WireBytesSaved <= 0 {
			t.Fatalf("topN=%d desc=%v expected wire savings, got %+v", tc.topN, tc.desc, rep)
		}
		op.Execute(shards, tc.topN, tc.desc)
		allocs := testing.AllocsPerRun(50, func() {
			_, _ = op.Execute(shards, tc.topN, tc.desc)
		})
		if allocs != 0 {
			t.Fatalf("DistPartitionTopN(topN=%d, desc=%v) warm allocs=%.2f, want 0", tc.topN, tc.desc, allocs)
		}
	}
}

// ============================================================================
// Benchmarks
// ============================================================================

func BenchmarkDistTopKMerge(b *testing.B) {
	shards := buildSortedEntityShards(32, 1024, true) // 32 shards * 1,024 rows = 32,768 rows
	merger := NewDistTopKMerge(32, 100)
	var rep DistExplainReport

	b.Run("ZonePrunedLoserTree_32shards_K100", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, rep = merger.Execute(shards, 100, true)
		}
		b.ReportMetric(rep.WireSavedPct, "wire_saved%")
		b.ReportMetric(float64(rep.ShardsPruned), "pruned_shards")
	})

	b.Run("CentralizedFullSort_32k", func(b *testing.B) {
		all := make([]DistRow, 0, 32768)
		for _, sh := range shards {
			all = append(all, sh.Rows...)
		}
		work := make([]DistRow, len(all))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			copy(work, all)
			slices.SortFunc(work, func(a, b DistRow) int {
				if distSortBefore(a, b, true) {
					return -1
				}
				if distSortBefore(b, a, true) {
					return 1
				}
				return 0
			})
		}
	})
}

func BenchmarkDistSemiAntiJoin(b *testing.B) {
	leftShards := make([]DistShardRows, 8)
	rightShards := make([]DistShardRows, 8)
	for s := range 8 {
		ls := make([]DistRow, 2048)
		rs := make([]DistRow, 128)
		for i := range ls {
			ls[i] = DistRow{Key: int64(s*2048 + i), Payload: int64(i)}
		}
		for i := range rs {
			rs[i] = DistRow{Key: int64(s*2048 + i*16), Payload: int64(i)}
		}
		leftShards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(ls), IsColocated: true}, Rows: ls}
		rightShards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(rs), IsColocated: true}, Rows: rs}
	}
	op := NewDistSemiAntiJoin(2048, 16, 4096)

	for _, strat := range []DistJoinStrategy{DistJoinCoLocated, DistJoinBroadcastBitmap, DistJoinRepartitionHash} {
		params := DistSemiJoinParams{Kind: DistJoinSemi, IsColocated: strat == DistJoinCoLocated, ForceStrategy: strat}
		op.Execute(leftShards, rightShards, params)
		b.Run(strat.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var rep DistExplainReport
			for range b.N {
				_, rep = op.Execute(leftShards, rightShards, params)
			}
			b.ReportMetric(rep.WireSavedPct, "wire_saved%")
		})
	}
}

func BenchmarkDistPartitionTopN(b *testing.B) {
	rng := rand.New(rand.NewPCG(13, 37))
	shards := make([]DistShardRows, 16)
	for s := range 16 {
		rows := make([]DistRow, 1024)
		for i := range 1024 {
			rows[i] = DistRow{
				Key:          int64(s*1024 + i),
				PartitionKey: int64(rng.IntN(64)),
				SortKey:      int64(rng.IntN(100000)),
				Payload:      int64(i),
			}
		}
		shards[s] = DistShardRows{Zone: DistShardZoneMap{ShardID: s, RowCount: len(rows)}, Rows: rows}
	}
	op := NewDistPartitionTopN(128, 3)
	op.Execute(shards, 3, true)
	b.ReportAllocs()
	b.ResetTimer()
	var rep DistExplainReport
	for range b.N {
		_, rep = op.Execute(shards, 3, true)
	}
	b.ReportMetric(rep.WireSavedPct, "wire_saved%")
}
