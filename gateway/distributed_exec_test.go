package gateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type topKMockTransport struct {
	mu           sync.Mutex
	shards       map[distribution.ShardID]*shardservice.ShardResponse
	seenSQL      []string
	rowsReturned int64
	wireBytes    int64
}

func (m *topKMockTransport) Do(_ context.Context, _ string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seenSQL = append(m.seenSQL, req.SQL)
	full := m.shards[req.Shard]
	if full == nil {
		return nil, fmt.Errorf("unknown shard %q", req.Shard)
	}
	rows := full.Rows
	if stmt, err := sqlast.Parse(req.SQL); err == nil && stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandNumber {
		if lim, ok := parseLimitUint31([]byte(stmt.Limit.Text)); ok && lim < rows.Len() {
			rows = rows.Slice(0, lim)
		}
	}
	m.rowsReturned += int64(rows.Len())
	m.wireBytes += int64(rows.Len() * 24)
	return &shardservice.ShardResponse{
		Kind:    shardservice.ResponseRows,
		Columns: full.Columns,
		Rows:    rows,
	}, nil
}

func (m *topKMockTransport) DoBatches(ctx context.Context, addr string, req *shardservice.ShardRequest, onBatch func(*shardservice.ShardResponse) error) error {
	resp, err := m.Do(ctx, addr, req)
	if err != nil {
		return err
	}
	return onBatch(resp)
}

func newTopK16ShardEnv(t testing.TB, nShards, rowsPerShard int) (*Executor, *topKMockTransport, []OrderKey) {
	t.Helper()
	order := []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}
	raw := makeTopKTestShards(nShards, rowsPerShard, 202612, false, false)

	shards := make([]distribution.Shard, nShards)
	endpoints := make(map[distribution.EndpointID]string, nShards)
	shardMap := make(map[distribution.ShardID]*shardservice.ShardResponse, nShards)
	for i := range nShards {
		sid := distribution.ShardID(fmt.Sprintf("s-%02d", i))
		eid := distribution.EndpointID(fmt.Sprintf("ep-%02d", i))
		var startPt, endPt distribution.KeyspacePoint
		binary.BigEndian.PutUint64(startPt[:], uint64(i)<<60)
		end := distribution.KeyspaceEnd{Max: true}
		if i+1 < nShards {
			binary.BigEndian.PutUint64(endPt[:], uint64(i+1)<<60)
			end = distribution.KeyspaceEnd{Point: endPt}
		}
		shards[i] = distribution.Shard{
			ID: sid, AllocationGeneration: distribution.ShardAllocationGeneration(i + 1), Epoch: 1,
			Range:   distribution.KeyRange{Start: startPt, End: end},
			Leaders: []distribution.EndpointID{eid},
		}
		endpoints[eid] = fmt.Sprintf("127.0.0.1:%d", 9000+i)
		c0, c1 := raw[i].Rows.Column(2), raw[i].Rows.Column(0)
		var rows colwire.Rows
		rows.SetColumn(0, c0)
		rows.SetColumn(1, c1)
		resp := &shardservice.ShardResponse{
			Kind: shardservice.ResponseRows,
			Columns: []shardservice.Column{
				{Name: "id", TypeOID: 20},
				{Name: "v", TypeOID: 20},
			},
			Rows: rows,
		}
		n := resp.Rows.Len()
		idx := make([]int, n)
		for k := range n {
			idx[k] = k
		}
		c1Col := resp.Rows.Column(1)
		for a := 1; a < n; a++ {
			cur := idx[a]
			b := a - 1
			for b >= 0 && compareOrderedCells(&c1Col[cur], &c1Col[idx[b]], order[0]) < 0 {
				idx[b+1] = idx[b]
				b--
			}
			idx[b+1] = cur
		}
		resp.Rows = resp.Rows.Select(idx)
		shardMap[sid] = resp
	}

	manifest, err := distribution.NewManifest("orders-dist", 1, shards)
	if err != nil {
		t.Fatal(err)
	}
	spec := distribution.DistributionSpec{Name: "orders-dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{spec},
		Placements:    []distribution.TablePlacement{{Table: "orders", Distribution: "orders-dist", Columns: []string{"/id"}}},
		Manifests:     []*distribution.Manifest{manifest},
	}
	snap, err := NewSnapshot(cfg, endpoints, 1)
	if err != nil {
		t.Fatal(err)
	}
	tr := &topKMockTransport{shards: shardMap}
	profiles := DefaultProfiles()
	batch := profiles[ClassBatch]
	batch.ReadPolicy = shardservice.ReadStale
	profiles[ClassBatch] = batch
	return NewExecutor(tr, NewCatalogHolder(snap), Options{Profiles: profiles}), tr, order
}

func TestLiveDistributedTopKExecutorWiring(t *testing.T) {
	const (
		nShards      = 16
		rowsPerShard = 1024
	)
	exec, tr, _ := newTopK16ShardEnv(t, nShards, rowsPerShard)

	res, err := exec.Query(context.Background(), Query{
		SQL:   `SELECT id, v FROM orders ORDER BY v DESC LIMIT 20`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("LIMIT 20 query: %v", err)
	}
	if res.ShardsFanned != nShards || res.Rows.Len() != 20 {
		t.Fatalf("ShardsFanned=%d rows=%d want (%d, 20)", res.ShardsFanned, res.Rows.Len(), nShards)
	}
	wantFullWire := int64(nShards * rowsPerShard * 24)
	if tr.wireBytes*50 > wantFullWire {
		t.Fatalf("expected >50x wire reduction, got %d vs %d", tr.wireBytes, wantFullWire)
	}

	allShards := make([]*shardservice.ShardResponse, 0, nShards)
	for _, resp := range tr.shards {
		allShards = append(allShards, resp)
	}
	_, want20, err := mergeRowsWindow(allShards, []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}, 0, 20, true)
	if err != nil {
		t.Fatal(err)
	}
	for r := range 20 {
		gv, _ := res.Rows.Column(1)[r].Int64()
		wv, _ := want20.Column(1)[r].Int64()
		if gv != wv {
			t.Fatalf("LIMIT 20 row %d v got=%d want=%d", r, gv, wv)
		}
	}

	tr.seenSQL = nil
	tr.wireBytes = 0
	res2, err := exec.Query(context.Background(), Query{
		SQL:   `SELECT id, v FROM orders ORDER BY v DESC LIMIT 20 OFFSET 40`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("LIMIT 20 OFFSET 40 query: %v", err)
	}
	if res2.Rows.Len() != 20 {
		t.Fatalf("LIMIT 20 OFFSET 40 rows=%d want 20", res2.Rows.Len())
	}
	for i, s := range tr.seenSQL {
		if !strings.Contains(s, "LIMIT 60") || strings.Contains(s, "OFFSET") {
			t.Fatalf("shard %d SQL=%q want LIMIT 60 without OFFSET", i, s)
		}
	}
	_, wantOff, err := mergeRowsWindow(allShards, []OrderKey{{Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}, 40, 20, true)
	if err != nil {
		t.Fatal(err)
	}
	for r := range 20 {
		gv, _ := res2.Rows.Column(1)[r].Int64()
		wv, _ := wantOff.Column(1)[r].Int64()
		if gv != wv {
			t.Fatalf("LIMIT 20 OFFSET 40 row %d v got=%d want=%d", r, gv, wv)
		}
	}
}

func TestMergeDistributedTopKOwnedNoAliasingRace(t *testing.T) {
	shards := makeTopKTestShards(16, 128, 12345, false, false)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	for _, s := range shards {
		sortShardLocally(s, order)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			var prev int64
			for i := range 25 {
				off := (g + i) % 10
				_, rows, err := mergeDistributedTopKOwned(shards, order, off, 20, true)
				if err != nil || rows.Len() != 20 {
					t.Errorf("err=%v len=%d", err, rows.Len())
					return
				}
				first, _ := rows.Column(0)[0].Int64()
				if i > 0 && off == (g+i-1)%10 && first != prev {
					t.Errorf("aliasing detected")
					return
				}
				prev = first
			}
		})
	}
	wg.Wait()
}

func buildSortedEntityShards(numShards, rowsPerShard int, desc bool) []DistShardRows {
	shards := make([]DistShardRows, numShards)
	for s := range numShards {
		rows := make([]DistRow, rowsPerShard)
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
			minS = min(minS, rows[i].SortKey)
			maxS = max(maxS, rows[i].SortKey)
		}
		shards[s] = DistShardRows{
			Zone: DistShardZoneMap{
				ShardID: s, MinSort: minS, MaxSort: maxS,
				RowCount: len(rows), SortedDesc: desc,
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
	slices.SortFunc(all, func(a, b DistRow) int { return distCompareRows(a, b, desc) })
	if limit < len(all) {
		all = all[:limit]
	}
	return all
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
	slices.SortFunc(out, func(a, b DistRow) int { return cmp.Compare(a.Payload, b.Payload) })
	return out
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
		slices.SortFunc(rows, func(a, b DistRow) int { return distCompareRows(a, b, desc) })
		if topN < len(rows) {
			rows = rows[:topN]
		}
		out = append(out, rows...)
	}
	slices.SortFunc(out, func(a, b DistRow) int { return distComparePartitionRows(a, b, desc) })
	return out
}

func TestDistPlanUnifiedInterfaceAndZeroAlloc(t *testing.T) {
	shards := buildSortedEntityShards(8, 128, true)
	right := make([]DistShardRows, len(shards))
	for i := range shards {
		right[i] = DistShardRows{
			Zone: DistShardZoneMap{ShardID: i, RowCount: 16, IsColocated: true},
			Rows: shards[i].Rows[:16],
		}
	}
	cases := []struct {
		plan  DistPlan
		exp   DistExplain
		input DistExecInput
	}{
		{
			plan:  NewDistTopKMerge(8, 32),
			exp:   nil,
			input: DistExecInput{Shards: shards, Limit: 20, Desc: true},
		},
		{
			plan: NewDistSemiAntiJoin(256, 8, 256),
			input: DistExecInput{
				Shards:      shards,
				RightShards: right,
				JoinParams:  DistSemiJoinParams{Kind: DistJoinSemi, IsColocated: true},
			},
		},
		{
			plan:  NewDistPartitionTopN(128, 3),
			input: DistExecInput{Shards: shards, TopN: 3, Desc: true},
		},
	}

	buf := make([]byte, 0, 256)
	for _, tc := range cases {
		tc.exp = tc.plan.(DistExplain)
		tc.plan.Reset()
		rows, rep := tc.plan.ExecutePlan(tc.input)
		if len(rows) == 0 || tc.exp.Explain() != rep {
			t.Fatalf("%s: unexpected empty result or Explain mismatch", tc.plan.Name())
		}
		buf = tc.exp.FormatExplainInto(buf[:0])
		if !bytes.Contains(buf, []byte(rep.Operator)) {
			t.Fatalf("%s: FormatExplainInto missing operator: %s", tc.plan.Name(), buf)
		}
		allocs := testing.AllocsPerRun(50, func() {
			tc.plan.Reset()
			_, _ = tc.plan.ExecutePlan(tc.input)
			buf = tc.exp.FormatExplainInto(buf[:0])
		})
		if allocs != 0 {
			t.Fatalf("%s: ExecutePlan warm allocs=%.2f, want 0", tc.plan.Name(), allocs)
		}
		rows, rep = tc.plan.ExecutePlan(DistExecInput{})
		if len(rows) != 0 || rep.InputRows != 0 || rep.OutputRows != 0 || tc.exp.Explain() != rep {
			t.Fatalf("%s: stale output after empty input: %+v", tc.plan.Name(), rep)
		}
		tc.plan.Reset()
		if tc.exp.Explain() != (DistExplainReport{}) {
			t.Fatalf("%s: Reset retained a report", tc.plan.Name())
		}
	}
}

func TestDistTopKMergeParityPruningAndZeroAlloc(t *testing.T) {
	for _, desc := range []bool{true, false} {
		shards := buildSortedEntityShards(16, 256, desc)
		shards[3].Rows[len(shards[3].Rows)-1].NullSort = true
		shards[3].Zone.HasNullSort = true

		merger := NewDistTopKMerge(16, 64)
		got, rep := merger.Execute(shards, 50, desc)
		want := refCentralTopK(shards, 50, desc)
		if !slices.Equal(got, want) {
			t.Fatalf("desc=%v mismatch: got=%d want=%d", desc, len(got), len(want))
		}
		if rep.ShardsPruned < 14 || rep.WireBytesSaved <= 0 || rep.WireSavedPct < 80 {
			t.Fatalf("desc=%v expected >=14 pruned & >80%% wire savings, got %+v", desc, rep)
		}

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
		slices.SortFunc(rows, func(a, b DistRow) int { return distCompareRows(a, b, true) })
		shards[s] = DistShardRows{
			Zone: DistShardZoneMap{
				ShardID: s, MinSort: rows[len(rows)-1].SortKey, MaxSort: rows[0].SortKey,
				RowCount: len(rows), SortedDesc: true,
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
			if i%6 == 0 {
				rs = append(rs, DistRow{Key: k, Payload: k + 10000})
			}
		}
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
		rs := slices.Clone(rightShards)
		if tc.rightNull {
			rs[2].Rows = append(slices.Clone(rs[2].Rows), DistRow{Key: -1, NullKey: true, Payload: 77777})
		}
		for _, strat := range strategies {
			params := DistSemiJoinParams{
				Kind: tc.kind, NullSafeNotIn: tc.nullSafe,
				IsColocated: strat == DistJoinCoLocated, ForceStrategy: strat,
			}
			got, rep := op.Execute(leftShards, rs, params)
			gotSorted := slices.Clone(got)
			slices.SortFunc(gotSorted, func(a, b DistRow) int { return cmp.Compare(a.Payload, b.Payload) })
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

	for _, strat := range strategies {
		params := DistSemiJoinParams{Kind: DistJoinSemi, IsColocated: strat == DistJoinCoLocated, ForceStrategy: strat}
		op.Execute(leftShards, rightShards, params)
		if allocs := testing.AllocsPerRun(50, func() { _, _ = op.Execute(leftShards, rightShards, params) }); allocs != 0 {
			t.Fatalf("DistSemiAntiJoin/%s warm allocs=%.2f, want 0", strat, allocs)
		}
	}
}

func TestDistPartitionTopNParityAndZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 101))
	shards := make([]DistShardRows, 8)
	for s := range 8 {
		rows := make([]DistRow, 128)
		for i := range 128 {
			rows[i] = DistRow{
				Key:          int64(s*1000 + i),
				PartitionKey: int64(rng.IntN(24)),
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
	}{{1, true}, {1, false}, {3, true}} {
		got, rep := op.Execute(shards, tc.topN, tc.desc)
		want := refPartitionTopN(shards, tc.topN, tc.desc)
		if !slices.Equal(got, want) || rep.WireBytesSaved <= 0 {
			t.Fatalf("topN=%d desc=%v mismatch or no wire savings: got=%d want=%d rep=%+v", tc.topN, tc.desc, len(got), len(want), rep)
		}
		op.Execute(shards, tc.topN, tc.desc)
		if allocs := testing.AllocsPerRun(50, func() { _, _ = op.Execute(shards, tc.topN, tc.desc) }); allocs != 0 {
			t.Fatalf("DistPartitionTopN(topN=%d, desc=%v) warm allocs=%.2f, want 0", tc.topN, tc.desc, allocs)
		}
	}
}

func BenchmarkLiveDistributedTopK16ShardsLimit20(b *testing.B) {
	const (
		nShards      = 16
		rowsPerShard = 1024
		limit        = 20
	)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	full := makeTopKTestShards(nShards, rowsPerShard, 9999, false, false)
	pushdown := make([]*shardservice.ShardResponse, nShards)
	var fullWireBytes, pushWireBytes int64
	for i, s := range full {
		sortShardLocally(s, order)
		pushdown[i] = &shardservice.ShardResponse{
			Kind: shardservice.ResponseRows, Columns: s.Columns, Rows: s.Rows.Slice(0, limit),
		}
		fullWireBytes += int64(s.Rows.Len() * 24)
		pushWireBytes += int64(pushdown[i].Rows.Len() * 24)
	}

	b.Run("before_full_gather_mergeRowsWindow", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, rows, err := mergeRowsWindow(full, order, 0, limit, true); err != nil || rows.Len() != limit {
				b.Fatalf("mergeRowsWindow: len=%d err=%v", rows.Len(), err)
			}
		}
		b.ReportMetric(float64(fullWireBytes), "wire_B")
	})
	b.Run("after_pushdown_mergeDistributedTopKOwned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, rows, err := mergeDistributedTopKOwned(pushdown, order, 0, limit, true); err != nil || rows.Len() != limit {
				b.Fatalf("mergeDistributedTopKOwned: len=%d err=%v", rows.Len(), err)
			}
		}
		b.ReportMetric(float64(pushWireBytes), "wire_B")
		b.ReportMetric(float64(fullWireBytes)/float64(pushWireBytes), "wire_x")
	})
}

func BenchmarkDistTopKMerge(b *testing.B) {
	shards := buildSortedEntityShards(32, 1024, true)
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
			slices.SortFunc(work, func(a, b DistRow) int { return distCompareRows(a, b, true) })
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
