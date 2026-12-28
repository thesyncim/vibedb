package gateway

import (
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestPlanDistributedTopKPushdown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		limit   int
		offset  int
		wantOK  bool
		wantSub string
		notSub  string
	}{
		{
			name:    "limit_with_offset_rewritten_to_sum",
			sql:     `SELECT id, v FROM orders ORDER BY v DESC LIMIT 20 OFFSET 40`,
			limit:   20,
			offset:  40,
			wantOK:  true,
			wantSub: "LIMIT 60",
			notSub:  "OFFSET",
		},
		{
			name:    "limit_only_preserved",
			sql:     `SELECT id, v FROM orders ORDER BY v ASC LIMIT 20`,
			limit:   20,
			offset:  0,
			wantOK:  true,
			wantSub: "LIMIT 20",
			notSub:  "OFFSET",
		},
		{
			name:   "aggregate_declined",
			sql:    `SELECT COUNT(*) AS c FROM orders ORDER BY c DESC LIMIT 5`,
			wantOK: false,
		},
		{
			name:   "distinct_declined",
			sql:    `SELECT DISTINCT v FROM orders ORDER BY v ASC LIMIT 5`,
			wantOK: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			plan, ok := PlanDistributedTopK(stmt, "")
			if ok != tc.wantOK {
				t.Fatalf("PlanDistributedTopK ok=%v want=%v", ok, tc.wantOK)
			}
			if !ok {
				return
			}
			gotSQL, _, _, rOK := plan.ResolveShardSQL(&Query{SQL: tc.sql}, tc.limit, tc.offset, 0)
			if !rOK {
				t.Fatalf("ResolveShardSQL failed")
			}
			if tc.wantSub != "" && !strings.Contains(gotSQL, tc.wantSub) {
				t.Fatalf("shardSQL=%q missing %q", gotSQL, tc.wantSub)
			}
			if tc.notSub != "" && strings.Contains(gotSQL, tc.notSub) {
				t.Fatalf("shardSQL=%q unexpectedly contains %q", gotSQL, tc.notSub)
			}
		})
	}
}

func makeTopKTestShards(shards, rowsPerShard int, seed uint64, withNulls, withTies bool) []*shardservice.ShardResponse {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
	out := make([]*shardservice.ShardResponse, shards)
	for s := range shards {
		k0 := make([]queryengine.Cell, rowsPerShard)
		k1 := make([]queryengine.Cell, rowsPerShard)
		val := make([]queryengine.Cell, rowsPerShard)
		for r := range rowsPerShard {
			var v int64
			if withTies {
				v = int64(rng.IntN(16))
			} else {
				v = int64(rng.IntN(100000))
			}
			if withNulls && rng.IntN(7) == 0 {
				k0[r] = queryengine.NullCell()
			} else {
				k0[r] = queryengine.Int64Cell(v)
			}
			k1[r] = queryengine.Int64Cell(int64(rng.IntN(50)))
			val[r] = queryengine.Int64Cell(int64(s*100000 + r))
		}
		var rows colwire.Rows
		rows.SetColumn(0, k0)
		rows.SetColumn(1, k1)
		rows.SetColumn(2, val)
		out[s] = &shardservice.ShardResponse{
			Kind: shardservice.ResponseRows,
			Columns: []shardservice.Column{
				{Name: "k0", TypeOID: 20},
				{Name: "k1", TypeOID: 20},
				{Name: "v", TypeOID: 20},
			},
			Rows: rows,
		}
	}
	return out
}

func sortShardLocally(resp *shardservice.ShardResponse, order []OrderKey) {
	n := resp.Rows.Len()
	if n < 2 {
		return
	}
	c0, c1, c2 := resp.Rows.Column(0), resp.Rows.Column(1), resp.Rows.Column(2)
	cols := [][]queryengine.Cell{c0, c1, c2}
	idx := make([]int, n)
	for i := range n {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ia, ib := idx[a], idx[b]
		for _, k := range order {
			if cmp := compareOrderedCells(&cols[k.Column][ia], &cols[k.Column][ib], k); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	resp.Rows = resp.Rows.Select(idx)
}

func assertTopKParity(t *testing.T, name string, shards []*shardservice.ShardResponse, order []OrderKey, offset, limit int) {
	t.Helper()
	var sc DistributedTopKScratch
	var gotRows colwire.Rows
	_, err := MergeDistributedTopKInto(&gotRows, shards, order, offset, limit, true, &sc)
	if err != nil {
		t.Fatalf("%s MergeDistributedTopKInto: %v", name, err)
	}
	_, wantRows, err := mergeRowsWindow(shards, order, offset, limit, true)
	if err != nil {
		t.Fatalf("%s mergeRowsWindow: %v", name, err)
	}
	if gotRows.Len() != wantRows.Len() {
		t.Fatalf("%s len got=%d want=%d", name, gotRows.Len(), wantRows.Len())
	}
	for r := range gotRows.Len() {
		for c := range 3 {
			gc := gotRows.Column(c)[r]
			wc := wantRows.Column(c)[r]
			if gc.Kind() != wc.Kind() {
				t.Fatalf("%s [%d,%d] kind got=%v want=%v", name, r, c, gc.Kind(), wc.Kind())
			}
			gv, gok := gc.Int64()
			wv, wok := wc.Int64()
			if gok != wok || gv != wv {
				t.Fatalf("%s [%d,%d] val got=(%d,%v) want=(%d,%v)", name, r, c, gv, gok, wv, wok)
			}
		}
	}
}

func TestDistributedTopKParityMatrix(t *testing.T) {
	orders := []struct {
		name  string
		order []OrderKey
	}{
		{"asc", []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}},
		{"desc", []OrderKey{{Column: 0, Desc: true, Nulls: sqlast.WindowNullsFirst}}},
		{"asc_nulls_first", []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsFirst}}},
		{"desc_nulls_last", []OrderKey{{Column: 0, Desc: true, Nulls: sqlast.WindowNullsLast}}},
		{"multi_asc_desc", []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}, {Column: 1, Desc: true, Nulls: sqlast.WindowNullsFirst}}},
	}

	for _, oc := range orders {
		for _, kShards := range []int{1, 2, 3, 5, 8, 16} {
			shards := makeTopKTestShards(kShards, 64, uint64(kShards*31+7), true, true)
			// Leave one shard empty when kShards >= 3 to exercise mixed empty/non-empty runs.
			if kShards >= 3 {
				shards[kShards/2].Rows = colwire.Rows{}
			}
			for _, s := range shards {
				sortShardLocally(s, oc.order)
			}
			for _, win := range [][2]int{{0, 0}, {0, 1}, {0, 20}, {7, 20}, {5000, 10}} {
				assertTopKParity(t, oc.name, shards, oc.order, win[0], win[1])
			}
			// Compare K+M pushdown slices against full-gather merge on offset=7, limit=20!
			trimmed := make([]*shardservice.ShardResponse, len(shards))
			for i, s := range shards {
				n := min(s.Rows.Len(), 27)
				trimmed[i] = &shardservice.ShardResponse{
					Kind:    shardservice.ResponseRows,
					Columns: s.Columns,
					Rows:    s.Rows.Slice(0, n),
				}
			}
			var sc DistributedTopKScratch
			var gotPush, gotFull colwire.Rows
			if _, err := MergeDistributedTopKInto(&gotPush, trimmed, oc.order, 7, 20, true, &sc); err != nil {
				t.Fatal(err)
			}
			if _, err := MergeDistributedTopKInto(&gotFull, shards, oc.order, 7, 20, true, &sc); err != nil {
				t.Fatal(err)
			}
			if gotPush.Len() != gotFull.Len() {
				t.Fatalf("%s k=%d pushdown len=%d full=%d", oc.name, kShards, gotPush.Len(), gotFull.Len())
			}
			for r := range gotPush.Len() {
				if !slices.Equal(
					[]int64{mustInt(gotPush.Column(0)[r]), mustInt(gotPush.Column(1)[r]), mustInt(gotPush.Column(2)[r])},
					[]int64{mustInt(gotFull.Column(0)[r]), mustInt(gotFull.Column(1)[r]), mustInt(gotFull.Column(2)[r])},
				) {
					t.Fatalf("%s k=%d pushdown row %d mismatch vs full-gather", oc.name, kShards, r)
				}
			}
		}
	}
}

func mustInt(c queryengine.Cell) int64 {
	v, ok := c.Int64()
	if !ok {
		return -1 << 60
	}
	return v
}

func TestDistributedTopKWarmZeroAllocs(t *testing.T) {
	shards := makeTopKTestShards(16, 128, 4242, false, false)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	for _, s := range shards {
		sortShardLocally(s, order)
	}
	var sc DistributedTopKScratch
	var out colwire.Rows
	if _, err := MergeDistributedTopKInto(&out, shards, order, 0, 20, true, &sc); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := MergeDistributedTopKInto(&out, shards, order, 0, 20, true, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("MergeDistributedTopKInto warm allocs=%v, want 0", allocs)
	}
}

func BenchmarkDistributedTopK16ShardsLimit20(b *testing.B) {
	const (
		shards       = 16
		rowsPerShard = 1024
		limit        = 20
	)
	order := []OrderKey{{Column: 0, Nulls: sqlast.WindowNullsLast}}
	full := makeTopKTestShards(shards, rowsPerShard, 9999, false, false)
	pushdown := make([]*shardservice.ShardResponse, shards)
	var fullWireBytes, pushWireBytes int64
	for i, s := range full {
		sortShardLocally(s, order)
		pushdown[i] = &shardservice.ShardResponse{
			Kind:    shardservice.ResponseRows,
			Columns: s.Columns,
			Rows:    s.Rows.Slice(0, limit),
		}
		// Measure approximate row payload wire bytes (3 * 8 B int64 per row).
		fullWireBytes += int64(s.Rows.Len() * 24)
		pushWireBytes += int64(pushdown[i].Rows.Len() * 24)
	}
	b.Run("baseline_full_gather_mergeRowsWindow", func(b *testing.B) {
		b.ReportMetric(float64(fullWireBytes), "wire_B")
		b.ReportAllocs()
		for b.Loop() {
			_, rows, err := mergeRowsWindow(full, order, 0, limit, true)
			if err != nil || rows.Len() != limit {
				b.Fatalf("mergeRowsWindow: len=%d err=%v", rows.Len(), err)
			}
		}
	})
	b.Run("pushdown_LIMIT20_mergeRowsWindow", func(b *testing.B) {
		b.ReportMetric(float64(pushWireBytes), "wire_B")
		b.ReportAllocs()
		for b.Loop() {
			_, rows, err := mergeRowsWindow(pushdown, order, 0, limit, true)
			if err != nil || rows.Len() != limit {
				b.Fatalf("mergeRowsWindow: len=%d err=%v", rows.Len(), err)
			}
		}
	})
	b.Run("pushdown_LIMIT20_loserTree_zeroAlloc", func(b *testing.B) {
		var sc DistributedTopKScratch
		var out colwire.Rows
		b.ReportMetric(float64(pushWireBytes), "wire_B")
		b.ReportAllocs()
		for b.Loop() {
			if _, err := MergeDistributedTopKInto(&out, pushdown, order, 0, limit, true, &sc); err != nil || out.Len() != limit {
				b.Fatalf("MergeDistributedTopKInto: len=%d err=%v", out.Len(), err)
			}
		}
	})
}

func TestDistributedTopKScratchDoesNotOverwriteBorrowedShard(t *testing.T) {
	order := []OrderKey{{Column: 0}}
	shards := makeTopKTestShards(2, 8, 41, false, false)
	for _, shard := range shards {
		sortShardLocally(shard, order)
	}
	var out colwire.Rows
	var sc DistributedTopKScratch
	if _, err := MergeDistributedTopKInto(&out, shards[:1], order, 1, 4, true, &sc); err != nil {
		t.Fatal(err)
	}
	if col := out.Column(0); cap(col) != len(col) {
		t.Fatal("single-shard window exposes adjacent rows")
	}
	before := mustInt(shards[0].Rows.Column(0)[1])
	if _, err := MergeDistributedTopKInto(&out, shards, order, 0, 4, true, &sc); err != nil {
		t.Fatal(err)
	}
	if got := mustInt(shards[0].Rows.Column(0)[1]); got != before {
		t.Fatalf("reused input as scratch: got %d, want %d", got, before)
	}
	first := mustInt(out.Column(0)[0])
	sc.resetForPool()
	if got := mustInt(out.Column(0)[0]); got != first {
		t.Fatalf("pool return cleared a live result: got %d, want %d", got, first)
	}
	for _, col := range sc.outCols[:cap(sc.outCols)] {
		if col != nil {
			t.Fatal("pooled scratch kept a materialized column")
		}
	}
}
