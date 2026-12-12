package statstatements

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNormalizeSQLFingerprinting(t *testing.T) {
	// Equivalent query shapes must normalize to the exact same string and QueryID.
	equivGroups := [][]string{
		{
			`SELECT * FROM users WHERE id = 42 AND name = 'alice' AND active = true;`,
			`  SELECT   *   FROM users  -- user lookup
			   WHERE id = 999 AND name = 'bob''s' /* inline /* nested */ comment */ AND active = FALSE `,
			`SELECT * FROM users WHERE id = $1 AND name = $2 AND active = $3`,
			`SELECT * FROM users WHERE id = ? AND name = E'carol\'s' AND active = true`,
		},
		{
			`SELECT id FROM orders WHERE status IN (1, 2)`,
			`SELECT id FROM orders WHERE status IN (1, 2, 3, 4, 5)`,
			`SELECT id FROM orders WHERE status IN ($1, $2, $3)`,
			`SELECT id FROM orders WHERE status IN ('open', 'pending', 'paid')`,
			`SELECT id FROM orders WHERE status IN(-1, 0x10, true, NULL)`,
		},
		{
			`INSERT INTO events (k, payload, score) VALUES ('k1', $$hello world$$, -3.14e+2)`,
			`INSERT INTO events (k, payload, score) VALUES (X'deadbeef', $tag$other$tag$, 0.5)`,
		},
	}

	for gIdx, group := range equivGroups {
		wantNorm, wantID := NormalizeSQL(group[0])
		if wantNorm == "" || wantID == 0 {
			t.Fatalf("group %d[0] produced empty normalization", gIdx)
		}
		for i := 1; i < len(group); i++ {
			gotNorm, gotID := NormalizeSQL(group[i])
			if gotNorm != wantNorm || gotID != wantID {
				t.Fatalf("group %d[%d] mismatch:\n  got:  (%d) %q\n  want: (%d) %q",
					gIdx, i, gotID, gotNorm, wantID, wantNorm)
			}
		}
	}

	// Verify exact normalized outputs for subtle SQL constructs.
	exactCases := []struct {
		in   string
		want string
	}{
		{
			in:   `SELECT a - b, col1, "User""Name" FROM t WHERE x = -5 AND y = 0x1a2b`,
			want: `SELECT a - b, col1, "User""Name" FROM t WHERE x = $1 AND y = $2`,
		},
		{
			// Subquery inside IN(...) must NOT be collapsed.
			in:   `SELECT * FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > 100)`,
			want: `SELECT * FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > $1)`,
		},
		{
			// Qualified column named true/false after dot must be preserved.
			in:   `SELECT t.true, "false" FROM t WHERE flag = true`,
			want: `SELECT t.true, "false" FROM t WHERE flag = $1`,
		},
		{
			// Type cast :: preserves type name attached to placeholder.
			in:   `SELECT '2026-01-01'::timestamptz`,
			want: `SELECT $1::timestamptz`,
		},
		{
			// Comments-only SQL returns empty.
			in:   `  -- only a comment`,
			want: ``,
		},
	}
	for _, tc := range exactCases {
		got, _ := NormalizeSQL(tc.in)
		if got != tc.want {
			t.Errorf("NormalizeSQL(%q)\n  got:  %q\n  want: %q", tc.in, got, tc.want)
		}
	}

	// Huge SQL is capped at MaxNormalizedQueryBytes.
	huge := "SELECT " + strings.Repeat("a, ", 3000) + "b FROM t"
	norm, qid := NormalizeSQL(huge)
	if len(norm) > MaxNormalizedQueryBytes || qid == 0 {
		t.Fatalf("huge SQL norm len=%d qid=%d, want <=%d and non-zero", len(norm), qid, MaxNormalizedQueryBytes)
	}
}

func TestRegistryWelfordStatsAndSorting(t *testing.T) {
	reg := NewRegistry(100)

	samples := []int64{100_000, 200_000, 500_000, 1_200_000, 3_000_000}
	for i, ns := range samples {
		reg.Record(Observation{
			SQL:             fmt.Sprintf("SELECT * FROM users WHERE id = %d", i),
			DBName:          "app",
			UserName:        "alice",
			ExecTimeNs:      ns,
			Rows:            int64(i + 1),
			Err:             i == 4,
			SharedBlksHit:   10,
			SharedBlksRead:  2,
			TempBlksWritten: 1,
		})
	}

	// Second query with higher calls, lower total time.
	for i := 0; i < 20; i++ {
		reg.RecordQuery("app", "bob", fmt.Sprintf("SELECT 1 + %d", i), 50*time.Microsecond, 1, nil)
	}

	// Third query with highest rows.
	reg.RecordQuery("analytics", "alice", "SELECT * FROM events LIMIT 500", 800*time.Microsecond, 500, errors.New("canceled"))

	stats := reg.Snapshot(SnapshotOptions{SortBy: SortByTotalTime})
	if len(stats) != 3 {
		t.Fatalf("len(stats) = %d, want 3", len(stats))
	}

	// Verify exact Welford mean & population stddev for the first query.
	q0 := stats[0]
	if q0.Calls != 5 || q0.Errors != 1 || q0.MinExecTimeNs != 100_000 || q0.MaxExecTimeNs != 3_000_000 || q0.TotalExecTimeNs != 5_000_000 {
		t.Fatalf("unexpected q0 counters: %+v", q0)
	}
	if q0.Rows != 15 || q0.SharedBlksHit != 50 || q0.SharedBlksRead != 10 || q0.TempBlksWritten != 5 {
		t.Fatalf("unexpected q0 block/row counters: %+v", q0)
	}

	wantMean, wantStdDev := bruteForceMeanStdDev(samples)
	if math.Abs(q0.MeanExecTimeNs-wantMean) > 1e-6 {
		t.Fatalf("mean = %.6f, want %.6f", q0.MeanExecTimeNs, wantMean)
	}
	if math.Abs(q0.StdDevExecTimeNs-wantStdDev) > 1e-6 {
		t.Fatalf("stddev = %.6f, want %.6f", q0.StdDevExecTimeNs, wantStdDev)
	}

	// Sort by calls -> SELECT $1 + $2 (20 calls) must be first.
	byCalls := reg.Snapshot(SnapshotOptions{SortBy: SortByCalls, Limit: 1})
	if len(byCalls) != 1 || byCalls[0].Calls != 20 {
		t.Fatalf("byCalls = %+v, want 20 calls first", byCalls)
	}

	// Sort by rows -> analytics query (500 rows) must be first.
	byRows := reg.Snapshot(SnapshotOptions{SortBy: SortByRows})
	if byRows[0].Rows != 500 {
		t.Fatalf("byRows[0].Rows = %d, want 500", byRows[0].Rows)
	}

	// Filter by DBName.
	onlyAnalytics := reg.Snapshot(SnapshotOptions{DBName: "analytics"})
	if len(onlyAnalytics) != 1 || onlyAnalytics[0].DBName != "analytics" {
		t.Fatalf("onlyAnalytics = %+v", onlyAnalytics)
	}

	// Summary counters check.
	sum := reg.SummarySnapshot()
	if sum.Tracked != 3 || sum.CallsTotal != 26 || sum.ErrorsTotal != 2 || sum.RowsTotal != 535 || sum.LatencyCount != 26 {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	// Reset clears everything.
	reg.Reset()
	if got := reg.Snapshot(SnapshotOptions{}); len(got) != 0 {
		t.Fatalf("after Reset len = %d, want 0", len(got))
	}
	if sum := reg.SummarySnapshot(); sum.Tracked != 0 || sum.CallsTotal != 0 || sum.ErrorsTotal != 0 {
		t.Fatalf("after Reset summary = %+v", sum)
	}
}

func TestRegistryBoundedLRUEviction(t *testing.T) {
	// 1. Small capacity (<64): exact deterministic LRU.
	small := NewRegistry(3)
	q1 := small.RecordQuery("db", "u", "SELECT a FROM t1", time.Millisecond, 1, nil)
	q2 := small.RecordQuery("db", "u", "SELECT b FROM t2", time.Millisecond, 1, nil)
	q3 := small.RecordQuery("db", "u", "SELECT c FROM t3", time.Millisecond, 1, nil)
	// Touch q1 so q2 becomes LRU.
	small.RecordQuery("db", "u", "SELECT a FROM t1", time.Millisecond, 1, nil)
	// Insert q4 -> must evict q2!
	q4 := small.RecordQuery("db", "u", "SELECT d FROM t4", time.Millisecond, 1, nil)

	snap := small.Snapshot(SnapshotOptions{})
	if len(snap) != 3 {
		t.Fatalf("small registry len = %d, want 3", len(snap))
	}
	seen := map[uint64]bool{}
	for _, s := range snap {
		seen[s.QueryID] = true
	}
	if !seen[q1] || seen[q2] || !seen[q3] || !seen[q4] {
		t.Fatalf("LRU eviction wrong: seen=%v (q1=%d q2=%d q3=%d q4=%d)", seen, q1, q2, q3, q4)
	}
	if small.SummarySnapshot().Evictions != 1 {
		t.Fatalf("evictions = %d, want 1", small.SummarySnapshot().Evictions)
	}

	// 2. Sharded capacity (>=64): strictly bounded across all 64 shards.
	const maxCap = 128
	sharded := NewRegistry(maxCap)
	for i := 0; i < 600; i++ {
		sharded.RecordQuery("db", "u", fmt.Sprintf("SELECT col_%d FROM tbl_%d WHERE id = 1", i, i), time.Millisecond, 1, nil)
	}
	got := sharded.Snapshot(SnapshotOptions{})
	if len(got) > maxCap {
		t.Fatalf("sharded registry len = %d, exceeds MaxStatements %d", len(got), maxCap)
	}
	if sharded.SummarySnapshot().Evictions == 0 {
		t.Fatal("expected evictions > 0 after inserting 600 distinct queries into cap 128")
	}
}

func TestRegistryConcurrencyRace(t *testing.T) {
	reg := NewRegistry(256)
	const workers = 16
	const ops = 200
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				sql := fmt.Sprintf("SELECT * FROM tbl_%d WHERE id = %d", (id*7+i)%40, i)
				reg.RecordQuery("prod", "app", sql, time.Duration(i+1)*time.Microsecond, int64(i%5), nil)
				if i%50 == 0 {
					_ = reg.Snapshot(SnapshotOptions{SortBy: SortByTotalTime, Limit: 10})
					_ = reg.SummarySnapshot()
				}
			}
		}(w)
	}
	wg.Wait()

	sum := reg.SummarySnapshot()
	if sum.CallsTotal != workers*ops {
		t.Fatalf("CallsTotal = %d, want %d", sum.CallsTotal, workers*ops)
	}
	if sum.Tracked > 256 {
		t.Fatalf("Tracked = %d, exceeds 256", sum.Tracked)
	}
}

func TestMergeStatementsParallelWelfordExactness(t *testing.T) {
	// Split a diverse dataset across 3 independent gateway registries, then merge
	// and verify the merged mean & stddev match the exact combined dataset!
	node1Samples := []int64{10_000, 15_000, 20_000, 50_000}
	node2Samples := []int64{500_000, 750_000, 1_000_000}
	node3Samples := []int64{5_000, 2_000_000, 2_500_000, 3_000_000, 100_000}

	r1 := NewRegistry(64)
	r2 := NewRegistry(64)
	r3 := NewRegistry(64)

	const q = "SELECT * FROM accounts WHERE id = 123"
	for _, ns := range node1Samples {
		r1.Record(Observation{SQL: q, DBName: "bank", UserName: "svc", ExecTimeNs: ns, Rows: 1})
	}
	for _, ns := range node2Samples {
		r2.Record(Observation{SQL: q, DBName: "bank", UserName: "svc", ExecTimeNs: ns, Rows: 2, Err: true})
	}
	for _, ns := range node3Samples {
		r3.Record(Observation{SQL: q, DBName: "bank", UserName: "svc", ExecTimeNs: ns, Rows: 3})
	}

	s1 := r1.Snapshot(SnapshotOptions{})
	s1[0].Nodes = []string{"gw-1"}
	s2 := r2.Snapshot(SnapshotOptions{})
	s2[0].Nodes = []string{"gw-2"}
	s3 := r3.Snapshot(SnapshotOptions{})
	s3[0].Nodes = []string{"gw-3"}

	merged := MergeStatements([][]StatementStat{s1, s2, s3}, SnapshotOptions{SortBy: SortByTotalTime})
	if len(merged) != 1 {
		t.Fatalf("merged len = %d, want 1", len(merged))
	}

	all := append(append(append([]int64{}, node1Samples...), node2Samples...), node3Samples...)
	wantMean, wantStdDev := bruteForceMeanStdDev(all)

	got := merged[0]
	if got.Calls != uint64(len(all)) {
		t.Fatalf("merged calls = %d, want %d", got.Calls, len(all))
	}
	if got.Errors != 3 || got.MinExecTimeNs != 5_000 || got.MaxExecTimeNs != 3_000_000 {
		t.Fatalf("merged counters mismatch: %+v", got)
	}
	if math.Abs(got.MeanExecTimeNs-wantMean) > 1e-4 {
		t.Fatalf("merged mean = %.6f, want %.6f", got.MeanExecTimeNs, wantMean)
	}
	if math.Abs(got.StdDevExecTimeNs-wantStdDev) > 1e-4 {
		t.Fatalf("merged stddev = %.6f, want %.6f", got.StdDevExecTimeNs, wantStdDev)
	}
	if strings.Join(got.Nodes, ",") != "gw-1,gw-2,gw-3" {
		t.Fatalf("merged nodes = %v, want [gw-1 gw-2 gw-3]", got.Nodes)
	}

	// Also verify fallback reconstruction when M2 is omitted over JSON.
	s1NoM2 := append([]StatementStat(nil), s1...)
	s2NoM2 := append([]StatementStat(nil), s2...)
	s3NoM2 := append([]StatementStat(nil), s3...)
	s1NoM2[0].M2 = 0
	s2NoM2[0].M2 = 0
	s3NoM2[0].M2 = 0
	mergedFallback := MergeStatements([][]StatementStat{s1NoM2, s2NoM2, s3NoM2}, SnapshotOptions{})
	if math.Abs(mergedFallback[0].StdDevExecTimeNs-wantStdDev) > 1e-4 {
		t.Fatalf("fallback stddev = %.6f, want %.6f", mergedFallback[0].StdDevExecTimeNs, wantStdDev)
	}
}

func TestClusterAggregatorFanOutAndPartialFailure(t *testing.T) {
	localReg := NewRegistry(64)
	localReg.RecordQuery("prod", "app", "SELECT * FROM items WHERE id = 1", 10*time.Millisecond, 1, nil)

	localAct := NewActivityTracker("gw-1")
	localAct.Upsert(ActivityEntry{PID: 101, User: "app", State: "active", Query: "SELECT 1", TxAgeMs: 250})

	peer2Reg := NewRegistry(64)
	peer2Reg.RecordQuery("prod", "app", "SELECT * FROM items WHERE id = 2", 30*time.Millisecond, 2, nil)
	var peer2ResetCalls atomic.Int32

	peer2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/debug/v1/stat_statements":
			if r.URL.Query().Get("cluster") == "true" {
				t.Errorf("peer request must not set cluster=true")
			}
			_ = json.NewEncoder(w).Encode(peerStatementsPayload{
				Node:       "gw-2",
				Statements: peer2Reg.Snapshot(SnapshotOptions{}),
			})
		case "/debug/v1/stat_activity":
			_ = json.NewEncoder(w).Encode(peerActivityPayload{
				Node: "gw-2",
				Activity: []ActivityEntry{
					{PID: 202, Node: "gw-2", User: "etl", State: "idle in transaction", Query: "UPDATE items SET x=1", TxAgeMs: 45_000, WaitEvent: "ClientRead"},
				},
			})
		case "/debug/v1/stat_statements/reset":
			peer2ResetCalls.Add(1)
			peer2Reg.Reset()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peer2.Close()

	// Closed peer to simulate an unreachable node.
	deadPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadPeer.URL
	deadPeer.Close()

	agg := NewClusterAggregator(ClusterAggregatorConfig{
		LocalNode:       "gw-1",
		LocalStatements: localReg,
		LocalActivity:   localAct,
		Peers:           []string{peer2.URL, deadURL},
		PeerTimeout:     time.Second,
	})

	stmtRes := agg.CollectStatements(context.Background(), SnapshotOptions{SortBy: SortByTotalTime})
	if len(stmtRes.Statements) != 1 {
		t.Fatalf("merged statements = %d, want 1", len(stmtRes.Statements))
	}
	if stmtRes.Statements[0].Calls != 2 || stmtRes.Statements[0].Rows != 3 {
		t.Fatalf("merged statement = %+v", stmtRes.Statements[0])
	}
	if len(stmtRes.NodeErrors) != 1 || stmtRes.NodeErrors[deadURL] == "" {
		t.Fatalf("expected dead peer in NodeErrors, got %v", stmtRes.NodeErrors)
	}

	actRes := agg.CollectActivity(context.Background())
	if len(actRes.Activity) != 2 {
		t.Fatalf("merged activity = %d, want 2", len(actRes.Activity))
	}
	// Longest TxAgeMs must be sorted first!
	if actRes.Activity[0].PID != 202 || actRes.Activity[0].TxAgeMs != 45_000 || actRes.Activity[1].PID != 101 {
		t.Fatalf("unexpected activity order: %+v", actRes.Activity)
	}
	if len(actRes.NodeErrors) != 1 {
		t.Fatalf("expected dead peer error in activity NodeErrors, got %v", actRes.NodeErrors)
	}

	// Reset cluster propagates to healthy peer and reports error for dead peer.
	resetErrs := agg.ResetCluster(context.Background())
	if peer2ResetCalls.Load() != 1 {
		t.Fatalf("peer2 reset calls = %d, want 1", peer2ResetCalls.Load())
	}
	if len(localReg.Snapshot(SnapshotOptions{})) != 0 || len(peer2Reg.Snapshot(SnapshotOptions{})) != 0 {
		t.Fatal("expected local and peer2 registries to be cleared after ResetCluster")
	}
	if len(resetErrs) != 1 || resetErrs[deadURL] == "" {
		t.Fatalf("expected dead peer reset error, got %v", resetErrs)
	}
}

func bruteForceMeanStdDev(vals []int64) (float64, float64) {
	var sum float64
	for _, v := range vals {
		sum += float64(v)
	}
	mean := sum / float64(len(vals))
	var sq float64
	for _, v := range vals {
		d := float64(v) - mean
		sq += d * d
	}
	return mean, math.Sqrt(sq / float64(len(vals)))
}

func BenchmarkNormalizeSQL(b *testing.B) {
	const q = "SELECT id, name, balance FROM accounts WHERE tenant_id = 42 AND status IN (1, 2, 3, 4, 5) AND email = 'alice@example.com' AND active = true"
	b.ReportAllocs()
	for b.Loop() {
		_, _ = NormalizeSQL(q)
	}
}

func BenchmarkRegistryRecordHotQuery(b *testing.B) {
	reg := NewRegistry(DefaultMaxStatements)
	obs := Observation{
		SQL:        "SELECT * FROM orders WHERE customer_id = 12345 AND status IN (1, 2, 3)",
		DBName:     "prod",
		UserName:   "app",
		ExecTimeNs: 450_000,
		Rows:       5,
	}
	reg.Record(obs)
	b.ReportAllocs()
	for b.Loop() {
		reg.Record(obs)
	}
}
