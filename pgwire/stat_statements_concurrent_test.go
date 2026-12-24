package pgwire

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStmtStatsStripeSize128Bytes(t *testing.T) {
	if got := reflect.TypeOf(stmtStatsStripe{}).Size(); got != 128 {
		t.Fatalf("sizeof(stmtStatsStripe) = %d, want 128", got)
	}
}

func TestStmtStatsShardedExactTotalsAndConcurrentStress(t *testing.T) {
	const workers = 16
	const iters = 2000
	const sqlText = "SELECT id, grp, val, body FROM items WHERE id = $1"

	reg := newStmtStatsRegistry(DefaultMaxStatementStats)
	var wg sync.WaitGroup
	var wantMin, wantMax atomic.Uint64
	wantMin.Store(^uint64(0))

	for g := range workers {
		wg.Add(1)
		go func(pid uint64) {
			defer wg.Done()
			stmt := &prepared{sql: sqlText}
			for i := range iters {
				dur := time.Duration(100+((int(pid)*97+i*13)%5000)) * time.Nanosecond
				ns := uint64(dur.Nanoseconds())
				for {
					old := wantMin.Load()
					if ns >= old || wantMin.CompareAndSwap(old, ns) {
						break
					}
				}
				for {
					old := wantMax.Load()
					if ns <= old || wantMax.CompareAndSwap(old, ns) {
						break
					}
				}
				reg.recordForPreparedShard(stmt, "appdb", "alice", pid, dur, 1)
				if i%250 == 0 {
					_ = reg.snapshot()
				}
			}
		}(uint64(g + 1))
	}
	wg.Wait()

	snaps := reg.snapshot()
	if len(snaps) != 1 {
		t.Fatalf("snapshot len = %d, want 1", len(snaps))
	}
	st := snaps[0]
	const wantCalls = workers * iters
	if st.calls != wantCalls || st.rows != wantCalls {
		t.Fatalf("sharded totals calls=%d rows=%d, want %d", st.calls, st.rows, wantCalls)
	}
	if gotMin := uint64(st.minExecTime * 1e6); gotMin != wantMin.Load() {
		t.Fatalf("sharded min=%d ns, want %d ns", gotMin, wantMin.Load())
	}
	if gotMax := uint64(st.maxExecTime * 1e6); gotMax != wantMax.Load() {
		t.Fatalf("sharded max=%d ns, want %d ns", gotMax, wantMax.Load())
	}

	// Verify Server.MetricsSnapshot() aggregates all sharded counters accurately.
	srv := &Server{stmtStats: reg}
	metrics := srv.MetricsSnapshot()
	if metrics.StatementCallsTotal != wantCalls || metrics.StatementRowsTotal != wantCalls || metrics.StatementExecNanosTotal != st.totalNanos {
		t.Fatalf("Server.MetricsSnapshot() = (calls=%d rows=%d nanos=%d), want (%d, %d, %d)",
			metrics.StatementCallsTotal, metrics.StatementRowsTotal, metrics.StatementExecNanosTotal,
			wantCalls, wantCalls, st.totalNanos)
	}

	// Verify cold single-session entry allocates zero shard array.
	coldReg := newStmtStatsRegistry(8)
	coldStmt := &prepared{sql: "SELECT 1"}
	coldReg.recordForPreparedShard(coldStmt, "appdb", "alice", 0, time.Microsecond, 1)
	if coldStmt.statEntry.shards.Load() != nil {
		t.Fatal("expected cold shard-0 entry to stay unsharded")
	}

	// Concurrent 16-goroutine record + snapshot + reset stress under -race.
	stressReg := newStmtStatsRegistry(16)
	var swg sync.WaitGroup
	for g := range 16 {
		swg.Add(1)
		go func(id int) {
			defer swg.Done()
			stmt := &prepared{sql: sqlText}
			for i := range 500 {
				stressReg.recordForPreparedShard(stmt, "appdb", "alice", uint64(id+1), time.Duration(i+1)*time.Microsecond, 1)
				if i%50 == 0 {
					_ = stressReg.snapshot()
				}
				if id == 0 && i == 250 {
					stressReg.reset()
				}
			}
		}(g)
	}
	swg.Wait()
}

func TestStmtStatsShardedWarmZeroAllocs(t *testing.T) {
	reg := newStmtStatsRegistry(DefaultMaxStatementStats)
	const sqlText = "SELECT id, grp, val, body FROM items WHERE id = $1"
	stmts := make([]*prepared, stmtStatsShards)
	for i := range stmts {
		stmts[i] = &prepared{sql: sqlText}
		reg.recordForPreparedShard(stmts[i], "appdb", "alice", uint64(i+1), time.Microsecond, 1)
	}
	for i := range stmts {
		pid := uint64(i + 1)
		stmt := stmts[i]
		allocs := testing.AllocsPerRun(200, func() {
			reg.recordForPreparedShard(stmt, "appdb", "alice", pid, 250*time.Nanosecond, 1)
		})
		if allocs != 0 {
			t.Fatalf("shard %d warm allocs = %.2f, want 0.00", pid, allocs)
		}
	}
}

func BenchmarkStmtStatsRecordPrepared16c(b *testing.B) {
	const sqlText = "SELECT id, grp, val, body FROM items WHERE id = $1"

	b.Run("Unsharded_SingleLine", func(b *testing.B) {
		reg := newStmtStatsRegistry(DefaultMaxStatementStats)
		seed := &prepared{sql: sqlText}
		reg.recordForPrepared(seed, "appdb", "alice", time.Microsecond, 1)
		var workerID atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			_ = workerID.Add(1)
			stmt := &prepared{sql: sqlText}
			reg.recordForPrepared(stmt, "appdb", "alice", time.Microsecond, 1)
			for pb.Next() {
				reg.recordForPrepared(stmt, "appdb", "alice", 250*time.Nanosecond, 1)
			}
		})
	})

	b.Run("Sharded_128B_PerSession", func(b *testing.B) {
		reg := newStmtStatsRegistry(DefaultMaxStatementStats)
		seed := &prepared{sql: sqlText}
		reg.recordForPreparedShard(seed, "appdb", "alice", 1, time.Microsecond, 1)
		var workerID atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			pid := workerID.Add(1)
			stmt := &prepared{sql: sqlText}
			reg.recordForPreparedShard(stmt, "appdb", "alice", pid, time.Microsecond, 1)
			for pb.Next() {
				reg.recordForPreparedShard(stmt, "appdb", "alice", pid, 250*time.Nanosecond, 1)
			}
		})
	})
}
