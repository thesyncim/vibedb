package statstatements

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStatStatementsZeroAllocs(t *testing.T) {
	t.Run("normalize_sql_into", func(t *testing.T) {
		sql := `SELECT id, name, email FROM users WHERE id = 42 AND status = 'active' AND score >= 99.5`
		var buf [512]byte
		norm, qid := normalizeSQLInto(buf[:0], sql)
		if len(norm) == 0 || qid == 0 {
			t.Fatalf("unexpected norm=%q qid=%d", norm, qid)
		}
		allocs := testing.AllocsPerRun(100, func() {
			n, id := normalizeSQLInto(buf[:0], sql)
			if len(n) == 0 || id != qid {
				t.Fatalf("mismatch: n=%q id=%d want=%d", n, id, qid)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("record_warm_hit", func(t *testing.T) {
		reg := NewRegistry(1024)
		obs := Observation{
			SQL:        `SELECT id, name FROM users WHERE id = 42 AND active = true`,
			DBName:     "prod",
			UserName:   "app",
			ExecTimeNs: 120_000,
			Rows:       1,
			ObservedAt: time.Unix(1700000000, 0),
		}
		wantQID := reg.Record(obs)
		if wantQID == 0 {
			t.Fatal("expected non-zero QueryID")
		}
		allocs := testing.AllocsPerRun(100, func() {
			if got := reg.Record(obs); got != wantQID {
				t.Fatalf("qid = %d, want %d", got, wantQID)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("record_warm_hit_in_list", func(t *testing.T) {
		reg := NewRegistry(1024)
		obs := Observation{
			SQL:        `SELECT id FROM orders WHERE status IN ('open', 'pending', 'paid') AND total > -10`,
			DBName:     "prod",
			UserName:   "app",
			ExecTimeNs: 250_000,
			Rows:       5,
			ObservedAt: time.Unix(1700000000, 0),
		}
		wantQID := reg.Record(obs)
		allocs := testing.AllocsPerRun(100, func() {
			if got := reg.Record(obs); got != wantQID {
				t.Fatalf("qid = %d, want %d", got, wantQID)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
}

func TestRegistryRecordResetConcurrentStress(t *testing.T) {
	reg := NewRegistry(128)
	ts := time.Unix(1700000000, 0)
	const workers = 16
	const iters = 400
	var wg sync.WaitGroup
	wg.Add(workers + 1)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				sql := fmt.Sprintf("SELECT * FROM tbl_%d WHERE id = %d AND active = true", (id*5+i)%64, i)
				reg.Record(Observation{
					SQL:        sql,
					DBName:     "prod",
					UserName:   "app",
					ExecTimeNs: int64(1000 + i),
					Rows:       int64(i & 7),
					Err:        i%19 == 0,
					ObservedAt: ts.Add(time.Duration(i) * time.Millisecond),
				})
				if i%100 == 0 {
					_ = reg.Snapshot(SnapshotOptions{SortBy: SortByCalls, Limit: 5})
					_ = reg.SummarySnapshot()
				}
			}
		}(w)
	}
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			time.Sleep(time.Millisecond)
			reg.Reset()
		}
	}()
	wg.Wait()
	if got := len(reg.Snapshot(SnapshotOptions{})); got > 128 {
		t.Fatalf("tracked entries = %d, exceeds cap 128", got)
	}
}

func BenchmarkRegistryRecordParallelMultiQuery(b *testing.B) {
	reg := NewRegistry(DefaultMaxStatements)
	ts := time.Unix(1700000000, 0)
	queries := make([]Observation, 64)
	for i := range queries {
		queries[i] = Observation{
			SQL:        fmt.Sprintf("SELECT id, name FROM tbl_%d WHERE id = %d AND active = true", i, i+100),
			DBName:     "prod",
			UserName:   "app",
			ExecTimeNs: 120_000,
			Rows:       1,
			ObservedAt: ts,
		}
		reg.Record(queries[i])
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := seq.Add(1)
		for pb.Next() {
			reg.Record(queries[i&63])
			i++
		}
	})
}

func BenchmarkRegistryRecordParallelHotSingle(b *testing.B) {
	reg := NewRegistry(DefaultMaxStatements)
	obs := Observation{
		SQL:        `SELECT id, name FROM users WHERE id = 42 AND active = true`,
		DBName:     "prod",
		UserName:   "app",
		ExecTimeNs: 120_000,
		Rows:       1,
		ObservedAt: time.Unix(1700000000, 0),
	}
	reg.Record(obs)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			reg.Record(obs)
		}
	})
}
