package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func setupDistinctBenchDB(b *testing.B, rows int) *Database {
	b.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "distinct_bench.vdb"))
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE accounts (
		id BIGINT PRIMARY KEY,
		balance BIGINT,
		grp BIGINT,
		label TEXT
	) USING columnar`); err != nil {
		b.Fatalf("create accounts: %v", err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var q string
		for i := start; i <= end; i++ {
			if i == start {
				q = fmt.Sprintf("INSERT INTO accounts (id, balance, grp, label) VALUES (%d, %d, %d, 'acct-%d')", i, i*10, i%16, i)
			} else {
				q += fmt.Sprintf(",(%d, %d, %d, 'acct-%d')", i, i*10, i%16, i)
			}
		}
		if _, err := sess.Exec(ctx, q); err != nil {
			b.Fatalf("seed %d..%d: %v", start, end, err)
		}
	}
	return db
}

func BenchmarkDistinct1000_Driver_PrepareAndExec_Parallel(b *testing.B) {
	ctx := context.Background()
	const nRows = 2048
	const nQueries = 1000
	db := setupDistinctBenchDB(b, nRows)

	queries := make([]string, nQueries)
	for i := range nQueries {
		queries[i] = fmt.Sprintf("SELECT id, balance AS b%d FROM accounts WHERE id = $1", i)
	}

	// Warm all 1,000 queries once.
	warm, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	var cur Cursor
	for i, q := range queries {
		p, err := warm.Prepare(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		if err := p.QueryInto(ctx, []any{int64((i % nRows) + 1)}, &cur); err != nil {
			b.Fatal(err)
		}
		_ = cur.Close()
		_ = p.Close()
	}
	_ = warm.Close()

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		s, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var c Cursor
		for pb.Next() {
			i := seq.Add(1)
			p, err := s.Prepare(ctx, queries[i%nQueries])
			if err != nil {
				b.Fatal(err)
			}
			if err := p.QueryInto(ctx, []any{int64((i % nRows) + 1)}, &c); err != nil {
				b.Fatal(err)
			}
			_ = c.Close()
			_ = p.Close()
		}
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
}

func BenchmarkDistinct1000_ColumnarScan_SharedSlabs_And_TieredJIT(b *testing.B) {
	ctx := context.Background()
	const nRows = 2048
	const nQueries = 1000
	db := setupDistinctBenchDB(b, nRows)

	queries := make([]string, nQueries)
	for i := range nQueries {
		queries[i] = fmt.Sprintf("SELECT id FROM accounts WHERE ((grp * %d) + (balance * %d) - %d) = %d", (i%7)+2, (i%5)+1, i%19, (i%11)*10)
	}
	oids := []int32{pgDirectOIDInt8}
	fmts := []int16{1}

	s, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	dst := make([]byte, 0, 64<<10)

	// Warm one pass so shared slabs are populated; benchmark cold+warm distinct mix.
	for i := range 32 {
		p, err := s.Prepare(ctx, queries[i])
		if err != nil {
			b.Fatal(err)
		}
		dst, _, _, err = p.WriteDirectPGv3(ctx, dst[:0], oids, fmts, nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = p.Close()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := s.Prepare(ctx, queries[i%nQueries])
		if err != nil {
			b.Fatal(err)
		}
		dst, _, _, err = p.WriteDirectPGv3(ctx, dst[:0], oids, fmts, nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = p.Close()
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
}
