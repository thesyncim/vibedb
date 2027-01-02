package query

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildTimeBucketExecFixtures(tb testing.TB, numParts, blockRows int) ([]*durable.Snapshot, *ColumnarSchema) {
	tb.Helper()
	dir := tb.TempDir()
	specs := execTestLogSpecs()
	snaps := make([]*durable.Snapshot, numParts)
	for bi := range numParts {
		p := filepath.Join(dir, fmt.Sprintf("tb_part_%d.vjc", bi))
		tbl, f := openExecTestTable(tb, p, specs)
		tb.Cleanup(func() {
			_ = tbl.Close()
			_ = f.Close()
		})
		baseTS := int64(1_700_000_000_000) + int64(bi)*60_000*8
		ks, wb, _ := buildExecLogBlock(blockRows, baseTS, bi, 0, "needle")
		if err := tbl.PutColumnarWideBatch(ks, wb, nil, []int{3, 4}); err != nil {
			tb.Fatalf("part %d PutColumnarWideBatch: %v", bi, err)
		}
		snap := new(durable.Snapshot)
		if err := tbl.SnapshotInto(snap); err != nil {
			tb.Fatalf("part %d SnapshotInto: %v", bi, err)
		}
		tb.Cleanup(func() { _ = snap.Close() })
		snaps[bi] = snap
	}
	schema := &ColumnarSchema{
		Columns: []string{"ts", "status", "latency", "service", "msg"},
		Types: []columnbatch.ColType{
			columnbatch.TypeInt64,
			columnbatch.TypeInt64,
			columnbatch.TypeFloat64,
			columnbatch.TypeBytes,
			columnbatch.TypeBytes,
		},
	}
	return snaps, schema
}

func TestMultiColumnarTimeBucketParity(t *testing.T) {
	snaps, schema := buildTimeBucketExecFixtures(t, 4, 2048)
	src := FromMultiFileColumnar(snaps, schema)
	sql := `SELECT service, (ts / 60000) * 60000, COUNT(*), SUM(status), MIN(latency), MAX(latency), AVG(latency)
		FROM logs
		GROUP BY service, (ts / 60000) * 60000
		ORDER BY 1, 2`
	st1, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Release()
	st2, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Release()

	var e1, e2 Exec
	defer e1.Release()
	defer e2.Release()
	e1.Options.Workers = 1
	e2.Options.Workers = 4

	c1, err := st1.RunInto(&e1, src, nil)
	if err != nil {
		t.Fatalf("workers=1 RunInto: %v", err)
	}
	c2, err := st2.RunInto(&e2, src, nil)
	if err != nil {
		t.Fatalf("workers=4 RunInto: %v", err)
	}
	rows := 0
	for c1.Next() {
		rows++
		if !c2.Next() {
			t.Fatal("c2 ended early")
		}
		for col := range c1.Width() {
			v1, v2 := c1.Cell(col), c2.Cell(col)
			if v1.Kind() != v2.Kind() || !bytes.Equal(v1.JSON(), v2.JSON()) {
				t.Fatalf("col %d mismatch: %s vs %s", col, v1.JSON(), v2.JSON())
			}
		}
	}
	if rows == 0 {
		t.Fatalf("expected non-empty result (w1 stats=%+v w4 stats=%+v)", e1.Stats, e2.Stats)
	}
	if c2.Next() {
		t.Fatal("c2 had extra rows")
	}

	// Single-worker warm path must stay 0 allocs/run.
	if allocs := alloctest.PerRun(50, func() {
		if _, err := st1.RunInto(&e1, src, nil); err != nil {
			t.Fatalf("warm RunInto: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("workers=1 warm RunInto allocated %.2f allocs/run, want 0", allocs)
	}

	// Verify mergeGroup does not append to arena when a group key already exists.
	var ms tbMergeScratch
	specs := []columnbatch.TimeBucketAggSpec{{Col: -1, Op: columnbatch.TimeBucketAggCountStar}}
	aggs := []columnbatch.TimeBucketAggState{{Count: 1}}
	mk := tbGroupKey{bucket: 42}
	if !ms.mergeGroup(mk, []byte("svc-alpha"), aggs, true, specs) {
		t.Fatal("first mergeGroup failed")
	}
	arenaLenAfterInsert := len(ms.arena)
	if arenaLenAfterInsert != len("svc-alpha") {
		t.Fatalf("arena len=%d, want %d", arenaLenAfterInsert, len("svc-alpha"))
	}
	if !ms.mergeGroup(mk, []byte("svc-alpha"), aggs, true, specs) {
		t.Fatal("second mergeGroup failed")
	}
	if len(ms.arena) != arenaLenAfterInsert {
		t.Fatalf("duplicate mergeGroup grew arena from %d to %d", arenaLenAfterInsert, len(ms.arena))
	}
	if ms.aggs[0].Count != 2 {
		t.Fatalf("merged count=%d, want 2", ms.aggs[0].Count)
	}
}

func BenchmarkMultiColumnarTimeBucket(b *testing.B) {
	snaps, schema := buildTimeBucketExecFixtures(b, 4, 4096)
	src := FromMultiFileColumnar(snaps, schema)
	sql := `SELECT service, (ts / 60000) * 60000, COUNT(*), SUM(status), AVG(latency)
		FROM logs
		GROUP BY service, (ts / 60000) * 60000`
	st, err := PrepareStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Release()
	for _, workers := range []int{1, 4} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			var e Exec
			defer e.Release()
			e.Options.Workers = workers
			if _, err := st.RunInto(&e, src, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := st.RunInto(&e, src, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
