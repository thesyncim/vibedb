package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func newFKBatchHarness(tb testing.TB, parents int) (*Executor, *distributedtxn.InteractiveCoordinator, *countingParticipants) {
	tb.Helper()
	exec, _ := buildFKTestSnapshot(tb, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT)`},
		{"children", `CREATE TABLE children (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents (id))`},
	}, false)
	parts := &countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		tb.Fatal(err)
	}
	if parents > 0 {
		ctx := context.Background()
		var ws DistributedTxWorkspace
		sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
		if err != nil {
			tb.Fatal(err)
		}
		var b strings.Builder
		b.WriteString("INSERT INTO parents (id, code) VALUES ")
		for i := range parents {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d, 'c%d')", i, i)
		}
		text := b.String()
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, text); err != nil {
			tb.Fatal(err)
		}
		if _, err := sess.ExecParsed(ctx, &parsed, text, nil); err != nil {
			tb.Fatal(err)
		}
		if _, err := sess.Commit(ctx); err != nil {
			tb.Fatal(err)
		}
	}
	return exec, coord, parts
}

func childInsertSQL(from, to int, pidFn func(int) string) string {
	var b strings.Builder
	b.WriteString("INSERT INTO children (id, pid) VALUES ")
	for i := from; i < to; i++ {
		if i > from {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, %s)", i, pidFn(i))
	}
	return b.String()
}

func TestClusterForeignKeyBatchParentChecks(t *testing.T) {
	exec, coord, parts := newFKBatchHarness(t, 100)
	run := func(text string) (driver.Result, int64, int64, error) {
		t.Helper()
		ctx := context.Background()
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, text); err != nil {
			t.Fatal(err)
		}
		var ws DistributedTxWorkspace
		sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sess.Rollback(ctx) }()
		parts.reset()
		res, err := sess.ExecParsed(ctx, &parsed, text, nil)
		return res, parts.points.Load(), parts.batches.Load(), err
	}

	// 1. 100 distinct parents: batched in parallel across shards.
	res, pts, batches, err := run(childInsertSQL(0, 100, func(i int) string { return fmt.Sprint(i) }))
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("child insert 100: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("child insert 100: points=%d batches=%d", pts, batches)

	// 2. 1-row child insert.
	res, pts, batches, err = run(childInsertSQL(0, 1, func(i int) string { return "0" }))
	if err != nil || res.RowsAffected != 1 {
		t.Fatalf("child insert 1: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("child insert 1: points=%d batches=%d", pts, batches)

	// 3. Lowest missing parent wins (row 37 missing, row 72 also missing).
	_, pts, batches, err = run(childInsertSQL(0, 100, func(i int) string {
		if i == 37 {
			return "937"
		}
		if i == 72 {
			return "972"
		}
		return fmt.Sprint(i)
	}))
	if !errors.Is(err, driver.ErrForeignKeyViolation) || !strings.Contains(err.Error(), "937") {
		t.Fatalf("missing parent order: got %v, want 23503 naming 937", err)
	}
	t.Logf("child insert 100 missing(37,72): points=%d batches=%d", pts, batches)

	// 4. NULL FK skipped cleanly.
	res, pts, batches, err = run(childInsertSQL(0, 100, func(i int) string {
		if i == 50 {
			return "NULL"
		}
		return fmt.Sprint(i)
	}))
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("child insert 100 with NULL: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("child insert 100 with NULL: points=%d batches=%d", pts, batches)

	// 5. Duplicate parent references checked once.
	res, pts, batches, err = run(childInsertSQL(0, 100, func(i int) string { return fmt.Sprint(i % 2) }))
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("child insert 100 dup parents: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("child insert 100 dup parents: points=%d batches=%d", pts, batches)

	// 6. Staged parent written in the same transaction is visible.
	ctx := context.Background()
	var ws DistributedTxWorkspace
	sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Rollback(ctx) }()
	for _, stmt := range []string{
		"INSERT INTO parents (id, code) VALUES (500, 's500'), (501, 's501')",
		"INSERT INTO children (id, pid) VALUES (500, 500), (501, 501), (502, 1)",
	} {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, stmt); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.ExecParsed(ctx, &parsed, stmt, nil); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
}

func BenchmarkClusterForeignKeyChildInsert(b *testing.B) {
	exec, coord, parts := newFKBatchHarness(b, 100)
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"child-insert-1", childInsertSQL(0, 1, func(i int) string { return "0" })},
		{"child-insert-100", childInsertSQL(0, 100, func(i int) string { return fmt.Sprint(i) })},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var parser sqlast.Parser
			var parsed sqlast.Statement
			if err := parser.ParseStatement(&parsed, tc.sql); err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			var ws DistributedTxWorkspace
			run := func() {
				sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := sess.ExecParsed(ctx, &parsed, tc.sql, nil); err != nil {
					b.Fatal(err)
				}
				if err := sess.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
			run()
			parts.reset()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				run()
			}
			b.StopTimer()
			b.ReportMetric(float64(parts.points.Load()+parts.batches.Load())/float64(b.N), "rt/op")
		})
	}
}

type zeroAllocParticipants struct {
	*ShardParticipantAdapter
	out [4][]distributedtxn.ParticipantReadResult
}

func (p *zeroAllocParticipants) ReadMVCCBatch(_ context.Context, groupID uint64, keys [][]byte, _ hlc.ReadCut, _ uint64) ([]distributedtxn.ParticipantReadResult, error) {
	slot := int(groupID) % len(p.out)
	if cap(p.out[slot]) < len(keys) {
		p.out[slot] = make([]distributedtxn.ParticipantReadResult, len(keys))
	}
	res := p.out[slot][:len(keys)]
	for i := range res {
		res[i] = distributedtxn.ParticipantReadResult{Decision: hlc.ReadVisible, Found: true}
	}
	return res, nil
}

func (p *zeroAllocParticipants) ReadMVCCBatchInto(_ context.Context, _ uint64, keys [][]byte, _ hlc.ReadCut, _ uint64, scratch *distributedtxn.ScanScratch) ([]distributedtxn.ParticipantReadResult, error) {
	res := scratch.AllocBatchResults(len(keys))
	for i := range res {
		res[i] = distributedtxn.ParticipantReadResult{Decision: hlc.ReadVisible, Found: true}
	}
	return res, nil
}

func TestClusterForeignKeyBatchZeroAlloc(t *testing.T) {
	exec, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT)`},
		{"children", `CREATE TABLE children (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents (id))`},
	}, false)
	parts := &zeroAllocParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var ws DistributedTxWorkspace
	sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Rollback(ctx) }()
	groups := make([]uint64, 16)
	keys := make([][]byte, 16)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "parents\x00\x00\x01%04d", i)
		groups[i] = uint64(i % 2)
	}
	var scratch requiredParentsScratch
	rp := requiredParents{session: sess}
	if _, err := rp.requireBatch(ctx, &scratch, groups, keys, nil); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := rp.requireBatch(ctx, &scratch, groups, keys, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("requireBatch warm allocs = %v, want 0", allocs)
	}
	var readScratch distributedtxn.ScanScratch
	if _, err := sess.txn.ReadLatestBatchInto(ctx, groups[0], keys[:8], &readScratch); err != nil {
		t.Fatal(err)
	}
	latestAllocs := testing.AllocsPerRun(50, func() {
		if _, err := sess.txn.ReadLatestBatchInto(ctx, groups[0], keys[:8], &readScratch); err != nil {
			t.Fatal(err)
		}
	})
	if latestAllocs != 0 {
		t.Fatalf("ReadLatestBatchInto warm allocs = %v, want 0", latestAllocs)
	}
}
