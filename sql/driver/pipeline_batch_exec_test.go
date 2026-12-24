package driver

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func openBenchBatchDB(tb testing.TB) (*Database, string) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "batch.vdb")
	db, err := Open(path)
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(context.Background())
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	defer sess.Close()
	if _, err := sess.Exec(context.Background(), `CREATE TABLE batch_items (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		val BIGINT NOT NULL
	)`); err != nil {
		_ = db.Close()
		tb.Fatalf("create table: %v", err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE INDEX batch_items_grp_idx ON batch_items (grp)`); err != nil {
		_ = db.Close()
		tb.Fatalf("create index: %v", err)
	}
	return db, path
}

func queryCount(t *testing.T, db *Database, q string) int64 {
	t.Helper()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	defer sess.Close()
	cur, err := sess.Query(context.Background(), q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("no row for %q", q)
	}
	v, ok := cur.Cell(0).Int64()
	if !ok {
		t.Fatalf("expected int64 for %q, got %s", q, cur.Cell(0).String())
	}
	return v
}

func TestPipelineWriteBatcherParityAndAtomicRollback(t *testing.T) {
	ctx := context.Background()
	db, path := openBenchBatchDB(t)

	b, err := NewPipelineWriteBatcher(ctx, db)
	if err != nil {
		t.Fatalf("NewPipelineWriteBatcher: %v", err)
	}
	insID, err := b.Register(ctx, `INSERT INTO batch_items (id, grp, val) VALUES ($1, $2, $3)`)
	if err != nil {
		t.Fatalf("register insert: %v", err)
	}
	updID, err := b.Register(ctx, `UPDATE batch_items SET val = $2 WHERE id = $1`)
	if err != nil {
		t.Fatalf("register update: %v", err)
	}
	delID, err := b.Register(ctx, `DELETE FROM batch_items WHERE id = $1`)
	if err != nil {
		t.Fatalf("register delete: %v", err)
	}

	// Batch of 16 inserts committed atomically in one transaction / DataSync.
	ops := make([]PipelineWriteOp, 16)
	affected := make([]int64, 16)
	for i := range ops {
		ops[i] = PipelineWriteOp{StmtID: insID, Args: []any{int64(i + 1), int64(i % 4), int64((i + 1) * 10)}}
	}
	res, err := b.ExecBatch(ctx, ops, affected)
	if err != nil || !res.Committed || res.OpsCompleted != 16 || res.FailedIndex != -1 {
		t.Fatalf("insert batch = (%+v, %v)", res, err)
	}
	for i, n := range affected {
		if n != 1 {
			t.Fatalf("affected[%d] = %d, want 1", i, n)
		}
	}

	// Mixed UPDATE + DELETE batch.
	mixed := []PipelineWriteOp{
		{StmtID: updID, Args: []any{int64(1), int64(999)}},
		{StmtID: updID, Args: []any{int64(2), int64(888)}},
		{StmtID: delID, Args: []any{int64(16)}},
	}
	res, err = b.ExecBatch(ctx, mixed, affected)
	if err != nil || !res.Committed || res.OpsCompleted != 3 {
		t.Fatalf("mixed batch = (%+v, %v)", res, err)
	}

	// Mid-batch duplicate PK must roll back EVERY op in the batch atomically.
	badBatch := []PipelineWriteOp{
		{StmtID: insID, Args: []any{int64(100), int64(0), int64(1)}},
		{StmtID: insID, Args: []any{int64(101), int64(0), int64(2)}},
		{StmtID: insID, Args: []any{int64(1), int64(0), int64(3)}}, // duplicate PK
		{StmtID: insID, Args: []any{int64(102), int64(0), int64(4)}},
	}
	res, err = b.ExecBatch(ctx, badBatch, affected)
	if err == nil || !errors.Is(err, ErrDuplicatePrimaryKey) || res.Committed || res.FailedIndex != 2 {
		t.Fatalf("expected dup-PK rollback at index 2, got (%+v, %v)", res, err)
	}
	if got := queryCount(t, db, `SELECT COUNT(*) FROM batch_items`); got != 15 {
		t.Fatalf("row count after rollback = %d, want 15", got)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("close batcher: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	// Reopen and verify full durability (incl. secondary index).
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if got := queryCount(t, reopened, `SELECT COUNT(*) FROM batch_items`); got != 15 {
		t.Fatalf("reopened count = %d, want 15", got)
	}
	if got := queryCount(t, reopened, `SELECT COUNT(*) FROM batch_items WHERE val = 999`); got != 1 {
		t.Fatalf("reopened updated row count = %d, want 1", got)
	}
	if got := queryCount(t, reopened, `SELECT COUNT(*) FROM batch_items WHERE grp = 0`); got != 4 {
		t.Fatalf("reopened secondary-index grp=0 count = %d, want 4", got)
	}
}

func TestGroupCommitterConcurrentFaultIsolation(t *testing.T) {
	ctx := context.Background()
	db, path := openBenchBatchDB(t)

	gc, err := NewGroupCommitter(ctx, db, 64)
	if err != nil {
		t.Fatalf("NewGroupCommitter: %v", err)
	}
	insID, err := gc.Register(ctx, `INSERT INTO batch_items (id, grp, val) VALUES ($1, $2, $3)`)
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	// Seed PK 1 so concurrent clients colliding on PK 1 hit duplicate key errors.
	var seed GroupCommitRequest
	seed.Init()
	seed.StmtID = insID
	seed.Args = []any{int64(1), int64(0), int64(0)}
	if err := gc.Submit(ctx, &seed); err != nil {
		t.Fatalf("seed: %v", err)
	}

	const clients = 16
	const opsPerClient = 8
	var dupErrors atomic.Int64
	var okOps atomic.Int64
	var wg sync.WaitGroup
	wg.Add(clients)
	for c := range clients {
		go func(cid int) {
			defer wg.Done()
			var req GroupCommitRequest
			req.Init()
			req.StmtID = insID
			for j := range opsPerClient {
				id := int64(100 + cid*opsPerClient + j)
				if j == 3 && cid%4 == 0 {
					id = 1 // force duplicate PK collision inside mixed batches
				}
				req.Args = []any{id, int64(cid % 4), id * 10}
				err := gc.Submit(ctx, &req)
				if err != nil {
					if errors.Is(err, ErrDuplicatePrimaryKey) {
						dupErrors.Add(1)
					} else {
						t.Errorf("client %d op %d unexpected err: %v", cid, j, err)
					}
					continue
				}
				if req.Affected != 1 {
					t.Errorf("client %d op %d affected=%d, want 1", cid, j, req.Affected)
				}
				okOps.Add(1)
			}
		}(c)
	}
	wg.Wait()

	wantDups := int64(4)
	wantOK := int64(clients*opsPerClient) - wantDups
	if dupErrors.Load() != wantDups || okOps.Load() != wantOK {
		t.Fatalf("dup=%d (want %d) ok=%d (want %d)", dupErrors.Load(), wantDups, okOps.Load(), wantOK)
	}
	commits, ops, batches := gc.Stats()
	if ops != 1+wantOK || commits != batches || commits == 0 {
		t.Fatalf("unexpected group commit stats: commits=%d ops=%d batches=%d", commits, ops, batches)
	}
	if err := gc.Close(); err != nil {
		t.Fatalf("close gc: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if got := queryCount(t, reopened, `SELECT COUNT(*) FROM batch_items`); got != 1+wantOK {
		t.Fatalf("reopened count = %d, want %d", got, 1+wantOK)
	}
}

func BenchmarkPipelineWriteBatch(b *testing.B) {
	modes := []struct {
		name   string
		method pageio.WALSyncMethod
	}{
		{"fsync", pageio.WALSyncFsync},
		{"fullfsync", pageio.WALSyncFsyncWritethrough},
	}
	prev := pageio.EffectiveWALSyncMethod()
	defer func() { _ = pageio.SetDefaultWALSyncMethod(prev) }()

	for _, mode := range modes {
		if err := pageio.SetDefaultWALSyncMethod(mode.method); err != nil {
			b.Fatalf("SetDefaultWALSyncMethod(%s): %v", mode.name, err)
		}
		for _, n := range []int{1, 8, 16, 32} {
			b.Run(mode.name+"/N="+benchItoa(n), func(b *testing.B) {
				ctx := context.Background()
				db, _ := openBenchBatchDB(b)
				defer db.Close()
				wb, err := NewPipelineWriteBatcher(ctx, db)
				if err != nil {
					b.Fatal(err)
				}
				defer wb.Close()
				insID, err := wb.Register(ctx, `INSERT INTO batch_items (id, grp, val) VALUES ($1, $2, $3)`)
				if err != nil {
					b.Fatal(err)
				}
				ops := make([]PipelineWriteOp, n)
				argBuf := make([][3]any, n)
				affected := make([]int64, n)
				for i := range n {
					ops[i] = PipelineWriteOp{StmtID: insID, Args: argBuf[i][:]}
				}
				var nextID int64 = 1
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					for i := range n {
						argBuf[i][0] = nextID
						argBuf[i][1] = nextID & 15
						argBuf[i][2] = nextID * 10
						nextID++
					}
					if _, err := wb.ExecBatch(ctx, ops, affected); err != nil {
						b.Fatal(err)
					}
				}
				rows := float64(b.N * n)
				b.ReportMetric(rows/b.Elapsed().Seconds(), "rows/s")
			})
		}
	}
}

func BenchmarkConcurrentGroupCommit(b *testing.B) {
	modes := []struct {
		name   string
		method pageio.WALSyncMethod
	}{
		{"fsync", pageio.WALSyncFsync},
		{"fullfsync", pageio.WALSyncFsyncWritethrough},
	}
	prev := pageio.EffectiveWALSyncMethod()
	defer func() { _ = pageio.SetDefaultWALSyncMethod(prev) }()

	for _, mode := range modes {
		if err := pageio.SetDefaultWALSyncMethod(mode.method); err != nil {
			b.Fatalf("SetDefaultWALSyncMethod(%s): %v", mode.name, err)
		}
		for _, clients := range []int{1, 8, 16, 32} {
			b.Run(mode.name+"/clients="+benchItoa(clients), func(b *testing.B) {
				ctx := context.Background()
				db, _ := openBenchBatchDB(b)
				defer db.Close()
				gc, err := NewGroupCommitter(ctx, db, max(clients, 64))
				if err != nil {
					b.Fatal(err)
				}
				defer gc.Close()
				insID, err := gc.Register(ctx, `INSERT INTO batch_items (id, grp, val) VALUES ($1, $2, $3)`)
				if err != nil {
					b.Fatal(err)
				}
				var nextID atomic.Int64
				b.ReportAllocs()
				b.ResetTimer()
				var wg sync.WaitGroup
				wg.Add(clients)
				perClient := max(b.N/clients, 1)
				for range clients {
					go func() {
						defer wg.Done()
						var req GroupCommitRequest
						req.Init()
						req.StmtID = insID
						var args [3]any
						req.Args = args[:]
						for range perClient {
							id := nextID.Add(1)
							args[0] = id
							args[1] = id & 15
							args[2] = id * 10
							if err := gc.Submit(ctx, &req); err != nil {
								b.Error(err)
								return
							}
						}
					}()
				}
				wg.Wait()
				totalOps := float64(clients * perClient)
				commits, _, _ := gc.Stats()
				b.ReportMetric(totalOps/b.Elapsed().Seconds(), "rows/s")
				if commits > 0 {
					b.ReportMetric(totalOps/float64(commits), "ops/sync")
				}
			})
		}
	}
}

func benchItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
