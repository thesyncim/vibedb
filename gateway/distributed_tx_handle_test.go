package gateway

import (
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func newHandleFixture(t testing.TB) (*Executor, *distributedtxn.InteractiveCoordinator) {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	return executor, coord
}

func TestDistributedTxHandleLifecycle(t *testing.T) {
	e, c := newHandleFixture(t)
	ctx := t.Context()
	tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	copyTx := tx
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := tx.Commit(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !tx.IsClean() {
		t.Fatal("canceled commit lost live transaction")
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !copyTx.ReadOnly() || copyTx.IsClean() || copyTx.Txn() != nil {
		t.Fatal("stale handle")
	}
	if _, err := copyTx.Commit(ctx); !errors.Is(err, distributedtxn.ErrTxnClosed) {
		t.Fatal(err)
	}
	fresh, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Rollback(ctx)
	// Force a stale generation even if the pool discards the previous slot
	// (e.g. under the race detector).
	stale := fresh
	stale.generation--
	if err := stale.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stale.Savepoint(context.Background(), "stale"); !errors.Is(err, distributedtxn.ErrTxnClosed) {
		t.Fatal(err)
	}
	if _, err := stale.ExecSQL(ctx, "INSERT INTO messages(id,n) VALUES ('x',1)", nil); !errors.Is(err, distributedtxn.ErrTxnClosed) {
		t.Fatal(err)
	}
	if !fresh.IsClean() {
		t.Fatal("stale handle mutated a new transaction")
	}
}

func TestDistributedTxHandlePinsRaw(t *testing.T) {
	e, c := newHandleFixture(t)
	ctx := t.Context()
	tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw := tx.Txn()
	id := raw.ID()
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if !tx.slot.exposed || tx.slot.active {
		t.Fatal("exposed transaction was recycled")
	}
	for range 64 {
		next, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if raw.ID() != id || !raw.Completed() || next.slot == tx.slot {
			t.Fatal("raw transaction reused")
		}
		if err := next.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDistributedTxHandleConcurrentClose(t *testing.T) {
	e, c := newHandleFixture(t)
	ctx := t.Context()
	tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 32 {
				_ = tx.IsClean()
				_ = tx.Savepoint(context.Background(), "x")
				_ = tx.Rollback(ctx)
			}
		})
	}
	for range 32 {
		next, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !next.IsClean() {
			t.Fatal("new transaction mutated by concurrent stale caller")
		}
		if err := next.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

func BenchmarkDistributedTxHandle(b *testing.B) {
	e, c := newHandleFixture(b)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if err := tx.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDistributedTxHandleCursorRelease(t *testing.T) {
	e, c := newHandleFixture(t)
	ctx := t.Context()
	tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const sql = "SELECT 1"
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := query.PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer compiled.Release()
	cursor, release, err := tx.QueryPrepared(ctx, compiled, tree, nil, query.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if tx.slot.cursors != 1 || tx.slot.active {
		t.Fatal("cursor did not pin its closed slot")
	}
	if !cursor.Next() {
		t.Fatal("missing row")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	next, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Rollback(ctx)
	if err := release(); err != nil || !next.IsClean() {
		t.Fatal("stale release affected another transaction", err)
	}
}

func TestDistributedShardGroupIDParityAndZeroAllocs(t *testing.T) {
	cases := [][2]string{
		{"", ""},
		{"orders_dist", "o0"},
		{"users", "shard-000123"},
		{"very-long-distribution-name-alpha", "replica-group-99"},
	}
	for _, tc := range cases {
		h := fnv.New64a()
		_, _ = h.Write([]byte(tc[0]))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(tc[1]))
		want := h.Sum64()
		if want == 0 {
			want = 1
		}
		got := DistributedShardGroupID(distribution.DistributionName(tc[0]), distribution.ShardID(tc[1]))
		if got != want {
			t.Fatalf("DistributedShardGroupID(%q,%q) = %d, want %d", tc[0], tc[1], got, want)
		}
	}
	dist := distribution.DistributionName("orders_dist")
	shard := distribution.ShardID("shard-000123")
	var sink uint64
	allocs := testing.AllocsPerRun(100, func() {
		sink ^= DistributedShardGroupID(dist, shard)
	})
	if allocs != 0 || sink == 0 {
		t.Fatalf("DistributedShardGroupID allocs=%.2f sink=%d, want 0", allocs, sink)
	}
}

func BenchmarkDistributedShardGroupID(b *testing.B) {
	dist := distribution.DistributionName("orders_dist")
	shard := distribution.ShardID("shard-000123")
	b.ReportAllocs()
	var sink uint64
	for b.Loop() {
		sink += DistributedShardGroupID(dist, shard)
	}
	if sink == 0 {
		b.Fatal("unexpected zero")
	}
}
