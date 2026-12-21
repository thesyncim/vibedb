package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func newWorkspacePGSession(t testing.TB) *postgresSession {
	t.Helper()
	executor, coord := newHandleFixture(t)
	s := &postgresSession{state: driver.SessionIdle, backend: &PostgreSQLBackend{Executor: executor, DistributedTxn: coord}}
	s.authority.Node[0] = 1
	s.authority.Generation = 1
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestPGWireDistributedWorkspace(t *testing.T) {
	ctx := t.Context()
	s := newWorkspacePGSession(t)
	var previous uint64
	for i := range 5 {
		opts := driver.TxOptions{ReadOnly: i%2 == 0}
		if err := s.Begin(ctx, opts); err != nil {
			t.Fatal(err)
		}
		id := s.distTx.Txn().ID()
		if id <= previous || s.distTx.ReadOnly() != opts.ReadOnly {
			t.Fatal("stale transaction state")
		}
		previous = id
		if err := s.distTx.Savepoint(context.Background(), "parent"); err != nil {
			t.Fatal(err)
		}
		inner, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if inner.Txn().ID() == id || inner.ReadOnly() {
			t.Fatal("transaction alias")
		}
		if err := inner.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if err := s.distTx.RollbackTo(context.Background(), "parent"); err != nil {
			t.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkPGWireDistributedBeginRollback(b *testing.B) {
	ctx := b.Context()
	s := newWorkspacePGSession(b)
	b.ReportAllocs()
	for b.Loop() {
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			b.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
