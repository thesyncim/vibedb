package distributedtxn

import (
	"context"
	"errors"
	"testing"
)

// A commit check runs after the writes are staged, at every isolation level,
// and its error aborts the transaction. A savepoint rollback drops the checks
// registered after it.
func TestCommitCheck(t *testing.T) {
	refused := errors.New("refused")
	for _, isolation := range []IsolationLevel{IsolationSerializable, IsolationSnapshot} {
		ctx := t.Context()
		coord, _, part, _ := newTestCoordinator(t, nil, 0, isolation)
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, 1, []byte("t/a"), []byte("1")); err != nil {
			t.Fatal(err)
		}
		calls := 0
		if err := tx.AddCommitCheck(ctx, func(ctx context.Context, txn uint64, staged func(uint64, []byte) bool) error {
			calls++
			if !staged(1, []byte("t/a")) || staged(1, []byte("t/b")) || staged(2, []byte("t/a")) {
				t.Error("staged reports the wrong keys")
			}
			other, err := coord.Begin(ctx)
			if err != nil {
				return err
			}
			defer other.Rollback(ctx)
			res, err := part.ReadMVCC(ctx, 1, []byte("t/a"), other.ReadCut(), other.ID())
			if err != nil || !res.IntentConflict || res.ConflictTxnID != txn {
				t.Errorf("check ran before the write was staged: %+v, %v", res, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Savepoint(ctx, "s"); err != nil {
			t.Fatal(err)
		}
		if err := tx.AddCommitCheck(ctx, func(context.Context, uint64, func(uint64, []byte) bool) error { return refused }); err != nil {
			t.Fatal(err)
		}
		if err := tx.RollbackTo(ctx, "s"); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(ctx); err != nil || calls != 1 {
			t.Fatalf("commit = %v after %d checks", err, calls)
		}

		tx, err = coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, 1, []byte("t/a"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if err := tx.AddCommitCheck(ctx, func(context.Context, uint64, func(uint64, []byte) bool) error { return refused }); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(ctx); !errors.Is(err, refused) {
			t.Fatalf("commit = %v, want the check's error", err)
		}
		tx, err = coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if v, found, err := tx.Read(ctx, 1, []byte("t/a")); err != nil || !found || string(v) != "1" {
			t.Fatalf("row after a refused commit = %q, %v, %v", v, found, err)
		}
		tx.Rollback(ctx)
	}
}
