package distributedtxn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/settings"
)

func TestInteractiveBeginOptionWriteLimits(t *testing.T) {
	ctx := context.Background()
	coord, _, _, _ := newTestCoordinator(t, nil, 50*time.Millisecond, IsolationSerializable)

	tx := new(InteractiveTxn)
	if err := coord.BeginInto(ctx, BeginOptions{MaxWriteKeys: 2}, tx); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("v")); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if err := tx.Put(ctx, 2, []byte("k2"), []byte("v")); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	// Rewriting a staged key does not count as a new key.
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("vv")); err != nil {
		t.Fatalf("rewrite k1: %v", err)
	}
	err := tx.Put(ctx, 1, []byte("k3"), []byte("v"))
	var limit *settings.LimitError
	if !errors.As(err, &limit) || limit.SQLState() != "53400" || limit.Setting != settings.MaxTransactionWriteKeys {
		t.Fatalf("third key: got %v, want 53400 on %s", err, settings.MaxTransactionWriteKeys)
	}
	if got, want := err.Error(), "transaction write key count exceeds vibedb.max_transaction_write_keys (2)"; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if err := coord.BeginInto(ctx, BeginOptions{MaxWriteBytes: 8}, tx); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("1234")); err != nil {
		t.Fatalf("Put within bytes: %v", err)
	}
	err = tx.Put(ctx, 1, []byte("k2"), []byte("12345"))
	if !errors.As(err, &limit) || limit.Setting != settings.MaxTransactionWriteBytes {
		t.Fatalf("bytes: got %v, want 53400 on %s", err, settings.MaxTransactionWriteBytes)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Zero is unlimited, and the limits do not leak into the next transaction
	// reusing the same object.
	if err := coord.BeginInto(ctx, BeginOptions{}, tx); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	for i := 0; i < 16; i++ {
		if err := tx.Put(ctx, 1, []byte{'k', byte(i)}, []byte("0123456789")); err != nil {
			t.Fatalf("unlimited Put %d: %v", i, err)
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
}
