package distributedtxn

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// A read-only transaction validates no reads at commit, so reading more
// keys than MaxKeys must not be refused, and writes must be.
func TestInteractiveReadOnlyReadsAreUnbounded(t *testing.T) {
	ctx := context.Background()
	participants := NewMemoryParticipantStore()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: NewMemoryDecisionStore(),
		Participants: participants, MaxGroups: 2, MaxKeys: 3, MaxBytes: 1 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	const n = 10
	for i := range n {
		w, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Put(ctx, 1, fmt.Appendf(nil, "k%02d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rw, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var readErr error
	for i := 0; i < n && readErr == nil; i++ {
		_, _, readErr = rw.Read(ctx, 1, fmt.Appendf(nil, "k%02d", i))
	}
	if !errors.Is(readErr, ErrTxnLimitExceeded) {
		t.Fatalf("read-write transaction read %d keys past MaxKeys=3: %v", n, readErr)
	}
	_ = rw.Rollback(ctx)

	ro, err := coord.BeginWithOptions(ctx, BeginOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		v, ok, err := ro.Read(ctx, 1, fmt.Appendf(nil, "k%02d", i))
		if err != nil || !ok || string(v) != "v" {
			t.Fatalf("read-only read %d: %q %t %v", i, v, ok, err)
		}
	}
	if ro.IsClean() {
		t.Fatal("read-only transaction with reads reports clean")
	}
	if err := ro.Put(ctx, 1, []byte("x"), []byte("y")); !errors.Is(err, ErrTxnReadOnly) {
		t.Fatalf("read-only Put: %v", err)
	}
	if err := ro.Delete(ctx, 1, []byte("k00")); !errors.Is(err, ErrTxnReadOnly) {
		t.Fatalf("read-only Delete: %v", err)
	}
	if _, err := ro.Commit(ctx); err != nil {
		t.Fatalf("read-only commit: %v", err)
	}
	// A reused transaction slot must not inherit read-only mode.
	if err := coord.BeginInto(ctx, BeginOptions{}, ro); err != nil {
		t.Fatal(err)
	}
	if err := ro.Put(ctx, 1, []byte("x"), []byte("y")); err != nil {
		t.Fatalf("reused read-write Put: %v", err)
	}
	_ = ro.Rollback(ctx)
}
