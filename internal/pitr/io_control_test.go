package pitr

import (
	"context"
	"errors"
	"testing"
)

func TestResilientStoreStreamOwnsSlot(t *testing.T) {
	ctx := t.Context()
	store := NewResilientStore(NewMemoryStore(), ResilientStoreOptions{MaxConcurrency: 1})
	if _, _, err := store.Open(ctx, "missing"); !errors.Is(err, ErrNotFound) || len(store.sem) != 0 {
		t.Fatalf("failed open: err=%v slots=%d", err, len(store.sem))
	}
	if err := store.Put(ctx, "wal/data", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	first, _, err := store.Open(ctx, "wal/data")
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancelCause(ctx)
	cancel(errors.New("stop"))
	if _, err := store.Head(canceled, "wal/data"); err != context.Canceled || len(store.sem) != 1 {
		t.Fatalf("waiting for open stream: err=%v slots=%d", err, len(store.sem))
	}
	if err := first.Close(); err != nil || len(store.sem) != 0 {
		t.Fatalf("close: err=%v slots=%d", err, len(store.sem))
	}
	second, _, err := store.Open(ctx, "wal/data")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := first.Close(); err != nil || len(store.sem) != 1 {
		t.Fatalf("duplicate close: err=%v slots=%d", err, len(store.sem))
	}
}

func TestResilientStoreHeadZeroAlloc(t *testing.T) {
	ctx := t.Context()
	store := NewResilientStore(NewMemoryStore(), ResilientStoreOptions{MaxConcurrency: 2})
	if err := store.Put(ctx, "wal/data", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(1000, func() {
		if _, err := store.Head(ctx, "wal/data"); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("bounded Head allocated %v times", n)
	}
}
