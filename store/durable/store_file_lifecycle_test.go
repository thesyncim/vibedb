package durable

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCloseRemovesWALRingEntry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "walring-close.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{
		Durability:      DurabilityBufferedVisible,
		RecoveryJournal: true,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		walRings.Delete(tbl)
		_ = f.Close()
	}()

	before := walRingCount.Load()
	if tbl.getOrCreateWALRing() == nil {
		t.Fatal("expected non-nil walRing")
	}
	if _, ok := walRings.Load(tbl); !ok {
		t.Fatal("expected walRings entry to be stored")
	}
	if got := walRingCount.Load(); got != before+1 {
		t.Fatalf("walRingCount after create = %d, want %d", got, before+1)
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, ok := walRings.Load(tbl); ok {
		t.Fatal("walRings entry leaked after Close")
	}
	if got := walRingCount.Load(); got != before {
		t.Fatalf("walRingCount after Close = %d, want %d", got, before)
	}

	// Idempotent Close must not decrement walRingCount again.
	if err := tbl.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := walRingCount.Load(); got != before {
		t.Fatalf("walRingCount after second Close = %d, want %d", got, before)
	}
}
