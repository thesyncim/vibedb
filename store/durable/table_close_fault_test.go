package durable

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestTableCloseCachesTerminalPersistenceError(t *testing.T) {
	getFault, restore := installJournalFaultSeam(t)
	defer restore()
	file, err := os.OpenFile(
		filepath.Join(t.TempDir(), "terminal-close.vjc"),
		os.O_CREATE|os.O_RDWR, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := Create(file, Options{Backend: BackendPortable, ResidentBytes: 32 << 20, CheckpointStrength: CheckpointPowerSafe,
		Durability: DurabilityBufferedVisible,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := table.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Put([]byte("k"), []byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	fault.Program(storeio.JournalFaultPlan{
		Phase:       storeio.JournalFaultENOSPCAppend,
		AppendIndex: fault.Appends(),
	})
	flushErr := table.Flush()
	if flushErr == nil || !fault.Faulted() {
		t.Fatalf("faulted Flush = %v, fired=%v", flushErr, fault.Faulted())
	}
	first := table.Close()
	if first == nil || !errors.Is(first, flushErr) {
		t.Fatalf("first Close = %v, want sticky Flush error %v", first, flushErr)
	}
	if !table.CloseCompleted() {
		t.Fatal("terminal Close did not release the table's descriptor borrow")
	}
	if second := table.Close(); second != first {
		t.Fatalf("second Close = %v, want cached exact error %v", second, first)
	}
}
