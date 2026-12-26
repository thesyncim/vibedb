package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestReplayOfFullJournal reopens a table after a crash at the point where its
// journal has no room for another record.
func TestReplayOfFullJournal(t *testing.T) {
	const rows = 500
	options := Options{Backend: BackendPortable, Durability: DurabilitySync, RecoveryJournal: true, ResidentBytes: 64 << 20}
	path := filepath.Join(t.TempDir(), "x")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	table, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	model := make([]string, rows)
	put := func(table *Table, i, n int) {
		model[i] = fmt.Sprintf(`{"n":%d}`, n)
		if _, err := table.Put(fmt.Appendf(nil, "%08d", i), []byte(model[i])); err != nil {
			t.Fatal(err)
		}
	}
	for i := range rows {
		put(table, i, i)
	}
	if err := table.Flush(); err != nil {
		t.Fatal(err)
	}
	changes := 0
	for ; table.journal.Fits(table.options.MaxKeyBytes, table.options.InlineValueBytes); changes++ {
		if changes > 1<<20 {
			t.Fatal("the journal never fills")
		}
		i := changes % rows
		if changes%7 != 0 || model[i] == "" {
			put(table, i, changes)
			continue
		}
		model[i] = ""
		if _, err := table.Delete(fmt.Appendf(nil, "%08d", i)); err != nil {
			t.Fatal(err)
		}
	}

	crashed := filepath.Join(t.TempDir(), "x")
	for _, suffix := range []string{"", ".rjournal"} {
		data, err := os.ReadFile(path + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(crashed+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if file, err = os.OpenFile(crashed, os.O_RDWR, 0); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("open after %d changes: %v", changes, err)
	}
	defer reopened.Close()
	put(reopened, 0, changes)
	for i, want := range model {
		got, found, err := reopened.AppendRaw(nil, fmt.Appendf(nil, "%08d", i))
		if err != nil || string(got) != want || found != (want != "") {
			t.Fatalf("row %d: %s, %v, %v, not %s", i, got, found, err, want)
		}
	}
}
