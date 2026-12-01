package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestPointReadFindsVariableWidthIntegerKeys writes keys whose integer part
// varies in width ("@k-2", "@k-13") in one batch, so the leaf stores them in
// byte order with a prefix-integer key stream, and requires every
// acknowledged key to be visible to a point read, not only to a scan, and a
// later write of the same key to replace the row.
func TestPointReadFindsVariableWidthIntegerKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prefix-int.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := Create(file, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collection.Close() })
	ids := []int{13, 17, 2, 23, 28, 31, 4, 5, 7}
	key := func(id int) []byte { return fmt.Appendf(nil, "@lost-%d\x00\x00", id) }
	if err := collection.Update(func(batch *WriteBatch) error {
		for _, id := range ids {
			if err := batch.Put(key(id), fmt.Appendf(nil, `{"n":%d}`, id)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	scanned := 0
	if err := collection.RangeRawCurrent(func(_, _ []byte) error {
		scanned++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if scanned != len(ids) {
		t.Fatalf("scan saw %d rows, want %d", scanned, len(ids))
	}
	for _, id := range ids {
		value, found, err := collection.AppendRaw(nil, key(id))
		if err != nil || !found || string(value) != fmt.Sprintf(`{"n":%d}`, id) {
			t.Errorf("AppendRaw(%q) = %q/%v/%v, want the acknowledged row", key(id), value, found, err)
		}
		if contains, err := collection.ContainsKey(key(id)); err != nil || !contains {
			t.Errorf("ContainsKey(%q) = %v/%v, want true", key(id), contains, err)
		}
	}
	// A write keyed by an existing row replaces it; it must not count it as
	// a new row.
	for _, id := range ids {
		created, err := collection.Put(key(id), fmt.Appendf(nil, `{"n":%d,"v":2}`, id))
		if err != nil || created {
			t.Errorf("Put(%q) over an existing row: created=%v err=%v, want a replacement", key(id), created, err)
		}
	}
	if got := collection.Len(); got != uint64(len(ids)) {
		t.Errorf("Len = %d after replacing every row, want %d", got, len(ids))
	}
}
