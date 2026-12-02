package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func prefixIntPointReadStore(t *testing.T, name string) (*os.File, *Collection) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(t.TempDir(), name), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := Create(file, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collection.Close() })
	return file, collection
}

// prefixIntPutBatch writes keys in as few batches as the collection's batch
// bound allows.
func prefixIntPutBatch(t *testing.T, collection *Collection, keys [][]byte, value func(int) []byte) {
	t.Helper()
	for first := 0; first < len(keys); first += collection.MaxBatchDocuments() {
		last := min(first+collection.MaxBatchDocuments(), len(keys))
		if err := collection.Update(func(batch *WriteBatch) error {
			for at := first; at < last; at++ {
				if err := batch.Put(keys[at], value(at)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// prefixIntVerifyClosed closes the collection and runs the offline verifier
// over its file, which must be clean; it returns the report.
func prefixIntVerifyClosed(t *testing.T, file *os.File, collection *Collection) VerifyReport {
	t.Helper()
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	if !report.OK() {
		t.Fatalf("Verify findings: %+v", report.Findings)
	}
	return report
}

// TestPointReadFindsVariableWidthIntegerKeys writes keys whose integer part
// varies in width ("@k-2", "@k-13") in one batch, so the leaf stores them in
// byte order with a prefix-integer key stream, and requires every
// acknowledged key to be visible to a point read, not only to a scan; a
// later write of the same key to replace the row; a unique index over the
// rows to accept the same values again; and a delete to find every row.
func TestPointReadFindsVariableWidthIntegerKeys(t *testing.T) {
	file, collection := prefixIntPointReadStore(t, "prefix-int.vibe")
	ids := []int{13, 17, 2, 23, 28, 31, 4, 5, 7}
	keys := make([][]byte, len(ids))
	for at, id := range ids {
		keys[at] = fmt.Appendf(nil, "@lost-%d\x00\x00", id)
	}
	value := func(at int) []byte { return fmt.Appendf(nil, `{"n":%d}`, ids[at]) }
	prefixIntPutBatch(t, collection, keys, value)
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
	for at, key := range keys {
		got, found, err := collection.AppendRaw(nil, key)
		if err != nil || !found || string(got) != string(value(at)) {
			t.Errorf("AppendRaw(%q) = %q/%v/%v, want the acknowledged row", key, got, found, err)
		}
		if contains, err := collection.ContainsKey(key); err != nil || !contains {
			t.Errorf("ContainsKey(%q) = %v/%v, want true", key, contains, err)
		}
	}
	// A write keyed by an existing row replaces it; it must not count it as
	// a new row.
	for at, key := range keys {
		created, err := collection.Put(key, fmt.Appendf(nil, `{"n":%d,"v":2}`, ids[at]))
		if err != nil || created {
			t.Errorf("Put(%q) over an existing row: created=%v err=%v, want a replacement", key, created, err)
		}
	}
	if got := collection.Len(); got != uint64(len(ids)) {
		t.Errorf("Len = %d after replacing every row, want %d", got, len(ids))
	}
	// Each row keeps its own unique term, so writing it again is no
	// violation: the write must find the row it replaces.
	if _, err := collection.CreateUniqueIndex(store.IndexDefinition{
		Name: "n_unique", Paths: []string{"/n"},
	}); err != nil {
		t.Fatal(err)
	}
	for at, key := range keys {
		if created, err := collection.Put(key, value(at)); err != nil || created {
			t.Errorf("Put(%q) under the unique index: created=%v err=%v, want a replacement", key, created, err)
		}
	}
	for _, key := range keys {
		if deleted, err := collection.Delete(key); err != nil || !deleted {
			t.Errorf("Delete(%q) = %v/%v, want the row deleted", key, deleted, err)
		}
	}
	if got := collection.Len(); got != 0 {
		t.Errorf("Len = %d after deleting every row, want 0", got)
	}
	prefixIntVerifyClosed(t, file, collection)
}

// TestPointReadFindsVariableWidthIntegerKeysWideLeaf covers one leaf above
// the 256-row slot geometry holding mixed-width integer keys: a batch that
// rewrites every row through the batch overlay path, and single writes, must
// both find each row instead of counting it as new.
func TestPointReadFindsVariableWidthIntegerKeysWideLeaf(t *testing.T) {
	file, collection := prefixIntPointReadStore(t, "prefix-int-wide.vibe")
	const rows = 400
	keys := make([][]byte, rows)
	for at := range keys {
		keys[at] = fmt.Appendf(nil, "@k-%d", (at*7919)%100000+1)
	}
	prefixIntPutBatch(t, collection, keys, func(at int) []byte { return fmt.Appendf(nil, `{"r":%d}`, at) })
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	prefixIntPutBatch(t, collection, keys, func(at int) []byte { return fmt.Appendf(nil, `{"r":%d,"v":2}`, at) })
	if got := collection.Len(); got != rows {
		t.Fatalf("Len = %d after a batch rewriting every row, want %d", got, rows)
	}
	for at, key := range keys {
		if created, err := collection.Put(key, fmt.Appendf(nil, `{"r":%d,"v":3}`, at)); err != nil || created {
			t.Fatalf("Put(%q) over an existing row: created=%v err=%v", key, created, err)
		}
	}
	if got := collection.Len(); got != rows {
		t.Fatalf("Len = %d after replacing every row, want %d", got, rows)
	}
	for at, key := range keys {
		got, found, err := collection.AppendRaw(nil, key)
		if err != nil || !found || string(got) != fmt.Sprintf(`{"r":%d,"v":3}`, at) {
			t.Fatalf("AppendRaw(%q) = %q/%v/%v", key, got, found, err)
		}
	}
	report := prefixIntVerifyClosed(t, file, collection)
	if report.PageCounts["primary-leaf"] != 1 || report.Documents != rows {
		t.Fatalf("store holds %d rows in %d leaves, want %d rows in one leaf",
			report.Documents, report.PageCounts["primary-leaf"], rows)
	}
}
