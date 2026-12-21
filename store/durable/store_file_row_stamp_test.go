package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func rowStampTestKey(i int) []byte { return []byte(fmt.Sprintf("row-%05d", i)) }

func rowStampTestValue(i, version int) []byte {
	return []byte(fmt.Sprintf(`{"row":%d,"v":%d,"pad":"stamped-row-payload"}`, i, version))
}

func rowStampTestStamp(i, version int) storeio.RowStamp {
	// Several rows share a commit clock, as rows of one replicated entry do.
	return storeio.RowStamp{Wall: 1_700_000_000_000 + int64(version)*1_000_000 + int64(i/16), Logical: int32(i % 3)}
}

type rowStampWant struct {
	value []byte
	stamp storeio.RowStamp
}

func createRowStampTable(t *testing.T, options Options) (*Table, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stamped.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Create(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() {
		_ = coll.Close()
		_ = file.Close()
	})
	return coll, path
}

func reopenRowStampTable(t *testing.T, path string, options Options) *Table {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	coll, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatalf("Open %s: %v", filepath.Base(path), err)
	}
	t.Cleanup(func() {
		_ = coll.Close()
		_ = file.Close()
	})
	return coll
}

func putStampedRows(t *testing.T, coll *Table, want map[string]rowStampWant, rows []int, version int) {
	t.Helper()
	if err := coll.Update(func(batch *WriteBatch) error {
		for _, i := range rows {
			if err := batch.PutStamped(
				rowStampTestKey(i), rowStampTestValue(i, version), rowStampTestStamp(i, version),
			); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("stamped batch version %d: %v", version, err)
	}
	for _, i := range rows {
		want[string(rowStampTestKey(i))] = rowStampWant{
			value: rowStampTestValue(i, version), stamp: rowStampTestStamp(i, version),
		}
	}
}

// checkRowStamps reads every row by point and by range and compares value and
// stamp with want.
func checkRowStamps(t *testing.T, label string, coll *Table, want map[string]rowStampWant) {
	t.Helper()
	for key, w := range want {
		value, stamp, found, err := coll.GetStamped(nil, []byte(key))
		if err != nil || !found {
			t.Fatalf("%s: GetStamped(%s) found=%v err=%v", label, key, found, err)
		}
		if !bytes.Equal(value, w.value) || stamp != w.stamp {
			t.Fatalf("%s: GetStamped(%s) = %q %+v, want %q %+v", label, key, value, stamp, w.value, w.stamp)
		}
	}
	seen := 0
	var previous []byte
	if _, err := coll.RangeRawStamped(nil, nil, func(key, value []byte, stamp storeio.RowStamp) error {
		if previous != nil && bytes.Compare(previous, key) >= 0 {
			return fmt.Errorf("scan order %q then %q", previous, key)
		}
		previous = append(previous[:0], key...)
		w, ok := want[string(key)]
		if !ok {
			return fmt.Errorf("scan returned unexpected %q", key)
		}
		if !bytes.Equal(value, w.value) || stamp != w.stamp {
			return fmt.Errorf("scan %s = %q %+v, want %q %+v", key, value, stamp, w.value, w.stamp)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatalf("%s: RangeRawStamped: %v", label, err)
	}
	if seen != len(want) {
		t.Fatalf("%s: scan saw %d rows, want %d", label, seen, len(want))
	}
}

// TestStampedRowsSurviveSplitFoldAndCrashReopen writes versioned rows only
// through stamped batches and checks every row's (value, stamp) after leaf
// splits, point deletes, a restamp, a fold, a crash-image journal replay and a
// clean reopen. It also checks that an unstamped write into stamped leaves is
// refused when it is made, not later.
func TestStampedRowsSurviveSplitFoldAndCrashReopen(t *testing.T) {
	for _, unique := range []bool{false, true} {
		t.Run(fmt.Sprintf("unique=%v", unique), func(t *testing.T) {
			testStampedRowsSurviveSplitFoldAndCrashReopen(t, unique)
		})
	}
}

func testStampedRowsSurviveSplitFoldAndCrashReopen(t *testing.T, unique bool) {
	options := syncPrimaryJournalTestOptions()
	options.MaxBatchDocuments = 64
	options.MaxBatchBytes = 1 << 20
	if unique {
		options.Indexes = []store.IndexDefinition{
			{Name: "row_unique", Paths: []string{"/row"}, Unique: true},
		}
	}
	coll, path := createRowStampTable(t, options)
	want := make(map[string]rowStampWant)

	const rows = 1200
	for start := 0; start < rows; start += 48 {
		batch := make([]int, 0, 48)
		for i := start; i < min(start+48, rows); i++ {
			batch = append(batch, i)
		}
		putStampedRows(t, coll, want, batch, 1)
	}
	if coll.primaryLeafSplits.Load() == 0 {
		t.Fatalf("%d stamped rows caused no leaf split", rows)
	}
	checkRowStamps(t, "after splits", coll, want)

	// Point deletes go through the mutation workspace and must keep the
	// stamps of the leaf's other rows.
	for i := 5; i < rows; i += 97 {
		deleted, err := coll.Delete(rowStampTestKey(i))
		if err != nil || !deleted {
			t.Fatalf("Delete(%d) deleted=%v err=%v", i, deleted, err)
		}
		delete(want, string(rowStampTestKey(i)))
	}
	// A restamp of existing rows and a same-value restamp.
	putStampedRows(t, coll, want, []int{1, 2, 3, 600, 1199}, 2)
	if err := coll.Update(func(batch *WriteBatch) error {
		return batch.PutStamped(rowStampTestKey(7), want[string(rowStampTestKey(7))].value, rowStampTestStamp(7, 3))
	}); err != nil {
		t.Fatalf("same-value restamp: %v", err)
	}
	want[string(rowStampTestKey(7))] = rowStampWant{value: want[string(rowStampTestKey(7))].value, stamp: rowStampTestStamp(7, 3)}
	checkRowStamps(t, "after deletes and restamps", coll, want)

	// An unstamped write into stamped leaves is refused at the write.
	if _, err := coll.Put(rowStampTestKey(10), rowStampTestValue(10, 9)); !errors.Is(err, storeio.ErrPrimaryLeafStampUnsupported) {
		t.Fatalf("plain Put into a stamped leaf: %v, want ErrPrimaryLeafStampUnsupported", err)
	}
	if err := coll.Update(func(batch *WriteBatch) error {
		return batch.Put(rowStampTestKey(11), rowStampTestValue(11, 9))
	}); err == nil {
		t.Fatal("plain batch Put into a stamped leaf was accepted")
	}
	if unique {
		if err := coll.Update(func(batch *WriteBatch) error {
			value := []byte(`{"row":12,"v":9}`)
			return batch.PutStamped([]byte("dup"), value, rowStampTestStamp(12, 9))
		}); !errors.Is(err, store.ErrUniqueIndexViolation) {
			t.Fatalf("duplicate unique term: %v, want ErrUniqueIndexViolation", err)
		}
	}
	checkRowStamps(t, "after refused writes", coll, want)

	if len(coll.primaryPendingParents) == 0 {
		t.Log("no pending parents before Flush")
	}
	if err := coll.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if len(coll.primaryPendingParents) != 0 {
		t.Fatalf("Flush left %d pending parents", len(coll.primaryPendingParents))
	}
	checkRowStamps(t, "after fold", coll, want)

	// Journal several stamped batches past the checkpoint, then capture the
	// files at the synced-but-unpublished instant of the last one.
	putStampedRows(t, coll, want, []int{20, 21, 22, 900}, 4)
	if _, err := coll.Delete(rowStampTestKey(23)); err != nil {
		t.Fatal(err)
	}
	delete(want, string(rowStampTestKey(23)))
	crashPath := filepath.Join(filepath.Dir(path), "crash.vibe")
	captured := false
	recoveryJournalPostSyncHook = func() {
		if captured {
			return
		}
		captured = true
		copyFileForCrash(t, path, crashPath)
		copyFileForCrash(t, path+".rjournal", crashPath+".rjournal")
	}
	putStampedRows(t, coll, want, []int{24, 25, rows + 1, rows + 2}, 5)
	recoveryJournalPostSyncHook = nil
	if !captured {
		t.Fatal("post-sync hook never fired")
	}
	checkRowStamps(t, "live before close", coll, want)
	if err := coll.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	crashed := reopenRowStampTable(t, crashPath, options)
	checkRowStamps(t, "crash image replay", crashed, want)
	if err := crashed.Close(); err != nil {
		t.Fatalf("close crash image: %v", err)
	}
	reopened := reopenRowStampTable(t, path, options)
	checkRowStamps(t, "clean reopen", reopened, want)
}
