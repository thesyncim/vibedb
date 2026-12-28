package durable

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

func TestDurableDatabaseOpenRemovesCanonicalOrphanJournals(t *testing.T) {
	dir := t.TempDir()
	options := testDatabaseOptions()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateTable("orders", options); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	primary := filepath.Join(dir, testTableFilename(t, "orders"))
	journal := RecoveryJournalPath(primary)
	if err := os.Remove(primary); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(dir, "application.rjournal")
	if err := os.WriteFile(unrelated, []byte("owned elsewhere"), 0o600); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Len() != 0 {
		t.Fatalf("catalog length after orphan cleanup = %d, want 0", reopened.Len())
	}
	if _, err := os.Stat(journal); !os.IsNotExist(err) {
		t.Fatalf("canonical orphan journal survived startup: %v", err)
	}
	if contents, err := os.ReadFile(unrelated); err != nil || string(contents) != "owned elsewhere" {
		t.Fatalf("unrelated sidecar changed = %q, %v", contents, err)
	}
}

func TestDurableDatabaseOpenFailsWhenOrphanJournalCleanupFails(t *testing.T) {
	dir := t.TempDir()
	filename := testTableFilename(t, "orders") + tablename.JournalSuffix
	orphan := filepath.Join(dir, filename)
	if err := os.Mkdir(orphan, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphan, "blocker"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()}); err == nil {
		t.Fatal("OpenDatabase accepted an orphan journal it could not remove")
	}
}

func TestDurableDatabaseCloseRetainsOwnershipUntilSnapshotRelease(t *testing.T) {
	db := newTestDatabase(t, "orders")
	dir := db.Dir()
	collection, _ := db.Table("orders")
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx, ok := db.collectionIdx.GetString("orders")
	if !ok {
		_ = snapshot.Close()
		t.Fatal("missing orders entry")
	}
	entry := &db.entries[idx]
	first := db.Close()
	if !errors.Is(first, storeio.ErrLeasesActive) {
		_ = snapshot.Close()
		t.Fatalf("first Database.Close = %v, want %v", first, storeio.ErrLeasesActive)
	}
	if db.CloseCompleted() || db.state != databaseClosing || len(db.entries) == 0 || entry.isCloseDone() {
		_ = snapshot.Close()
		t.Fatalf("incomplete database close = completed %v state %v entries len %d entry done %v",
			db.CloseCompleted(), db.state, len(db.entries), entry.isCloseDone())
	}
	if _, err := entry.file.Stat(); err != nil {
		_ = snapshot.Close()
		t.Fatalf("owner descriptor closed while engine teardown was retryable: %v", err)
	}
	if _, ok := db.Table("orders"); ok {
		_ = snapshot.Close()
		t.Fatal("closing database still admitted catalog lookup")
	}
	if _, err := db.CreateTable("later", testDatabaseOptions()); !errors.Is(err, ErrDatabaseClosed) {
		_ = snapshot.Close()
		t.Fatalf("create during closing = %v, want %v", err, ErrDatabaseClosed)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	second := db.Close()
	if second != nil {
		t.Fatalf("retry Database.Close = %v", second)
	}
	if !db.CloseCompleted() || db.entries != nil || !entry.isCloseDone() {
		t.Fatalf("completed database close = completed %v entries nil %v entry done %v",
			db.CloseCompleted(), db.entries == nil, entry.isCloseDone())
	}
	if _, err := entry.file.Stat(); err == nil {
		t.Fatal("owner descriptor remained open after completed teardown")
	}
	if repeated := db.Close(); repeated != second {
		t.Fatalf("repeated Database.Close = %v, want cached exact %v", repeated, second)
	}
	reopened, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatalf("reopen after retry-completed close: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDurableDatabaseConcurrentCloseConvergesAfterRetry(t *testing.T) {
	db := newTestDatabase(t, "orders")
	collection, _ := db.Table("orders")
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	const callers = 8
	run := func() []error {
		results := make([]error, callers)
		var wait sync.WaitGroup
		for i := range results {
			wait.Add(1)
			go func() {
				defer wait.Done()
				results[i] = db.Close()
			}()
		}
		wait.Wait()
		return results
	}
	for i, err := range run() {
		if !errors.Is(err, storeio.ErrLeasesActive) {
			_ = snapshot.Close()
			t.Fatalf("concurrent blocked Close %d = %v", i, err)
		}
	}
	if db.CloseCompleted() {
		_ = snapshot.Close()
		t.Fatal("concurrent blocked closes reported completion")
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	for i, err := range run() {
		if err != nil {
			t.Fatalf("concurrent completing Close %d = %v", i, err)
		}
	}
	if !db.CloseCompleted() {
		t.Fatal("concurrent Close retries did not converge")
	}
}

// Given names with no canonical UTF-8 representation inside the portable byte
// bound, when they are used, then creation is refused.
func TestDurableDatabaseRejectsUnrepresentableTableNames(t *testing.T) {
	db := newTestDatabase(t)
	for _, name := range []string{
		"", "\xff\xfe", strings.Repeat("x", MaxTableNameBytes+1),
		strings.Repeat("\u00e9", MaxTableNameBytes/2+1),
	} {
		if _, err := db.CreateTable(name, testDatabaseOptions()); err != ErrTableName {
			t.Errorf("CreateTable(%q)=%v want %v", name, err, ErrTableName)
		}
	}
}

func TestDurableDatabasePortableTableFilenameRoundTrip(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	names := []string{
		"CON", "Orders", "a/b", `a\b`, "name. ",
		"caf\u00e9", "cafe\u0301", strings.Repeat("x", MaxTableNameBytes),
	}
	for _, name := range names {
		collection, err := db.CreateTable(name, testDatabaseOptions())
		if err != nil {
			t.Fatalf("CreateTable(%q): %v", name, err)
		}
		mustPut(t, collection, "key", `{"ok":true}`)
		filename := testTableFilename(t, name)
		if filename != strings.ToLower(filename) ||
			!strings.HasPrefix(filename, collectionFilePrefix) ||
			!strings.HasSuffix(filename, collectionFileSuffix) {
			t.Fatalf("non-portable filename %q for %q", filename, name)
		}
		if got := len(filename + recoveryJournalSuffix); got > 255 {
			t.Fatalf("paired filename for %q is %d bytes", name, got)
		}
		if _, err := os.Stat(filepath.Join(dir, filename)); err != nil {
			t.Fatalf("encoded primary for %q: %v", name, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	want := slices.Clone(names)
	slices.Sort(want)
	if got := reopened.Names(nil); !slices.Equal(got, want) {
		t.Fatalf("reopened names = %q, want %q", got, want)
	}
}

func TestDurableDatabaseRejectsDirectNameLayout(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, "orders"+collectionFileSuffix)
	if err := os.WriteFile(legacy, []byte("not a catalog table"), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if !errors.Is(err, ErrUnsupportedDatabaseLayout) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("direct-name OpenDatabase = %v, want unsupported layout", err)
	}
}

func TestDurableDatabaseRejectsEncodedSymlinkPrimary(t *testing.T) {
	dir := t.TempDir()
	outsideDir := t.TempDir()
	outside := filepath.Join(outsideDir, "outside.vjc")
	const contents = "outside must remain untouched"
	if err := os.WriteFile(outside, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	base := testTableFilename(t, "escaped")
	primary := filepath.Join(dir, base)
	if err := os.Symlink(outside, primary); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if db != nil {
		_ = db.Close()
	}
	if !errors.Is(err, ErrUnsupportedDatabaseLayout) {
		t.Fatalf("encoded-symlink OpenDatabase = %v, want unsupported layout", err)
	}
	got, readErr := os.ReadFile(outside)
	if readErr != nil || string(got) != contents {
		t.Fatalf("outside target changed: contents %q, error %v", got, readErr)
	}
	if _, statErr := os.Stat(primary + recoveryJournalSuffix); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("lexical recovery journal was created: %v", statErr)
	}
}

func TestDurableDatabaseRejectsEncodedDirectoryPrimary(t *testing.T) {
	dir := t.TempDir()
	base := testTableFilename(t, "directory")
	if err := os.Mkdir(filepath.Join(dir, base), 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if db != nil {
		_ = db.Close()
	}
	if !errors.Is(err, ErrUnsupportedDatabaseLayout) {
		t.Fatalf("encoded-directory OpenDatabase = %v, want unsupported layout", err)
	}
}

func TestDurableDatabaseRejectsCaseAliasesBeforeOrphanCleanup(t *testing.T) {
	canonical := testTableFilename(t, "o")
	variants := []string{
		strings.ToUpper(canonical[:1]) + canonical[1:],
		strings.Replace(canonical, "6f", "6F", 1),
		strings.TrimSuffix(canonical, collectionFileSuffix) + ".VJC",
	}
	for _, variant := range variants {
		t.Run(variant, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, variant), []byte("alias"), 0o600); err != nil {
				t.Fatal(err)
			}
			journal := filepath.Join(dir, canonical+recoveryJournalSuffix)
			if err := os.WriteFile(journal, []byte("must survive"), 0o600); err != nil {
				t.Fatal(err)
			}
			db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
			if db != nil {
				_ = db.Close()
			}
			if !errors.Is(err, ErrUnsupportedDatabaseLayout) {
				t.Fatalf("OpenDatabase = %v, want unsupported layout", err)
			}
			if got, readErr := os.ReadFile(journal); readErr != nil || string(got) != "must survive" {
				t.Fatalf("validation followed orphan cleanup: contents %q, error %v", got, readErr)
			}
		})
	}

	t.Run("journal suffix", func(t *testing.T) {
		dir := t.TempDir()
		alias := canonical + ".RJOURNAL"
		if err := os.WriteFile(filepath.Join(dir, alias), []byte("alias"), 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
		if db != nil {
			_ = db.Close()
		}
		if !errors.Is(err, ErrUnsupportedDatabaseLayout) {
			t.Fatalf("OpenDatabase = %v, want unsupported layout", err)
		}
	})
}

func TestDurableDatabaseFreezesRelativeDirectoryBeforeWorkingDirectoryChanges(t *testing.T) {
	base := t.TempDir()
	other := t.TempDir()
	t.Chdir(base)
	db, err := OpenDatabase("catalog", DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	wantDir, err := filepath.EvalSymlinks(filepath.Join(base, "catalog"))
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if db.Dir() != wantDir || !filepath.IsAbs(db.Dir()) {
		_ = db.Close()
		t.Fatalf("database directory = %q, want stable absolute %q", db.Dir(), wantDir)
	}

	t.Chdir(other)
	collection, err := db.CreateTable("after-chdir", testDatabaseOptions())
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	mustPut(t, collection, "key", `{"ok":true}`)
	baseName := testTableFilename(t, "after-chdir")
	if _, err := os.Stat(filepath.Join(wantDir, baseName)); err != nil {
		_ = db.Close()
		t.Fatalf("table was not created in original directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(other, "catalog", baseName)); !errors.Is(err, os.ErrNotExist) {
		_ = db.Close()
		t.Fatalf("working-directory change received database state: %v", err)
	}
	if err := db.DropTable("after-chdir"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(wantDir, baseName)); !errors.Is(err, os.ErrNotExist) {
		_ = db.Close()
		t.Fatalf("DropTable left original primary: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// Given a zero and a closed Database, when they are used, then they report
// closure rather than panicking.
func TestDurableDatabaseZeroAndClosed(t *testing.T) {
	var nilDB *Database
	if _, err := nilDB.Snapshot(); err != ErrDatabaseClosed {
		t.Fatalf("nil Snapshot=%v", err)
	}
	if nilDB.Len() != 0 || nilDB.Names(nil) != nil || nilDB.Dir() != "" {
		t.Fatal("a nil database reported contents")
	}
	if err := nilDB.Close(); err != nil {
		t.Fatalf("nil Close=%v", err)
	}

	db := newTestDatabase(t, "orders")
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := db.Snapshot(); err != ErrDatabaseClosed {
		t.Fatalf("closed Snapshot=%v", err)
	}
	if _, err := db.CreateTable("more", testDatabaseOptions()); err != ErrDatabaseClosed {
		t.Fatalf("closed CreateTable=%v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close=%v", err)
	}

	var zero DatabaseSnapshot
	if zero.Len() != 0 || zero.AppendNames(nil) != nil {
		t.Fatal("the zero snapshot is not empty")
	}
	if _, ok := zero.Table("anything"); ok {
		t.Fatal("the zero snapshot resolved a name")
	}
	zero.All(func(string, *Snapshot) bool {
		t.Fatal("the zero snapshot iterated an entry")
		return false
	})
	if err := zero.Close(); err != nil {
		t.Fatalf("zero Close=%v", err)
	}
}

// Given a capture written into reused storage, when SnapshotInto is called
// again, then the previous capture's leases are released rather than leaked.
//
// The bound is what proves it: with N leases configured, a loop of more than N
// captures that never released would fail on the first capture past the bound.
// TestDurableDatabaseSnapshotMaterializesDeferredLanes is the database-level
// variant of TestFileSnapshotPointScanAgreement. A DatabaseSnapshot captures
// every member table under one held set of writers and gates, and a
// deferred-canonical lane's captured primary root can trail its live router — a
// point read walks the captured root's live structures while an ordered scan
// walks its sealed parents, so the two disagree until the pending parents are
// folded in. The single-table [Table.Snapshot] materializes them under
// one writer hold; the database capture has to do the same for every member
// without opening a window between a member's materialize and its pin. If it
// does not, a member's scan comes up short of its own point reads exactly as the
// table-level bug did — and that is what surfaced as a durable join
// returning zero rows for a clear match, because a join reads its inner side
// through the database cut's ordered scan.
//
// Both deferred lanes are covered, and the cut's stability is pinned the same
// way the table test pins it: mutating any member after the capture must
// not move what the capture sees, because the lease holds the captured
// generation against the reclaimer.
func TestDurableDatabaseSnapshotMaterializesDeferredLanes(t *testing.T) {
	syncJournal := testDatabaseOptions()
	syncJournal.Durability = DurabilitySync
	buffered := testDatabaseOptions()
	buffered.Durability = DurabilityBufferedVisible
	buffered.CheckpointStrength = CheckpointFilesystem

	for _, mode := range []struct {
		name string
		opts Options
	}{
		{"sync-journal", syncJournal},
		{"buffered", buffered},
	} {
		t.Run(mode.name, func(t *testing.T) {
			db, err := OpenDatabase(t.TempDir(), DatabaseOptions{Options: mode.opts})
			if err != nil {
				t.Fatalf("OpenDatabase: %v", err)
			}
			defer func() { _ = db.Close() }()

			names := []string{"a", "b"}
			for _, name := range names {
				coll, err := db.CreateTable(name, mode.opts)
				if err != nil {
					t.Fatalf("CreateTable(%s): %v", name, err)
				}
				// Seed then update the same key so the second Put stages a deferred
				// parent on the sealed graph — the exact configuration whose captured
				// root trails its router.
				mustPut(t, coll, "k", `{"v":0}`)
				mustPut(t, coll, "k", `{"v":1}`)
			}

			cut, err := db.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			defer func() { _ = cut.Close() }()

			scanKey := func(snap *Snapshot) []byte {
				t.Helper()
				var scanned []byte
				if _, err := snap.RangeRawBuffer(nil, func(key, value []byte) error {
					if string(key) == "k" {
						scanned = append([]byte(nil), value...)
					}
					return nil
				}); err != nil {
					t.Fatalf("RangeRawBuffer: %v", err)
				}
				return scanned
			}

			for _, name := range names {
				snap, ok := cut.Table(name)
				if !ok {
					t.Fatalf("table %q absent from the cut", name)
				}
				point, ok, err := snap.AppendRaw(nil, []byte("k"))
				if err != nil || !ok {
					t.Fatalf("%s: snapshot point read: ok=%v err=%v", name, ok, err)
				}
				scanned := scanKey(snap)
				if string(point) != string(scanned) {
					t.Errorf("%s: SNAPSHOT SELF-DISAGREEMENT: point=%s scan=%s", name, point, scanned)
				}
				if string(point) != `{"v":1}` {
					t.Errorf("%s: snapshot lost the acknowledged write: point=%s", name, point)
				}
			}

			// Mutate every member after the cut; neither member of the cut may move.
			for _, name := range names {
				coll, _ := db.Table(name)
				mustPut(t, coll, "k", `{"v":2}`)
			}
			for _, name := range names {
				snap, _ := cut.Table(name)
				point, ok, err := snap.AppendRaw(nil, []byte("k"))
				if err != nil || !ok {
					t.Fatalf("%s: old-cut point read after new put: ok=%v err=%v", name, ok, err)
				}
				if string(point) != `{"v":1}` {
					t.Errorf("%s: CUT MOVED after a later mutation: point=%s (want {\"v\":1})", name, point)
				}
				if scanned := scanKey(snap); string(scanned) != `{"v":1}` {
					t.Errorf("%s: CUT SCAN MOVED after a later mutation: scan=%s (want {\"v\":1})", name, scanned)
				}
			}
		})
	}
}

func TestDurableDatabaseSnapshotIntoReleasesThePreviousCapture(t *testing.T) {
	options := testDatabaseOptions()
	options.MaxSnapshotLeases = 4
	db, err := OpenDatabase(t.TempDir(), DatabaseOptions{Options: options})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	defer func() { _ = db.Close() }()
	c, err := db.CreateTable("orders", options)
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	mustPut(t, c, "o1", `{"n":1}`)

	var capture DatabaseSnapshot
	for i := range 40 {
		if err := db.SnapshotInto(&capture); err != nil {
			t.Fatalf("SnapshotInto #%d: %v", i, err)
		}
		if capture.Len() != 1 {
			t.Fatalf("Len=%d want 1", capture.Len())
		}
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("idempotent Close: %v", err)
	}
}
