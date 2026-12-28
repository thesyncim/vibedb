package durable

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

func mustTxnUpdate2(t testing.TB, db *Database, aKey, aDoc, bKey, bDoc string) {
	t.Helper()
	if err := db.Update(func(batch *DatabaseBatch) error {
		a, err := batch.Table("a")
		if err != nil {
			return err
		}
		b, err := batch.Table("b")
		if err != nil {
			return err
		}
		if err := a.Put([]byte(aKey), []byte(aDoc)); err != nil {
			return err
		}
		return b.Put([]byte(bKey), []byte(bDoc))
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
}

func reopenTxnDatabase(t testing.TB, dir string) *Database {
	t.Helper()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func collectionFilename(t testing.TB, name string) string {
	t.Helper()
	filename, ok := tablename.Encode(name)
	if !ok {
		t.Fatalf("encode %q", name)
	}
	return filename
}

func openTransactionCatalogForTest(
	t testing.TB, dir string, options Options, names ...string,
) ([]*Table, *TxnLog) {
	t.Helper()
	files := make([]*os.File, 0, len(names))
	requests := make([]TransactionTableOpen, 0, len(names))
	for _, name := range names {
		file, err := os.OpenFile(
			filepath.Join(dir, collectionFilename(t, name)), os.O_RDWR, 0,
		)
		if err != nil {
			for _, opened := range files {
				_ = opened.Close()
			}
			t.Fatal(err)
		}
		files = append(files, file)
		requests = append(requests, TransactionTableOpen{
			File: file, Options: options,
		})
	}
	collections, log, err := OpenTablesWithTransactions(
		dir, TxnLogOptions{}, requests,
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("OpenTablesWithTransactions: %v", err)
	}
	t.Cleanup(func() {
		for _, collection := range collections {
			_ = collection.Close()
		}
		if log != nil {
			_ = log.Close()
		}
		for _, file := range files {
			_ = file.Close()
		}
	})
	return collections, log
}

func TestOpenTablesWithTransactionsDirectoryIdentityFailsClosed(t *testing.T) {
	txnDir := t.TempDir()
	openOne := func(dir string, file *os.File) error {
		collections, log, err := OpenTablesWithTransactions(
			dir, TxnLogOptions{}, []TransactionTableOpen{{
				File: file, Options: Options{},
			}},
		)
		for _, collection := range collections {
			_ = collection.Close()
		}
		if log != nil {
			_ = log.Close()
		}
		return err
	}

	t.Run("different directory", func(t *testing.T) {
		file, err := os.Create(filepath.Join(t.TempDir(), "collection.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := openOne(txnDir, file); !errors.Is(
			err, ErrTransactionLogDirectoryMismatch,
		) {
			t.Fatalf("different directory error = %v, want directory mismatch", err)
		}
	})

	t.Run("unresolved symlink", func(t *testing.T) {
		target := t.TempDir()
		realPath := filepath.Join(target, "collection.vdb")
		if err := os.WriteFile(realPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "collection-dir")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		file, err := os.Open(filepath.Join(link, "collection.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		err = openOne(txnDir, file)
		if err == nil || errors.Is(err, ErrTransactionLogDirectoryMismatch) {
			t.Fatalf("unresolved directory error = %v, want resolution failure", err)
		}
	})

	t.Run("retargeted symlink", func(t *testing.T) {
		dirA := t.TempDir()
		dirB := t.TempDir()
		const name = "collection.vdb"
		if err := os.WriteFile(filepath.Join(dirA, name), []byte("a"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dirB, name), []byte("b"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "collection-dir")
		if err := os.Symlink(dirA, link); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		file, err := os.Open(filepath.Join(link, name))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(dirB, link); err != nil {
			t.Fatal(err)
		}
		if err := openOne(dirB, file); !errors.Is(
			err, ErrTransactionLogDirectoryMismatch,
		) {
			t.Fatalf("retargeted directory error = %v, want directory mismatch", err)
		}
	})

	t.Run("leaf symlink", func(t *testing.T) {
		dir := t.TempDir()
		realPath := filepath.Join(dir, "real-collection.vdb")
		if err := os.WriteFile(realPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		linkPath := filepath.Join(dir, "collection.vdb")
		if err := os.Symlink(filepath.Base(realPath), linkPath); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		file, err := os.Open(linkPath)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := openOne(dir, file); !errors.Is(
			err, ErrTransactionLogDirectoryMismatch,
		) {
			t.Fatalf("leaf symlink error = %v, want directory mismatch", err)
		}
	})
}

func TestOpenTablesWithTransactionsAbsentMarkerFindsOrphanSQLConditional(
	t *testing.T,
) {
	source, sourceFile, sourcePath := openCatalogOwnedSyncTable(t)
	prepareConditionalUnpublished(
		t, source, conditionalMarkerID(0xd0), 1, 1,
	)
	_, journalBytes := captureStoreJournal(t, sourcePath)
	_ = source.Close()
	_ = sourceFile.Close()

	dir := t.TempDir()
	orphan := filepath.Join(
		dir, strings.Repeat("e0", 32)+".vjc.rjournal",
	)
	if err := os.WriteFile(orphan, journalBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	collections, log, err := OpenTablesWithTransactions(
		dir, TxnLogOptions{}, nil,
	)
	for _, collection := range collections {
		_ = collection.Close()
	}
	if log != nil {
		_ = log.Close()
	}
	if !errors.Is(err, ErrTransactionLogMissing) {
		t.Fatalf("absent marker with SQL-style conditional = %v, want missing log", err)
	}
	after, readErr := os.ReadFile(orphan)
	if readErr != nil {
		t.Fatalf("orphan conditional was removed: %v", readErr)
	}
	if !bytes.Equal(after, journalBytes) {
		t.Fatal("failed absent-marker open changed orphan conditional bytes")
	}
}

// cloneDatabaseDir copies every regular file in src to a fresh temp directory.
// Crash-image tests use this before Database.Close, which checkpoints and
// recycles journals and would otherwise discard unpublished kind-4 records.
func cloneDatabaseDir(t testing.TB, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func prepareUnpublishedOn(
	t *testing.T, coll *Table, markerID [16]byte, epoch, txnID uint64, key, doc string,
) uint64 {
	t.Helper()
	coll.writer.Lock()
	defer coll.writer.Unlock()
	batch := coll.fileWriteBatch()
	defer coll.releaseFileWriteBatch(batch)
	if err := batch.Put([]byte(key), []byte(doc)); err != nil {
		t.Fatal(err)
	}
	staged, err := coll.stagePrimaryBatchConditionalLocked(batch)
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if !staged.live {
		t.Fatal("expected live staged batch")
	}
	gen := staged.generation
	if err := coll.preparePrimaryBatchConditionalLocked(
		&staged, markerID, epoch, txnID, true,
	); err != nil {
		coll.unwindStagedPrimaryBatch(&staged)
		t.Fatalf("prepare: %v", err)
	}
	coll.unwindStagedPrimaryBatch(&staged)
	return gen
}

func assertCommittedAB(t *testing.T, db *Database) {
	t.Helper()
	for _, name := range []string{"a", "b"} {
		coll, ok := db.Table(name)
		if !ok {
			t.Fatalf("missing %s", name)
		}
		doc, found := collectionDoc(t, coll, "k")
		if !found || doc != `{"n":1}` {
			t.Fatalf("%s doc=%q found=%v want committed", name, doc, found)
		}
	}
}

func openTxnDBWithAB(t *testing.T) (*Database, *Table, *Table) {
	t.Helper()
	db, err := OpenDatabase(t.TempDir(), DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	a, err := db.CreateTable("a", txnTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	b, err := db.CreateTable("b", txnTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	return db, a, b
}

// TestDatabaseTxnReconcileCommittedRollForward covers W3/W4 shapes at the
// integration level: decision durable with zero/one/all targets already
// published; reopen recovers all-committed content.
func TestDatabaseTxnReconcileCommittedRollForward(t *testing.T) {
	for _, tc := range []struct {
		name     string
		publishA bool
		publishB bool
	}{
		{"zero-published", false, false},
		{"one-published", true, false},
		{"all-published", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.publishA && tc.publishB {
				db, _, _ := openTxnDBWithAB(t)
				mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
				dir := db.Dir()
				_ = db.Close()
				assertCommittedAB(t, reopenTxnDatabase(t, dir))
				return
			}

			db, a, b := openTxnDBWithAB(t)
			path := filepath.Join(db.Dir(), txnMarkerFilename)
			marker, err := storeio.CreateTxnMarker(path, storeio.TxnMarkerOptions{})
			if err != nil {
				t.Fatal(err)
			}
			header := marker.Header()
			const txnID = uint64(1)
			genA := prepareMaybePublish(t, a, header.MarkerID, header.Epoch, txnID, "k", `{"n":1}`, tc.publishA)
			genB := prepareMaybePublish(t, b, header.MarkerID, header.Epoch, txnID, "k", `{"n":1}`, tc.publishB)
			targets := []storeio.TxnTableRef{
				{StoreID: a.storeID, JournalID: a.journalID, PreparedGeneration: genA},
				{StoreID: b.storeID, JournalID: b.journalID, PreparedGeneration: genB},
			}
			if _, err := marker.AppendDecision(txnID, targets); err != nil {
				t.Fatal(err)
			}
			if err := marker.Sync(); err != nil {
				t.Fatal(err)
			}
			_ = marker.Close()

			img := cloneDatabaseDir(t, db.Dir())
			_ = db.Close()
			assertCommittedAB(t, reopenTxnDatabase(t, img))
		})
	}
}

// prepareMaybePublish prepares a kind-4 record. When publish is true it also
// publishes and checkpoints past the conditional (W4: this target's root
// already covers the decision); otherwise it unwinds memory and leaves the
// durable prepare in the journal (W3).
func prepareMaybePublish(
	t *testing.T, coll *Table, markerID [16]byte, epoch, txnID uint64,
	key, doc string, publish bool,
) uint64 {
	t.Helper()
	coll.writer.Lock()
	defer coll.writer.Unlock()
	batch := coll.fileWriteBatch()
	defer coll.releaseFileWriteBatch(batch)
	if err := batch.Put([]byte(key), []byte(doc)); err != nil {
		t.Fatal(err)
	}
	staged, err := coll.stagePrimaryBatchConditionalLocked(batch)
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if !staged.live {
		t.Fatal("expected live staged batch")
	}
	gen := staged.generation
	if err := coll.preparePrimaryBatchConditionalLocked(
		&staged, markerID, epoch, txnID, true,
	); err != nil {
		coll.unwindStagedPrimaryBatch(&staged)
		t.Fatalf("prepare: %v", err)
	}
	if !publish {
		coll.unwindStagedPrimaryBatch(&staged)
		return gen
	}
	coll.snapshotGate.Lock()
	coll.publishPrimaryBatchGateHeld(staged)
	coll.snapshotGate.Unlock()
	staged.live = false
	if err := coll.checkpointPastConditionalsLocked(
		resolveAllConditionals(true), epoch,
	); err != nil {
		t.Fatalf("checkpoint past conditionals: %v", err)
	}
	return coll.state.Load().root.Generation
}

// TestDatabaseTxnReconcilePresumedAbort proves prepared-only images reopen
// all-aborted (no decision → presumed abort, window consumed).
func TestDatabaseTxnReconcilePresumedAbort(t *testing.T) {
	db, a, b := openTxnDBWithAB(t)
	path := filepath.Join(db.Dir(), txnMarkerFilename)
	marker, err := storeio.CreateTxnMarker(path, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header := marker.Header()
	_ = marker.Close()
	_ = prepareUnpublishedOn(t, a, header.MarkerID, header.Epoch, 7, "k", `{"n":1}`)
	_ = prepareUnpublishedOn(t, b, header.MarkerID, header.Epoch, 7, "k", `{"n":1}`)
	img := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()

	reopened := reopenTxnDatabase(t, img)
	for _, name := range []string{"a", "b"} {
		coll, ok := reopened.Table(name)
		if !ok {
			t.Fatalf("missing %s", name)
		}
		if _, found := collectionDoc(t, coll, "k"); found {
			t.Fatalf("%s: presumed-abort applied prepared key", name)
		}
		coll.writer.Lock()
		holds := journalHoldsConditionalForTest(
			t, coll, header.MarkerID, header.Epoch,
		)
		coll.writer.Unlock()
		if holds {
			t.Fatalf("%s: stray conditional survived reopen", name)
		}
	}
}

// TestDatabaseTxnTableRefMissingFailClosed deletes one target under a
// live decision and proves OpenDatabase fails; a retirement record opens clean.
func TestDatabaseTxnTargetMissingFailClosed(t *testing.T) {
	db, _, b := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	storeB := b.storeID
	dir := db.Dir()
	img := cloneDatabaseDir(t, dir)
	_ = db.Close()

	primaryB := filepath.Join(img, collectionFilename(t, "b"))
	journalB := RecoveryJournalPath(primaryB)
	if err := os.Remove(primaryB); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(journalB); err != nil {
		t.Fatal(err)
	}
	_, err := OpenDatabase(img, DatabaseOptions{Options: txnTestOptions()})
	if !errors.Is(err, ErrTransactionTableMissing) {
		t.Fatalf("OpenDatabase err=%v want ErrTransactionParticipantMissing", err)
	}

	marker, decisions, err := storeio.OpenTxnMarker(
		filepath.Join(img, txnMarkerFilename), storeio.TxnMarkerOptions{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if decisions.Retired(storeB) {
		t.Fatal("B unexpectedly already retired")
	}
	if _, err := marker.AppendRetirement(storeB); err != nil {
		t.Fatal(err)
	}
	if err := marker.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = marker.Close()

	reopened := reopenTxnDatabase(t, img)
	if _, ok := reopened.Table("b"); ok {
		t.Fatal("removed table still cataloged")
	}
	coll, ok := reopened.Table("a")
	if !ok {
		t.Fatal("missing a")
	}
	doc, found := collectionDoc(t, coll, "k")
	if !found || doc != `{"n":1}` {
		t.Fatalf("a doc=%q found=%v", doc, found)
	}
}

// TestDatabaseTxnDropBarrierRetiresFirst exercises DropTable's
// checkpoint → retirement → deletion ordering via crash images.
func TestDatabaseTxnDropBarrierRetiresFirst(t *testing.T) {
	db, _, _ := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	if err := db.DropTable("b"); err != nil {
		t.Fatalf("DropTable: %v", err)
	}
	primaryB := filepath.Join(db.Dir(), collectionFilename(t, "b"))
	if _, err := os.Stat(primaryB); !os.IsNotExist(err) {
		t.Fatalf("b primary survived drop: %v", err)
	}
	dir := db.Dir()
	_ = db.Close()
	reopened := reopenTxnDatabase(t, dir)
	if _, ok := reopened.Table("b"); ok {
		t.Fatal("b still cataloged after drop+reopen")
	}
	a, ok := reopened.Table("a")
	if !ok {
		t.Fatal("missing a")
	}
	doc, found := collectionDoc(t, a, "k")
	if !found || doc != `{"n":1}` {
		t.Fatalf("a doc=%q found=%v", doc, found)
	}

	// Retirement present, primary still on disk (crash between retirement sync
	// and primary removal) — reopen + DropTable finishes.
	db2, _, b2 := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db2, "k", `{"n":2}`, "k", `{"n":2}`)
	storeB := b2.storeID
	log := db2.lookupTxnLog()
	if log == nil || log.marker == nil {
		t.Fatal("expected attached txn log")
	}
	b2.writer.Lock()
	if err := b2.checkpointPastConditionalsLocked(
		resolveAllConditionals(true), log.marker.Header().Epoch,
	); err != nil {
		b2.writer.Unlock()
		t.Fatal(err)
	}
	b2.writer.Unlock()
	log.commitMu.Lock()
	if _, err := log.marker.AppendRetirement(storeB); err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	if err := log.marker.Sync(); err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	log.commitMu.Unlock()
	img := cloneDatabaseDir(t, db2.Dir())
	_ = db2.Close()

	db3 := reopenTxnDatabase(t, img)
	if err := db3.DropTable("b"); err != nil {
		t.Fatalf("finish drop: %v", err)
	}
	if _, ok := db3.Table("b"); ok {
		t.Fatal("b remained after finished drop")
	}
}
