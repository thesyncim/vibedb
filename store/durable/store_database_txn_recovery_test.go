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
	log := lookupDatabaseTxnLog(db2)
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

// TestDatabaseTxnStandaloneOpenInDoubt proves durable.Open refuses an in-doubt
// file and succeeds after the database reopens and checkpoints past it.
func TestDatabaseTxnStandaloneOpenInDoubt(t *testing.T) {
	db, a, b := openTxnDBWithAB(t)
	path := filepath.Join(db.Dir(), txnMarkerFilename)
	marker, err := storeio.CreateTxnMarker(path, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header := marker.Header()
	_ = marker.Close()
	_ = prepareUnpublishedOn(t, a, header.MarkerID, header.Epoch, 3, "k", `{"n":1}`)
	_ = prepareUnpublishedOn(t, b, header.MarkerID, header.Epoch, 3, "k", `{"n":1}`)

	primaryA := filepath.Join(db.Dir(), collectionFilename(t, "a"))
	storeBytes, err := os.ReadFile(primaryA)
	if err != nil {
		t.Fatal(err)
	}
	journalBytes, err := os.ReadFile(RecoveryJournalPath(primaryA))
	if err != nil {
		t.Fatal(err)
	}
	imgDir := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()

	img := writeStoreJournal(t, t.TempDir(), storeBytes, journalBytes)
	file, err := os.OpenFile(img, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	_, err = Open(file, txnTestOptions())
	if !errors.Is(err, ErrTableInDoubt) {
		t.Fatalf("standalone Open err=%v want ErrTableInDoubt", err)
	}

	reopened := reopenTxnDatabase(t, imgDir)
	coll, ok := reopened.Table("a")
	if !ok {
		t.Fatal("missing a")
	}
	coll.writer.Lock()
	holds := journalHoldsConditionalForTest(
		t, coll, header.MarkerID, header.Epoch,
	)
	cursor := coll.journal.Cursor()
	coll.writer.Unlock()
	if holds || cursor != 0 {
		t.Fatalf("after reopen holds=%v cursor=%d", holds, cursor)
	}
	primaryAfter := filepath.Join(imgDir, collectionFilename(t, "a"))
	storeBytes, err = os.ReadFile(primaryAfter)
	if err != nil {
		t.Fatal(err)
	}
	journalBytes, err = os.ReadFile(RecoveryJournalPath(primaryAfter))
	if err != nil {
		t.Fatal(err)
	}
	_ = reopened.Close()

	img2 := writeStoreJournal(t, t.TempDir(), storeBytes, journalBytes)
	file2, err := os.OpenFile(img2, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file2.Close()
	standalone, err := Open(file2, txnTestOptions())
	if err != nil {
		t.Fatalf("standalone Open after checkpoint: %v", err)
	}
	_ = standalone.Close()
}

// TestDatabaseTxnAbsentLogCleanOpen is L1: no txn.vtm and no conditionals —
// open matches baseline and engages no transaction machinery.
func TestDatabaseTxnAbsentLogCleanOpen(t *testing.T) {
	db, err := OpenDatabase(t.TempDir(), DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	coll, err := db.CreateTable("orders", txnTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if lookupDatabaseTxnLog(db) != nil {
		t.Fatal("TxnLog attached without txn.vtm")
	}
	dir := db.Dir()
	_ = db.Close()
	if _, err := os.Stat(filepath.Join(dir, txnMarkerFilename)); !os.IsNotExist(err) {
		t.Fatalf("txn.vtm present after single-table history: %v", err)
	}

	reopened := reopenTxnDatabase(t, dir)
	if lookupDatabaseTxnLog(reopened) != nil {
		t.Fatal("TxnLog attached on clean absent reopen")
	}
	got, ok := reopened.Table("orders")
	if !ok {
		t.Fatal("missing orders")
	}
	doc, found := collectionDoc(t, got, "k")
	if !found || doc != `{"n":1}` {
		t.Fatalf("doc=%q found=%v", doc, found)
	}
}

// TestDatabaseTxnDecisionLogMissing is L3 at the reconciliation level.
func TestDatabaseTxnDecisionLogMissing(t *testing.T) {
	db, a, _ := openTxnDBWithAB(t)
	path := filepath.Join(db.Dir(), txnMarkerFilename)
	marker, err := storeio.CreateTxnMarker(path, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header := marker.Header()
	_ = marker.Close()
	_ = prepareUnpublishedOn(t, a, header.MarkerID, header.Epoch, 4, "k", `{"n":1}`)
	img := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()
	if err := os.Remove(filepath.Join(img, txnMarkerFilename)); err != nil {
		t.Fatal(err)
	}
	_, err = OpenDatabase(img, DatabaseOptions{Options: txnTestOptions()})
	if !errors.Is(err, ErrTransactionLogMissing) {
		t.Fatalf("OpenDatabase err=%v want ErrTransactionLogMissing", err)
	}

	// Covered-only variant: even a root past the retained kind-4 cannot prove its
	// decision. Deleting the log must still fail closed before journal mutation.
	db2, a2, _ := openTxnDBWithAB(t)
	path2 := filepath.Join(db2.Dir(), txnMarkerFilename)
	marker2, err := storeio.CreateTxnMarker(path2, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header2 := marker2.Header()
	_ = marker2.Close()
	_ = prepareUnpublishedOn(t, a2, header2.MarkerID, header2.Epoch, 5, "k", `{"n":1}`)
	if err := a2.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("cover"), []byte(`{"c":1}`))
	}); err != nil {
		t.Fatal(err)
	}
	advanceDurableRootWithoutRecycle(t, a2)
	a2.writer.Lock()
	holds := journalHoldsConditionalForTest(
		t, a2, header2.MarkerID, header2.Epoch,
	)
	a2.writer.Unlock()
	if !holds {
		t.Fatal("expected covered kind-4 retained")
	}
	img2 := cloneDatabaseDir(t, db2.Dir())
	_ = db2.Close()
	if err := os.Remove(filepath.Join(img2, txnMarkerFilename)); err != nil {
		t.Fatal(err)
	}
	_, err = OpenDatabase(img2, DatabaseOptions{Options: txnTestOptions()})
	if !errors.Is(err, ErrTransactionLogMissing) {
		t.Fatalf("covered conditional without log = %v, want missing log", err)
	}
}

// TestDatabaseTxnLogRemovalIdempotent is L4.
func TestDatabaseTxnLogRemovalIdempotent(t *testing.T) {
	db, _, _ := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	dir := db.Dir()
	_ = db.Close()

	// First reopen: replay discharges + folds; L4 removes txn.vtm.
	reopened := reopenTxnDatabase(t, dir)
	_ = reopened.Close()
	if _, err := os.Stat(filepath.Join(dir, txnMarkerFilename)); !os.IsNotExist(err) {
		t.Fatalf("txn.vtm survived discharged reopen: %v", err)
	}
	again := reopenTxnDatabase(t, dir)
	assertCommittedAB(t, again)
	_ = again.Close()

	// Image violating the removal predicate: a live decision names a missing
	// participant. Open fails closed and must not remove txn.vtm.
	db2, _, b2 := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db2, "k", `{"n":9}`, "k", `{"n":9}`)
	img := cloneDatabaseDir(t, db2.Dir())
	_ = db2.Close()
	_ = b2
	primaryB := filepath.Join(img, collectionFilename(t, "b"))
	if err := os.Remove(primaryB); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(RecoveryJournalPath(primaryB)); err != nil {
		t.Fatal(err)
	}
	_, err := OpenDatabase(img, DatabaseOptions{Options: txnTestOptions()})
	if !errors.Is(err, ErrTransactionTableMissing) {
		t.Fatalf("OpenDatabase err=%v want ErrTransactionParticipantMissing", err)
	}
	if _, err := os.Stat(filepath.Join(img, txnMarkerFilename)); err != nil {
		t.Fatalf("txn.vtm removed despite undischarged decision: %v", err)
	}
}

// TestDatabaseTxnMintResidueOpen is L2 residue policy.
func TestDatabaseTxnMintResidueOpen(t *testing.T) {
	db, err := OpenDatabase(t.TempDir(), DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateTable("a", txnTestOptions()); err != nil {
		t.Fatal(err)
	}
	dir := db.Dir()
	_ = db.Close()

	path := filepath.Join(dir, txnMarkerFilename)
	if err := os.WriteFile(path, make([]byte, 1024), 0o600); err != nil {
		t.Fatal(err)
	}
	reopened := reopenTxnDatabase(t, dir)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("mint residue not removed: %v", err)
	}
	_ = reopened.Close()

	// Same headerless file beside a journal holding a kind-4 → fail closed.
	db2, a2, _ := openTxnDBWithAB(t)
	_ = prepareUnpublishedOn(t, a2, conditionalMarkerID(1), 1, 1, "k", `{"n":1}`)
	img := cloneDatabaseDir(t, db2.Dir())
	_ = db2.Close()
	path2 := filepath.Join(img, txnMarkerFilename)
	if err := os.WriteFile(path2, make([]byte, 1024), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = OpenDatabase(img, DatabaseOptions{Options: txnTestOptions()})
	if !errors.Is(err, ErrTransactionLogMissing) &&
		!errors.Is(err, storeio.ErrTxnMarkerNoValidHeader) {
		t.Fatalf("err=%v want tamper fail-closed", err)
	}
}

func TestDirectoryHoldsAnyConditionalUsesPinnedRoot(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()
	journal := RecoveryJournalPath(
		filepath.Join(dirA, collectionFilename(t, "a")),
	)
	if err := os.WriteFile(journal, []byte("invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "database")
	if err := os.Symlink(dirA, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	root, err := os.OpenRoot(link)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dirB, link); err != nil {
		t.Fatal(err)
	}
	if _, err := directoryHoldsAnyConditional(root); err == nil {
		t.Fatal("conditional scan followed the retargeted pathname")
	}
}

// TestDatabaseTxnRecoverySecondCrash proves crash mid-replay then reopen is
// deterministic.
func TestDatabaseTxnRecoverySecondCrash(t *testing.T) {
	db, _, _ := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	img := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()

	var interrupted bool
	prev := recoveryJournalReplayBatchEntryHook
	recoveryJournalReplayBatchEntryHook = func(
		_ *Table, rec storeio.RecoveryRecord, _ int,
	) error {
		if !interrupted && rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
			interrupted = true
			return errors.New("injected mid-replay crash")
		}
		return nil
	}
	_, err := OpenDatabase(img, DatabaseOptions{Options: txnTestOptions()})
	recoveryJournalReplayBatchEntryHook = prev
	if err == nil {
		t.Fatal("expected mid-replay failure")
	}
	if !interrupted {
		t.Fatal("mid-replay hook did not fire on kind-4")
	}

	recoveryJournalReplayBatchEntryHook = nil
	reopened := reopenTxnDatabase(t, img)
	assertCommittedAB(t, reopened)
}

// TestDatabaseTxnLogLifecycleOpenCloseReopen pins attach/detach around Close.
func TestDatabaseTxnLogLifecycleOpenCloseReopen(t *testing.T) {
	db, _, _ := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	if lookupDatabaseTxnLog(db) == nil {
		t.Fatal("expected attached TxnLog after multi-table commit")
	}
	dir := db.Dir()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if lookupDatabaseTxnLog(db) != nil {
		t.Fatal("TxnLog seam survived Close")
	}
	if err := db.Update(func(*DatabaseBatch) error { return nil }); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("Update after Close=%v want ErrDatabaseClosed", err)
	}

	reopened, err := OpenDatabase(dir, DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Update(func(batch *DatabaseBatch) error {
		a, _ := batch.Table("a")
		b, _ := batch.Table("b")
		_ = a.Put([]byte("k"), []byte(`{"n":2}`))
		_ = b.Put([]byte("k"), []byte(`{"n":2}`))
		return nil
	}); err != nil {
		t.Fatalf("reopened Update: %v", err)
	}
	if lookupDatabaseTxnLog(reopened) == nil {
		t.Fatal("expected TxnLog after fresh marker commit")
	}
}

// TestDatabaseTxnStrayConsumptionAtOpen is R1's database-level half.
func TestDatabaseTxnStrayConsumptionAtOpen(t *testing.T) {
	db, a, _ := openTxnDBWithAB(t)
	path := filepath.Join(db.Dir(), txnMarkerFilename)
	marker, err := storeio.CreateTxnMarker(path, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header := marker.Header()
	_ = marker.Close()
	_ = prepareUnpublishedOn(t, a, header.MarkerID, header.Epoch, 11, "stray", `{"n":1}`)
	img := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()

	reopened := reopenTxnDatabase(t, img)
	coll, _ := reopened.Table("a")
	coll.writer.Lock()
	holds := journalHoldsConditionalForTest(
		t, coll, header.MarkerID, header.Epoch,
	)
	coll.writer.Unlock()
	if holds {
		t.Fatal("stray conditional survived open fold")
	}
	if err := reopened.Update(func(batch *DatabaseBatch) error {
		a, _ := batch.Table("a")
		b, _ := batch.Table("b")
		_ = a.Put([]byte("k"), []byte(`{"n":2}`))
		_ = b.Put([]byte("k"), []byte(`{"n":2}`))
		return nil
	}); err != nil {
		t.Fatalf("commit after stray consumption: %v", err)
	}
}

// TestOpenTablesWithTransactions exercises the caller-owned catalog
// recovery entry point over the complete table set.
func TestOpenTablesWithTransactions(t *testing.T) {
	db, _, _ := openTxnDBWithAB(t)
	mustTxnUpdate2(t, db, "k", `{"n":1}`, "k", `{"n":1}`)
	img := cloneDatabaseDir(t, db.Dir())
	_ = db.Close()

	collections, log := openTransactionCatalogForTest(
		t, img, txnTestOptions(), "a", "b",
	)
	if log == nil {
		t.Fatal("expected transaction log owner")
	}
	coll := collections[0]
	doc, found := collectionDoc(t, coll, "k")
	if !found || doc != `{"n":1}` {
		t.Fatalf("doc=%q found=%v", doc, found)
	}
}

func recoveryProofFixture(t testing.TB, count int) (*storeio.TxnDecisions, []*Table) {
	t.Helper()
	db := newTxnTestDatabase(t, "a", "b")
	for i := range count {
		value := string([]byte{'{', '"', 'n', '"', ':', byte('0' + i), '}'})
		mustTxnUpdate2(t, db, "left", value, "right", value)
	}
	log := lookupDatabaseTxnLog(db)
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	decisions, err := rescanTxnLogMarker(log)
	if err != nil || decisions == nil {
		t.Fatal(err)
	}
	return decisions, log.registeredTables()
}

func TestTxnRecoveryProof(t *testing.T) {
	decisions, tables := recoveryProofFixture(t, 3)
	proof, err := validateTxnDecisionTables(decisions, tables)
	if err != nil || proof.discharged || !proof.holds {
		t.Fatal(proof, err)
	}
	if _, err := validateTxnDecisionTables(decisions, tables[:1]); !errors.Is(err, ErrTransactionTableMissing) {
		t.Fatal(err)
	}
	for _, table := range tables {
		if err := table.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	proof, err = validateTxnDecisionTables(decisions, tables)
	if err != nil || !proof.discharged || proof.holds {
		t.Fatal(proof, err)
	}
}

func BenchmarkTxnRecoveryProof(b *testing.B) {
	decisions, tables := recoveryProofFixture(b, 1)
	b.ReportAllocs()
	for b.Loop() {
		proof, err := validateTxnDecisionTables(decisions, tables)
		if err != nil || proof.discharged || !proof.holds {
			b.Fatal(proof, err)
		}
	}
}

func publisherTxnRequests(t testing.TB, dir string, retain bool) []TransactionTableOpen {
	t.Helper()
	var requests []TransactionTableOpen
	for _, name := range []string{"a", "b"} {
		f, err := os.OpenFile(filepath.Join(dir, collectionFilename(t, name)), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		req := TransactionTableOpen{File: f, Options: txnTestOptions()}
		if retain {
			req.RetainJournal = func([16]byte, uint64, uint64) bool { return true }
		}
		requests = append(requests, req)
	}
	return requests
}

func TestPublisherStrayPrepareConsumed(t *testing.T) {
	db, a, b := openTxnDBWithAB(t)
	marker, err := storeio.CreateTxnMarker(filepath.Join(db.Dir(), txnMarkerFilename), storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h := marker.Header()
	if err = marker.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Table{a, b} {
		prepareUnpublishedOn(t, c, h.MarkerID, h.Epoch, 1, "k", `{"n":1}`)
	}
	dir := cloneDatabaseDir(t, db.Dir())
	req := publisherTxnRequests(t, dir, true)
	for _, r := range req {
		defer r.File.Close()
	}
	tables, log, err := OpenTablesWithTransactions(dir, TxnLogOptions{}, req)
	if err != nil {
		t.Fatal(err)
	}
	if log != nil {
		defer log.Close()
	}
	for _, c := range tables {
		defer c.Close()
		if _, found := c.journal.LastConditional(); found || c.LiveReplayWindow() {
			t.Fatal("retained undecided prepare")
		}
		if _, found := collectionDoc(t, c, "k"); found {
			t.Fatal("published aborted row")
		}
	}
}

func BenchmarkPublisherTransactionRecovery(b *testing.B) {
	db := newTxnTestDatabase(b, "a", "b")
	for i := range 4 {
		k := string(rune('a' + i))
		mustTxnUpdate2(b, db, k, `{"n":1}`, k, `{"n":2}`)
	}
	benchmarkPublisherTxnCatalog(b, db)
}

func BenchmarkPublisherCheckpointedTransactionRecovery(b *testing.B) {
	db := newTxnTestDatabase(b, "a", "b")
	a, ok := db.Table("a")
	if !ok {
		b.Fatal("missing participant")
	}
	for i := range 4 {
		k := string(rune('a' + i))
		mustTxnUpdate2(b, db, k, `{"n":1}`, k, `{"n":2}`)
		if i == 1 {
			checkpointPublisherPrefix(b, a)
		}
	}
	benchmarkPublisherTxnCatalog(b, db)
}

func benchmarkPublisherTxnCatalog(b *testing.B, db *Database) {
	for _, mode := range []string{"fold", "retain"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				dir := cloneDatabaseDir(b, db.Dir())
				req := publisherTxnRequests(b, dir, mode == "retain")
				b.StartTimer()
				tables, log, err := OpenTablesWithTransactions(dir, TxnLogOptions{}, req)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				for i, c := range tables {
					if c.Len() != 4 || c.LiveReplayWindow() != (mode == "retain") {
						b.Fatal(i, c.Len(), c.LiveReplayWindow())
					}
					if err := c.Close(); err != nil {
						b.Fatal(err)
					}
					if err := req[i].File.Close(); err != nil {
						b.Fatal(err)
					}
				}
				if err := log.Close(); err != nil {
					b.Fatal(err)
				}
				if err := os.RemoveAll(dir); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

// Both participants are committed, but only A checkpointed during
// private replay. A smaller opener may have made only its first row durable.
func TestPublisherCheckpointedPrepare(t *testing.T) {
	for _, name := range []string{"complete", "partial"} {
		t.Run(name, func(t *testing.T) {
			db, a, b := openTxnDBWithAB(t)
			marker, err := storeio.CreateTxnMarker(filepath.Join(db.Dir(), txnMarkerFilename), storeio.TxnMarkerOptions{})
			if err != nil {
				t.Fatal(err)
			}
			h := marker.Header()
			entries := []storeio.RecoveryBatchEntry{
				{Kind: storeio.RecoveryRecordKindPut, Key: []byte("a"), Value: []byte(`{"n":1}`)},
				{Kind: storeio.RecoveryRecordKindPut, Key: []byte("z"), Value: []byte(`{"n":2}`)},
			}
			gen := a.Generation() + 1
			if _, err = a.journal.AppendConditionalBatch(gen, h.MarkerID, h.Epoch, 1, entries); err != nil {
				t.Fatal(err)
			}
			if err = a.journal.Sync(a.journalPowerSafe); err != nil {
				t.Fatal(err)
			}
			other := prepareUnpublishedOn(t, b, h.MarkerID, h.Epoch, 1, "k", `{"n":3}`)
			if _, err = marker.AppendDecision(1, []storeio.TxnTableRef{
				{StoreID: a.storeID, JournalID: a.journalID, PreparedGeneration: gen},
				{StoreID: b.storeID, JournalID: b.journalID, PreparedGeneration: other},
			}); err != nil {
				t.Fatal(err)
			}
			if err = marker.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = marker.Close(); err != nil {
				t.Fatal(err)
			}
			a.journalReplaying = true
			err = a.Update(func(w *WriteBatch) error {
				for i, e := range entries {
					if i == 1 && name == "partial" {
						break
					}
					if err := w.Put(e.Key, e.Value); err != nil {
						return err
					}
				}
				return nil
			})
			a.journalReplaying = false
			if err != nil {
				t.Fatal(err)
			}
			checkpointPublisherPrefix(t, a)
			if a.committer.DurableGeneration() != gen {
				t.Fatal("wrong root generation")
			}
			dir := cloneDatabaseDir(t, db.Dir())
			for i := range 2 {
				req := publisherTxnRequests(t, dir, true)
				for _, r := range req {
					defer r.File.Close()
				}
				tables, log, err := OpenTablesWithTransactions(dir, TxnLogOptions{}, req)
				if err != nil {
					t.Fatal(err)
				}
				defer log.Close()
				for _, c := range tables {
					defer c.Close()
				}
				if tables[0].LiveReplayWindow() != (name == "complete") || !tables[1].LiveReplayWindow() {
					t.Fatal("unexpected retained windows", i, tables[0].LiveReplayWindow(), tables[1].LiveReplayWindow())
				}
				for _, e := range entries {
					if v, ok := collectionDoc(t, tables[0], string(e.Key)); !ok || v != string(e.Value) {
						t.Fatal(i, v, ok)
					}
				}
				if v, ok := collectionDoc(t, tables[1], "k"); !ok || v != `{"n":3}` {
					t.Fatal(i, v, ok)
				}
				if i == 0 {
					dir = cloneDatabaseDir(t, dir)
				}
			}
		})
	}
}
