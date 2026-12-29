package durable

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
	if db.lookupTxnLog() != nil {
		t.Fatal("TxnLog attached without txn.vtm")
	}
	dir := db.Dir()
	_ = db.Close()
	if _, err := os.Stat(filepath.Join(dir, txnMarkerFilename)); !os.IsNotExist(err) {
		t.Fatalf("txn.vtm present after single-table history: %v", err)
	}

	reopened := reopenTxnDatabase(t, dir)
	if reopened.lookupTxnLog() != nil {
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
	if db.lookupTxnLog() == nil {
		t.Fatal("expected attached TxnLog after multi-table commit")
	}
	dir := db.Dir()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db.lookupTxnLog() != nil {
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
	if reopened.lookupTxnLog() == nil {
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
	log := db.lookupTxnLog()
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	decisions, err := log.rescanMarker()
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

func TestTxnMarkerWatermarkFailClosedAndInFlightTail(t *testing.T) {
	opts := txnTestOptions()
	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	a, err := db.CreateTable("a", opts)
	if err != nil {
		t.Fatalf("CreateTable(a): %v", err)
	}
	b, err := db.CreateTable("b", opts)
	if err != nil {
		t.Fatalf("CreateTable(b): %v", err)
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		t.Fatalf("ensureTxnLog: %v", err)
	}

	// Commit tx1 and checkpoint only table a.
	mustTxnUpdate2(t, db, "k1", `{"tx":1}`, "k1", `{"tx":1}`)
	if err := a.Flush(); err != nil {
		t.Fatalf("Flush(a) tx1: %v", err)
	}
	snapTx1 := captureDirSnapshot(t, "tx1", dir)
	markerTx1 := mustReadTxnMarkerBytes(t, dir)

	// In-flight / torn tx2 strictly ahead of a's flushed watermark (tx1) must
	// continue to recover cleanly to tx1.
	t.Run("inflight-torn-tail-recovers", func(t *testing.T) {
		inflightDir := materializeSnapshot(t, snapTx1)
		markerPath := filepath.Join(inflightDir, txnMarkerFilename)
		raw := append([]byte(nil), markerTx1...)
		// Simulate a torn record write at offset 1536 (past tx1 at 1024..1535).
		copy(raw[1536:1540], []byte("VTMR"))
		raw[1540] = 1
		raw[1550] = 0x5A
		if err := os.WriteFile(markerPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		rdb, err := OpenDatabase(inflightDir, DatabaseOptions{Options: opts})
		if err != nil {
			t.Fatalf("OpenDatabase with torn in-flight tail: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		for _, name := range []string{"a", "b"} {
			tbl, ok := rdb.Table(name)
			if !ok {
				t.Fatalf("missing table %s", name)
			}
			v, found := collectionDoc(t, tbl, "k1")
			if !found || v != `{"tx":1}` {
				t.Fatalf("table %s k1 = (%q, %v), want tx1", name, v, found)
			}
		}
	})

	// Commit tx2 and checkpoint only table a so a's root holds watermark tx2.
	mustTxnUpdate2(t, db, "k2", `{"tx":2}`, "k2", `{"tx":2}`)
	if err := a.Flush(); err != nil {
		t.Fatalf("Flush(a) tx2: %v", err)
	}
	header := log.marker.Header()
	snapTx2 := captureDirSnapshot(t, "tx2", dir)
	markerTx2 := mustReadTxnMarkerBytes(t, dir)

	// Any corruption, truncation, or rollback behind a's watermark must fail
	// closed without rewriting txn.vtm.
	for name, tc := range map[string]struct {
		data []byte
		want error
	}{
		"flip-tx2":      {data: flipByte(markerTx2, 1578, 0x04), want: storeio.ErrTxnMarkerCorrupt},
		"flip-tx1":      {data: flipByte(markerTx2, 1050, 0x01), want: storeio.ErrTxnMarkerCorrupt},
		"zero-tx2":      {data: zeroSector(markerTx2, 1536), want: storeio.ErrTxnMarkerCorrupt},
		"zero-region":   {data: zeroSector(markerTx2, 1024), want: storeio.ErrTxnMarkerCorrupt},
		"trunc-at-tx2":  {data: append([]byte(nil), markerTx2[:1536]...), want: nil},
		"trunc-header":  {data: append([]byte(nil), markerTx2[:1024]...), want: nil},
		"rollback-to-1": {data: append([]byte(nil), markerTx1...), want: storeio.ErrTxnMarkerCorrupt},
	} {
		t.Run("fail-closed/"+name, func(t *testing.T) {
			files := cloneFiles(snapTx2.files)
			files[txnMarkerFilename] = tc.data
			faultDir := materializeSnapshot(t, dirSnapshot{name: name, files: files})
			rdb, err := OpenDatabase(faultDir, DatabaseOptions{Options: opts})
			if rdb != nil {
				_ = rdb.Close()
			}
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("%s: OpenDatabase err = %v, want %v", name, err, tc.want)
				}
			} else if err == nil {
				t.Fatalf("%s: OpenDatabase unexpectedly succeeded on truncated txn.vtm", name)
			}
			after := mustReadTxnMarkerBytes(t, faultDir)
			if !bytes.Equal(after, tc.data) {
				t.Fatalf("%s: failed open mutated txn.vtm", name)
			}
		})
	}

	// Full checkpoint + legitimate Recycle to epoch+1 must succeed.
	if err := b.Flush(); err != nil {
		t.Fatalf("Flush(b) tx2: %v", err)
	}
	if err := log.marker.Recycle(header.Epoch + 1); err != nil {
		t.Fatalf("Recycle: %v", err)
	}
	snapEpoch2 := captureDirSnapshot(t, "epoch2", dir)
	t.Run("recycled-epoch-succeeds", func(t *testing.T) {
		okDir := materializeSnapshot(t, snapEpoch2)
		rdb, err := OpenDatabase(okDir, DatabaseOptions{Options: opts})
		if err != nil {
			t.Fatalf("OpenDatabase after recycle: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		for _, name := range []string{"a", "b"} {
			tbl, ok := rdb.Table(name)
			if !ok {
				t.Fatalf("missing table %s", name)
			}
			if v, found := collectionDoc(t, tbl, "k2"); !found || v != `{"tx":2}` {
				t.Fatalf("table %s k2 = (%q, %v), want tx2", name, v, found)
			}
		}
	})

	// Commit + flush in epoch 2 on the same MarkerID (without triggering L4
	// removal via reopen), then revert txn.vtm back to epoch 1: must fail
	// closed because participant watermark epoch (2) > marker epoch (1).
	mustTxnUpdate2(t, db, "k3", `{"tx":3}`, "k3", `{"tx":3}`)
	if err := a.Flush(); err != nil {
		t.Fatalf("Flush(a) tx3: %v", err)
	}
	snapEpoch2Flushed := captureDirSnapshot(t, "epoch2-flushed", dir)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	t.Run("epoch-rollback-fails-closed", func(t *testing.T) {
		files := cloneFiles(snapEpoch2Flushed.files)
		files[txnMarkerFilename] = append([]byte(nil), markerTx2...)
		faultDir := materializeSnapshot(t, dirSnapshot{name: "epoch-rollback", files: files})
		opened, err := OpenDatabase(faultDir, DatabaseOptions{Options: opts})
		if opened != nil {
			_ = opened.Close()
		}
		if !errors.Is(err, storeio.ErrTxnMarkerCorrupt) {
			t.Fatalf("epoch rollback OpenDatabase err = %v, want ErrTxnMarkerCorrupt", err)
		}
	})
}
