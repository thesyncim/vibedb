package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestDatabaseTxnBoundsRefusals(t *testing.T) {
	dir := t.TempDir()
	a := openTxnNamedTable(t, dir, "a", txnTestOptions())
	b := openTxnNamedTable(t, dir, "b", txnTestOptions())
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	members := []NamedTable{a, b}
	beforeA := journalBytes(t, a.Table)
	beforeB := journalBytes(t, b.Table)

	fill := func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		mustTxnPut(t, ab, "k", `{"n":1}`)
		mustTxnPut(t, bb, "k", `{"n":1}`)
		return nil
	}
	assertUnchanged := func(t *testing.T) {
		t.Helper()
		if !bytes.Equal(beforeA, journalBytes(t, a.Table)) ||
			!bytes.Equal(beforeB, journalBytes(t, b.Table)) {
			t.Fatal("bounds refusal mutated journal bytes")
		}
	}

	t.Run("MaxTables", func(t *testing.T) {
		err := UpdateTables(log, members, TxnLimits{
			MaxTables: 1, MaxDocuments: 100, MaxBytes: 1 << 20,
		}, fill)
		if !errors.Is(err, ErrTxnTooLarge) {
			t.Fatalf("err=%v want ErrTxnTooLarge", err)
		}
		assertUnchanged(t)
	})
	t.Run("MaxDocuments", func(t *testing.T) {
		err := UpdateTables(log, members, TxnLimits{
			MaxTables: 16, MaxDocuments: 1, MaxBytes: 1 << 20,
		}, fill)
		if !errors.Is(err, ErrTxnTooLarge) {
			t.Fatalf("err=%v want ErrTxnTooLarge", err)
		}
		assertUnchanged(t)
	})
	t.Run("MaxBytes", func(t *testing.T) {
		err := UpdateTables(log, members, TxnLimits{
			MaxTables: 16, MaxDocuments: 100, MaxBytes: 1,
		}, fill)
		if !errors.Is(err, ErrTxnTooLarge) {
			t.Fatalf("err=%v want ErrTxnTooLarge", err)
		}
		assertUnchanged(t)
	})
	t.Run("decision-too-big", func(t *testing.T) {
		// A 512-byte record region fits at most one padded decision whose
		// raw body is ≤512 bytes (≤11 participants). Twelve participants
		// cannot fit an empty log even after recycle.
		tiny := t.TempDir()
		opts := txnTestOptions()
		const n = 12
		parts := make([]NamedTable, n)
		for i := range parts {
			parts[i] = openTxnNamedTable(t, tiny, fmt.Sprintf("p%02d", i), opts)
		}
		befores := make([][]byte, n)
		for i := range parts {
			befores[i] = journalBytes(t, parts[i].Table)
		}
		tinyLog, err := NewTxnLog(tiny, TxnLogOptions{Capacity: 512})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tinyLog.Close() })
		err = UpdateTables(tinyLog, parts, defaultTxnLimits(),
			func(batch *DatabaseBatch) error {
				for i := range parts {
					wb, _ := batch.Table(parts[i].Name)
					mustTxnPut(t, wb, "k", `{"n":1}`)
				}
				return nil
			})
		if !errors.Is(err, ErrTxnTooLarge) {
			t.Fatalf("err=%v want ErrTxnTooLarge", err)
		}
		for i := range parts {
			if !bytes.Equal(befores[i], journalBytes(t, parts[i].Table)) {
				t.Fatalf("participant %d journal mutated", i)
			}
		}
	})
}

func TestDatabaseTxnZeroValueFailClosed(t *testing.T) {
	dir := t.TempDir()
	a := openTxnNamedTable(t, dir, "a", txnTestOptions())
	b := openTxnNamedTable(t, dir, "b", txnTestOptions())
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	beforeA := journalBytes(t, a.Table)
	beforeB := journalBytes(t, b.Table)
	err = UpdateTables(log, []NamedTable{a, b}, TxnLimits{},
		func(batch *DatabaseBatch) error {
			ab, _ := batch.Table("a")
			bb, _ := batch.Table("b")
			mustTxnPut(t, ab, "k", `{"n":1}`)
			mustTxnPut(t, bb, "k", `{"n":1}`)
			return nil
		})
	if !errors.Is(err, ErrTxnLimitsRequired) {
		t.Fatalf("err=%v want ErrTxnLimitsRequired", err)
	}
	if !bytes.Equal(beforeA, journalBytes(t, a.Table)) ||
		!bytes.Equal(beforeB, journalBytes(t, b.Table)) {
		t.Fatal("zero-limits refusal mutated journals")
	}

	db := newTxnTestDatabase(t, "a", "b")
	if err := db.Update(func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		mustTxnPut(t, ab, "k", `{"n":1}`)
		mustTxnPut(t, bb, "k", `{"n":1}`)
		return nil
	}); err != nil {
		t.Fatalf("Database.Update with defaults: %v", err)
	}
	ca, _ := db.Table("a")
	cb, _ := db.Table("b")
	if doc, ok := collectionDoc(t, ca, "k"); !ok || doc != `{"n":1}` {
		t.Fatalf("a=%q,%v", doc, ok)
	}
	if doc, ok := collectionDoc(t, cb, "k"); !ok || doc != `{"n":1}` {
		t.Fatalf("b=%q,%v", doc, ok)
	}
}

func TestDatabaseTxnStageUnwind(t *testing.T) {
	dir := t.TempDir()
	a := openTxnNamedTable(t, dir, "a", txnTestOptions())
	b := openTxnNamedTable(t, dir, "b", txnTestOptions())
	c := openTxnNamedTable(t, dir, "c", txnTestOptions())
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	before := [][]byte{
		journalBytes(t, a.Table),
		journalBytes(t, b.Table),
		journalBytes(t, c.Table),
	}
	sentinel := errors.New("injected stage failure")
	prev := databaseTxnAfterStageHook
	databaseTxnAfterStageHook = func(index int, name string) error {
		if index == 1 {
			return sentinel
		}
		return nil
	}
	t.Cleanup(func() { databaseTxnAfterStageHook = prev })

	err = UpdateTables(log, []NamedTable{a, b, c}, defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			for _, name := range []string{"a", "b", "c"} {
				wb, _ := batch.Table(name)
				mustTxnPut(t, wb, "k", `{"n":1}`)
			}
			return nil
		})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err=%v want %v", err, sentinel)
	}
	for i, coll := range []*Table{a.Table, b.Table, c.Table} {
		if !bytes.Equal(before[i], journalBytes(t, coll)) {
			t.Fatalf("member %d journal changed after stage unwind", i)
		}
		if coll.PersistenceError() != nil {
			t.Fatalf("member %d unexpectedly poisoned", i)
		}
		if _, ok := collectionDoc(t, coll, "k"); ok {
			t.Fatalf("member %d published after unwind", i)
		}
	}
}

func TestDatabaseTxnPreparePoisonClassification(t *testing.T) {
	cases := []struct {
		name  string
		phase storeio.JournalFaultPhase
	}{
		{"append", storeio.JournalFaultENOSPCAppend},
		{"sync", storeio.JournalFaultSyncError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			a := openTxnNamedTable(t, dir, "a", txnTestOptions())
			b := openTxnNamedTable(t, dir, "b", txnTestOptions())
			log, err := NewTxnLog(dir, TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = log.Close() })

			fj := storeio.NewFaultJournal(b.Table.journal)
			if tc.phase == storeio.JournalFaultSyncError {
				fj.Program(storeio.JournalFaultPlan{Phase: tc.phase, SyncIndex: 0})
			} else {
				fj.Program(storeio.JournalFaultPlan{Phase: tc.phase, AppendIndex: 0})
			}

			err = UpdateTables(log, []NamedTable{a, b}, defaultTxnLimits(),
				func(batch *DatabaseBatch) error {
					ab, _ := batch.Table("a")
					bb, _ := batch.Table("b")
					mustTxnPut(t, ab, "k", `{"n":1}`)
					mustTxnPut(t, bb, "k", `{"n":1}`)
					return nil
				})
			if err == nil {
				t.Fatal("expected prepare failure")
			}
			if !errors.Is(err, ErrCommitOutcomeUnknown) {
				t.Fatalf("prepare failure = %v, want outcome unknown", err)
			}
			persistence := b.Table.PersistenceError()
			if persistence == nil {
				t.Fatal("expected sticky persistence poison on failing member")
			}
			if !errors.Is(persistence, ErrCommitOutcomeUnknown) {
				t.Fatalf("sticky poison = %v, want outcome unknown", persistence)
			}
			if _, err := b.Table.Put(
				[]byte("later"), []byte(`{"n":2}`),
			); !errors.Is(err, ErrCommitOutcomeUnknown) {
				t.Fatalf("poisoned member later write = %v, want outcome unknown", err)
			}
		})
	}
}

func TestDatabaseTxnDecisionSyncPoisonsCatalog(t *testing.T) {
	db := newTxnTestDatabase(t, "a", "b", "c")
	var fm *storeio.FaultTxnMarker
	prev := databaseTxnAfterMintHook
	databaseTxnAfterMintHook = func(l *TxnLog) {
		fm = storeio.NewFaultTxnMarker(l.marker)
		fm.Program(storeio.TxnMarkerFaultPlan{
			Phase: storeio.TxnMarkerFaultSyncError, SyncIndex: 0,
		})
	}
	t.Cleanup(func() { databaseTxnAfterMintHook = prev })

	err := db.Update(func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		mustTxnPut(t, ab, "k", `{"n":1}`)
		mustTxnPut(t, bb, "k", `{"n":1}`)
		return nil
	})
	if !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("err=%v want ErrCommitOutcomeUnknown", err)
	}
	if fm == nil || !fm.Faulted() {
		t.Fatal("decision sync fault did not fire")
	}
	for _, name := range []string{"a", "b", "c"} {
		coll, _ := db.Table(name)
		persistence := coll.PersistenceError()
		if !errors.Is(persistence, ErrCommitOutcomeUnknown) {
			t.Fatalf("%s poison=%v want ErrCommitOutcomeUnknown", name, persistence)
		}
		if _, err := coll.Put([]byte("later"), []byte(`{"n":2}`)); !errors.Is(err, ErrCommitOutcomeUnknown) {
			t.Fatalf("%s later write=%v", name, err)
		}
	}
}

func TestDatabaseTxnLifecycleSeam(t *testing.T) {
	dir := t.TempDir()
	db1, err := OpenDatabase(dir, DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	db1.attachTxnLog(log)
	if got := db1.lookupTxnLog(); got != log {
		t.Fatal("lookup after attach mismatch")
	}
	detached := db1.detachTxnLog()
	if detached != log {
		t.Fatal("detach returned wrong log")
	}
	if db1.lookupTxnLog() != nil {
		t.Fatal("lookup after detach still present")
	}
	_ = log.Close()
	_ = db1.Close()

	db2, err := OpenDatabase(dir, DatabaseOptions{Options: txnTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if l := db2.detachTxnLog(); l != nil {
			_ = l.Close()
		}
		_ = db2.Close()
	})
	log2, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	db2.attachTxnLog(log2)
	if got := db2.lookupTxnLog(); got != log2 {
		t.Fatal("second attach/lookup failed")
	}
}

func TestDatabaseTxnSingleMemberRouting(t *testing.T) {
	opts := txnTestOptions()
	// Build one empty store+journal pair, then clone the bytes so both paths
	// start from identical StoreID/JournalID identity (random mint would
	// otherwise make cross-file journal comparison meaningless).
	seedDir := t.TempDir()
	seed := openTxnNamedTable(t, seedDir, "seed", opts)
	seedStore, err := os.ReadFile(seed.Table.file.Name())
	if err != nil {
		t.Fatal(err)
	}
	seedJournal := journalBytes(t, seed.Table)
	_ = seed.Table.Close()

	cloneOpen := func(t testing.TB, dir, name string) *Table {
		t.Helper()
		path := filepath.Join(dir, name+".vjc")
		if err := os.WriteFile(path, seedStore, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(RecoveryJournalPath(path), seedJournal, 0o600); err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		coll, err := Open(file, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = coll.Close() })
		return coll
	}

	oracleDir := t.TempDir()
	oracle := cloneOpen(t, oracleDir, "only")
	if err := oracle.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("k"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatal(err)
	}
	wantJournal := journalBytes(t, oracle)

	targetDir := t.TempDir()
	target := cloneOpen(t, targetDir, "only")
	idlePath := filepath.Join(targetDir, "idle.vjc")
	idleFile, err := os.OpenFile(idlePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idleFile.Close() })
	idle, err := Create(idleFile, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idle.Close() })
	log, err := NewTxnLog(targetDir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	if err := UpdateTables(log, []NamedTable{
		{Name: "only", Table: target},
		{Name: "idle", Table: idle},
	}, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		wb, _ := batch.Table("only")
		return wb.Put([]byte("k"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatalf("single-dirty UpdateTables: %v", err)
	}
	gotJournal := journalBytes(t, target)
	if !bytes.Equal(wantJournal, gotJournal) {
		t.Fatalf("journal bytes diverge from Table.Update")
	}
	if _, err := os.Stat(filepath.Join(targetDir, txnMarkerFilename)); !os.IsNotExist(err) {
		t.Fatalf("single-dirty path minted txn.vtm: %v", err)
	}
}

func TestDatabaseTxnMintFence(t *testing.T) {
	phases := []storeio.TxnMarkerFaultPhase{
		storeio.TxnMarkerFaultCreateHeaderWrite,
		storeio.TxnMarkerFaultCreateFileSync,
		storeio.TxnMarkerFaultCreateParentDirSync,
	}
	for _, phase := range phases {
		t.Run(fmt.Sprintf("fail-%d", phase), func(t *testing.T) {
			dir := t.TempDir()
			a := openTxnNamedTable(t, dir, "a", txnTestOptions())
			b := openTxnNamedTable(t, dir, "b", txnTestOptions())
			beforeA := journalBytes(t, a.Table)
			beforeB := journalBytes(t, b.Table)
			log, err := NewTxnLog(dir, TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = log.Close() })
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: phase})
			t.Cleanup(func() {
				storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			})
			err = UpdateTables(log, []NamedTable{a, b}, defaultTxnLimits(),
				func(batch *DatabaseBatch) error {
					ab, _ := batch.Table("a")
					bb, _ := batch.Table("b")
					mustTxnPut(t, ab, "k", `{"n":1}`)
					mustTxnPut(t, bb, "k", `{"n":1}`)
					return nil
				})
			if err == nil {
				t.Fatal("expected mint failure")
			}
			if errors.Is(err, ErrCommitOutcomeUnknown) {
				t.Fatalf("mint failure classified unknown: %v", err)
			}
			if !storeio.TxnMarkerCreateFaulted() {
				t.Fatal("create fault did not fire")
			}
			if !bytes.Equal(beforeA, journalBytes(t, a.Table)) ||
				!bytes.Equal(beforeB, journalBytes(t, b.Table)) {
				t.Fatal("mint failure mutated journals")
			}
			if _, ok := collectionDoc(t, a.Table, "k"); ok {
				t.Fatal("mint failure published rows")
			}
		})
	}

	t.Run("parent-dir-fsync-before-prepare", func(t *testing.T) {
		dir := t.TempDir()
		a := openTxnNamedTable(t, dir, "a", txnTestOptions())
		b := openTxnNamedTable(t, dir, "b", txnTestOptions())
		fjA := storeio.NewFaultJournal(a.Table.journal)
		fjB := storeio.NewFaultJournal(b.Table.journal)
		log, err := NewTxnLog(dir, TxnLogOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = log.Close() })

		var mintSawZeroAppends atomic.Bool
		prevMint := databaseTxnAfterMintHook
		databaseTxnAfterMintHook = func(*TxnLog) {
			// CreateTxnMarker returns only after parent-directory fsync.
			mintSawZeroAppends.Store(fjA.Appends() == 0 && fjB.Appends() == 0)
		}
		t.Cleanup(func() { databaseTxnAfterMintHook = prevMint })

		if err := UpdateTables(log, []NamedTable{a, b}, defaultTxnLimits(),
			func(batch *DatabaseBatch) error {
				ab, _ := batch.Table("a")
				bb, _ := batch.Table("b")
				mustTxnPut(t, ab, "k", `{"n":1}`)
				mustTxnPut(t, bb, "k", `{"n":1}`)
				return nil
			}); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if !mintSawZeroAppends.Load() {
			t.Fatal("prepare append preceded mint parent-directory fsync")
		}
		if fjA.Appends() == 0 && fjB.Appends() == 0 {
			t.Fatal("expected prepare appends after mint fence")
		}
	})
}

func TestDatabaseTxnRacingMarkerCreatorIsNotAdopted(t *testing.T) {
	dir := t.TempDir()
	a := openTxnNamedTable(t, dir, "a", txnTestOptions())
	b := openTxnNamedTable(t, dir, "b", txnTestOptions())
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	previousStageHook := databaseTxnAfterStageHook
	defer func() { databaseTxnAfterStageHook = previousStageHook }()
	stages := 0
	databaseTxnAfterStageHook = func(_ int, _ string) error {
		stages++
		return nil
	}

	marker, err := storeio.CreateTxnMarker(
		filepath.Join(dir, txnMarkerFilename), storeio.TxnMarkerOptions{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := marker.Close(); err != nil {
		t.Fatal(err)
	}
	update := func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		mustTxnPut(t, ab, "k", `{"n":1}`)
		mustTxnPut(t, bb, "k", `{"n":1}`)
		return nil
	}
	if err := UpdateTables(
		log, []NamedTable{a, b}, defaultTxnLimits(), update,
	); !errors.Is(err, ErrTransactionLogRecoveryRequired) {
		t.Fatalf("racing creator update = %v, want recovery required", err)
	}
	if stages != 0 {
		t.Fatalf("racing creator reached %d participant stages", stages)
	}
	if log.marker != nil {
		t.Fatal("fresh log adopted racing transaction marker")
	}
	if err := UpdateTables(
		log, []NamedTable{a, b}, defaultTxnLimits(), update,
	); !errors.Is(err, ErrTransactionLogRecoveryRequired) {
		t.Fatalf("poisoned retry = %v, want recovery required", err)
	}
	if stages != 0 {
		t.Fatalf("retry after unknown mint reached %d participant stages", stages)
	}
	if replacement, err := NewTxnLog(
		dir, TxnLogOptions{},
	); !errors.Is(err, ErrTransactionLogRecoveryRequired) {
		if replacement != nil {
			_ = replacement.Close()
		}
		t.Fatalf("NewTxnLog over mint residue = %v, want recovery required", err)
	}
}

func TestDatabaseTxnAllocationBudget(t *testing.T) {
	dir := t.TempDir()
	a := openTxnNamedTable(t, dir, "a", txnTestOptions())
	b := openTxnNamedTable(t, dir, "b", txnTestOptions())
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	members := []NamedTable{a, b}
	limits := defaultTxnLimits()
	workload := func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		if err := ab.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		return bb.Put([]byte("k"), []byte(`{"n":1}`))
	}
	// Warm the mint, journals, and publish paths.
	if err := UpdateTables(log, members, limits, workload); err != nil {
		t.Fatalf("warm: %v", err)
	}
	const perTargetBudget = 64
	allocs := alloctest.PerRun(50, func() {
		if err := UpdateTables(log, members, limits, workload); err != nil {
			t.Fatalf("commit: %v", err)
		}
	})
	// Budget is stated per participant for the K=2 path.
	if allocs > float64(2*perTargetBudget) {
		t.Fatalf("K=2 allocations = %.2f, want ≤ %d (2×%d per participant)",
			allocs, 2*perTargetBudget, perTargetBudget)
	}
}

func TestDatabaseTxnHappyPathPublish(t *testing.T) {
	db := newTxnTestDatabase(t, "orders", "customers")
	if err := db.Update(func(batch *DatabaseBatch) error {
		orders, err := batch.Table("orders")
		if err != nil {
			return err
		}
		customers, err := batch.Table("customers")
		if err != nil {
			return err
		}
		if err := orders.Put([]byte("o1"), []byte(`{"customer":"c1"}`)); err != nil {
			return err
		}
		return customers.Put([]byte("c1"), []byte(`{"tier":"pro"}`))
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	orders, _ := db.Table("orders")
	customers, _ := db.Table("customers")
	if doc, ok := collectionDoc(t, orders, "o1"); !ok || doc != `{"customer":"c1"}` {
		t.Fatalf("orders=%q,%v", doc, ok)
	}
	if doc, ok := collectionDoc(t, customers, "c1"); !ok || doc != `{"tier":"pro"}` {
		t.Fatalf("customers=%q,%v", doc, ok)
	}
}

func TestApplyWriteBatchViaUpdateNoScratchCopy(t *testing.T) {
	db := newTxnTestDatabase(t, "orders", "customers")
	orders, _ := db.Table("orders")
	// Before any direct Table.Update call, orders.batch is nil.
	// Committing a single-table Database.Update must apply the prepared
	// WriteBatch directly without allocating or replaying into orders.batch.
	if err := db.Update(func(batch *DatabaseBatch) error {
		ob, err := batch.Table("orders")
		if err != nil {
			return err
		}
		if err := ob.Put([]byte("o1"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		if err := ob.Put([]byte("o2"), []byte(`{"n":2}`)); err != nil {
			return err
		}
		return ob.Delete([]byte("missing"))
	}); err != nil {
		t.Fatalf("first single-table db.Update: %v", err)
	}
	if orders.batch != nil {
		t.Fatal("applyWriteBatchViaUpdate allocated/replayed into Table.batch instead of applying src directly")
	}
	if err := db.Update(func(batch *DatabaseBatch) error {
		ob, err := batch.Table("orders")
		if err != nil {
			return err
		}
		if err := ob.Put([]byte("o1"), []byte(`{"n":10}`)); err != nil {
			return err
		}
		return ob.Delete([]byte("o2"))
	}); err != nil {
		t.Fatalf("second single-table db.Update: %v", err)
	}
	if orders.batch != nil {
		t.Fatal("second applyWriteBatchViaUpdate allocated Table.batch")
	}
	if doc, ok := collectionDoc(t, orders, "o1"); !ok || doc != `{"n":10}` {
		t.Fatalf("o1 = %q/%v, want {\"n\":10}", doc, ok)
	}
	if doc, ok := collectionDoc(t, orders, "o2"); ok {
		t.Fatalf("o2 still present: %q", doc)
	}
}

func TestDatabaseTxnApplyTableWritesReuse(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e"}
	db := newTxnTestDatabase(t, names...)
	var stale *WriteBatch
	if err := db.Update(func(batch *DatabaseBatch) error {
		var err error
		stale, err = batch.Table("a")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		t.Fatal(err)
	}
	var members []NamedTable
	for _, name := range names {
		table, _ := db.Table(name)
		members = append(members, NamedTable{Name: name, Table: table})
	}
	key := []byte("k")
	doc := []byte(`{"n":1}`)
	for _, remove := range []bool{false, true, false} {
		pending := false
		err = ApplyTableWrites(log, members, defaultTxnLimits(), func(name string) ([]byte, []byte, bool, bool) {
			if stale.Put(key, doc) == nil {
				t.Fatal("expired callback handle accepted a write")
			}
			pending = !pending
			return key, doc, remove, pending
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range members {
			got, ok := collectionDoc(t, m.Table, "k")
			if ok == remove || ok && got != string(doc) {
				t.Fatalf("%s: got %q, present=%t, delete=%t", m.Name, got, ok, remove)
			}
		}
	}
}
