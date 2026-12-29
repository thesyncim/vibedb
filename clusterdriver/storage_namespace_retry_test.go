package clusterdriver

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestDiscardTableStorageRetainsNamespaceAfterRemoveFailure(t *testing.T) {
	directory := t.TempDir()
	meta := &tableMeta{
		PrimaryKey: "/id",
		Storage:    strings.Repeat("a", storageIdentityBytes*2),
	}
	candidate := sqldriver.AsTableHost(sqldriver.NewStagingTable(meta, nil, nil, nil))
	database := sqldriver.DatabaseCoreStoreOps(sqldriver.NewStagingDatabaseWithPath("", directory, nil, nil))
	path := database.TablePathForMeta(meta)
	journal := durable.RecoveryJournalPath(path)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := durable.Create(file, candidate.DurableOptions())
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	candidate.SetFile(file)
	candidate.SetCollection(collection)
	t.Cleanup(func() {
		if !collection.CloseCompleted() {
			_ = collection.Close()
		}
		_ = file.Close()
		_ = os.RemoveAll(journal)
		_ = os.Remove(path)
	})

	blocker := filepath.Join(journal, "blocker")
	database.SetCloseTableHook(func(got *durable.Table) error {
		if got != collection {
			return errors.New("closed the wrong unpublished table")
		}
		if err := got.Close(); err != nil {
			return err
		}
		if err := os.Remove(journal); err != nil {
			return err
		}
		if err := os.Mkdir(journal, 0o700); err != nil {
			return err
		}
		return os.WriteFile(blocker, []byte("keep namespace busy"), 0o600)
	})

	err = database.DiscardTableStorageLockedHost("docs", candidate)
	if err == nil || !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("discard with blocked journal removal = %v", err)
	}
	if !collection.CloseCompleted() {
		t.Fatal("discard did not complete table close")
	}
	if candidate.Durable() != nil || candidate.File() != nil {
		t.Fatalf(
			"discard retained completed resources on candidate: collection=%p file=%p",
			candidate.Durable(), candidate.File(),
		)
	}
	retiredList := database.RetiredTables()
	if len(retiredList) != 1 {
		t.Fatalf("namespace retry entries = %d, want 1", len(retiredList))
	}
	retired := retiredList[0]
	if retired.Collection() != nil || retired.File() != nil || retired.Removed() ||
		retired.Path() != path || retired.Journal() != journal {
		t.Fatalf("namespace retry ownership = %+v", retired)
	}
	if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
		t.Fatalf("discarded primary path = %v, want absent", statErr)
	}
	if _, statErr := os.Stat(blocker); statErr != nil {
		t.Fatalf("blocked journal namespace = %v", statErr)
	}

	database.SetCloseTableHook(nil)
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := database.SettleDroppedTablesLocked(); err != nil {
		t.Fatalf("settle namespace-only retirement: %v", err)
	}
	if retiredList = database.RetiredTables(); len(retiredList) != 0 {
		t.Fatalf("settled namespace retry entries = %+v", retiredList)
	}
	if _, statErr := os.Stat(journal); !os.IsNotExist(statErr) {
		t.Fatalf("settled journal path = %v, want absent", statErr)
	}
}

func TestReplicatedApplyActivationRetainsNamespaceAfterRemoveFailure(t *testing.T) {
	_, db, base := bindReplicatedApplyTestRoot(t, "apply-remove-retry")
	core, _ := db.StoreOps()
	injected := errors.New("injected definite apply catalog failure")
	var failedPath, failedJournal, blocker string
	var injectedCleanupErr error

	claim, identity, err := db.openReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
		func(current sqldriver.DriverStoreOps) (bool, error) {
			failedPath = current.ReplicatedApplyFile().Name()
			failedJournal = durable.RecoveryJournalPath(failedPath)
			blocker = filepath.Join(failedJournal, "blocker")
			failedTable := current.ReplicatedApplyTable()
			current.SetCloseTableHook(func(got *durable.Table) error {
				if got != failedTable {
					return errors.New("closed the wrong replicated apply table")
				}
				if closeErr := got.Close(); closeErr != nil {
					return closeErr
				}
				if removeErr := os.Remove(failedJournal); removeErr != nil {
					injectedCleanupErr = removeErr
					return removeErr
				}
				if mkdirErr := os.Mkdir(failedJournal, 0o700); mkdirErr != nil {
					injectedCleanupErr = mkdirErr
					return mkdirErr
				}
				writeErr := os.WriteFile(
					blocker, []byte("keep apply namespace busy"), 0o600,
				)
				injectedCleanupErr = writeErr
				return writeErr
			})
			return false, injected
		},
	)
	core.Lock()
	core.SetCloseTableHook(nil)
	core.Unlock()
	if injectedCleanupErr != nil {
		t.Fatalf("install replicated cleanup blocker: %v", injectedCleanupErr)
	}
	if claim != nil || !identity.IsZero() ||
		!errors.Is(err, injected) ||
		!errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("failed activation = %p,%+v,%v", claim, identity, err)
	}

	core.RLock()
	applyMeta := core.Catalog().GetReplicatedApply()
	applyTable := core.ReplicatedApplyTable()
	applyFile := core.ReplicatedApplyFile()
	retired := core.RetiredTables()
	core.RUnlock()
	if applyMeta != nil || applyTable != nil || applyFile != nil {
		t.Fatalf(
			"failed activation retained published ownership: meta=%+v collection=%p file=%p",
			applyMeta, applyTable, applyFile,
		)
	}
	if len(retired) != 1 || retired[0].Path() != failedPath ||
		retired[0].Collection() != nil || retired[0].File() != nil || retired[0].Removed() ||
		retired[0].Journal() != failedJournal {
		t.Fatalf("replicated namespace retry ownership = %+v", retired)
	}
	if _, statErr := os.Stat(failedPath); !os.IsNotExist(statErr) {
		t.Fatalf("failed replicated primary path = %v, want absent", statErr)
	}
	if _, statErr := os.Stat(blocker); statErr != nil {
		t.Fatalf("blocked replicated journal namespace = %v", statErr)
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	claim, identity, err = db.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil || claim == nil || identity.Storage == "" {
		t.Fatalf("activation after namespace retry = %p,%+v,%v", claim, identity, err)
	}
	if identity.Storage == filepath.Base(strings.TrimSuffix(failedPath, ".vjc")) {
		t.Fatal("activation reused failed storage identity")
	}
	if _, statErr := os.Stat(failedJournal); !os.IsNotExist(statErr) {
		t.Fatalf("settled replicated journal path = %v, want absent", statErr)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
