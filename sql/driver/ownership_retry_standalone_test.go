package driver

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func addOwnershipRetryAuxTable(
	t *testing.T, database *database,
) *table {
	t.Helper()
	statement, err := query.PrepareDML(`CREATE TABLE aux (PRIMARY KEY (id))`)
	if err != nil {
		t.Fatal(err)
	}
	database.mu.Lock()
	_, err = database.createTableLocked(statement)
	if err == nil {
		_, err = database.materializeLocked("aux", nil)
	}
	aux := database.tables.get("aux")
	database.mu.Unlock()
	statement.Release()
	if err != nil {
		t.Fatalf("materialize aux: %v", err)
	}
	if aux == nil || aux.collection == nil || aux.file == nil {
		t.Fatalf("invalid aux table: %+v", aux)
	}
	return aux
}

func ownershipRetryConditionalImage(
	t *testing.T, database *database, leftName string, left *table, rightName string, right *table,
) []byte {
	t.Helper()
	applyPair := func(commit bool) {
		var di, wi int
		_ = durable.ApplyTableWrites(
			database.txnLog,
			[]durable.NamedTable{
				{Name: leftName, Table: left.collection},
				{Name: rightName, Table: right.collection},
			},
			database.txnLimits,
			func(name string) ([]byte, []byte, bool, bool) {
				if !commit && name == rightName {
					return nil, nil, false, false
				}
				if wi > 0 {
					wi = 0
					di++
					return nil, nil, false, false
				}
				wi++
				if di == 0 {
					return []byte("k1"), []byte(`{"id":"k1"}`), false, true
				}
				return []byte("k2"), []byte(`{"id":"k2"}`), false, true
			},
		)
	}
	applyPair(false)
	applyPair(true)
	image, err := os.ReadFile(durable.RecoveryJournalPath(left.file.Name()))
	if err != nil {
		t.Fatalf("read conditional journal: %v", err)
	}
	return image
}

func TestReplacementOwnershipFailuresAreRetriedBeforeCleanup(t *testing.T) {
	t.Run("candidate detach quarantine", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "catalog.vdb")
		database, err := openDatabase(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = database.close() })
		prepareIncarnationTable(t, database)
		aux := addOwnershipRetryAuxTable(t, database)
		database.mu.RLock()
		old := database.tables.get("docs")
		conditional := ownershipRetryConditionalImage(
			t, database, "docs", old, "aux", aux,
		)
		database.mu.RUnlock()
		orphan := filepath.Join(
			database.dataDir, strings.Repeat("fedcba9876543210", 4)+".vjc.rjournal",
		)
		hookCalls := 0
		setDatabaseTxnBeforeMarkerRecycleHook(t, func(*durable.TxnLog) {
			hookCalls++
			if hookCalls == 1 {
				if err := os.WriteFile(orphan, conditional, 0o600); err != nil {
					t.Fatalf("write replacement detach blocker: %v", err)
				}
			}
		})

		realCatalogPath := database.path
		database.path = filepath.Join(t.TempDir(), "missing", "catalog.vdb")
		database.mu.Lock()
		err = database.truncateTableStorageLockedContext(
			context.Background(), "docs",
		)
		database.path = realCatalogPath
		if !errors.Is(err, os.ErrNotExist) {
			database.mu.Unlock()
			t.Fatalf("definite replacement failure = %v, want not-exist", err)
		}
		if database.tables.get("docs") != old || len(database.retired) != 1 {
			database.mu.Unlock()
			t.Fatalf("replacement rollback ownership = old %v retired %+v",
				database.tables.get("docs") == old, database.retired)
		}
		quarantined := database.retired[0]
		if quarantined.collection == nil || quarantined.file == nil ||
			!strings.Contains(quarantined.name, "unpublished replacement") {
			database.mu.Unlock()
			t.Fatalf("invalid replacement quarantine: %+v", quarantined)
		}
		database.mu.Unlock()
		if _, err := os.Stat(quarantined.path); err != nil {
			t.Fatalf("quarantined replacement was unlinked: %v", err)
		}

		database.mu.Lock()
		retryErr := database.settleCatalogLocked()
		retained := len(database.retired) == 1 &&
			database.retired[0].collection == quarantined.collection
		database.mu.Unlock()
		if !errors.Is(retryErr, durable.ErrCommitOutcomeUnknown) || !retained {
			t.Fatalf("blocked settlement = %v retained=%v", retryErr, retained)
		}
		if _, err := os.Stat(quarantined.path); err != nil {
			t.Fatalf("blocked settlement unlinked quarantine: %v", err)
		}

		if err := os.Remove(orphan); err != nil {
			t.Fatalf("remove replacement detach blocker: %v", err)
		}
		database.mu.Lock()
		retryErr = database.settleCatalogLocked()
		remaining := len(database.retired)
		database.mu.Unlock()
		if retryErr != nil || remaining != 0 {
			t.Fatalf("settlement after blocker removal = %v retired=%d", retryErr, remaining)
		}
		if _, err := os.Stat(quarantined.path); !os.IsNotExist(err) {
			t.Fatalf("settled quarantine path = %v, want removed", err)
		}
	})

	t.Run("authoritative reattach barrier", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "catalog.vdb")
		database, err := openDatabase(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = database.close() })
		prepareIncarnationTable(t, database)
		aux := addOwnershipRetryAuxTable(t, database)
		database.mu.RLock()
		old := database.tables.get("docs")
		_ = ownershipRetryConditionalImage(
			t, database, "docs", old, "aux", aux,
		)
		database.mu.RUnlock()
		hookCalls := 0
		var hookErr error
		setDatabaseTxnBeforeMarkerRecycleHook(t, func(*durable.TxnLog) {
			hookCalls++
			if hookCalls == 2 {
				_, hookErr = old.collection.Put(
					[]byte("reattach-blocker"),
					[]byte(`{"id":"reattach-blocker"}`),
				)
			}
		})

		realCatalogPath := database.path
		database.path = filepath.Join(t.TempDir(), "missing", "catalog.vdb")
		database.mu.Lock()
		err = database.truncateTableStorageLockedContext(
			context.Background(), "docs",
		)
		database.path = realCatalogPath
		pending := len(database.txnReattach)
		retired := len(database.retired)
		database.mu.Unlock()
		if hookErr != nil {
			t.Fatalf("install reattach blocker: %v", hookErr)
		}
		if !errors.Is(err, os.ErrNotExist) || pending != 1 || retired != 0 {
			t.Fatalf(
				"definite replacement/reattach failure = %v pending=%d retired=%d",
				err, pending, retired,
			)
		}

		database.mu.Lock()
		retryErr := database.settleCatalogLocked()
		pending = len(database.txnReattach)
		database.mu.Unlock()
		if !errors.Is(retryErr, durable.ErrCommitOutcomeUnknown) || pending != 1 {
			t.Fatalf("uncleared reattach barrier = %v pending=%d", retryErr, pending)
		}
		if err := old.collection.Flush(); err != nil {
			t.Fatalf("clear authoritative journal blocker: %v", err)
		}
		database.mu.Lock()
		retryErr = database.settleCatalogLocked()
		pending = len(database.txnReattach)
		database.mu.Unlock()
		if retryErr != nil || pending != 0 {
			t.Fatalf("reattach retry = %v pending=%d", retryErr, pending)
		}
	})
}
