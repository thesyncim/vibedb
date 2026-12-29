package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func applyOwnershipRetryPair(
	t *testing.T,
	log *durable.TxnLog,
	limits durable.TxnLimits,
	leftName string,
	left *durable.Table,
	rightName string,
	right *durable.Table,
	remove bool,
) {
	t.Helper()
	err := durable.UpdateTables(
		log,
		[]durable.NamedTable{
			{Name: leftName, Table: left},
			{Name: rightName, Table: right},
		},
		limits,
		func(batch *durable.DatabaseBatch) error {
			leftBatch, err := batch.Table(leftName)
			if err != nil {
				return err
			}
			rightBatch, err := batch.Table(rightName)
			if err != nil {
				return err
			}
			key := []byte("ownership-retry")
			if remove {
				if err := leftBatch.Delete(key); err != nil {
					return err
				}
				return rightBatch.Delete(key)
			}
			value := []byte(`{"id":"ownership-retry","n":1}`)
			if err := leftBatch.Put(key, value); err != nil {
				return err
			}
			return rightBatch.Put(key, value)
		},
	)
	if err != nil {
		t.Fatalf("ownership retry transaction remove=%v: %v", remove, err)
	}
}

func ownershipRetryConditionalImageTables(
	t *testing.T, log *durable.TxnLog, limits durable.TxnLimits,
	leftName string, leftTable *durable.Table, leftPath string,
	rightName string, rightTable *durable.Table,
) []byte {
	t.Helper()
	applyOwnershipRetryPair(t, log, limits, leftName, leftTable, rightName, rightTable, false)
	applyOwnershipRetryPair(t, log, limits, leftName, leftTable, rightName, rightTable, true)
	image, err := os.ReadFile(durable.RecoveryJournalPath(leftPath))
	if err != nil {
		t.Fatalf("read conditional journal: %v", err)
	}
	return image
}

func TestReplicatedApplyRetriesRetainedCandidateDetachBeforeReplacement(t *testing.T) {
	path, db, base := bindReplicatedApplyTestRoot(t, "apply-detach-retry")
	core, ok := db.StoreOps()
	if !ok {
		t.Fatal("missing store ops")
	}
	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()
	injected := errors.New("injected definite apply catalog failure")
	var orphan, retainedPath string
	claim, identity, err := db.openReplicatedApply(
		base, bootstrap, options,
		func(current sqldriver.DriverStoreOps) (bool, error) {
			user, ok := current.LookupTableHost(base.UserTable)
			if !ok {
				t.Fatalf("missing user table %q", base.UserTable)
			}
			image := ownershipRetryConditionalImageTables(
				t, current.TxnLog(), current.TxnLimits(),
				base.UserTable, user.Durable(), user.File().Name(),
				"hidden", current.ReplicatedApplyTable(),
			)
			orphan = filepath.Join(
				current.DataDir(), strings.Repeat("0123456789abcdef", 4)+".vjc.rjournal",
			)
			if err := os.WriteFile(orphan, image, 0o600); err != nil {
				t.Fatalf("write detach blocker: %v", err)
			}
			retainedPath = current.ReplicatedApplyFile().Name()
			return false, injected
		},
	)
	if claim != nil || !identity.IsZero() ||
		!errors.Is(err, injected) {
		t.Fatalf("blocked activation = %p,%+v,%v", claim, identity, err)
	}
	core.RLock()
	retainedTable := core.ReplicatedApplyTable()
	retainedFile := core.ReplicatedApplyFile()
	if core.Catalog().HasReplicatedApply() || retainedTable == nil || retainedFile == nil {
		core.RUnlock()
		t.Fatal("detach failure did not retain unpublished apply ownership")
	}
	core.RUnlock()
	if _, err := os.Stat(retainedPath); err != nil {
		t.Fatalf("retained apply path: %v", err)
	}

	if retry, _, retryErr := db.OpenReplicatedApply(
		base, bootstrap, options,
	); retry != nil || retryErr == nil {
		t.Fatalf("blocked cleanup retry = %p,%v", retry, retryErr)
	}
	core.RLock()
	if core.ReplicatedApplyTable() != retainedTable ||
		core.ReplicatedApplyFile() != retainedFile {
		core.RUnlock()
		t.Fatal("blocked cleanup retry replaced retained ownership")
	}
	core.RUnlock()
	if _, err := os.Stat(retainedPath); err != nil {
		t.Fatalf("blocked cleanup unlinked retained apply path: %v", err)
	}

	if err := os.Remove(orphan); err != nil {
		t.Fatalf("remove detach blocker: %v", err)
	}
	claim, identity, err = db.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || claim == nil || identity.Storage == "" {
		t.Fatalf("activation after detach retry = %p,%+v,%v", claim, identity, err)
	}
	if _, err := os.Stat(retainedPath); !os.IsNotExist(err) {
		t.Fatalf("settled unpublished apply path = %v, want removed", err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatalf("reopen activation after detach retry: %v", err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(
		base, bootstrap, options,
	)
	if err != nil || reopenedClaim == nil || !reopenedIdentity.Equal(identity) {
		t.Fatalf("reacquire activation after detach retry = %p,%+v,%v",
			reopenedClaim, reopenedIdentity, err)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}
