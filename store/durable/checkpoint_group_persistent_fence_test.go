package durable

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointGroupMissingCertificateOnlyAdmitsCleanActivation(t *testing.T) {
	for _, test := range []struct {
		name      string
		nonempty  bool
		wantError error
	}{
		{name: "clean", wantError: ErrCheckpointGroupMissing},
		{name: "active", nonempty: true, wantError: ErrCheckpointGroupCorrupt},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			if test.nonempty {
				checkpointGroupPut(t, group, 1, members, "certified")
				if err := group.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
			crashImage := copyCheckpointGroupDirectory(t, dir)
			if err := os.Remove(filepath.Join(crashImage, checkpointGroupFilename)); err != nil {
				t.Fatal(err)
			}
			if test.nonempty {
				// Remove the recyclable implementation prefix as well. The durable
				// roots alone must still prevent a generic-recovery fallback.
				marker, err := os.OpenFile(filepath.Join(crashImage, txnMarkerFilename), os.O_RDWR, 0)
				if err == nil {
					info, statErr := marker.Stat()
					if statErr != nil {
						err = statErr
					} else {
						_, err = marker.WriteAt(
							make([]byte, info.Size()-2*storeio.TxnMarkerHeaderSize),
							2*storeio.TxnMarkerHeaderSize,
						)
					}
				}
				if marker != nil {
					err = errors.Join(err, marker.Sync(), marker.Close())
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			requests, files := checkpointGroupTestOpenRequests(t, crashImage)
			_, _, _, err := OpenTablesWithCheckpointGroup(
				crashImage, TxnLogOptions{}, requests,
				[]string{"system", "user"}, CheckpointGroupOptions{},
			)
			for _, file := range files {
				_ = file.Close()
			}
			if !errors.Is(err, test.wantError) {
				t.Fatalf("missing-certificate open = %v, want %v", err, test.wantError)
			}
		})
	}
}

func TestNewCheckpointGroupRefusesGenericAdoptionOfExistingCertificate(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	// Retired live handles remain fenced until resource close. They cannot be
	// recycled as an accidental generic-adoption path around the certificate.
	if _, err := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{},
	); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("NewCheckpointGroup retired handles = %v", err)
	}
	for _, member := range members {
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// The persistent fence rejects every fresh generic opener before it can
	// replay a journal or publish a physical root. Only the certificate-aware
	// recovery entry point may reopen these resources.
	wantBytes := checkpointGroupDirectoryBytes(t, dir)
	requests, files := checkpointGroupTestOpenRequests(t, dir)
	_, _, err := OpenTablesWithTransactions(
		dir, TxnLogOptions{}, requests,
	)
	for _, file := range files {
		_ = file.Close()
	}
	if !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("generic catalog reopen = %v", err)
	}
	for _, member := range members {
		file, openErr := os.OpenFile(
			filepath.Join(dir, member.Name+".vjc"), os.O_RDWR, 0,
		)
		if openErr != nil {
			t.Fatal(openErr)
		}
		_, openErr = Open(file, txnTestOptions())
		_ = file.Close()
		if !errors.Is(openErr, ErrCheckpointGroupRecoveryRequired) {
			t.Fatalf("standalone reopen %q = %v", member.Name, openErr)
		}
	}
	if genericLog, openErr := NewTxnLog(
		dir, TxnLogOptions{},
	); genericLog != nil || !errors.Is(openErr, ErrCheckpointGroupRecoveryRequired) {
		if genericLog != nil {
			_ = genericLog.Close()
		}
		t.Fatalf("NewTxnLog beside certificate = %v", openErr)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, wantBytes)

	requests, files = checkpointGroupTestOpenRequests(t, dir)
	collections, reopenedLog, reopened, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, []string{"system", "user"},
		CheckpointGroupOptions{},
	)
	if err != nil {
		t.Fatalf("checkpoint-group reopen: %v", err)
	}
	t.Cleanup(func() {
		_ = reopened.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = reopenedLog.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
	if reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf("checkpoint cut = %d", reopened.CheckpointAppliedIndex())
	}
	for i, collection := range collections {
		if _, ok := collectionDoc(t, collection, "certified"); !ok {
			t.Fatalf("member %d lost certified state", i)
		}
	}
}

func TestCheckpointGroupPersistentFencePreservesCertifiedCrashCut(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupPut(t, group, 2, members, "uncertified-suffix")
	crashImage := copyCheckpointGroupDirectory(t, dir)
	wantBytes := checkpointGroupDirectoryBytes(t, crashImage)

	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	_, _, err := OpenTablesWithTransactions(
		crashImage, TxnLogOptions{}, requests,
	)
	for _, file := range files {
		_ = file.Close()
	}
	if !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("generic crash recovery = %v", err)
	}
	direct, err := os.OpenFile(
		filepath.Join(crashImage, "system.vjc"), os.O_RDWR, 0,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Open(direct, txnTestOptions())
	_ = direct.Close()
	if !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("standalone crash recovery = %v", err)
	}
	requireCheckpointGroupDirectoryBytes(t, crashImage, wantBytes)

	collections, _, reopened := openCheckpointGroupTestCopy(t, crashImage)
	if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf(
			"reopened cuts = applied %d checkpoint %d",
			reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(),
		)
	}
	for i, collection := range collections {
		if _, ok := collectionDoc(t, collection, "certified"); !ok {
			t.Fatalf("member %d lost certified state", i)
		}
		if _, ok := collectionDoc(t, collection, "uncertified-suffix"); ok {
			t.Fatalf("member %d imported uncertified physical state", i)
		}
	}
}

func TestCheckpointGroupPersistentFenceRejectsConcurrentGenericOpen(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	wantBytes := checkpointGroupDirectoryBytes(t, dir)

	const attempts = 32
	start := make(chan struct{})
	errorsOut := make(chan error, attempts)
	var wait sync.WaitGroup
	for i := 0; i < attempts; i++ {
		attempt := i
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			if attempt%2 == 0 {
				file, err := os.OpenFile(
					filepath.Join(dir, "system.vjc"), os.O_RDWR, 0,
				)
				if err == nil {
					_, err = Open(file, txnTestOptions())
					_ = file.Close()
				}
				errorsOut <- err
				return
			}
			requests := make([]TransactionTableOpen, 2)
			files := make([]*os.File, 0, 2)
			for index, name := range []string{"system", "user"} {
				file, err := os.OpenFile(
					filepath.Join(dir, name+".vjc"), os.O_RDWR, 0,
				)
				if err != nil {
					for _, opened := range files {
						_ = opened.Close()
					}
					errorsOut <- err
					return
				}
				files = append(files, file)
				requests[index] = TransactionTableOpen{
					File: file, Options: txnTestOptions(),
				}
			}
			_, _, err := OpenTablesWithTransactions(
				dir, TxnLogOptions{}, requests,
			)
			for _, file := range files {
				_ = file.Close()
			}
			errorsOut <- err
		}()
	}
	close(start)
	wait.Wait()
	close(errorsOut)
	for err := range errorsOut {
		if !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
			t.Fatalf("concurrent generic reopen = %v", err)
		}
	}
	requireCheckpointGroupDirectoryBytes(t, dir, wantBytes)
}

func TestCheckpointGroupPersistentFenceRejectsOpenDatabase(t *testing.T) {
	db, err := OpenDatabase(
		t.TempDir(), DatabaseOptions{Options: txnTestOptions()},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	members := make([]NamedTable, 0, 2)
	for _, name := range []string{"system", "user"} {
		collection, err := db.CreateTable(name, txnTestOptions())
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, NamedTable{Name: name, Table: collection})
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		t.Fatal(err)
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenDatabase(
		db.Dir(), DatabaseOptions{Options: txnTestOptions()},
	); reopened != nil || !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("OpenDatabase beside checkpoint certificate = %v", err)
	}
}

func TestCheckpointGroupSnapshotsDoNotCertify(t *testing.T) {
	_, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "pending")
	before := members[0].Table.committer.DurableGeneration()
	// A single-member snapshot of the uncertified suffix reads in memory: it
	// neither certifies the group nor advances the member's durable generation.
	snapshot, err := members[0].Table.Snapshot()
	if err != nil {
		t.Fatalf("single-member Snapshot: %v", err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if group.CheckpointAppliedIndex() != 0 {
		t.Fatalf("single-member snapshot certified the group at %d", group.CheckpointAppliedIndex())
	}
	if after := members[0].Table.committer.DurableGeneration(); after != before {
		t.Fatalf("single-member snapshot advanced durable generation %d -> %d", before, after)
	}
	cut, err := SnapshotTables(members)
	if err != nil {
		t.Fatalf("SnapshotTables: %v", err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if group.CheckpointAppliedIndex() != 0 {
		t.Fatalf("coordinated snapshot certified the group at %d", group.CheckpointAppliedIndex())
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if group.CheckpointAppliedIndex() != 1 {
		t.Fatalf("explicit checkpoint cut = %d", group.CheckpointAppliedIndex())
	}
}

func TestCheckpointGroupCrashCutsAreAllOldOrAllNew(t *testing.T) {
	t.Run("before-certificate-is-all-old", func(t *testing.T) {
		dir, members, _, group := newCheckpointGroupTestStore(t, 8)
		checkpointGroupPut(t, group, 1, members, "transition")
		fault := errors.New("stop during journal barrier")
		seen := 0
		previousHook := checkpointGroupFaultHook
		checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
			if point == checkpointGroupAfterJournalSync {
				seen++
				if seen == 1 {
					return fault
				}
			}
			return nil
		}
		err := group.Checkpoint()
		checkpointGroupFaultHook = previousHook
		if !errors.Is(err, fault) {
			t.Fatalf("Checkpoint fault = %v", err)
		}
		crashImage := copyCheckpointGroupDirectory(t, dir)
		group.clearTestPoison()
		collections, _, reopened := openCheckpointGroupTestCopy(t, crashImage)
		if reopened.CheckpointAppliedIndex() != 0 {
			t.Fatalf("old checkpoint cut = %d", reopened.CheckpointAppliedIndex())
		}
		for _, collection := range collections {
			if _, ok := collectionDoc(t, collection, "transition"); ok {
				t.Fatal("pre-certificate transition survived")
			}
		}
	})

	t.Run("partial-physical-fold-is-all-new", func(t *testing.T) {
		dir, members, _, group := newCheckpointGroupTestStore(t, 8)
		checkpointGroupPut(t, group, 1, members, "transition")
		fault := errors.New("stop after one physical fold")
		seen := 0
		previousHook := checkpointGroupFaultHook
		checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
			if point == checkpointGroupAfterPhysicalCheckpoint {
				seen++
				if seen == 1 {
					return fault
				}
			}
			return nil
		}
		err := group.Checkpoint()
		checkpointGroupFaultHook = previousHook
		if !errors.Is(err, fault) {
			t.Fatalf("Checkpoint fault = %v", err)
		}
		crashImage := copyCheckpointGroupDirectory(t, dir)
		collections, _, reopened := openCheckpointGroupTestCopy(t, crashImage)
		if reopened.CheckpointAppliedIndex() != 1 {
			t.Fatalf("new checkpoint cut = %d", reopened.CheckpointAppliedIndex())
		}
		for _, collection := range collections {
			if _, ok := collectionDoc(t, collection, "transition"); !ok {
				t.Fatal("certified transition missing after partial fold")
			}
		}
	})
}
