package durable

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointGroupActivationRejectsRecycledGenericMarkerBase(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	retired := [16]byte{0x7f}
	if _, err := log.marker.AppendRetirement(retired); err != nil {
		t.Fatal(err)
	}
	if err := log.marker.Sync(); err != nil {
		t.Fatal(err)
	}
	header := log.marker.Header()
	if err := log.marker.Recycle(header.Epoch + 1); err != nil {
		t.Fatal(err)
	}
	if log.marker.Cursor() != 0 || log.marker.Header().BaseSequence == 0 {
		t.Fatalf("recycled activation marker = %+v/%d", log.marker.Header(), log.marker.Cursor())
	}
	missingImage := copyCheckpointGroupDirectory(t, dir)
	beforeMissing := checkpointGroupDirectoryBytes(t, missingImage)
	requests, files := checkpointGroupTestOpenRequests(t, missingImage)
	collections, recoveredLog, recoveredGroup, missingErr := OpenTablesWithCheckpointGroup(
		missingImage,
		TxnLogOptions{},
		requests,
		[]string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if collections != nil || recoveredLog != nil || recoveredGroup != nil ||
		!errors.Is(missingErr, ErrCheckpointGroupCorrupt) {
		t.Fatalf(
			"missing certificate recycled base = tables %v log %v group %v err %v",
			collections, recoveredLog, recoveredGroup, missingErr,
		)
	}
	requireCheckpointGroupDirectoryBytes(t, missingImage, beforeMissing)
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	group, err := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{CheckpointEvery: 8},
	)
	if group != nil || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("recycled-base activation = group %v, err %v", group, err)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, beforeDirectory)
}

func TestCheckpointGroupActivationBaselineResetsRecycledGenericMarker(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	for _, member := range members {
		if err := log.AdoptTable(member.Table); err != nil {
			t.Fatalf("AdoptTable(%s): %v", member.Name, err)
		}
	}
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	retired := [16]byte{0x7f}
	if _, err := log.marker.AppendRetirement(retired); err != nil {
		t.Fatal(err)
	}
	if err := log.marker.Sync(); err != nil {
		t.Fatal(err)
	}
	before := log.marker.Header()
	if err := log.marker.Recycle(before.Epoch + 1); err != nil {
		t.Fatal(err)
	}
	before = log.marker.Header()
	if before.BaseSequence == 0 || log.marker.Cursor() != 0 {
		t.Fatalf("generic recycled marker = %+v/%d", before, log.marker.Cursor())
	}

	if err := log.ResetDischargedForCheckpointGroupActivation(); err != nil {
		t.Fatalf("ResetDischargedForCheckpointGroupActivation: %v", err)
	}
	after := log.marker.Header()
	if after.MarkerID == before.MarkerID || after.Epoch != 1 ||
		after.BaseSequence != 0 || after.RecycleCount != 1 ||
		log.marker.Cursor() != 0 || log.marker.NextSequence() != 1 {
		t.Fatalf("activation baseline = %+v cursor=%d next=%d, prior=%+v",
			after, log.marker.Cursor(), log.marker.NextSequence(), before)
	}

	// A crash after the baseline but before descriptor/certificate publication is
	// the canonical missing-certificate seam, never a recycled-owner rollback.
	crashImage := copyCheckpointGroupDirectory(t, dir)
	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	collections, recoveredLog, recoveredGroup, err := OpenTablesWithCheckpointGroup(
		crashImage, TxnLogOptions{}, requests, []string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	if collections != nil || recoveredLog != nil || recoveredGroup != nil ||
		!errors.Is(err, ErrCheckpointGroupMissing) {
		t.Fatalf("pre-certificate crash = %v,%v,%v,%v",
			collections, recoveredLog, recoveredGroup, err)
	}
	collections, recoveredLog, err = OpenTablesWithTransactions(
		crashImage, TxnLogOptions{}, requests,
	)
	if err != nil {
		t.Fatalf("generic reopen after pre-certificate crash: %v", err)
	}
	for _, collection := range collections {
		if closeErr := collection.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
	}
	if err := recoveredLog.Close(); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}

	group, err := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{CheckpointEvery: 8},
	)
	if err != nil {
		t.Fatalf("NewCheckpointGroup after baseline: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
}

func TestCheckpointGroupActivationBaselineFoldsOrdinaryJournals(t *testing.T) {
	tests := []struct {
		name     string
		recycled bool
	}{
		{name: "base-zero"},
		{name: "recycled-marker", recycled: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
			for _, member := range members {
				if err := log.AdoptTable(member.Table); err != nil {
					t.Fatalf("AdoptTable(%s): %v", member.Name, err)
				}
			}
			if err := log.EnsureMinted(); err != nil {
				t.Fatal(err)
			}
			if test.recycled {
				if _, err := log.marker.AppendRetirement([16]byte{0x7f}); err != nil {
					t.Fatal(err)
				}
				if err := log.marker.Sync(); err != nil {
					t.Fatal(err)
				}
				header := log.marker.Header()
				if err := log.marker.Recycle(header.Epoch + 1); err != nil {
					t.Fatal(err)
				}
			}
			before := log.marker.Header()
			for i, member := range members {
				key := []byte("ordinary-" + member.Name)
				document := []byte(`{"n":` + strconv.Itoa(i+1) + `}`)
				if _, err := member.Table.Put(key, document); err != nil {
					t.Fatalf("Put(%s): %v", member.Name, err)
				}
				if member.Table.journal.Cursor() == 0 {
					t.Fatalf("%s ordinary write did not retain a journal", member.Name)
				}
			}

			if err := log.ResetDischargedForCheckpointGroupActivation(); err != nil {
				t.Fatalf("ResetDischargedForCheckpointGroupActivation: %v", err)
			}
			after := log.marker.Header()
			if test.recycled {
				if after.MarkerID == before.MarkerID || after.BaseSequence != 0 ||
					after.Epoch != 1 || after.RecycleCount != 1 {
					t.Fatalf("recycled activation marker = %+v, prior %+v", after, before)
				}
			} else if after != before {
				t.Fatalf("base-zero activation changed marker: before=%+v after=%+v",
					before, after)
			}
			for i, member := range members {
				if member.Table.journal.Cursor() != 0 {
					t.Fatalf("%s activation left journal cursor %d",
						member.Name, member.Table.journal.Cursor())
				}
				key := "ordinary-" + member.Name
				want := `{"n":` + strconv.Itoa(i+1) + `}`
				if got, ok := collectionDoc(t, member.Table, key); !ok || got != want {
					t.Fatalf("%s live row = %q,%v, want %q", member.Name, got, ok, want)
				}
			}

			// A crash after the folds but before SQL publishes its descriptor must
			// remain an ordinary generic image with the exact imported rows.
			crashImage := copyCheckpointGroupDirectory(t, dir)
			requests, files := checkpointGroupTestOpenRequests(t, crashImage)
			reopened, recoveredLog, err := OpenTablesWithTransactions(
				crashImage, TxnLogOptions{}, requests,
			)
			if err != nil {
				t.Fatalf("generic reopen after activation folds: %v", err)
			}
			for i, collection := range reopened {
				key := "ordinary-" + members[i].Name
				want := `{"n":` + strconv.Itoa(i+1) + `}`
				if got, ok := collectionDoc(t, collection, key); !ok || got != want {
					t.Fatalf("reopened %s row = %q,%v, want %q",
						members[i].Name, got, ok, want)
				}
				if err := collection.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := recoveredLog.Close(); err != nil {
				t.Fatal(err)
			}
			for _, file := range files {
				if err := file.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestCheckpointGroupActivationBaselineConditionalRefusalIsByteStable(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	for _, member := range members {
		if err := log.AdoptTable(member.Table); err != nil {
			t.Fatalf("AdoptTable(%s): %v", member.Name, err)
		}
	}
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	if _, err := members[0].Table.Put(
		[]byte("ordinary"), []byte(`{"n":1}`),
	); err != nil {
		t.Fatal(err)
	}
	header := log.marker.Header()
	prepareUnpublishedOn(
		t, members[1].Table, header.MarkerID, header.Epoch, 1,
		"conditional", `{"n":2}`,
	)
	before := checkpointGroupDirectoryBytes(t, dir)
	if err := log.ResetDischargedForCheckpointGroupActivation(); !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("conditional activation baseline = %v, want ErrCheckpointGroupCorrupt", err)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, before)
}

func TestCheckpointGroupActivationBaselineFoldFailureReopensGeneric(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	for _, member := range members {
		if err := log.AdoptTable(member.Table); err != nil {
			t.Fatalf("AdoptTable(%s): %v", member.Name, err)
		}
		if _, err := member.Table.Put(
			[]byte("ordinary-"+member.Name), []byte(`{"n":1}`),
		); err != nil {
			t.Fatalf("Put(%s): %v", member.Name, err)
		}
	}
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	beforeMarker := log.marker.Header()
	order := []*Table{members[0].Table, members[1].Table}
	sortTableSnapshotOrder(order)
	fault := storeio.NewFaultJournal(order[1].journal)
	fault.Program(storeio.JournalFaultPlan{Phase: storeio.JournalFaultENOSPCRecycle})

	err := log.ResetDischargedForCheckpointGroupActivation()
	if err == nil || !fault.Faulted() || order[1].PersistenceError() == nil ||
		!errors.Is(err, order[1].PersistenceError()) {
		t.Fatalf("activation fold fault = %v, faulted=%v", err, fault.Faulted())
	}
	if order[0].journal.Cursor() != 0 || order[1].journal.Cursor() == 0 {
		t.Fatalf("partial activation fold cursors = %d,%d, want clean/live",
			order[0].journal.Cursor(), order[1].journal.Cursor())
	}
	if after := log.marker.Header(); after != beforeMarker {
		t.Fatalf("journal fold failure changed marker: before=%+v after=%+v",
			beforeMarker, after)
	}

	// The first member may already be folded and the second member's root may
	// already be durable when its recycle fails. The unchanged generic
	// marker plus the retained second journal must still recover both rows.
	crashImage := copyCheckpointGroupDirectory(t, dir)
	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	reopened, recoveredLog, openErr := OpenTablesWithTransactions(
		crashImage, TxnLogOptions{}, requests,
	)
	if openErr != nil {
		t.Fatalf("generic reopen after activation fold fault: %v", openErr)
	}
	for i, collection := range reopened {
		key := "ordinary-" + members[i].Name
		if got, ok := collectionDoc(t, collection, key); !ok || got != `{"n":1}` {
			t.Fatalf("reopened %s row = %q,%v", members[i].Name, got, ok)
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := recoveredLog.Close(); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCheckpointGroupActivationBaselineZeroBaseIsExactNoOp(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	for _, member := range members {
		if err := log.AdoptTable(member.Table); err != nil {
			t.Fatalf("AdoptTable(%s): %v", member.Name, err)
		}
	}
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	beforeHeader := log.marker.Header()
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	if err := log.ResetDischargedForCheckpointGroupActivation(); err != nil {
		t.Fatal(err)
	}
	if after := log.marker.Header(); after != beforeHeader {
		t.Fatalf("zero-base baseline changed marker: before=%+v after=%+v",
			beforeHeader, after)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, beforeDirectory)
}

func TestCheckpointGroupActivationBaselineRefusesExistingCertificate(t *testing.T) {
	dir, _, log := newCheckpointGroupTestResources(t, "system", "user")
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	certificate, err := os.OpenFile(
		filepath.Join(dir, checkpointGroupFilename),
		os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := certificate.Close(); err != nil {
		t.Fatal(err)
	}
	before := checkpointGroupDirectoryBytes(t, dir)
	if err := log.ResetDischargedForCheckpointGroupActivation(); !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("existing-certificate baseline = %v", err)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, before)
}

func TestCheckpointGroupActivationBaselineRefusesLiveMarker(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	for _, member := range members {
		if err := log.AdoptTable(member.Table); err != nil {
			t.Fatalf("AdoptTable(%s): %v", member.Name, err)
		}
	}
	if err := log.EnsureMinted(); err != nil {
		t.Fatal(err)
	}
	if _, err := members[0].Table.Put(
		[]byte("ordinary"), []byte(`{"n":1}`),
	); err != nil {
		t.Fatal(err)
	}
	if members[0].Table.journal.Cursor() == 0 {
		t.Fatal("ordinary refusal witness did not retain a journal")
	}
	if _, err := log.marker.AppendRetirement([16]byte{0x7f}); err != nil {
		t.Fatal(err)
	}
	if err := log.marker.Sync(); err != nil {
		t.Fatal(err)
	}
	before := checkpointGroupDirectoryBytes(t, dir)
	if err := log.ResetDischargedForCheckpointGroupActivation(); !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("live-marker baseline = %v, want ErrCheckpointGroupCorrupt", err)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, before)
}

func TestCheckpointGroupActivationBaselineMintFaultsReopenGeneric(t *testing.T) {
	fault := errors.New("injected crash after activation marker removal")
	tests := []struct {
		name  string
		phase storeio.TxnMarkerFaultPhase
		hook  bool
	}{
		{name: "after-remove", hook: true},
		{name: "mint-header", phase: storeio.TxnMarkerFaultCreateHeaderWrite},
		{name: "mint-file-sync", phase: storeio.TxnMarkerFaultCreateFileSync},
		{name: "mint-directory-sync", phase: storeio.TxnMarkerFaultCreateParentDirSync},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
			for _, member := range members {
				if err := log.AdoptTable(member.Table); err != nil {
					t.Fatalf("AdoptTable(%s): %v", member.Name, err)
				}
			}
			if err := log.EnsureMinted(); err != nil {
				t.Fatal(err)
			}
			if _, err := log.marker.AppendRetirement([16]byte{0x7f}); err != nil {
				t.Fatal(err)
			}
			if err := log.marker.Sync(); err != nil {
				t.Fatal(err)
			}
			header := log.marker.Header()
			if err := log.marker.Recycle(header.Epoch + 1); err != nil {
				t.Fatal(err)
			}

			previousHook := checkpointGroupAfterActivationBaselineRemoveHook
			if test.hook {
				checkpointGroupAfterActivationBaselineRemoveHook = func(*TxnLog) error {
					return fault
				}
			} else {
				storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: test.phase})
			}
			t.Cleanup(func() {
				checkpointGroupAfterActivationBaselineRemoveHook = previousHook
				storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			})
			err := log.ResetDischargedForCheckpointGroupActivation()
			createFaulted := storeio.TxnMarkerCreateFaulted()
			checkpointGroupAfterActivationBaselineRemoveHook = previousHook
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			if !errors.Is(err, ErrCommitOutcomeUnknown) ||
				(test.hook && !errors.Is(err, fault)) {
				t.Fatalf("activation baseline fault = %v", err)
			}
			if !test.hook && !createFaulted {
				t.Fatal("activation remint fault did not fire")
			}
			if log.marker != nil || !errors.Is(log.poison, ErrCommitOutcomeUnknown) {
				t.Fatalf("faulted baseline owner = marker %v poison %v", log.marker, log.poison)
			}
			for _, member := range members {
				if !errors.Is(member.Table.PersistenceError(), ErrCommitOutcomeUnknown) {
					t.Fatalf("member %q poison = %v", member.Name, member.Table.PersistenceError())
				}
			}

			crashImage := copyCheckpointGroupDirectory(t, dir)
			requests, files := checkpointGroupTestOpenRequests(t, crashImage)
			collections, recoveredLog, openErr := OpenTablesWithTransactions(
				crashImage, TxnLogOptions{}, requests,
			)
			if openErr != nil {
				t.Fatalf("generic reopen after activation remint fault: %v", openErr)
			}
			for _, collection := range collections {
				if closeErr := collection.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			if closeErr := recoveredLog.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			for _, file := range files {
				if closeErr := file.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
			}
		})
	}
}
