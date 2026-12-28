package durable

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func copyCheckpointGroupDirectory(t testing.TB, source string) string {
	t.Helper()
	destination := t.TempDir()
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		input, err := os.Open(filepath.Join(source, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		output, err := os.OpenFile(
			filepath.Join(destination, entry.Name()),
			os.O_CREATE|os.O_EXCL|os.O_RDWR, info.Mode().Perm(),
		)
		if err == nil {
			_, err = io.Copy(output, input)
		}
		err = errors.Join(err, input.Close())
		if output != nil {
			err = errors.Join(err, output.Sync(), output.Close())
		}
		if err != nil {
			t.Fatalf("copy %q: %v", entry.Name(), err)
		}
	}
	return destination
}

func checkpointGroupDirectoryBytes(t testing.TB, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		result[entry.Name()], err = os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func requireCheckpointGroupDirectoryBytes(
	t testing.TB, dir string, want map[string][]byte,
) {
	t.Helper()
	got := checkpointGroupDirectoryBytes(t, dir)
	if len(got) != len(want) {
		t.Fatalf("directory entries changed: got %d, want %d", len(got), len(want))
	}
	for name, wantBytes := range want {
		gotBytes, ok := got[name]
		if !ok {
			t.Fatalf("directory entry %q disappeared", name)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("directory entry %q changed during rejected generic recovery", name)
		}
	}
}

func openCheckpointGroupTestCopy(
	t *testing.T, dir string,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	return openCheckpointGroupTestCopyNames(t, dir, "system", "user")
}

func openCheckpointGroupTestCopyNames(
	t *testing.T, dir string, names ...string,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	t.Helper()
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for i, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
		requests[i] = TransactionTableOpen{File: file, Options: txnTestOptions()}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("OpenTablesWithCheckpointGroup: %v", err)
	}
	t.Cleanup(func() {
		_ = group.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
	return collections, log, group
}

func closeCheckpointGroupTestHandles(
	t testing.TB,
	collections []*Table,
	log *TxnLog,
	group *CheckpointGroup,
) {
	t.Helper()
	var err error
	if group != nil {
		err = errors.Join(err, group.Close())
	}
	for _, collection := range collections {
		if collection != nil {
			err = errors.Join(err, collection.Close())
		}
	}
	if log != nil {
		err = errors.Join(err, log.Close())
	}
	if err != nil {
		t.Fatalf("close checkpoint-group test handles: %v", err)
	}
}

func checkpointGroupTestOpenRequests(
	t *testing.T, dir string,
) ([]TransactionTableOpen, []*os.File) {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for i, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
		requests[i] = TransactionTableOpen{File: file, Options: txnTestOptions()}
	}
	return requests, files
}

func (group *CheckpointGroup) clearTestPoison() {
	if group == nil {
		return
	}
	group.mu.Lock()
	group.poison = nil
	if group.log != nil {
		group.log.poison = nil
	}
	group.mu.Unlock()
}

func TestCheckpointGroupRecoveryUsesCertificateAndAbortsSuffix(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupPut(t, group, 2, members, "suffix-2")
	checkpointGroupPut(t, group, 3, members, "suffix-3")

	crashImage := copyCheckpointGroupDirectory(t, dir)
	collections, recoveredLog, reopened := openCheckpointGroupTestCopy(t, crashImage)
	if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf("reopened cuts = applied %d checkpoint %d",
			reopened.AppliedIndex(), reopened.CheckpointAppliedIndex())
	}
	for _, collection := range collections {
		if _, ok := collectionDoc(t, collection, "certified"); !ok {
			t.Fatal("certified prefix missing")
		}
		for _, key := range []string{"suffix-2", "suffix-3"} {
			if _, ok := collectionDoc(t, collection, key); ok {
				t.Fatalf("uncertified suffix %q survived recovery", key)
			}
		}
	}
	if base := recoveredLog.marker.Header().BaseSequence; base != reopened.txnBase || base != 1 {
		t.Fatalf("aborted-suffix recovery anchor = marker %d certificate %d", base, reopened.txnBase)
	}
	closeCheckpointGroupTestHandles(t, collections, recoveredLog, reopened)
	secondTables, secondLog, second := openCheckpointGroupTestCopy(t, crashImage)
	if base := secondLog.marker.Header().BaseSequence; base != second.txnBase || base != 1 {
		t.Fatalf("second aborted-suffix recovery anchor = marker %d certificate %d", base, second.txnBase)
	}
	for _, collection := range secondTables {
		for _, key := range []string{"suffix-2", "suffix-3"} {
			if _, ok := collectionDoc(t, collection, key); ok {
				t.Fatalf("uncertified suffix %q survived second recovery", key)
			}
		}
	}
	closeCheckpointGroupTestHandles(t, secondTables, secondLog, second)
}

func TestCheckpointGroupAnchoredRecoveryRecycleCrashCuts(t *testing.T) {
	for _, test := range []struct {
		name        string
		markerPlan  storeio.TxnMarkerFaultPlan
		faultPoint  checkpointGroupFaultPoint
		markerFault bool
	}{
		{
			name: "torn-marker-header",
			markerPlan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultTornRecycle,
			},
			markerFault: true,
		},
		{
			name: "marker-sync",
			markerPlan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultSyncError,
			},
			markerFault: true,
		},
		{name: "after-marker-sync", faultPoint: checkpointGroupAfterMarkerSync},
		{name: "certificate-write", faultPoint: checkpointGroupAfterCertificateWrite},
		{name: "certificate-sync", faultPoint: checkpointGroupAfterCertificateSync},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members, "certified")
			if err := group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			checkpointGroupPut(t, group, 2, members[:1], "aborted")
			damaged := copyCheckpointGroupDirectory(t, dir)
			fault := errors.New("stop anchored marker recovery")
			previousRecycleHook := checkpointGroupBeforeMarkerRecoveryRecycleHook
			previousFaultHook := checkpointGroupFaultHook
			t.Cleanup(func() {
				checkpointGroupBeforeMarkerRecoveryRecycleHook = previousRecycleHook
				checkpointGroupFaultHook = previousFaultHook
			})
			var markerFault *storeio.FaultTxnMarker
			checkpointGroupBeforeMarkerRecoveryRecycleHook = func(marker *storeio.TxnMarker) {
				if test.markerFault {
					markerFault = storeio.NewFaultTxnMarker(marker)
					markerFault.Program(test.markerPlan)
				}
			}
			checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
				if test.faultPoint != 0 && point == test.faultPoint {
					return fault
				}
				return nil
			}
			requests, files := checkpointGroupTestOpenRequests(t, damaged)
			collections, log, recovered, err := OpenTablesWithCheckpointGroup(
				damaged,
				TxnLogOptions{},
				requests,
				[]string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			checkpointGroupBeforeMarkerRecoveryRecycleHook = previousRecycleHook
			checkpointGroupFaultHook = previousFaultHook
			for _, file := range files {
				_ = file.Close()
			}
			if collections != nil || log != nil || recovered != nil || err == nil {
				t.Fatalf(
					"anchored recovery cut = tables %v log %v group %v err %v",
					collections, log, recovered, err,
				)
			}
			if test.markerFault && (markerFault == nil || !markerFault.Faulted()) {
				t.Fatal("anchored marker fault did not fire")
			}
			if !test.markerFault && !errors.Is(err, fault) {
				t.Fatalf("anchored recovery hook error = %v", err)
			}

			crashImage := copyCheckpointGroupDirectory(t, damaged)
			for attempt := 0; attempt < 2; attempt++ {
				opened, reopenedLog, reopened := openCheckpointGroupTestCopy(t, crashImage)
				if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 {
					t.Fatalf(
						"anchored retry %d cut = %d/%d",
						attempt, reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(),
					)
				}
				if base := reopenedLog.marker.Header().BaseSequence; base != 1 || base != reopened.txnBase {
					t.Fatalf(
						"anchored retry %d base = marker %d certificate %d",
						attempt, base, reopened.txnBase,
					)
				}
				for _, collection := range opened {
					if _, found := collectionDoc(t, collection, "aborted"); found {
						t.Fatalf("anchored retry %d retained aborted row", attempt)
					}
				}
				closeCheckpointGroupTestHandles(t, opened, reopenedLog, reopened)
			}
		})
	}
}

func TestCheckpointGroupCutZeroRecoveryInvalidatesAbortedMarkerSuffix(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members[:1], "aborted-cut-zero")
	damaged := copyCheckpointGroupDirectory(t, dir)

	firstTables, firstLog, first := openCheckpointGroupTestCopy(t, damaged)
	if first.AppliedIndex() != 0 || first.CheckpointAppliedIndex() != 0 ||
		firstLog.marker.Header().BaseSequence != 0 ||
		firstLog.marker.Cursor() != 0 || firstLog.marker.NextSequence() != 1 {
		t.Fatalf(
			"first cut-zero recovery = applied %d checkpoint %d base %d cursor %d next %d",
			first.AppliedIndex(), first.CheckpointAppliedIndex(),
			firstLog.marker.Header().BaseSequence, firstLog.marker.Cursor(),
			firstLog.marker.NextSequence(),
		)
	}
	if got := first.Stats().MarkerSyncs; got != 2 {
		t.Fatalf("equal-base recovery marker syncs = %d, want 2", got)
	}
	if _, found := collectionDoc(t, firstTables[0], "aborted-cut-zero"); found {
		t.Fatal("first cut-zero recovery retained aborted row")
	}
	closeCheckpointGroupTestHandles(t, firstTables, firstLog, first)

	secondTables, secondLog, second := openCheckpointGroupTestCopy(t, damaged)
	if secondLog.marker.Cursor() != 0 || secondLog.marker.NextSequence() != 1 {
		t.Fatalf(
			"second cut-zero recovery marker = cursor %d next %d",
			secondLog.marker.Cursor(), secondLog.marker.NextSequence(),
		)
	}
	if got := second.Stats().MarkerSyncs; got != 1 {
		t.Fatalf("clean equal-base recovery marker syncs = %d, want 1", got)
	}
	if _, found := collectionDoc(t, secondTables[0], "aborted-cut-zero"); found {
		t.Fatal("second cut-zero recovery resurrected aborted row")
	}
	secondMembers := []NamedTable{
		{Name: "system", Table: secondTables[0]},
		{Name: "user", Table: secondTables[1]},
	}
	checkpointGroupPut(t, second, 1, secondMembers[:1], "after-cut-zero-recovery")
	if err := second.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after cut-zero recovery: %v", err)
	}
	closeCheckpointGroupTestHandles(t, secondTables, secondLog, second)

	thirdTables, thirdLog, third := openCheckpointGroupTestCopy(t, damaged)
	if _, found := collectionDoc(t, thirdTables[0], "after-cut-zero-recovery"); !found {
		t.Fatal("post-cut-zero recovery update was not durable")
	}
	if _, found := collectionDoc(t, thirdTables[0], "aborted-cut-zero"); found {
		t.Fatal("post-cut-zero recovery reopen resurrected aborted row")
	}
	closeCheckpointGroupTestHandles(t, thirdTables, thirdLog, third)
}

func TestCheckpointGroupCutZeroRecoveryInvalidationCrashCuts(t *testing.T) {
	for _, test := range []struct {
		name string
		plan storeio.TxnMarkerFaultPlan
	}{
		{
			name: "invalidation-write",
			plan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultRecoveryInvalidateError,
			},
		},
		{
			name: "torn-invalidation",
			plan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultTornRecoveryInvalidate,
			},
		},
		{
			name: "invalidation-sync",
			plan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultSyncError, SyncIndex: 0,
			},
		},
		{
			name: "torn-successor-header",
			plan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultTornRecycle,
			},
		},
		{
			name: "successor-header-sync",
			plan: storeio.TxnMarkerFaultPlan{
				Phase: storeio.TxnMarkerFaultSyncError, SyncIndex: 1,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members[:1], "aborted-cut-zero")
			damaged := copyCheckpointGroupDirectory(t, dir)
			previousHook := checkpointGroupBeforeMarkerRecoveryRecycleHook
			t.Cleanup(func() {
				checkpointGroupBeforeMarkerRecoveryRecycleHook = previousHook
			})
			var markerFault *storeio.FaultTxnMarker
			checkpointGroupBeforeMarkerRecoveryRecycleHook = func(marker *storeio.TxnMarker) {
				markerFault = storeio.NewFaultTxnMarker(marker)
				markerFault.Program(test.plan)
			}
			requests, files := checkpointGroupTestOpenRequests(t, damaged)
			collections, log, recovered, err := OpenTablesWithCheckpointGroup(
				damaged,
				TxnLogOptions{},
				requests,
				[]string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			checkpointGroupBeforeMarkerRecoveryRecycleHook = previousHook
			for _, file := range files {
				_ = file.Close()
			}
			if collections != nil || log != nil || recovered != nil || err == nil ||
				markerFault == nil || !markerFault.Faulted() {
				t.Fatalf(
					"cut-zero invalidation fault = tables %v log %v group %v faulted %v err %v",
					collections, log, recovered,
					markerFault != nil && markerFault.Faulted(), err,
				)
			}

			crashImage := copyCheckpointGroupDirectory(t, damaged)
			firstTables, firstLog, first := openCheckpointGroupTestCopy(t, crashImage)
			if first.AppliedIndex() != 0 || first.CheckpointAppliedIndex() != 0 ||
				firstLog.marker.Cursor() != 0 || firstLog.marker.NextSequence() != 1 {
				t.Fatalf(
					"cut-zero retry = applied %d checkpoint %d cursor %d next %d",
					first.AppliedIndex(), first.CheckpointAppliedIndex(),
					firstLog.marker.Cursor(), firstLog.marker.NextSequence(),
				)
			}
			if _, found := collectionDoc(t, firstTables[0], "aborted-cut-zero"); found {
				t.Fatal("cut-zero retry retained aborted row")
			}
			closeCheckpointGroupTestHandles(t, firstTables, firstLog, first)

			secondTables, secondLog, second := openCheckpointGroupTestCopy(t, crashImage)
			if _, found := collectionDoc(t, secondTables[0], "aborted-cut-zero"); found {
				t.Fatal("second cut-zero retry resurrected aborted row")
			}
			secondMembers := []NamedTable{
				{Name: "system", Table: secondTables[0]},
				{Name: "user", Table: secondTables[1]},
			}
			checkpointGroupPut(t, second, 1, secondMembers[:1], "after-cut-zero-retry")
			if err := second.Checkpoint(); err != nil {
				t.Fatalf("checkpoint after cut-zero retry: %v", err)
			}
			closeCheckpointGroupTestHandles(t, secondTables, secondLog, second)

			thirdTables, thirdLog, third := openCheckpointGroupTestCopy(t, crashImage)
			if _, found := collectionDoc(t, thirdTables[0], "after-cut-zero-retry"); !found {
				t.Fatal("post-crash cut-zero update was not durable")
			}
			closeCheckpointGroupTestHandles(t, thirdTables, thirdLog, third)
		})
	}
}

func TestCheckpointGroupLiveMarkerSyncFaultPoisonsSplitOwner(t *testing.T) {
	dir, members, log, group := checkpointGroupTestStoreWithMarkerCapacity(
		t, 8, uint64(storeio.TxnMarkerMinSectorSize),
	)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if log.marker.Cursor() != log.marker.Header().Capacity {
		t.Fatalf(
			"marker-sync fixture cursor = %d/%d",
			log.marker.Cursor(), log.marker.Header().Capacity,
		)
	}
	beforeCertificate, err := os.ReadFile(filepath.Join(dir, checkpointGroupFilename))
	if err != nil {
		t.Fatal(err)
	}
	beforeHeader := log.marker.Header()
	beforeStats := group.Stats()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()

	fault := errors.New("stop after live marker sync")
	previousHook := checkpointGroupFaultHook
	t.Cleanup(func() { checkpointGroupFaultHook = previousHook })
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterMarkerSync {
			return fault
		}
		return nil
	}
	called := false
	err = group.Update(2, members[:1], defaultTxnLimits(), func(batch *DatabaseBatch) error {
		called = true
		write, collectionErr := batch.Table("system")
		if collectionErr != nil {
			return collectionErr
		}
		return write.Put([]byte("must-not-publish"), []byte(`{"n":2}`))
	})
	checkpointGroupFaultHook = previousHook
	if !called || !errors.Is(err, fault) || !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("live marker-sync fault = called %v, err %v", called, err)
	}
	afterHeader := log.marker.Header()
	if afterHeader.MarkerID != beforeHeader.MarkerID ||
		afterHeader.Epoch != beforeHeader.Epoch+1 ||
		afterHeader.RecycleCount != beforeHeader.RecycleCount+1 ||
		afterHeader.BaseSequence != beforeOwner.txnHighWater || log.marker.Cursor() != 0 {
		t.Fatalf("live marker-sync successor = before %+v after %+v cursor %d",
			beforeHeader, afterHeader, log.marker.Cursor())
	}
	afterCertificate, readErr := os.ReadFile(filepath.Join(dir, checkpointGroupFilename))
	if readErr != nil || !bytes.Equal(afterCertificate, beforeCertificate) {
		t.Fatalf("live marker-sync fault changed certificate: %v", readErr)
	}
	afterStats := group.Stats()
	if afterStats.MarkerSyncs != beforeStats.MarkerSyncs+1 ||
		afterStats.CertificateSyncs != beforeStats.CertificateSyncs {
		t.Fatalf("live marker-sync stats = before %+v after %+v", beforeStats, afterStats)
	}
	group.mu.Lock()
	afterOwner := group.certificateLocked()
	ownerPoison := group.poison
	logPoison := group.log.poison
	group.mu.Unlock()
	if afterOwner.sequence != beforeOwner.sequence ||
		!equalCheckpointGroupCertificateBody(afterOwner, beforeOwner) ||
		!errors.Is(ownerPoison, ErrCommitOutcomeUnknown) ||
		!errors.Is(logPoison, ErrCommitOutcomeUnknown) {
		t.Fatalf(
			"live marker-sync owner = before %+v after %+v poison %v/%v",
			beforeOwner, afterOwner, ownerPoison, logPoison,
		)
	}
	if _, found := collectionDoc(t, members[0].Table, "must-not-publish"); found {
		t.Fatal("live marker-sync fault published the requested update")
	}
	if err := group.Update(2, members[:1], defaultTxnLimits(), func(*DatabaseBatch) error {
		return nil
	}); !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("poisoned live marker-sync owner accepted another update: %v", err)
	}

	crashImage := copyCheckpointGroupDirectory(t, dir)
	opened, reopenedLog, reopened := openCheckpointGroupTestCopy(t, crashImage)
	if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 ||
		reopenedLog.marker.Header().BaseSequence != 1 {
		t.Fatalf(
			"live marker-sync recovery = applied %d checkpoint %d base %d",
			reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(),
			reopenedLog.marker.Header().BaseSequence,
		)
	}
	for _, collection := range opened {
		if _, found := collectionDoc(t, collection, "certified"); !found {
			t.Fatal("live marker-sync recovery lost certified row")
		}
		if _, found := collectionDoc(t, collection, "must-not-publish"); found {
			t.Fatal("live marker-sync recovery retained refused row")
		}
	}
}

func TestCheckpointGroupCertificateDoesNotDependOnMarkerDecisionSync(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")

	fault := errors.New("stop after certificate sync")
	previousHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterCertificateSync {
			return fault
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
	markerPath := filepath.Join(crashImage, txnMarkerFilename)
	marker, err := os.OpenFile(markerPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	info, err := marker.Stat()
	if err == nil {
		region := make([]byte, info.Size()-2*storeio.TxnMarkerHeaderSize)
		_, err = marker.WriteAt(region, 2*storeio.TxnMarkerHeaderSize)
	}
	err = errors.Join(err, marker.Sync(), marker.Close())
	if err != nil {
		t.Fatalf("erase marker implementation log: %v", err)
	}

	collections, recoveredLog, reopened := openCheckpointGroupTestCopy(t, crashImage)
	if reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf("checkpoint cut = %d, want 1", reopened.CheckpointAppliedIndex())
	}
	for _, collection := range collections {
		if _, ok := collectionDoc(t, collection, "certified"); !ok {
			t.Fatal("certificate-authorized journal prepare was not replayed")
		}
	}
	if base := recoveredLog.marker.Header().BaseSequence; base != reopened.txnBase || base != 1 {
		t.Fatalf("erased-prefix recovery anchor = marker %d certificate %d", base, reopened.txnBase)
	}
	closeCheckpointGroupTestHandles(t, collections, recoveredLog, reopened)
	secondTables, secondLog, second := openCheckpointGroupTestCopy(t, crashImage)
	if base := secondLog.marker.Header().BaseSequence; base != second.txnBase || base != 1 {
		t.Fatalf("second erased-prefix recovery anchor = marker %d certificate %d", base, second.txnBase)
	}
	for _, collection := range secondTables {
		if _, ok := collectionDoc(t, collection, "certified"); !ok {
			t.Fatal("certificate-authorized row missing after second recovery")
		}
	}
	closeCheckpointGroupTestHandles(t, secondTables, secondLog, second)
}

func TestCheckpointGroupRejectsNonContiguousSurvivingMarkerPrefix(t *testing.T) {
	_, named, log, _ := newCheckpointGroupTestStore(t, 8)
	members, err := CheckpointGroupOptions{}.orderedMembers(named)
	if err != nil {
		t.Fatal(err)
	}
	log.commitMu.Lock()
	_, err = log.marker.AppendDecision(2, []storeio.TxnTableRef{{
		StoreID: members[0].storeID, JournalID: members[0].journalID,
		PreparedGeneration: 1,
	}})
	var decisions *storeio.TxnDecisions
	if err == nil {
		decisions, err = log.rescanMarker()
	}
	log.commitMu.Unlock()
	if err != nil {
		t.Fatalf("build marker prefix: %v", err)
	}
	if err := validateCheckpointMarkerRecords(decisions, 0, members); !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("non-contiguous marker prefix = %v", err)
	}
}

func TestCheckpointGroupRecoveryRepairsMissingOrTornMarker(t *testing.T) {
	for _, test := range []struct {
		name   string
		damage func(*testing.T, string)
	}{
		{
			name: "missing",
			damage: func(t *testing.T, path string) {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "torn-headers",
			damage: func(t *testing.T, path string) {
				file, err := os.OpenFile(path, os.O_RDWR, 0)
				if err == nil {
					_, err = file.WriteAt(
						make([]byte, 2*storeio.TxnMarkerHeaderSize), 0,
					)
				}
				if file != nil {
					err = errors.Join(err, file.Sync(), file.Close())
				}
				if err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members, "certified")
			group.mu.Lock()
			wantMarkerID := group.markerID
			wantMarkerEpoch := group.markerEpoch + 1
			wantBaseSequence := group.txn
			group.mu.Unlock()
			fault := errors.New("stop after certificate sync")
			previousHook := checkpointGroupFaultHook
			checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
				if point == checkpointGroupAfterCertificateSync {
					return fault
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
			test.damage(t, filepath.Join(crashImage, txnMarkerFilename))
			collections, recoveredLog, reopened := openCheckpointGroupTestCopy(t, crashImage)
			if reopened.CheckpointAppliedIndex() != 1 {
				t.Fatalf("repaired checkpoint cut = %d", reopened.CheckpointAppliedIndex())
			}
			header := recoveredLog.marker.Header()
			if header.MarkerID != wantMarkerID || header.Epoch != wantMarkerEpoch ||
				header.BaseSequence != wantBaseSequence {
				t.Fatalf("anchored replacement marker = %+v, want id %x epoch %d base %d",
					header, wantMarkerID, wantMarkerEpoch, wantBaseSequence)
			}
			for _, collection := range collections {
				if _, ok := collectionDoc(t, collection, "certified"); !ok {
					t.Fatal("certificate-authorized prepare was not replayed")
				}
			}
			if info, statErr := os.Stat(filepath.Join(crashImage, txnMarkerFilename)); statErr != nil || !info.Mode().IsRegular() {
				t.Fatalf("replacement marker = %v, %v", info, statErr)
			}
			closeCheckpointGroupTestHandles(t, collections, recoveredLog, reopened)

			secondTables, _, second := openCheckpointGroupTestCopy(t, crashImage)
			secondMembers := make([]NamedTable, len(secondTables))
			for index, collection := range secondTables {
				secondMembers[index] = NamedTable{
					Name: []string{"system", "user"}[index], Table: collection,
				}
			}
			checkpointGroupPut(t, second, 2, secondMembers, "after-repair")
			if err := second.Checkpoint(); err != nil {
				t.Fatalf("checkpoint after second reopen: %v", err)
			}
		})
	}
}
