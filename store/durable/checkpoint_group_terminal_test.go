package durable

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointGroupMarkerBaseSequenceMismatchFailsBeforeMemberReplay(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*storeio.TxnMarkerHeader)
	}{
		{
			name: "aligned-terminal",
			mutate: func(header *storeio.TxnMarkerHeader) {
				header.BaseSequence = math.MaxUint64
			},
		},
		{
			name: "transitional-terminal",
			mutate: func(header *storeio.TxnMarkerHeader) {
				header.Epoch++
				header.RecycleCount++
				header.BaseSequence = math.MaxUint64
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, _, _, _ := newCheckpointGroupTestStore(t, 8)
			crashImage := copyCheckpointGroupDirectory(t, dir)
			checkpointGroupTestRewriteMarkerHeader(t, crashImage, test.mutate)
			beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)
			requests, files := checkpointGroupTestOpenRequests(t, crashImage)
			collections, log, group, err := OpenTablesWithCheckpointGroup(
				crashImage,
				TxnLogOptions{},
				requests,
				[]string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			for _, file := range files {
				_ = file.Close()
			}
			if collections != nil || log != nil || group != nil ||
				!errors.Is(err, ErrCheckpointGroupCorrupt) {
				t.Fatalf(
					"marker base mismatch = tables %v log %v group %v err %v",
					collections, log, group, err,
				)
			}
			requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
		})
	}
}

func TestCheckpointGroupLiveMarkerBaseMismatchRefusesBeforeCallback(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	group.mu.Lock()
	originalBase := group.txnBase
	group.txnBase++
	group.mu.Unlock()
	t.Cleanup(func() {
		group.mu.Lock()
		group.txnBase = originalBase
		group.mu.Unlock()
	})
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := log.marker.Header()
	beforeCursor := log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()
	called := false
	err := group.Update(1, members[:1], defaultTxnLimits(), func(*DatabaseBatch) error {
		called = true
		return nil
	})
	if called || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("live marker base mismatch = called %v, err %v", called, err)
	}
	checkpointGroupTestRequireUnchangedOwner(
		t, dir, group, beforeDirectory, beforeStats,
		beforeHeader, beforeCursor, beforeOwner,
	)
}

func TestCheckpointGroupLiveMarkerSequenceMismatchRefusesBeforeCallback(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	log.commitMu.Lock()
	retired := [16]byte{0xa5}
	if _, err := log.marker.AppendRetirement(retired); err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	if err := log.marker.Sync(); err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	log.commitMu.Unlock()
	if log.marker.Header().BaseSequence != group.txnBase ||
		log.marker.NextSequence() != group.txn+2 {
		t.Fatalf(
			"marker sequence mismatch fixture = base %d/%d next %d txn %d",
			log.marker.Header().BaseSequence, group.txnBase,
			log.marker.NextSequence(), group.txn,
		)
	}
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := log.marker.Header()
	beforeCursor := log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()
	called := false
	err := group.Update(1, members[:1], defaultTxnLimits(), func(*DatabaseBatch) error {
		called = true
		return nil
	})
	if called || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("live marker sequence mismatch = called %v, err %v", called, err)
	}
	checkpointGroupTestRequireUnchangedOwner(
		t, dir, group, beforeDirectory, beforeStats,
		beforeHeader, beforeCursor, beforeOwner,
	)
}

func TestCheckpointGroupLastLiveTransactionReopensReadOnly(t *testing.T) {
	dir, _, _, _ := newCheckpointGroupTestStore(t, 8)
	crashImage := copyCheckpointGroupDirectory(t, dir)
	checkpointGroupTestRewriteSingleDiskCertificate(
		t,
		crashImage,
		func(certificate *checkpointGroupCertificate) {
			certificate.txnBase = math.MaxUint64 - 2
			certificate.txnHighWater = math.MaxUint64 - 2
		},
	)
	checkpointGroupTestRewriteMarkerHeader(
		t,
		crashImage,
		func(header *storeio.TxnMarkerHeader) {
			header.BaseSequence = math.MaxUint64 - 2
		},
	)
	collections, log, group := openCheckpointGroupTestCopy(t, crashImage)
	members := []NamedTable{
		{Name: "system", Table: collections[0]},
		{Name: "user", Table: collections[1]},
	}
	checkpointGroupPut(t, group, 1, members[:1], "last-live-transaction")
	if got := log.marker.NextSequence(); got != math.MaxUint64 {
		t.Fatalf("last live transaction next marker DCSN = %d", got)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("certify last live transaction: %v", err)
	}
	if got := group.CheckpointAppliedIndex(); got != 1 {
		t.Fatalf("last live certified applied = %d", got)
	}
	group.mu.Lock()
	certified := group.certificateLocked()
	group.mu.Unlock()
	if certified.txnHighWater != math.MaxUint64-1 {
		t.Fatalf("last live certified transaction = %d", certified.txnHighWater)
	}
	closeCheckpointGroupTestHandles(t, collections, log, group)
	checkpointGroupTestRequireTerminalReopenSucceeds(t, crashImage)
}

func TestCheckpointGroupAlignedTerminalRecoveryCleansUncertifiedSuffixOnce(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupPut(t, group, 2, members[:1], "uncertified")
	checkpointGroupTestRewriteCertificateSequences(
		t, group, math.MaxUint64-1, math.MaxUint64,
	)
	crashImage := copyCheckpointGroupDirectory(t, dir)
	markerPath := filepath.Join(crashImage, txnMarkerFilename)
	certificatePath := filepath.Join(crashImage, checkpointGroupFilename)
	markerBefore, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatal(err)
	}
	certificateBefore, err := os.ReadFile(certificatePath)
	if err != nil {
		t.Fatal(err)
	}
	directoryBefore := checkpointGroupDirectoryBytes(t, crashImage)

	collections, log, reopened := openCheckpointGroupTestCopy(t, crashImage)
	if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf(
			"terminal suffix cleanup cut = %d/%d",
			reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(),
		)
	}
	for _, collection := range collections {
		if collection.journal == nil || collection.journal.Cursor() != 0 {
			t.Fatal("terminal suffix cleanup retained a participant journal")
		}
		if _, found := collectionDoc(t, collection, "certified"); !found {
			t.Fatal("terminal suffix cleanup lost the certified prefix")
		}
	}
	if _, found := collectionDoc(t, collections[0], "uncertified"); found {
		t.Fatal("terminal suffix cleanup retained the uncertified row")
	}
	markerAfter, markerErr := os.ReadFile(markerPath)
	certificateAfter, certificateErr := os.ReadFile(certificatePath)
	if markerErr != nil || certificateErr != nil ||
		!bytes.Equal(markerAfter, markerBefore) ||
		!bytes.Equal(certificateAfter, certificateBefore) {
		t.Fatalf(
			"terminal suffix cleanup rewrote marker/certificate: marker %v certificate %v",
			markerErr, certificateErr,
		)
	}
	directoryAfter := checkpointGroupDirectoryBytes(t, crashImage)
	if bytes.Equal(
		directoryAfter[filepath.Base(RecoveryJournalPath(collections[0].file.Name()))],
		directoryBefore[filepath.Base(RecoveryJournalPath(collections[0].file.Name()))],
	) {
		t.Fatal("terminal suffix cleanup did not fold the dirty participant journal")
	}
	closeCheckpointGroupTestHandles(t, collections, log, reopened)
	checkpointGroupTestRequireTerminalReopenSucceeds(t, crashImage)
}

func TestCheckpointGroupTerminalMarkerCounterRecoveryCleansSuffixReadOnly(t *testing.T) {
	for _, test := range []struct {
		name               string
		stageTerminalEpoch bool
		mutateCertificate  func(*checkpointGroupCertificate)
		mutateHeader       func(*storeio.TxnMarkerHeader)
	}{
		{
			name:               "epoch",
			stageTerminalEpoch: true,
		},
		{
			name: "recycle-count",
			mutateHeader: func(header *storeio.TxnMarkerHeader) {
				header.RecycleCount = math.MaxUint64
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, log, group := newCheckpointGroupTestStore(t, 8)
			if test.stageTerminalEpoch {
				checkpointGroupTestStageUncertifiedAtMarkerEpoch(
					t, dir, members, log, group, math.MaxUint64,
					"uncertified-terminal-marker",
				)
			} else {
				checkpointGroupPut(
					t, group, 1, members[:1], "uncertified-terminal-marker",
				)
			}
			crashImage := copyCheckpointGroupDirectory(t, dir)
			if !test.stageTerminalEpoch && test.mutateCertificate != nil {
				checkpointGroupTestRewriteSingleDiskCertificate(
					t, crashImage, test.mutateCertificate,
				)
			}
			if !test.stageTerminalEpoch {
				checkpointGroupTestRewriteMarkerHeader(t, crashImage, test.mutateHeader)
			}
			markerPath := filepath.Join(crashImage, txnMarkerFilename)
			certificatePath := filepath.Join(crashImage, checkpointGroupFilename)
			markerBefore, err := os.ReadFile(markerPath)
			if err != nil {
				t.Fatal(err)
			}
			certificateBefore, err := os.ReadFile(certificatePath)
			if err != nil {
				t.Fatal(err)
			}

			collections, log, reopened := openCheckpointGroupTestCopy(t, crashImage)
			if reopened.AppliedIndex() != 0 || reopened.CheckpointAppliedIndex() != 0 {
				t.Fatalf(
					"terminal marker suffix cut = %d/%d",
					reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(),
				)
			}
			for _, collection := range collections {
				if collection.journal == nil || collection.journal.Cursor() != 0 {
					t.Fatal("terminal marker suffix retained a participant journal")
				}
			}
			if _, found := collectionDoc(
				t, collections[0], "uncertified-terminal-marker",
			); found {
				t.Fatal("terminal marker suffix retained an uncertified row")
			}
			markerAfter, markerErr := os.ReadFile(markerPath)
			certificateAfter, certificateErr := os.ReadFile(certificatePath)
			if markerErr != nil || certificateErr != nil ||
				!bytes.Equal(markerAfter, markerBefore) ||
				!bytes.Equal(certificateAfter, certificateBefore) {
				t.Fatalf(
					"terminal marker suffix rewrote marker/certificate: marker %v certificate %v",
					markerErr, certificateErr,
				)
			}
			closeCheckpointGroupTestHandles(t, collections, log, reopened)
			checkpointGroupTestRequireTerminalReopenSucceeds(t, crashImage)
		})
	}
}

func checkpointGroupTestStageUncertifiedAtMarkerEpoch(
	t testing.TB,
	dir string,
	members []NamedTable,
	log *TxnLog,
	group *CheckpointGroup,
	epoch uint64,
	key string,
) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	checkpointGroupTestRewriteSingleDiskCertificate(
		t,
		dir,
		func(certificate *checkpointGroupCertificate) {
			certificate.markerEpoch = epoch
		},
	)
	log.commitMu.Lock()
	if err := log.marker.Close(); err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	checkpointGroupTestRewriteMarkerHeader(
		t,
		dir,
		func(header *storeio.TxnMarkerHeader) {
			header.Epoch = epoch
		},
	)
	marker, _, err := storeio.OpenTxnMarker(
		filepath.Join(dir, txnMarkerFilename),
		storeio.TxnMarkerOptions{
			Capacity: log.opts.Capacity, SealedCapacity: log.opts.SealedCapacity,
		},
	)
	if err != nil {
		log.commitMu.Unlock()
		t.Fatal(err)
	}
	log.marker = marker
	group.markerEpoch = epoch
	log.commitMu.Unlock()

	write := members[0].Table.newOwnedWriteBatch(1)
	defer closeDurableWriteBatches([]*WriteBatch{write})
	if err := write.Put([]byte(key), []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := group.commitTransitionLocked(
		1,
		1,
		members[:1],
		writeBatchIndex{members: members[:1], batches: []*WriteBatch{write}},
		TxnLimits{MaxTables: 1, MaxDocuments: 1, MaxBytes: 1 << 20},
	); err != nil {
		t.Fatal(err)
	}
	group.txn = 1
	group.applied = 1
	group.updates.Add(1)
	log.commitMu.Lock()
	err = log.marker.Sync()
	log.commitMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointGroupAlignedTerminalRecoveryFoldsCertifiedSuffixOnce(t *testing.T) {
	dir, _, _, _ := newCheckpointGroupTestStore(t, 8)
	crashImage := copyCheckpointGroupDirectory(t, dir)
	checkpointGroupTestRewriteSingleDiskCertificate(
		t,
		crashImage,
		func(certificate *checkpointGroupCertificate) {
			certificate.txnBase = math.MaxUint64 - 2
			certificate.txnHighWater = math.MaxUint64 - 2
		},
	)
	checkpointGroupTestRewriteMarkerHeader(
		t,
		crashImage,
		func(header *storeio.TxnMarkerHeader) {
			header.BaseSequence = math.MaxUint64 - 2
		},
	)
	collections, log, group := openCheckpointGroupTestCopy(t, crashImage)
	members := []NamedTable{
		{Name: "system", Table: collections[0]},
		{Name: "user", Table: collections[1]},
	}
	checkpointGroupPut(t, group, 1, members[:1], "certified-terminal")
	fault := errors.New("stop after terminal certificate sync")
	previousHook := checkpointGroupFaultHook
	t.Cleanup(func() { checkpointGroupFaultHook = previousHook })
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterCertificateSync {
			return fault
		}
		return nil
	}
	err := group.Checkpoint()
	checkpointGroupFaultHook = previousHook
	if !errors.Is(err, fault) {
		t.Fatalf("terminal certified-prefix fault = %v", err)
	}
	damaged := copyCheckpointGroupDirectory(t, crashImage)
	group.clearTestPoison()
	closeCheckpointGroupTestHandles(t, collections, log, group)

	markerPath := filepath.Join(damaged, txnMarkerFilename)
	certificatePath := filepath.Join(damaged, checkpointGroupFilename)
	markerBefore, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatal(err)
	}
	certificateBefore, err := os.ReadFile(certificatePath)
	if err != nil {
		t.Fatal(err)
	}
	recoveredTables, recoveredLog, recovered := openCheckpointGroupTestCopy(t, damaged)
	if recovered.txn != math.MaxUint64-1 || recovered.CheckpointAppliedIndex() != 1 {
		t.Fatalf(
			"terminal certified-prefix cut = txn %d applied %d",
			recovered.txn, recovered.CheckpointAppliedIndex(),
		)
	}
	if _, found := collectionDoc(t, recoveredTables[0], "certified-terminal"); !found {
		t.Fatal("terminal recovery lost the certified-but-unfolded row")
	}
	for _, collection := range recoveredTables {
		if collection.journal == nil || collection.journal.Cursor() != 0 {
			t.Fatal("terminal recovery retained a certified participant journal")
		}
	}
	markerAfter, markerErr := os.ReadFile(markerPath)
	certificateAfter, certificateErr := os.ReadFile(certificatePath)
	if markerErr != nil || certificateErr != nil ||
		!bytes.Equal(markerAfter, markerBefore) ||
		!bytes.Equal(certificateAfter, certificateBefore) {
		t.Fatalf(
			"terminal certified-prefix recovery rewrote marker/certificate: marker %v certificate %v",
			markerErr, certificateErr,
		)
	}
	closeCheckpointGroupTestHandles(t, recoveredTables, recoveredLog, recovered)
	checkpointGroupTestRequireTerminalReopenSucceeds(t, damaged)
}
