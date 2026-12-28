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

func corruptNewestCheckpointGroupCertificateSlot(t testing.TB, dir string) {
	t.Helper()
	path := filepath.Join(dir, checkpointGroupFilename)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	newestSlot := -1
	var newestSequence uint64
	for slot := 0; slot < checkpointGroupSlots; slot++ {
		start := slot * checkpointGroupSlotBytes
		certificate, decodeErr := decodeCheckpointGroupCertificate(
			data[start : start+checkpointGroupSlotBytes],
		)
		if decodeErr == nil && (newestSlot < 0 || certificate.sequence > newestSequence) {
			newestSlot = slot
			newestSequence = certificate.sequence
		}
	}
	if newestSlot < 0 {
		t.Fatal("no valid certificate slot to tear")
	}
	data[newestSlot*checkpointGroupSlotBytes] ^= 0x80
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointGroupMarkerRepairCrashCutsReopenTwiceAndAdvance(t *testing.T) {
	for _, test := range []struct {
		name                      string
		capturePoint              checkpointGroupFaultPoint
		captureAfterMarker        bool
		tearNewCertificate        bool
		selectedRepairCertificate bool
	}{
		{
			name: "anchored-marker-before-certificate", captureAfterMarker: true,
		},
		{
			name:                      "full-certificate-write-before-sync",
			capturePoint:              checkpointGroupAfterCertificateWrite,
			selectedRepairCertificate: true,
		},
		{
			name:               "torn-certificate-write-before-sync",
			capturePoint:       checkpointGroupAfterCertificateWrite,
			tearNewCertificate: true,
		},
		{
			name:                      "after-certificate-sync",
			capturePoint:              checkpointGroupAfterCertificateSync,
			selectedRepairCertificate: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members, "certified")
			if err := group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			group.mu.Lock()
			wantMarkerID := group.markerID
			group.mu.Unlock()

			damaged := copyCheckpointGroupDirectory(t, dir)
			if err := os.Remove(filepath.Join(damaged, txnMarkerFilename)); err != nil {
				t.Fatal(err)
			}
			var crashImage string
			fault := errors.New("stop marker repair recovery")
			previousMintHook := databaseTxnAfterMintHook
			previousCheckpointHook := checkpointGroupFaultHook
			defer func() {
				databaseTxnAfterMintHook = previousMintHook
				checkpointGroupFaultHook = previousCheckpointHook
			}()
			if test.captureAfterMarker {
				databaseTxnAfterMintHook = func(*TxnLog) {
					if crashImage == "" {
						crashImage = copyCheckpointGroupDirectory(t, damaged)
					}
				}
			}
			checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
				if test.captureAfterMarker {
					if point == checkpointGroupAfterCertificateWrite {
						return fault
					}
					return nil
				}
				if point == test.capturePoint {
					crashImage = copyCheckpointGroupDirectory(t, damaged)
					return fault
				}
				return nil
			}

			requests, files := checkpointGroupTestOpenRequests(t, damaged)
			collections, log, recovered, err := OpenTablesWithCheckpointGroup(
				damaged, TxnLogOptions{}, requests, []string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			databaseTxnAfterMintHook = previousMintHook
			checkpointGroupFaultHook = previousCheckpointHook
			if recovered != nil || log != nil || collections != nil || !errors.Is(err, fault) {
				t.Fatalf("faulted marker repair = tables %v log %v group %v err %v",
					collections, log, recovered, err)
			}
			for _, file := range files {
				_ = file.Close()
			}
			if crashImage == "" {
				t.Fatal("marker repair crash image was not captured")
			}
			if test.tearNewCertificate {
				corruptNewestCheckpointGroupCertificateSlot(t, crashImage)
			}
			anchoredMarker, _, err := storeio.OpenTxnMarker(
				filepath.Join(crashImage, txnMarkerFilename), storeio.TxnMarkerOptions{},
			)
			if err != nil {
				t.Fatalf("open anchored crash marker: %v", err)
			}
			anchoredHeader := anchoredMarker.Header()
			if err := anchoredMarker.Close(); err != nil {
				t.Fatal(err)
			}
			if anchoredHeader.MarkerID != wantMarkerID ||
				anchoredHeader.BaseSequence != 1 || anchoredHeader.RecycleCount != 1 {
				t.Fatalf("anchored crash marker = %+v", anchoredHeader)
			}
			wantFirstEpoch := anchoredHeader.Epoch
			wantFirstRecycleCount := anchoredHeader.RecycleCount
			if test.selectedRepairCertificate {
				wantFirstEpoch++
				wantFirstRecycleCount++
			}

			firstTables, firstLog, first := openCheckpointGroupTestCopy(t, crashImage)
			if first.AppliedIndex() != 1 || first.CheckpointAppliedIndex() != 1 {
				t.Fatalf("first crash reopen cut = %d/%d",
					first.AppliedIndex(), first.CheckpointAppliedIndex())
			}
			firstHeader := firstLog.marker.Header()
			if firstHeader.MarkerID != wantMarkerID ||
				firstHeader.Epoch != wantFirstEpoch || firstHeader.BaseSequence != 1 ||
				firstHeader.RecycleCount != wantFirstRecycleCount {
				t.Fatalf("first crash reopen marker = %+v, anchored %+v",
					firstHeader, anchoredHeader)
			}
			closeCheckpointGroupTestHandles(t, firstTables, firstLog, first)

			secondTables, _, second := openCheckpointGroupTestCopy(t, crashImage)
			secondMembers := []NamedTable{
				{Name: "system", Table: secondTables[0]},
				{Name: "user", Table: secondTables[1]},
			}
			checkpointGroupPut(t, second, 2, secondMembers, "after-crash-repair")
			if err := second.Checkpoint(); err != nil {
				t.Fatalf("checkpoint after second crash reopen: %v", err)
			}
			for _, collection := range secondTables {
				if _, found := collectionDoc(t, collection, "after-crash-repair"); !found {
					t.Fatal("post-repair update is missing")
				}
			}
		})
	}
}

func TestCheckpointGroupMarkerRepairExhaustionDoesNotUnlinkMarker(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*checkpointGroupCertificate)
	}{
		{
			name: "certificate-sequence",
			mutate: func(certificate *checkpointGroupCertificate) {
				certificate.sequence = math.MaxUint64
				certificate.markerID[0] ^= 0xff
			},
		},
		{
			name: "marker-epoch",
			mutate: func(certificate *checkpointGroupCertificate) {
				certificate.markerEpoch = math.MaxUint64
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members, "certified")
			if err := group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			checkpointGroupPut(t, group, 2, members[:1], "uncertified-dirty")
			crashImage := copyCheckpointGroupDirectory(t, dir)

			certificatePath := filepath.Join(crashImage, checkpointGroupFilename)
			raw, err := os.ReadFile(certificatePath)
			if err != nil {
				t.Fatal(err)
			}
			var selected checkpointGroupCertificate
			for slot := 0; slot < checkpointGroupSlots; slot++ {
				start := slot * checkpointGroupSlotBytes
				candidate, decodeErr := decodeCheckpointGroupCertificate(
					raw[start : start+checkpointGroupSlotBytes],
				)
				if decodeErr == nil && candidate.sequence > selected.sequence {
					selected = candidate
				}
			}
			if selected.sequence == 0 {
				t.Fatal("test certificate has no valid slot")
			}
			test.mutate(&selected)
			encoded, err := encodeCheckpointGroupCertificate(selected)
			if err != nil {
				t.Fatal(err)
			}
			clear(raw)
			start := int(selected.sequence%checkpointGroupSlots) * checkpointGroupSlotBytes
			copy(raw[start:start+checkpointGroupSlotBytes], encoded)
			if err := os.WriteFile(certificatePath, raw, 0o600); err != nil {
				t.Fatal(err)
			}

			markerPath := filepath.Join(crashImage, txnMarkerFilename)
			markerBefore, err := os.ReadFile(markerPath)
			if err != nil {
				t.Fatal(err)
			}
			beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)
			requests, files := checkpointGroupTestOpenRequests(t, crashImage)
			collections, log, reopened, err := OpenTablesWithCheckpointGroup(
				crashImage, TxnLogOptions{}, requests, []string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			if collections != nil || log != nil || reopened != nil ||
				!errors.Is(err, ErrCheckpointGroupSequence) {
				t.Fatalf("exhausted repair = tables %v log %v group %v err %v",
					collections, log, reopened, err)
			}
			for _, file := range files {
				_ = file.Close()
			}
			markerAfter, err := os.ReadFile(markerPath)
			if err != nil || !bytes.Equal(markerAfter, markerBefore) {
				t.Fatalf("marker changed before exhausted repair refusal: %v", err)
			}
			requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
		})
	}
}

func TestCheckpointGroupMarkerRepairExactLastSuccessorsReopenReadOnly(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*checkpointGroupCertificate)
		check  func(*testing.T, checkpointGroupCertificate, *TxnLog)
	}{
		{
			name: "certificate-sequence",
			mutate: func(certificate *checkpointGroupCertificate) {
				certificate.sequence = math.MaxUint64 - 1
			},
			check: func(t *testing.T, certificate checkpointGroupCertificate, _ *TxnLog) {
				if certificate.sequence != math.MaxUint64 {
					t.Fatalf("repaired terminal certificate sequence = %d", certificate.sequence)
				}
			},
		},
		{
			name: "marker-epoch",
			mutate: func(certificate *checkpointGroupCertificate) {
				certificate.markerEpoch = math.MaxUint64 - 1
			},
			check: func(t *testing.T, certificate checkpointGroupCertificate, log *TxnLog) {
				if certificate.markerEpoch != math.MaxUint64 ||
					log.marker.Header().Epoch != math.MaxUint64 {
					t.Fatalf(
						"repaired terminal marker epoch = certificate %d header %d",
						certificate.markerEpoch, log.marker.Header().Epoch,
					)
				}
			},
		},
		{
			name: "transaction-high-water",
			mutate: func(certificate *checkpointGroupCertificate) {
				certificate.txnHighWater = math.MaxUint64 - 1
			},
			check: func(t *testing.T, certificate checkpointGroupCertificate, log *TxnLog) {
				header := log.marker.Header()
				if certificate.txnBase != math.MaxUint64-1 ||
					certificate.txnHighWater != math.MaxUint64-1 ||
					header.BaseSequence != math.MaxUint64-1 ||
					log.marker.NextSequence() != math.MaxUint64 {
					t.Fatalf(
						"repaired terminal transaction anchor = certificate %d/%d marker %d next %d",
						certificate.txnBase, certificate.txnHighWater,
						header.BaseSequence, log.marker.NextSequence(),
					)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, _, _, _ := newCheckpointGroupTestStore(t, 8)
			damaged := copyCheckpointGroupDirectory(t, dir)
			checkpointGroupTestRewriteSingleDiskCertificate(t, damaged, test.mutate)
			if err := os.Remove(filepath.Join(damaged, txnMarkerFilename)); err != nil {
				t.Fatal(err)
			}

			collections, log, group := openCheckpointGroupTestCopy(t, damaged)
			group.mu.Lock()
			certificate := group.certificateLocked()
			group.mu.Unlock()
			test.check(t, certificate, log)
			closeCheckpointGroupTestHandles(t, collections, log, group)
			checkpointGroupTestRequireTerminalReopenSucceeds(t, damaged)
		})
	}
}

func TestCheckpointGroupMarkerRepairTerminalTransactionAnchorFailsBeforeReplacement(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupPut(t, group, 2, members[:1], "uncertified-dirty")
	crashImage := copyCheckpointGroupDirectory(t, dir)
	certificatePath := filepath.Join(crashImage, checkpointGroupFilename)
	raw, err := os.ReadFile(certificatePath)
	if err != nil {
		t.Fatal(err)
	}
	var selected checkpointGroupCertificate
	for slot := 0; slot < checkpointGroupSlots; slot++ {
		start := slot * checkpointGroupSlotBytes
		candidate, decodeErr := decodeCheckpointGroupCertificate(
			raw[start : start+checkpointGroupSlotBytes],
		)
		if decodeErr == nil && candidate.sequence > selected.sequence {
			selected = candidate
		}
	}
	if selected.sequence == 0 {
		t.Fatal("test certificate has no valid slot")
	}
	selected.txnHighWater = math.MaxUint64
	encoded, err := encodeCheckpointGroupCertificate(selected)
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	start := int(selected.sequence%checkpointGroupSlots) * checkpointGroupSlotBytes
	copy(raw[start:start+checkpointGroupSlotBytes], encoded)
	if err := os.WriteFile(certificatePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(crashImage, txnMarkerFilename)); err != nil {
		t.Fatal(err)
	}
	beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)
	for attempt := 0; attempt < 2; attempt++ {
		requests, files := checkpointGroupTestOpenRequests(t, crashImage)
		collections, log, reopened, err := OpenTablesWithCheckpointGroup(
			crashImage,
			TxnLogOptions{},
			requests,
			[]string{"system", "user"},
			CheckpointGroupOptions{CheckpointEvery: 8},
		)
		for _, file := range files {
			_ = file.Close()
		}
		if collections != nil || log != nil || reopened != nil ||
			!errors.Is(err, ErrCheckpointGroupSequence) {
			t.Fatalf(
				"terminal repair attempt %d = tables %v log %v group %v err %v",
				attempt,
				collections,
				log,
				reopened,
				err,
			)
		}
		requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
	}
}

func TestCheckpointGroupMarkerRepairRetriesEveryAnchoredCreateFault(t *testing.T) {
	for _, test := range []struct {
		name  string
		phase storeio.TxnMarkerFaultPhase
	}{
		{"header-write", storeio.TxnMarkerFaultCreateHeaderWrite},
		{"file-sync", storeio.TxnMarkerFaultCreateFileSync},
		{"parent-directory-sync", storeio.TxnMarkerFaultCreateParentDirSync},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 8)
			checkpointGroupPut(t, group, 1, members, "certified")
			if err := group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			group.mu.Lock()
			wantMarkerID := group.markerID
			group.mu.Unlock()
			damaged := copyCheckpointGroupDirectory(t, dir)
			if err := os.Remove(filepath.Join(damaged, txnMarkerFilename)); err != nil {
				t.Fatal(err)
			}

			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: test.phase})
			defer storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			requests, files := checkpointGroupTestOpenRequests(t, damaged)
			collections, log, recovered, err := OpenTablesWithCheckpointGroup(
				damaged, TxnLogOptions{}, requests, []string{"system", "user"},
				CheckpointGroupOptions{CheckpointEvery: 8},
			)
			if collections != nil || log != nil || recovered != nil || err == nil ||
				!storeio.TxnMarkerCreateFaulted() {
				t.Fatalf("anchored create fault = tables %v log %v group %v err %v fired %v",
					collections, log, recovered, err, storeio.TxnMarkerCreateFaulted())
			}
			for _, file := range files {
				_ = file.Close()
			}
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})

			firstTables, firstLog, first := openCheckpointGroupTestCopy(t, damaged)
			if first.AppliedIndex() != 1 || first.CheckpointAppliedIndex() != 1 ||
				firstLog.marker.Header().MarkerID != wantMarkerID {
				t.Fatalf("retry after anchored create fault = cut %d/%d marker %+v",
					first.AppliedIndex(), first.CheckpointAppliedIndex(), firstLog.marker.Header())
			}
			closeCheckpointGroupTestHandles(t, firstTables, firstLog, first)

			secondTables, _, second := openCheckpointGroupTestCopy(t, damaged)
			secondMembers := []NamedTable{
				{Name: "system", Table: secondTables[0]},
				{Name: "user", Table: secondTables[1]},
			}
			checkpointGroupPut(t, second, 2, secondMembers, "after-create-fault")
			if err := second.Checkpoint(); err != nil {
				t.Fatalf("checkpoint after anchored create retry: %v", err)
			}
		})
	}
}
