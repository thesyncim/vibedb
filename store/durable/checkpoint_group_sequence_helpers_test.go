package durable

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func checkpointGroupTestRewriteCertificateSequences(
	t testing.TB,
	group *CheckpointGroup,
	previousSequence uint64,
	currentSequence uint64,
) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	slots, currentSlot, err := group.retentionSlotsLocked()
	if err != nil {
		t.Fatal(err)
	}
	if !slots[1-currentSlot].valid || previousSequence == math.MaxUint64 ||
		previousSequence+1 != currentSequence {
		t.Fatalf(
			"terminal sequence fixture = previous %d current %d slots %+v",
			previousSequence,
			currentSequence,
			slots,
		)
	}
	previous := slots[1-currentSlot].certificate
	current := slots[currentSlot].certificate
	previous.sequence = previousSequence
	current.sequence = currentSequence
	if !validCheckpointGroupCertificateSuccessor(previous, current) {
		t.Fatal("terminal sequence fixture is not a canonical successor pair")
	}
	previousRaw, err := encodeCheckpointGroupCertificate(previous)
	if err != nil {
		t.Fatal(err)
	}
	currentRaw, err := encodeCheckpointGroupCertificate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := group.file.WriteAt(
		previousRaw,
		int64((previous.sequence%checkpointGroupSlots)*checkpointGroupSlotBytes),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := group.file.WriteAt(
		currentRaw,
		int64((current.sequence%checkpointGroupSlots)*checkpointGroupSlotBytes),
	); err != nil {
		t.Fatal(err)
	}
	if err := group.file.Sync(); err != nil {
		t.Fatal(err)
	}
	group.sequence = currentSequence
	if _, _, err := group.retentionSlotsLocked(); err != nil {
		t.Fatalf("terminal sequence fixture did not qualify: %v", err)
	}
}

func checkpointGroupTestRewriteSingleDiskCertificate(
	t testing.TB,
	dir string,
	mutate func(*checkpointGroupCertificate),
) {
	t.Helper()
	path := filepath.Join(dir, checkpointGroupFilename)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	valid := 0
	selectedSlot := -1
	var selected checkpointGroupCertificate
	for slot := 0; slot < checkpointGroupSlots; slot++ {
		start := slot * checkpointGroupSlotBytes
		candidate, decodeErr := decodeCheckpointGroupCertificate(
			raw[start : start+checkpointGroupSlotBytes],
		)
		if decodeErr != nil {
			continue
		}
		valid++
		selectedSlot = slot
		selected = candidate
	}
	if valid != 1 || selectedSlot < 0 {
		t.Fatalf("single-certificate fixture has %d valid slots", valid)
	}
	mutate(&selected)
	encoded, err := encodeCheckpointGroupCertificate(selected)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	targetSlot := int(selected.sequence % checkpointGroupSlots)
	copy(raw[targetSlot*checkpointGroupSlotBytes:(targetSlot+1)*checkpointGroupSlotBytes], encoded)
	if n, writeErr := file.WriteAt(raw, 0); writeErr != nil || n != len(raw) {
		_ = file.Close()
		t.Fatalf("rewrite certificate = %d,%v", n, writeErr)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkpointGroupTestRewriteMarkerHeader(
	t testing.TB,
	dir string,
	mutate func(*storeio.TxnMarkerHeader),
) {
	t.Helper()
	path := filepath.Join(dir, txnMarkerFilename)
	marker, _, err := storeio.OpenTxnMarker(path, storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	header := marker.Header()
	if err := marker.Close(); err != nil {
		t.Fatal(err)
	}
	mutate(&header)
	encoded := make([]byte, storeio.TxnMarkerHeaderSize)
	if _, err := storeio.EncodeTxnMarkerHeader(encoded, header); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for slot := 0; slot < 2; slot++ {
		offset := int64(slot * storeio.TxnMarkerHeaderSize)
		if n, writeErr := file.WriteAt(encoded, offset); writeErr != nil || n != len(encoded) {
			_ = file.Close()
			t.Fatalf("rewrite marker slot %d = %d,%v", slot, n, writeErr)
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkpointGroupTestStoreWithMarkerCapacity(
	t testing.TB,
	checkpointEvery uint64,
	markerCapacity uint64,
) (string, []NamedTable, *TxnLog, *CheckpointGroup) {
	t.Helper()
	dir := t.TempDir()
	members := make([]NamedTable, 0, 2)
	for _, name := range []string{"system", "user"} {
		members = append(members, openTxnNamedTable(t, dir, name, txnTestOptions()))
	}
	log, err := NewTxnLog(dir, TxnLogOptions{Capacity: markerCapacity})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{CheckpointEvery: checkpointEvery},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	return dir, members, log, group
}

func checkpointGroupTestRewriteSingleCertificateSequence(
	t testing.TB,
	group *CheckpointGroup,
	sequence uint64,
) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	slots, currentSlot, err := group.retentionSlotsLocked()
	if err != nil {
		t.Fatal(err)
	}
	if !slots[currentSlot].valid || sequence%checkpointGroupSlots != uint64(currentSlot) {
		t.Fatalf("single terminal sequence fixture = sequence %d slots %+v", sequence, slots)
	}
	certificate := slots[currentSlot].certificate
	certificate.sequence = sequence
	raw, err := encodeCheckpointGroupCertificate(certificate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := group.file.WriteAt(
		raw,
		int64(currentSlot*checkpointGroupSlotBytes),
	); err != nil {
		t.Fatal(err)
	}
	if err := group.file.Sync(); err != nil {
		t.Fatal(err)
	}
	group.sequence = sequence
}

func checkpointGroupTestRequireTerminalPair(
	t testing.TB,
	group *CheckpointGroup,
	witness CheckpointRetentionWitness,
	check func(checkpointGroupCertificate, checkpointGroupCertificate),
) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	slots, currentSlot, err := group.retentionSlotsLocked()
	if err != nil {
		t.Fatal(err)
	}
	previous := slots[1-currentSlot]
	current := slots[currentSlot]
	if !previous.valid || !current.valid ||
		previous.certificate.sequence != math.MaxUint64-1 ||
		current.certificate.sequence != math.MaxUint64 ||
		!validCheckpointGroupCertificateSuccessor(previous.certificate, current.certificate) ||
		!checkpointRetentionSealMatches(previous.certificate, witness) ||
		!checkpointRetentionSealMatches(current.certificate, witness) {
		t.Fatalf("terminal certificate pair = previous %+v current %+v", previous, current)
	}
	check(previous.certificate, current.certificate)
}

func checkpointGroupTestRequireTerminalSuccessorRejected(
	t testing.TB,
	dir string,
	group *CheckpointGroup,
) {
	t.Helper()
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := group.log.marker.Header()
	beforeCursor := group.log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	err := group.recycleMarkerLocked()
	afterOwner := group.certificateLocked()
	ownerPoison := group.poison
	logPoison := group.log.poison
	group.mu.Unlock()
	if !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("successor after terminal sequence = %v", err)
	}
	if afterStats := group.Stats(); afterStats != beforeStats {
		t.Fatalf("terminal successor stats: before=%+v after=%+v", beforeStats, afterStats)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, beforeDirectory)
	if afterHeader := group.log.marker.Header(); afterHeader != beforeHeader ||
		group.log.marker.Cursor() != beforeCursor {
		t.Fatalf(
			"terminal successor mutated marker: before=%+v/%d after=%+v/%d",
			beforeHeader,
			beforeCursor,
			afterHeader,
			group.log.marker.Cursor(),
		)
	}
	if afterOwner.sequence != beforeOwner.sequence ||
		!equalCheckpointGroupCertificateBody(afterOwner, beforeOwner) ||
		ownerPoison != nil || logPoison != nil {
		t.Fatalf(
			"terminal successor mutated owner: before=%+v after=%+v poison=%v/%v",
			beforeOwner,
			afterOwner,
			ownerPoison,
			logPoison,
		)
	}
}

func checkpointGroupTestRequireUnchangedOwner(
	t testing.TB,
	dir string,
	group *CheckpointGroup,
	beforeDirectory map[string][]byte,
	beforeStats CheckpointGroupStats,
	beforeHeader storeio.TxnMarkerHeader,
	beforeCursor uint64,
	beforeOwner checkpointGroupCertificate,
) {
	t.Helper()
	if afterStats := group.Stats(); afterStats != beforeStats {
		t.Fatalf("terminal admission stats: before=%+v after=%+v", beforeStats, afterStats)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, beforeDirectory)
	if afterHeader := group.log.marker.Header(); afterHeader != beforeHeader ||
		group.log.marker.Cursor() != beforeCursor {
		t.Fatalf(
			"terminal admission mutated marker: before=%+v/%d after=%+v/%d",
			beforeHeader,
			beforeCursor,
			afterHeader,
			group.log.marker.Cursor(),
		)
	}
	group.mu.Lock()
	afterOwner := group.certificateLocked()
	ownerPoison := group.poison
	logPoison := group.log.poison
	group.mu.Unlock()
	if afterOwner.sequence != beforeOwner.sequence ||
		!equalCheckpointGroupCertificateBody(afterOwner, beforeOwner) ||
		ownerPoison != nil || logPoison != nil {
		t.Fatalf(
			"terminal admission mutated owner: before=%+v after=%+v poison=%v/%v",
			beforeOwner,
			afterOwner,
			ownerPoison,
			logPoison,
		)
	}
}

func checkpointGroupTestRequireTerminalReopenSucceeds(t *testing.T, dir string) {
	t.Helper()
	crashImage := copyCheckpointGroupDirectory(t, dir)
	beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)
	for attempt := 0; attempt < 2; attempt++ {
		requests, files := checkpointGroupTestOpenRequests(t, crashImage)
		collections, log, group, err := OpenTablesWithCheckpointGroup(
			crashImage,
			TxnLogOptions{},
			requests,
			[]string{"system", "user"},
			CheckpointGroupOptions{CheckpointEvery: 8},
		)
		if err != nil || len(collections) != 2 || log == nil || group == nil {
			t.Fatalf(
				"terminal reopen %d = tables %v log %v group %v err %v",
				attempt, collections, log, group, err,
			)
		}
		requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
		applied := group.AppliedIndex()
		if applied == math.MaxUint64 {
			t.Fatal("terminal reopen fixture has no legal next applied index")
		}
		named := []NamedTable{
			{Name: "system", Table: collections[0]},
			{Name: "user", Table: collections[1]},
		}
		called := false
		err = group.Update(
			applied+1, named[:1], defaultTxnLimits(),
			func(*DatabaseBatch) error {
				called = true
				return nil
			},
		)
		if called || !errors.Is(err, ErrCheckpointGroupSequence) {
			t.Fatalf(
				"terminal reopen %d update = called %v, err %v",
				attempt, called, err,
			)
		}
		closeCheckpointGroupTestHandles(t, collections, log, group)
		for _, file := range files {
			_ = file.Close()
		}
		requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
	}
}
