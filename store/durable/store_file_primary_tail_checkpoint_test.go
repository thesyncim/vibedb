package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointGroupRightmostTailSplitsFoldAtOneCheckpoint(t *testing.T) {
	options := txnTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.InlineValueBytes = 2048
	options.MaxDocumentBytes = 2048
	options.ResidentBytes = 64 << 20
	if _, err := options.normalized(); err != nil {
		t.Fatalf("tail split options: %v", err)
	}

	dir := t.TempDir()
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", options),
		openTxnNamedTable(t, dir, "user", options),
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: 4096,
	})
	if err != nil {
		_ = log.Close()
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() {
		_ = group.Close()
		_ = log.Close()
	})

	writeRows := func(start int) error {
		first := uint64(start + 1)
		last := first + structuralCertificationBatchRows - 1
		return group.UpdateConsecutive(
			first, last, members[1:], defaultTxnLimits(),
			func(batch *DatabaseBatch) error {
				write, err := batch.Table("user")
				if err != nil {
					return err
				}
				for row := start; row < start+structuralCertificationBatchRows; row++ {
					key := []byte(fmt.Sprintf("tail-row-%08d", row))
					if err := write.Put(key, tailSplitQualificationValue(row)); err != nil {
						return err
					}
				}
				return nil
			},
		)
	}
	if err := writeRows(0); err != nil {
		t.Fatalf("seed tail rows: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint seed rows: %v", err)
	}
	user := members[1].Table
	baselineGroup := group.Stats()
	baselineTable := user.Stats()
	baselineRoutes := user.primaryRouter.Load().Len()
	for _, start := range []int{
		structuralCertificationBatchRows,
		2 * structuralCertificationBatchRows,
		3 * structuralCertificationBatchRows,
	} {
		beforeGeneration := user.Generation()
		if err := writeRows(start); err != nil {
			t.Fatalf("append tail rows [%d,%d): %v", start,
				start+structuralCertificationBatchRows, err)
		}
		if got := user.Generation(); got != beforeGeneration+1 {
			t.Fatalf("tail batch generation %d -> %d, want exactly one logical generation",
				beforeGeneration, got)
		}
		currentGroup := group.Stats()
		currentTable := user.Stats()
		if currentGroup.CheckpointAppliedIndex != baselineGroup.CheckpointAppliedIndex ||
			currentGroup.CheckpointTransactions != baselineGroup.CheckpointTransactions ||
			currentGroup.CertificateSyncs != baselineGroup.CertificateSyncs ||
			currentGroup.PhysicalCheckpoints != baselineGroup.PhysicalCheckpoints ||
			currentTable.DeviceCommits != baselineTable.DeviceCommits {
			t.Fatalf("tail append forced a checkpoint: group before=%+v after=%+v table before=%+v after=%+v",
				baselineGroup, currentGroup, baselineTable, currentTable)
		}
	}
	if user.primaryTailSplit == nil || len(user.primaryTailSplit.leaves) < 3 {
		got := 0
		if user.primaryTailSplit != nil {
			got = len(user.primaryTailSplit.leaves)
		}
		t.Fatalf("tail split lineage leaves = %d, want at least 3 before checkpoint", got)
	}
	if got := user.primaryRouter.Load().Len(); got < baselineRoutes+2 {
		t.Fatalf("resident routes after repeated tail splits = %d, baseline=%d", got, baselineRoutes)
	}
	for row := 0; row < 4*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, user, row)
	}

	group.mu.Lock()
	err = group.checkpointWALBackedLocked()
	group.mu.Unlock()
	if err != nil {
		t.Fatalf("certificate-only cut before snapshot materialization: %v", err)
	}
	materialized, err := user.Snapshot()
	if err != nil {
		t.Fatalf("materialize certified tail snapshot: %v", err)
	}
	if err := materialized.Close(); err != nil {
		t.Fatalf("close materialized tail snapshot: %v", err)
	}
	base, durable := user.primaryCheckpointBase, user.durableState.Load()
	if base == nil || durable == nil || base.root.Generation <= durable.root.Generation {
		t.Fatalf("flushless snapshot did not advance checkpoint base: base=%v durable=%v",
			base, durable)
	}
	if user.primaryTailSplit != nil || len(user.primaryPendingParents) != 0 {
		t.Fatalf("snapshot left first tail lineage pending: lineage=%v parents=%d",
			user.primaryTailSplit != nil, len(user.primaryPendingParents))
	}
	secondWindowGroup := group.Stats()
	secondWindowTable := user.Stats()
	for _, start := range []int{
		4 * structuralCertificationBatchRows,
		5 * structuralCertificationBatchRows,
		6 * structuralCertificationBatchRows,
	} {
		beforeGeneration := user.Generation()
		if err := writeRows(start); err != nil {
			t.Fatalf("append second tail window [%d,%d): %v", start,
				start+structuralCertificationBatchRows, err)
		}
		if got := user.Generation(); got != beforeGeneration+1 {
			t.Fatalf("second-window generation %d -> %d, want exactly one logical generation",
				beforeGeneration, got)
		}
		currentGroup := group.Stats()
		currentTable := user.Stats()
		if currentGroup.CheckpointAppliedIndex != secondWindowGroup.CheckpointAppliedIndex ||
			currentGroup.CheckpointTransactions != secondWindowGroup.CheckpointTransactions ||
			currentGroup.CertificateSyncs != secondWindowGroup.CertificateSyncs ||
			currentGroup.PhysicalCheckpoints != secondWindowGroup.PhysicalCheckpoints ||
			currentTable.DeviceCommits != secondWindowTable.DeviceCommits {
			t.Fatalf("second tail window forced a checkpoint: group before=%+v after=%+v table before=%+v after=%+v",
				secondWindowGroup, currentGroup, secondWindowTable, currentTable)
		}
	}
	requireNonzeroTailSplitSource(t, user)
	for row := 0; row < 7*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, user, row)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("fold second tail lineage: %v", err)
	}
	if user.primaryTailSplit != nil || len(user.primaryPendingParents) != 0 {
		t.Fatalf("tail lineage survived checkpoint: lineage=%v pending=%d",
			user.primaryTailSplit != nil, len(user.primaryPendingParents))
	}
	for row := 0; row < 7*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, user, row)
	}
	assertTailSplitPersistedVerify(t, user, 7*structuralCertificationBatchRows)

	crashImage := copyCheckpointGroupDirectory(t, dir)
	reopened, reopenedLog, reopenedGroup, files := openTailCheckpointGroupCopy(
		t, crashImage, options,
	)
	t.Cleanup(func() {
		_ = reopenedGroup.Close()
		for _, collection := range reopened {
			_ = collection.Close()
		}
		_ = reopenedLog.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
	assertFreeSetMirror(t, reopened[1], "rightmost tail split after checkpoint reopen")
	assertTailSplitPersistedVerify(t, reopened[1], 7*structuralCertificationBatchRows)
	for row := 0; row < 7*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, reopened[1], row)
	}

	reopenedMembers := []NamedTable{
		{Name: "system", Table: reopened[0]},
		{Name: "user", Table: reopened[1]},
	}
	reopenedUser := reopened[1]
	for _, start := range []int{
		7 * structuralCertificationBatchRows,
		8 * structuralCertificationBatchRows,
		9 * structuralCertificationBatchRows,
	} {
		beforeGeneration := reopenedUser.Generation()
		if err := reopenedGroup.writeTailSplitRows(reopenedMembers[1:], "user", start); err != nil {
			t.Fatalf("append post-reopen tail rows at %d: %v", start, err)
		}
		if got := reopenedUser.Generation(); got != beforeGeneration+1 {
			t.Fatalf("post-reopen generation %d -> %d, want exactly one logical generation",
				beforeGeneration, got)
		}
	}
	requireNonzeroTailSplitSource(t, reopenedUser)
	for row := 0; row < 10*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, reopenedUser, row)
	}
	if err := reopenedGroup.Checkpoint(); err != nil {
		t.Fatalf("fold post-reopen tail lineage: %v", err)
	}
	assertFreeSetMirror(t, reopenedUser, "repeated tail split checkpoint after reopen")
	assertTailSplitPersistedVerify(t, reopenedUser, 10*structuralCertificationBatchRows)
	for row := 0; row < 10*structuralCertificationBatchRows; row++ {
		requireTailSplitRow(t, reopenedUser, row)
	}

	finalImage := copyCheckpointGroupDirectory(t, crashImage)
	finalTables, finalLog, finalGroup, finalFiles := openTailCheckpointGroupCopy(
		t, finalImage, options,
	)
	t.Cleanup(func() {
		_ = finalGroup.Close()
		for _, collection := range finalTables {
			_ = collection.Close()
		}
		_ = finalLog.Close()
		for _, file := range finalFiles {
			_ = file.Close()
		}
	})
	assertFreeSetMirror(t, finalTables[1], "repeated tail split final reopen")
	assertTailSplitPersistedVerify(t, finalTables[1], 10*structuralCertificationBatchRows)
}

func TestCheckpointGroupTailSplitAbortedMemberBatchPublishesNothing(t *testing.T) {
	_, members, group := newTailSplitFixture(t, 4096)
	user := members[1].Table
	if err := group.writeTailSplitRows(members[1:], "user", 0); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint seed: %v", err)
	}
	if err := group.writeTailSplitRows(members[1:], "user", 64); err != nil {
		t.Fatalf("start tail lineage: %v", err)
	}
	lineage := user.primaryTailSplit
	if lineage == nil || len(lineage.leaves) < 2 {
		t.Fatalf("tail lineage not established: %+v", lineage)
	}
	beforeLeaves := append([]primaryTailSplitLeaf(nil), lineage.leaves...)
	beforeGroup := group.Stats()
	beforeGeneration := user.Generation()
	beforeRouteCount := user.primaryRouter.Load().Len()
	system := members[0].Table
	beforeUserDirty := user.cache.Stats().DirtyBytes
	beforeSystemDirty := system.cache.Stats().DirtyBytes
	beforeUserAdmitted := len(user.batchPrimaryAdmitted)
	beforeSystemAdmitted := len(system.batchPrimaryAdmitted)
	beforeTailCharged := lineage.chargedBytes
	beforeTailRouterCharge := lineage.routerWorstCaseBytes
	beforeTailRouterRetained := lineage.routerRetainedBytes
	beforeTailCurrentCharge := user.primaryTailCurrentChargeBytes.Load()
	fault := errors.New("abort after conditional prepare")
	previousHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterPrepareAppend {
			return fault
		}
		return nil
	}
	err := group.UpdateConsecutive(
		129, 192, members, defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			userBatch, err := batch.Table("user")
			if err != nil {
				return err
			}
			for row := 128; row < 192; row++ {
				if err := userBatch.Put(
					[]byte(fmt.Sprintf("tail-row-%08d", row)),
					tailSplitQualificationValue(row),
				); err != nil {
					return err
				}
			}
			systemBatch, err := batch.Table("system")
			if err != nil {
				return err
			}
			return systemBatch.Put([]byte("aborted-member-row"), []byte(`{"v":1}`))
		},
	)
	checkpointGroupFaultHook = previousHook
	if !errors.Is(err, fault) {
		t.Fatalf("faulted tail batch = %v, want %v", err, fault)
	}
	if after := group.Stats(); after != beforeGroup {
		t.Fatalf("aborted member batch changed group state: before=%+v after=%+v", beforeGroup, after)
	}
	if got := user.cache.Stats().DirtyBytes; got != beforeUserDirty {
		t.Fatalf("aborted tail batch leaked user dirty frames: %d -> %d", beforeUserDirty, got)
	}
	if got := system.cache.Stats().DirtyBytes; got != beforeSystemDirty {
		t.Fatalf("aborted tail batch leaked system dirty frames: %d -> %d", beforeSystemDirty, got)
	}
	if len(user.batchPrimaryAdmitted) != beforeUserAdmitted ||
		len(system.batchPrimaryAdmitted) != beforeSystemAdmitted {
		t.Fatalf("aborted batch left admitted refs: user=%d/%d system=%d/%d",
			len(user.batchPrimaryAdmitted), beforeUserAdmitted,
			len(system.batchPrimaryAdmitted), beforeSystemAdmitted)
	}
	if lineage.chargedBytes != beforeTailCharged ||
		lineage.routerWorstCaseBytes != beforeTailRouterCharge ||
		lineage.routerRetainedBytes != beforeTailRouterRetained ||
		user.primaryTailCurrentChargeBytes.Load() != beforeTailCurrentCharge {
		t.Fatalf("aborted tail batch changed current reservations: charged=%d/%d router-bound=%d/%d router-retained=%d/%d current=%d/%d",
			lineage.chargedBytes, beforeTailCharged,
			lineage.routerWorstCaseBytes, beforeTailRouterCharge,
			lineage.routerRetainedBytes, beforeTailRouterRetained,
			user.primaryTailCurrentChargeBytes.Load(), beforeTailCurrentCharge)
	}
	if user.Generation() != beforeGeneration || user.primaryRouter.Load().Len() != beforeRouteCount ||
		user.primaryTailSplit != lineage || len(lineage.leaves) != len(beforeLeaves) {
		t.Fatalf("aborted tail batch published state: generation=%d/%d routes=%d/%d lineage=%p/%p leaves=%d/%d",
			user.Generation(), beforeGeneration, user.primaryRouter.Load().Len(), beforeRouteCount,
			user.primaryTailSplit, lineage, len(lineage.leaves), len(beforeLeaves))
	}
	for index := range beforeLeaves {
		if lineage.leaves[index].volatile != beforeLeaves[index].volatile ||
			lineage.leaves[index].localID != beforeLeaves[index].localID {
			t.Fatalf("aborted tail lineage changed leaf %d: before=%+v after=%+v",
				index, beforeLeaves[index], lineage.leaves[index])
		}
	}
	for row := 128; row < 192; row++ {
		key := []byte(fmt.Sprintf("tail-row-%08d", row))
		if _, found, readErr := user.AppendRaw(nil, key); readErr != nil || found {
			t.Fatalf("aborted user row %q visible: found=%v err=%v", key, found, readErr)
		}
	}
	if _, found, readErr := members[0].Table.AppendRaw(nil, []byte("aborted-member-row")); readErr != nil || found {
		t.Fatalf("aborted system row visible: found=%v err=%v", found, readErr)
	}
}

func TestCheckpointGroupTailSplitPartialMemberFoldReplaysCertifiedRows(t *testing.T) {
	dir, members, group := newTailSplitFixture(t, 4096)
	user := members[1].Table
	if err := group.writeTailSplitRows(members[1:], "user", 0); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint seed: %v", err)
	}
	userGenerationBeforeReplay := user.Generation()
	for _, start := range []int{64, 128, 192} {
		if err := group.writeTailSplitRows(members[1:], "user", start); err != nil {
			t.Fatalf("append rows from %d: %v", start, err)
		}
	}
	lineage := user.primaryTailSplit
	if lineage == nil || len(lineage.leaves) < 2 {
		t.Fatalf("tail lineage missing before partial fold: %+v", lineage)
	}
	for row := 0; row < 256; row++ {
		requireTailSplitRow(t, user, row)
	}
	before := group.Stats()
	fault := errors.New("capture image after first member fold")
	var crashImage string
	previousHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterPhysicalCheckpoint && crashImage == "" {
			crashImage = copyCheckpointGroupDirectory(t, dir)
			return fault
		}
		return nil
	}
	err := group.Checkpoint()
	checkpointGroupFaultHook = previousHook
	if !errors.Is(err, fault) {
		t.Fatalf("partial member fold = %v, want injected error %v", err, fault)
	}
	if crashImage == "" {
		t.Fatal("partial fold did not capture a pre-cleanup crash image")
	}
	if after := group.Stats(); after.PhysicalCheckpoints != before.PhysicalCheckpoints+1 {
		t.Fatalf("physical checkpoint count after partial fold = %d, want %d",
			after.PhysicalCheckpoints, before.PhysicalCheckpoints+1)
	}
	uncutUserFile, err := os.Open(filepath.Join(crashImage, "user.vjc"))
	if err != nil {
		t.Fatalf("open pre-replay user image: %v", err)
	}
	uncutReport, verifyErr := Verify(uncutUserFile)
	_ = uncutUserFile.Close()
	if verifyErr != nil || !uncutReport.OK() || uncutReport.Documents != 64 {
		t.Fatalf("pre-replay physical user image = %+v err=%v, want clean 64-row seed",
			uncutReport, verifyErr)
	}

	options := txnTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.InlineValueBytes = 2048
	options.MaxDocumentBytes = 2048
	options.ResidentBytes = 64 << 20
	replayDirectory := copyCheckpointGroupDirectory(t, crashImage)
	replayFault := errors.New("interrupt certified conditional replay")
	previousReplayHook := recoveryJournalReplayBatchEntryHook
	defer func() { recoveryJournalReplayBatchEntryHook = previousReplayHook }()
	var interruptedImage string
	var replayPrefixGeneration uint64
	var firstReplayRecordGeneration uint64
	hookCalls := 0
	recoveryJournalReplayBatchEntryHook = func(
		collection *Table, record storeio.RecoveryRecord, entryIndex int,
	) error {
		if collection.file.Name() != filepath.Join(replayDirectory, "user.vjc") ||
			record.Kind != storeio.RecoveryRecordKindConditionalBatch || entryIndex != 0 ||
			interruptedImage != "" {
			return nil
		}
		hookCalls++
		firstReplayRecordGeneration = record.Generation
		collection.writer.Lock()
		checkpointErr := collection.checkpointBufferedLocked()
		replayPrefixGeneration = collection.committer.DurableGeneration()
		collection.writer.Unlock()
		if checkpointErr != nil {
			return checkpointErr
		}
		interruptedImage = copyCheckpointGroupDirectory(t, replayDirectory)
		return replayFault
	}
	openErr := openTailCheckpointGroupCopyExpectError(t, replayDirectory, options)
	recoveryJournalReplayBatchEntryHook = previousReplayHook
	if !errors.Is(openErr, replayFault) || hookCalls != 1 ||
		firstReplayRecordGeneration <= userGenerationBeforeReplay ||
		replayPrefixGeneration < firstReplayRecordGeneration {
		t.Fatalf("interrupted conditional replay = err %v hooks %d first record %d prefix %d, want %v/1/generation > %d with matching prefix",
			openErr, hookCalls, firstReplayRecordGeneration, replayPrefixGeneration, replayFault,
			userGenerationBeforeReplay)
	}
	if interruptedImage == "" {
		t.Fatal("interrupted replay did not preserve its post-prefix crash image")
	}
	interruptedUserFile, err := os.Open(filepath.Join(interruptedImage, "user.vjc"))
	if err != nil {
		t.Fatalf("open interrupted replay user image: %v", err)
	}
	interruptedReport, verifyErr := Verify(interruptedUserFile)
	_ = interruptedUserFile.Close()
	if verifyErr != nil || !interruptedReport.OK() ||
		interruptedReport.Documents != 128 ||
		interruptedReport.Generation != replayPrefixGeneration {
		t.Fatalf("interrupted physical replay prefix = %+v err=%v, want 128 rows at generation %d",
			interruptedReport, verifyErr, replayPrefixGeneration)
	}
	interruptedJournalFile, err := os.OpenFile(
		RecoveryJournalPath(filepath.Join(interruptedImage, "user.vjc")),
		os.O_RDWR, 0,
	)
	if err != nil {
		t.Fatalf("open interrupted replay journal: %v", err)
	}
	interruptedJournal, err := storeio.OpenRecoveryJournal(interruptedJournalFile)
	if err != nil {
		_ = interruptedJournalFile.Close()
		t.Fatalf("open interrupted recovery journal: %v", err)
	}
	hasCoveredPrepare, hasUncoveredPrepare := false, false
	journalErr := interruptedJournal.Replay(
		interruptedJournal.BaseGeneration(),
		func(record storeio.RecoveryRecord) error {
			if record.Kind != storeio.RecoveryRecordKindConditionalBatch {
				return fmt.Errorf("interrupted journal kind %d is not conditional", record.Kind)
			}
			hasCoveredPrepare = hasCoveredPrepare || record.Generation <= replayPrefixGeneration
			hasUncoveredPrepare = hasUncoveredPrepare || record.Generation > replayPrefixGeneration
			return nil
		},
	)
	remainingCursor := interruptedJournal.Cursor()
	closeJournalErr := interruptedJournal.Close()
	if journalErr != nil || closeJournalErr != nil || remainingCursor == 0 ||
		!hasCoveredPrepare || !hasUncoveredPrepare {
		t.Fatalf("interrupted journal suffix cursor=%d covered=%v uncovered=%v replayErr=%v closeErr=%v",
			remainingCursor, hasCoveredPrepare, hasUncoveredPrepare,
			journalErr, closeJournalErr)
	}

	retryTables, retryLog, retryGroup, retryFiles := openTailCheckpointGroupCopy(
		t, interruptedImage, options,
	)
	t.Cleanup(func() {
		_ = retryGroup.Close()
		for _, collection := range retryTables {
			_ = collection.Close()
		}
		_ = retryLog.Close()
		for _, file := range retryFiles {
			_ = file.Close()
		}
	})
	for row := 0; row < 256; row++ {
		requireTailSplitRow(t, retryTables[1], row)
	}
	if err := retryGroup.Checkpoint(); err != nil {
		t.Fatalf("complete checkpoint after interrupted certified replay: %v", err)
	}
	assertTailSplitPersistedVerify(t, retryTables[1], 256)
	assertFreeSetMirror(t, retryTables[1], "tail split after repeated certified replay")
}

func TestCheckpointGroupTailSplitKeepsHeldSnapshotAndCurrentRange(t *testing.T) {
	dir, members, group := newTailSplitFixture(t, 4096)
	user := members[1].Table
	if err := group.writeTailSplitRows(members[1:], "user", 0); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint seed: %v", err)
	}
	held, err := user.Snapshot()
	if err != nil {
		t.Fatalf("hold seed snapshot: %v", err)
	}
	t.Cleanup(func() {
		if held != nil {
			_ = held.Close()
		}
	})
	for _, start := range []int{64, 128, 192} {
		if err := group.writeTailSplitRows(members[1:], "user", start); err != nil {
			t.Fatalf("append rows from %d: %v", start, err)
		}
	}
	if user.primaryTailSplit == nil {
		t.Fatal("tail lineage missing before checkpoint")
	}
	beforeGroup := group.Stats()
	beforeGeneration := user.Generation()
	beforeBytes := checkpointGroupDirectoryBytes(t, dir)
	controlImage := copyCheckpointGroupDirectory(t, dir)
	// A snapshot of the uncertified suffix folds the tail topology in memory.
	// It sees every row and keeps the visible generation, it does not certify
	// the group, and it leaves every byte the certified cut can reach
	// untouched: the fold may only append unreferenced pages to its member.
	uncertified, snapshotErr := user.Snapshot()
	if snapshotErr != nil {
		t.Fatalf("uncertified tail snapshot: %v", snapshotErr)
	}
	uncertifiedRows := 0
	if err := uncertified.RangeRaw(func(key, value []byte) error {
		row, parseErr := parseTailSplitRowKey(key)
		if parseErr != nil || row >= 256 || string(value) != string(tailSplitQualificationValue(row)) {
			return fmt.Errorf("uncertified snapshot row %q=%q parse=%v", key, value, parseErr)
		}
		uncertifiedRows++
		return nil
	}); err != nil {
		_ = uncertified.Close()
		t.Fatalf("uncertified snapshot range: %v", err)
	}
	if err := uncertified.Close(); err != nil {
		t.Fatal(err)
	}
	if uncertifiedRows != 256 {
		t.Fatalf("uncertified snapshot rows = %d, want 256", uncertifiedRows)
	}
	if after := group.Stats(); after != beforeGroup || user.Generation() != beforeGeneration {
		t.Fatalf("uncertified snapshot changed the cut: group=%+v/%+v generation=%d/%d",
			beforeGroup, after, beforeGeneration, user.Generation())
	}
	if user.primaryTailSplit != nil || len(user.primaryPendingParents) != 0 {
		t.Fatalf("uncertified snapshot left tail topology pending: lineage=%v parents=%d",
			user.primaryTailSplit != nil, len(user.primaryPendingParents))
	}
	afterBytes := checkpointGroupDirectoryBytes(t, dir)
	if len(beforeBytes) != len(afterBytes) {
		t.Fatalf("uncertified snapshot changed group files: count %d -> %d",
			len(beforeBytes), len(afterBytes))
	}
	for name, before := range beforeBytes {
		after, ok := afterBytes[name]
		if !ok || len(after) < len(before) || !bytes.Equal(before, after[:len(before)]) {
			t.Fatalf("uncertified snapshot rewrote existing bytes of %q", name)
		}
		if name != "user.vjc" && len(after) != len(before) {
			t.Fatalf("uncertified snapshot grew %q: %d -> %d", name, len(before), len(after))
		}
	}
	// A crash here recovers exactly the certified seed, and the pages the fold
	// appended cost nothing afterwards: replaying the same suffix and
	// checkpointing leaves the member no larger than an image that never took
	// the uncertified snapshot.
	crashSize := recoverTailSplitImage(t, copyCheckpointGroupDirectory(t, dir), beforeGroup.CheckpointAppliedIndex)
	controlSize := recoverTailSplitImage(t, controlImage, beforeGroup.CheckpointAppliedIndex)
	if crashSize > controlSize {
		t.Fatalf("pages appended by the uncertified fold survived recovery: member is %d bytes, control %d",
			crashSize, controlSize)
	}
	group.mu.Lock()
	err = group.checkpointWALBackedLocked()
	group.mu.Unlock()
	if err != nil {
		t.Fatalf("certificate-only cut: %v", err)
	}
	oldRows := 0
	if err := held.RangeRaw(func(key, value []byte) error {
		row, parseErr := parseTailSplitRowKey(key)
		if parseErr != nil || row >= 64 || string(value) != string(tailSplitQualificationValue(row)) {
			return fmt.Errorf("held snapshot row %q=%q parse=%v", key, value, parseErr)
		}
		oldRows++
		return nil
	}); err != nil {
		t.Fatalf("held snapshot range: %v", err)
	}
	if oldRows != 64 {
		t.Fatalf("held snapshot rows = %d, want 64", oldRows)
	}
	current, err := user.Snapshot()
	if err != nil {
		t.Fatalf("snapshot certified pending topology: %v", err)
	}
	if user.primaryTailSplit != nil || len(user.primaryPendingParents) != 0 {
		_ = current.Close()
		t.Fatalf("current snapshot left tail topology pending: lineage=%v parents=%d",
			user.primaryTailSplit != nil, len(user.primaryPendingParents))
	}
	currentRows := 0
	if err := current.RangeRaw(func(key, value []byte) error {
		row, parseErr := parseTailSplitRowKey(key)
		if parseErr != nil || row >= 256 || string(value) != string(tailSplitQualificationValue(row)) {
			return fmt.Errorf("current snapshot row %q=%q parse=%v", key, value, parseErr)
		}
		currentRows++
		return nil
	}); err != nil {
		_ = current.Close()
		t.Fatalf("current snapshot range: %v", err)
	}
	_ = current.Close()
	if currentRows != 256 {
		t.Fatalf("current range rows = %d, want 256", currentRows)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("finish certified group checkpoint: %v", err)
	}
	if err := held.Close(); err != nil {
		t.Fatalf("release held snapshot: %v", err)
	}
	held = nil
	assertFreeSetMirror(t, user, "tail split after held snapshot release")
	assertTailSplitPersistedVerify(t, user, 256)
}
