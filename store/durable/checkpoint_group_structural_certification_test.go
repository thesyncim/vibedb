package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

const structuralCertificationBatchRows = 64

func TestCheckpointGroupCertificationSentinelRequiresExactError(t *testing.T) {
	if !isExactCheckpointGroupCertificationRequired(errCheckpointGroupCertificationRequired) {
		t.Fatal("exact certification sentinel was not recognized")
	}
	wrapped := fmt.Errorf("wrapped certification failure: %w", errCheckpointGroupCertificationRequired)
	joined := errors.Join(errCheckpointGroupCertificationRequired, errors.New("storage abort"))
	for name, err := range map[string]error{
		"wrapped":  wrapped,
		"joined":   joined,
		"pressure": ErrCheckpointGroupPressure,
	} {
		if isExactCheckpointGroupCertificationRequired(err) {
			t.Fatalf("%s error was accepted as an exact certification retry: %v", name, err)
		}
	}
}

func structuralCertificationOptions() Options {
	options := txnTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.ResidentBytes = 64 << 20
	return options
}

func structuralCertificationExactOptions(options Options) Options {
	options.Indexes = []store.IndexDefinition{{
		Name: "by_n", Paths: []string{"/n"},
	}}
	return options
}

func newStructuralCertificationGroupWithOptions(
	t *testing.T, options Options,
) (string, []NamedTable, *TxnLog, *CheckpointGroup, Options) {
	t.Helper()
	dir := t.TempDir()
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", options),
		openTxnNamedTable(t, dir, "user", options),
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: 128,
	})
	if err != nil {
		_ = log.Close()
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
	return dir, members, log, group, options
}

func structuralCertificationBatch(
	t testing.TB,
	group *CheckpointGroup,
	members []NamedTable,
	firstApplied uint64,
	writeNames map[string]bool,
	callbackCount *int,
) error {
	return structuralCertificationBatchWithValue(
		t, group, members, firstApplied, writeNames, callbackCount,
		func(row int) []byte {
			return []byte(fmt.Sprintf(`{"n":%d}`, row))
		},
	)
}

func structuralCertificationBatchWithValue(
	t testing.TB,
	group *CheckpointGroup,
	members []NamedTable,
	firstApplied uint64,
	writeNames map[string]bool,
	callbackCount *int,
	valueFor func(int) []byte,
) error {
	t.Helper()
	lastApplied := firstApplied + structuralCertificationBatchRows - 1
	return group.UpdateConsecutive(
		firstApplied, lastApplied, members, defaultTxnLimits(),
		func(database *DatabaseBatch) error {
			(*callbackCount)++
			for _, member := range members {
				if !writeNames[member.Name] {
					continue
				}
				write, err := database.Table(member.Name)
				if err != nil {
					return err
				}
				for row := int(firstApplied - 1); row < int(lastApplied); row++ {
					key := []byte(fmt.Sprintf("row-%08d", row))
					if err := write.Put(key, valueFor(row)); err != nil {
						return err
					}
				}
			}
			return nil
		},
	)
}

func structuralCertificationWideValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`, row,
		structuralCertificationPayload(row, 128),
	)
}

func structuralCertificationOverflowValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`, row,
		structuralCertificationPayload(row, 512),
	)
}

func structuralCertificationPayload(row, size int) []byte {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
	payload := make([]byte, size)
	state := uint64(row+1) * 0x9e3779b97f4a7c15
	for index := range payload {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		state *= 0x2545f4914f6cdd1d
		payload[index] = alphabet[state%uint64(len(alphabet))]
	}
	return payload
}

// structuralCertificationUnindexedBoundaryRows uses the same canonical rows
// as the group test to find the 64 KiB compact-stripe boundary. Rounding down
// to a whole publication leaves the next 64-row batch as the first overflowing
// publication, independently of the maintained 256-slot geometry.
func structuralCertificationUnindexedBoundaryRows(t testing.TB) int {
	t.Helper()
	records := make([]storeio.CommonPrimaryLeafRecord, storeio.CompactPrimaryStripeMaxRows)
	for row := range records {
		records[row] = storeio.CommonPrimaryLeafRecord{
			Key: []byte(fmt.Sprintf("row-%08d", row)),
			Value: storeio.CommonPrimaryLeafValue{
				Inline: structuralCertificationWideValue(row),
			},
		}
	}
	planner, err := storeio.NewPrimaryValueLeafWindowPlannerOptions(nil, false)
	if err != nil {
		t.Fatalf("create compact boundary planner: %v", err)
	}
	count, extent, _, err := planner.PlanUnplaced(
		records, storeio.CommonPrimaryLeafMaxExtentBytes,
	)
	if err != nil {
		t.Fatalf("plan compact boundary: %v", err)
	}
	if count <= storeio.CommonPrimaryLeafWideSlots ||
		count >= storeio.CompactPrimaryStripeMaxRows ||
		extent > storeio.CommonPrimaryLeafMaxExtentBytes {
		t.Fatalf("compact boundary = %d rows/%d bytes, want byte-limited range in (%d,%d)",
			count, extent, storeio.CommonPrimaryLeafWideSlots,
			storeio.CompactPrimaryStripeMaxRows)
	}
	seedRows := count / structuralCertificationBatchRows * structuralCertificationBatchRows
	if seedRows <= storeio.CommonPrimaryLeafWideSlots || seedRows+structuralCertificationBatchRows <= count {
		t.Fatalf("rounded compact boundary = %d of %d rows, next batch would not overflow", seedRows, count)
	}
	return seedRows
}

func structuralNamedTablesFromHandles(
	collections []*Table,
) []NamedTable {
	result := make([]NamedTable, len(collections))
	for index, collection := range collections {
		name := "system"
		if index == 1 {
			name = "user"
		}
		result[index] = NamedTable{Name: name, Table: collection}
	}
	return result
}

func requireStructuralCertificationRows(
	t testing.TB, collection *Table, first, last int, present bool,
) {
	requireStructuralCertificationRowsWithValue(
		t, collection, first, last, present,
		func(row int) []byte { return []byte(fmt.Sprintf(`{"n":%d}`, row)) },
	)
}

func requireStructuralCertificationRowsWithValue(
	t testing.TB, collection *Table, first, last int, present bool,
	valueFor func(int) []byte,
) {
	t.Helper()
	for row := first; row < last; row++ {
		key := []byte(fmt.Sprintf("row-%08d", row))
		want := valueFor(row)
		got, found, err := collection.AppendRaw(nil, key)
		if err != nil {
			t.Fatalf("row %d read: %v", row, err)
		}
		if found != present {
			t.Fatalf("row %d found=%v, want %v", row, found, present)
		}
		if present && string(got) != string(want) {
			t.Fatalf("row %d = %q, want %q", row, got, want)
		}
	}
}

func requireStructuralCertificationSnapshotRowsWithValue(
	t testing.TB, snapshot *Snapshot, first, last int, present bool,
	valueFor func(int) []byte,
) {
	t.Helper()
	for row := first; row < last; row++ {
		key := []byte(fmt.Sprintf("row-%08d", row))
		want := valueFor(row)
		got, found, err := snapshot.AppendRaw(nil, key)
		if err != nil {
			t.Fatalf("snapshot row %d read: %v", row, err)
		}
		if found != present {
			t.Fatalf("snapshot row %d found=%v, want %v", row, found, present)
		}
		if present && string(got) != string(want) {
			t.Fatalf("snapshot row %d = %q, want %q", row, got, want)
		}
	}
}

func openStructuralCertificationCopy(
	t *testing.T, dir string, options Options,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for index, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open copied member %q: %v", name, err)
		}
		files[index] = file
		requests[index] = TransactionTableOpen{File: file, Options: options}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 128},
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("open copied checkpoint group: %v", err)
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

// TestCheckpointGroupStructuralSplitCertifiesOnlyPrecedingCut exercises a
// byte-limited unindexed compact stripe wider than 256 rows. The next 64-row
// publication requires a structural split. Certification advances only the
// preceding group cut; the split table performs its own durable
// structural flush while the idle member remains at its prior physical root.
// The failed-prepare image contains only the newly certified preceding cut and
// no decision; it must reopen at that exact prefix and accept the next-index
// retry. A later successful copy contains mixed member roots plus an
// uncertified decision and exercises the same recovery rule.
func TestCheckpointGroupStructuralSplitCertifiesOnlyPrecedingCut(t *testing.T) {
	options := structuralCertificationOptions()
	// A single overflow value in the final publication makes the batch
	// ineligible for the append-only volatile split lane while leaving the
	// byte-limited unindexed compact-stripe geometry intact.
	options.InlineValueBytes = 256
	dir, members, _, group, options := newStructuralCertificationGroupWithOptions(t, options)
	seedRows := structuralCertificationUnindexedBoundaryRows(t)
	seedBatches := seedRows / structuralCertificationBatchRows
	finalRows := seedRows + structuralCertificationBatchRows
	finalValue := func(row int) []byte {
		if row == seedRows {
			return structuralCertificationOverflowValue(row)
		}
		return structuralCertificationWideValue(row)
	}
	allMembers := map[string]bool{"system": true, "user": true}
	targetOnly := map[string]bool{"system": true}
	callbackCount := 0
	var heldSnapshot *Snapshot
	for batch := 0; batch < seedBatches; batch++ {
		first := uint64(batch*structuralCertificationBatchRows + 1)
		if err := structuralCertificationBatchWithValue(
			t, group, members, first, allMembers, &callbackCount,
			structuralCertificationWideValue,
		); err != nil {
			t.Fatalf("seed batch %d: %v", batch, err)
		}
		if batch == 0 {
			if err := group.Checkpoint(); err != nil {
				t.Fatalf("checkpoint first seed batch: %v", err)
			}
			beforeSnapshot := group.Stats()
			var err error
			heldSnapshot, err = members[0].Table.Snapshot()
			if err != nil {
				t.Fatalf("post-first-batch snapshot: %v", err)
			}
			t.Cleanup(func() { _ = heldSnapshot.Close() })
			if heldSnapshot.Len() != structuralCertificationBatchRows {
				t.Fatalf("held snapshot rows = %d, want %d",
					heldSnapshot.Len(), structuralCertificationBatchRows)
			}
			if afterSnapshot := group.Stats(); afterSnapshot != beforeSnapshot {
				t.Fatalf("snapshot changed group state: before=%+v after=%+v",
					beforeSnapshot, afterSnapshot)
			}
			requireStructuralCertificationSnapshotRowsWithValue(
				t, heldSnapshot, 0, structuralCertificationBatchRows, true,
				structuralCertificationWideValue,
			)
			requireStructuralCertificationSnapshotRowsWithValue(
				t, heldSnapshot, structuralCertificationBatchRows,
				finalRows, false, structuralCertificationWideValue,
			)
		}
	}
	if got := members[0].Table.primaryRouter.Load().Len(); got != 1 {
		t.Fatalf("pre-split unindexed router leaves = %d, want one", got)
	}
	preSplitRoute, ok := members[0].Table.primaryRouter.Load().RouteAtRank(0)
	if !ok {
		t.Fatal("pre-split unindexed route missing")
	}
	preSplitLease, err := members[0].Table.cache.Acquire(preSplitRoute.Ref)
	if err != nil {
		t.Fatalf("acquire pre-split unindexed stripe: %v", err)
	}
	preSplitStripe, valid := storeio.AdmittedCompactPrimaryStripe(
		preSplitLease.Page(), members[0].Table.storeID, preSplitRoute.Bucket,
	)
	preSplitLease.Release()
	if !valid || preSplitStripe.Len() != seedRows ||
		preSplitStripe.Len() <= storeio.CommonPrimaryLeafWideSlots {
		t.Fatalf("pre-split unindexed stripe = %d rows/valid=%v, want %d rows wider than 256",
			preSplitStripe.Len(), valid, seedRows)
	}
	before := group.Stats()
	if before.AppliedIndex != uint64(seedRows) ||
		before.CheckpointAppliedIndex != structuralCertificationBatchRows ||
		before.TransactionHighWater != uint64(seedBatches) ||
		before.CheckpointTransactions != 1 || before.PhysicalCheckpoints != 2 {
		t.Fatalf("pre-split stats = %+v", before)
	}
	targetGenerationBefore := members[0].Table.Generation()
	targetSplitsBefore := members[0].Table.Stats().PrimaryLeafSplits
	idleDurableBefore := members[1].Table.DurableGeneration()

	fault := errors.New("stop after structural prepare")
	preparedAfterCertification := false
	previousHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterPrepareAppend {
			preparedAfterCertification = group.certTxn.Load() == group.txn
			return fault
		}
		return nil
	}
	err = structuralCertificationBatchWithValue(
		t, group, members, uint64(seedRows+1), targetOnly, &callbackCount,
		finalValue,
	)
	checkpointGroupFaultHook = previousHook
	if !errors.Is(err, fault) {
		t.Fatalf("faulted split admission = %v, want %v", err, fault)
	}
	if !preparedAfterCertification {
		t.Fatal("fault hook did not observe local shape after preceding certification")
	}
	if callbackCount != seedBatches+1 {
		t.Fatalf("faulted split callbacks = %d, want %d", callbackCount, seedBatches+1)
	}
	faulted := group.Stats()
	if faulted.AppliedIndex != before.AppliedIndex ||
		faulted.TransactionHighWater != before.TransactionHighWater ||
		faulted.CheckpointAppliedIndex != before.AppliedIndex ||
		faulted.CheckpointTransactions != before.TransactionHighWater ||
		faulted.Checkpoints != before.Checkpoints+1 ||
		faulted.PhysicalCheckpoints != before.PhysicalCheckpoints {
		t.Fatalf("faulted split state before=%+v after=%+v", before, faulted)
	}
	if got := members[0].Table.Generation(); got <= targetGenerationBefore {
		t.Fatalf("faulted split did not publish its content-equivalent shape: generation=%d before=%d",
			got, targetGenerationBefore)
	}
	if got := members[0].Table.Stats().PrimaryLeafSplits; got != targetSplitsBefore+1 {
		t.Fatalf("faulted split count=%d, want %d", got, targetSplitsBefore+1)
	}
	if got := members[1].Table.DurableGeneration(); got != idleDurableBefore {
		t.Fatalf("faulted split advanced idle generation to %d from %d", got, idleDurableBefore)
	}
	// The post-prepare hook simulates an interruption after an uncommitted
	// conditional prepare. Its API contract requires reopening before any
	// retry, so the original owner must still expose only the certified prefix
	// while retaining the old snapshot view.
	for _, member := range members {
		requireStructuralCertificationRowsWithValue(
			t, member.Table, 0, seedRows, true, structuralCertificationWideValue,
		)
		requireStructuralCertificationRowsWithValue(
			t, member.Table, seedRows, finalRows, false, structuralCertificationWideValue,
		)
	}
	requireStructuralCertificationSnapshotRowsWithValue(
		t, heldSnapshot, 0, structuralCertificationBatchRows, true,
		structuralCertificationWideValue,
	)
	requireStructuralCertificationSnapshotRowsWithValue(
		t, heldSnapshot, structuralCertificationBatchRows,
		finalRows, false, structuralCertificationWideValue,
	)
	faultImage := copyCheckpointGroupDirectory(t, dir)

	// The failed prepare has no decision. The preceding certificate is the only
	// durable change, so a copied image must reopen at the exact seed cut and
	// accept the same next-index batch without evaluating it twice.
	faultRecovered, _, faultReopened := openStructuralCertificationCopy(t, faultImage, options)
	faultRecoveredStats := faultReopened.Stats()
	if faultRecoveredStats.AppliedIndex != uint64(seedRows) ||
		faultRecoveredStats.CheckpointAppliedIndex != uint64(seedRows) ||
		faultRecoveredStats.TransactionHighWater != uint64(seedBatches) {
		t.Fatalf("faulted image recovered stats = %+v", faultRecoveredStats)
	}
	for _, collection := range faultRecovered {
		requireStructuralCertificationRowsWithValue(
			t, collection, 0, seedRows, true, structuralCertificationWideValue,
		)
		requireStructuralCertificationRowsWithValue(
			t, collection, seedRows, finalRows, false, structuralCertificationWideValue,
		)
	}
	faultRecoveryCallbacks := 0
	if err := structuralCertificationBatchWithValue(
		t, faultReopened, structuralNamedTablesFromHandles(faultRecovered),
		uint64(seedRows+1), targetOnly, &faultRecoveryCallbacks,
		finalValue,
	); err != nil {
		t.Fatalf("faulted image exact retry: %v", err)
	}
	if faultRecoveryCallbacks != 1 {
		t.Fatalf("faulted image retry callbacks = %d, want 1", faultRecoveryCallbacks)
	}
	// Preserve a copy immediately after the successful exact replay, before a
	// full checkpoint. It contains the mixed physical roots and the
	// uncertified decision that recovery must discard and replay.
	mixedImage := copyCheckpointGroupDirectory(t, faultImage)
	if err := faultReopened.Checkpoint(); err != nil {
		t.Fatalf("faulted image final checkpoint: %v", err)
	}
	if got := faultReopened.CheckpointAppliedIndex(); got != uint64(finalRows) {
		t.Fatalf("faulted image final checkpoint = %d, want %d", got, finalRows)
	}
	requireStructuralCertificationRowsWithValue(
		t, faultRecovered[0], 0, finalRows, true, finalValue,
	)
	requireStructuralCertificationRowsWithValue(
		t, faultRecovered[1], 0, seedRows, true, structuralCertificationWideValue,
	)

	mixedRecovered, _, mixedReopened := openStructuralCertificationCopy(t, mixedImage, options)
	mixedStats := mixedReopened.Stats()
	if mixedStats.AppliedIndex != uint64(seedRows) ||
		mixedStats.CheckpointAppliedIndex != uint64(seedRows) ||
		mixedStats.TransactionHighWater != uint64(seedBatches) {
		t.Fatalf("mixed-root recovered stats = %+v", mixedStats)
	}
	for _, collection := range mixedRecovered {
		requireStructuralCertificationRowsWithValue(
			t, collection, 0, seedRows, true, structuralCertificationWideValue,
		)
		requireStructuralCertificationRowsWithValue(
			t, collection, seedRows, finalRows, false, structuralCertificationWideValue,
		)
	}
	callbackCount = 0
	if err := structuralCertificationBatchWithValue(
		t, mixedReopened, structuralNamedTablesFromHandles(mixedRecovered),
		uint64(seedRows+1), targetOnly, &callbackCount, finalValue,
	); err != nil {
		t.Fatalf("mixed-root exact next-index retry: %v", err)
	}
	if callbackCount != 1 {
		t.Fatalf("mixed-root recovery callbacks = %d, want 1", callbackCount)
	}
	if err := mixedReopened.Checkpoint(); err != nil {
		t.Fatalf("mixed-root recovery full checkpoint: %v", err)
	}
	if got := mixedReopened.CheckpointAppliedIndex(); got != uint64(finalRows) {
		t.Fatalf("mixed-root recovered final checkpoint = %d, want %d", got, finalRows)
	}
	requireStructuralCertificationRowsWithValue(
		t, mixedRecovered[0], 0, finalRows, true, finalValue,
	)
	requireStructuralCertificationRowsWithValue(
		t, mixedRecovered[1], 0, seedRows, true, structuralCertificationWideValue,
	)
}
