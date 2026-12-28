package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// TestCheckpointGroupStructuralSplitCertificatePreflightRejectsTerminalMember
// verifies that the certification retry remains an all-member preflight. A
// terminal recycle counter on the idle member rejects the split before any
// certificate, root, marker, or logical publication changes; repairing that
// member permits the exact same batch to retry once.
func TestCheckpointGroupStructuralSplitCertificatePreflightRejectsTerminalMember(t *testing.T) {
	indexedOptions := structuralCertificationExactOptions(structuralCertificationOptions())
	dir, members, _, group, _ := newStructuralCertificationGroupWithOptions(t, indexedOptions)
	allMembers := map[string]bool{"system": true, "user": true}
	targetOnly := map[string]bool{"system": true}
	callbackCount := 0
	for batch := 0; batch < 4; batch++ {
		if err := structuralCertificationBatch(
			t, group, members,
			uint64(batch*structuralCertificationBatchRows+1),
			allMembers, &callbackCount,
		); err != nil {
			t.Fatalf("seed batch %d: %v", batch, err)
		}
	}
	idle := members[1].Table
	originalRecycleCount := idle.journal.Header().RecycleCount
	checkpointGroupTestRewriteLiveJournalHeader(
		t, group, idle,
		func(header *storeio.RecoveryJournalHeader) {
			header.RecycleCount = ^uint64(0)
		},
	)
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeTargetGeneration := members[0].Table.Generation()
	if err := structuralCertificationBatch(
		t, group, members[:1], 257, targetOnly, &callbackCount,
	); !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("terminal split admission = %v, want sequence exhaustion", err)
	}
	if callbackCount != 5 {
		t.Fatalf("terminal rejection callbacks = %d, want one callback before certifier preflight", callbackCount)
	}
	if got := members[0].Table.Generation(); got != beforeTargetGeneration {
		t.Fatalf("terminal rejection advanced target generation to %d from %d",
			got, beforeTargetGeneration)
	}
	if after := group.Stats(); after != beforeStats {
		t.Fatalf("terminal rejection changed stats: before=%+v after=%+v", beforeStats, after)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, beforeDirectory)
	checkpointGroupTestRewriteLiveJournalHeader(
		t, group, idle,
		func(header *storeio.RecoveryJournalHeader) {
			header.RecycleCount = originalRecycleCount
		},
	)
	if err := structuralCertificationBatch(
		t, group, members[:1], 257, targetOnly, &callbackCount,
	); err != nil {
		t.Fatalf("repaired exact split retry: %v", err)
	}
	if callbackCount != 6 {
		t.Fatalf("repaired retry callbacks = %d, want one callback after certifier preflight", callbackCount)
	}
}

// TestCheckpointGroupStructuralSplitMixedMemberRoots exercises the mixed-root
// state after structural certification. The narrow member performs the local
// physical fold for the split while the wider member has only a certified
// journal suffix and stays at its previous physical root. Recovery discards the
// uncertified split and accepts the exact next-index replay under the same
// asymmetric public options.
func TestCheckpointGroupStructuralSplitMixedMemberRoots(t *testing.T) {
	smallOptions := structuralCertificationExactOptions(syncPrimaryJournalTestOptions())
	smallOptions.MaxBatchDocuments = 1
	smallOptions.MaxKeyBytes = 64
	smallOptions.InlineValueBytes = 512
	smallOptions.MaxDocumentBytes = 512
	// Leave ample sealed room for the one-row structural transaction itself;
	// the 1 MiB versus 2 MiB asymmetry still makes the later member-local
	// journal fold observable without forcing a group-wide pressure checkpoint
	// during the split admission.
	smallOptions.SealedRecoveryJournalBytes = 1 << 20
	smallOptions.PortableSealedCapacity = true
	wideOptions := smallOptions
	wideOptions.SealedRecoveryJournalBytes = 2 << 20
	for name, options := range map[string]Options{
		"small": smallOptions,
		"wide":  wideOptions,
	} {
		if _, err := options.normalized(); err != nil {
			t.Fatalf("%s member options: %v", name, err)
		}
	}

	dir := t.TempDir()
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", smallOptions),
		openTxnNamedTable(t, dir, "user", wideOptions),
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

	callbackCount := 0
	putRow := func(applied uint64, memberName string, row int) error {
		return group.Update(applied, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
			callbackCount++
			write, err := batch.Table(memberName)
			if err != nil {
				return err
			}
			key := []byte(fmt.Sprintf("row-%08d", row))
			value := []byte(fmt.Sprintf(`{"n":%d}`, row))
			return write.Put(key, value)
		})
	}
	for row := 0; row < 256; row++ {
		if err := putRow(uint64(row+1), "system", row); err != nil {
			t.Fatalf("seed row %d: %v", row, err)
		}
	}
	// Keep the small sealed journal from becoming the reason for a group
	// pressure retry during setup. The split below is the only update whose
	// local fold is observed in the mixed physical state.
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("seed checkpoint: %v", err)
	}
	if err := putRow(257, "user", 0); err != nil {
		t.Fatalf("uncertified idle-member suffix: %v", err)
	}
	beforeSplit := group.Stats()
	if beforeSplit.TransactionHighWater != 257 ||
		beforeSplit.CheckpointTransactions != 256 ||
		beforeSplit.CheckpointAppliedIndex != 256 {
		t.Fatalf("pre-split certified suffix = %+v", beforeSplit)
	}
	small := members[0].Table
	wide := members[1].Table
	smallBefore := small.DurableGeneration()
	wideBefore := wide.DurableGeneration()
	physicalBefore := beforeSplit.PhysicalCheckpoints
	if err := putRow(258, "system", 256); err != nil {
		t.Fatalf("structural split with asymmetric members: %v", err)
	}
	afterSplit := group.Stats()
	if afterSplit.AppliedIndex != 258 || afterSplit.CheckpointAppliedIndex != 257 ||
		afterSplit.TransactionHighWater != 258 || afterSplit.CheckpointTransactions != 257 ||
		afterSplit.Checkpoints != beforeSplit.Checkpoints+1 ||
		afterSplit.PhysicalCheckpoints != physicalBefore ||
		afterSplit.PressureCheckpoints != beforeSplit.PressureCheckpoints {
		t.Fatalf("mixed structural state before=%+v after=%+v", beforeSplit, afterSplit)
	}
	if small.DurableGeneration() <= smallBefore || wide.DurableGeneration() != wideBefore {
		t.Fatalf("mixed structural roots small=%d/%d wide=%d/%d",
			small.DurableGeneration(), smallBefore, wide.DurableGeneration(), wideBefore)
	}
	if callbackCount != 258 {
		t.Fatalf("structural callbacks = %d, want one callback per update", callbackCount)
	}
	crashImage := copyCheckpointGroupDirectory(t, dir)

	requests := make([]TransactionTableOpen, 2)
	files := make([]*os.File, 2)
	names := []string{"system", "user"}
	options := []Options{smallOptions, wideOptions}
	for index, name := range names {
		file, openErr := os.OpenFile(filepath.Join(crashImage, name+".vjc"), os.O_RDWR, 0)
		if openErr != nil {
			t.Fatal(openErr)
		}
		files[index] = file
		requests[index] = TransactionTableOpen{File: file, Options: options[index]}
	}
	recoveredTables, recoveredLog, recoveredGroup, openErr :=
		OpenTablesWithCheckpointGroup(
			crashImage, TxnLogOptions{}, requests, names,
			CheckpointGroupOptions{CheckpointEvery: 128},
		)
	if openErr != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("reopen mixed structural suffix: %v", openErr)
	}
	t.Cleanup(func() {
		_ = recoveredGroup.Close()
		for _, collection := range recoveredTables {
			_ = collection.Close()
		}
		_ = recoveredLog.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
	recoveredStats := recoveredGroup.Stats()
	if recoveredStats.AppliedIndex != 257 ||
		recoveredStats.CheckpointAppliedIndex != 257 ||
		recoveredStats.TransactionHighWater != 257 ||
		recoveredStats.CheckpointTransactions != 257 {
		t.Fatalf("recovered mixed structural cut = %+v", recoveredStats)
	}
	requireStructuralCertificationRows(t, recoveredTables[0], 0, 256, true)
	requireStructuralCertificationRows(t, recoveredTables[0], 256, 320, false)
	requireStructuralCertificationRows(t, recoveredTables[1], 0, 1, true)
	requireStructuralCertificationRows(t, recoveredTables[1], 1, 320, false)
	if err := recoveredGroup.Update(258, structuralNamedTablesFromHandles(recoveredTables),
		defaultTxnLimits(), func(batch *DatabaseBatch) error {
			write, err := batch.Table("system")
			if err != nil {
				return err
			}
			return write.Put([]byte("row-00000256"), []byte(`{"n":256}`))
		}); err != nil {
		t.Fatalf("exact next-index structural replay: %v", err)
	}
	if err := recoveredGroup.Checkpoint(); err != nil {
		t.Fatalf("mixed structural replay checkpoint: %v", err)
	}
	finalStats := recoveredGroup.Stats()
	if finalStats.AppliedIndex != 258 || finalStats.CheckpointAppliedIndex != 258 ||
		finalStats.TransactionHighWater != 258 || finalStats.CheckpointTransactions != 258 {
		t.Fatalf("mixed structural final stats = %+v", finalStats)
	}
	requireStructuralCertificationRows(t, recoveredTables[0], 0, 257, true)
	requireStructuralCertificationRows(t, recoveredTables[0], 257, 320, false)
	requireStructuralCertificationRows(t, recoveredTables[1], 0, 1, true)
	requireStructuralCertificationRows(t, recoveredTables[1], 1, 320, false)
}

// TestCheckpointGroupStructuralSplitCertifiesBeforeOverlayPressure proves the
// two bounded retries in one real transition. The first dirty member needs a
// leaf split with no pending overlay, so it emits the private certification
// sentinel. The second dirty member then crosses its supported public overlay
// bucket window, forcing the ordinary full-group pressure checkpoint. The
// callback and logical transaction remain single-shot throughout both retries.
func TestCheckpointGroupStructuralSplitCertifiesBeforeOverlayPressure(t *testing.T) {
	options := syncPrimaryJournalTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.InlineValueBytes = 1024
	options.MaxDocumentBytes = 1 << 10
	options.BufferCount = 768
	options.ResidentBytes = 32 << 20
	normalizedOptions, err := options.normalized()
	if err != nil {
		t.Fatalf("overlay pressure options: %v", err)
	}
	systemOptions := structuralCertificationExactOptions(options)
	// Exact posting maintenance adds bounded descriptors to the system
	// transaction geometry; leave the user table at the smaller arena
	// because it is the member whose overlay bucket limit this test crosses.
	systemOptions.BufferCount = 1024
	if _, err := systemOptions.normalized(); err != nil {
		t.Fatalf("indexed system options: %v", err)
	}

	dir := t.TempDir()
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", systemOptions),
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
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })

	const corpusSize = 12_000
	keys := make([]string, corpusSize)
	for index := range keys {
		keys[index] = fmt.Sprintf("primary-key-%09d", index)
	}
	canonicalValue := func(value int) []byte {
		raw := fmt.Appendf(
			nil, `{"v":%d,"w":10,"payload":%q}`,
			value, strings.Repeat("x", 256),
		)
		canonical, err := vibejson.AppendCanonicalize(nil, raw)
		if err != nil {
			t.Fatalf("canonical pressure value %d: %v", value, err)
		}
		return canonical
	}
	seedValue := func(row int) []byte {
		raw := fmt.Appendf(
			nil, `{"v":0,"w":10,"payload":%q}`,
			structuralCertificationPayload(row, 768),
		)
		canonical, err := vibejson.AppendCanonicalize(nil, raw)
		if err != nil {
			t.Fatalf("canonical pressure seed row %d: %v", row, err)
		}
		return canonical
	}
	valueFor := func(value int) []byte {
		return canonicalValue(value)
	}
	writeRange := func(
		member NamedTable, firstApplied uint64, start, end int,
		value func(int) []byte,
	) error {
		return group.UpdateConsecutive(
			firstApplied, firstApplied+uint64(end-start)-1,
			[]NamedTable{member}, defaultTxnLimits(),
			func(batch *DatabaseBatch) error {
				write, err := batch.Table(member.Name)
				if err != nil {
					return err
				}
				for index := start; index < end; index++ {
					if err := write.Put([]byte(keys[index]), value(index)); err != nil {
						return err
					}
				}
				return nil
			},
		)
	}
	// The system's exact /n index retains the 256-slot geometry, so four
	// 64-row publications fill one leaf. User rows are seeded separately so the
	// later user overlay can be the second dirty member after the system split
	// has crossed the certification boundary.
	for batch := 0; batch < 4; batch++ {
		start := batch * structuralCertificationBatchRows
		if err := writeRange(
			members[0], uint64(start+1), start, start+structuralCertificationBatchRows,
			func(index int) []byte {
				return []byte(fmt.Sprintf(`{"n":%d}`, index))
			},
		); err != nil {
			t.Fatalf("system seed batch %d: %v", batch, err)
		}
	}
	userSeedStart := 256
	userSeedRows := corpusSize
	for start := 0; start < userSeedRows; start += structuralCertificationBatchRows {
		end := min(start+structuralCertificationBatchRows, userSeedRows)
		firstApplied := uint64(userSeedStart + start + 1)
		if err := writeRange(
			members[1], firstApplied, start, end,
			seedValue,
		); err != nil {
			t.Fatalf("user seed range [%d,%d): %v", start, end, err)
		}
	}
	// Saturated, high-entropy 64 KiB leaves decline changed-row overlay batches.
	// Rewrite the corpus with same-shape short values and checkpoint once; this
	// preserves its route buckets while leaving scalar overlay replacements room
	// below the leaf extent ceiling for the actual pressure exercise.
	countBuckets := func() int {
		state := members[1].Table.state.Load()
		seen := make(map[storeio.BucketID]struct{})
		for _, key := range keys {
			route, routeErr := members[1].Table.currentPrimaryResidentRoute(
				state, []byte(key),
			)
			if routeErr != nil {
				t.Fatalf("route compacted user key %q: %v", key, routeErr)
			}
			seen[route.Bucket] = struct{}{}
		}
		return len(seen)
	}
	userBucketsBeforeShrink := countBuckets()
	userShrinkStart := userSeedStart + userSeedRows
	for start := 0; start < userSeedRows; start += structuralCertificationBatchRows {
		end := min(start+structuralCertificationBatchRows, userSeedRows)
		firstApplied := uint64(userShrinkStart + start + 1)
		if err := writeRange(
			members[1], firstApplied, start, end,
			func(int) []byte { return canonicalValue(0) },
		); err != nil {
			t.Fatalf("user compacting range [%d,%d): %v", start, end, err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("seed checkpoint: %v", err)
	}
	if userBucketsAfterShrink := countBuckets(); userBucketsAfterShrink < userBucketsBeforeShrink ||
		userBucketsAfterShrink <= normalizedOptions.primaryUnifiedOverlayBuckets {
		t.Fatalf("user route buckets after compacting = %d, before = %d, overlay limit = %d",
			userBucketsAfterShrink, userBucketsBeforeShrink,
			normalizedOptions.primaryUnifiedOverlayBuckets)
	}
	seedApplied := uint64(userShrinkStart + userSeedRows)
	baseline := group.Stats()
	if baseline.AppliedIndex != seedApplied ||
		baseline.CheckpointAppliedIndex != seedApplied ||
		baseline.TransactionHighWater != baseline.CheckpointTransactions {
		t.Fatalf("seed group state = %+v", baseline)
	}

	user := members[1].Table
	pressureLimit := user.options.primaryUnifiedOverlayBuckets
	if pressureLimit <= 1 || pressureLimit >= primaryUnifiedOverlayBuckets {
		t.Fatalf("overlay pressure limit = %d, want (1,%d)",
			pressureLimit, primaryUnifiedOverlayBuckets)
	}
	state := user.state.Load()
	seen := make(map[storeio.BucketID]struct{}, pressureLimit+1)
	targets := make([]int, 0, pressureLimit+1)
	for index, key := range keys {
		route, routeErr := user.currentPrimaryResidentRoute(state, []byte(key))
		if routeErr != nil {
			t.Fatalf("route seed key %q: %v", key, routeErr)
		}
		if route.Ref.Length >= storeio.CommonPrimaryLeafMaxExtentBytes {
			t.Fatalf("compacted user bucket %d extent=%d, want headroom below %d",
				route.Bucket, route.Ref.Length, storeio.CommonPrimaryLeafMaxExtentBytes)
		}
		if _, exists := seen[route.Bucket]; exists {
			continue
		}
		seen[route.Bucket] = struct{}{}
		targets = append(targets, index)
		if len(targets) == pressureLimit+1 {
			break
		}
	}
	if len(targets) != pressureLimit+1 {
		t.Fatalf("routed pressure targets = %d, want %d", len(targets), pressureLimit+1)
	}
	preCount := min(pressureLimit-1, structuralCertificationBatchRows)
	if preCount <= 0 || pressureLimit+1-preCount > structuralCertificationBatchRows {
		t.Fatalf("overlay pressure split sizes pre=%d limit=%d", preCount, pressureLimit)
	}
	writeTargets := func(
		applied uint64, targetMembers []NamedTable, start, end, value int,
	) error {
		return group.Update(applied, targetMembers, defaultTxnLimits(), func(batch *DatabaseBatch) error {
			for _, member := range targetMembers {
				write, err := batch.Table(member.Name)
				if err != nil {
					return err
				}
				for _, target := range targets[start:end] {
					if err := write.Put([]byte(keys[target]), valueFor(value)); err != nil {
						return err
					}
				}
			}
			return nil
		})
	}
	if err := writeTargets(seedApplied+1, members[1:], 0, preCount, 1); err != nil {
		t.Fatalf("uncertified overlay prefix: %v", err)
	}
	before := group.Stats()
	beforeOverlayBuckets := user.overlay().bucketCount.Load()
	if before.CheckpointAppliedIndex != baseline.CheckpointAppliedIndex ||
		before.TransactionHighWater != baseline.TransactionHighWater+1 ||
		int(beforeOverlayBuckets) != preCount || int(beforeOverlayBuckets) >= pressureLimit {
		t.Fatalf("overlay prefix state = %+v buckets=%d limit=%d",
			before, beforeOverlayBuckets, pressureLimit)
	}
	if int(beforeOverlayBuckets)+pressureLimit+1-preCount <= pressureLimit {
		t.Fatalf("overlay batch would not cross limit: buckets=%d pre=%d limit=%d",
			beforeOverlayBuckets, preCount, pressureLimit)
	}

	system := members[0].Table
	systemGenerationBefore := system.Generation()
	systemSplitsBefore := system.Stats().PrimaryLeafSplits
	physicalHooks := 0
	splitObservedDuringPhysicalFold := false
	previousHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterPhysicalCheckpoint {
			physicalHooks++
			if group.certTxn.Load() == group.txn &&
				system.Generation() > systemGenerationBefore &&
				system.Stats().PrimaryLeafSplits > systemSplitsBefore {
				splitObservedDuringPhysicalFold = true
			}
		}
		return nil
	}
	callbackCount := 0
	err = group.Update(seedApplied+2, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		callbackCount++
		system, err := batch.Table("system")
		if err != nil {
			return err
		}
		if err := system.Put([]byte("primary-key-000000256"), []byte(`{"n":256}`)); err != nil {
			return err
		}
		userBatch, err := batch.Table("user")
		if err != nil {
			return err
		}
		for _, target := range targets[preCount:] {
			if err := userBatch.Put([]byte(keys[target]), valueFor(2)); err != nil {
				return err
			}
		}
		return nil
	})
	checkpointGroupFaultHook = previousHook
	if err != nil {
		t.Fatalf("certification then overlay pressure update: %v", err)
	}
	if callbackCount != 1 {
		t.Fatalf("overlay pressure callbacks = %d, want one", callbackCount)
	}
	if physicalHooks < 2 || !splitObservedDuringPhysicalFold {
		t.Fatalf("retry order physicalHooks=%d splitObservedDuringPhysicalFold=%v before=%+v after=%+v",
			physicalHooks, splitObservedDuringPhysicalFold, before, group.Stats())
	}
	after := group.Stats()
	if after.AppliedIndex != before.AppliedIndex+1 ||
		after.TransactionHighWater != before.TransactionHighWater+1 ||
		after.CheckpointAppliedIndex != before.AppliedIndex ||
		after.CheckpointTransactions != before.TransactionHighWater ||
		after.Checkpoints != before.Checkpoints+1 ||
		after.PhysicalCheckpoints != before.PhysicalCheckpoints+2 ||
		after.PressureCheckpoints != before.PressureCheckpoints+1 {
		t.Fatalf("certification/pressure stats before=%+v after=%+v", before, after)
	}
	if got := user.overlay().bucketCount.Load(); got >= uint32(pressureLimit) {
		t.Fatalf("overlay retained %d buckets after pressure admission, limit=%d",
			got, pressureLimit)
	}
	for index, target := range targets {
		want := valueFor(2)
		if index < preCount {
			want = valueFor(1)
		}
		got, found, readErr := user.AppendRaw(nil, []byte(keys[target]))
		if readErr != nil || !found || string(got) != string(want) {
			t.Fatalf("user pressure row %q = %q/%v/%v, want %q",
				keys[target], got, found, readErr, want)
		}
	}
	if got, found, readErr := members[0].Table.AppendRaw(
		nil, []byte("primary-key-000000256"),
	); readErr != nil || !found || string(got) != `{"n":256}` {
		t.Fatalf("system split row = %q/%v/%v", got, found, readErr)
	}
}
