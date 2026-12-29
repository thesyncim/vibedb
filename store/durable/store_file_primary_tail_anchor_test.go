package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func TestCheckpointGroupTailEarlierDescendantUpdateUsesPressureFallback(t *testing.T) {
	_, members, group := newTailSplitFixture(t, 4096)
	user := members[1].Table
	if err := group.writeTailSplitRows(members[1:], "user", 0); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint seed: %v", err)
	}
	for _, start := range []int{64, 128} {
		if err := group.writeTailSplitRows(members[1:], "user", start); err != nil {
			t.Fatalf("append rows from %d: %v", start, err)
		}
	}
	lineage := user.primaryTailSplit
	if lineage == nil || len(lineage.leaves) < 2 {
		t.Fatalf("tail lineage missing: %+v", lineage)
	}
	lastBucketValue, ok := storeio.MakeTabletLocalIdentityBucket(
		lineage.tabletID, uint32(lineage.leaves[len(lineage.leaves)-1].localID),
	)
	if !ok {
		t.Fatal("invalid trailing descendant identity")
	}
	state := user.state.Load()
	var earlierKey []byte
	for row := 0; row < 192; row++ {
		key := []byte(fmt.Sprintf("tail-row-%08d", row))
		route, routeErr := user.currentPrimaryResidentRoute(state, key)
		if routeErr != nil {
			t.Fatalf("resolve earlier candidate %q: %v", key, routeErr)
		}
		if uint32(route.Bucket) != lastBucketValue {
			earlierKey = key
			break
		}
	}
	if len(earlierKey) == 0 {
		t.Fatal("no row routed to an earlier tail descendant")
	}
	baseline := group.Stats()
	newValue := []byte(`{"n":999999,"payload":"updated earlier descendant"}`)
	err := group.UpdateConsecutive(
		193, 193, members[1:], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("user")
			if err != nil {
				return err
			}
			return write.Put(earlierKey, newValue)
		},
	)
	if err != nil {
		t.Fatalf("earlier descendant update through pressure fallback: %v", err)
	}
	after := group.Stats()
	if after.PressureCheckpoints != baseline.PressureCheckpoints+1 ||
		after.PhysicalCheckpoints != baseline.PhysicalCheckpoints+uint64(len(members)) ||
		after.AppliedIndex != 193 || user.primaryTailSplit != nil {
		t.Fatalf("earlier update fallback before=%+v after=%+v lineage=%v",
			baseline, after, user.primaryTailSplit != nil)
	}
	got, found, readErr := user.AppendRaw(nil, earlierKey)
	if readErr != nil || !found || string(got) != string(newValue) {
		t.Fatalf("earlier descendant value = %q/%v/%v want %q", got, found, readErr, newValue)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after earlier-descendant fallback: %v", err)
	}
	assertTailSplitPersistedVerify(t, user, 192)
}

func TestCheckpointGroupTailAnchorPressureUsesPhysicalFallback(t *testing.T) {
	const rows = storeio.SegmentedTabletRouterRowsPerPage
	options := txnTestOptions()
	options.ResidentBytes = 512 << 20
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.InlineValueBytes = 64 << 10
	options.MaxDocumentBytes = 64 << 10
	dir := t.TempDir()
	system := openTxnNamedTable(t, dir, "system", options)
	userFile, err := os.OpenFile(
		filepath.Join(dir, "user.vjc"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600,
	)
	if err != nil {
		t.Fatalf("create user file: %v", err)
	}
	t.Cleanup(func() { _ = userFile.Close() })
	seed := make([]PrimaryBulkBytesRecord, rows)
	for row := range seed {
		value := fmt.Appendf(nil, `{"n":%d,"payload":"`, row)
		value = appendWideJSONSafePattern(value, 60<<10, row*37+11)
		value = append(value, `"}`...)
		seed[row] = PrimaryBulkBytesRecord{
			Key: fmt.Appendf(nil, "row-%06d", row), Value: value,
		}
	}
	if _, err := CreateFromByteRecords(seed, userFile, options); err != nil {
		t.Fatalf("bulk seed full anchor: %v", err)
	}
	user, err := Open(userFile, options)
	if err != nil {
		t.Fatalf("open bulk-seeded user: %v", err)
	}
	t.Cleanup(func() { _ = user.Close() })
	members := []NamedTable{system, {Name: "user", Table: user}}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	seedCut := CheckpointGroupSeed{
		Applied: 9, Member: "system", Envelope: []byte(`{"seed":"anchor-pressure"}`),
	}
	seedCut.Images = checkpointGroupSeedImagesForTest(members, seedCut.Member)
	group, err := NewSeededCheckpointGroup(log, members, seedCut, CheckpointGroupOptions{
		CheckpointEvery: 4096,
	})
	if err != nil {
		t.Fatalf("NewSeededCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Seed(seedCut, system, defaultTxnLimits(), []byte("state")); err != nil {
		t.Fatalf("seed group around imported anchor image: %v", err)
	}
	if err := group.Update(seedCut.Applied, members[:1], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("system")
			if err != nil {
				return err
			}
			return write.Put([]byte("state"), []byte(`{"seed":"anchor-pressure-bound"}`))
		}); err != nil {
		t.Fatalf("bind seeded snapshot base: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("certify seeded snapshot base: %v", err)
	}
	router := user.primaryRouter.Load()
	if router == nil || router.Len() != rows {
		t.Fatalf("bulk seed resident leaves = %v, want exactly %d", router, rows)
	}
	lastKey := fmt.Appendf(nil, "row-%06d", rows-1)
	state := user.state.Load()
	resident, err := user.currentPrimaryResidentRoute(state, lastKey)
	if err != nil {
		t.Fatalf("resolve full-anchor tail route: %v", err)
	}
	for row := 0; row < 64; row++ {
		key := fmt.Appendf(nil, "row-%06d-tail-%02d", rows-1, row)
		route, routeOK := router.Route(key)
		if !routeOK || route.Bucket != resident.Bucket {
			t.Fatalf("anchor-pressure key %q routes to %v, want rightmost source bucket %d",
				key, route, resident.Bucket)
		}
	}
	var path filePrimaryMutationPath
	if err := user.acquirePrimaryRoutingPath(&path, state, lastKey, resident); err != nil {
		t.Fatalf("acquire full-anchor tail path: %v", err)
	}
	if got := path.tablet.AnchorCount(); got != 1 {
		path.Release()
		t.Fatalf("full-anchor tablet anchor count = %d, want 1", got)
	}
	if got := path.anchor.Count(); got != rows {
		path.Release()
		t.Fatalf("rightmost anchor rows = %d, want %d", got, rows)
	}
	rightFence := append(append([]byte(nil), lastKey...), '-')
	plan, err := path.tablet.PlanLeafPartition(
		&path.anchor, path.leafRoute, [][]byte{rightFence},
	)
	path.Release()
	if err != nil {
		t.Fatalf("plan split in full anchor: %v", err)
	}
	if !plan.RequiresTabletRebuild() {
		t.Fatalf("one-leaf split plan = %+v, want full-tablet rebuild", plan)
	}
	if err := group.UpdateConsecutive(
		seedCut.Applied+1, seedCut.Applied+1, members[:1], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("system")
			if err != nil {
				return err
			}
			return write.Put([]byte("state"), []byte(`{"seed":"pending-anchor-pressure"}`))
		},
	); err != nil {
		t.Fatalf("leave unrelated group cut pending before anchor fallback: %v", err)
	}
	baseline := group.Stats()
	if baseline.AppliedIndex != seedCut.Applied+1 ||
		baseline.CheckpointAppliedIndex != seedCut.Applied {
		t.Fatalf("pending pressure fixture cut = %+v", baseline)
	}
	err = group.UpdateConsecutive(
		seedCut.Applied+2, seedCut.Applied+65, members[1:], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("user")
			if err != nil {
				return err
			}
			for row := 0; row < 64; row++ {
				key := fmt.Appendf(nil, "row-%06d-tail-%02d", rows-1, row)
				if err := write.Put(
					key,
					anchorPressureQualificationValue(row),
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("append beyond localized anchor budget: %v", err)
	}
	after := group.Stats()
	if after.PressureCheckpoints != baseline.PressureCheckpoints+1 ||
		after.PhysicalCheckpoints != baseline.PhysicalCheckpoints+uint64(len(members)) ||
		after.AppliedIndex != seedCut.Applied+65 || user.primaryTailSplit != nil {
		t.Fatalf("anchor pressure fallback before=%+v after=%+v lineage=%v user=%+v",
			baseline, after, user.primaryTailSplit != nil, user.Stats())
	}
	for row := 0; row < rows; row++ {
		key := fmt.Appendf(nil, "row-%06d", row)
		got, found, readErr := user.AppendRaw(nil, key)
		if readErr != nil || !found || len(got) == 0 {
			t.Fatalf("anchor seed row %q = %q/%v/%v", key, got, found, readErr)
		}
	}
	for row := 0; row < 64; row++ {
		key := fmt.Appendf(nil, "row-%06d-tail-%02d", rows-1, row)
		got, found, readErr := user.AppendRaw(nil, key)
		want := anchorPressureQualificationValue(row)
		if readErr != nil || !found || string(got) != string(want) {
			t.Fatalf("anchor-pressure row %q = %q/%v/%v want %q", key, got,
				found, readErr, want)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after anchor fallback: %v", err)
	}
	assertTailSplitPersistedVerify(t, user, rows+64)
	assertFreeSetMirror(t, user, "full-anchor tail fallback")
}

func TestCheckpointGroupTailAnchorPressureAfterCertifyUsesPhysicalFallback(t *testing.T) {
	const rows = storeio.SegmentedTabletRouterRowsPerPage
	options := txnTestOptions()
	options.ResidentBytes = 512 << 20
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.InlineValueBytes = 64 << 10
	options.MaxDocumentBytes = 64 << 10
	dir := t.TempDir()
	system := openTxnNamedTable(t, dir, "system", options)
	userFile, err := os.OpenFile(
		filepath.Join(dir, "user.vjc"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600,
	)
	if err != nil {
		t.Fatalf("create user file: %v", err)
	}
	t.Cleanup(func() { _ = userFile.Close() })
	seed := make([]PrimaryBulkBytesRecord, rows)
	for row := range seed {
		value := fmt.Appendf(nil, `{"n":%d,"payload":"`, row)
		value = appendWideJSONSafePattern(value, 60<<10, row*37+11)
		value = append(value, `"}`...)
		seed[row] = PrimaryBulkBytesRecord{
			Key: fmt.Appendf(nil, "row-%06d", row), Value: value,
		}
	}
	if _, err := CreateFromByteRecords(seed, userFile, options); err != nil {
		t.Fatalf("bulk seed full anchor: %v", err)
	}
	user, err := Open(userFile, options)
	if err != nil {
		t.Fatalf("open bulk-seeded user: %v", err)
	}
	t.Cleanup(func() { _ = user.Close() })
	members := []NamedTable{system, {Name: "user", Table: user}}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	seedCut := CheckpointGroupSeed{
		Applied: 9, Member: "system", Envelope: []byte(`{"seed":"anchor-pressure-cert"}`),
	}
	seedCut.Images = checkpointGroupSeedImagesForTest(members, seedCut.Member)
	group, err := NewSeededCheckpointGroup(log, members, seedCut, CheckpointGroupOptions{
		CheckpointEvery: 4096,
	})
	if err != nil {
		t.Fatalf("NewSeededCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Seed(seedCut, system, defaultTxnLimits(), []byte("state")); err != nil {
		t.Fatalf("seed group around imported anchor image: %v", err)
	}
	if err := group.Update(seedCut.Applied, members[:1], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("system")
			if err != nil {
				return err
			}
			return write.Put([]byte("state"), []byte(`{"seed":"anchor-pressure-cert-bound"}`))
		}); err != nil {
		t.Fatalf("bind seeded snapshot base: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("certify seeded snapshot base: %v", err)
	}
	// Leave system with a certified but physically unfolded cut (certTxn == visibleTxn,
	// foldedTxn < txn). A tail-pressure rejection on user must still trigger a group
	// pressure checkpoint to fold system rather than treating certTxn == visibleTxn as folded.
	if err := group.UpdateConsecutive(
		seedCut.Applied+1, seedCut.Applied+1, members[:1], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("system")
			if err != nil {
				return err
			}
			return write.Put([]byte("state"), []byte(`{"seed":"certified-not-folded"}`))
		},
	); err != nil {
		t.Fatalf("leave system cut pending before certify: %v", err)
	}
	group.mu.Lock()
	certErr := group.checkpointWALBackedLocked()
	group.mu.Unlock()
	if certErr != nil {
		t.Fatalf("checkpointWALBackedLocked: %v", certErr)
	}
	baseline := group.Stats()
	err = group.UpdateConsecutive(
		seedCut.Applied+2, seedCut.Applied+65, members[1:], defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table("user")
			if err != nil {
				return err
			}
			for row := 0; row < 64; row++ {
				key := fmt.Appendf(nil, "row-%06d-tail-%02d", rows-1, row)
				if err := write.Put(
					key,
					anchorPressureQualificationValue(row),
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("append beyond localized anchor budget after certify: %v", err)
	}
	after := group.Stats()
	if after.PressureCheckpoints != baseline.PressureCheckpoints+1 ||
		after.PhysicalCheckpoints != baseline.PhysicalCheckpoints+uint64(len(members)) ||
		after.AppliedIndex != seedCut.Applied+65 || user.primaryTailSplit != nil {
		t.Fatalf("certified-unfolded anchor pressure bypassed group checkpoint: before=%+v after=%+v lineage=%v",
			baseline, after, user.primaryTailSplit != nil)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after anchor fallback: %v", err)
	}
	assertTailSplitPersistedVerify(t, user, rows+64)
}

func tailSplitQualificationValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`,
		row, structuralCertificationPayload(row, 700),
	)
}

func anchorPressureQualificationValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`,
		row, structuralCertificationPayload(row, 12<<10),
	)
}

func requireTailSplitRow(t testing.TB, collection *Table, row int) {
	t.Helper()
	key := []byte(fmt.Sprintf("tail-row-%08d", row))
	got, found, err := collection.AppendRaw(nil, key)
	if err != nil || !found || string(got) != string(tailSplitQualificationValue(row)) {
		t.Fatalf("tail row %q = %q/%v/%v", key, got, found, err)
	}
}

func requireNonzeroTailSplitSource(t testing.TB, collection *Table) {
	t.Helper()
	lineage := collection.primaryTailSplit
	if lineage == nil || len(lineage.leaves) < 2 {
		t.Fatalf("tail lineage missing while checking source identity: %+v", lineage)
	}
	_, localID, ok := storeio.SplitTabletLocalIdentityBucket(
		uint32(lineage.source.leafRoute.Bucket),
	)
	if !ok || localID == 0 || len(lineage.leaves[0].localFloor) == 0 {
		t.Fatalf("second-window source identity/floor = localID %d valid=%v floor=%q",
			localID, ok, lineage.leaves[0].localFloor)
	}
}

func assertTailSplitPersistedVerify(t testing.TB, collection *Table, documents int) {
	t.Helper()
	report, err := Verify(collection.file)
	if err != nil {
		t.Fatalf("verify persisted tail split: %v", err)
	}
	if !report.OK() || report.Documents != documents {
		t.Fatalf("persisted tail split verify = %+v, want clean %d-document report",
			report, documents)
	}
}

func parseTailSplitRowKey(key []byte) (int, error) {
	var row int
	if _, err := fmt.Sscanf(string(key), "tail-row-%08d", &row); err != nil {
		return 0, err
	}
	return row, nil
}

func newTailSplitFixture(
	t *testing.T, checkpointEvery uint64,
) (string, []NamedTable, *CheckpointGroup) {
	t.Helper()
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
		CheckpointEvery:        checkpointEvery,
		WALBackedAdoptExisting: true,
	})
	if err != nil {
		_ = log.Close()
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() {
		_ = group.Close()
		_ = log.Close()
	})
	return dir, members, group
}

// recoverTailSplitImage reopens a crash image of the tail-split fixture taken
// while only the 64 seed rows were certified, checks that exactly that cut
// came back, replays the three uncertified batches, checkpoints, and returns
// the resulting size of the user member.
func recoverTailSplitImage(t *testing.T, image string, certified uint64) int64 {
	t.Helper()
	options := txnTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.InlineValueBytes = 2048
	options.MaxDocumentBytes = 2048
	options.ResidentBytes = 64 << 20
	collections, log, group, files := openTailCheckpointGroupCopy(t, image, options)
	if group.AppliedIndex() != certified {
		t.Fatalf("crash image applied = %d, want certified %d", group.AppliedIndex(), certified)
	}
	for row := 0; row < 64; row++ {
		requireTailSplitRow(t, collections[1], row)
	}
	if got := collections[1].Len(); got != 64 {
		t.Fatalf("crash image rows = %d, want the 64 certified rows", got)
	}
	assertTailSplitPersistedVerify(t, collections[1], 64)
	members := []NamedTable{
		{Name: "system", Table: collections[0]},
		{Name: "user", Table: collections[1]},
	}
	for _, start := range []int{64, 128, 192} {
		if err := group.writeTailSplitRows(members[1:], "user", start); err != nil {
			t.Fatalf("replay rows from %d: %v", start, err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint replayed image: %v", err)
	}
	assertTailSplitPersistedVerify(t, collections[1], 256)
	if assertFreeSetMirror(t, collections[1], "recovered tail-split image") < 0 {
		t.Fatal("recovered image never loaded its free set")
	}
	info, err := collections[1].file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	closeCheckpointGroupTestHandles(t, collections, log, group)
	for _, file := range files {
		_ = file.Close()
	}
	return info.Size()
}

func (group *CheckpointGroup) writeTailSplitRows(members []NamedTable, memberName string, start int,
) error {
	first := uint64(start + 1)
	last := first + structuralCertificationBatchRows - 1
	return group.UpdateConsecutive(
		first, last, members, defaultTxnLimits(),
		func(batch *DatabaseBatch) error {
			write, err := batch.Table(memberName)
			if err != nil {
				return err
			}
			for row := start; row < start+structuralCertificationBatchRows; row++ {
				if err := write.Put(
					[]byte(fmt.Sprintf("tail-row-%08d", row)),
					tailSplitQualificationValue(row),
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

func openTailCheckpointGroupCopy(
	t *testing.T, dir string, options Options,
) ([]*Table, *TxnLog, *CheckpointGroup, []*os.File) {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for index, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			for _, opened := range files {
				if opened != nil {
					_ = opened.Close()
				}
			}
			t.Fatalf("open copied member %q: %v", name, err)
		}
		files[index] = file
		requests[index] = TransactionTableOpen{File: file, Options: options}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 4096},
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("reopen copied group: %v", err)
	}
	return collections, log, group, files
}

func openTailCheckpointGroupCopyExpectError(
	t *testing.T, dir string, options Options,
) error {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for index, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			for _, opened := range files {
				if opened != nil {
					_ = opened.Close()
				}
			}
			return err
		}
		files[index] = file
		requests[index] = TransactionTableOpen{File: file, Options: options}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 4096},
	)
	if err == nil {
		_ = group.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
	}
	for _, file := range files {
		_ = file.Close()
	}
	return err
}
