package durable

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// TestPrimaryBatchTopologyShapeSurvivesRejectedLogicalBatch injects a journal
// failure after the content-equivalent K-way shape has committed but before the
// logical batch can publish. Advancing the structural generation is legal;
// exposing even one rejected row or posting is not. Reopen must recover the
// content-equivalent shaped graph without replaying the rejected batch.
func TestPrimaryBatchTopologyShapeSurvivesRejectedLogicalBatch(t *testing.T) {
	const rows = 1024
	getFault, restore := installJournalFaultSeam(t)
	defer restore()
	options := primaryLargeTopologyOptions(rows)
	options.Indexes = []store.IndexDefinition{
		{Name: "group", Paths: []string{"/group"}},
	}
	collection, file := openBatchTable(t, options)
	// Promote past DirectPrimaryLeafMaxBytes (8 KiB) using incompressible inline
	// rows then delete them, leaving a single routed PagePrimaryCatalog leaf
	// holding only seedKey so the rejected batch exercises localized split retention.
	const promoteRows = 32
	var promotePad [360]byte
	for i := range promoteRows {
		x := uint64(i)*2654435761 + 17
		for j := range promotePad {
			x = x*6364136223846793005 + 1442695040888963407
			promotePad[j] = '!' + byte((x>>56)%90)
			if promotePad[j] == '"' || promotePad[j] == '\\' {
				promotePad[j] = 'a'
			}
		}
		doc := fmt.Appendf(nil, `{"group":"promote","n":%d,"p":"%s"}`, i, promotePad[:])
		if _, err := collection.Put(fmt.Appendf(nil, "promote-%03d", i), doc); err != nil {
			t.Fatalf("promote seed %d: %v", i, err)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatalf("flush promote seed: %v", err)
	}
	if got := collection.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
		t.Fatalf("promote seed stayed on %v, want PagePrimaryCatalog", got)
	}
	seedKey := []byte("seed-before-rejected-batch")
	seedValue := []byte(`{"group":"seed","n":-1}`)
	if _, err := collection.Put(seedKey, seedValue); err != nil {
		t.Fatalf("seed before rejected batch: %v", err)
	}
	for i := range promoteRows {
		if _, err := collection.Delete(fmt.Appendf(nil, "promote-%03d", i)); err != nil {
			t.Fatalf("delete promote seed %d: %v", i, err)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatalf("flush promote cleanup: %v", err)
	}
	before, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	startGeneration := collection.Generation()
	startStats := collection.Stats()
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	fault.Program(storeio.JournalFaultPlan{
		Phase:       storeio.JournalFaultENOSPCAppend,
		AppendIndex: fault.Appends(),
	})
	err = collection.Update(func(batch *WriteBatch) error {
		for i := range rows {
			value := fmt.Appendf(nil, `{"group":"rejected","n":%d,"payload":"`, i)
			value = appendWideJSONSafePattern(value, 256, i*17+3)
			value = append(value, `"}`...)
			if err := batch.Put(
				[]byte(fmt.Sprintf("reject-%04d", i)),
				value,
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil || !fault.Faulted() {
		t.Fatalf("faulted logical batch = %v, fired=%v", err, fault.Faulted())
	}
	if got := collection.Generation(); got != startGeneration+1 {
		t.Fatalf("post-fault generation = %d, want shape generation %d", got, startGeneration+1)
	}
	afterStats := collection.Stats()
	if got := afterStats.PrimaryLeafSplits - startStats.PrimaryLeafSplits; got != 1 {
		t.Fatalf("rejected batch shape splits = %d, want 1", got)
	}
	if got := afterStats.PrimaryTabletRoutingRebuilds - startStats.PrimaryTabletRoutingRebuilds; got != 0 {
		t.Fatalf("rejected batch shape routing rebuilds = %d, want 0", got)
	}
	const routingBase = uint64(
		storeio.SegmentedTabletRouterAnchorPageBytes +
			storeio.GlobalTabletCatalogLocatorBytes +
			storeio.GlobalTabletCatalogTabletBytes,
	)
	if got := afterStats.PrimaryStructuralRoutingStagedBytes -
		startStats.PrimaryStructuralRoutingStagedBytes; got != routingBase {
		t.Fatalf("rejected batch shape routing staged = %d, want %d", got, routingBase)
	}
	if got := afterStats.PrimaryStructuralRoutingRetiredBytes -
		startStats.PrimaryStructuralRoutingRetiredBytes; got != routingBase {
		t.Fatalf("rejected batch shape routing retired = %d, want %d", got, routingBase)
	}
	if got := collection.Len(); got != 1 {
		t.Fatalf("rejected logical batch changed row count to %d, want seed only", got)
	}
	if got, found, readErr := collection.AppendRaw(nil, seedKey); readErr != nil ||
		!found || !bytes.Equal(got, seedValue) {
		t.Fatalf("seed after rejected batch = %q,%v,%v", got, found, readErr)
	}
	if router := collection.primaryRouter.Load(); router == nil || router.Len() <= 2 {
		t.Fatalf("rejected batch shape leaves = %v, want K-way shape", router)
	}
	oldRows := 0
	if err := before.RangeRaw(func(_, _ []byte) error {
		oldRows++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if oldRows != 1 {
		t.Fatalf("old snapshot scanned %d rows, want seed only", oldRows)
	}
	if got, found, readErr := before.AppendRaw(nil, seedKey); readErr != nil ||
		!found || !bytes.Equal(got, seedValue) {
		t.Fatalf("old snapshot seed = %q,%v,%v", got, found, readErr)
	}
	seedNeedle := primaryExactTestNeedle(t, `"seed"`)
	if got := primaryExactSnapshotKeys(t, before, "group", seedNeedle); !slices.Equal(got, []string{string(seedKey)}) {
		t.Fatalf("old snapshot seed postings = %v", got)
	}
	needle := primaryExactTestNeedle(t, `"rejected"`)
	if got := primaryExactSnapshotKeys(t, before, "group", needle); len(got) != 0 {
		t.Fatalf("old snapshot saw rejected postings: %v", got)
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	persistenceErr := collection.PersistenceError()
	if persistenceErr == nil {
		t.Fatal("journal failure did not poison the table")
	}
	closeErr := collection.Close()
	if !errors.Is(closeErr, persistenceErr) {
		t.Fatalf("faulted Close = %v, want sticky %v", closeErr, persistenceErr)
	}
	if repeated := collection.Close(); repeated != closeErr {
		t.Fatalf("repeated faulted Close = %v, want cached exact error %v", repeated, closeErr)
	}

	// The one-shot seam is exhausted. Opening the same physical image must select
	// the durable shape generation and preserve only the seed exact index entry.
	reopened, openErr := Open(file, options)
	if openErr != nil {
		t.Fatalf("reopen content-equivalent shape: %v", openErr)
	}
	defer reopened.Close()
	if got := reopened.Len(); got != 1 {
		t.Fatalf("reopened rejected batch rows = %d, want seed only", got)
	}
	if got, found, readErr := reopened.AppendRaw(nil, seedKey); readErr != nil ||
		!found || !bytes.Equal(got, seedValue) {
		t.Fatalf("reopened seed = %q,%v,%v", got, found, readErr)
	}
	if got := primaryExactTestKeys(t, reopened, "group", seedNeedle); !slices.Equal(got, []string{string(seedKey)}) {
		t.Fatalf("reopened seed postings = %v", got)
	}
	if got := primaryExactTestKeys(t, reopened, "group", needle); len(got) != 0 {
		t.Fatalf("reopened rejected postings = %v", got)
	}
	if got := reopened.Generation(); got != startGeneration+1 {
		t.Fatalf("reopened generation = %d, want shape %d", got, startGeneration+1)
	}
}

// TestPrimaryBatchTopologyEmptyIndexedThousand is the sparse-batch regression:
// a fresh graph has one empty leaf, yet one atomic Update must route and encode
// one thousand rows without a train of content-visible partial splits. One
// K-way structural generation creates all ranges; the following generation
// publishes rows and exact postings together. The pre-batch snapshot and a
// reopen validate both sides of that boundary.
func TestPrimaryBatchTopologyEmptyIndexedThousand(t *testing.T) {
	const rows = 1000
	options := primaryLargeTopologyOptions(rows)
	options.Indexes = []store.IndexDefinition{
		{Name: "group", Paths: []string{"/group"}},
	}
	collection, file := openBatchTable(t, options)
	before, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	needle := primaryExactTestNeedle(t, `"all"`)
	if err := collection.Update(func(batch *WriteBatch) error {
		for i := range rows {
			key := fmt.Appendf(nil, "row-%04d", i)
			document := fmt.Appendf(nil, `{"group":"all","n":%d}`, i)
			if err := batch.Put(key, document); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("thousand-row indexed Update: %v", err)
	}
	if got := collection.Len(); got != rows {
		t.Fatalf("live rows = %d, want %d", got, rows)
	}
	if got := collection.Stats().PrimaryLeafSplits; got != 1 {
		t.Fatalf("shape-only structural publications = %d, want 1", got)
	}
	if got := primaryExactTestKeys(t, collection, "group", needle); len(got) != rows {
		t.Fatalf("live indexed rows = %d, want %d", len(got), rows)
	}
	oldRows := 0
	if err := before.RangeRaw(func(_, _ []byte) error {
		oldRows++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if oldRows != 0 || before.Len() != 0 {
		t.Fatalf("pre-batch snapshot = %d scanned/%d len, want empty", oldRows, before.Len())
	}
	if got := primaryExactSnapshotKeys(t, before, "group", needle); len(got) != 0 {
		t.Fatalf("pre-batch snapshot postings = %d, want 0", len(got))
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Len(); got != rows {
		t.Fatalf("reopened rows = %d, want %d", got, rows)
	}
	if got := primaryExactTestKeys(t, reopened, "group", needle); len(got) != rows {
		t.Fatalf("reopened indexed rows = %d, want %d", len(got), rows)
	}
	for _, i := range []int{0, 255, 256, 511, 999} {
		key := []byte(fmt.Sprintf("row-%04d", i))
		raw, ok, readErr := reopened.AppendRaw(nil, key)
		if readErr != nil || !ok || !bytes.Contains(raw, []byte(`"group":"all"`)) {
			t.Fatalf("reopened %q = %q,%v,%v", key, raw, ok, readErr)
		}
	}
	if report, verifyErr := Verify(file); verifyErr != nil || !report.OK() {
		t.Fatalf("Verify after reopen = %+v, %v", report, verifyErr)
	}
}

// TestPrimaryBatchTopologyValidatesCurrentAndFinalImages combines the two cases
// a prospective-only splitter misses: many current rows are deleted while the
// survivors grow sharply. Every intermediate range must still encode the old
// content, and every final range must encode the larger replacement content.
func TestPrimaryBatchTopologyValidatesCurrentAndFinalImages(t *testing.T) {
	const seeded = 180
	options := primaryLargeTopologyOptions(seeded + 80)
	options.InlineValueBytes = 2048
	options.MaxDocumentBytes = 2048
	options.Indexes = []store.IndexDefinition{
		{Name: "state", Paths: []string{"/state"}},
	}
	collection, _ := openBatchTable(t, options)
	for i := range seeded {
		key := []byte(fmt.Sprintf("mix-%04d", i))
		document := []byte(fmt.Sprintf(`{"state":"old","n":%d}`, i))
		if _, err := collection.Put(key, document); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	before, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	largePad := bytes.Repeat([]byte("abcdefghij"), 110)
	if err := collection.Update(func(batch *WriteBatch) error {
		for i := range seeded {
			key := []byte(fmt.Sprintf("mix-%04d", i))
			if i%2 == 0 {
				if err := batch.Delete(key); err != nil {
					return err
				}
				continue
			}
			document := fmt.Appendf(
				nil, `{"state":"grown","n":%d,"pad":"%s-%04d"}`,
				i, largePad, i,
			)
			if err := batch.Put(key, document); err != nil {
				return err
			}
		}
		for i := range 80 {
			key := []byte(fmt.Sprintf("mix-new-%04d", i))
			document := fmt.Appendf(
				nil, `{"state":"grown","n":%d,"pad":"%s-new-%04d"}`,
				i, largePad, i,
			)
			if err := batch.Put(key, document); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("delete-heavy growing Update: %v", err)
	}
	if got, want := collection.Len(), uint64(seeded/2+80); got != want {
		t.Fatalf("live rows = %d, want %d", got, want)
	}
	old := primaryExactTestNeedle(t, `"old"`)
	grown := primaryExactTestNeedle(t, `"grown"`)
	if got := primaryExactTestKeys(t, collection, "state", old); len(got) != 0 {
		t.Fatalf("live old postings = %d, want 0", len(got))
	}
	if got, want := primaryExactTestKeys(t, collection, "state", grown), seeded/2+80; len(got) != want {
		t.Fatalf("live grown postings = %d, want %d", len(got), want)
	}
	if got := primaryExactSnapshotKeys(t, before, "state", old); len(got) != seeded {
		t.Fatalf("old snapshot postings = %d, want %d", len(got), seeded)
	}
	for _, i := range []int{0, 1, 178, 179} {
		key := []byte(fmt.Sprintf("mix-%04d", i))
		raw, ok, readErr := collection.AppendRaw(nil, key)
		if i%2 == 0 {
			if readErr != nil || ok {
				t.Fatalf("deleted %q = %q,%v,%v", key, raw, ok, readErr)
			}
		} else if readErr != nil || !ok || !bytes.Contains(raw, []byte(`"state":"grown"`)) {
			t.Fatalf("grown %q = %q,%v,%v", key, raw, ok, readErr)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
}

// BenchmarkPrimaryBatchTopologyPlan measures only the deterministic structural
// preparation for a sparse one-thousand-row leaf: union construction, canonical
// byte-aware planning of current and final images, and cut refinement.
func BenchmarkPrimaryBatchTopologyPlan(b *testing.B) {
	const rows = 1000
	collection := &Table{
		tableResources: tableResources{
			storeID: [16]byte{1},
		},
		tableLeafBuffers: tableLeafBuffers{
			primaryUnifiedBuilder: storeio.NewUnifiedPrimaryLeafBuilder(),
		},
	}
	prospective := make([]storeio.CommonPrimaryLeafRecord, rows)
	values := make([][]byte, rows)
	for i := range rows {
		values[i] = fmt.Appendf(
			nil, `{"group":"g%02d","n":%d,"name":"row-%04d"}`,
			i%31, i, i,
		)
		prospective[i] = storeio.CommonPrimaryLeafRecord{
			Key: []byte(fmt.Sprintf("row-%04d", i)),
			Value: storeio.CommonPrimaryLeafValue{
				Inline: values[i],
			},
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		cuts, keys, err := collection.planPrimaryBatchTopologyCuts(
			nil, prospective, true,
		)
		if err != nil || len(cuts) == 0 || len(keys) != rows {
			b.Fatalf("plan = %d cuts/%d keys, %v", len(cuts), len(keys), err)
		}
	}
}

func TestPrimaryBatchTopologyIndexedSplitSyncs(t *testing.T) {
	const batchSize = 64
	options := primaryLargeTopologyOptions(batchSize)
	options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
	table, _ := openBatchTable(t, options)
	before := table.Stats()
	const batches = 16
	for batchID := range batches {
		if err := table.Update(func(batch *WriteBatch) error {
			for i := range batchSize {
				id := batchID*batchSize + i
				if err := batch.Put(fmt.Appendf(nil, "%06d", id), fmt.Appendf(nil, `{"tag":"%04x"}`, id)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	after := table.Stats()
	roots := after.DeviceRootSyncs - before.DeviceRootSyncs
	records := after.JournalRecordSyncs - before.JournalRecordSyncs
	t.Logf("data=%d roots=%d records=%d headers=%d", after.DeviceDataBarrierSyncs-before.DeviceDataBarrierSyncs, roots, records, after.JournalHeaderSyncs-before.JournalHeaderSyncs)
	// The direct leaf needs one physical split. Subsequent tail splits
	// share the journal window but every batch still fences its record.
	if roots != 1 || records != batches || table.primaryTailSplit == nil {
		t.Fatalf("got %d roots, %d record syncs", roots, records)
	}
}

func TestPrimaryBatchTopologyIndexedRecycleCrash(t *testing.T) {
	for _, tc := range []struct {
		name        string
		phase       storeio.JournalFaultPhase
		afterHeader bool
		deferred    bool
	}{
		{"torn-header", storeio.JournalFaultTornRecycle, false, false},
		{"header-error", storeio.JournalFaultSyncError, false, false},
		{"record-error", storeio.JournalFaultSyncError, true, false},
		{"rejected-record", storeio.JournalFaultENOSPCAppend, false, false},
		{"success", storeio.JournalFaultNone, false, false},
		{"tail-record-error", storeio.JournalFaultSyncError, false, true},
		{"tail-record-rejected", storeio.JournalFaultENOSPCAppend, false, true},
		{"tail-record-durable", storeio.JournalFaultNone, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			get, restore := installJournalFaultSeam(t)
			defer restore()
			options := primaryLargeTopologyOptions(64)
			options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
			table, file := openBatchTable(t, options)
			splitAt := 256
			if tc.deferred {
				splitAt = 768
			}
			prefix, full := map[string]string{}, map[string]string{}
			write := func(start int) error {
				return table.Update(func(b *WriteBatch) error {
					for i := start; i < start+64; i++ {
						k, v := fmt.Sprintf("%06d", i), fmt.Sprintf(`{"tag":"%04x"}`, i)
						full[k] = v
						if start < splitAt {
							prefix[k] = v
						}
						if err := b.Put([]byte(k), []byte(v)); err != nil {
							return err
						}
					}
					return nil
				})
			}
			for start := 0; start < splitAt; start += 64 {
				if err := write(start); err != nil {
					t.Fatal(err)
				}
			}
			if tc.deferred && table.primaryTailSplit == nil {
				t.Fatal("missing deferred tail")
			}
			fj := get()
			target := fj.Syncs()
			if tc.afterHeader {
				target++
			}
			fj.Program(storeio.JournalFaultPlan{Phase: tc.phase, SyncIndex: target, AppendIndex: fj.Appends()})
			err := write(splitAt)
			legal := []map[string]string{prefix}
			if tc.phase == storeio.JournalFaultNone {
				if err != nil {
					t.Fatal(err)
				}
				legal = []map[string]string{full}
			} else if err == nil || !fj.Faulted() {
				t.Fatalf("fault missed: %v", err)
			} else if tc.afterHeader || tc.deferred && tc.phase == storeio.JournalFaultSyncError {
				legal = append(legal, full)
			}
			if table.pendingSplitFence != 0 {
				t.Fatal("split left pending header")
			}
			image := captureJournalImage(t, file.Name())
			restore()
			if got := verifyJournalCrashImage(t, options, image, legal, tc.name); got != "recovered" {
				t.Fatal(got)
			}
		})
	}
}

func TestPrimaryBatchIndexedOverlayJournalRollover(t *testing.T) {
	options := primaryLargeTopologyOptions(64)
	options.MaxDocumentBytes = 1024
	options.MaxBatchBytes = 10 << 10
	options.PortableSealedCapacity = true
	options.SealedRecoveryJournalBytes = 16 << 10
	options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
	table, file := openBatchTable(t, options)
	ref := map[string]string{}
	var ids [64]int
	before := table.Stats()
	for start := 0; start < 1024; start += len(ids) {
		for i := range ids {
			ids[i] = start + i
		}
		if err := table.putIndexedSplitBatch(ids[:], ref); err != nil {
			t.Fatalf("batch %d: %v", start, err)
		}
	}
	after := table.Stats()
	if after.JournalHeaderSyncs-before.JournalHeaderSyncs < 2 || after.JournalRecordSyncs-before.JournalRecordSyncs != 16 {
		t.Fatal("expected journal rollover and one fence per batch")
	}
	image := captureJournalImage(t, file.Name())
	if got := verifyJournalCrashImage(t, options, image, []map[string]string{ref}, "rollover"); got != "recovered" {
		t.Fatal(got)
	}
	assertIndexedSplitState(t, table, indexedSplitKinds[0], ref, "journal rollover")
}
