package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// The indexed batch-split corpus: every row carries one of indexedSplitTags
// exact terms and one of the indexedSplitWords full-text words, both a pure
// function of its integer id, so the expected answer to any index probe is
// computed from the reference key set alone.
const indexedSplitTags = 37

var indexedSplitWords = [...]string{
	"alder", "birch", "cedar", "dogwood", "elm", "fir",
	"ginkgo", "hazel", "ironwood", "juniper", "kauri",
}

type indexedSplitKind struct {
	name       string
	exact, tin bool
}

var indexedSplitKinds = []indexedSplitKind{
	{name: "exact", exact: true},
	{name: "tin", tin: true},
	{name: "exact+tin", exact: true, tin: true},
}

func indexedSplitOptions(kind indexedSplitKind) Options {
	options := Options{
		Table:         store.Options{ChunkDocuments: 64},
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		// The ordinary-filesystem barrier keeps a workload that checkpoints at
		// every split fast on every platform; the crash sweep below covers the
		// power-safe lanes.
		CheckpointStrength: CheckpointFilesystem,
		MaxRetiredExtents:  1 << 14,
		MaxBatchDocuments:  64,
	}
	if kind.exact {
		options.Indexes = append(options.Indexes, store.IndexDefinition{
			Name: "tag", Paths: []string{"/tag"},
		})
	}
	if kind.tin {
		options.Indexes = append(options.Indexes, store.IndexDefinition{
			Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin,
		})
	}
	return options
}

func indexedSplitKey(id int) []byte {
	return fmt.Appendf(nil, "key-%09d", id)
}

func indexedSplitTag(id int) string {
	return fmt.Sprintf("t%04d", id%indexedSplitTags)
}

// indexedSplitDoc is already canonical (members in name order), so the stored
// bytes equal the written bytes.
func indexedSplitDoc(id int) []byte {
	return fmt.Appendf(nil, `{"body":"%s common","id":%d,"tag":"%s"}`,
		indexedSplitWords[id%len(indexedSplitWords)], id, indexedSplitTag(id))
}

// indexedSplitIDs returns the first rows ids of a universe-sized id space in
// the named key order. Random order draws from the whole universe, so a prefix
// of it lands across the keyspace the way a random-key ingest does.
func indexedSplitIDs(order string, rows, universe int, seed int64) []int {
	ids := make([]int, universe)
	for i := range ids {
		ids[i] = i
	}
	switch order {
	case "ascending":
	case "descending":
		slices.Reverse(ids)
	case "random":
		rand.New(rand.NewSource(seed)).Shuffle(
			len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] },
		)
	default:
		panic("unknown key order " + order)
	}
	return ids[:rows]
}

func createIndexedSplitTable(
	t testing.TB, options Options,
) (*Table, *os.File) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "indexed-split.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	return collection, file
}

// putIndexedSplitBatch writes ids as one Update and records them in ref only
// when the batch is acknowledged.
func putIndexedSplitBatch(
	collection *Table, ids []int, ref map[string]string,
) error {
	if err := collection.Update(func(batch *WriteBatch) error {
		for _, id := range ids {
			if err := batch.Put(indexedSplitKey(id), indexedSplitDoc(id)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, id := range ids {
		ref[string(indexedSplitKey(id))] = string(indexedSplitDoc(id))
	}
	return nil
}

// indexedSplitExpected groups the reference keys by one derived term.
func indexedSplitExpected(
	ref map[string]string, term func(id int) string,
) map[string][]string {
	want := make(map[string][]string)
	for key := range ref {
		var id int
		if _, err := fmt.Sscanf(key, "key-%d", &id); err != nil {
			panic(err)
		}
		want[term(id)] = append(want[term(id)], key)
	}
	for name := range want {
		slices.Sort(want[name])
	}
	return want
}

// assertIndexedSplitExact proves every exact term resolves to exactly the
// reference keys carrying it. mid probes through a pinned snapshot, which
// reads the live overlay window without folding it; otherwise the ordinary
// Snapshot folds first.
func assertIndexedSplitExact(
	t testing.TB, collection *Table, ref map[string]string,
	mid bool, when string,
) {
	t.Helper()
	want := indexedSplitExpected(ref, indexedSplitTag)
	for tag := 0; tag < indexedSplitTags; tag++ {
		name := indexedSplitTag(tag)
		var got []string
		if mid {
			got = probeKeysMidWindow(t.(*testing.T), collection, "tag", `"`+name+`"`)
		} else {
			got = primaryExactTestKeys(
				t, collection, "tag", primaryExactTestNeedle(t, `"`+name+`"`),
			)
			slices.Sort(got)
		}
		if !slices.Equal(got, want[name]) {
			t.Fatalf("%s: exact term %s resolves %d keys, reference has %d",
				when, name, len(got), len(want[name]))
		}
	}
}

// assertIndexedSplitState proves the table holds exactly ref and that
// every declared index answers exactly the reference result.
func assertIndexedSplitState(
	t testing.TB, collection *Table, kind indexedSplitKind,
	ref map[string]string, when string,
) {
	t.Helper()
	if got := snapshotTableContent(t.(*testing.T), collection); !mapsEqual(got, ref) {
		differ := 0
		for key, value := range ref {
			if stored, found := got[key]; !found || stored != value {
				differ++
			}
		}
		t.Fatalf("%s: content holds %d keys, reference has %d; %d reference rows are missing or differ",
			when, len(got), len(ref), differ)
	}
	if got := collection.Len(); got != uint64(len(ref)) {
		t.Fatalf("%s: Len = %d, reference has %d", when, got, len(ref))
	}
	if kind.exact {
		assertIndexedSplitExact(t, collection, ref, false, when)
	}
	if kind.tin {
		want := indexedSplitExpected(ref, func(id int) string {
			return indexedSplitWords[id%len(indexedSplitWords)]
		})
		snapshot, err := collection.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snapshot.Close()
		for _, word := range indexedSplitWords {
			hits, err := collection.TinSearch(snapshot, "/body", word, len(ref)+1)
			if err != nil {
				t.Fatalf("%s: tin search %q: %v", when, word, err)
			}
			got := make([]string, len(hits))
			for at := range hits {
				got[at] = hits[at].Key
			}
			slices.Sort(got)
			if !slices.Equal(got, want[word]) {
				t.Fatalf("%s: tin word %q resolves %d keys, reference has %d",
					when, word, len(got), len(want[word]))
			}
		}
	}
}

// assertIndexedSplitDurable folds the table, proves the folded exact
// index is byte-identical to a from-scratch rebuild of the published graph,
// then closes it, verifies the file offline, and proves a reopen serves the
// same reference state.
func assertIndexedSplitDurable(
	t *testing.T, collection *Table, file *os.File,
	options Options, kind indexedSplitKind, ref map[string]string,
) {
	t.Helper()
	assertIndexedSplitState(t, collection, kind, ref, "live")
	if err := flushPhysicalForTest(collection); err != nil {
		t.Fatalf("physical flush: %v", err)
	}
	if kind.exact {
		assertFoldMatchesRebuild(t, collection, "after physical flush")
	}
	if err := collection.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	report, err := Verify(file)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !report.OK() {
		t.Fatalf("verify findings: %+v", report.Findings)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	assertIndexedSplitState(t, reopened, kind, ref, "reopen")
	if kind.exact {
		assertFoldMatchesRebuild(t, reopened, "reopen")
	}
}

// TestPrimaryBatchIndexedLeafSplit grows one exact-indexed leaf past its 256
// stable slots with small Update batches. Rows below the insert-overlay bound
// publish through the row overlay with exact records at their overlay slots,
// so the batch that needs the split finds the source leaf with a pending
// overlay. The split must publish, and the index it leaves must be the one a
// from-scratch build of the same rows produces.
func TestPrimaryBatchIndexedLeafSplit(t *testing.T) {
	kind := indexedSplitKinds[0]
	for _, tc := range []struct {
		name  string
		order string
		batch int
	}{
		// Random keys spread the overlay rows across the leaf, so the split
		// moves some into fresh buckets.
		{name: "random single-row batches", order: "random", batch: 1},
		// Ascending keys keep every overlay row in the source bucket, where a
		// re-placement moves its slot.
		{name: "ascending two-row batches", order: "ascending", batch: 2},
		{name: "descending four-row batches", order: "descending", batch: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 320
			options := indexedSplitOptions(kind)
			collection, file := createIndexedSplitTable(t, options)
			closed := false
			defer func() {
				if !closed {
					_ = collection.Close()
				}
			}()
			ids := indexedSplitIDs(tc.order, rows, 700, 1)
			ref := make(map[string]string, rows)
			probed := false
			for start := 0; start < rows; start += tc.batch {
				pending := collection.primaryUnifiedOverlay.hasPending()
				before := collection.Stats().PrimaryLeafSplits
				if err := putIndexedSplitBatch(
					collection, ids[start:min(start+tc.batch, rows)], ref,
				); err != nil {
					t.Fatalf("Update after %d rows: %v", start, err)
				}
				if !probed && collection.Stats().PrimaryLeafSplits != before {
					if !pending {
						t.Fatalf("first split after %d rows found no pending row overlay", start)
					}
					probed = true
					// Probe the split's own generation before anything folds.
					assertIndexedSplitExact(t, collection, ref, true, "after first split")
				}
			}
			if !probed {
				t.Fatalf("%d rows published no leaf split", rows)
			}
			closed = true
			assertIndexedSplitDurable(t, collection, file, options, kind, ref)
		})
	}
}

// indexedSplitSampled reports whether the indexed-split matrices run their
// sampled form: under the race detector, whose storage lane runs every test
// named Primary inside one fixed budget, and in short mode. The full matrices
// run in the ordinary durable unit shard.
func indexedSplitSampled() bool {
	return raceDetectorEnabled || testing.Short()
}

// indexedSplitBoundaryBatches are the batch sizes at which the batch path
// changes behaviour, one representative per class:
//
//   - 1: one row per publication, the longest overlay window a leaf can
//     accumulate before the batch that splits it.
//   - 2: the smallest batch whose rows can straddle the leaf's last free slot,
//     and the shape of a multi-row SQL INSERT.
//   - 31 and 32: the largest batches that still insert through the row overlay
//     (a batch above 32 entries skips it), one below the bound and on it.
//   - 33: the first batch that skips the insert overlay, so its split finds no
//     pending overlay and takes the copy-on-write path throughout.
//   - 64: the default batch bound, which gives the widest K-way cut.
var indexedSplitBoundaryBatches = []int{1, 2, 31, 32, 33, 64}

// TestPrimaryBatchIndexedSplitProperty grows indexed tables well past
// several leaves for every batch size up to the default batch bound, in each
// key order and for each index family, and requires the reference content,
// exact reference answers from every index, a folded exact index equal to a
// from-scratch rebuild, a clean offline verify, and the same state on reopen.
// The buffered lane carries the whole sweep; the two journaled lanes, which
// sync every acknowledgement, sample batch sizes on both sides of the
// insert-overlay bound.
//
// The sampled form keeps every equivalence class: the buffered lane runs the
// boundary batch sizes in all three key orders for all three index families,
// and each journaled lane runs one batch size on each side of the overlay
// bound in all three key orders.
func TestPrimaryBatchIndexedSplitProperty(t *testing.T) {
	every := make([]int, 0, 64)
	for batch := 1; batch <= 64; batch++ {
		every = append(every, batch)
	}
	journaled := []int{1, 3, 32, 33}
	if indexedSplitSampled() {
		every = indexedSplitBoundaryBatches
		journaled = []int{2, 33}
	}
	for _, lane := range []struct {
		name      string
		configure func(*Options)
		kinds     []indexedSplitKind
		batches   []int
		rows      int
		splits    uint64
	}{
		{
			name: "buffered", configure: func(*Options) {},
			kinds: indexedSplitKinds, batches: every, rows: 1280, splits: 2,
		},
		{
			name:      "buffered-journal",
			configure: func(options *Options) { options.RecoveryJournal = true },
			kinds:     indexedSplitKinds[:1], batches: journaled, rows: 384, splits: 1,
		},
		{
			name: "sync-journal",
			configure: func(options *Options) {
				options.Durability = DurabilitySync
				options.CheckpointStrength = CheckpointPowerSafe
			},
			kinds: indexedSplitKinds[:1], batches: journaled, rows: 384, splits: 1,
		},
	} {
		for _, kind := range lane.kinds {
			for _, order := range []string{"ascending", "descending", "random"} {
				for _, batch := range lane.batches {
					name := fmt.Sprintf(
						"%s/%s/%s/batch=%02d", lane.name, kind.name, order, batch,
					)
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						rows := lane.rows
						options := indexedSplitOptions(kind)
						lane.configure(&options)
						collection, file := createIndexedSplitTable(t, options)
						closed := false
						defer func() {
							if !closed {
								_ = collection.Close()
							}
						}()
						ids := indexedSplitIDs(order, rows, 2*rows, int64(batch))
						ref := make(map[string]string, rows)
						for start := 0; start < rows; start += batch {
							if err := putIndexedSplitBatch(
								collection, ids[start:min(start+batch, rows)], ref,
							); err != nil {
								t.Fatalf("Update after %d rows: %v", start, err)
							}
						}
						if splits := collection.Stats().PrimaryLeafSplits; splits < lane.splits {
							t.Fatalf("%d rows published %d leaf splits, want at least %d",
								rows, splits, lane.splits)
						}
						closed = true
						assertIndexedSplitDurable(t, collection, file, options, kind, ref)
					})
				}
			}
		}
	}
}

func TestPrimaryBatchIndexedTailRecovery(t *testing.T) {
	options := primaryLargeTopologyOptions(64)
	options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
	table, file := openBatchTable(t, options)
	ref := map[string]string{}
	var ids [64]int
	for start := 0; start < 5120; start += len(ids) {
		for i := range ids {
			ids[i] = start + len(ids) - 1 - i
		}
		if err := putIndexedSplitBatch(table, ids[:], ref); err != nil {
			t.Fatalf("batch %d: %v", start, err)
		}
		if start == 512 || start == 640 || start == 1024 || start == 3072 || start == 4992 {
			if table.primaryTailSplit == nil {
				t.Fatalf("missing tail at %d", start)
			}
			assertIndexedSplitExact(t, table, ref, true, "live tail")
			image := captureJournalImage(t, file.Name())
			if got := verifyJournalCrashImage(t, options, image, []map[string]string{ref}, "unfolded tail"); got != "recovered" {
				t.Fatal(got)
			}
		}
	}
	if err := putIndexedSplitBatch(table, []int{1, 1000, 2800}, ref); err != nil {
		t.Fatal(err)
	}
	assertIndexedSplitState(t, table, indexedSplitKinds[0], ref, "after non-tail batch")
}

func TestPrimaryBatchIndexedTailPointBarrier(t *testing.T) {
	for _, remove := range []bool{false, true} {
		options := primaryLargeTopologyOptions(64)
		options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
		table, _ := openBatchTable(t, options)
		ref := map[string]string{}
		var ids [64]int
		appendBatch := func(start int) {
			for i := range ids {
				ids[i] = start + i
			}
			if err := putIndexedSplitBatch(table, ids[:], ref); err != nil {
				t.Fatal(err)
			}
		}
		for start := 0; start < 256; start += 64 {
			appendBatch(start)
		}
		// Full scans require the public Snapshot barrier to bind the rooted
		// graph. The private pin used for index masks does not seal a tail.
		held, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer held.Close()
		for start := 256; start < 576; start += 64 {
			appendBatch(start)
		}
		if table.primaryTailSplit == nil {
			t.Fatal("missing tail")
		}
		key := indexedSplitKey(500)
		if remove {
			if deleted, err := table.Delete(key); err != nil || !deleted {
				t.Fatalf("delete %v %v", deleted, err)
			}
			delete(ref, string(key))
		} else {
			if _, err := table.Put(key, indexedSplitDoc(500)); err != nil {
				t.Fatal(err)
			}
		}
		if table.primaryTailSplit != nil {
			t.Fatal("point mutation did not fold tail")
		}
		var count int
		if err := held.RangeRaw(func(k, v []byte) error { count++; return nil }); err != nil || count != 256 {
			t.Fatalf("held count=%d err=%v", count, err)
		}
		if err := held.Close(); err != nil {
			t.Fatal(err)
		}
		assertIndexedSplitState(t, table, indexedSplitKinds[0], ref, "point barrier")
	}
}

// Leaves split in RAM have no path from the file's root. When a later batch
// cannot split in RAM again, it must write the pending splits out before it
// takes the copy-on-write path.
func TestIndexedRAMSplitsSurviveLongAppend(t *testing.T) {
	for _, hold := range []bool{false, true} {
		options := primaryLargeTopologyOptions(64)
		options.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
		table, _ := openBatchTable(t, options)
		ref := map[string]string{}
		var ids [64]int
		split := false
		for start := 0; start < 6400; start += len(ids) {
			if start == 576 {
				held, err := table.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				if hold {
					defer held.Close()
				} else if err := held.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for i := range ids {
				ids[i] = start + i
			}
			if err := putIndexedSplitBatch(table, ids[:], ref); err != nil {
				t.Fatalf("hold=%v batch %d: %v", hold, start, err)
			}
			split = split || table.primaryUnifiedOverlay.ramSplitActive.Load()
		}
		if !split {
			t.Fatal("no leaf was split in RAM")
		}
		assertIndexedSplitState(t, table, indexedSplitKinds[0], ref, "after long append")
	}
}

// One indexed INSERT at a time fills the overlay as a batch does, and must
// likewise make room in RAM: a pressure fold writes every pending leaf to the
// file and stalls the writer for as long as that takes.
func TestTypedPutsMakeRoomInRAM(t *testing.T) {
	kind := indexedSplitKinds[0]
	options := indexedSplitOptions(kind)
	options.Durability, options.CheckpointStrength = DurabilitySync, CheckpointPowerSafe
	table, file := createIndexedSplitTable(t, options)
	if !table.syncJournalLane() {
		t.Fatal("table does not acknowledge from its journal")
	}
	ref := map[string]string{}
	for id := range 6000 {
		created, err := table.PutWithTypedColumns(indexedSplitKey(id), indexedSplitDoc(id),
			[]ExactTypedColumn{{Name: "tag", Kind: ExactTypedText, Text: indexedSplitTag(id)}})
		if err != nil || !created {
			t.Fatalf("put %d: created=%v err=%v", id, created, err)
		}
		ref[string(indexedSplitKey(id))] = string(indexedSplitDoc(id))
	}
	if n := table.primaryOverlayPressureFolds.Load(); n != 0 {
		t.Errorf("%d folds wrote every pending leaf to the file", n)
	}
	assertIndexedSplitState(t, table, kind, ref, "after typed puts")
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	table, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	assertIndexedSplitState(t, table, kind, ref, "after reopen")
}
