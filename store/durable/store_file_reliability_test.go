package durable

import (
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

func TestFileStoreRandomizedHeapDifferentialAndReopen(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-differential-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ResidentBytes = 8 << 20
	options.BufferCount = 1024
	options.MaxRetiredExtents = 2048
	options.Indexes = []store.IndexDefinition{{Name: "status", Paths: []string{"/status"}}}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	// The oracle is a plain in-memory model. The heap store is now a build-time
	// source model with no online delete, so it can no longer mirror this
	// interleaved Put/Delete workload in place; a map does it exactly, and the
	// durable store is diffed against it byte for byte after every commit.
	model := make(map[string][]byte)
	rng := rand.New(rand.NewSource(0x5eed))
	mirrored := 0

	for step := range 160 {
		key := fmt.Sprintf("key-%02d", rng.Intn(32))
		switch rng.Intn(3) {
		case 0, 1:
			status := []string{"active", "idle", "paused"}[rng.Intn(3)]
			doc := []byte(fmt.Sprintf(`{"step":%d,"status":%q,"value":%d,"padding":%q}`,
				step, status, rng.Int63(), strings.Repeat("x", rng.Intn(900))))
			_, existed := model[key]
			fileCreated, fileErr := collection.Put([]byte(key), doc)
			if fileErr != nil || fileCreated == existed {
				t.Fatalf("step %d Put created=%v (model existed=%v), err=%v", step, fileCreated, existed, fileErr)
			}
			model[key] = canonicalDurableTestDocument(t, doc)
		case 2:
			_, existed := model[key]
			delete(model, key)
			fileDeleted, fileErr := collection.Delete([]byte(key))
			if fileErr != nil || fileDeleted != existed {
				t.Fatalf("step %d Delete = file(%v,%v), model existed %v", step, fileDeleted, fileErr, existed)
			}
		}

		// The mirror is checked after every step, not sampled. It is the
		// invariant whose violation corrupts, and a diff is only wrong for the
		// one commit that produced it: sampling would attribute the damage to
		// whichever later commit happened to be observed.
		if compared := assertFreeSetMirror(t, collection, fmt.Sprintf("step %d", step)); compared > 0 {
			mirrored++
		}
		if step%13 == 0 {
			assertFileCollectionMatchesModel(t, collection, model, 32)
		}
		if step == 79 {
			fileSnapshot, snapshotErr := collection.Snapshot()
			if snapshotErr != nil {
				t.Fatal(snapshotErr)
			}
			snapshotModel := make(map[string][]byte, len(model))
			for k, v := range model {
				snapshotModel[k] = v
			}
			for i := range 16 {
				key := fmt.Sprintf("key-%02d", i)
				doc := []byte(fmt.Sprintf(`{"snapshot-churn":%d,"status":"new"}`, i))
				model[key] = canonicalDurableTestDocument(t, doc)
				if _, err := collection.Put([]byte(key), doc); err != nil {
					t.Fatal(err)
				}
			}
			assertFileSnapshotMatchesModel(t, fileSnapshot, snapshotModel, 32)
			if err := fileSnapshot.Close(); err != nil {
				t.Fatal(err)
			}
			if err := collection.Close(); err != nil {
				t.Fatal(err)
			}
			collection, err = Open(file, options)
			if err != nil {
				t.Fatal(err)
			}
			assertFileCollectionMatchesModel(t, collection, model, 32)
		}
	}
	assertFileCollectionMatchesModel(t, collection, model, 32)
	// The mirror check compares nothing when the durable free set is empty, so
	// the workload has to be shown to have produced one. A silently vacuous
	// assertion is worse than none: it reports the invariant as held.
	if mirrored < 50 {
		t.Fatalf("only %d of 160 steps compared a non-empty durable free set", mirrored)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}

func canonicalDurableTestDocument(t testing.TB, document []byte) []byte {
	t.Helper()
	canonical, err := vibejson.AppendCanonicalize(nil, document)
	if err != nil {
		t.Fatalf("canonicalize model document: %v", err)
	}
	return canonical
}

func assertFileCollectionMatchesModel(t *testing.T, collection *Collection, model map[string][]byte, keys int) {
	t.Helper()
	fileSnapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer fileSnapshot.Close()
	assertFileSnapshotMatchesModel(t, fileSnapshot, model, keys)
	if fileSnapshot.Len() != uint64(len(model)) {
		t.Fatalf("snapshot length = file %d model %d", fileSnapshot.Len(), len(model))
	}
}

func assertFileSnapshotMatchesModel(t *testing.T, fileSnapshot *Snapshot, model map[string][]byte, keys int) {
	t.Helper()
	for i := range keys {
		key := fmt.Sprintf("key-%02d", i)
		want, modelOK := model[key]
		fileRaw, fileOK, err := fileSnapshot.AppendRaw(nil, []byte(key))
		if err != nil || modelOK != fileOK || (modelOK && string(want) != string(fileRaw)) {
			t.Fatalf("GetRaw(%s) = model(%q,%v) file(%q,%v,%v)", key, want, modelOK, fileRaw, fileOK, err)
		}
	}
}

func TestFileStoreCrashImagesRecoverWholeGeneration(t *testing.T) {
	file, collection, recorder, options := openCrashSweepStore(t, false)
	tearKeyUpdateCommit(t, file, collection, recorder, options)
}

// TestFileStoreCrashImagesRecoverAcrossTailTruncation tears the commit whose
// post-fence step shrinks the file. A generation that trims its trailing free
// extent publishes a lower file end while the alternate superblock still names
// the old one, so the file keeps its length until the next commit overwrites
// that slot; only then does Flush truncate the tail. The torn images of that
// commit must keep the pre-truncation length, because a crash inside the commit
// happens before the truncation.
func TestFileStoreCrashImagesRecoverAcrossTailTruncation(t *testing.T) {
	file, collection, recorder, options := openCrashSweepStore(t, true)
	pinTailBehindAlternateRoot(t, file, collection)
	before, flushed := tearKeyUpdateCommit(t, file, collection, recorder, options)
	if len(flushed) >= len(before) {
		t.Fatalf("commit under test did not truncate the tail: %d -> %d bytes", len(before), len(flushed))
	}
}

// pinTailBehindAlternateRoot grows the file, frees the growth, and flushes one
// generation at a time until the current generation's file end has fallen
// below the file's length. The alternate superblock is then the only root
// still reaching the tail, so the next commit's Flush truncates it.
func pinTailBehindAlternateRoot(t *testing.T, file *os.File, collection *Collection) {
	t.Helper()
	// Use deterministic incompressible padding so the tail occupies a multi-quantum
	// overflow extent under LZ4 and trimming it leaves a large tail behind the
	// alternate superblock that survives key-03's update.
	tail := []byte(fmt.Sprintf(`{"status":"tail","padding":%q}`, deterministicIncompressibleASCII(0x7a11, 30000)))
	if _, err := collection.Put([]byte("tail"), tail); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if deleted, err := collection.Delete([]byte("tail")); err != nil || !deleted {
		t.Fatalf("delete tail = (%v,%v)", deleted, err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	// Each flushed rewrite advances the reclaim fence by one generation, and
	// the first one that can reuse the freed tail trims it from its file end.
	for touch := range 8 {
		id := 4 + touch
		doc := []byte(fmt.Sprintf(`{"id":%d,"status":"old","touch":%d}`, id, touch))
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%02d", id)), doc); err != nil {
			t.Fatal(err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		info, err := file.Stat()
		if err != nil {
			t.Fatal(err)
		}
		if collection.state.Load().fileEnd < uint64(info.Size()) {
			return
		}
	}
	t.Fatal("no flushed generation trimmed the file end below the file length")
}

// openCrashSweepStore loads twelve documents on the async lane. flushEachPut
// commits them one generation per device commit; otherwise the committer may
// group them, which varies which generations reach the superblock slots.
func openCrashSweepStore(t *testing.T, flushEachPut bool) (*os.File, *Collection, *deviceCommitRecorder, Options) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "file-store-crash-source-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	options := testFileStoreOptions()
	// The synchronous primary lane acknowledges through a synced recovery-journal
	// record and folds its root at the next checkpoint, so a per-Put store image
	// captures nothing and a torn copy references a journal it was never paired
	// with. This sweep tears the store's own commit and must recover from the
	// alternate superblock alone, so it runs on the journal-free async lane, whose
	// committer writes each generation's data pages and root to the device.
	options.Durability = DurabilityAsyncVisible
	options.ResidentBytes = 8 << 20
	options.BufferCount = 1024
	options.MaxRetiredExtents = 1024
	options.Indexes = []store.IndexDefinition{{Name: "status", Paths: []string{"/status"}}}
	collection, recorder := createRecordedStore(t, file, options)
	for i := range 12 {
		doc := []byte(fmt.Sprintf(`{"id":%d,"status":"old","padding":%q}`, i, strings.Repeat("a", i*80)))
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%02d", i)), doc); err != nil {
			t.Fatal(err)
		}
		if flushEachPut {
			if err := collection.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Drain the background committer so the store bytes captured below reflect
	// every acknowledged generation.
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	return file, collection, recorder, options
}

// tearKeyUpdateCommit rewrites key-03, closes the store, and recovers every torn
// image of the device commit that carried it. It returns the store bytes
// before that commit and as Flush left them.
func tearKeyUpdateCommit(
	t *testing.T, file *os.File, collection *Collection, recorder *deviceCommitRecorder, options Options,
) (before, flushed []byte) {
	t.Helper()
	oldValue, ok, err := collection.AppendRaw(nil, []byte("key-03"))
	if err != nil || !ok {
		t.Fatal(err)
	}
	newInput := []byte(fmt.Sprintf(`{"id":3,"status":"new","padding":%q}`, strings.Repeat("z", 7000)))
	newValue := canonicalDurableTestDocument(t, newInput)
	commits := recorder.capture(t, collection, func() {
		if created, err := collection.Put([]byte("key-03"), newInput); err != nil || created {
			t.Fatalf("update = (%v,%v)", created, err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
	})
	// The recovered-value oracle below knows two states, so the update must be
	// the only device commit; a Flush that also reclaimed would add roots this
	// sweep does not model.
	if len(commits) != 1 {
		t.Fatalf("key update issued %d device commits, want 1", len(commits))
	}
	before = commits[0].before
	after := commits[0].after
	flushed, err = os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}

	pageSize := options.PageSize
	dataStart := testMutableDataStart(pageSize)
	rootOffset, oldGeneration, newGeneration := committedGenerations(t, before, after, pageSize)
	dataCuts := changedPageCrashCuts(before, after, dataStart, pageSize)
	for _, cut := range dataCuts {
		image := tornDataCrashImage(before, after, dataStart, cut)
		assertCrashImage(t, image, options, oldGeneration, newGeneration, string(oldValue), string(newValue),
			fmt.Sprintf("data-cut-%d", cut))
	}
	for cut := 0; cut <= storeio.InlineSuperblockSize; cut++ {
		image := tornRootCrashImage(before, after, dataStart, rootOffset, pageSize, cut)
		assertCrashImage(t, image, options, oldGeneration, newGeneration, string(oldValue), string(newValue),
			fmt.Sprintf("root-cut-%d", cut))
	}
	// A post-fence truncation, when the commit let Flush shrink the file, runs
	// after the commit; the file as Flush left it is its own crash point.
	assertCrashImage(t, append([]byte(nil), flushed...), options, oldGeneration, newGeneration,
		string(oldValue), string(newValue), "flushed")
	return before, flushed
}

// changedPageCrashCuts models the sorted positional-write phase used by both
// commit devices. Each returned prefix stops immediately before, inside, or
// after one changed physical page. Unchanged holes do not multiply the test
// matrix, and the final cut represents the completed data barrier.
//
// The data phase writes only pages of the new image, so the cuts span after
// alone. When after is shorter than before, the commit's post-fence step
// truncated a tail that no superblock reached any more; the commit never wrote
// those bytes, and a crash inside it leaves them as they were.
func changedPageCrashCuts(before, after []byte, start, quantum int) []int {
	length := len(after) - start
	cuts := make([]int, 0, 16)
	appendCut := func(cut int) {
		if cut < 0 || cut > length {
			return
		}
		if len(cuts) == 0 || cuts[len(cuts)-1] != cut {
			cuts = append(cuts, cut)
		}
	}
	appendCut(0)
	for blockStart := 0; blockStart < length; blockStart += quantum {
		blockEnd := min(blockStart+quantum, length)
		changed := false
		for offset := blockStart; offset < blockEnd; offset++ {
			absolute := start + offset
			var oldByte byte
			if absolute < len(before) {
				oldByte = before[absolute]
			}
			if oldByte != after[absolute] {
				changed = true
				break
			}
		}
		if changed {
			appendCut(blockStart)
			appendCut(blockStart + 1)
			appendCut(blockEnd - 1)
			appendCut(blockEnd)
		}
	}
	appendCut(length)
	return cuts
}

// tornDataCrashImage is the device after the data phase wrote the first cut
// bytes of after's data region. The file is never shorter than before: growth
// is written by the data phase, and shrinking is a truncation the store runs
// only after both the data and the superblock barriers.
func tornDataCrashImage(before, after []byte, start, cut int) []byte {
	image := make([]byte, max(len(before), len(after)))
	copy(image, before)
	copy(image[start:start+cut], after[start:start+cut])
	return image
}

// tornRootCrashImage is the device after the whole data phase and the first cut
// bytes of the new superblock at rootOffset, still at its pre-truncation length.
func tornRootCrashImage(before, after []byte, start, rootOffset, pageSize, cut int) []byte {
	image := tornDataCrashImage(before, after, start, len(after)-start)
	copy(image[rootOffset:rootOffset+pageSize], before[rootOffset:rootOffset+pageSize])
	copy(image[rootOffset:rootOffset+cut], after[rootOffset:rootOffset+cut])
	return image
}

// writtenRootOffset names the superblock slot the commit between before and
// after wrote. The committer alternates slots against its last device commit,
// not by generation parity, so grouping earlier generations moves the slot a
// given generation lands in.
func writtenRootOffset(t *testing.T, before, after []byte, pageSize int) int {
	t.Helper()
	layout, err := storeio.MutableStoreLayout(uint32(pageSize))
	if err != nil {
		t.Fatal(err)
	}
	written := -1
	for _, offset := range layout.RootOffsets {
		start, end := int(offset), int(offset)+storeio.InlineSuperblockSize
		if string(before[start:end]) == string(after[start:end]) {
			continue
		}
		if written >= 0 {
			t.Fatal("the commit under test rewrote both superblock slots")
		}
		written = start
	}
	if written < 0 {
		t.Fatal("the commit under test rewrote neither superblock slot")
	}
	return written
}

func TestTornCrashImagesKeepPreTruncationLength(t *testing.T) {
	const pageSize = 64
	start := pageSize
	fill := func(length int, b byte) []byte {
		// os.ReadFile leaves one spare byte of capacity, as here.
		out := make([]byte, length, length+1)
		for i := range out {
			out[i] = b
		}
		return out
	}
	for _, tc := range []struct {
		name          string
		before, after []byte
	}{
		{"truncated", fill(6*pageSize, 'b'), fill(4*pageSize, 'b')},
		{"grown", fill(4*pageSize, 'b'), fill(6*pageSize, 'b')},
	} {
		// The commit rewrote one page, and any page past before's end is new.
		for i := 2 * pageSize; i < len(tc.after); i++ {
			if i < 3*pageSize || i >= len(tc.before) {
				tc.after[i] = 'a'
			}
		}
		cuts := changedPageCrashCuts(tc.before, tc.after, start, pageSize)
		if last := cuts[len(cuts)-1]; last != len(tc.after)-start {
			t.Fatalf("%s: final cut %d, want the completed data phase %d", tc.name, last, len(tc.after)-start)
		}
		length := max(len(tc.before), len(tc.after))
		for _, cut := range cuts {
			image := tornDataCrashImage(tc.before, tc.after, start, cut)
			if len(image) != length {
				t.Fatalf("%s cut %d: image length %d, want %d", tc.name, cut, len(image), length)
			}
			if string(image[:start+cut]) != string(tc.after[:start+cut]) {
				t.Fatalf("%s cut %d: written prefix does not match the new image", tc.name, cut)
			}
			for i := start + cut; i < length; i++ {
				var want byte
				if i < len(tc.before) {
					want = tc.before[i]
				}
				if image[i] != want {
					t.Fatalf("%s cut %d: unwritten byte %d = %q, want %q", tc.name, cut, i, image[i], want)
				}
			}
		}
	}
}

func assertCrashImage(t *testing.T, image []byte, options Options, oldGeneration, newGeneration uint64, oldValue, newValue string, name string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatalf("%s recovery: %v", name, err)
	}
	got, ok, getErr := collection.AppendRaw(nil, []byte("key-03"))
	if getErr != nil || !ok {
		t.Fatalf("%s GetRaw = (%q,%v,%v)", name, got, ok, getErr)
	}
	switch collection.Generation() {
	case oldGeneration:
		if string(got) != oldValue {
			t.Fatalf("%s recovered old generation with mixed value %q", name, got)
		}
		assertRecoveredIndexCounts(t, collection, name, 12, 0)
	case newGeneration:
		if string(got) != newValue {
			t.Fatalf("%s recovered new generation with mixed value %q", name, got)
		}
		assertRecoveredIndexCounts(t, collection, name, 11, 1)
	default:
		t.Fatalf("%s recovered generation %d, want %d or %d", name, collection.Generation(), oldGeneration, newGeneration)
	}
	// Recovery has to leave the free set usable, not merely readable. Whichever
	// generation this image landed on, the chain that generation's superblock
	// names must replay to a set that holds nothing the same generation can
	// reach — a torn commit that published a delta describing space its own root
	// still uses would be handing out live pages on the next write.
	if err := collection.refreshReusable(collection.state.Load()); err != nil {
		t.Fatalf("%s free-log replay after recovery: %v", name, err)
	}
	assertFreeSetMirror(t, collection, name+" after recovery")
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func assertRecoveredIndexCounts(t *testing.T, collection *Collection, name string, oldCount, newCount int) {
	t.Helper()
	needle := func(src []byte) vibejson.Index {
		needed, err := vibejson.RequiredIndexEntries(src)
		if err != nil {
			t.Fatal(err)
		}
		index, err := vibejson.BuildIndex(src, make([]vibejson.IndexEntry, needed))
		if err != nil {
			t.Fatal(err)
		}
		return index
	}
	count := func(value string) int {
		masks, err := collectionIndexMasks(collection, nil, "status", needle([]byte(value)))
		if err != nil {
			t.Fatalf("%s index probe %s: %v", name, value, err)
		}
		rows := 0
		for _, mask := range masks {
			rows += bits.OnesCount64(mask.Bits)
		}
		return rows
	}
	if got := count(`"old"`); got != oldCount {
		t.Fatalf("%s old index count = %d, want %d", name, got, oldCount)
	}
	if got := count(`"new"`); got != newCount {
		t.Fatalf("%s new index count = %d, want %d", name, got, newCount)
	}
}

func TestFileSnapshotInlineReadSteadyAllocations(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-alloc-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	value := []byte(`{"id":1,"status":"active"}`)
	if _, err := collection.Put([]byte("key"), value); err != nil {
		t.Fatal(err)
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	dst := make([]byte, 0, len(value))
	// Convert the key once, outside the measured closures: the store borrows a
	// []byte key, so a per-call []byte("key") would be counted as a read-path
	// allocation the store never makes.
	krd := []byte("key")
	if _, ok, err := snapshot.AppendRaw(dst[:0], krd); err != nil || !ok {
		t.Fatalf("warm read = (%v,%v)", ok, err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		got, ok, err := snapshot.AppendRaw(dst[:0], krd)
		if err != nil || !ok || len(got) != len(value) {
			panic("file snapshot read failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("inline cache-hit AppendRaw allocated %.2f times, want 0", allocs)
	}
	if _, ok, err := collection.AppendRaw(dst[:0], krd); err != nil || !ok {
		t.Fatalf("warm collection read = (%v,%v)", ok, err)
	}
	allocs = testing.AllocsPerRun(100, func() {
		got, ok, err := collection.AppendRaw(dst[:0], krd)
		if err != nil || !ok || len(got) != len(value) {
			panic("file collection read failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("inline collection AppendRaw allocated %.2f times, want 0", allocs)
	}
}

func TestFileStoreAsyncPublicationFlushesDurably(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-async-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.QueueSlots = 8
	options.GroupLimit = 8
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%02d", i)), []byte(fmt.Sprintf(`{"id":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	if collection.Generation() != 41 || collection.DurableGeneration() > collection.Generation() {
		t.Fatalf("pre-flush generations = published %d durable %d", collection.Generation(), collection.DurableGeneration())
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if collection.DurableGeneration() != collection.Generation() {
		t.Fatalf("post-flush generations = published %d durable %d", collection.Generation(), collection.DurableGeneration())
	}
	stats := collection.Stats()
	if stats.PublishedGeneration != 41 || stats.DurableGeneration != 41 || stats.CommittedBatches != 41 || stats.DeviceCommits == 0 {
		t.Fatalf("async stats = %+v", stats)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for i := range 40 {
		got, ok, err := reopened.AppendRaw(nil, []byte(fmt.Sprintf("key-%02d", i)))
		if err != nil || !ok || string(got) != fmt.Sprintf(`{"id":%d}`, i) {
			t.Fatalf("reopened key %d = (%q,%v,%v)", i, got, ok, err)
		}
	}
}
