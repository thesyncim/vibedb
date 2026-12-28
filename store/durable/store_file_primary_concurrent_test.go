package durable

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

const concurrentPrimaryTestTimeout = 10 * time.Second

type concurrentPrimaryTestFixture struct {
	collection *Table
	file       *os.File
	path       string
	keys       []string
	values     [][]byte
}

type concurrentPrimaryTestBucket struct {
	id      storeio.BucketID
	indices []int
}

type concurrentPrimaryPutResult struct {
	created bool
	err     error
}

type concurrentPrimaryDeleteResult struct {
	deleted bool
	err     error
}

func concurrentPrimaryTestOptions() Options {
	return Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
	}
}

func openConcurrentPrimaryTestFixture(
	t *testing.T, count int, options Options,
) concurrentPrimaryTestFixture {
	return openConcurrentPrimaryTestFixtureMode(t, count, options, true)
}

func openConcurrentPrimaryTestFixtureMode(
	t *testing.T, count int, options Options, rootJournal bool,
) concurrentPrimaryTestFixture {
	t.Helper()
	built, keys, values := buildFilePrimaryCorpus(t, count)
	file := createPrimaryPointFile(
		t, built, options, "concurrent-primary.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	collection.writer.Lock()
	if err := collection.repartitionPrimaryForExactIndexLocked(context.Background()); err != nil {
		collection.writer.Unlock()
		t.Fatal(err)
	}
	collection.writer.Unlock()
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if rootJournal {
		// Production bulk images intentionally omit the ordinary buffered journal.
		// Root that one-time lazy identity before measuring the concurrent lane,
		// then clear the priming mutation's public fast-path counters.
		if created, err := collection.Put([]byte(keys[0]), values[0]); err != nil || created {
			t.Fatalf("prime lazy journal: created=%v err=%v", created, err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		collection.concurrentPrimaryReplaces.Store(0)
		collection.concurrentPrimaryFallbacks.Store(0)
		collection.concurrentPrimaryPublishGroups.Store(0)
		collection.concurrentPrimaryLargestPublishGroup.Store(0)
	}
	t.Cleanup(func() {
		if err := collection.Close(); err != nil {
			t.Errorf("close concurrent primary fixture: %v", err)
		}
	})
	return concurrentPrimaryTestFixture{
		collection: collection, file: file, path: file.Name(),
		keys: keys, values: values,
	}
}

func openConcurrentPrimarySeededTestFixture(
	t *testing.T, options Options,
) concurrentPrimaryTestFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "concurrent-primary-seeded.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := collection.Close(); err != nil {
			t.Errorf("close seeded concurrent primary fixture: %v", err)
		}
	})
	key := "schema-key"
	value := canonicalConcurrentPrimaryValue(t, []byte(`{"id":0,"seed":true}`))
	created, err := collection.Put([]byte(key), value)
	if err != nil || !created {
		t.Fatalf("seed schema fixture: created=%v err=%v", created, err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	return concurrentPrimaryTestFixture{
		collection: collection, file: file, path: path,
		keys: []string{key}, values: [][]byte{value},
	}
}

func concurrentPrimaryTestBuckets(
	t *testing.T, fixture concurrentPrimaryTestFixture,
) []concurrentPrimaryTestBucket {
	t.Helper()
	router := fixture.collection.primaryRouter.Load()
	if router == nil {
		t.Fatal("primary router is unavailable")
	}
	byID := make(map[storeio.BucketID]int)
	buckets := make([]concurrentPrimaryTestBucket, 0, router.Len())
	for i, key := range fixture.keys {
		route, ok := router.Route([]byte(key))
		if !ok {
			t.Fatalf("route existing key %q", key)
		}
		bucketAt, exists := byID[route.Bucket]
		if !exists {
			lease, err := router.AcquireLeaf(fixture.collection.cache, route)
			if err != nil {
				t.Fatalf("acquire bucket %d: %v", route.Bucket, err)
			}
			unified := storeio.PrimaryLeafClass(lease.Page()) ==
				storeio.CommonPrimaryLeafCompact
			lease.Release()
			if !unified {
				continue
			}
			bucketAt = len(buckets)
			byID[route.Bucket] = bucketAt
			buckets = append(buckets, concurrentPrimaryTestBucket{id: route.Bucket})
		}
		buckets[bucketAt].indices = append(buckets[bucketAt].indices, i)
	}
	return buckets
}

func concurrentPrimaryTestTargets(
	t *testing.T, fixture concurrentPrimaryTestFixture,
) (same [2]int, disjoint [2]int) {
	t.Helper()
	buckets := concurrentPrimaryTestBuckets(t, fixture)
	sameFound := false
	disjointFirstFound := false
	for _, bucket := range buckets {
		if len(bucket.indices) >= 2 && !sameFound {
			same = [2]int{bucket.indices[0], bucket.indices[1]}
			sameFound = true
		}
		if len(bucket.indices) == 0 {
			continue
		}
		if !disjointFirstFound {
			disjoint[0] = bucket.indices[0]
			disjointFirstFound = true
			continue
		}
		firstRoute, _ := fixture.collection.primaryRouter.Load().Route(
			[]byte(fixture.keys[disjoint[0]]),
		)
		if bucket.id != firstRoute.Bucket &&
			primaryConcurrentStripeIndex(bucket.id) !=
				primaryConcurrentStripeIndex(firstRoute.Bucket) {
			disjoint[1] = bucket.indices[0]
			break
		}
	}
	if !sameFound {
		t.Fatalf("%d keys supplied no compact bucket with two rows", len(fixture.keys))
	}
	if disjoint[1] == 0 {
		t.Fatalf("%d keys supplied no two compact buckets on distinct stripes", len(fixture.keys))
	}
	return same, disjoint
}

func canonicalConcurrentPrimaryValue(t *testing.T, src []byte) []byte {
	t.Helper()
	out, err := vibejson.AppendCanonicalize(nil, src)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func awaitConcurrentPrimary[T any](
	t *testing.T, channel <-chan T, label string,
) T {
	t.Helper()
	select {
	case value := <-channel:
		return value
	case <-time.After(concurrentPrimaryTestTimeout):
		var zero T
		t.Fatalf("timed out waiting for %s", label)
		return zero
	}
}

func assertConcurrentPrimaryRaw(
	t *testing.T, collection *Table, key, want []byte,
) {
	t.Helper()
	got, found, err := collection.AppendRaw(nil, key)
	if err != nil || !found {
		t.Fatalf("AppendRaw(%q): found=%v err=%v", key, found, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("AppendRaw(%q) = %s, want %s", key, got, want)
	}
}

func TestConcurrentPrimaryPublisherPreservesNonPressureErrorForSuffix(
	t *testing.T,
) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	route, ok := coll.primaryRouter.Load().Route(key)
	if !ok {
		t.Fatal("route existing key")
	}
	baseGeneration := coll.Generation()
	baseRecords := coll.overlay().count.Load()

	requests := [2]primaryConcurrentPublishRequest{}
	for index := range requests {
		requests[index] = primaryConcurrentPublishRequest{
			key: key, canonical: []byte(`{"publisher":"suffix"}`),
			route: route, kind: primaryUnifiedOverlayPut,
			countDelta: 0,
			signal:     make(chan primaryConcurrentPublishSignal, 1),
		}
	}
	// This reaches prepareWithLeafReservation and fails its exact delta
	// validation. The second request is deliberately otherwise valid: it proves
	// the original non-capacity failure is copied to the untouched suffix.
	requests[0].countDelta = 2
	batch := []*primaryConcurrentPublishRequest{&requests[0], &requests[1]}
	coll.writer.RLock()
	coll.publishConcurrentPrimaryMutations(batch)
	coll.writer.RUnlock()

	for index := range requests {
		signal := <-requests[index].signal
		if signal.handled || !errors.Is(signal.err, storeio.ErrInvalidWrite) ||
			errors.Is(signal.err, errConcurrentPrimaryPressure) {
			t.Fatalf(
				"request %d result = handled=%v err=%v, want direct invalid-write error",
				index, signal.handled, signal.err,
			)
		}
	}
	if got := coll.Generation(); got != baseGeneration {
		t.Fatalf("generation = %d, want unchanged %d", got, baseGeneration)
	}
	if got := coll.overlay().count.Load(); got != baseRecords {
		t.Fatalf("overlay records = %d, want unchanged %d", got, baseRecords)
	}
}

func TestConcurrentPrimaryReplaceReusesJournalCoveredArena(t *testing.T) {
	options := concurrentPrimaryTestOptions()
	fixture := openConcurrentPrimaryTestFixture(t, 512, options)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	first := []byte(`{"arena":"aaaa","revision":1}`)
	second := []byte(`{"arena":"bbbb","revision":2}`)
	if len(first) != len(second) {
		t.Fatal("test values are not the same size")
	}
	if created, err := coll.Put(key, first); err != nil || created {
		t.Fatalf("first Put = %v,%v", created, err)
	}
	firstGeneration := coll.Generation()
	used := coll.overlay().used.Load()
	count := coll.overlay().count.Load()
	physical := coll.committer.DurableGeneration()
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := coll.journalDeltaGeneration.Load(); got != firstGeneration {
		t.Fatalf("journal generation = %d, want %d", got, firstGeneration)
	}
	if got := coll.committer.DurableGeneration(); got != physical {
		t.Fatalf("journal-only Flush advanced physical generation %d -> %d",
			physical, got)
	}
	old := coll.overlay().records[count-1]

	if created, err := coll.Put(key, second); err != nil || created {
		t.Fatalf("second Put = %v,%v", created, err)
	}
	if got := coll.overlay().used.Load(); got != used {
		t.Fatalf("arena used = %d, want unchanged %d", got, used)
	}
	if got := coll.overlay().count.Load(); got != count+1 {
		t.Fatalf("record count = %d, want %d", got, count+1)
	}
	latest := coll.overlay().records[count]
	if latest.keyOffset != old.keyOffset ||
		latest.valueOff != old.valueOff {
		t.Fatalf("latest offsets = %d/%d, want reused %d/%d",
			latest.keyOffset, latest.valueOff,
			old.keyOffset, old.valueOff)
	}
	assertConcurrentPrimaryRaw(t, coll, key, second)

	entries, complete, err := coll.overlay().checkpointEntries(
		make([]storeio.RecoveryBatchEntry, 0, 1),
		firstGeneration, coll.Generation(),
	)
	if err != nil || !complete || len(entries) != 1 ||
		!bytes.Equal(entries[0].Key, key) ||
		!bytes.Equal(entries[0].Value, second) {
		t.Fatalf("post-reuse journal entries = %#v complete=%v err=%v",
			entries, complete, err)
	}

	// The newer replacement is still volatile. A crash image must recover the
	// first value from the already-synced journal bytes, proving that overwriting
	// its in-memory arena copy did not weaken the previous durability cut.
	image := captureJournalImage(t, fixture.path)
	recoveryPath := filepath.Join(t.TempDir(), "arena-reuse-recovery.vibe")
	if err := os.WriteFile(recoveryPath, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		recoveryPath+".rjournal", image.journal, 0o600,
	); err != nil {
		t.Fatal(err)
	}
	recoveryFile, err := os.OpenFile(recoveryPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer recoveryFile.Close()
	recovered, err := Open(recoveryFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	assertConcurrentPrimaryRaw(t, recovered, key, first)
}

func TestConcurrentPrimaryReplaceRepeatedArenaReuseFoldsAndReopens(t *testing.T) {
	options := concurrentPrimaryTestOptions()
	fixture := openConcurrentPrimaryTestFixture(t, 512, options)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	values := [][]byte{
		[]byte(`{"arena":"aaaa","revision":1}`),
		[]byte(`{"arena":"bbbb","revision":2}`),
		[]byte(`{"arena":"cccc","revision":3}`),
		[]byte(`{"arena":"dddd","revision":4}`),
		[]byte(`{"arena":"eeee","revision":5}`),
	}
	for index := 1; index < len(values); index++ {
		if len(values[index]) != len(values[0]) {
			t.Fatalf("test value %d length = %d, want %d",
				index, len(values[index]), len(values[0]))
		}
	}
	physicalBase := coll.committer.DurableGeneration()
	if created, err := coll.Put(key, values[0]); err != nil || created {
		t.Fatalf("initial Put = %v,%v", created, err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := coll.committer.DurableGeneration(); got != physicalBase {
		t.Fatalf("initial journal cut advanced physical generation %d -> %d",
			physicalBase, got)
	}
	used := coll.overlay().used.Load()
	firstRecord := coll.overlay().records[0]

	for index, value := range values[1:] {
		count := coll.overlay().count.Load()
		if created, err := coll.Put(key, value); err != nil || created {
			t.Fatalf("reuse Put %d = %v,%v", index+1, created, err)
		}
		if got := coll.overlay().used.Load(); got != used {
			t.Fatalf("reuse %d arena used = %d, want unchanged %d",
				index+1, got, used)
		}
		if got := coll.overlay().count.Load(); got != count+1 {
			t.Fatalf("reuse %d record count = %d, want %d",
				index+1, got, count+1)
		}
		latest := coll.overlay().records[count]
		if latest.keyOffset != firstRecord.keyOffset ||
			latest.valueOff != firstRecord.valueOff {
			t.Fatalf("reuse %d offsets = %d/%d, want %d/%d",
				index+1, latest.keyOffset, latest.valueOff,
				firstRecord.keyOffset, firstRecord.valueOff)
		}
		if err := coll.Flush(); err != nil {
			t.Fatalf("journal cut %d: %v", index+1, err)
		}
		if got, want := coll.journalDeltaGeneration.Load(),
			coll.Generation(); got != want {
			t.Fatalf("journal cut %d watermark = %d, want %d",
				index+1, got, want)
		}
		if got := coll.committer.DurableGeneration(); got != physicalBase {
			t.Fatalf("journal cut %d advanced physical generation %d -> %d",
				index+1, physicalBase, got)
		}
		assertConcurrentPrimaryRaw(t, coll, key, value)
	}

	// Recovery after several overwrite/sync cycles must use the newest journal
	// bytes, even though every metadata generation still aliases one arena slot.
	image := captureJournalImage(t, fixture.path)
	recoveryPath := filepath.Join(t.TempDir(), "repeated-arena-reuse.vibe")
	if err := os.WriteFile(recoveryPath, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		recoveryPath+".rjournal", image.journal, 0o600,
	); err != nil {
		t.Fatal(err)
	}
	recoveryFile, err := os.OpenFile(recoveryPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(recoveryFile, options)
	if err != nil {
		_ = recoveryFile.Close()
		t.Fatal(err)
	}
	assertConcurrentPrimaryRaw(t, recovered, key, values[len(values)-1])
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	if err := recoveryFile.Close(); err != nil {
		t.Fatal(err)
	}

	// Folding the full alias chain must preserve generation order and aggregate
	// the initial size delta only once. Reopen the actual file after that device
	// checkpoint, rather than relying solely on the journal recovery copy above.
	finalGeneration := coll.Generation()
	if err := coll.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	if got := coll.committer.DurableGeneration(); got != finalGeneration {
		t.Fatalf("physical generation = %d, want %d", got, finalGeneration)
	}
	if got := coll.overlay().count.Load(); got != 0 {
		t.Fatalf("folded overlay record count = %d, want recycled", got)
	}
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(fixture.file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Generation(); got != finalGeneration {
		t.Fatalf("reopened generation = %d, want %d", got, finalGeneration)
	}
	assertConcurrentPrimaryRaw(t, reopened, key, values[len(values)-1])
}

func TestConcurrentPrimaryIdenticalReplaceReservesActualLeafBytes(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	router := coll.primaryRouter.Load()
	route, ok := router.Route(key)
	if !ok {
		t.Fatal("route disappeared")
	}
	if route.Ref.Length >= uint32(coll.options.MaxPageSize) {
		t.Fatalf("fixture leaf extent = %d, want compact extent below %d",
			route.Ref.Length, coll.options.MaxPageSize)
	}
	if created, err := coll.Put(key, fixture.values[0]); err != nil || created {
		t.Fatalf("identical Put = %v,%v", created, err)
	}
	slot, found := coll.overlay().bucketSlot(route.Bucket)
	if !found {
		t.Fatal("identical replacement did not publish an overlay bucket")
	}
	wantExact := route.Ref.Length +
		coll.options.primaryUnifiedOverlayParentBytes
	if got := coll.overlay().buckets[slot].reservedBytes.Load(); got != wantExact {
		t.Fatalf("certified bucket reservation = %d, want route %d + parents %d = %d",
			got, route.Ref.Length,
			coll.options.primaryUnifiedOverlayParentBytes, wantExact)
	}

	// Any content change is not yet a compact-stream extent certificate: even a
	// same-length integer can widen a leaf-wide FOR/delta stream. It must
	// conservatively upgrade the already-dirty bucket to MaxPageSize.
	integer := bytes.Replace(
		fixture.values[0], []byte(`"group":0`), []byte(`"group":1`), 1,
	)
	if bytes.Equal(integer, fixture.values[0]) {
		t.Fatalf("fixture value has no one-digit group: %s", fixture.values[0])
	}
	if created, err := coll.Put(key, integer); err != nil || created {
		t.Fatalf("changed integer Put = %v,%v", created, err)
	}
	wantWide := uint32(coll.options.MaxPageSize) +
		coll.options.primaryUnifiedOverlayParentBytes
	if got := coll.overlay().buckets[slot].reservedBytes.Load(); got != wantWide {
		t.Fatalf("changed integer reservation = %d, want conservative %d", got, wantWide)
	}

	// A dictionary-eligible string change remains conservatively wide.
	stringChange := bytes.Replace(
		integer, []byte(`primary row 0`), []byte(`xrimary row 0`), 1,
	)
	if bytes.Equal(stringChange, integer) {
		t.Fatalf("fixture value has no mutable string: %s", integer)
	}
	if created, err := coll.Put(key, stringChange); err != nil || created {
		t.Fatalf("uncertified string Put = %v,%v", created, err)
	}
	if got := coll.overlay().buckets[slot].reservedBytes.Load(); got != wantWide {
		t.Fatalf("uncertified bucket reservation = %d, want max leaf + parents %d",
			got, wantWide)
	}
}
