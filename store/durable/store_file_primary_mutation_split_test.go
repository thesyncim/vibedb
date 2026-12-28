package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestFilePrimaryLeafSplitSignal(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Append([]byte("seed"), []byte(`{"v":0}`)); err != nil {
		t.Fatal(err)
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(t, built, options, "primary-split.vibe")
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// Routed contract: with putPrimaryWithSplit live, a full leaf performs a
	// bounded structural split and the mutation succeeds. Insert well past a
	// single compact leaf's byte capacity so several splits fire, and assert
	// every Put is accepted -- ErrPrimaryLeafSplitRequired must never surface to
	// the caller at leaf scale. The only remaining signal is
	// ErrPrimaryMacroSplitRequired, which needs a tablet's full 4096 local IDs
	// (~400k keys) and so is a bound, not a leaf-scale event.
	const inserts = 600
	oracle := make(map[string][]byte, inserts)
	for at := range inserts {
		key := fmt.Sprintf("key-%04d", at)
		value := primaryStructuralSplitValue(at)
		created, putErr := collection.Put([]byte(key), value)
		if errors.Is(putErr, ErrPrimaryLeafSplitRequired) {
			t.Fatalf("routed put %q surfaced a leaf-split signal", key)
		}
		if putErr != nil || !created {
			t.Fatalf("routed put %q = created %v, err %v", key, created, putErr)
		}
		oracle[key] = value
	}
	if got := collection.Stats().PrimaryLeafSplits; got == 0 {
		t.Fatal("no leaf split fired across 600 padded inserts into one tablet")
	}
	assertLocalizedPrimarySplitRoutingBytes(t, collection.Stats())
	if got := collection.Stats().PrimaryMacroSplitRequired; got != 0 {
		t.Fatalf("unexpected macro-split at leaf scale: %d", got)
	}

	// A completed structural transaction is a checkpoint, and Flush drains any
	// buffered puts trailing the last split, so no pending parents survive it.
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(collection.primaryPendingParents) != 0 {
		t.Fatalf(
			"pending parents after routed splits and Flush = %d, want 0",
			len(collection.primaryPendingParents),
		)
	}
	if after := collection.Stats(); after.DurableGeneration != collection.Generation() {
		t.Fatalf(
			"routed splits left durable %d behind visible %d",
			after.DurableGeneration, collection.Generation(),
		)
	}

	buf := make([]byte, 0, 32)
	for key, want := range oracle {
		got, ok, readErr := collection.AppendRaw(buf[:0], []byte(key))
		if readErr != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf(
				"routed split readback %q = %q,%v,%v want %q",
				key, got, ok, readErr, want,
			)
		}
		buf = got
	}
	if got, ok, readErr := collection.AppendRaw(
		buf[:0], []byte("seed"),
	); readErr != nil || !ok || !bytes.Equal(got, []byte(`{"v":0}`)) {
		t.Fatalf("seed readback across splits = %q,%v,%v", got, ok, readErr)
	}
}

func assertLocalizedPrimarySplitRoutingBytes(t *testing.T, stats Stats) {
	t.Helper()
	if stats.PrimaryLeafSplits == 0 {
		t.Fatal("localized routing-byte gate requires at least one leaf split")
	}
	// Every localized split replaces exactly one anchor, one locator, and one
	// tablet root. Only a full 256-row anchor adds one new anchor page.
	const base = uint64(storeio.SegmentedTabletRouterAnchorPageBytes +
		storeio.GlobalTabletCatalogLocatorBytes +
		storeio.GlobalTabletCatalogTabletBytes)
	minStaged := stats.PrimaryLeafSplits * base
	maxStaged := stats.PrimaryLeafSplits * (base + storeio.SegmentedTabletRouterAnchorPageBytes)
	if got := stats.PrimaryStructuralRoutingStagedBytes; got < minStaged || got > maxStaged {
		t.Fatalf("localized split routing staged bytes = %d, want [%d,%d] across %d splits",
			got, minStaged, maxStaged, stats.PrimaryLeafSplits)
	}
	wantRetired := stats.PrimaryLeafSplits * base
	if got := stats.PrimaryStructuralRoutingRetiredBytes; got != wantRetired {
		t.Fatalf("localized split routing retired bytes = %d, want %d across %d splits",
			got, wantRetired, stats.PrimaryLeafSplits)
	}
}

func TestFilePrimaryEmptyLeafAccounting(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	value := []byte(`{"v":0}`)
	if err := builder.Append([]byte("seed"), value); err != nil {
		t.Fatal(err)
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(t, built, options, "primary-empty.vibe")
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	if deleted, err := collection.Delete([]byte("seed")); err != nil || !deleted {
		t.Fatalf("delete = %v,%v", deleted, err)
	}
	if collection.Stats().PrimaryEmptyLeaves != 1 {
		t.Fatalf(
			"empty leaves = %d, want 1",
			collection.Stats().PrimaryEmptyLeaves,
		)
	}
	if created, err := collection.Put([]byte("seed"), value); err != nil || !created {
		t.Fatalf("refill = %v,%v", created, err)
	}
	if collection.Stats().PrimaryEmptyLeaves != 0 {
		t.Fatalf(
			"empty leaves after refill = %d, want 0",
			collection.Stats().PrimaryEmptyLeaves,
		)
	}
}

func TestFilePrimaryMutationDifferentialSmoke(t *testing.T) {
	runPrimaryMutationDifferential(
		t, DurabilityBufferedVisible, 1_000, 512,
	)
	runPrimaryMutationDifferential(
		t, DurabilitySync, 1_000, 64,
	)
}

func TestFilePrimaryConcurrentRouterPublication(t *testing.T) {
	built, keys, values := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-concurrent.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	key := keys[500]
	first := []byte(`{"v":"first"}`)
	second := []byte(`{"v":"a-longer-second"}`)
	var (
		done      atomic.Bool
		writerWG  sync.WaitGroup
		writerErr error
	)
	writerWG.Go(func() {
		defer done.Store(true)
		for at := range 200 {
			value := first
			if at&1 != 0 {
				value = second
			}
			if _, putErr := collection.Put([]byte(key), value); putErr != nil {
				writerErr = putErr
				return
			}
		}
	})
	currentBuffer := make([]byte, 0, 128)
	snapshotBuffer := make([]byte, 0, 128)
	for !done.Load() {
		current, ok, readErr := collection.AppendRaw(
			currentBuffer[:0], []byte(key),
		)
		if readErr != nil || !ok ||
			!bytes.Equal(current, values[500]) &&
				!bytes.Equal(current, first) &&
				!bytes.Equal(current, second) {
			t.Fatalf("current read = %q,%v,%v", current, ok, readErr)
		}
		pinned, pinnedOK, pinnedErr := snapshot.AppendRaw(
			snapshotBuffer[:0], []byte(key),
		)
		if pinnedErr != nil || !pinnedOK ||
			!bytes.Equal(pinned, values[500]) {
			t.Fatalf(
				"snapshot read = %q,%v,%v",
				pinned, pinnedOK, pinnedErr,
			)
		}
		currentBuffer = current
		snapshotBuffer = pinned
	}
	writerWG.Wait()
	if writerErr != nil {
		t.Fatal(writerErr)
	}
}

func TestFilePrimaryMutationDifferential10KAnd100K(t *testing.T) {
	if os.Getenv("VIBEJSON_PRIMARY_LONG") == "" {
		t.Skip("set VIBEJSON_PRIMARY_LONG=1 for 10k/100k mutation traces")
	}
	for _, operations := range []int{10_000, 100_000} {
		for _, durability := range []DurabilityMode{
			DurabilityBufferedVisible,
			DurabilitySync,
		} {
			t.Run(
				fmt.Sprintf("%d/%d", operations, durability),
				func(t *testing.T) {
					runPrimaryMutationDifferential(
						t, durability, 10_000, operations,
					)
				},
			)
		}
	}
}

func runPrimaryMutationDifferential(
	t testing.TB,
	durability DurabilityMode,
	count, operations int,
) {
	t.Helper()
	canonical := func(src []byte) []byte {
		t.Helper()
		out, canonicalErr := vibejson.AppendCanonicalize(nil, src)
		if canonicalErr != nil {
			t.Fatal(canonicalErr)
		}
		return out
	}
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, count)
	oracle := make(map[string][]byte, count)
	for at := range count {
		key := fmt.Sprintf("trace-key-%06d", at)
		value := []byte(fmt.Sprintf(`{"v":"%06d","p":"a"}`, at))
		keys[at] = key
		oracle[key] = canonical(value)
		if err := builder.Append([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability: durability,
	}
	file := createPrimaryPointFile(t, built, options, "primary-trace.vibe")
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	random := uint64(0x9e3779b97f4a7c15)
	buffer := make([]byte, 0, 64)
	oracleBuffer := make([]byte, 0, 64)
	for operation := range operations {
		random ^= random << 7
		random ^= random >> 9
		random ^= random << 8
		key := keys[int(random%uint64(len(keys)))]
		if random>>63 == 0 {
			deleted, deleteErr := collection.Delete([]byte(key))
			_, existed := oracle[key]
			if deleteErr != nil || deleted != existed {
				t.Fatalf(
					"delete %d %q = %v,%v, want %v,nil",
					operation, key, deleted, deleteErr, existed,
				)
			}
			delete(oracle, key)
		} else {
			value := []byte(fmt.Sprintf(
				`{"v":"%06d","p":"b"}`, operation%1_000_000,
			))
			_, existed := oracle[key]
			created, putErr := collection.Put([]byte(key), value)
			if putErr != nil || created == existed {
				t.Fatalf(
					"put %d %q = %v,%v, existed=%v",
					operation, key, created, putErr, existed,
				)
			}
			oracle[key] = append(oracle[key][:0], canonical(value)...)
		}
		want, wantOK := oracle[key]
		got, ok, readErr := collection.AppendRaw(buffer[:0], []byte(key))
		if readErr != nil || ok != wantOK || !bytes.Equal(got, want) {
			t.Fatalf(
				"read %d %q = %q,%v,%v; want %q,%v,nil",
				operation, key, got, ok, readErr, want, wantOK,
			)
		}
		// A deferred canonical-frame lane — buffered-visible or the journal-backed
		// synchronous lane — keeps mutations in volatile frames until a checkpoint,
		// so the persistent-graph page-walk only reflects them after a Flush. A
		// non-deferred lane publishes a full generation per mutation, so its
		// persistent graph reflects every mutation immediately.
		deferred := collection.deferredCanonicalLane()
		if !deferred || operation%64 == 63 {
			if deferred {
				if flushErr := collection.flushPhysicalForTest(); flushErr != nil {
					t.Fatalf(
						"checkpoint %d: %v", operation, flushErr,
					)
				}
			}
			state := collection.state.Load()
			pageWalk, pageWalkOK, pageWalkErr :=
				collection.resolvePrimaryGraphPageWalk(
					oracleBuffer[:0], state, []byte(key),
				)
			if pageWalkErr != nil || pageWalkOK != wantOK ||
				!bytes.Equal(pageWalk, want) {
				t.Fatalf(
					"page-walk %d %q = %q,%v,%v; want %q,%v,nil",
					operation, key, pageWalk, pageWalkOK,
					pageWalkErr, want, wantOK,
				)
			}
			oracleBuffer = pageWalk
		}
		buffer = got
	}
	if collection.Len() != uint64(len(oracle)) {
		t.Fatalf(
			"Len = %d, want %d",
			collection.Len(), len(oracle),
		)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
}

func assertPrimaryRaw(
	t testing.TB,
	collection *Table,
	key string,
	want []byte,
	wantOK bool,
) {
	t.Helper()
	got, ok, err := collection.AppendRaw(
		make([]byte, 0, max(len(want), 1)), []byte(key),
	)
	if err != nil || ok != wantOK || !bytes.Equal(got, want) {
		t.Fatalf(
			"AppendRaw(%q) = %q,%v,%v; want %q,%v,nil",
			key, got, ok, err, want, wantOK,
		)
	}
}

func clonePrimaryCrashFile(
	t testing.TB,
	source *os.File,
	name string,
) *os.File {
	t.Helper()
	image, err := os.ReadFile(source.Name())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatal(err)
	}
	journal, err := os.ReadFile(RecoveryJournalPath(source.Name()))
	if err != nil {
		t.Fatalf("read recovery journal: %v", err)
	}
	if err := os.WriteFile(RecoveryJournalPath(path), journal, 0o600); err != nil {
		t.Fatalf("write recovery journal clone: %v", err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	return file
}

// TestFilePrimaryRoutedSplitDifferential net-grows a primary graph from a single
// seed to 30k keys in shuffled order so leaf splits fire continuously through the
// routed Put path, validating every insert against a map oracle and then the full
// ordered contents. Short mode grows to 10k. This is the routed-split correctness
// gate: the structural transactions must preserve exact point and ordered-scan
// semantics against the oracle.
func TestFilePrimaryRoutedSplitDifferential(t *testing.T) {
	target := 30_000
	if testing.Short() {
		target = 10_000
	}
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Append([]byte("seed"), []byte(`{"v":0}`)); err != nil {
		t.Fatal(err)
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(t, built, options, "routed-split-diff.vibe")
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// Shuffle the insert order (xorshift Fisher-Yates, no import) so splits land
	// across the whole keyspace instead of always at the tail.
	order := make([]int, target)
	for i := range order {
		order[i] = i
	}
	rng := uint64(0x9e3779b97f4a7c15)
	for i := target - 1; i > 0; i-- {
		rng ^= rng << 7
		rng ^= rng >> 9
		rng ^= rng << 8
		j := int(rng % uint64(i+1))
		order[i], order[j] = order[j], order[i]
	}

	oracle := map[string][]byte{"seed": []byte(`{"v":0}`)}
	buffer := make([]byte, 0, 64)
	for at, id := range order {
		key := fmt.Sprintf("rk-%08d", id)
		value := []byte(fmt.Sprintf(`{"id":%d,"n":%d}`, id, at))
		created, putErr := collection.Put([]byte(key), value)
		if putErr != nil || !created {
			t.Fatalf("insert %d %q = created %v, err %v", at, key, created, putErr)
		}
		oracle[key] = value
		got, ok, readErr := collection.AppendRaw(buffer[:0], []byte(key))
		if readErr != nil || !ok || !bytes.Equal(got, value) {
			t.Fatalf("post-insert read %q = %q,%v,%v want %q", key, got, ok, readErr, value)
		}
		buffer = got
		if at%256 == 255 {
			if flushErr := collection.Flush(); flushErr != nil {
				t.Fatalf("checkpoint at insert %d: %v", at, flushErr)
			}
		}
	}
	if flushErr := collection.Flush(); flushErr != nil {
		t.Fatal(flushErr)
	}
	if stats := collection.Stats(); stats.PrimaryLeafSplits == 0 {
		t.Fatalf("net growth to %d keys fired no leaf splits", target)
	}
	if got := int(collection.Len()); got != len(oracle) {
		t.Fatalf("Len = %d, want %d", got, len(oracle))
	}

	// Point differential: every oracle key resolves byte-exact.
	for key, want := range oracle {
		got, ok, readErr := collection.AppendRaw(buffer[:0], []byte(key))
		if readErr != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("point differential %q = %q,%v,%v want %q", key, got, ok, readErr, want)
		}
		buffer = got
	}

	// Ordered-scan differential: the full scan yields exactly the oracle keys in
	// strict lexical order with byte-exact values.
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	seen := 0
	var prevKey string
	if err := snapshot.RangeRaw(func(key, value []byte) error {
		if seen > 0 && string(key) <= prevKey {
			t.Fatalf("scan order violation: %q after %q", key, prevKey)
		}
		prevKey = string(key)
		want, ok := oracle[string(key)]
		if !ok || !bytes.Equal(value, want) {
			t.Fatalf("scan differential %q = %q, want %q (present=%v)", key, value, want, ok)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != len(oracle) {
		t.Fatalf("scan visited %d keys, want %d", seen, len(oracle))
	}
}
