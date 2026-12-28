package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

func TestFileStoreBufferedVisibleCrashBoundary(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "buffered-visible-*")
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = collection.Close()
		_ = file.Close()
	}()

	beforeStore, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	value := []byte(`{"value":"buffered"}`)
	if created, err := collection.Put([]byte("key"), value); err != nil || !created {
		t.Fatalf("Put = (%v, %v), want created", created, err)
	}
	if got, want := collection.Generation(), uint64(2); got != want {
		t.Fatalf("visible generation = %d, want %d", got, want)
	}
	if got, want := collection.DurableGeneration(), uint64(1); got != want {
		t.Fatalf("durable generation = %d, want %d", got, want)
	}
	got, found, err := collection.AppendRaw(nil, []byte("key"))
	if err != nil || !found || !bytes.Equal(got, value) {
		t.Fatalf("visible read = (%q, %v, %v), want %q", got, found, err, value)
	}
	during, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(during, beforeStore) {
		t.Fatal("acknowledged buffered Put changed the file before a checkpoint")
	}

	// The first valid mutation has synchronously minted the sibling, but the
	// durable root still names no journal. A crash therefore ignores this orphan
	// and recovers the unchanged bulk/create image.
	before := captureJournalImage(t, file.Name())
	before.store = beforeStore
	beforeCrash := openBufferedImage(t, before, options)
	if got, found, err := beforeCrash.AppendRaw(nil, []byte("key")); err != nil || found {
		t.Fatalf("recovery before checkpoint = (%q, %v, %v), want absent", got, found, err)
	}

	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, want := collection.DurableGeneration(), collection.Generation(); got != want {
		t.Fatalf("checkpoint generations = durable %d, visible %d", got, want)
	}
	after := captureJournalImage(t, file.Name())
	afterCrash := openBufferedImage(t, after, options)
	got, found, err = afterCrash.AppendRaw(nil, []byte("key"))
	if err != nil || !found || !bytes.Equal(got, value) {
		t.Fatalf("recovery after checkpoint = (%q, %v, %v), want %q", got, found, err, value)
	}
}

func TestFileStoreBufferedVisibleCloseCheckpoints(t *testing.T) {
	path := t.TempDir() + "/buffered-close.db"
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	value := []byte(`{"value":"close"}`)
	if _, err := collection.Put([]byte("key"), value); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	reopened, err := Open(reopenedFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, found, err := reopened.AppendRaw(nil, []byte("key"))
	if err != nil || !found || !bytes.Equal(got, value) {
		t.Fatalf("read after Close checkpoint = (%q, %v, %v), want %q", got, found, err, value)
	}
}

func TestFileStoreBufferedVisibleCheckpointPreservesOlderSnapshotFaults(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "buffered-snapshot-fault-*")
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	options.MaxDocumentBytes = 4 << 10
	options.MaxRetiredExtents = 1 << 15
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	// Keep the cache at its transaction-safety floor so unrelated writes must
	// evict old clean pages after the checkpoint.
	options.ResidentBytes = int64(normalized.maxTransactionBytes)
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = collection.Close()
		_ = file.Close()
	}()

	oldValue := []byte(`{"version":"old"}`)
	newValue := []byte(`{"version":"new"}`)
	if created, putErr := collection.Put([]byte("target"), oldValue); putErr != nil || !created {
		t.Fatalf("initial Put = (%v, %v), want created", created, putErr)
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if created, putErr := collection.Put([]byte("target"), newValue); putErr != nil || created {
		t.Fatalf("replacement Put = (%v, %v), want replaced", created, putErr)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}

	evictions := collection.Stats().Evictions
	for item := 0; item < 2048 && collection.Stats().Evictions == evictions; item++ {
		key := fmt.Sprintf("pressure-%04d", item)
		if created, putErr := collection.Put(
			[]byte(key), []byte(`{"payload":"cache-pressure"}`),
		); putErr != nil || !created {
			t.Fatalf("pressure Put %d = (%v, %v)", item, created, putErr)
		}
	}
	if got := collection.Stats().Evictions; got <= evictions {
		t.Fatalf("cache pressure caused no eviction: before=%d after=%d", evictions, got)
	}
	got, found, err := snapshot.AppendRaw(nil, []byte("target"))
	if err != nil || !found || !bytes.Equal(got, oldValue) {
		t.Fatalf(
			"older snapshot fault after checkpoint/eviction = (%q, %v, %v), want %q",
			got, found, err, oldValue,
		)
	}
	got, found, err = collection.AppendRaw(nil, []byte("target"))
	if err != nil || !found || !bytes.Equal(got, newValue) {
		t.Fatalf("latest read = (%q, %v, %v), want %q", got, found, err, newValue)
	}
}

func TestFileStoreBufferedVisibleFlushTakesWriterCut(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "buffered-flush-lock-*")
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = collection.Close()
		_ = file.Close()
	}()

	collection.writer.Lock()
	flushed := make(chan error, 1)
	go func() { flushed <- collection.Flush() }()
	select {
	case err := <-flushed:
		collection.writer.Unlock()
		t.Fatalf("Flush bypassed writer cut: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	collection.writer.Unlock()
	select {
	case err := <-flushed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Flush did not complete after writer cut was released")
	}
}

func TestFileStoreBufferedVisibleCheckpointFailureIsSticky(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "buffered-failure-*")
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	value := []byte(`{"value":"visible"}`)
	if _, err := collection.Put([]byte("key"), value); err != nil {
		t.Fatal(err)
	}

	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	checkpointErr := collection.flushPhysicalForTest()
	if checkpointErr == nil {
		t.Fatal("checkpoint on a closed device succeeded")
	}
	if persistErr := collection.PersistenceError(); !errors.Is(checkpointErr, persistErr) {
		t.Fatalf("PersistenceError = %v, checkpoint error = %v", persistErr, checkpointErr)
	}
	got, found, err := collection.AppendRaw(nil, []byte("key"))
	if err != nil || !found || !bytes.Equal(got, value) {
		t.Fatalf("read after failed checkpoint = (%q, %v, %v), want %q", got, found, err, value)
	}
	if _, err := collection.Put([]byte("later"), []byte(`{"value":2}`)); !errors.Is(err, checkpointErr) {
		t.Fatalf("Put after failed checkpoint = %v, want sticky %v", err, checkpointErr)
	}
	if err := collection.Flush(); !errors.Is(err, checkpointErr) {
		t.Fatalf("second Flush = %v, want sticky %v", err, checkpointErr)
	}
	if err := collection.Close(); !errors.Is(err, checkpointErr) {
		t.Fatalf("Close = %v, want sticky %v", err, checkpointErr)
	}
}

func TestFileStoreBufferedVisibleRejectsCanonicalMaterialization(t *testing.T) {
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	options.MaterializationDamageGranule = 512
	if _, err := options.normalized(); err == nil {
		t.Fatal("buffered-visible canonical materialization was accepted")
	}
}

func TestFileStoreCheckpointStrengthIsExplicitAndConstrained(t *testing.T) {
	zero, err := (Options{}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	if zero.CheckpointStrength != CheckpointPowerSafe {
		t.Fatalf("zero checkpoint strength = %d, want power-safe", zero.CheckpointStrength)
	}
	ordinary := testFileStoreOptions()
	ordinary.Durability = DurabilityBufferedVisible
	ordinary.Backend = BackendPortable
	ordinary.CheckpointStrength = CheckpointFilesystem
	if _, err := ordinary.normalized(); err != nil {
		t.Fatalf("explicit ordinary-filesystem checkpoint rejected: %v", err)
	}
	file, err := os.CreateTemp(t.TempDir(), "ordinary-checkpoint-*")
	if err != nil {
		t.Fatal(err)
	}
	collection, err := Create(file, ordinary)
	if err != nil {
		t.Fatal(err)
	}
	if got := collection.Stats().CheckpointStrength; got != CheckpointFilesystem {
		t.Fatalf("reported checkpoint strength = %d, want ordinary filesystem", got)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*Options)
	}{
		{"sync durability", func(o *Options) { o.Durability = DurabilitySync }},
		{"async durability", func(o *Options) { o.Durability = DurabilityAsyncVisible }},
		{"auto backend", func(o *Options) { o.Backend = BackendAuto }},
		{"ring backend", func(o *Options) { o.Backend = BackendIOUring }},
		{"direct try", func(o *Options) { o.WriteMode = WriteDirectTry }},
		{"direct require", func(o *Options) { o.WriteMode = WriteDirectRequire }},
		{"unknown strength", func(o *Options) { o.CheckpointStrength = CheckpointFilesystem + 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := ordinary
			test.mutate(&options)
			if _, err := options.normalized(); err == nil {
				t.Fatalf("options accepted: %+v", options)
			}
		})
	}
}

func TestFileStoreBufferedVisibleAutomaticallyFoldsOverlayPressure(t *testing.T) {
	// A buffered-visible class-5 overlay tracks a normalized, bounded number of
	// distinct dirty leaves per fold. Touching the next distinct leaf with no
	// intervening Flush is the genuine staging-pressure trigger: it folds the
	// first window into a rooted publication and accounts it as a device-silent
	// overlay fold.
	//
	// This seeds a corpus wide enough to span the explicitly narrowed runtime
	// window. The bulk cutover does not run the row-overlay logic, so the seed
	// leaves both pressure counters at zero; the test then updates one key from
	// each of more than that many distinct leaves inside a single window. No
	// snapshot is held, so the completed fold can recycle its row arena
	// immediately.
	const corpusSize = 12_000
	built, keys, _ := buildFilePrimaryCorpus(t, corpusSize)
	options := Options{
		Backend:           BackendPortable,
		ResidentBytes:     32 << 20,
		Durability:        DurabilityBufferedVisible,
		MaxBatchDocuments: 1,
		MaxDocumentBytes:  1 << 10,
		// Exercise runtime pressure without requiring a corpus wider than the
		// 1,024-leaf compile-time ceiling. Normalization derives the exact
		// admitted leaf window from this descriptor pool.
		BufferCount: 384,
	}
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	pressureLimit := normalized.primaryUnifiedOverlayBuckets
	if pressureLimit <= 0 || pressureLimit >= primaryUnifiedOverlayBuckets {
		t.Fatalf("overlay pressure limit = %d, want a narrowed runtime window in (0, %d)",
			pressureLimit, primaryUnifiedOverlayBuckets)
	}
	file := createPrimaryPointFile(t, built, options, "buffered-pressure.db")
	path := file.Name()
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	baseline := collection.Stats()
	if baseline.AutomaticCheckpoints != 0 {
		t.Fatalf(
			"bulk seed forced %d automatic checkpoints; the trigger must come from the update window",
			baseline.AutomaticCheckpoints,
		)
	}
	if baseline.PrimaryOverlayFolds != 0 {
		t.Fatalf(
			"bulk seed performed %d overlay folds; the trigger must come from the update window",
			baseline.PrimaryOverlayFolds,
		)
	}

	// One key per distinct routed leaf, enough to cross the normalized cap.
	// Selecting by route bucket guarantees the update window touches strictly
	// more than the table's admitted dirty-leaf count.
	wantLeaves := pressureLimit + 8
	state := collection.state.Load()
	seen := make(map[storeio.BucketID]struct{}, wantLeaves)
	targets := make([]string, 0, wantLeaves)
	for _, key := range keys {
		route, routeErr := collection.currentPrimaryResidentRoute(state, []byte(key))
		if routeErr != nil {
			t.Fatal(routeErr)
		}
		if _, ok := seen[route.Bucket]; ok {
			continue
		}
		seen[route.Bucket] = struct{}{}
		targets = append(targets, key)
		if len(targets) == wantLeaves {
			break
		}
	}
	if len(targets) == 0 {
		t.Fatalf(
			"seed corpus exposed no routed compact leaves",
		)
	}

	updated := make(map[string][]byte, len(targets))
	for at := 0; at < primaryUnifiedOverlayRecords+len(targets); at++ {
		key := targets[at%len(targets)]
		value := fmt.Appendf(nil, `{"pressure":%d,"leaf":%d}`, at, at)
		canonical, canonicalErr := vibejson.AppendCanonicalize(nil, value)
		if canonicalErr != nil {
			t.Fatal(canonicalErr)
		}
		updated[key] = canonical
		if _, putErr := collection.Put([]byte(key), value); putErr != nil {
			t.Fatalf("update %q: %v", key, putErr)
		}
		if collection.Stats().PrimaryOverlayFolds > baseline.PrimaryOverlayFolds {
			break
		}
	}

	stats := collection.Stats()
	if stats.PrimaryOverlayFolds <= baseline.PrimaryOverlayFolds {
		t.Fatalf(
			"primary overlay folds = %d, baseline %d; class-5 overlay pressure across %d leaves did not fold",
			stats.PrimaryOverlayFolds, baseline.PrimaryOverlayFolds, len(targets),
		)
	}
	if stats.AutomaticCheckpoints != baseline.AutomaticCheckpoints {
		t.Fatalf(
			"automatic checkpoints = %d, baseline %d; device-silent row fold was mislabeled as forced persistence",
			stats.AutomaticCheckpoints, baseline.AutomaticCheckpoints,
		)
	}
	if stats.PublishedGeneration <= baseline.PublishedGeneration {
		t.Fatalf(
			"published generation = %d, baseline %d; the forced fold never rooted its rows",
			stats.PublishedGeneration, baseline.PublishedGeneration,
		)
	}
	// Buffered-visible pressure folds remain device-silent. Durability belongs
	// to the explicit Flush below (or to a later bounded committer-pressure
	// checkpoint), preserving the mode's group-commit contract.
	if stats.DeviceCommits != baseline.DeviceCommits {
		t.Fatalf(
			"device commits = %d, baseline %d; a row-overlay fold performed an eager device checkpoint",
			stats.DeviceCommits, baseline.DeviceCommits,
		)
	}
	if stats.ResidentBytes > stats.CapacityBytes ||
		stats.DirtyBytes > stats.CapacityBytes {
		t.Fatalf(
			"cache escaped bound: resident=%d dirty=%d capacity=%d",
			stats.ResidentBytes, stats.DirtyBytes, stats.CapacityBytes,
		)
	}
	if stats.CapacityBytes != baseline.CapacityBytes ||
		stats.CommitCapacityBytes != baseline.CommitCapacityBytes {
		t.Fatalf(
			"configured memory bounds changed: cache=%d/%d commit=%d/%d",
			stats.CapacityBytes, baseline.CapacityBytes,
			stats.CommitCapacityBytes, baseline.CommitCapacityBytes,
		)
	}
	if got, want := collection.Len(), uint64(corpusSize); got != want {
		t.Fatalf("Len = %d, want %d", got, want)
	}

	// An explicit Flush is a requested checkpoint, not a pressure one: it must not
	// move the automatic counter.
	automaticCheckpoints := stats.AutomaticCheckpoints
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := collection.Stats().AutomaticCheckpoints; got != automaticCheckpoints {
		t.Fatalf(
			"explicit Flush changed automatic checkpoints from %d to %d",
			automaticCheckpoints, got,
		)
	}
	afterFlush := collection.Stats()
	if afterFlush.JournalDeltaCheckpoints <= stats.JournalDeltaCheckpoints &&
		afterFlush.DeviceCommits <= stats.DeviceCommits {
		t.Fatalf(
			"explicit Flush advanced neither journal nor device: before=%+v after=%+v",
			stats, afterFlush,
		)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	// The pressure-forced checkpoint plus the final Flush make every update
	// durable: a reopen must see the whole corpus and every updated value byte for
	// byte.
	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	reopened, err := Open(reopenedFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, want := reopened.Len(), uint64(corpusSize); got != want {
		t.Fatalf("reopened Len = %d, want %d", got, want)
	}
	var scratch []byte
	for key, value := range updated {
		got, found, rawErr := reopened.AppendRaw(scratch[:0], []byte(key))
		if rawErr != nil || !found || !bytes.Equal(got, value) {
			t.Fatalf("reopened %q = (%q, %v, %v), want %q", key, got, found, rawErr, value)
		}
		scratch = got
	}
}

func TestFileStoreBufferedVisibleSupersedesExactRetiredPagesAndReopens(t *testing.T) {
	path := t.TempDir() + "/buffered-supersession.db"
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	first := []byte(`{"value":"first","pad":"aaaaaaaaaaaaaaaa"}`)
	second := []byte(`{"value":"second","pad":"bbbbbbbbbbbbbbbb"}`)
	canonicalSecond, err := vibejson.AppendCanonicalize(nil, second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("key"), first); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("key"), second); err != nil {
		t.Fatal(err)
	}
	if got, found, err := collection.AppendRaw(nil, []byte("key")); err != nil ||
		!found || !bytes.Equal(got, canonicalSecond) {
		t.Fatalf("latest buffered value = (%q, %v, %v)", got, found, err)
	}
	// The primary graph does not cancel copy-on-write pages the way the committer's
	// SupersededPageWrites counter once measured; a hot replacement drops the
	// superseded version's volatile frames and the checkpoint retires the durable
	// extents it made unreachable. So the observable that proves the supersession
	// is the retirement table growing across the checkpoint, not a page-write
	// counter that never moves on this layout.
	beforeCheckpoint := collection.Stats()
	if err := collection.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	afterCheckpoint := collection.Stats()
	if afterCheckpoint.PendingRetiredExtents <= beforeCheckpoint.PendingRetiredExtents ||
		afterCheckpoint.PendingRetiredBytes <= beforeCheckpoint.PendingRetiredBytes {
		t.Fatalf("checkpoint retired no superseded extents: before=%d extents/%d bytes, after=%d extents/%d bytes",
			beforeCheckpoint.PendingRetiredExtents, beforeCheckpoint.PendingRetiredBytes,
			afterCheckpoint.PendingRetiredExtents, afterCheckpoint.PendingRetiredBytes)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	reopened, err := Open(reopenedFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, found, err := reopened.AppendRaw(nil, []byte("key")); err != nil ||
		!found || !bytes.Equal(got, canonicalSecond) {
		t.Fatalf("reopened latest value = (%q, %v, %v)", got, found, err)
	}
}

func TestFileStoreBufferedVisibleNeverDurableReusePlateausAndReopens(t *testing.T) {
	path := t.TempDir() + "/buffered-never-durable-reuse.db"
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	options.ResidentBytes = 64 << 20
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	beforeSnapshots := collection.committer.Stats()

	key := []byte("hot")
	var last []byte
	var plateau uint64
	const warmup = 16
	const cycles = 64
	for cycle := range cycles {
		value := fmt.Appendf(
			nil,
			`{"cycle":%d,"pad":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`,
			cycle,
		)
		last, err = vibejson.AppendCanonicalize(last[:0], value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := collection.Put(key, value); err != nil {
			t.Fatalf("cycle %d Put: %v", cycle, err)
		}
		// An admitted Snapshot materializes the current overlay without
		// authorizing a physical checkpoint; closing each snapshot before the next
		// mutation gives every intervening publication the exact no-reader
		// supersession proof.
		snapshot, err := collection.Snapshot()
		if err != nil {
			t.Fatalf("cycle %d Snapshot: %v", cycle, err)
		}
		got, found, readErr := snapshot.AppendRaw(nil, key)
		if readErr != nil || !found || !bytes.Equal(got, last) {
			_ = snapshot.Close()
			t.Fatalf(
				"cycle %d snapshot = (%q, %v, %v), want %q",
				cycle, got, found, readErr, last,
			)
		}
		if err := snapshot.Close(); err != nil {
			t.Fatal(err)
		}
		if cycle == 0 {
			stats := collection.committer.Stats()
			if stats.DeviceCommits != beforeSnapshots.DeviceCommits ||
				stats.DurableGeneration != beforeSnapshots.DurableGeneration {
				t.Fatalf(
					"ordinary snapshot crossed a physical checkpoint: before=%+v after=%+v",
					beforeSnapshots, stats,
				)
			}
		}
		if cycle == warmup-1 {
			plateau = collection.state.Load().fileEnd
		}
	}
	after := collection.state.Load().fileEnd
	// One retained tail witness plus bounded free-log reshaping may extend the
	// warmup high-water by a few pages. It must not grow once per materialized
	// generation, which was the pre-integration failure mode.
	maxGrowth := uint64(8 * options.PageSize)
	if after > plateau+maxGrowth {
		t.Fatalf(
			"never-durable COW reuse did not plateau: warmup=%d after=%d growth=%d limit=%d",
			plateau, after, after-plateau, maxGrowth,
		)
	}
	stats := collection.committer.Stats()
	if stats.SupersededPageWrites == 0 {
		t.Fatalf("materialized churn superseded no queued page writes: %+v", stats)
	}
	// Each materialized generation merges into the one descriptor awaiting a
	// checkpoint, so snapshot churn never exhausts the committer queue.
	if stats.MergedGenerations == 0 || stats.QueuedGenerations > 1 {
		t.Fatalf("snapshot churn did not share one committer descriptor: %+v", stats)
	}
	if forced := collection.Stats().AutomaticCheckpoints; forced != 0 {
		t.Fatalf("bounded snapshot churn forced %d checkpoints", forced)
	}
	if err := collection.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	crash := openBufferedImage(
		t, captureJournalImage(t, path), options,
	)
	if got, found, err := crash.AppendRaw(nil, key); err != nil ||
		!found || !bytes.Equal(got, last) {
		t.Fatalf(
			"crash image latest value = (%q, %v, %v), want %q",
			got, found, err, last,
		)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	reopened, err := Open(reopenedFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, found, err := reopened.AppendRaw(nil, key); err != nil ||
		!found || !bytes.Equal(got, last) {
		t.Fatalf(
			"reopened latest value = (%q, %v, %v), want %q",
			got, found, err, last,
		)
	}
	// Allocate and durably publish once more after replay. If the prior
	// generation failed to persist the reuse delete, this allocation can hand
	// out a live extent and the checkpoint/re-read catches the overlap.
	final := []byte(`{"cycle":"reopened"}`)
	if _, err := reopened.Put(key, final); err != nil {
		t.Fatal(err)
	}
	if err := reopened.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	if got, found, err := reopened.AppendRaw(nil, key); err != nil ||
		!found || !bytes.Equal(got, final) {
		t.Fatalf(
			"post-reopen update = (%q, %v, %v), want %q",
			got, found, err, final,
		)
	}
}

func TestFileStoreBufferedVisibleSnapshotPinsRetiredQueuedPages(t *testing.T) {
	path := t.TempDir() + "/buffered-snapshot-pin.db"
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = collection.Close()
		_ = file.Close()
	}()

	first := []byte(`{"value":"snapshot"}`)
	second := []byte(`{"value":"current"}`)
	if _, err := collection.Put([]byte("key"), first); err != nil {
		t.Fatal(err)
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	// The snapshot pins the ordered-primary graph the first Put published; the
	// second Put copies it forward and retires that root. The pin is what this
	// test proves: the historical read below must still resolve the first value
	// from the retired root after it has been evicted, so the second Put cannot
	// have reclaimed the pages the snapshot still needs.
	oldRefs := []storeio.PageRef{snapshot.state.root.PrimaryRoot}
	if _, err := collection.Put([]byte("key"), second); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	// Force the historical read to fault the generation-two pages from disk.
	// If any queued write it needs was omitted, identity/checksum validation
	// fails here instead of being hidden by dirty cache residency.
	for _, ref := range oldRefs {
		if ref != (storeio.PageRef{}) {
			collection.cache.Invalidate(ref)
		}
	}
	if got, found, err := snapshot.AppendRaw(nil, []byte("key")); err != nil ||
		!found || !bytes.Equal(got, first) {
		t.Fatalf("evicted historical snapshot = (%q, %v, %v)", got, found, err)
	}
	if got, found, err := collection.AppendRaw(nil, []byte("key")); err != nil ||
		!found || !bytes.Equal(got, second) {
		t.Fatalf("current value = (%q, %v, %v)", got, found, err)
	}
}

func TestFileStoreBufferedVisibleSupersessionCoversDeleteAndBatch(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Table) error
	}{
		{
			name: "delete",
			mutate: func(collection *Table) error {
				deleted, err := collection.Delete([]byte("key"))
				if err == nil && !deleted {
					return errors.New("delete reported missing key")
				}
				return err
			},
		},
		{
			name: "batch",
			mutate: func(collection *Table) error {
				return collection.Update(func(batch *WriteBatch) error {
					return batch.Put([]byte("key"), []byte(`{"value":"batch"}`))
				})
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "buffered-mutation-path-*")
			if err != nil {
				t.Fatal(err)
			}
			options := testFileStoreOptions()
			options.Durability = DurabilityBufferedVisible
			collection, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = collection.Close()
				_ = file.Close()
			}()
			if _, err := collection.Put([]byte("key"), []byte(`{"value":"old"}`)); err != nil {
				t.Fatal(err)
			}
			snapshot, err := collection.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if err := test.mutate(collection); err != nil {
				snapshot.Close()
				t.Fatal(err)
			}
			if err := collection.Flush(); err != nil {
				snapshot.Close()
				t.Fatal(err)
			}
			if got, found, err := snapshot.AppendRaw(nil, []byte("key")); err != nil ||
				!found || !bytes.Contains(got, []byte(`"old"`)) {
				snapshot.Close()
				t.Fatalf("%s historical read = (%q, %v, %v)", test.name, got, found, err)
			}
			snapshot.Close()
		})
	}
}

func openBufferedImage(
	t *testing.T, image journalCrashImage, options Options,
) *Table {
	t.Helper()
	path := t.TempDir() + "/crash-image.db"
	if err := os.WriteFile(path, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".rjournal", image.journal, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = collection.Close()
		_ = file.Close()
	})
	return collection
}
