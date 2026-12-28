package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestConcurrentPrimaryReplaceSameBucketNoLostUpdates(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	targets, _ := concurrentPrimaryTestTargets(t, fixture)
	router := fixture.collection.primaryRouter.Load()
	firstRoute, _ := router.Route([]byte(fixture.keys[targets[0]]))
	secondRoute, _ := router.Route([]byte(fixture.keys[targets[1]]))
	if firstRoute.Bucket != secondRoute.Bucket {
		t.Fatalf("selected keys do not share a bucket: %d != %d", firstRoute.Bucket, secondRoute.Bucket)
	}
	baseGeneration := fixture.collection.Generation()
	baseStats := fixture.collection.Stats()

	publisherEntered := make(chan struct{})
	releasePublisher := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(releasePublisher) })
	var publishCalls atomic.Int64
	previous := concurrentPrimaryReplacePublishHook
	concurrentPrimaryReplacePublishHook = func(bucket storeio.BucketID, _ uint64) {
		if bucket == firstRoute.Bucket && publishCalls.Add(1) == 1 {
			close(publisherEntered)
			<-releasePublisher
		}
	}
	t.Cleanup(func() { concurrentPrimaryReplacePublishHook = previous })

	values := [][]byte{
		canonicalConcurrentPrimaryValue(t, []byte(`{"same_bucket":1,"value":"alpha"}`)),
		canonicalConcurrentPrimaryValue(t, []byte(`{"same_bucket":2,"value":"bravo-bravo"}`)),
	}
	results := make(chan concurrentPrimaryPutResult, 2)
	go func() {
		created, err := fixture.collection.Put(
			[]byte(fixture.keys[targets[0]]), values[0],
		)
		results <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, publisherEntered, "first same-bucket publisher")
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		created, err := fixture.collection.Put(
			[]byte(fixture.keys[targets[1]]), values[1],
		)
		results <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, secondStarted, "second same-bucket caller")
	releaseOnce.Do(func() { close(releasePublisher) })
	for range 2 {
		result := awaitConcurrentPrimary(t, results, "same-bucket replacement")
		if result.err != nil || result.created {
			t.Fatalf("same-bucket replacement: created=%v err=%v", result.created, result.err)
		}
	}
	for lane, target := range targets {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, []byte(fixture.keys[target]), values[lane],
		)
	}
	if got := fixture.collection.Generation(); got != baseGeneration+2 {
		t.Fatalf("generation = %d, want %d", got, baseGeneration+2)
	}
	if got := fixture.collection.Stats().ConcurrentPrimaryReplaces -
		baseStats.ConcurrentPrimaryReplaces; got < 1 || got > 2 {
		t.Fatalf("concurrent replacements = %d, want one or two", got)
	}
}

func TestConcurrentPrimaryReplaceReadersSeeCompleteCanonicalValues(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	key := []byte(fixture.keys[0])
	first := canonicalConcurrentPrimaryValue(
		t, []byte(`{ "reader" : "first", "sequence" : 1 }`),
	)
	second := canonicalConcurrentPrimaryValue(
		t, []byte("{\n\t\"sequence\": 2, \"reader\": \"second\"\n}"),
	)
	allowed := [][]byte{fixture.values[0], first, second}
	baseGeneration := fixture.collection.Generation()
	baseStats := fixture.collection.Stats()

	firstStaged := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(releaseFirst) })
	var stagedCalls atomic.Int64
	previousStaged := concurrentPrimaryReplaceStagedHook
	previousPublish := concurrentPrimaryReplacePublishHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		if stagedCalls.Add(1) == 1 {
			close(firstStaged)
			<-releaseFirst
		}
	}
	concurrentPrimaryReplacePublishHook = func(storeio.BucketID, uint64) {
		runtime.Gosched()
	}
	t.Cleanup(func() {
		concurrentPrimaryReplaceStagedHook = previousStaged
		concurrentPrimaryReplacePublishHook = previousPublish
	})

	const writes = 64
	writerDone := make(chan error, 1)
	go func() {
		for i := range writes {
			value := first
			if i&1 != 0 {
				value = second
			}
			created, err := fixture.collection.Put(key, value)
			if err != nil {
				writerDone <- err
				return
			}
			if created {
				writerDone <- fmt.Errorf("write %d unexpectedly inserted the key", i)
				return
			}
		}
		writerDone <- nil
	}()
	awaitConcurrentPrimary(t, firstStaged, "first staged reader-test write")

	stop := make(chan struct{})
	readerFailure := make(chan error, 1)
	changed := make(chan struct{})
	var changedOnce sync.Once
	var readers sync.WaitGroup
	const readerCount = 4
	readers.Add(readerCount)
	ready := make(chan struct{}, readerCount)
	for reader := range readerCount {
		go func() {
			defer readers.Done()
			announced := false
			for {
				got, found, err := fixture.collection.AppendRaw(nil, key)
				if !announced {
					announced = true
					ready <- struct{}{}
				}
				if err != nil || !found {
					select {
					case readerFailure <- fmt.Errorf(
						"reader %d: found=%v err=%v", reader, found, err,
					):
					default:
					}
					return
				}
				valid := false
				for _, candidate := range allowed {
					if bytes.Equal(got, candidate) {
						valid = true
						if !bytes.Equal(got, fixture.values[0]) {
							changedOnce.Do(func() { close(changed) })
						}
						break
					}
				}
				if !valid {
					select {
					case readerFailure <- fmt.Errorf(
						"reader %d observed partial/noncanonical value %q", reader, got,
					):
					default:
					}
					return
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
	}
	for range readerCount {
		awaitConcurrentPrimary(t, ready, "reader startup")
	}
	releaseOnce.Do(func() { close(releaseFirst) })
	if err := awaitConcurrentPrimary(t, writerDone, "reader-test writer"); err != nil {
		close(stop)
		readers.Wait()
		t.Fatal(err)
	}
	select {
	case <-changed:
	case err := <-readerFailure:
		close(stop)
		readers.Wait()
		t.Fatal(err)
	case <-time.After(concurrentPrimaryTestTimeout):
		close(stop)
		readers.Wait()
		t.Fatal("readers never observed a published replacement")
	}
	close(stop)
	readers.Wait()
	select {
	case err := <-readerFailure:
		t.Fatal(err)
	default:
	}
	assertConcurrentPrimaryRaw(t, fixture.collection, key, second)
	if got := fixture.collection.Generation(); got != baseGeneration+writes {
		t.Fatalf("generation = %d, want %d", got, baseGeneration+writes)
	}
	// The first replacement is deliberately staged before the readers start.
	// Direct-read epochs do not veto append-only immutable overlay publication,
	// so every later replacement must retain the concurrent lane while readers
	// verify complete canonical values.
	staged := stagedCalls.Load()
	if staged != writes {
		t.Fatalf("staged calls = %d, want %d", staged, writes)
	}
	if got := fixture.collection.Stats().ConcurrentPrimaryReplaces -
		baseStats.ConcurrentPrimaryReplaces; got != uint64(staged) {
		t.Fatalf("concurrent replacements = %d, want staged count %d", got, staged)
	}
}

func TestConcurrentPrimaryExclusiveOperationsWaitAndIncludeCut(t *testing.T) {
	for _, operation := range []string{"snapshot", "flush"} {
		t.Run(operation, func(t *testing.T) {
			fixture := openConcurrentPrimaryTestFixture(
				t, 512, concurrentPrimaryTestOptions(),
			)
			key := []byte(fixture.keys[0])
			value := canonicalConcurrentPrimaryValue(
				t, fmt.Appendf(nil, `{ "exclusive": %q, "cut": 1 }`, operation),
			)
			baseGeneration := fixture.collection.Generation()

			staged := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			exclusiveAttempt := make(chan struct{}, 1)
			var stagedOnce sync.Once
			previousStaged := concurrentPrimaryReplaceStagedHook
			previousExclusive := concurrentPrimaryExclusiveWaitHook
			concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
				stagedOnce.Do(func() { close(staged) })
				<-release
			}
			concurrentPrimaryExclusiveWaitHook = func(name string) {
				if name == operation {
					exclusiveAttempt <- struct{}{}
				}
			}
			t.Cleanup(func() {
				concurrentPrimaryReplaceStagedHook = previousStaged
				concurrentPrimaryExclusiveWaitHook = previousExclusive
			})

			putDone := make(chan concurrentPrimaryPutResult, 1)
			go func() {
				created, err := fixture.collection.Put(key, value)
				putDone <- concurrentPrimaryPutResult{created: created, err: err}
			}()
			awaitConcurrentPrimary(t, staged, "staged writer before exclusive operation")

			type exclusiveResult struct {
				snapshot *Snapshot
				err      error
			}
			exclusiveDone := make(chan exclusiveResult, 1)
			go func() {
				if operation == "snapshot" {
					snapshot, err := fixture.collection.Snapshot()
					exclusiveDone <- exclusiveResult{snapshot: snapshot, err: err}
					return
				}
				exclusiveDone <- exclusiveResult{err: fixture.collection.Flush()}
			}()
			awaitConcurrentPrimary(t, exclusiveAttempt, operation+" exclusive attempt")
			if fixture.collection.writer.TryLock() {
				fixture.collection.writer.Unlock()
				t.Fatal("exclusive writer gate acquired while staged fast writer held its read side")
			}
			releaseOnce.Do(func() { close(release) })
			putResult := awaitConcurrentPrimary(t, putDone, "writer before "+operation)
			if putResult.err != nil || putResult.created {
				t.Fatalf("replacement: created=%v err=%v", putResult.created, putResult.err)
			}
			result := awaitConcurrentPrimary(t, exclusiveDone, operation)
			if result.err != nil {
				t.Fatal(result.err)
			}
			wantGeneration := baseGeneration + 1
			if operation == "snapshot" {
				if result.snapshot == nil {
					t.Fatal("Snapshot returned nil")
				}
				if result.snapshot.Generation() != wantGeneration {
					t.Fatalf(
						"snapshot generation = %d, want %d",
						result.snapshot.Generation(), wantGeneration,
					)
				}
				got, found, err := result.snapshot.AppendRaw(nil, key)
				if err != nil || !found || !bytes.Equal(got, value) {
					t.Fatalf("snapshot cut: found=%v value=%s err=%v", found, got, err)
				}
				if err := result.snapshot.Close(); err != nil {
					t.Fatal(err)
				}
				return
			}

			if got := fixture.collection.DurableGeneration(); got != wantGeneration {
				t.Fatalf("durable generation = %d, want %d", got, wantGeneration)
			}
			image := captureJournalImage(t, fixture.path)
			recoveryPath := filepath.Join(t.TempDir(), "recovered.vibe")
			if err := os.WriteFile(recoveryPath, image.store, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(recoveryPath+".rjournal", image.journal, 0o600); err != nil {
				t.Fatal(err)
			}
			recoveryFile, err := os.OpenFile(recoveryPath, os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer recoveryFile.Close()
			recovered, err := Open(recoveryFile, concurrentPrimaryTestOptions())
			if err != nil {
				t.Fatal(err)
			}
			assertConcurrentPrimaryRaw(t, recovered, key, value)
			if err := recovered.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConcurrentPrimaryPutCanonicalizationDoesNotConvoyExclusiveWriter(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	collection := fixture.collection
	prepareKey := []byte(fixture.keys[0])
	prepareValue := []byte(`{ "flush_cut": 1, "prepared": true }`)
	if created, err := collection.Put(prepareKey, prepareValue); err != nil || created {
		t.Fatalf("prepare replacement: created=%v err=%v", created, err)
	}
	preparedGeneration := collection.Generation()

	candidateKey := []byte(fixture.keys[1])
	candidateValue := []byte(`{ "candidate": true, "order": [3, 2, 1] }`)
	want := canonicalConcurrentPrimaryValue(t, candidateValue)
	canonicalEntered := make(chan struct{})
	releaseCanonical := make(chan struct{})
	canonicalComplete := make(chan struct{})
	flushHoldingWriter := make(chan struct{})
	releaseFlush := make(chan struct{})
	staged := make(chan struct{})
	var canonicalEnteredOnce sync.Once
	var canonicalCompleteOnce sync.Once
	var flushHoldingOnce sync.Once
	var stagedOnce sync.Once
	var releaseCanonicalOnce sync.Once
	var releaseFlushOnce sync.Once
	defer releaseCanonicalOnce.Do(func() { close(releaseCanonical) })
	defer releaseFlushOnce.Do(func() { close(releaseFlush) })

	previousCanonical := concurrentPrimaryPutCanonicalizeHook
	previousPreSync := recoveryJournalDeltaPreSyncHook
	previousStaged := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryPutCanonicalizeHook = func(done bool) {
		if !done {
			canonicalEnteredOnce.Do(func() { close(canonicalEntered) })
			<-releaseCanonical
			return
		}
		canonicalCompleteOnce.Do(func() { close(canonicalComplete) })
	}
	recoveryJournalDeltaPreSyncHook = func(uint64) {
		flushHoldingOnce.Do(func() { close(flushHoldingWriter) })
		<-releaseFlush
	}
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		stagedOnce.Do(func() { close(staged) })
	}
	t.Cleanup(func() {
		concurrentPrimaryPutCanonicalizeHook = previousCanonical
		recoveryJournalDeltaPreSyncHook = previousPreSync
		concurrentPrimaryReplaceStagedHook = previousStaged
	})

	putDone := make(chan concurrentPrimaryPutResult, 1)
	go func() {
		created, err := collection.Put(candidateKey, candidateValue)
		putDone <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, canonicalEntered, "private canonicalization entry")

	flushDone := make(chan error, 1)
	go func() { flushDone <- collection.Flush() }()
	// The Flush hook runs only after Flush owns writer exclusively. If the Put
	// took writer.RLock before private canonicalization, this wait deadlocks and
	// the test times out exactly at the convoy regression.
	awaitConcurrentPrimary(t, flushHoldingWriter, "Flush writer acquisition")
	releaseCanonicalOnce.Do(func() { close(releaseCanonical) })
	awaitConcurrentPrimary(t, canonicalComplete, "private canonicalization completion")
	select {
	case <-staged:
		t.Fatal("candidate routed or staged while Flush still held writer")
	default:
	}
	releaseFlushOnce.Do(func() { close(releaseFlush) })
	if err := awaitConcurrentPrimary(t, flushDone, "exclusive Flush"); err != nil {
		t.Fatal(err)
	}
	result := awaitConcurrentPrimary(t, putDone, "post-Flush candidate")
	if result.err != nil || result.created {
		t.Fatalf("candidate replacement: created=%v err=%v",
			result.created, result.err)
	}
	awaitConcurrentPrimary(t, staged, "candidate shared staging")
	if got := collection.Generation(); got != preparedGeneration+1 {
		t.Fatalf("generation = %d, want %d", got, preparedGeneration+1)
	}
	if got := collection.DurableGeneration(); got != preparedGeneration {
		t.Fatalf("durable generation = %d, want flushed cut %d",
			got, preparedGeneration)
	}
	assertConcurrentPrimaryRaw(t, collection, candidateKey, want)
}

func TestConcurrentPrimaryPutPreflightDefersErrorsUntilLaneRecheck(t *testing.T) {
	persistenceFailure := errors.New("preflight persistence failure")
	tests := []struct {
		name      string
		configure func(*Table) func()
		wantErr   error
	}{
		{
			name: "closed wins",
			configure: func(collection *Table) func() {
				collection.closed = true
				return func() { collection.closed = false }
			},
			wantErr: ErrClosed,
		},
		{
			name: "persistence failure wins",
			configure: func(collection *Table) func() {
				collection.journalFailure.Store(&journalFailureBox{
					err: persistenceFailure,
				})
				return func() { collection.journalFailure.Store(nil) }
			},
			wantErr: persistenceFailure,
		},
		{
			name: "lane change wins",
			configure: func(collection *Table) func() {
				collection.onlineIndexBuild.Store(true)
				return func() { collection.onlineIndexBuild.Store(false) }
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := openConcurrentPrimaryTestFixture(
				t, 256, concurrentPrimaryTestOptions(),
			)
			collection := fixture.collection
			canonicalEntered := make(chan struct{})
			releaseCanonical := make(chan struct{})
			var enteredOnce sync.Once
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(releaseCanonical) })
			previousCanonical := concurrentPrimaryPutCanonicalizeHook
			concurrentPrimaryPutCanonicalizeHook = func(done bool) {
				if done {
					return
				}
				enteredOnce.Do(func() { close(canonicalEntered) })
				<-releaseCanonical
			}
			t.Cleanup(func() {
				concurrentPrimaryPutCanonicalizeHook = previousCanonical
			})

			type tryResult struct {
				handled bool
				created bool
				err     error
			}
			resultChannel := make(chan tryResult, 1)
			go func() {
				handled, created, err := collection.tryConcurrentPrimaryPut(
					[]byte(fixture.keys[0]), []byte(`{"unfinished":`),
				)
				resultChannel <- tryResult{
					handled: handled, created: created, err: err,
				}
			}()
			awaitConcurrentPrimary(t, canonicalEntered, "preflight canonicalization")
			collection.writer.Lock()
			restore := test.configure(collection)
			collection.writer.Unlock()
			restored := false
			defer func() {
				if restored {
					return
				}
				collection.writer.Lock()
				restore()
				collection.writer.Unlock()
			}()
			releaseOnce.Do(func() { close(releaseCanonical) })
			result := awaitConcurrentPrimary(t, resultChannel, "preflight result")
			collection.writer.Lock()
			restore()
			collection.writer.Unlock()
			restored = true
			if result.handled || result.created {
				t.Fatalf("preflight result handled/created = %v/%v, want false/false",
					result.handled, result.created)
			}
			if test.wantErr == nil {
				if result.err != nil {
					t.Fatalf("lane recheck error = %v, want nil", result.err)
				}
				return
			}
			if !errors.Is(result.err, test.wantErr) {
				t.Fatalf("preflight error = %v, want %v", result.err, test.wantErr)
			}
		})
	}
}

func TestConcurrentPrimaryReplaceUnsupportedShapesFallBack(t *testing.T) {
	type fallbackCase struct {
		name    string
		options func(*testing.T) Options
		open    func(*testing.T, Options) concurrentPrimaryTestFixture
		mutate  func(*testing.T, concurrentPrimaryTestFixture)
	}
	replace := func(value []byte) func(*testing.T, concurrentPrimaryTestFixture) {
		return func(t *testing.T, fixture concurrentPrimaryTestFixture) {
			created, err := fixture.collection.Put([]byte(fixture.keys[0]), value)
			if err != nil || created {
				t.Fatalf("replacement: created=%v err=%v", created, err)
			}
			assertConcurrentPrimaryRaw(
				t, fixture.collection, []byte(fixture.keys[0]),
				canonicalConcurrentPrimaryValue(t, value),
			)
		}
	}
	cases := []fallbackCase{
		{
			name: "sync-mode",
			options: func(*testing.T) Options {
				return Options{Backend: BackendPortable, ResidentBytes: 64 << 20}
			},
			mutate: replace([]byte(`{"mode":"sync","id":0}`)),
		},
		{
			name: "recovery-journal",
			options: func(*testing.T) Options {
				options := concurrentPrimaryTestOptions()
				options.RecoveryJournal = true
				return options
			},
			mutate: replace([]byte(`{"mode":"journal","id":0}`)),
		},
		{
			name: "exact-index",
			options: func(*testing.T) Options {
				return primaryExactOverlayTestOptions("/group")
			},
			mutate: replace([]byte(`{"id":0,"group":41,"name":"indexed"}`)),
		},
		{
			name: "schema",
			options: func(t *testing.T) Options {
				schema, err := store.CompileSchema(store.SchemaDefinition{
					Root: store.SchemaObject,
					Fields: []store.SchemaField{{
						Path: "/id", Types: store.SchemaInteger, Required: true,
					}},
				})
				if err != nil {
					t.Fatal(err)
				}
				options := concurrentPrimaryTestOptions()
				options.Table.Schema = schema
				return options
			},
			open:   openConcurrentPrimarySeededTestFixture,
			mutate: replace([]byte(`{"id":0,"schema":"checked"}`)),
		},
		{
			name: "overflow-replacement",
			options: func(*testing.T) Options {
				options := concurrentPrimaryTestOptions()
				options.InlineValueBytes = 64
				options.MaxDocumentBytes = 2048
				return options
			},
			mutate: replace(fmt.Appendf(
				nil, `{"id":0,"overflow":%q}`, bytes.Repeat([]byte("x"), 512),
			)),
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			options := test.options(t)
			var fixture concurrentPrimaryTestFixture
			if test.open != nil {
				fixture = test.open(t, options)
			} else {
				fixture = openConcurrentPrimaryTestFixture(t, 256, options)
			}
			baseGeneration := fixture.collection.Generation()
			baseStats := fixture.collection.Stats()
			var stagedCalls atomic.Int64
			previous := concurrentPrimaryReplaceStagedHook
			concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
				stagedCalls.Add(1)
			}
			t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previous })

			test.mutate(t, fixture)
			if got := stagedCalls.Load(); got != 0 {
				t.Fatalf("unsupported shape reached fast-path staged hook %d times", got)
			}
			if got := fixture.collection.Stats().ConcurrentPrimaryReplaces -
				baseStats.ConcurrentPrimaryReplaces; got != 0 {
				t.Fatalf("unsupported shape recorded %d concurrent replacements", got)
			}
			if got := fixture.collection.Generation(); got != baseGeneration+1 {
				t.Fatalf("generation = %d, want %d", got, baseGeneration+1)
			}
		})
	}
}

func TestConcurrentPrimaryReplaceGenerationIncrementsExactly(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	key := []byte(fixture.keys[0])
	baseGeneration := fixture.collection.Generation()
	baseStats := fixture.collection.Stats()
	var stagedCalls atomic.Int64
	previous := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		stagedCalls.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previous })

	const writes = 32
	var final []byte
	for i := range writes {
		value := fmt.Appendf(nil, `{ "generation": %d, "stable": true }`, i)
		final = canonicalConcurrentPrimaryValue(t, value)
		created, err := fixture.collection.Put(key, value)
		if err != nil || created {
			t.Fatalf("write %d: created=%v err=%v", i, created, err)
		}
		if got := fixture.collection.Generation(); got != baseGeneration+uint64(i)+1 {
			t.Fatalf(
				"after write %d generation = %d, want %d",
				i, got, baseGeneration+uint64(i)+1,
			)
		}
	}
	assertConcurrentPrimaryRaw(t, fixture.collection, key, final)
	if got := stagedCalls.Load(); got != writes {
		t.Fatalf("staged calls = %d, want %d", got, writes)
	}
	if got := fixture.collection.Stats().ConcurrentPrimaryReplaces -
		baseStats.ConcurrentPrimaryReplaces; got != writes {
		t.Fatalf("concurrent replacements = %d, want %d", got, writes)
	}
}
