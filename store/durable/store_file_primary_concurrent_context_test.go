package durable

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func TestConcurrentPrimaryScratchIsFixedAndLargeInputFallsBack(t *testing.T) {
	options := concurrentPrimaryTestOptions()
	options.InlineValueBytes = storeio.CommonPrimaryLeafMaxExtentBytes
	fixture := openConcurrentPrimaryTestFixture(t, 256, options)
	pool := fixture.collection.primaryConcurrentContexts
	if pool == nil || pool.rawLimit != ordinaryValueBytes {
		t.Fatalf("concurrent raw scratch limit = %v, want %d", pool, ordinaryValueBytes)
	}
	before := fixture.collection.Stats()
	if before.ConcurrentPrimaryScratchBytes == 0 {
		t.Fatal("eligible store reports no concurrent-primary scratch")
	}

	key := []byte(fixture.keys[0])
	src := []byte(strings.Repeat(" ", ordinaryValueBytes+1) +
		`{"bounded":true}`)
	want := canonicalConcurrentPrimaryValue(t, src)
	created, err := fixture.collection.Put(key, src)
	if err != nil || created {
		t.Fatalf("large bounded fallback: created=%v err=%v", created, err)
	}
	assertConcurrentPrimaryRaw(t, fixture.collection, key, want)
	after := fixture.collection.Stats()
	if got := after.ConcurrentPrimaryReplaces - before.ConcurrentPrimaryReplaces; got != 0 {
		t.Fatalf("large input used concurrent lane %d times, want fallback", got)
	}
	if after.ConcurrentPrimaryScratchBytes != before.ConcurrentPrimaryScratchBytes {
		t.Fatalf(
			"concurrent scratch grew from %d to %d bytes",
			before.ConcurrentPrimaryScratchBytes,
			after.ConcurrentPrimaryScratchBytes,
		)
	}
}

func TestConcurrentPrimaryMaxExtentReplacementSplitsBeforeOverlay(t *testing.T) {
	const documents = 16_384
	keys, docs := unifiedPrimaryCorpus(documents, true)
	options := Options{
		ResidentBytes: 64 << 20,
		Backend:       BackendPortable,
		Durability:    DurabilityBufferedVisible,
	}
	collection := unifiedBenchStoreWith(t, keys, docs, options, options)
	router := collection.primaryRouter.Load()
	if router == nil {
		t.Fatal("primary router is unavailable")
	}

	selected := -1
	for i := range keys {
		route, ok := router.Route([]byte(keys[i]))
		if ok && route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
			selected = i
			break
		}
	}
	if selected < 0 {
		t.Fatal("compact corpus produced no maximum-extent stripe")
	}
	canonical, err := vibejson.AppendCanonicalize(nil, docs[selected])
	if err != nil {
		t.Fatal(err)
	}
	replacement := append([]byte(nil), canonical...)
	const countryPrefix = `"country":"`
	country := bytes.Index(replacement, []byte(countryPrefix))
	if country < 0 || country+len(countryPrefix)+2 > len(replacement) {
		t.Fatalf("selected document has no two-byte country: %s", replacement)
	}
	country += len(countryPrefix)
	alternate := "ZZ"
	if string(replacement[country:country+2]) == alternate {
		alternate = "YY"
	}
	copy(replacement[country:country+2], alternate)

	before := collection.Stats()
	created, err := collection.Put([]byte(keys[selected]), replacement)
	if err != nil || created {
		t.Fatalf("maximum-extent replacement = created %v, err %v", created, err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatalf("flush maximum-extent replacement: %v", err)
	}
	after := collection.Stats()
	if after.PrimaryLeafSplits <= before.PrimaryLeafSplits {
		t.Fatal("maximum-extent codec change did not split before overlay admission")
	}
	if after.ConcurrentPrimaryReplaces != before.ConcurrentPrimaryReplaces {
		t.Fatal("maximum-extent codec change entered the concurrent overlay")
	}
	assertConcurrentPrimaryRaw(
		t, collection, []byte(keys[selected]), replacement,
	)
}

func TestConcurrentPrimaryContextBackingIsLazy(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixtureMode(
		t, 256, concurrentPrimaryTestOptions(), false,
	)
	pool := fixture.collection.primaryConcurrentContexts
	if pool == nil {
		t.Fatal("concurrent context pool is nil")
	}
	if pool.initialized.Load() {
		t.Fatal("read-only open initialized concurrent context backing")
	}
	for i := range pool.contexts {
		context := &pool.contexts[i]
		if context.index != nil || context.patchSpans != nil ||
			context.canonical != nil || context.value != nil ||
			context.publish.signal != nil {
			t.Fatalf("context %d allocated backing before first use", i)
		}
	}
	created, err := fixture.collection.Put(
		[]byte(fixture.keys[0]), []byte(`{"lazy":true}`),
	)
	if err != nil || created {
		t.Fatalf("first replacement = created %v, err %v", created, err)
	}
	if !pool.initialized.Load() {
		t.Fatal("first eligible mutation did not initialize context backing")
	}
	for i := range pool.contexts {
		context := &pool.contexts[i]
		if cap(context.index) == 0 || cap(context.patchSpans) == 0 ||
			cap(context.canonical) == 0 || cap(context.value) == 0 ||
			context.publish.signal == nil {
			t.Fatalf("context %d backing is incomplete after first use", i)
		}
	}
}

func TestConcurrentPrimaryContextPoolExhaustionWakesWithoutLoss(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 256, concurrentPrimaryTestOptions(),
	)
	pool := fixture.collection.primaryConcurrentContexts
	if pool == nil || len(pool.contexts) < 2 {
		t.Fatalf("concurrent context pool = %v, want at least two slots", pool)
	}
	held := make([]*primaryConcurrentContext, len(pool.contexts))
	for i := range held {
		held[i] = pool.acquire()
	}
	if free := pool.free.Load(); free != 0 {
		t.Fatalf("free mask after exhaustion = %#x, want zero", free)
	}

	const waiting = 64
	acquired := make(chan uint8, waiting)
	var released sync.WaitGroup
	released.Add(waiting)
	for range waiting {
		go func() {
			defer released.Done()
			context := pool.acquire()
			acquired <- context.poolSlot
			pool.release(context)
		}()
	}
	deadline := time.Now().Add(concurrentPrimaryTestTimeout)
	for pool.waiters.Load() != waiting && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := pool.waiters.Load(); got != waiting {
		t.Fatalf("blocked waiters = %d, want %d", got, waiting)
	}

	// One returned slot must hand off through every waiter. Each release wakes
	// the next, so a missed exhaustion wake strands this loop deterministically.
	pool.release(held[0])
	held[0] = nil
	for i := range waiting {
		select {
		case slot := <-acquired:
			if slot != 0 {
				t.Fatalf("waiter %d acquired slot %d, want the sole free slot 0", i, slot)
			}
		case <-time.After(concurrentPrimaryTestTimeout):
			t.Fatalf("waiter %d remained blocked after chained releases", i)
		}
	}
	// A waiter reports its slot before it releases it, so the last report can
	// arrive while that waiter still holds slot 0. The free mask is only
	// meaningful once every waiter has returned.
	released.Wait()
	for _, context := range held[1:] {
		pool.release(context)
	}
	if got := pool.waiters.Load(); got != 0 {
		t.Fatalf("waiters after drain = %d, want zero", got)
	}
	wantFree := primaryConcurrentContextMask
	if len(pool.contexts) < primaryConcurrentContextLimit {
		wantFree = (uint64(1) << uint(len(pool.contexts))) - 1
	}
	if got := pool.free.Load(); got != wantFree {
		t.Fatalf("free mask after drain = %#x, want %#x", got, wantFree)
	}
}

func TestConcurrentPrimaryContextPoolCloseRejectsSaturatedOperations(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 256, concurrentPrimaryTestOptions(),
	)
	collection := fixture.collection
	pool := collection.primaryConcurrentContexts
	if pool == nil {
		t.Fatal("concurrent context pool is nil")
	}
	held := make([]*primaryConcurrentContext, len(pool.contexts))
	for index := range held {
		held[index] = pool.acquire()
		if held[index] == nil {
			t.Fatalf("context %d was not acquired", index)
		}
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- collection.Close() }()
	deadline := time.Now().Add(concurrentPrimaryTestTimeout)
	for pool.free.Load()&primaryConcurrentPoolClosed == 0 &&
		time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if pool.free.Load()&primaryConcurrentPoolClosed == 0 {
		t.Fatal("Close did not close the saturated context pool")
	}

	type operationResult struct {
		name string
		err  error
	}
	operations := make(chan operationResult, 2)
	go func() {
		_, err := collection.Put(
			[]byte(fixture.keys[0]), []byte(`{"closed":"put"}`),
		)
		operations <- operationResult{name: "Put", err: err}
	}()
	go func() {
		_, err := collection.Delete([]byte(fixture.keys[1]))
		operations <- operationResult{name: "Delete", err: err}
	}()
	for range 2 {
		select {
		case result := <-operations:
			if !errors.Is(result.err, ErrClosed) {
				t.Fatalf("post-Close %s error = %v, want ErrClosed",
					result.name, result.err)
			}
		case <-time.After(concurrentPrimaryTestTimeout):
			t.Fatal("post-Close operation blocked on saturated context pool")
		}
	}

	for _, context := range held {
		pool.release(context)
	}
	if err := awaitConcurrentPrimary(t, closeDone, "saturated-pool Close"); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentPrimaryContextPoolCASMaintainsUniqueOwnership(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 256, concurrentPrimaryTestOptions(),
	)
	pool := fixture.collection.primaryConcurrentContexts
	if pool == nil {
		t.Fatal("concurrent context pool is nil")
	}
	var owners [primaryConcurrentContextLimit]atomic.Int32
	start := make(chan struct{})
	failure := make(chan string, 1)
	const (
		workers    = 128
		iterations = 500
	)
	var group sync.WaitGroup
	group.Add(workers)
	for range workers {
		go func() {
			defer group.Done()
			<-start
			for range iterations {
				context := pool.acquire()
				slot := int(context.poolSlot)
				if slot >= len(pool.contexts) || &pool.contexts[slot] != context {
					select {
					case failure <- fmt.Sprintf("foreign context slot %d", slot):
					default:
					}
					return
				}
				if owners[slot].Add(1) != 1 {
					select {
					case failure <- fmt.Sprintf("slot %d acquired concurrently", slot):
					default:
					}
					owners[slot].Add(-1)
					pool.release(context)
					return
				}
				runtime.Gosched()
				owners[slot].Add(-1)
				pool.release(context)
			}
		}()
	}
	close(start)
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(concurrentPrimaryTestTimeout):
		t.Fatal("contended context pool did not drain")
	}
	select {
	case message := <-failure:
		t.Fatal(message)
	default:
	}
	if got := pool.waiters.Load(); got != 0 {
		t.Fatalf("waiters after stress = %d, want zero", got)
	}
}

func TestConcurrentPrimaryReplacePressureFallsBackWithoutDeadlock(t *testing.T) {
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

	const writes = primaryUnifiedOverlayRecords + 1
	writeDone := make(chan error, 1)
	var final []byte
	for i := range writes {
		final = fmt.Appendf(final[:0], `{"pressure":%d}`, i)
	}
	go func() {
		for i := range writes {
			value := fmt.Appendf(nil, `{"pressure":%d}`, i)
			created, err := fixture.collection.Put(key, value)
			if err != nil {
				writeDone <- fmt.Errorf("write %d: %w", i, err)
				return
			}
			if created {
				writeDone <- fmt.Errorf("write %d unexpectedly inserted the key", i)
				return
			}
		}
		writeDone <- nil
	}()
	if err := awaitConcurrentPrimary(t, writeDone, "pressure fallback writes"); err != nil {
		t.Fatal(err)
	}
	final = canonicalConcurrentPrimaryValue(t, final)
	assertConcurrentPrimaryRaw(t, fixture.collection, key, final)
	if got := fixture.collection.Generation(); got != baseGeneration+writes {
		t.Fatalf("generation = %d, want %d", got, baseGeneration+writes)
	}
	if got := stagedCalls.Load(); got < writes {
		t.Fatalf("staged calls = %d, want at least %d including pressure retry", got, writes)
	}
	after := fixture.collection.Stats()
	if after.PrimaryOverlayCheckpointFolds <= baseStats.PrimaryOverlayCheckpointFolds {
		t.Fatalf(
			"primary overlay folds = %d, baseline %d",
			after.PrimaryOverlayCheckpointFolds, baseStats.PrimaryOverlayCheckpointFolds,
		)
	}
	if got := after.ConcurrentPrimaryReplaces - baseStats.ConcurrentPrimaryReplaces; got != primaryUnifiedOverlayRecords {
		t.Fatalf(
			"concurrent replacements = %d, want %d fast successes plus one fallback",
			got, primaryUnifiedOverlayRecords,
		)
	}
	if got := after.ConcurrentPrimaryFallbacks - baseStats.ConcurrentPrimaryFallbacks; got != 1 {
		t.Fatalf("coordinated concurrent fallbacks = %d, want 1", got)
	}
	if got := after.ConcurrentPrimaryReplaces - baseStats.ConcurrentPrimaryReplaces +
		after.ConcurrentPrimaryFallbacks - baseStats.ConcurrentPrimaryFallbacks; got != writes {
		t.Fatalf("accounted pressure writes = %d, want %d", got, writes)
	}

	flushDone := make(chan error, 1)
	go func() { flushDone <- fixture.collection.Flush() }()
	if err := awaitConcurrentPrimary(t, flushDone, "post-pressure Flush"); err != nil {
		t.Fatal(err)
	}
	if got := fixture.collection.DurableGeneration(); got != baseGeneration+writes {
		t.Fatalf("durable generation = %d, want %d", got, baseGeneration+writes)
	}
}
