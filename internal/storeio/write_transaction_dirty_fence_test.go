package storeio

import (
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

const dirtyFenceCacheSlots = 4

// durableGate parks the committer's durable callback while held. The worker
// has then passed the physical fence but not the acknowledgement boundary: the
// generation is durable, its frames still carry their write pins, and Wait has
// not returned. A reader that delays the table's publication gate holds
// the worker in exactly this place.
type durableGate struct {
	hold    atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	opened  sync.Once
}

func (g *durableGate) open() { g.opened.Do(func() { close(g.release) }) }

func (g *durableGate) durable(uint64) {
	if g.hold.Load() {
		g.once.Do(func() { close(g.entered) })
		<-g.release
	}
}

type dirtyFenceFixture struct {
	committer *Committer
	cache     *PageCache
	gate      *durableGate
	maxPages  int
	tx        WriteTransaction

	fileEnd       uint64
	nextLogicalID uint64
}

func newDirtyFenceFixture(t *testing.T, manual bool) *dirtyFenceFixture {
	t.Helper()
	return newDirtyFenceFixtureWithPages(t, manual, dirtyFenceCacheSlots+1)
}

func newDirtyFenceFixtureWithPages(t *testing.T, manual bool, maxPages int) *dirtyFenceFixture {
	t.Helper()
	pageSize := testSuperblockPageSize
	file, err := os.CreateTemp(t.TempDir(), "dirty-fence-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	fixture := &dirtyFenceFixture{
		maxPages:      maxPages,
		fileEnd:       testMutableStoreDataStart(pageSize),
		nextLogicalID: 2,
	}
	cache, err := NewPageCache(file, PageCacheOptions{
		Backend: BackendPortable, PageSize: int(pageSize),
		ResidentBytes: int64(dirtyFenceCacheSlots) * int64(pageSize),
		StoreID:       testStoreID, ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	// Cleanups run last-registered first: open the gate, close the committer,
	// then release the arena its frames live in.
	committer, err := NewCommitter(file, DeviceOptions{
		Backend: BackendPortable, BufferCount: 16,
		BufferSize: max(os.Getpagesize(), 2*int(pageSize)),
	}, CommitterOptions{
		FrameNativeStaging: true,
		QueueSlots:         8,
		MaxPagesPerBatch:   maxPages,
		GroupLimit:         1,
		ManualCheckpoint:   manual,
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.gate = &durableGate{
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	if err := committer.SetCallbacks(fixture.gate.durable, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = committer.Close() })
	t.Cleanup(fixture.gate.open)
	fixture.committer, fixture.cache = committer, cache
	return fixture
}

func (f *dirtyFenceFixture) begin(t *testing.T, generation uint64) {
	t.Helper()
	if err := f.tx.Reset(
		f.committer, f.cache, f.maxPages,
		WriteTransactionOptions{
			StoreID: testStoreID, Generation: generation,
			PageSize: testSuperblockPageSize,
			FileEnd:  f.fileEnd, NextLogicalID: f.nextLogicalID,
		},
	); err != nil {
		t.Fatalf("Reset generation %d: %v", generation, err)
	}
}

func (f *dirtyFenceFixture) seal(t *testing.T, page TransactionPage, generation uint64) {
	t.Helper()
	pageSize := testSuperblockPageSize
	payload, err := InitPage(page.Bytes(), PageHeader{
		StoreID: testStoreID, Generation: generation,
		LogicalID: page.Ref().LogicalID, PageSize: pageSize,
		PayloadLength: 1, Kind: PageIndexPosting,
	})
	if err != nil {
		t.Fatalf("InitPage generation %d: %v", generation, err)
	}
	payload[0] = byte(generation)
	if _, err := SealPage(page.Bytes()); err != nil {
		t.Fatalf("SealPage generation %d: %v", generation, err)
	}
	if err := page.Stage(); err != nil {
		t.Fatalf("Stage generation %d: %v", generation, err)
	}
}

func (f *dirtyFenceFixture) stage(t *testing.T, generation uint64, pages int) {
	t.Helper()
	for index := 0; index < pages; index++ {
		page, err := f.tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
		if err != nil {
			t.Fatalf("Allocate page %d of generation %d: %v", index, generation, err)
		}
		f.seal(t, page, generation)
	}
}

func (f *dirtyFenceFixture) publish(t *testing.T, generation uint64) {
	t.Helper()
	state := StateRoot{
		StoreID: testStoreID, Generation: generation,
		PageSize: testSuperblockPageSize, MaxPageSize: 64 << 10,
		NextLogicalID: f.tx.NextLogicalID(),
	}
	f.fileEnd, f.nextLogicalID = f.tx.FileEnd(), f.tx.NextLogicalID()
	if err := f.tx.PublishInline(state, InlineFreeDelta{}); err != nil {
		t.Fatalf("PublishInline generation %d: %v", generation, err)
	}
}

// A generation can become durable after the store marked the cache for the
// transaction that follows it. Its frames are then releasable but still counted
// dirty, and a reservation that finds the arena full of them must refresh the
// mark rather than refuse: nothing about the workload is too large.
func TestWriteTransactionReservationRefreshesStaleDurableMark(t *testing.T) {
	fixture := newDirtyFenceFixture(t, false)
	fixture.begin(t, 1)
	fixture.stage(t, 1, dirtyFenceCacheSlots)
	fixture.publish(t, 1)
	if err := fixture.committer.Wait(1); err != nil {
		t.Fatalf("Wait generation 1: %v", err)
	}
	// The store's only MarkDurable for generation 2 ran before generation 1
	// settled, so the cache still holds all of generation 1 dirty.
	if dirty := fixture.cache.DirtyReservedBytes(); dirty !=
		uint64(dirtyFenceCacheSlots)*uint64(testSuperblockPageSize) {
		t.Fatalf("dirty reserved bytes before generation 2 = %d, want a full arena", dirty)
	}

	fixture.begin(t, 2)
	fixture.stage(t, 2, 1)
	fixture.publish(t, 2)
	if err := fixture.committer.Wait(2); err != nil {
		t.Fatalf("Wait generation 2: %v", err)
	}
}

// The same reservation while the previous generation has passed the device
// but not the acknowledgement boundary must wait for that boundary, not
// refuse. Refreshing the durable mark is not enough here: the frames are
// durable and still write-pinned until the worker releases its batch. The gate
// keeps the worker inside the durable callback until the writer of generation 2
// is parked in the fence.
func TestWriteTransactionReservationWaitsForUnsettledCommit(t *testing.T) {
	fixture := newDirtyFenceFixture(t, false)
	fixture.gate.hold.Store(true)
	fixture.begin(t, 1)
	fixture.stage(t, 1, dirtyFenceCacheSlots)
	fixture.publish(t, 1)
	<-fixture.gate.entered
	if durable := fixture.committer.DurableGeneration(); durable != 1 {
		t.Fatalf("durable generation inside the durable callback = %d, want 1", durable)
	}

	fixture.begin(t, 2)
	type reservation struct {
		page TransactionPage
		err  error
	}
	reserved := make(chan reservation, 1)
	go func() {
		page, err := fixture.tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
		reserved <- reservation{page: page, err: err}
	}()
	for fixture.committer.waiters.Load() == 0 {
		select {
		case result := <-reserved:
			t.Fatalf("reservation returned %v before generation 1 settled", result.err)
		default:
			runtime.Gosched()
		}
	}
	fixture.gate.open()
	result := <-reserved
	if result.err != nil {
		t.Fatalf("reservation after generation 1 settled: %v", result.err)
	}
	fixture.seal(t, result.page, 2)
	fixture.publish(t, 2)
	if err := fixture.committer.Wait(2); err != nil {
		t.Fatalf("Wait generation 2: %v", err)
	}
}

// A transaction that stages more than the arena holds is the one refusal the
// fence cannot remove. It must arrive without waiting on anything and name the
// transaction's own pages as the holder.
func TestWriteTransactionReservationRefusesTransactionLargerThanCache(t *testing.T) {
	fixture := newDirtyFenceFixture(t, false)
	fixture.begin(t, 1)
	fixture.stage(t, 1, dirtyFenceCacheSlots)
	_, err := fixture.tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if !errors.Is(err, ErrPageCachePinned) {
		t.Fatalf("reservation past the arena = %v, want %v", err, ErrPageCachePinned)
	}
	const own = "generation 1's own transaction holds 16384 dirty"
	if !strings.Contains(err.Error(), own) ||
		!strings.Contains(err.Error(), "and 0 are free") {
		t.Fatalf("refusal %q does not name its holder %q", err, own)
	}
	if err := fixture.tx.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if dirty := fixture.cache.DirtyReservedBytes(); dirty != 0 {
		t.Fatalf("dirty reserved bytes after abort = %d, want 0", dirty)
	}
}

// A manual committer persists nothing until a checkpoint authorizes it, and
// that decision belongs to the table. The reservation must therefore
// refuse at once instead of parking the writer on an idle worker, and must
// pick up the durable mark by itself once the checkpoint has run.
func TestWriteTransactionReservationNeverWaitsOnManualCommitter(t *testing.T) {
	fixture := newDirtyFenceFixture(t, true)
	fixture.begin(t, 1)
	fixture.stage(t, 1, dirtyFenceCacheSlots)
	fixture.publish(t, 1)

	fixture.begin(t, 2)
	_, err := fixture.tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if !errors.Is(err, ErrPageCachePinned) {
		t.Fatalf("reservation behind an unauthorized checkpoint = %v, want %v", err, ErrPageCachePinned)
	}
	const awaiting = "frames awaiting a checkpoint hold 16384"
	if !strings.Contains(err.Error(), awaiting) {
		t.Fatalf("refusal %q does not name its holder %q", err, awaiting)
	}
	if err := fixture.committer.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	fixture.stage(t, 2, 1)
	fixture.publish(t, 2)
	if err := fixture.committer.Flush(); err != nil {
		t.Fatalf("Flush generation 2: %v", err)
	}
}

// Unauthorized manual generations share one descriptor. A WAL-backed table
// publishes several device-silent generations per update (structural splits,
// leaf removals, folds); if each held its own queue slot, the slot count would
// decide when the table checkpoints. Publish far more generations than the
// queue has slots, one carrying a data page and the rest page-less roots that
// only advance FileEnd, then checkpoint them as one cut.
func TestCommitterManualCheckpointMergesUnauthorizedGenerations(t *testing.T) {
	fixture := newDirtyFenceFixture(t, true)
	const generations = 40 // the fixture's queue has 8 slots
	fixture.begin(t, 1)
	fixture.stage(t, 1, 1)
	fixture.publish(t, 1)
	for generation := uint64(2); generation <= generations; generation++ {
		fixture.begin(t, generation)
		fixture.publish(t, generation)
	}
	stats := fixture.committer.Stats()
	if stats.MergedGenerations != generations-1 || stats.QueuedGenerations > 1 {
		t.Fatalf("merged %d generations with %d queued, want %d merged into one descriptor",
			stats.MergedGenerations, stats.QueuedGenerations, generations-1)
	}
	if err := fixture.committer.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	stats = fixture.committer.Stats()
	if stats.DurableGeneration != generations || stats.DeviceCommits != 1 {
		t.Fatalf("durable %d after %d device commits, want %d in one commit",
			stats.DurableGeneration, stats.DeviceCommits, generations)
	}
	// The generation-1 page was written once, with the newest root.
	if want := uint64(testSuperblockPageSize); stats.DeviceBytes < want {
		t.Fatalf("device bytes %d, want the merged data page (%d B) and a root", stats.DeviceBytes, want)
	}
	// The next cut starts a fresh descriptor and still checkpoints.
	fixture.begin(t, generations+1)
	fixture.stage(t, generations+1, 1)
	fixture.publish(t, generations+1)
	if err := fixture.committer.Flush(); err != nil {
		t.Fatalf("Flush generation %d: %v", generations+1, err)
	}
	if durable := fixture.committer.DurableGeneration(); durable != generations+1 {
		t.Fatalf("durable %d, want %d", durable, generations+1)
	}
}

// A merged descriptor never exceeds MaxPagesPerBatch live pages. A generation
// that would overflow it takes its own slot, and later generations merge into
// that newer descriptor. One flush still makes every generation durable.
func TestCommitterManualCheckpointMergeRespectsPageBound(t *testing.T) {
	fixture := newDirtyFenceFixtureWithPages(t, true, 2)
	const generations = 12
	for generation := uint64(1); generation <= generations; generation++ {
		fixture.begin(t, generation)
		if generation <= 3 {
			fixture.stage(t, generation, 1)
		}
		fixture.publish(t, generation)
	}
	stats := fixture.committer.Stats()
	// Generations 1-2 share a descriptor holding two live pages. Generation 3's
	// page would make three, so it opens a second descriptor that absorbs 4-12.
	if stats.QueuedGenerations != 2 || stats.MergedGenerations != generations-2 {
		t.Fatalf("queued %d, merged %d; want 2 queued and %d merged",
			stats.QueuedGenerations, stats.MergedGenerations, generations-2)
	}
	if err := fixture.committer.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if durable := fixture.committer.DurableGeneration(); durable != generations {
		t.Fatalf("durable %d, want %d", durable, generations)
	}
}
