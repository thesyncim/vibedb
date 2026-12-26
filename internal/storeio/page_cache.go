package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
)

const defaultPrefetchQueue = 64

const defaultReadConcurrency = 4

const pageCacheEvictionScanZones = 64

// pageCacheShards isolates hot-path pin announcements and hit accounting onto
// separate 128-byte cache lines so concurrent readers hitting the same page
// (e.g., a B-tree root) perform zero atomic RMWs and zero dirty writes on the
// shared pageCacheFrame.
const pageCacheShards = 64

type pageCachePinSlot struct {
	frame atomic.Uint32 // 0 = empty, frameIndex+1 = pinned
	hits  atomic.Uint64 // sole-writer per-token hit total (summed exactly in Stats)
	_     [112]byte
}

// pageCacheShardIDs holds immutable shard indices (0..pageCacheShards-1) so
// pageCacheShardPool recycles static pointers with zero heap allocations even
// immediately after runtime.GC(), and retains no reference to any PageCache.
// pageCacheNextShard is global to match pageCacheShardPool so newly opened
// caches never hand out shard indices already cached on active Ps.
var (
	pageCacheShardIDs  [pageCacheShards]uint8
	pageCacheShardPool sync.Pool
	pageCacheNextShard atomic.Uint32
)

func init() {
	for i := range pageCacheShardIDs {
		pageCacheShardIDs[i] = uint8(i)
	}
}

var (
	// ErrPageCacheClosed reports use after Close has started.
	ErrPageCacheClosed = errors.New("vibedb: Store page cache is closed")
	// ErrPageCachePinned reports that no clean, unpinned contiguous slot span
	// can admit the requested extent. Releasing leases or fencing dirty pages
	// can make a victim available without growing the cache. A write
	// transaction never returns it for dirty pages its committer can still
	// release: that reservation settles the durability fence first (see
	// WriteTransaction.reserveDirtyFrameBehindFence) and refuses only for what
	// is left, naming the holders.
	ErrPageCachePinned = errors.New("vibedb: no clean unpinned Store page-cache extent is available")
	// ErrPageCacheReference reports a malformed or physically unordered page
	// reference before any file I/O is attempted.
	ErrPageCacheReference = errors.New("vibedb: invalid Store page cache reference")
	// ErrPageLeaseClosed reports a read or release against a page lease that has
	// already been closed.
	ErrPageLeaseClosed = errors.New("vibedb: Store page lease already closed")
)

// PageCacheOptions fixes cache residency and every explicit prefetch bound.
// ResidentBytes is rounded down to Store allocation quanta. Native ring/control
// mappings and worker stacks are separate bounded runtime overhead. A logical
// extent reads exactly Length bytes and reserves exactly ceil(Length/PageSize)
// arena slots. StoreID binds every admitted page to one file.
type PageCacheOptions struct {
	// Validate optionally applies a kind-specific payload check before a page
	// becomes visible, so a reader that later reconstructs a zero-copy view over
	// the resident bytes does not have to repeat whole-node work on every hit.
	//
	// A supplied Validate must be complete for every page kind whose reader
	// reconstructs an unchecked view — today the ordered-primary descents,
	// whose cache hits call the Admitted* reconstructors (primary leaves,
	// tablet catalog nodes and roots, anchor maps). Those views index into the
	// payload with offsets read from the page itself, so a page admitted
	// without its structural check is not merely untrusted, it is a panic
	// waiting for the first malformed offset. Leaving Validate nil is safe and
	// simply keeps the descents on the fully validating openers.
	Validate func([]byte, PageRef) error
	// ValidateLoaded is the zero-rehash equivalent of Validate. When non-nil,
	// page admission invokes it with the PageHeader and capacity-clipped
	// payload already checksum-verified by OpenPage, avoiding redundant
	// full-page CRC32C hashes on cold cache misses. When nil, Validate is used.
	ValidateLoaded func(PageHeader, []byte, PageRef) error
	// PageSize is the Store allocation quantum and the exact size of metadata
	// pages. Document and overflow extents may be larger whole multiples.
	PageSize int
	// MaxPageSize is the largest contiguous extent admitted into the arena.
	// Zero selects PageSize. Value extents may use any whole number of PageSize
	// slots. A new directory block is allocated on first use of each
	// additional 256-slot region.
	MaxPageSize   int
	ResidentBytes int64
	StoreID       [16]byte
	PrefetchQueue int
	// ReadConcurrency is the fixed number of prefetch workers. Zero selects
	// four. Demand misses remain synchronous to their caller, while concurrent
	// misses and prefetches use positional reads safely in parallel.
	ReadConcurrency int
	// ReadQueueDepth bounds one native asynchronous submission. Zero selects
	// PrefetchQueue. It is independent from portable worker concurrency.
	ReadQueueDepth int
	// Backend selects the speculative-read engine. Auto tries one pure-Go
	// io_uring issuer on supported Linux kernels and falls back to portable
	// positional reads. Demand misses always retain a synchronous correctness
	// path.
	Backend Backend
}

func (o PageCacheOptions) normalized() (PageCacheOptions, int, error) {
	if o.PageSize == 0 {
		o.PageSize = defaultBufferSize
	}
	if o.StoreID == ([16]byte{}) || o.PageSize < 0 ||
		uint64(o.PageSize) > uint64(^uint32(0)) || !validPhysicalPageSize(uint32(o.PageSize)) {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: Store id or page size", ErrPageCacheReference)
	}
	if o.MaxPageSize == 0 {
		o.MaxPageSize = o.PageSize
	}
	if o.MaxPageSize < o.PageSize || uint64(o.MaxPageSize) > uint64(^uint32(0)) ||
		!validPhysicalPageSize(uint32(o.MaxPageSize)) || o.MaxPageSize%o.PageSize != 0 {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: maximum page size", ErrPageCacheReference)
	}
	if o.ResidentBytes < int64(o.MaxPageSize) {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: resident budget %d is smaller than one %d-byte page",
			ErrPageCacheReference, o.ResidentBytes, o.MaxPageSize)
	}
	slots64 := o.ResidentBytes / int64(o.PageSize)
	maxInt := int64(^uint(0) >> 1)
	if slots64 <= 0 || slots64 > maxInt/int64(o.PageSize) || slots64 > maxInt/2 ||
		slots64 >= int64(cacheTableTombstone-1) {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: resident budget overflows address space", ErrPageCacheReference)
	}
	if o.PrefetchQueue == 0 {
		o.PrefetchQueue = defaultPrefetchQueue
	}
	if o.PrefetchQueue < 1 || o.PrefetchQueue > maxDeviceQueueDepth {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: prefetch queue %d", ErrPageCacheReference, o.PrefetchQueue)
	}
	if o.ReadConcurrency == 0 {
		o.ReadConcurrency = defaultReadConcurrency
	}
	if o.ReadConcurrency < 1 || o.ReadConcurrency > maxDeviceQueueDepth {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: read concurrency %d", ErrPageCacheReference, o.ReadConcurrency)
	}
	if o.ReadQueueDepth == 0 {
		o.ReadQueueDepth = o.PrefetchQueue
	}
	if o.ReadQueueDepth < 1 || o.ReadQueueDepth > maxDeviceQueueDepth {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: read queue depth %d", ErrPageCacheReference, o.ReadQueueDepth)
	}
	if o.Backend > BackendIOUring {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: read backend %d", ErrPageCacheReference, o.Backend)
	}
	o.ResidentBytes = slots64 * int64(o.PageSize)
	return o, int(slots64), nil
}

type pageCacheKey struct {
	offset     uint64
	logicalID  uint64
	generation uint64
	length     uint32
	kind       PageKind
}

const (
	pageCacheEmpty = iota
	pageCacheLoading
	pageCacheReady
	pageCacheTail
	// pageCacheExclusive gates validators during in-place writes or retirement.
	// It is never published without the frame lock; its distinct value makes
	// every state-machine check fail closed if that locking discipline changes.
	pageCacheExclusive

	cacheTableEmpty     = uint32(0)
	cacheTableTombstone = ^uint32(0)
)

const (
	pageCacheFramePrefetched = 1 << iota
	pageCacheFrameDoomed
	pageCacheFrameWritePinned
	pageCacheFrameNeedsReseal
	pageCacheFrameBufferedOwned
	pageCacheFrameCompactKeyChecked
	pageCacheFrameInMain
	pageCacheFrameS3FreqShift = 7
	pageCacheFrameS3FreqMask  = uint32(3) << pageCacheFrameS3FreqShift
)

type pageCacheS3Ring struct {
	buf   []uint64 // packed (uint32(epoch)<<32) | uint32(frameIndex)
	head  uint32
	tail  uint32
	count uint32
}

type pageCacheS3State struct {
	small       pageCacheS3Ring
	main        pageCacheS3Ring
	ghostKeys   []uint64
	ghostLive   []uint8
	ghostTable  []uint32
	ghostMask   uint64
	ghostHead   int
	ghostCount  int
	ghostTombs  int
	ghostCap    int
	promotions  uint64
	ghostHits   uint64
	smallEvicts uint64
	mainEvicts  uint64
}

type pageCacheFrame struct {
	// The pin fast path (tryPinFrameReady) runs without frame.lock, so every
	// field it touches is atomic: pins and epoch form the Add-first seqlock
	// pair, state gates readiness, and referenced/flags carry saturating hit
	// state. Once referenced is true and S3-FIFO freq is saturated, the first
	// 56 bytes are strictly read-only across concurrent readers.
	//
	// Write-hot and mutation fields follow in the trailing 32 bytes, staying
	// within the 88-byte frame budget enforced by TestPageCacheFrameControlIsPointerFree.
	epoch                                     atomic.Uint64
	state                                     atomic.Uint32
	payloadLength                             uint32
	offset, logicalID, generation, lengthKind atomic.Uint64
	flags                                     atomic.Uint32
	referenced                                atomic.Bool

	pins  atomic.Uint32
	hits  atomic.Uint32
	dirty uint64
	// One-based position in dirtyFrames, or zero when clean. Owned by c.mu.
	dirtyPosition uint32
	lock          sync.Mutex
	// reservationSpan is the exact number of owned allocation-quantum slots.
	// key.length remains the exact logical extent length exposed to readers and
	// used for I/O/accounting. MaxPageSize bounds it far below 255.
	reservationSpan uint8
}

// pageCacheRingLoad is one pointer-free in-flight read descriptor owned by the
// single io_uring worker. frame identifies stable mmap storage; no Go pointer
// is retained by a kernel request.
type pageCacheRingLoad struct {
	ref   PageRef
	key   pageCacheKey
	frame int
	done  bool
}

// PageCacheStats is a point-in-time accounting snapshot. ResidentBytes counts
// exact logical extent bytes and ReservedBytes counts their allocation-quantum
// reservations, both including reads in progress. QueueDepth is sampled from
// the bounded prefetch queue.
type PageCacheStats struct {
	CapacityBytes uint64
	ResidentBytes uint64
	ReservedBytes uint64
	FrameSize     uint32
	// Frames counts allocation-quantum slots; ReadyFrames and LoadingFrames
	// count logical whole extents.
	Frames          uint32
	ReadyFrames     uint32
	LoadingFrames   uint32
	FailedFrames    uint32
	PinnedFrames    uint32
	Pins            uint64
	Hits            uint64
	Misses          uint64
	Coalesced       uint64
	ReadErrors      uint64
	Prefetches      uint64
	PinnedPages     uint64
	DirtyBytes      uint64
	PageReads       uint64
	ReadBytes       uint64
	CacheHits       uint64
	PrefetchHits    uint64
	Evictions       uint64
	PrefetchQueued  uint64
	PrefetchDropped uint64
	// CrossClassTakes counts allocator skew fallbacks that place a reservation
	// in a zone assigned to the other size class.
	CrossClassTakes uint64
	// QueueDepth samples references waiting for a read engine.
	QueueDepth uint64
	// ReadQueueDepth is the configured native submission bound.
	ReadQueueDepth uint32
	ReadBackend    Backend
	// AsyncReadBatches and LargestReadBatch count successful io_uring
	// submissions. Portable worker reads do not increment them.
	AsyncReadBatches uint64
	LargestReadBatch uint32
}

// PageCache owns a fixed off-heap slot arena on common Unix platforms and a
// portable pointer-free byte arena elsewhere. Its control slice contains no
// Go pointers: page and payload views are reconstructed only in a lease.
// It performs explicit positional reads, validates every common page before
// publication, and applies CLOCK replacement to whole extents. It never relies
// on demand-paged mmap for admission or eviction decisions.
type PageCache struct {
	file    *os.File
	options PageCacheOptions
	// dataStart is fixed once at construction so the Acquire hot path rejects
	// allocator-excluded roots and journals with one comparison.
	dataStart     uint64
	pageSizeMask  uint64
	pageSizeShift uint8
	zoneShift     uint8
	arena         []byte
	firstFrames   []pageCacheFrame // first block, stored inline in the directory
	frameCount    int
	frameBlocks   []atomic.Pointer[pageCacheFrameBlock]
	// stripeBlocks holds the parsed leaf headers of the frames, one block for
	// each frame block. Frames keep no pointers, so the collector skips them.
	stripeBlocks []atomic.Pointer[pageCacheStripeBlock]
	// spareStripes holds parsed headers of frames that were reset. A leaf that
	// every commit rewrites gets one of these instead of a new one.
	spareStripeLock sync.Mutex
	spareStripes    []*compactStripeHeaderCacheEntry
	// Exclusive upper bound of all slots ever assigned under mu. Stats,
	// hash rebuild and close must not touch the unused metadata suffix.
	frameHigh     int
	table         []atomic.Uint32
	tableView     atomic.Pointer[pageCacheTable]
	fullTableSize int
	tableLive     int
	blocks        pageCacheBlocks
	tombs         int
	hand          int
	s3            pageCacheS3State
	// evictionScratch holds the head-frame indexes in one exact-span victim
	// window. It is fixed at construction so reservation-driven replacement
	// remains allocation-free.
	evictionScratch []uint32
	// dirtyBytes is the exact logical byte sum reported in Stats. The writer's
	// capacity check uses dirtyReservedBytes to account in arena quanta through
	// each extent's durability fence.
	dirtyBytes         uint64
	dirtyReservedBytes uint64
	// dirtyZoneSlots counts, for each max-page-sized zone, the allocation
	// quanta held by dirty extents, and dirtyFreeZones counts the whole zones
	// (the first fullZones) at zero. An extent never crosses a zone, so each
	// one charges exactly one counter. chargeDirtyLocked and
	// dischargeDirtyLocked move these together with dirtyReservedBytes, so the
	// byte answer (DirtyCapacityAvailable) and the placement answer
	// (DirtyPlacement) always describe the same dirty set.
	dirtyZoneSlots []uint16
	dirtyFreeZones int
	fullZones      int
	// dirtyOpenZones has one bit per zone a single-quantum dirty extent can
	// join without taking a zone free of dirty frames (see
	// reserveOpenSlotLocked).
	dirtyOpenZones []uint64
	// unfencedExtents counts dirty extents at UnfencedDirtyGeneration, and
	// unfencedValuePages the single-quantum PageOverflow ones among them.
	unfencedExtents    int
	unfencedValuePages int
	// dirtyFrames contains only frames that transitioned from clean to dirty.
	// It lets durability and abort fences visit outstanding writes rather than
	// scan the complete resident arena on every small mutation.
	dirtyFrames []uint32
	// reservedSlots tracks occupied allocation-quantum slots under c.mu.
	// maxActiveSlots bounds active residency when SharePageCache shrinks this
	// cache's grant below its fixed mmap arena capacity; budgetGrower, when set,
	// re-acquires share quota without holding c.mu before growing past it.
	reservedSlots  int
	maxActiveSlots int
	budgetGrower   func(minBytes, maxBytes int64, force bool) int64

	mu                sync.Mutex
	cond              sync.Cond
	closing           atomic.Bool
	closed            bool
	activeLoads       int
	prefetchCloseOnce sync.Once
	prefetch          chan PageRef
	workers           sync.WaitGroup
	readBackend       atomic.Uint32

	pageReads        uint64
	readBytes        uint64
	cacheHitsBase    atomic.Uint64
	cacheMisses      uint64
	coalesced        uint64
	readErrors       uint64
	prefetchHits     atomic.Uint64
	evictions        uint64
	prefetchQueued   uint64
	prefetchDropped  uint64
	asyncReadBatches uint64
	largestReadBatch uint32

	_        [128]byte
	pinSlots [pageCacheShards]pageCachePinSlot
}

func (c *PageCache) acquirePinSlot(index int) uint8 {
	var slotIdx uint8
	if p := pageCacheShardPool.Get(); p != nil {
		slotIdx = *p.(*uint8)
	} else {
		slotIdx = uint8(pageCacheNextShard.Add(1) & (pageCacheShards - 1))
	}
	target := uint32(index + 1)
	if c.pinSlots[slotIdx].frame.CompareAndSwap(0, target) {
		return slotIdx + 1
	}
	// Probe a few alternate slots before falling back to frame.pins so a
	// transient shard collision never bounces the shared frame cache line.
	for step := uint8(1); step <= 4; step++ {
		alt := (slotIdx + step*17) & (pageCacheShards - 1)
		if c.pinSlots[alt].frame.Load() == 0 &&
			c.pinSlots[alt].frame.CompareAndSwap(0, target) {
			return alt + 1
		}
	}
	pageCacheShardPool.Put(&pageCacheShardIDs[slotIdx])
	return 0
}

func (c *PageCache) slotPinCount(index int) uint32 {
	target := uint32(index + 1)
	var n uint32
	for i := range c.pinSlots {
		if c.pinSlots[i].frame.Load() == target {
			n++
		}
	}
	return n
}

func (c *PageCache) hasSlotPin(index int) bool {
	target := uint32(index + 1)
	for i := range c.pinSlots {
		if c.pinSlots[i].frame.Load() == target {
			return true
		}
	}
	return false
}

func (c *PageCache) framePinCount(index int, frame *pageCacheFrame) uint32 {
	return frame.pins.Load() + c.slotPinCount(index)
}

func (c *PageCache) framePinned(index int, frame *pageCacheFrame) bool {
	return frame.pins.Load() != 0 || c.hasSlotPin(index)
}

// NewPageCache creates a bounded read cache over file. The file remains
// caller-owned and must outlive the cache. Construction allocates the complete
// slot arena, then starts either one bounded native issuer or the fixed
// portable prefetch worker set.
func NewPageCache(file *os.File, options PageCacheOptions) (*PageCache, error) {
	if file == nil {
		return nil, fmt.Errorf("%w: nil file", ErrPageCacheReference)
	}
	normalized, slotCount, err := options.normalized()
	if err != nil {
		return nil, err
	}
	layout, err := MutableStoreLayout(uint32(normalized.PageSize))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid mutable Store layout", ErrPageCacheReference)
	}
	arena, err := allocateArena(slotCount * normalized.PageSize)
	if err != nil {
		return nil, fmt.Errorf("vibedb: allocate Store page cache: %w", err)
	}
	zoneSlots := normalized.MaxPageSize / normalized.PageSize
	fullZones := slotCount / zoneSlots
	c := &PageCache{
		file:           file,
		options:        normalized,
		dataStart:      layout.DataStart,
		pageSizeMask:   uint64(normalized.PageSize - 1),
		pageSizeShift:  uint8(bits.TrailingZeros32(uint32(normalized.PageSize))),
		zoneShift:      uint8(bits.TrailingZeros32(uint32(zoneSlots))),
		arena:          arena,
		dirtyFreeZones: fullZones,
		fullZones:      fullZones,
		maxActiveSlots: slotCount,
	}
	c.initDirectory(slotCount, zoneSlots)
	c.resetOpenZonesLocked()
	c.cond.L = &c.mu
	if err := c.initReadBackend(); err != nil {
		_ = releaseArena(arena)
		return nil, err
	}
	return c, nil
}

// Ring setup can fail and must finish during open. Portable point readers
// and writers need neither a queue nor workers until the first prefetch.
func (c *PageCache) initReadBackend() error {
	if c.options.Backend != BackendPortable {
		initialized := make(chan error)
		c.workers.Add(1)
		go c.runRingPrefetch(initialized)
		if err := <-initialized; err == nil {
			return nil
		} else if c.options.Backend == BackendIOUring {
			c.workers.Wait()
			return err
		}
		c.workers.Wait()
	}
	c.readBackend.Store(uint32(BackendPortable))
	return nil
}

// PageLease pins one validated frame. The value is single-owner and must not
// be copied after first use. Payload and Header remain valid until Release.
type PageLease struct {
	cache         *PageCache
	frame         int
	key           pageCacheKey
	payloadLength uint32
	page          []byte
	// epoch records the frame identity generation this lease validated.
	// Release refuses to complete against a recycled frame, which keeps a
	// double release from corrupting a new incarnation's pin count.
	epoch uint64
	// pinSlot is non-zero when this lease holds a sharded pinSlots entry
	// (stored as slot+1) instead of incrementing frame.pins.
	pinSlot uint8
}

// Header returns the immutable identity of the leased page.
func (l *PageLease) Header() PageHeader {
	if l == nil || l.cache == nil {
		return PageHeader{}
	}
	return PageHeader{
		StoreID: l.cache.options.StoreID, Generation: l.key.generation, LogicalID: l.key.logicalID,
		PageSize: l.key.length, PayloadLength: l.payloadLength, Kind: l.key.kind,
	}
}

// Payload returns a capacity-clipped view of the validated page payload. The
// view becomes invalid after Release.
func (l *PageLease) Payload() []byte {
	if l == nil || l.page == nil {
		return nil
	}
	end := PageHeaderSize + int(l.payloadLength)
	return l.page[PageHeaderSize:end:end]
}

// Page returns the complete capacity-clipped common page for typed page
// decoders. It becomes invalid after Release.
func (l *PageLease) Page() []byte {
	if l == nil {
		return nil
	}
	return l.page
}

// Release unpins the frame. It is idempotent for one PageLease value.
func (l *PageLease) Release() {
	if l == nil || l.cache == nil {
		return
	}
	cache := l.cache
	pinSlot := l.pinSlot
	l.pinSlot = 0
	cache.releaseWithSlot(l.frame, l.key, l.epoch, pinSlot)
	l.cache = nil
	l.page = nil
	l.payloadLength = 0
}

// Close releases one StorePageReader lease and diagnoses a repeated close.
// The durable Store uses the idempotent Release form for defer-friendly cleanup.
func (l *PageLease) Close() error {
	if l == nil || l.cache == nil {
		return ErrPageLeaseClosed
	}
	l.Release()
	return nil
}

// Acquire returns a lease over ref. Concurrent misses for the same ref share
// one physical read. A miss returns ErrPageCachePinned when the fixed budget
// contains no clean, unpinned contiguous span; it never grows the resident set.
func (c *PageCache) Acquire(ref PageRef) (PageLease, error) {
	return c.load(ref, true, false)
}

// ReadInto copies one validated page payload into dst using the cache's
// sharded zero-contention pin path with zero heap allocations.
func (c *PageCache) ReadInto(ref PageRef, dst []byte) (PageHeader, int, error) {
	lease, err := c.Acquire(ref)
	if err != nil {
		return PageHeader{}, 0, err
	}
	payload := lease.Payload()
	if len(payload) > len(dst) {
		lease.Release()
		return PageHeader{}, 0, ErrPageCacheReference
	}
	n := copy(dst, payload)
	hdr := lease.Header()
	lease.Release()
	return hdr, n, nil
}

// acquireFrameHinted is the narrow resident-router entry point. The hint never
// grants access by itself: tryPinFrameReady announces a pin and validates
// the epoch, ready state and complete key. A miss follows ordinary
// Acquire semantics and publishes the resulting stable frame for later reads.
func (c *PageCache) acquireFrameHinted(
	ref PageRef,
	hint *pageCacheFrameHint,
) (PageLease, error) {
	if hint == nil {
		return c.Acquire(ref)
	}
	key, err := c.validateRef(ref)
	if err != nil {
		return PageLease{}, err
	}
	stamp := pageCacheKeyStamp(key)
	packed := hint.packed.Load()
	if uint32(packed>>32) == stamp {
		var lease PageLease
		if c.tryPinFrameReady(int(uint32(packed))-1, key, &lease) {
			return lease, nil
		}
	}
	lease, err := c.Acquire(ref)
	if err != nil {
		return PageLease{}, err
	}
	hint.packed.Store(
		uint64(stamp)<<32 | uint64(uint32(lease.frame)+1),
	)
	return lease, nil
}

// ReservationBytes returns the cache-arena bytes a whole logical extent owns.
// It returns zero when length is not a non-zero, allocation-quantum-aligned
// extent within MaxPageSize. The calculation takes no lock and performs no
// allocation, so read-ahead planners can budget a prospective batch before
// submitting any reads.
func (c *PageCache) ReservationBytes(length uint32) uint64 {
	if c == nil {
		return 0
	}
	quantum := uint64(c.options.PageSize)
	logical := uint64(length)
	if logical < quantum || logical > uint64(c.options.MaxPageSize) ||
		logical%quantum != 0 {
		return 0
	}
	return uint64(pageCacheReservedSpan(int(logical/quantum))) * quantum
}

// Invalidate removes one clean, unpinned admitted reference. Loading, dirty,
// or leased frames remain in place.
func (c *PageCache) Invalidate(ref PageRef) bool {
	if c == nil {
		return false
	}
	key, err := c.validateRef(ref)
	if err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	index, ok := c.lookupLocked(cacheKeyHash(key), key)
	if !ok {
		return false
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	// Drain transients so a busy report implies a genuine holder (which the
	// caller can retry against), not an aborting announcement.
	c.drainFramePins(index, frame)
	if frame.state.Load() == uint32(pageCacheLoading) || frame.dirty != 0 ||
		c.framePinned(index, frame) || frame.flags.Load()&pageCacheFrameWritePinned != 0 {
		return false
	}
	// A transient fast pin can still be validating (it aborts lock-free);
	// reset reports it and false stays on the historical busy path.
	return c.resetExtentLocked(index)
}

// reserveDirtyFrame reserves the cache extent before encoding and returns its
// exact capacity-clipped bytes. The frame is published in loading state, so it
// cannot be evicted or observed by a reader before sealDirtyFrame validates
// the encoder's seal and switches it to ready.
func (c *PageCache) reserveDirtyFrame(
	ref PageRef, dirtyGeneration uint64,
) (int, []byte, error) {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 ||
		dirtyGeneration < ref.Generation {
		return 0, nil, fmt.Errorf(
			"%w: dirty page reference or generation",
			ErrPageCacheReference,
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, nil, ErrPageCacheClosed
	}
	hash := cacheKeyHash(key)
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	triedForceGrow := false
	var index int
	for {
		if c.closing.Load() || c.closed {
			return 0, nil, ErrPageCacheClosed
		}
		if _, ok := c.lookupLocked(hash, key); ok {
			return 0, nil, fmt.Errorf(
				"%w: duplicate dirty page reservation",
				ErrPageCacheReference,
			)
		}
		if !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		var ok bool
		if reservedSpan == 1 {
			index, ok = c.reserveOpenSlotLocked()
		}
		if !ok {
			index, ok = c.reserveLocked(reservedSpan)
		}
		if ok {
			break
		}
		if !triedForceGrow && c.tryGrowActiveBudgetLocked(reservedSpan, true) {
			triedForceGrow = true
			continue
		}
		if c.activeLoads == 0 {
			return 0, nil, ErrPageCachePinned
		}
		c.cond.Wait()
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.dirty = dirtyGeneration
	frame.flags.Or(pageCacheFrameWritePinned)
	c.dirtyBytes += uint64(frame.length())
	c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
	c.recordDirtyFrameLocked(index)
	page := c.extentBytes(index, ref.Length)
	frame.lock.Unlock()
	return index, page, nil
}

// dirtyReservationRefusal names what occupies the arena when a writer's
// reservation finds no span after its durability fence settled. Every dirty
// frame of an older published generation has been released by then, so the
// remaining holders are the ones no commit can move: the transaction's own
// staged pages, frames that stay dirty until a checkpoint, and leases. Free
// bytes are reported beside them because an extent is placed inside a single
// MaxPageSize zone: scattered free quanta do not add up to a span.
func (c *PageCache) dirtyReservationRefusal(length uint32, generation uint64) error {
	quantum := uint64(c.options.PageSize)
	var own, awaiting, buffered, leased, free uint64
	c.mu.Lock()
	free = uint64(c.frameCount-c.frameHigh) * quantum
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			free += quantum
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			free += quantum
		case pageCacheLoading, pageCacheReady, pageCacheExclusive:
			reserved := uint64(frame.reservationSpan) * quantum
			switch {
			case frame.dirty == generation:
				own += reserved
			case frame.dirty != 0:
				awaiting += reserved
				if frame.dirty == UnfencedDirtyGeneration {
					buffered += reserved
				}
			case c.framePinned(index, frame) ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0:
				leased += reserved
			}
		}
	}
	capacity := uint64(c.frameCount) * quantum
	freeZones, zones := c.dirtyFreeZones, c.fullZones
	c.mu.Unlock()
	return fmt.Errorf(
		"%w: a %d-byte extent needs one contiguous run inside a %d-byte zone, "+
			"and %d of %d zones are free of dirty frames; of %d cache bytes, "+
			"generation %d's own transaction holds %d dirty, frames awaiting a "+
			"checkpoint hold %d (%d of them buffered writes no checkpoint has "+
			"copied yet), leases hold %d, and %d are free",
		ErrPageCachePinned, length, c.options.MaxPageSize, freeZones, zones,
		capacity, generation, own, awaiting, buffered, leased, free,
	)
}

// sealDirtyFrame completes a writer-owned reservation without copying. The
// caller has already authenticated the exact frame slice and checked the seal
// marker; identity remains enforced here before readers can observe the page.
func (c *PageCache) sealDirtyFrame(
	index int,
	ref PageRef,
	dirtyGeneration uint64,
	header PageHeader,
	page []byte,
) error {
	key, err := c.validateRef(ref)
	if err != nil || index < 0 || index >= c.frameCount ||
		len(page) != int(ref.Length) || cap(page) != int(ref.Length) ||
		header.StoreID != c.options.StoreID ||
		header.PageSize != ref.Length ||
		header.LogicalID != ref.LogicalID ||
		header.Generation != ref.Generation || header.Kind != ref.Kind {
		return fmt.Errorf(
			"%w: dirty page identity does not match reservation",
			ErrPageCacheReference,
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrPageCacheClosed
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	exact := c.extentBytes(index, ref.Length)
	if frame.state.Load() != uint32(pageCacheLoading) ||
		frame.loadKey() != key || frame.dirty != dirtyGeneration ||
		&page[0] != &exact[0] {
		return fmt.Errorf(
			"%w: dirty page reservation changed",
			ErrPageCacheReference,
		)
	}
	frame.payloadLength = header.PayloadLength
	frame.state.Store(pageCacheReady)
	frame.referenced.Store(true)
	c.cond.Broadcast()
	return nil
}

// releaseFrameWrite drops one committer descriptor's physical-write ownership.
// Reader visibility remains governed by MarkUnreachable/MarkDurable, which run
// at their snapshot-gated lifecycle points.
func (c *PageCache) releaseFrameWrite(write Write, generation uint64) {
	if c == nil || !write.frameNative() ||
		int(write.frameIndex) >= c.frameCount {
		return
	}
	c.mu.Lock()
	index := int(write.frameIndex)
	frame := c.frameAt(index)
	frame.lock.Lock()
	available := false
	if frame.state.Load() == uint32(pageCacheReady) &&
		frame.flags.Load()&pageCacheFrameWritePinned != 0 &&
		frame.offset.Load() == uint64(write.Offset) &&
		frame.length() == write.Length && frame.kind() == write.kind &&
		frame.generation.Load() == generation {
		frame.flags.And(^uint32(pageCacheFrameWritePinned))
		available = true
		// Drain transients first: skipping the reset on an aborting
		// announcement strands the doomed frame with no retry source.
		c.drainFramePins(index, frame)
		if !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0 {
			c.resetExtentLocked(index)
		}
	}
	frame.lock.Unlock()
	if available {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

// AdmitDirty copies one newly encoded immutable page into the bounded cache
// before its asynchronous commit becomes durable. dirtyGeneration is the
// publication whose final root will make ref reachable. Dirty frames are not
// eviction candidates until MarkDurable advances past that generation, so a
// following mutation never has to read an as-yet-unwritten page from disk.
func (c *PageCache) AdmitDirty(ref PageRef, src []byte, dirtyGeneration uint64) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 || dirtyGeneration < ref.Generation || len(src) < int(ref.Length) {
		return fmt.Errorf("%w: dirty page reference, generation, or bytes", ErrPageCacheReference)
	}
	src = src[:int(ref.Length)]
	header, _, err := OpenPage(src)
	if err != nil {
		return err
	}
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, false,
	)
}

// AdmitBufferedDirty admits one memory-only buffered-visible frame. It has no
// committer descriptor, but remains writer-owned for the canonical in-place
// lane until the table rebases or discards its router handle.
func (c *PageCache) AdmitBufferedDirty(
	ref PageRef, src []byte, dirtyGeneration uint64,
) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 ||
		dirtyGeneration < ref.Generation ||
		len(src) < int(ref.Length) {
		return fmt.Errorf(
			"%w: buffered dirty page reference, generation, or bytes",
			ErrPageCacheReference,
		)
	}
	src = src[:int(ref.Length)]
	header, _, err := OpenPage(src)
	if err != nil {
		return err
	}
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, true,
	)
}

// admitDirtyTrusted is the narrow writer-owned admission lane. The transaction
// authenticates src as its exact reserved, sealed buffer before calling; device
// reads and generic callers continue through AdmitDirty and full CRC
// verification. Reference and decoded-header consistency remain checked here.
func (c *PageCache) admitDirtyTrusted(
	ref PageRef, src []byte, dirtyGeneration uint64, header PageHeader,
) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 || dirtyGeneration < ref.Generation ||
		len(src) < int(ref.Length) {
		return fmt.Errorf(
			"%w: dirty page reference, generation, or bytes",
			ErrPageCacheReference,
		)
	}
	src = src[:int(ref.Length)]
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, false,
	)
}

func (c *PageCache) admitDirtyValidated(
	key pageCacheKey,
	ref PageRef,
	src []byte,
	dirtyGeneration uint64,
	header PageHeader,
	bufferedOwned bool,
) error {
	if header.StoreID != c.options.StoreID || header.PageSize != ref.Length ||
		header.LogicalID != ref.LogicalID || header.Generation != ref.Generation ||
		header.Kind != ref.Kind {
		return fmt.Errorf("%w: dirty page identity does not match reference", ErrPageCacheReference)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrPageCacheClosed
	}
	hash := cacheKeyHash(key)
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	triedForceGrow := false
	var index int
	for {
		if c.closing.Load() || c.closed {
			return ErrPageCacheClosed
		}
		if existing, ok := c.lookupLocked(hash, key); ok {
			frame := c.frameAt(existing)
			frame.lock.Lock()
			defer frame.lock.Unlock()
			if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != dirtyGeneration ||
				!bytes.Equal(c.extentBytes(existing, ref.Length), src) {
				return fmt.Errorf("%w: conflicting dirty page", ErrPageCacheReference)
			}
			if bufferedOwned {
				frame.flags.Or(pageCacheFrameBufferedOwned)
			}
			return nil
		}
		if !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		var ok bool
		if reservedSpan == 1 {
			index, ok = c.reserveOpenSlotLocked()
		}
		if !ok {
			index, ok = c.reserveLocked(reservedSpan)
		}
		if ok {
			break
		}
		if !triedForceGrow && c.tryGrowActiveBudgetLocked(reservedSpan, true) {
			triedForceGrow = true
			continue
		}
		if c.activeLoads == 0 {
			return ErrPageCachePinned
		}
		c.cond.Wait()
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	page := c.extentBytes(index, ref.Length)
	copy(page, src)
	frame.payloadLength = header.PayloadLength
	c.dirtyBytes += uint64(frame.length())
	c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
	frame.dirty = dirtyGeneration
	if bufferedOwned {
		frame.flags.Or(pageCacheFrameBufferedOwned)
	}
	c.recordDirtyFrameLocked(index)
	frame.state.Store(pageCacheReady)
	frame.referenced.Store(true)
	return nil
}

// MarkDurable makes admitted pages through generation ordinary eviction
// candidates. It performs no file I/O.
func (c *PageCache) MarkDurable(generation uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	// Removing a slot moves the last entry into its place. Walk backwards
	// so the moved entry has already been checked against this fence.
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		frame := c.frameAt(index)
		if frame.dirty > generation {
			continue
		}
		frame.lock.Lock()
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
		frame.dirty = 0
		frame.lock.Unlock()
	}
	c.mu.Unlock()
}

// MarkUnreachable releases exact page versions that a successfully published
// copy-on-write root made unreachable while snapshot acquisition was excluded.
// It is deliberately reference-based rather than generation-based: unchanged
// pages from older generations may remain reachable from the new root.
//
// A pinned frame keeps its bytes until the current internal user releases it,
// but stops consuming dirty capacity immediately and is doomed for removal on
// its last unpin. An unpinned ready frame is removed at once. The caller must
// prove that no current or future snapshot can acquire any ref.
func (c *PageCache) MarkUnreachable(refs []PageRef) {
	if c == nil || len(refs) == 0 {
		return
	}
	c.mu.Lock()
	released := false
	for _, ref := range refs {
		key, err := c.validateRef(ref)
		if err != nil {
			continue
		}
		index, ok := c.lookupLocked(cacheKeyHash(key), key)
		if !ok {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) {
			frame.lock.Unlock()
			continue
		}
		if frame.flags.Load()&pageCacheFrameWritePinned != 0 {
			frame.flags.Or(pageCacheFrameDoomed)
			frame.flags.And(^(uint32(pageCacheFrameInMain) | pageCacheFrameS3FreqMask))
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		// Same transient discipline as releaseDoomed: dooming on an
		// un-drained count strands the frame when the transient aborts.
		c.drainFramePinsToLimit(index, frame, 0, markUnreachableDrainSpins)
		if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
			released = true
		} else {
			if frame.dirty != 0 {
				c.dirtyBytes -= uint64(frame.length())
				c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
				c.removeDirtyFrameLocked(index)
				frame.dirty = 0
			}
			frame.flags.Or(pageCacheFrameDoomed)
			frame.flags.And(^(uint32(pageCacheFrameInMain) | pageCacheFrameS3FreqMask))
			frame.referenced.Store(false)
			// Takeover: a lock-free last unpin can slip between the check
			// above and this doom-set, leaving no outstanding pins and no
			// retry source. If pins settled to zero, reset here instead of
			// stranding the frame for a release that already returned.
			// A racing repin just fails the recheck inside and retries on
			// its own release, exactly like the historical busy path.
			if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
				released = true
			}
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

// DiscardDirty removes unreachable pages from an aborted publication. Callers
// must release any internal planning lease first.
func (c *PageCache) DiscardDirty(generation uint64) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	released := false
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		// Absorb transient lock-free validations before reporting pinned:
		// they always abort and balance within nanoseconds.
		c.drainFramePins(index, frame)
		pinned := c.framePinned(index, frame)
		frame.lock.Unlock()
		if pinned {
			return ErrPageCachePinned
		}
	}
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		// If a reader raced the preflight, leave this entry in the dirty
		// set so a subsequent discard can retry it.
		if c.resetExtentLocked(index) {
			released = true
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
	return nil
}

// The dirty set holds each current head slot exactly once. Generation is
// authoritative on the frame. All dirty transitions hold c.mu, including
// retirement before a slot can be reused by an unrelated extent.
func (c *PageCache) recordDirtyFrameLocked(index int) {
	c.dirtyFrames = append(c.dirtyFrames, uint32(index))
	c.frameAt(index).dirtyPosition = uint32(len(c.dirtyFrames))
}

func (c *PageCache) removeDirtyFrameLocked(index int) {
	pos := c.frameAt(index).dirtyPosition
	last := len(c.dirtyFrames) - 1
	moved := c.dirtyFrames[last]
	c.dirtyFrames[pos-1] = moved
	c.frameAt(int(moved)).dirtyPosition = pos
	c.dirtyFrames = c.dirtyFrames[:last]
	c.frameAt(index).dirtyPosition = 0
}

func (c *PageCache) load(ref PageRef, pin, prefetch bool) (PageLease, error) {
	key, err := c.validateRef(ref)
	if err != nil {
		return PageLease{}, err
	}
	hash := cacheKeyHash(key)
	if pin {
		var lease PageLease
		if c.tryPinReady(hash, key, &lease) {
			return lease, nil
		}
	}

	c.mu.Lock()
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	for {
		if c.closing.Load() || c.closed {
			c.mu.Unlock()
			return PageLease{}, ErrPageCacheClosed
		}
		if index, ok := c.lookupLocked(hash, key); ok {
			frame := c.frameAt(index)
			frame.lock.Lock()
			switch frame.state.Load() {
			case pageCacheLoading:
				frame.lock.Unlock()
				if !pin {
					c.mu.Unlock()
					return PageLease{}, nil
				}
				c.coalesced++
				c.cond.Wait()
				continue
			case pageCacheReady:
				if !pin {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, nil
				}
				if frame.pins.Load() == ^uint32(0) {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, ErrPageCachePinned
				}
				frame.pins.Add(1)
				frame.referenced.Store(true)
				recordS3FrameHit(frame)
				c.recordFrameHit(frame)
				if frame.flags.Load()&pageCacheFramePrefetched != 0 {
					frame.flags.And(^uint32(pageCacheFramePrefetched))
					c.prefetchHits.Add(1)
				}
				page := c.extentBytes(index, key.length)
				payloadLength := frame.payloadLength
				lease := PageLease{cache: c, frame: index, key: key, payloadLength: payloadLength,
					page: page, epoch: frame.epoch.Load()}
				frame.lock.Unlock()
				c.mu.Unlock()
				return lease, nil
			default:
				frame.lock.Unlock()
			}
		}

		if !prefetch && !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		index, ok := c.reserveLocked(reservedSpan)
		if !ok {
			if prefetch {
				c.prefetchDropped++
				c.mu.Unlock()
				return PageLease{}, nil
			}
			if c.activeLoads != 0 {
				c.cond.Wait()
				continue
			}
			c.mu.Unlock()
			return PageLease{}, ErrPageCachePinned
		}
		c.cacheMisses++
		frame := c.frameAt(index)
		frame.lock.Lock()
		c.beginExtentLocked(index, reservedSpan, key, hash)
		frame.referenced.Store(pin)
		if prefetch {
			frame.flags.Or(pageCacheFramePrefetched)
		}
		c.activeLoads++
		data := c.extentBytes(index, ref.Length)
		frame.lock.Unlock()
		c.mu.Unlock()

		page := data[:int(ref.Length):int(ref.Length)]
		n, readErr := c.file.ReadAt(page, int64(ref.Offset))
		if readErr == nil && n != len(page) {
			readErr = io.ErrUnexpectedEOF
		}
		if readErr == nil {
			var header PageHeader
			header, readErr = c.validateLoadedPage(page, ref)
			c.mu.Lock()
			c.pageReads++
			c.readBytes += uint64(n)
			c.activeLoads--
			frame = c.frameAt(index)
			frame.lock.Lock()
			if readErr == nil {
				frame.payloadLength = header.PayloadLength
				frame.state.Store(pageCacheReady)
				if pin {
					// Add, not Store: a transient fast pin can be
					// validating concurrently (it aborts on the loading
					// state, but its announcement is balanced only if
					// every increment here merges with it).
					frame.pins.Add(1)
				}
				c.cond.Broadcast()
				if !pin {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, nil
				}
				lease := PageLease{cache: c, frame: index, key: key, payloadLength: header.PayloadLength,
					page: data, epoch: frame.epoch.Load()}
				frame.lock.Unlock()
				c.mu.Unlock()
				return lease, nil
			}
			c.readErrors++
			// Loading frames are invisible to the slow path and writers, so
			// only transient lock-free validations can race here; each retry
			// re-bumps the epoch and their aborts balance within nanoseconds.
			for !c.resetExtentLocked(index) {
			}
			frame.lock.Unlock()
			c.cond.Broadcast()
			c.mu.Unlock()
			return PageLease{}, readErr
		}

		c.mu.Lock()
		c.pageReads++
		c.readBytes += uint64(n)
		c.activeLoads--
		frame = c.frameAt(index)
		c.readErrors++
		frame.lock.Lock()
		for !c.resetExtentLocked(index) {
		}
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return PageLease{}, readErr
	}
}

func (c *PageCache) validateLoadedPage(page []byte, ref PageRef) (PageHeader, error) {
	header, payload, err := OpenPage(page)
	if err == nil && (header.StoreID != c.options.StoreID || header.PageSize != ref.Length ||
		header.LogicalID != ref.LogicalID || header.Generation != ref.Generation ||
		header.Kind != ref.Kind) {
		err = fmt.Errorf("%w: physical page identity does not match reference", ErrPageCacheReference)
	}
	if err == nil {
		if c.options.ValidateLoaded != nil {
			err = c.options.ValidateLoaded(header, payload, ref)
		} else if c.options.Validate != nil {
			err = c.options.Validate(page, ref)
		}
	}
	return header, err
}

func (c *PageCache) reserveLocked(span int) (int, bool) {
	if c.reservedSlots+span <= c.maxActiveSlots {
		if start, ok := c.blocks.take(span); ok {
			return start, true
		}
		if span > 1 {
			if start, ok := c.reserveWindowLocked(span); ok {
				return start, true
			}
		}
	} else if span > 1 && c.maxActiveSlots == c.frameCount {
		if start, ok := c.reserveWindowLocked(span); ok {
			return start, true
		}
	}
	return c.reserveClockLocked(span)
}

func (c *PageCache) tryGrowActiveBudgetLocked(span int, force bool) bool {
	if c.budgetGrower == nil || c.maxActiveSlots >= c.frameCount ||
		c.reservedSlots+span <= c.maxActiveSlots {
		return false
	}
	needSlots := c.reservedSlots + span - c.maxActiveSlots
	maxGrowSlots := c.frameCount - c.maxActiveSlots
	if needSlots > maxGrowSlots {
		needSlots = maxGrowSlots
	}
	pageSize := int64(c.options.PageSize)
	needBytes := int64(needSlots) * pageSize
	maxGrowBytes := int64(maxGrowSlots) * pageSize
	grower := c.budgetGrower
	c.mu.Unlock()
	grower(needBytes, maxGrowBytes, force)
	c.mu.Lock()
	return true
}

type pageCacheWindowScore struct {
	empty      int
	referenced int
	hits       uint64
}

func (c *PageCache) reserveWindowLocked(span int) (int, bool) {
	class := pageCacheBlockClassForSpan(span)
	bestStart, found := c.findWindowLocked(span, class, true)
	if !found {
		bestStart, found = c.findWindowLocked(span, class, false)
	}
	if !found || !c.evictWindowLocked(bestStart, span) {
		return 0, false
	}
	start, ok := c.blocks.take(span)
	if !ok {
		panic("storeio: page-cache eviction did not free its reservation")
	}
	c.hand = start + span
	if c.hand == c.frameCount {
		c.hand = 0
	}
	return start, true
}

func (c *PageCache) findWindowLocked(
	span int, class pageCacheBlockClass, matchingClassOnly bool,
) (int, bool) {
	zoneSlots := int(c.blocks.zoneSlots)
	zoneCount := len(c.blocks.zoneClasses)
	if span <= 0 || span > zoneSlots || zoneCount == 0 ||
		len(c.evictionScratch) < span {
		return 0, false
	}
	scanZones := min(zoneCount, pageCacheEvictionScanZones)
	startZone := c.hand / zoneSlots
	if startZone >= zoneCount {
		startZone = 0
	}

	bestStart := 0
	best := pageCacheWindowScore{}
	found := false
	for scannedZone := range scanZones {
		zone := startZone + scannedZone
		if zone >= zoneCount {
			zone -= zoneCount
		}
		if matchingClassOnly {
			zoneClass := c.blocks.zoneClasses[zone]
			if zoneClass != class && zoneClass != pageCacheBlockUnassigned {
				continue
			}
		}
		zoneStart := zone * zoneSlots
		zoneEnd := min(zoneStart+zoneSlots, c.frameCount)
		lastStart := zoneEnd - span
		if lastStart < zoneStart {
			continue
		}
		firstOffset := 0
		if scannedZone == 0 && c.hand >= zoneStart && c.hand <= lastStart {
			firstOffset = c.hand - zoneStart
		}
		startCount := lastStart - zoneStart + 1
		for scannedStart := range startCount {
			offset := firstOffset + scannedStart
			if offset >= startCount {
				offset -= startCount
			}
			start := zoneStart + offset
			score, ok := c.scoreWindowLocked(start, span)
			if !ok {
				continue
			}
			if !found || score.empty > best.empty ||
				score.empty == best.empty && score.referenced < best.referenced ||
				score.empty == best.empty && score.referenced == best.referenced &&
					score.hits < best.hits {
				bestStart = start
				best = score
				found = true
			}
		}
	}
	return bestStart, found
}

func (c *PageCache) scoreWindowLocked(start, span int) (pageCacheWindowScore, bool) {
	end := start + span
	score := pageCacheWindowScore{}
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			score.empty++
			index++
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			score.empty++
			index++
		case pageCacheReady:
			frame.lock.Lock()
			if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
				c.framePinned(index, frame) ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0 {
				frame.lock.Unlock()
				return pageCacheWindowScore{}, false
			}
			extentSpan := int(frame.reservationSpan)
			if extentSpan > end-index {
				frame.lock.Unlock()
				return pageCacheWindowScore{}, false
			}
			if frame.referenced.Load() {
				score.referenced++
			}
			if ^uint64(0)-score.hits < uint64(frame.hits.Load()) {
				score.hits = ^uint64(0)
			} else {
				score.hits += uint64(frame.hits.Load())
			}
			frame.lock.Unlock()
			index += extentSpan
		default:
			// A tail reached without its ready head belongs to an extent that
			// crosses the window. Loading extents are likewise ineligible.
			return pageCacheWindowScore{}, false
		}
	}
	if score.referenced > 0 {
		// Decay referenced bits only after confirming the entire window is
		// eligible (clean and unpinned), so failed probes never strip
		// second-chance protection from hot frames adjacent to pinned pages.
		for index := start; index < end; {
			frame := c.residentFrame(index)
			if frame != nil && frame.state.Load() == pageCacheReady {
				frame.referenced.Store(false)
				step := int(frame.reservationSpan)
				if step <= 0 {
					step = 1
				}
				index += step
			} else {
				index++
			}
		}
	}
	return score, true
}

func (c *PageCache) evictWindowLocked(start, span int) bool {
	count, ok := c.prepareEvictWindowLocked(start, span)
	if !ok {
		return false
	}
	return c.finishEvictWindowLocked(count)
}

// prepareEvictWindowLocked selects and locks the heads of one exact-span
// victim window. The caller holds c.mu. On success every head listed in
// evictionScratch[:count] remains locked for finishEvictWindowLocked; on
// failure this method releases every lock it acquired.
func (c *PageCache) prepareEvictWindowLocked(start, span int) (count int, ok bool) {
	end := start + span
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			index++
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			index++
		case pageCacheReady:
			extentSpan := int(frame.reservationSpan)
			if extentSpan > end-index || count == len(c.evictionScratch) {
				return 0, false
			}
			c.evictionScratch[count] = uint32(index)
			count++
			index += extentSpan
		default:
			return 0, false
		}
	}

	for locked := 0; locked < count; locked++ {
		c.frameAt(int(c.evictionScratch[locked])).lock.Lock()
	}
	for checked := 0; checked < count; checked++ {
		index := int(c.evictionScratch[checked])
		frame := c.frameAt(index)
		extentSpan := int(frame.reservationSpan)
		if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
			c.framePinned(index, frame) ||
			frame.flags.Load()&pageCacheFrameWritePinned != 0 ||
			index < start || extentSpan > end-index {
			for locked := count - 1; locked >= 0; locked-- {
				c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
			}
			return 0, false
		}
	}
	return count, true
}

// finishEvictWindowLocked removes the prepared victim heads. The caller holds
// c.mu and every head-frame lock listed in evictionScratch[:count]. A
// lock-free reader may announce a pin after prepareEvictWindowLocked's
// eligibility check; resetExtentLocked then defers that extent, and the
// reverse unlock below leaves its pin holder a retryable doomed frame.
func (c *PageCache) finishEvictWindowLocked(count int) bool {
	complete := true
	for evicted := 0; evicted < count; evicted++ {
		if c.resetExtentLocked(int(c.evictionScratch[evicted])) {
			c.evictions++
			continue
		}
		// A fast reader can announce a pin after the preflight and before
		// resetExtentLocked bumps the epoch. Keep the extent doomed for that
		// reader's eventual release, but report that this window was only
		// partially evicted so reserveLocked takes its bounded fallback.
		complete = false
		doomed := c.frameAt(int(c.evictionScratch[evicted]))
		doomed.flags.Or(pageCacheFrameDoomed)
		doomed.referenced.Store(false)
	}
	for locked := count - 1; locked >= 0; locked-- {
		c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
	}
	return complete
}

func (c *PageCache) reserveClockLocked(span int) (int, bool) {
	if start, ok := c.reserveS3FIFOLocked(span); ok {
		return start, true
	}
	pageSize := c.options.PageSize
	shrunk := c.maxActiveSlots < c.frameCount
	for scanned := 0; scanned < c.frameCount*2; scanned++ {
		index := c.hand
		c.hand++
		if c.hand == c.frameCount {
			c.hand = 0
		}
		if index >= c.frameHigh {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.state.Load() != uint32(pageCacheReady) {
			continue
		}
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
			c.framePinned(index, frame) ||
			frame.flags.Load()&pageCacheFrameWritePinned != 0 {
			frame.lock.Unlock()
			continue
		}
		if frame.referenced.Load() {
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		evictedSpan := int(frame.reservationSpan)
		// A racing reader validated just before this lock arrived; its
		// abort is in flight, so skip like the historical busy path and let
		// the next pass (or the release slow path) reclaim the frame.
		if !c.resetExtentLocked(index) {
			frame.lock.Unlock()
			continue
		}
		frame.lock.Unlock()
		c.evictions++
		if c.reservedSlots+span <= c.maxActiveSlots {
			if start, ok := c.blocks.take(span); ok {
				if shrunk {
					c.reclaimUncoveredSlotsLocked(index, evictedSpan, start, span, pageSize)
				}
				return start, true
			}
		}
		if shrunk && evictedSpan > 0 {
			startByte := index * pageSize
			endByte := startByte + evictedSpan*pageSize
			if endByte <= len(c.arena) {
				reclaimArena(c.arena[startByte:endByte])
			}
		}
	}
	return 0, false
}

// reclaimUncoveredSlotsLocked returns OS backing pages for any portion of an
// evicted extent that the replacement allocation did not immediately reuse,
// keeping physical mmap RSS bounded by maxActiveSlots when shrunk.
func (c *PageCache) reclaimUncoveredSlotsLocked(
	evictedStart, evictedSpan, usedStart, usedSpan, pageSize int,
) {
	if evictedSpan <= 0 {
		return
	}
	evictedEnd := evictedStart + evictedSpan
	usedEnd := usedStart + usedSpan
	if usedEnd <= evictedStart || usedStart >= evictedEnd {
		startByte := evictedStart * pageSize
		endByte := evictedEnd * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
		return
	}
	if evictedStart < usedStart {
		startByte := evictedStart * pageSize
		endByte := usedStart * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
	}
	if usedEnd < evictedEnd {
		startByte := usedEnd * pageSize
		endByte := evictedEnd * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
	}
}

func pageCacheReservedSpan(logicalSpan int) int {
	return logicalSpan
}

func (c *PageCache) beginExtentLocked(index, reservedSpan int, key pageCacheKey, hash uint64) {
	c.frameHigh = max(c.frameHigh, index+reservedSpan)
	frame := c.frameAt(index)
	// A reserved frame is either free or was evicted, and eviction refuses
	// dirty frames, so this cannot be dropping unfenced bytes. Discount it
	// anyway: the counter must never survive a frame it no longer describes.
	if frame.dirty != 0 {
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
	}
	// Drain transient fast pins from stale hints. Only validations that
	// already aborted can be here: slow pins refuse non-ready frames without
	// counting, writers require ready, and the frame is unpublished, so the
	// spin absorbs nanoseconds and always terminates (aborts take no locks).
	for !c.drainFramePins(index, frame) {
	}
	storeFrameKey(frame, key)
	frame.dirty = 0
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = uint8(reservedSpan)
	c.reservedSlots += reservedSpan
	// No pins.Store(0): the drain proved zero, and racing announcements are
	// balanced Add/undo pairs that return the count to zero by themselves;
	// storing would clobber one side of a pair and corrupt the count.
	// Insert into the lookup table while state is still pageCacheEmpty so a
	// table grow/rebuild triggered by insertLocked never double-inserts index.
	// Lock-free readers check state == pageCacheReady and ignore empty slots.
	c.insertLocked(hash, index)
	frame.state.Store(pageCacheLoading)
	frame.referenced.Store(false)
	if c.s3GhostPopLocked(pageCacheGhostKey(key)) {
		frame.flags.Store(pageCacheFrameInMain)
		c.s3.ghostHits++
		c.s3PushLocked(&c.s3.main, true, uint32(frame.epoch.Load()), uint32(index))
	} else {
		frame.flags.Store(0)
		c.s3PushLocked(&c.s3.small, false, uint32(frame.epoch.Load()), uint32(index))
	}
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty = 0
		tail.hits.Store(0)
		tail.payloadLength = 0
		tail.reservationSpan = 0
		tail.state.Store(pageCacheTail)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
}

// resetExtentLocked removes one complete extent. The caller holds c.mu and
// the head frame lock; tail slots are never published in the lookup table.
//
// Exclude new lock-free validators before draining pins. A failed reset
// restores the original ready/loading state without changing the identity.
// As with in-place writes, the exclusive state is only visible to validators
// because the caller holds both c.mu and the frame lock.
func (c *PageCache) resetExtentLocked(index int) bool {
	frame := c.frameAt(index)
	previous := frame.state.Load()
	frame.state.Store(pageCacheExclusive)
	frame.epoch.Add(1)
	if !c.drainFramePins(index, frame) || c.framePinned(index, frame) {
		frame.state.Store(previous)
		return false
	}
	key := frame.loadKey()
	c.removeLocked(cacheKeyHash(key), key)
	reservedSpan := int(frame.reservationSpan)
	if frame.dirty != 0 {
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
	}
	storeFrameKey(frame, pageCacheKey{})
	frame.dirty = 0
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = 0
	// No pins.Store(0): the drain proved zero and racing announcements are
	// balanced pairs (see beginExtentLocked).
	frame.state.Store(pageCacheEmpty)
	frame.referenced.Store(false)
	frame.flags.Store(0)
	c.dropStripe(index)
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty = 0
		tail.hits.Store(0)
		tail.payloadLength = 0
		tail.reservationSpan = 0
		tail.state.Store(pageCacheEmpty)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
	c.blocks.put(index, reservedSpan)
	c.reservedSlots -= reservedSpan
	if c.hand > index && c.hand < index+reservedSpan {
		c.hand = index
	}
	return true
}

func (c *PageCache) extentBytes(index int, length uint32) []byte {
	start := index << c.pageSizeShift
	end := start + int(length)
	return c.arena[start:end:end]
}

// tryPinReady is the allocation-free resident path. The table can briefly
// name a frame being replaced. The pin protocol checks the full immutable
// key and ready state before admitting the lease. A successfully pinned
// extent remains stable until Release.
func (c *PageCache) tryPinReady(hash uint64, key pageCacheKey, lease *PageLease) bool {
	if c.closing.Load() {
		return false
	}
	tbl := c.tableView.Load()
	if tbl == nil {
		return false
	}
	slots := tbl.slots
	if len(slots) == 0 {
		return false
	}
	mask := uint64(len(slots) - 1)
	for probe := uint64(0); probe <= mask; probe++ {
		entry := slots[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return false
		}
		if entry == cacheTableTombstone {
			continue
		}
		index := int(entry - 1)
		if index < 0 || index >= c.frameCount {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.offset.Load() != key.offset || frame.generation.Load() != key.generation {
			continue
		}
		if c.tryPinFrameReadyActive(index, frame, key, lease) {
			return true
		}
	}
	return false
}

// tryPinFrameReady mirrors tryPinReady's frame discipline without consulting
// the lookup table. The full immutable identity check is what makes stale,
// collided, and frame-reuse hints fail closed.
// pinDrainSpins bounds the reset-path wait for transient fast pins: a fast
// pin that is still validating always completes without taking locks, so the
// spin only ever absorbs nanoseconds. Long-held pins (readers actually
// reading, writers holding exclusive windows) are never waited out here;
// the bounded wait gives up and the caller defers exactly as it does today
// when it finds pins != 0.
const (
	pinDrainSpins             = 1 << 12
	markUnreachableDrainSpins = 32
)

// drainFramePins spins until no counted pins remain, without taking any
// lock. Aborting fast validations always balance their announcement without
// locks, and the lock-free release path decrements before taking locks, so
// the spin absorbs both within nanoseconds. A holder that needs the frame
// lock to release (the slow path) cannot drain while a destroyer holds that
// lock; the bounded spin then times out and the caller defers. Returns false
// on timeout.
func (c *PageCache) drainFramePins(index int, frame *pageCacheFrame) bool {
	return c.drainFramePinsToLimit(index, frame, 0, pinDrainSpins)
}

func (c *PageCache) drainFramePinsTo(index int, frame *pageCacheFrame, target uint32) bool {
	return c.drainFramePinsToLimit(index, frame, target, pinDrainSpins)
}

func (c *PageCache) drainFramePinsToLimit(index int, frame *pageCacheFrame, target uint32, maxSpins int) bool {
	if c.framePinCount(index, frame) <= target {
		return true
	}
	targetFrame := uint32(index + 1)
	stuckSlot := -1
	for spin := 0; spin < maxSpins; spin++ {
		if frame.pins.Load() > target {
			continue
		}
		if stuckSlot >= 0 && c.pinSlots[stuckSlot].frame.Load() == targetFrame {
			continue
		}
		stuckSlot = -1
		total := frame.pins.Load()
		if total > target {
			continue
		}
		for i := range c.pinSlots {
			if c.pinSlots[i].frame.Load() == targetFrame {
				total++
				if total > target {
					stuckSlot = i
					break
				}
			}
		}
		if total <= target {
			return true
		}
	}
	return c.framePinCount(index, frame) <= target
}

// loadKey requires the cache or frame lock while the identity is stable.
// Lock-free readers must use matchFrameKey inside the pin protocol.
func (f *pageCacheFrame) loadKey() pageCacheKey {
	packed := f.lengthKind.Load()
	return pageCacheKey{
		offset: f.offset.Load(), logicalID: f.logicalID.Load(),
		generation: f.generation.Load(), length: uint32(packed >> 8), kind: PageKind(packed),
	}
}

func (f *pageCacheFrame) length() uint32 { return uint32(f.lengthKind.Load() >> 8) }
func (f *pageCacheFrame) kind() PageKind { return PageKind(f.lengthKind.Load()) }

// Mutators install or clear a key only while not ready and drained.
func storeFrameKey(frame *pageCacheFrame, key pageCacheKey) {
	frame.offset.Store(key.offset)
	frame.logicalID.Store(key.logicalID)
	frame.generation.Store(key.generation)
	frame.lengthKind.Store(uint64(key.length)<<8 | uint64(key.kind))
}

// matchFrameKey reports whether the frame names key. All loads are
// atomic; callers validate the epoch around the compare so a torn read can
// only fail closed (mismatch) or be discarded by the epoch check.
func matchFrameKey(frame *pageCacheFrame, key *pageCacheKey) bool {
	return frame.offset.Load() == key.offset &&
		frame.logicalID.Load() == key.logicalID &&
		frame.generation.Load() == key.generation &&
		frame.lengthKind.Load() == uint64(key.length)<<8|uint64(key.kind)
}

func (c *PageCache) tryPinFrameReady(
	index int,
	key pageCacheKey,
	lease *PageLease,
) bool {
	if c.closing.Load() || index < 0 || index >= c.frameCount {
		return false
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return false
	}
	return c.tryPinFrameReadyActive(index, frame, key, lease)
}

func (c *PageCache) tryPinFrameReadyActive(
	index int,
	frame *pageCacheFrame,
	key pageCacheKey,
	lease *PageLease,
) bool {
	// Fast path: announce first (Add/CAS), then validate. Every identity
	// destroyer bumps epoch before checking pins, and every check-then-act
	// on pins observes either our announcement (and defers) or our
	// validation observes their bump (and we abort): the pair cannot both
	// miss (Dekker exclusion on multi-copy-atomic hardware, which is also
	// what the race detector models). A validated pin therefore guarantees
	// no mutation overlaps the byte window below, and aborting only ever
	// undoes our own announcement, keeping the count exact.
	epoch := frame.epoch.Load()
	pinSlot := c.acquirePinSlot(index)
	usedSlot := pinSlot != 0
	var slot *pageCachePinSlot
	if usedSlot {
		slot = &c.pinSlots[pinSlot-1]
	} else {
		if frame.pins.Add(1) == 0 {
			// Wrapped past saturation: undo and let the slow path report it.
			frame.pins.Add(^uint32(0))
			return false
		}
	}
	if c.closing.Load() || frame.epoch.Load() != epoch ||
		frame.state.Load() != uint32(pageCacheReady) || !matchFrameKey(frame, &key) {
		if usedSlot {
			slot.frame.Store(0)
			pageCacheShardPool.Put(&pageCacheShardIDs[pinSlot-1])
			if !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0 {
				c.releaseDoomedAny(index)
			}
		} else if frame.pins.Add(^uint32(0)) == 0 &&
			frame.flags.Load()&pageCacheFrameDoomed != 0 {
			c.releaseDoomedAny(index)
		}
		return false
	}
	// Pinned and stable. On the sharded slot path, zero atomic RMWs and zero
	// dirty writes touch pageCacheFrame once its clock bit is set and S3-FIFO
	// frequency is saturated: all cores read the shared frame from L1 while
	// updating only their own P-local, 128-byte-isolated pinSlot.
	if !frame.referenced.Load() {
		frame.referenced.Store(true)
	}
	if flags := frame.flags.Load(); flags&(pageCacheFrameS3FreqMask|pageCacheFramePrefetched) != pageCacheFrameS3FreqMask {
		if flags&pageCacheFrameS3FreqMask != pageCacheFrameS3FreqMask {
			recordS3FrameHit(frame)
			flags = frame.flags.Load()
		}
		if flags&pageCacheFramePrefetched != 0 {
			if frame.flags.CompareAndSwap(flags, flags&^pageCacheFramePrefetched) {
				c.prefetchHits.Add(1)
			}
		}
	}
	if usedSlot {
		// pinSlot exclusively owns slot, so a plain atomic Store avoids a costly
		// LOCK XADD / LDADDAL RMW while remaining exact and -race clean.
		slot.hits.Store(slot.hits.Load() + 1)
	} else if hits := frame.hits.Add(1); hits == 0 {
		c.cacheHitsBase.Add(1 << 32)
	}
	*lease = PageLease{cache: c, frame: index, key: key,
		payloadLength: frame.payloadLength, page: c.extentBytes(index, key.length),
		epoch: epoch, pinSlot: pinSlot}
	return true
}

// recordFrameHit keeps the resident path's accounting on the frame lock that
// it already owns. The practically unreachable overflow path folds into an
// atomic lifetime total without making every hit contend on one cache line.
func (c *PageCache) recordFrameHit(frame *pageCacheFrame) {
	if frame.hits.Load() != ^uint32(0) {
		frame.hits.Add(1)
		return
	}
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(1)
}

func (c *PageCache) lookupLocked(hash uint64, key pageCacheKey) (int, bool) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		entry := c.table[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return 0, false
		}
		if entry != cacheTableTombstone {
			index := int(entry - 1)
			if c.frameAt(index).loadKey() == key {
				return index, true
			}
		}
	}
	return 0, false
}

func (c *PageCache) insertLocked(hash uint64, index int) {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
	} else if c.tombs > len(c.table)/4 {
		c.rebuildTableLocked()
	}
	c.insertTableSlotLocked(hash, index)
	c.tableLive++
}

func (c *PageCache) insertTableSlotLocked(hash uint64, index int) {
	mask := uint64(len(c.table) - 1)
	firstTomb := -1
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := int((hash + probe) & mask)
		switch c.table[slot].Load() {
		case cacheTableEmpty:
			if firstTomb >= 0 {
				slot = firstTomb
				c.tombs--
			}
			c.table[slot].Store(uint32(index) + 1)
			return
		case cacheTableTombstone:
			if firstTomb < 0 {
				firstTomb = slot
			}
		}
	}
	if firstTomb >= 0 {
		c.table[firstTomb].Store(uint32(index) + 1)
		c.tombs--
		return
	}
	panic("storeio: page-cache table capacity invariant")
}

func (c *PageCache) removeLocked(hash uint64, key pageCacheKey) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := (hash + probe) & mask
		entry := c.table[slot].Load()
		if entry == cacheTableEmpty {
			return
		}
		if entry != cacheTableTombstone && c.frameAt(int(entry-1)).loadKey() == key {
			c.table[slot].Store(cacheTableTombstone)
			c.tombs++
			if c.tableLive > 0 {
				c.tableLive--
			}
			return
		}
	}
}

func (c *PageCache) rebuildTableLocked() {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
		return
	}
	for index := range c.table {
		c.table[index].Store(cacheTableEmpty)
	}
	c.tombs = 0
	c.tableLive = 0
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if state == pageCacheLoading || state == pageCacheReady {
			c.insertTableSlotLocked(cacheKeyHash(frame.loadKey()), index)
			c.tableLive++
		}
	}
}

func cacheKeyHash(key pageCacheKey) uint64 {
	// Physical extents are at least 4 KiB aligned. Generation must participate:
	// a large cache can retain a clean old page after its offset is safely reused,
	// and offset-only hashing would turn that history into one long probe chain.
	x := key.offset>>12 ^ key.generation*0x9e3779b97f4a7c15 ^
		uint64(key.kind)<<48
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	return x ^ x>>27
}

func pageCacheKeyStamp(key pageCacheKey) uint32 {
	x := key.offset ^ key.logicalID ^ key.generation
	x ^= uint64(key.length)<<32 | uint64(key.kind)<<24
	return uint32(x ^ x>>32)
}

func (c *PageCache) validateRef(ref PageRef) (pageCacheKey, error) {
	pageSize := uint64(c.options.PageSize)
	length := uint64(ref.Length)
	if length < pageSize || length > uint64(c.options.MaxPageSize) ||
		!validPageExtentSize(ref.Kind, ref.Length) || length&c.pageSizeMask != 0 ||
		ref.Length != uint32(c.options.PageSize) &&
			ref.Kind != PageOverflow && ref.Kind != PagePrimaryCatalog &&
			ref.Kind != PagePrimaryLocator &&
			ref.Kind != PageTabletRoute && ref.Kind != PagePrimaryAnchor &&
			ref.Kind != PagePrimaryLeaf && ref.Kind != PagePrimaryExactLeaf &&
			ref.Kind != PagePrimaryExactCatalog &&
			ref.Kind != PagePrimaryExactPack &&
			ref.Kind != PagePrimaryExactInventory ||
		!validPageKind(ref.Kind) ||
		ref.LogicalID == 0 ||
		ref.Generation == 0 ||
		ref.Offset < c.dataStart || ref.Offset&c.pageSizeMask != 0 ||
		ref.Offset > uint64(^uint64(0)>>1)-length {
		return pageCacheKey{}, fmt.Errorf("%w: offset, identity, kind, or length", ErrPageCacheReference)
	}
	return pageCacheKey{
		offset: ref.Offset, logicalID: ref.LogicalID, generation: ref.Generation,
		length: ref.Length, kind: ref.Kind,
	}, nil
}

func (c *PageCache) releaseWithSlot(index int, key pageCacheKey, epoch uint64, pinSlot uint8) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	if pinSlot != 0 {
		slotIdx := pinSlot - 1
		c.pinSlots[slotIdx].frame.Store(0)
		pageCacheShardPool.Put(&pageCacheShardIDs[slotIdx])
		if frame.flags.Load()&pageCacheFrameDoomed == 0 {
			return
		}
		if !c.framePinned(index, frame) {
			c.releaseDoomed(index, key)
		}
		return
	}
	c.release(index, key, epoch)
}

func (c *PageCache) release(index int, key pageCacheKey, epoch uint64) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	// Fast path: the lease's pin was counted by our own Add, so undoing it
	// needs no lock. The epoch guard keeps a stale lease (one that
	// outlived its incarnation, which the pin protocol otherwise excludes)
	// from corrupting a recycled frame's count; on mismatch the slow path
	// rechecks under the lock and skips, exactly like the stale-key case.
	if frame.epoch.Load() == epoch {
		if pins := frame.pins.Add(^uint32(0)); pins != 0 {
			return
		}
		// Last unpin stays lock-free: a plain doom-flag read suffices
		// because MarkUnreachable takes over the reset below whenever pins
		// settle to zero after it dooms. No transition ever strands.
		if frame.flags.Load()&pageCacheFrameDoomed == 0 {
			return
		}
		// The counted pin is already undone above, so hand directly to
		// the resetting slow path without decrementing again. Its
		// recheck tolerates a racing repin.
		c.releaseDoomed(index, key)
		return
	}
	releaseDoomed := false
	frame.lock.Lock()
	// Offset plus generation uniquely names a physical immutable extent. The
	// stale-copy check remains cheap and cannot decrement a reused frame.
	if frame.offset.Load() == key.offset && frame.generation.Load() == key.generation && frame.pins.Load() != 0 {
		frame.pins.Add(^uint32(0))
		// Drain racing transients before the doom decision: deciding on an
		// un-drained count strands a doomed frame when the transient aborts
		// instead of releasing.
		c.drainFramePins(index, frame)
		releaseDoomed = !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0
	}
	frame.lock.Unlock()
	if releaseDoomed {
		c.releaseDoomed(index, key)
	}
}

// releaseDoomed is the last-unpin slow path. Ordinary releases retain their
// frame-lock-only path. A reset mutates the lookup table and block allocator,
// so the slow path drops the frame lock before taking c.mu and then reacquires
// the locks in the cache-wide c.mu -> frame.lock order. The recheck tolerates a
// stale lookup briefly repinning the doomed bytes or replacement recycling the
// frame while the locks were dropped.
func (c *PageCache) releaseDoomed(index int, key pageCacheKey) {
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	// Absorb transient lock-free announcements before deciding: a deferred
	// reset is only sound when pins imply a genuine holder, because only a
	// genuine holder's release retries. Transients abort without retrying,
	// so deciding on an un-drained count strands doomed frames.
	c.drainFramePins(index, frame)
	if frame.state.Load() == uint32(pageCacheReady) && frame.loadKey() == key &&
		!c.framePinned(index, frame) &&
		frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
		frame.flags.Load()&pageCacheFrameDoomed != 0 {
		// A racing reader can validate between the recheck and the reset;
		// its abort is already guaranteed. On a transient report, keep the
		// doomed frame: the next release retries on the same path.
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}

// releaseDoomedAny is the transient-abort counterpart to releaseDoomed: a
// racing tryPinFrameReady that probed with a mismatched key can be the final
// pins decrement (1 -> 0) after both the real holder's release and
// MarkUnreachable observed pins != 0. Resetting any unpinned doomed frame at
// index closes that stranding window.
func (c *PageCache) releaseDoomedAny(index int) {
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.drainFramePins(index, frame)
	if frame.state.Load() == uint32(pageCacheReady) &&
		!c.framePinned(index, frame) &&
		frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
		frame.flags.Load()&pageCacheFrameDoomed != 0 {
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}

// Prefetch enqueues physically ordered refs without blocking on I/O. The input
// must be monotonically ordered by non-overlapping physical offset so query
// planning, rather than the cache, owns sorting scratch. Invalid order queues
// nothing. Queue exhaustion drops the remaining refs and is observable in
// Stats.
func (c *PageCache) Prefetch(refs []PageRef) (int, error) {
	var previousEnd uint64
	for i, ref := range refs {
		if _, err := c.validateRef(ref); err != nil {
			return 0, err
		}
		if i != 0 && ref.Offset < previousEnd {
			return 0, fmt.Errorf("%w: prefetch references are not physically ordered", ErrPageCacheReference)
		}
		previousEnd = ref.Offset + uint64(ref.Length)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, ErrPageCacheClosed
	}
	if len(refs) != 0 && c.prefetch == nil {
		// The close barrier shares mu. Every Add completes before Close
		// can close the queue and wait, even if the first request races it.
		c.prefetch = make(chan PageRef, c.options.PrefetchQueue)
		c.workers.Add(c.options.ReadConcurrency)
		for range c.options.ReadConcurrency {
			go c.runPrefetch()
		}
	}
	queued := 0
	for _, ref := range refs {
		select {
		case c.prefetch <- ref:
			queued++
			c.prefetchQueued++
		default:
			c.prefetchDropped += uint64(len(refs) - queued)
			return queued, nil
		}
	}
	return queued, nil
}

func (c *PageCache) runPrefetch() {
	defer c.workers.Done()
	c.runPortablePrefetch()
}

func (c *PageCache) runPortablePrefetch() {
	for ref := range c.prefetch {
		_, _ = c.load(ref, false, true)
	}
}

// runRingPrefetch owns one ring and one OS thread for its complete lifetime.
// It drains the bounded reference channel into ReadQueueDepth-sized batches
// and submits non-fixed reads directly into reserved page-cache mmap spans.
// Demand readers that reach the same page coalesce on the ordinary loading
// state. A ring accounting or submission failure resets every affected frame
// before this worker continues on the portable correctness path.
func (c *PageCache) runRingPrefetch(initialized chan<- error) {
	defer c.workers.Done()
	runtime.LockOSThread()
	ring, err := Open(Config{
		Entries: uint32(c.options.ReadQueueDepth), SingleIssuer: true,
	})
	if err == nil {
		if registerErr := ring.RegisterFiles([]int{int(c.file.Fd())}); registerErr != nil {
			err = classifyRingSetupError("register read file", registerErr)
		}
	}
	if err == nil && !ring.Features().AsyncRead {
		err = ErrUnsupported
	}
	if err == nil {
		err = ring.useReadArena(c.arena)
	}
	if err != nil {
		if ring != nil {
			_ = ring.Close()
		}
		runtime.UnlockOSThread()
		initialized <- err
		return
	}
	c.prefetch = make(chan PageRef, c.options.PrefetchQueue)
	c.readBackend.Store(uint32(BackendIOUring))
	initialized <- nil

	loads := make([]pageCacheRingLoad, c.options.ReadQueueDepth)
	for {
		ref, ok := <-c.prefetch
		if !ok {
			_ = ring.Close()
			runtime.UnlockOSThread()
			return
		}
		count, prepareErr := c.prepareRingPrefetch(ring, loads, 0, ref)
	drain:
		for prepareErr == nil && count < len(loads) {
			select {
			case next, open := <-c.prefetch:
				if !open {
					ok = false
					break drain
				}
				count, prepareErr = c.prepareRingPrefetch(ring, loads, count, next)
			default:
				break drain
			}
		}
		if count == 0 {
			if !ok {
				_ = ring.Close()
				runtime.UnlockOSThread()
				return
			}
			continue
		}
		if prepareErr == nil {
			prepareErr = ring.SubmitAndWait(uint32(count))
		}
		if prepareErr == nil {
			c.recordAsyncReadBatch(count)
			prepareErr = c.completeRingPrefetch(ring, loads[:count])
		}
		if prepareErr != nil {
			// Close drains any SQEs that were prepared or submitted before the
			// failure, so the kernel no longer owns arena bytes when frames are
			// reset and demand reads retry them.
			_ = ring.Close()
			for i := range count {
				if !loads[i].done {
					c.completePrefetch(loads[i], 0, prepareErr)
				}
				loads[i] = pageCacheRingLoad{}
			}
			c.readBackend.Store(uint32(BackendPortable))
			runtime.UnlockOSThread()
			c.runPortablePrefetch()
			return
		}
		clear(loads[:count])
		if !ok {
			_ = ring.Close()
			runtime.UnlockOSThread()
			return
		}
	}
}

func (c *PageCache) prepareRingPrefetch(
	ring *Ring,
	loads []pageCacheRingLoad,
	count int,
	ref PageRef,
) (int, error) {
	load, ok := c.beginPrefetch(ref)
	if !ok {
		return count, nil
	}
	loads[count] = load
	arenaOffset := load.frame * c.options.PageSize
	if err := ring.prepareReadArena(
		0, arenaOffset, int(ref.Length), int64(ref.Offset), uint64(count),
	); err != nil {
		return count + 1, err
	}
	return count + 1, nil
}

func (c *PageCache) beginPrefetch(ref PageRef) (pageCacheRingLoad, bool) {
	key, err := c.validateRef(ref)
	if err != nil {
		return pageCacheRingLoad{}, false
	}
	hash := cacheKeyHash(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return pageCacheRingLoad{}, false
	}
	if _, ok := c.lookupLocked(hash, key); ok {
		return pageCacheRingLoad{}, false
	}
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	index, ok := c.reserveLocked(reservedSpan)
	if !ok {
		c.prefetchDropped++
		return pageCacheRingLoad{}, false
	}
	c.cacheMisses++
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.flags.Or(pageCacheFramePrefetched)
	c.activeLoads++
	frame.lock.Unlock()
	return pageCacheRingLoad{ref: ref, key: key, frame: index}, true
}

func (c *PageCache) completeRingPrefetch(ring *Ring, loads []pageCacheRingLoad) error {
	completions, err := ring.PopBatch(uint32(len(loads)))
	if err != nil {
		return err
	}
	if len(completions) != len(loads) {
		return ErrOverflow
	}
	for _, completion := range completions {
		if completion.UserData >= uint64(len(loads)) {
			return ErrOverflow
		}
		index := int(completion.UserData)
		load := &loads[index]
		if load.done {
			return ErrOverflow
		}
		load.done = true
		readErr := completion.Err()
		n := 0
		if readErr == nil {
			n = int(completion.Result)
			if n != int(load.ref.Length) {
				readErr = io.ErrUnexpectedEOF
			}
		}
		c.completePrefetch(*load, n, readErr)
	}
	return nil
}

func (c *PageCache) completePrefetch(load pageCacheRingLoad, n int, readErr error) {
	var header PageHeader
	if readErr == nil {
		header, readErr = c.validateLoadedPage(c.extentBytes(load.frame, load.ref.Length), load.ref)
	}
	c.mu.Lock()
	c.pageReads++
	if n > 0 {
		c.readBytes += uint64(n)
	}
	c.activeLoads--
	frame := c.frameAt(int(load.frame))
	frame.lock.Lock()
	if frame.state.Load() != uint32(pageCacheLoading) || frame.loadKey() != load.key {
		c.readErrors++
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return
	}
	if readErr == nil {
		frame.payloadLength = header.PayloadLength
		frame.state.Store(pageCacheReady)
	} else {
		c.readErrors++
		for !c.resetExtentLocked(load.frame) {
		}
	}
	frame.lock.Unlock()
	c.cond.Broadcast()
	c.mu.Unlock()
}

func (c *PageCache) recordAsyncReadBatch(count int) {
	c.mu.Lock()
	c.asyncReadBatches++
	if uint32(count) > c.largestReadBatch {
		c.largestReadBatch = uint32(count)
	}
	c.mu.Unlock()
}

// ReadBackend reports the active speculative-read engine without locking or
// performing I/O.
func (c *PageCache) ReadBackend() Backend {
	if c == nil {
		return BackendPortable
	}
	return Backend(c.readBackend.Load())
}

// Stats returns bounded residency, lease, I/O, eviction, and prefetch
// accounting without performing file I/O.
func (c *PageCache) Stats() PageCacheStats {
	c.mu.Lock()
	hits := c.cacheHitsBase.Load()
	for i := range c.pinSlots {
		hits += c.pinSlots[i].hits.Load()
	}
	stats := PageCacheStats{
		CapacityBytes:    uint64(c.frameCount) * uint64(c.options.PageSize),
		FrameSize:        uint32(c.options.MaxPageSize),
		Frames:           uint32(c.frameCount),
		PageReads:        c.pageReads,
		ReadBytes:        c.readBytes,
		Misses:           c.cacheMisses,
		Coalesced:        c.coalesced,
		ReadErrors:       c.readErrors,
		Prefetches:       c.prefetchQueued,
		PrefetchHits:     c.prefetchHits.Load(),
		Evictions:        c.evictions,
		PrefetchQueued:   c.prefetchQueued,
		PrefetchDropped:  c.prefetchDropped,
		CrossClassTakes:  c.blocks.crossClassTakes,
		QueueDepth:       uint64(len(c.prefetch)),
		ReadQueueDepth:   uint32(c.options.ReadQueueDepth),
		ReadBackend:      c.ReadBackend(),
		AsyncReadBatches: c.asyncReadBatches,
		LargestReadBatch: c.largestReadBatch,
	}
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if state == pageCacheTail {
			continue
		}
		frame.lock.Lock()
		state = frame.state.Load()
		if state == pageCacheTail {
			frame.lock.Unlock()
			continue
		}
		switch state {
		case pageCacheLoading:
			stats.LoadingFrames++
		case pageCacheReady:
			stats.ReadyFrames++
		}
		if state != pageCacheEmpty {
			stats.ResidentBytes += uint64(frame.length())
			stats.ReservedBytes += uint64(frame.reservationSpan) * uint64(c.options.PageSize)
		}
		if pins := c.framePinCount(i, frame); pins != 0 {
			stats.PinnedPages++
			stats.PinnedFrames++
			stats.Pins += uint64(pins)
		}
		hits += uint64(frame.hits.Load())
		frame.lock.Unlock()
	}
	stats.DirtyBytes = c.dirtyBytes
	stats.CacheHits = hits
	stats.Hits = hits
	c.mu.Unlock()
	return stats
}

// ReclaimClean evicts up to targetBytes of clean, unpinned cached extents and
// advises the kernel to release their physical backing pages (MADV_DONTNEED),
// returning the number of bytes reclaimed. Dirty, pinned, write-pinned, or
// loading frames are never touched, so ongoing transactions, checkpoint
// writes, and readers are unaffected. Cold (unreferenced) extents are evicted
// before hot (referenced) extents.
func (c *PageCache) ReclaimClean(targetBytes int64) int64 {
	if c == nil || targetBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0
	}
	reclaimed := c.reclaimCleanLocked(targetBytes)
	if reclaimed > 0 {
		c.cond.Broadcast()
	}
	return reclaimed
}

func (c *PageCache) reclaimCleanLocked(targetBytes int64) int64 {
	if targetBytes <= 0 || c.frameCount == 0 {
		return 0
	}
	pageSize := c.options.PageSize
	var reclaimed int64
	// Pass 0 evicts cold (unreferenced) frames without stripping referenced
	// bits from hot root/catalog/index frames. Pass 1 runs only if cold
	// eviction did not satisfy targetBytes, evicting remaining clean frames.
	for pass := 0; pass < 2 && reclaimed < targetBytes; pass++ {
		evictReferenced := pass == 1
		for scanned := 0; scanned < c.frameCount && reclaimed < targetBytes; {
			index := c.hand
			if index >= c.frameHigh {
				scanned += c.frameCount - index
				c.hand = 0
				continue
			}
			frame := c.residentFrame(index)
			step := 1
			if frame != nil && frame.state.Load() == uint32(pageCacheReady) {
				frame.lock.Lock()
				span := max(int(frame.reservationSpan), 1)
				if frame.state.Load() == uint32(pageCacheReady) &&
					frame.dirty == 0 &&
					!c.framePinned(index, frame) &&
					frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
					(evictReferenced || !frame.referenced.Load()) {
					if c.resetExtentLocked(index) {
						extentBytes := span * pageSize
						start := index * pageSize
						end := start + extentBytes
						if end <= len(c.arena) {
							reclaimArena(c.arena[start:end])
						}
						c.evictions++
						reclaimed += int64(extentBytes)
					}
				}
				frame.lock.Unlock()
				step = span
			}
			scanned += step
			c.hand = index + step
			if c.hand >= c.frameCount {
				c.hand = 0
			}
		}
	}
	return reclaimed
}

// ActiveBudgetBytes returns the cache's current active reservation ceiling in
// bytes. For an unshrunk cache this equals the full arena capacity.
func (c *PageCache) ActiveBudgetBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	budget := int64(c.maxActiveSlots) * int64(c.options.PageSize)
	c.mu.Unlock()
	return budget
}

// SetActiveBudgetGrower registers a callback invoked without holding c.mu
// whenever admitting a page would exceed a shrunk active ceiling. The callback
// may re-acquire quota from a shared page-cache budget and call
// GrowActiveBudget before returning.
func (c *PageCache) SetActiveBudgetGrower(
	grow func(minBytes, maxBytes int64, force bool) int64,
) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.budgetGrower = grow
	c.mu.Unlock()
}

// ShrinkActiveBudget lowers the active reservation ceiling to at most
// targetBytes (rounded up to whole pages and clamped to [max(MaxPageSize,
// DirtyReservedBytes), arenaCapacity]). Any clean unpinned extents still above
// the lowered ceiling are evicted and MADV_DONTNEED-reclaimed immediately.
// Returns (0, false) once Close has started.
func (c *PageCache) ShrinkActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, false
	}
	pageSize := int64(c.options.PageSize)
	if targetBytes < 0 {
		targetBytes = 0
	} else if rem := targetBytes % pageSize; rem != 0 {
		targetBytes += pageSize - rem
	}
	minBytes := max(int64(c.options.MaxPageSize), int64(c.dirtyReservedBytes))
	arenaBytes := int64(c.frameCount) * pageSize
	effective := min(max(targetBytes, minBytes), arenaBytes)
	targetSlots := int(effective / pageSize)
	if targetSlots < c.maxActiveSlots {
		c.maxActiveSlots = targetSlots
	}
	if c.reservedSlots > c.maxActiveSlots {
		excessBytes := int64(c.reservedSlots-c.maxActiveSlots) * pageSize
		if c.reclaimCleanLocked(excessBytes) > 0 {
			c.cond.Broadcast()
		}
	}
	return int64(c.maxActiveSlots) * pageSize, true
}

// GrowActiveBudget raises the active reservation ceiling up to targetBytes
// (rounded down to whole pages and clamped to arenaCapacity). Returns
// (0, false) once Close has started.
func (c *PageCache) GrowActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, false
	}
	pageSize := int64(c.options.PageSize)
	arenaBytes := int64(c.frameCount) * pageSize
	effective := min(max(targetBytes, 0), arenaBytes)
	targetSlots := int(effective / pageSize)
	if targetSlots > c.maxActiveSlots {
		c.maxActiveSlots = targetSlots
		c.cond.Broadcast()
	}
	return int64(c.maxActiveSlots) * pageSize, true
}

// DirtyCapacityAvailable reports the bytes of the fixed frame arena not
// currently held by pages awaiting their durability fence. It is the one
// question the writer asks before every mutation, and it is answered from a
// maintained counter under a single lock rather than by walking the arena, so
// its cost does not grow with the configured cache size.
func (c *PageCache) DirtyCapacityAvailable() uint64 {
	if c == nil {
		return 0
	}
	// Widen before multiplying: on a 32-bit build the frame count times the page
	// size overflows int well before it overflows the byte counter it feeds.
	capacity := uint64(c.frameCount) * uint64(c.options.PageSize)
	c.mu.Lock()
	dirty := c.dirtyReservedBytes
	c.mu.Unlock()
	if dirty >= capacity {
		return 0
	}
	return capacity - dirty
}

// DirtyReservedBytes reports the frame-arena bytes currently held by dirty
// pages. It reads the maintained reservation counter without scanning frames.
func (c *PageCache) DirtyReservedBytes() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	dirty := c.dirtyReservedBytes
	c.mu.Unlock()
	return dirty
}

// DirtyWindow reports the frame-arena bytes held by dirty pages and the arena
// capacity they are drawn from, read together under one lock.
func (c *PageCache) DirtyWindow() (dirty, capacity uint64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirtyReservedBytes, uint64(c.frameCount) * uint64(c.options.PageSize)
}

// Close stops admission and prefetch, then releases the fixed arena. If a
// caller still owns a lease, Close returns ErrPageCachePinned without releasing
// the arena; release those leases and call Close again.
func (c *PageCache) Close() error {
	return c.closeWithPolicy(false)
}

// CloseDiscard stops admission and prefetch, then directly unmaps the fixed
// arena without clearing resident pages or returning it to the idle pool.
// Callers may use it only for doomed caches whose backing files are detached
// and about to be removed. If a caller still owns a lease, CloseDiscard
// returns ErrPageCachePinned without releasing the arena.
func (c *PageCache) CloseDiscard() error {
	return c.closeWithPolicy(true)
}

func (c *PageCache) closeWithPolicy(discard bool) error {
	if c == nil {
		return nil
	}
	c.closing.Store(true)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if c.prefetch != nil {
		c.prefetchCloseOnce.Do(func() { close(c.prefetch) })
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	c.workers.Wait()

	c.mu.Lock()
	for c.activeLoads != 0 {
		c.cond.Wait()
	}
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil {
			continue
		}
		if state := frame.state.Load(); state == pageCacheTail || state == pageCacheEmpty {
			continue
		}
		frame.lock.Lock()
		// Absorb transient lock-free validations before reporting pinned:
		// they always abort and balance within nanoseconds.
		c.drainFramePins(i, frame)
		pinned := c.framePinned(i, frame)
		frame.lock.Unlock()
		if pinned {
			c.mu.Unlock()
			return ErrPageCachePinned
		}
	}
	arena := c.arena
	c.arena = nil
	for i := range c.frameHigh {
		frame := c.residentFrame(i)
		if frame == nil {
			continue
		}
		if frame.state.Load() == pageCacheEmpty {
			continue
		}
		frame.lock.Lock()
		c.cacheHitsBase.Add(uint64(frame.hits.Load()))
		storeFrameKey(frame, pageCacheKey{})
		frame.dirty = 0
		frame.hits.Store(0)
		frame.payloadLength = 0
		frame.reservationSpan = 0
		frame.pins.Store(0)
		frame.state.Store(pageCacheEmpty)
		frame.dirtyPosition = 0
		frame.referenced.Store(false)
		frame.flags.Store(0)
		frame.lock.Unlock()
	}
	for i := range c.table {
		c.table[i].Store(cacheTableEmpty)
	}
	clear(c.stripeBlocks)
	c.spareStripes = nil
	c.tombs = 0
	c.tableLive = 0
	c.s3 = pageCacheS3State{}
	c.reservedSlots = 0
	c.dirtyBytes = 0
	c.dirtyReservedBytes = 0
	clear(c.dirtyZoneSlots)
	c.dirtyFreeZones = c.fullZones
	c.resetOpenZonesLocked()
	c.unfencedExtents = 0
	c.unfencedValuePages = 0
	clear(c.dirtyFrames)
	c.dirtyFrames = c.dirtyFrames[:0]
	c.closed = true
	c.mu.Unlock()
	var err error
	if discard {
		err = releaseArenaDirectUnmap(arena)
	} else {
		err = releaseArena(arena)
	}
	if err != nil {
		return fmt.Errorf("vibedb: release Store page cache: %w", err)
	}
	return nil
}
