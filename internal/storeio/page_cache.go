package storeio

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/coremesh"
)

const defaultPrefetchQueue = 64

const defaultReadConcurrency = 4

const pageCacheEvictionScanZones = 64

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
	prefetch          *coremesh.MPSC[PageRef]
	prefetchWake      chan struct{}
	prefetchStop      chan struct{}
	prefetchClosed    atomic.Bool
	prefetchPopMu     sync.Mutex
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

	_ [64]byte
	// pinContended latches true once uncontended slot probing observes
	// concurrent overlap so multi-core callers go straight to the P-local
	// shard pool without bouncing pinSlots[0].
	pinContended   atomic.Bool
	unpooledMisses atomic.Uint32
	_              [120]byte
	pinSlots       [pageCacheShards]pageCachePinSlot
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

// Stats returns bounded residency, lease, I/O, eviction, and prefetch
// accounting without performing file I/O.
func (c *PageCache) Stats() PageCacheStats {
	c.mu.Lock()
	hits := c.cacheHitsBase.Load()
	for i := range c.pinSlots {
		hits += c.pinSlots[i].hits.Load()
	}
	var queueDepth uint64
	if c.prefetch != nil {
		queueDepth = uint64(c.prefetch.Len())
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
		QueueDepth:       queueDepth,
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
		c.prefetchClosed.Store(true)
		c.prefetchCloseOnce.Do(func() {
			if c.prefetchStop != nil {
				close(c.prefetchStop)
			}
		})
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
		frame.storeKey(pageCacheKey{})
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
