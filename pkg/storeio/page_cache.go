package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibemem/pagecache"
)

const (
	defaultPrefetchQueue    = 64
	defaultReadConcurrency  = 4
	frameBlockSize          = 256
	UnfencedDirtyGeneration = pagecache.UnfencedDirtyGeneration

	pageCacheFrameCompactKeyChecked = uint32(1)
)

var (
	// ErrPageCacheClosed reports use after Close has started.
	ErrPageCacheClosed = errors.New("vibedb: Store page cache is closed")
	// ErrPageCachePinned reports that no clean, unpinned contiguous slot span
	// can admit the requested extent.
	ErrPageCachePinned = errors.New("vibedb: no clean unpinned Store page-cache extent is available")
	// ErrPageCacheReference reports a malformed or physically unordered page
	// reference before any file I/O is attempted.
	ErrPageCacheReference = errors.New("vibedb: invalid Store page cache reference")
	// ErrPageLeaseClosed reports a read or release against a page lease that has
	// already been closed.
	ErrPageLeaseClosed = errors.New("vibedb: Store page lease already closed")
	// ErrCanonicalPageBusy reports that a stable-reference materialization
	// target is absent, loading, dirty, or pinned.
	ErrCanonicalPageBusy = errors.New("vibedb: canonical Store page is not exclusively writable")
	// ErrCanonicalPageChanged reports that the resident page no longer equals
	// the before-image used to construct a materialization transaction.
	ErrCanonicalPageChanged = errors.New("vibedb: canonical Store page changed during materialization")
)

// PageCacheOptions fixes cache residency and every explicit prefetch bound.
type PageCacheOptions struct {
	Validate        func([]byte, PageRef) error
	ValidateLoaded  func(PageHeader, []byte, PageRef) error
	PageSize        int
	MaxPageSize     int
	ResidentBytes   int64
	StoreID         [16]byte
	PrefetchQueue   int
	ReadConcurrency int
	ReadQueueDepth  int
	Backend         Backend
}

func (o PageCacheOptions) normalized() (PageCacheOptions, int, error) {
	if o.PageSize == 0 {
		o.PageSize = defaultBufferSize
	}
	if o.StoreID == ([16]byte{}) || o.PageSize < 0 || uint64(o.PageSize) > uint64(^uint32(0)) || !validPhysicalPageSize(uint32(o.PageSize)) {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: Store id or page size", ErrPageCacheReference)
	}
	if o.MaxPageSize == 0 {
		o.MaxPageSize = o.PageSize
	}
	if o.MaxPageSize < o.PageSize || uint64(o.MaxPageSize) > uint64(^uint32(0)) || !validPhysicalPageSize(uint32(o.MaxPageSize)) || o.MaxPageSize%o.PageSize != 0 {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: maximum page size", ErrPageCacheReference)
	}
	if o.ResidentBytes < int64(o.MaxPageSize) {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: resident budget %d is smaller than one %d-byte page", ErrPageCacheReference, o.ResidentBytes, o.MaxPageSize)
	}
	slots64 := o.ResidentBytes / int64(o.PageSize)
	const maxInt = int64(^uint(0) >> 1)
	if slots64 <= 0 || slots64 > maxInt/int64(o.PageSize) || slots64 > maxInt/2 {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: resident budget overflows address space", ErrPageCacheReference)
	}
	if o.PrefetchQueue == 0 {
		o.PrefetchQueue = defaultPrefetchQueue
	}
	if o.ReadConcurrency == 0 {
		o.ReadConcurrency = defaultReadConcurrency
	}
	if o.ReadQueueDepth == 0 {
		o.ReadQueueDepth = o.PrefetchQueue
	}
	for _, bound := range []struct {
		v    int
		name string
	}{{o.PrefetchQueue, "prefetch queue"}, {o.ReadConcurrency, "read concurrency"}, {o.ReadQueueDepth, "read queue depth"}} {
		if bound.v < 1 || bound.v > maxDeviceQueueDepth {
			return PageCacheOptions{}, 0, fmt.Errorf("%w: %s %d", ErrPageCacheReference, bound.name, bound.v)
		}
	}
	if o.Backend > BackendIOUring {
		return PageCacheOptions{}, 0, fmt.Errorf("%w: read backend %d", ErrPageCacheReference, o.Backend)
	}
	o.ResidentBytes = slots64 * int64(o.PageSize)
	return o, int(slots64), nil
}

// PageCacheDirtyPlacement is one consistent view of the dirty set's placement.
type PageCacheDirtyPlacement struct {
	FreeZones          int
	UnfencedExtents    int
	UnfencedValuePages int
}

// PageCacheStats reports bounded residency, lease, I/O, eviction, and prefetch
// accounting without performing file I/O.
type PageCacheStats struct {
	CapacityBytes    uint64
	ResidentBytes    uint64
	ReservedBytes    uint64
	FrameSize        uint32
	Frames           uint32
	ReadyFrames      uint32
	LoadingFrames    uint32
	FailedFrames     uint32
	PinnedFrames     uint32
	Pins             uint64
	Hits             uint64
	Misses           uint64
	Coalesced        uint64
	ReadErrors       uint64
	Prefetches       uint64
	PinnedPages      uint64
	DirtyBytes       uint64
	PageReads        uint64
	ReadBytes        uint64
	CacheHits        uint64
	PrefetchHits     uint64
	Evictions        uint64
	PrefetchQueued   uint64
	PrefetchDropped  uint64
	CrossClassTakes  uint64
	QueueDepth       uint64
	ReadQueueDepth   uint32
	ReadBackend      Backend
	AsyncReadBatches uint64
	LargestReadBatch uint32
}

// pageCacheFrame tracks per-frame compact-stripe admission metadata beside
// vibemem/pagecache's frame directory.
type pageCacheFrame struct {
	epoch atomic.Uint64
	flags atomic.Uint32
}

type pageCacheFrameBlock [frameBlockSize]pageCacheFrame
type pageCacheStripeBlock [frameBlockSize]atomic.Pointer[compactStripeHeaderCacheEntry]

// PageCache adapts github.com/thesyncim/vibemem/pagecache to Store's PageRef,
// PageHeader, compact-stripe sidecar, and io_uring prefetch contracts.
type PageCache struct {
	inner         *pagecache.Cache
	file          *os.File
	options       PageCacheOptions
	dataStart     uint64
	pageSizeMask  uint64
	pageSizeShift uint8
	frameCount    int
	firstFrames   []pageCacheFrame
	frameBlocks   []atomic.Pointer[pageCacheFrameBlock]
	stripeBlocks  []atomic.Pointer[pageCacheStripeBlock]
	spareLock     sync.Mutex
	spareStripes  []*compactStripeHeaderCacheEntry
}

// NewPageCache constructs a PageCache backed by vibemem/pagecache.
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
	c := &PageCache{
		file:          file,
		options:       normalized,
		dataStart:     layout.DataStart,
		pageSizeMask:  uint64(normalized.PageSize - 1),
		pageSizeShift: uint8(bits.TrailingZeros32(uint32(normalized.PageSize))),
		frameCount:    slotCount,
	}
	firstLen := min(slotCount, frameBlockSize)
	c.firstFrames = make([]pageCacheFrame, firstLen)
	blockCount := (slotCount + frameBlockSize - 1) / frameBlockSize
	if blockCount > 1 {
		c.frameBlocks = make([]atomic.Pointer[pageCacheFrameBlock], blockCount-1)
	}
	c.stripeBlocks = make([]atomic.Pointer[pageCacheStripeBlock], blockCount)

	pcOpts := pagecache.Options{
		PageSize:           normalized.PageSize,
		MaxPageSize:        normalized.MaxPageSize,
		ResidentBytes:      normalized.ResidentBytes,
		DataStart:          layout.DataStart,
		PrefetchQueue:      normalized.PrefetchQueue,
		ReadConcurrency:    normalized.ReadConcurrency,
		ReadQueueDepth:     normalized.ReadQueueDepth,
		RequireAsyncReader: normalized.Backend == BackendIOUring,
		SingleQuantumKind:  uint16(PageOverflow),
		PayloadOffset:      PageHeaderSize,
		TrailerSize:        PageTrailerSize,
		ValidateKey:        c.validateRefKey,
		ValidateLoaded: func(key pagecache.Key, page []byte) (int, error) {
			ref := keyToRef(key)
			header, payload, openErr := OpenPage(page)
			if openErr != nil {
				return 0, openErr
			}
			if !header.matches(normalized.StoreID, ref) {
				return 0, fmt.Errorf("%w: page identity does not match reference", ErrPageCacheReference)
			}
			if normalized.ValidateLoaded != nil {
				if vErr := normalized.ValidateLoaded(header, payload, ref); vErr != nil {
					return 0, vErr
				}
			} else if normalized.Validate != nil {
				if vErr := normalized.Validate(page, ref); vErr != nil {
					return 0, vErr
				}
			}
			return int(header.PayloadLength), nil
		},
	}
	if normalized.Backend != BackendPortable {
		pcOpts.AsyncReader = &ringAsyncReader{file: file}
	}
	inner, err := pagecache.New(file, pcOpts)
	if err != nil {
		return nil, wrapPageCacheErr(err)
	}
	c.inner = inner
	return c, nil
}

func (c *PageCache) frameAt(i int) *pageCacheFrame {
	u := uint(i)
	if u < frameBlockSize {
		return &c.firstFrames[u]
	}
	slot := &c.frameBlocks[(u>>8)-1]
	b := slot.Load()
	if b == nil {
		b = new(pageCacheFrameBlock)
		if !slot.CompareAndSwap(nil, b) {
			b = slot.Load()
		}
	}
	return &b[u&255]
}

func (c *PageCache) stripeAt(i int) *compactStripeHeaderCacheEntry {
	u := uint(i)
	if b := c.stripeBlocks[u>>8].Load(); b != nil {
		return b[u&255].Load()
	}
	return nil
}

func (c *PageCache) takeStripe() *compactStripeHeaderCacheEntry {
	if c.spareLock.TryLock() {
		defer c.spareLock.Unlock()
		if n := len(c.spareStripes); n != 0 {
			e := c.spareStripes[n-1]
			c.spareStripes = c.spareStripes[:n-1]
			return e
		}
	}
	return new(compactStripeHeaderCacheEntry)
}

func (c *PageCache) returnStripe(e *compactStripeHeaderCacheEntry) {
	c.spareLock.Lock()
	c.spareStripes = append(c.spareStripes, e)
	c.spareLock.Unlock()
}

func (c *PageCache) keepStripe(i int, e *compactStripeHeaderCacheEntry) {
	u := uint(i)
	slot := &c.stripeBlocks[u>>8]
	b := slot.Load()
	if b == nil {
		b = new(pageCacheStripeBlock)
		if !slot.CompareAndSwap(nil, b) {
			b = slot.Load()
		}
	}
	entry := &b[u&255]
	old := entry.Load()
	if old != nil && old.epoch == e.epoch || !entry.CompareAndSwap(old, e) {
		c.returnStripe(e)
	}
}

func (c *PageCache) dropStripe(i int) {
	if c.stripeAt(i) == nil {
		return
	}
	u := uint(i)
	b := c.stripeBlocks[u>>8].Load()
	if e := b[u&255].Swap(nil); e != nil {
		c.returnStripe(e)
	}
}

func (c *PageCache) syncFrameMeta(index int, epoch uint64) {
	frame := c.frameAt(index)
	old := frame.epoch.Load()
	if old == epoch {
		return
	}
	if frame.epoch.CompareAndSwap(old, epoch) {
		frame.flags.Store(0)
		c.dropStripe(index)
	}
}

func (c *PageCache) clearFrameCompactMeta(index int) {
	if index < 0 || index >= c.frameCount {
		return
	}
	c.frameAt(index).flags.And(^uint32(pageCacheFrameCompactKeyChecked))
	c.dropStripe(index)
}

func refToKey(ref PageRef) pagecache.Key {
	return pagecache.Key{
		Offset:     ref.Offset,
		LogicalID:  ref.LogicalID,
		Generation: ref.Generation,
		Length:     ref.Length,
		Kind:       uint16(ref.Kind),
	}
}

func keyToRef(key pagecache.Key) PageRef {
	return PageRef{
		Offset:     key.Offset,
		LogicalID:  key.LogicalID,
		Generation: key.Generation,
		Length:     key.Length,
		Kind:       PageKind(key.Kind),
	}
}

func wrapPageCacheErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, pagecache.ErrClosed):
		return ErrPageCacheClosed
	case errors.Is(err, pagecache.ErrPinned):
		return fmt.Errorf("%w: %v", ErrPageCachePinned, err)
	case errors.Is(err, pagecache.ErrInvalidRef):
		return fmt.Errorf("%w: %v", ErrPageCacheReference, err)
	case errors.Is(err, pagecache.ErrLeaseClosed):
		return ErrPageLeaseClosed
	case errors.Is(err, pagecache.ErrCanonicalBusy):
		return ErrCanonicalPageBusy
	case errors.Is(err, pagecache.ErrCanonicalChanged):
		return ErrCanonicalPageChanged
	default:
		return err
	}
}

func (c *PageCache) validateRefKey(key pagecache.Key) bool {
	ref := keyToRef(key)
	pageSize := uint64(c.options.PageSize)
	length := uint64(ref.Length)
	return length >= pageSize && length <= uint64(c.options.MaxPageSize) &&
		validPageExtentSize(ref.Kind, ref.Length) && length&c.pageSizeMask == 0 &&
		(ref.Length == uint32(c.options.PageSize) ||
			ref.Kind == PageOverflow || ref.Kind == PagePrimaryCatalog ||
			ref.Kind == PagePrimaryLocator ||
			ref.Kind == PageTabletRoute || ref.Kind == PagePrimaryAnchor ||
			ref.Kind == PagePrimaryLeaf || ref.Kind == PagePrimaryExactLeaf ||
			ref.Kind == PagePrimaryExactCatalog ||
			ref.Kind == PagePrimaryExactPack ||
			ref.Kind == PagePrimaryExactInventory) &&
		validPageKind(ref.Kind) &&
		ref.LogicalID != 0 &&
		ref.Generation != 0 &&
		ref.Offset >= c.dataStart && ref.Offset&c.pageSizeMask == 0 &&
		ref.Offset <= uint64(^uint64(0)>>1)-length
}

func (c *PageCache) validateRef(ref PageRef) (pagecache.Key, error) {
	key := refToKey(ref)
	if !c.validateRefKey(key) {
		return pagecache.Key{}, fmt.Errorf("%w: offset, identity, kind, or length", ErrPageCacheReference)
	}
	return key, nil
}

type pageCacheKey struct {
	offset     uint64
	logicalID  uint64
	generation uint64
	length     uint32
	kind       PageKind
}

// PageLease pins one validated frame. Single-owner; do not copy after first use.
type PageLease struct {
	cache         *PageCache
	inner         pagecache.Lease
	frame         int
	key           pageCacheKey
	page          []byte
	payloadLength uint32
}

// Header returns the immutable identity of the leased page.
func (l *PageLease) Header() PageHeader {
	if l == nil || l.cache == nil {
		return PageHeader{}
	}
	if l.cache.inner == nil {
		return PageHeader{
			StoreID:       l.cache.options.StoreID,
			Generation:    l.key.generation,
			LogicalID:     l.key.logicalID,
			PageSize:      l.key.length,
			PayloadLength: l.payloadLength,
			Kind:          l.key.kind,
		}
	}
	key := l.inner.Key()
	return PageHeader{
		StoreID:       l.cache.options.StoreID,
		Generation:    key.Generation,
		LogicalID:     key.LogicalID,
		PageSize:      key.Length,
		PayloadLength: uint32(len(l.inner.Payload())),
		Kind:          PageKind(key.Kind),
	}
}

// Payload returns a capacity-clipped view of the validated page payload.
func (l *PageLease) Payload() []byte {
	if l == nil || l.cache == nil {
		return nil
	}
	if l.cache.inner == nil {
		end := PageHeaderSize + int(l.payloadLength)
		return l.page[PageHeaderSize:end:end]
	}
	return l.inner.Payload()
}

// Page returns the complete capacity-clipped common page.
func (l *PageLease) Page() []byte {
	if l == nil || l.cache == nil {
		return nil
	}
	if l.cache.inner == nil {
		return l.page
	}
	return l.inner.Page()
}

// Release unpins the frame. Idempotent for one PageLease value.
func (l *PageLease) Release() {
	if l == nil || l.cache == nil {
		return
	}
	l.inner.Release()
	l.cache = nil
	l.frame = -1
}

// Close releases one lease and diagnoses a repeated close.
func (l *PageLease) Close() error {
	if l == nil || l.cache == nil {
		return ErrPageLeaseClosed
	}
	l.Release()
	return nil
}

// Acquire returns a lease over ref.
func (c *PageCache) Acquire(ref PageRef) (PageLease, error) {
	if c == nil || c.inner == nil {
		return PageLease{}, ErrPageCacheClosed
	}
	lease, err := c.inner.Acquire(refToKey(ref))
	if err != nil {
		return PageLease{}, wrapPageCacheErr(err)
	}
	idx := lease.FrameIndex()
	c.syncFrameMeta(idx, lease.Epoch())
	return PageLease{cache: c, inner: lease, frame: idx}, nil
}

func (c *PageCache) acquireFrameHinted(ref PageRef, hint *pageCacheFrameHint) (PageLease, error) {
	if c == nil || c.inner == nil {
		return PageLease{}, ErrPageCacheClosed
	}
	lease, err := c.inner.AcquireHinted(refToKey(ref), hint)
	if err != nil {
		return PageLease{}, wrapPageCacheErr(err)
	}
	idx := lease.FrameIndex()
	c.syncFrameMeta(idx, lease.Epoch())
	return PageLease{cache: c, inner: lease, frame: idx}, nil
}

// ReadInto copies one validated page payload into dst with zero allocations.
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

// ReservationBytes returns the cache-arena bytes a whole logical extent owns.
func (c *PageCache) ReservationBytes(length uint32) uint64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.ReservationBytes(length)
}

// Invalidate removes one clean, unpinned admitted reference.
func (c *PageCache) Invalidate(ref PageRef) bool {
	if c == nil || c.inner == nil {
		return false
	}
	return c.inner.Invalidate(refToKey(ref))
}

// Prefetch queues refs for speculative loading.
func (c *PageCache) Prefetch(refs []PageRef) (int, error) {
	if c == nil || c.inner == nil {
		return 0, ErrPageCacheClosed
	}
	keys := make([]pagecache.Key, len(refs))
	for i, ref := range refs {
		keys[i] = refToKey(ref)
	}
	n, err := c.inner.Prefetch(keys)
	return n, wrapPageCacheErr(err)
}

// ReadBackend reports the active speculative-read backend.
func (c *PageCache) ReadBackend() Backend {
	if c == nil || c.inner == nil {
		return BackendPortable
	}
	if c.inner.ReadBackend() == pagecache.BackendNative {
		return BackendIOUring
	}
	return BackendPortable
}

// Stats returns bounded residency, lease, I/O, eviction, and prefetch accounting.
func (c *PageCache) Stats() PageCacheStats {
	if c == nil || c.inner == nil {
		return PageCacheStats{}
	}
	s := c.inner.Stats()
	return PageCacheStats{
		CapacityBytes:    s.CapacityBytes,
		ResidentBytes:    s.ResidentBytes,
		ReservedBytes:    s.ReservedBytes,
		FrameSize:        s.FrameSize,
		Frames:           s.Frames,
		ReadyFrames:      s.ReadyFrames,
		LoadingFrames:    s.LoadingFrames,
		PinnedFrames:     s.PinnedFrames,
		Pins:             s.Pins,
		Hits:             s.Hits,
		Misses:           s.Misses,
		Coalesced:        s.Coalesced,
		ReadErrors:       s.ReadErrors,
		Prefetches:       s.Prefetches,
		PinnedPages:      s.PinnedPages,
		DirtyBytes:       s.DirtyBytes,
		PageReads:        s.PageReads,
		ReadBytes:        s.ReadBytes,
		CacheHits:        s.Hits,
		PrefetchHits:     s.PrefetchHits,
		Evictions:        s.Evictions,
		PrefetchQueued:   s.PrefetchQueued,
		PrefetchDropped:  s.PrefetchDropped,
		CrossClassTakes:  s.CrossClassTakes,
		QueueDepth:       s.QueueDepth,
		ReadQueueDepth:   uint32(c.options.ReadQueueDepth),
		ReadBackend:      c.ReadBackend(),
		AsyncReadBatches: s.AsyncReadBatches,
		LargestReadBatch: s.LargestReadBatch,
	}
}

func (c *PageCache) DirtyCapacityAvailable() uint64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.DirtyCapacityAvailable()
}

func (c *PageCache) DirtyReservedBytes() uint64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.DirtyReservedBytes()
}

func (c *PageCache) DirtyWindow() (dirty, capacity uint64) {
	if c == nil || c.inner == nil {
		return 0, 0
	}
	return c.inner.DirtyWindow()
}

func (c *PageCache) DirtyPlacement() PageCacheDirtyPlacement {
	if c == nil || c.inner == nil {
		return PageCacheDirtyPlacement{}
	}
	p := c.inner.DirtyPlacement()
	return PageCacheDirtyPlacement{
		FreeZones:          p.FreeZones,
		UnfencedExtents:    p.UnfencedExtents,
		UnfencedValuePages: p.UnfencedValuePages,
	}
}

func (c *PageCache) ReclaimClean(targetBytes int64) int64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.ReclaimClean(targetBytes)
}

func (c *PageCache) ActiveBudgetBytes() int64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.ActiveBudgetBytes()
}

func (c *PageCache) SetActiveBudgetGrower(grow func(minBytes, maxBytes int64, force bool) int64) {
	if c == nil || c.inner == nil {
		return
	}
	c.inner.SetActiveBudgetGrower(grow)
}

func (c *PageCache) ShrinkActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil || c.inner == nil {
		return 0, false
	}
	return c.inner.ShrinkActiveBudget(targetBytes)
}

func (c *PageCache) GrowActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil || c.inner == nil {
		return 0, false
	}
	return c.inner.GrowActiveBudget(targetBytes)
}

func (c *PageCache) admitDirtyChecked(ref PageRef, src []byte, dirtyGeneration uint64, bufferedOwned bool) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	if _, err := c.validateRef(ref); err != nil || dirtyGeneration == 0 || dirtyGeneration < ref.Generation || len(src) < int(ref.Length) {
		return fmt.Errorf("%w: dirty page reference, generation, or bytes", ErrPageCacheReference)
	}
	src = src[:int(ref.Length)]
	header, _, err := OpenPage(src)
	if err != nil {
		return err
	}
	if !header.matches(c.options.StoreID, ref) {
		return fmt.Errorf("%w: dirty page identity does not match reference", ErrPageCacheReference)
	}
	return wrapPageCacheErr(c.inner.AdmitDirtyTrusted(refToKey(ref), src, dirtyGeneration, int(header.PayloadLength), bufferedOwned))
}

func (c *PageCache) AdmitDirty(ref PageRef, src []byte, dirtyGeneration uint64) error {
	return c.admitDirtyChecked(ref, src, dirtyGeneration, false)
}

func (c *PageCache) AdmitBufferedDirty(ref PageRef, src []byte, dirtyGeneration uint64) error {
	return c.admitDirtyChecked(ref, src, dirtyGeneration, true)
}

func (c *PageCache) admitDirtyTrusted(ref PageRef, src []byte, dirtyGeneration uint64, header PageHeader) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	if !header.matches(c.options.StoreID, ref) {
		return fmt.Errorf("%w: dirty page identity does not match reference", ErrPageCacheReference)
	}
	return wrapPageCacheErr(c.inner.AdmitDirtyTrusted(refToKey(ref), src, dirtyGeneration, int(header.PayloadLength), false))
}

func (c *PageCache) reserveDirtyFrame(ref PageRef, dirtyGeneration uint64) (int, []byte, error) {
	if c == nil || c.inner == nil {
		return 0, nil, ErrPageCacheClosed
	}
	idx, buf, err := c.inner.ReserveDirty(refToKey(ref), dirtyGeneration)
	return idx, buf, wrapPageCacheErr(err)
}

func (c *PageCache) dirtyReservationRefusal(length uint32, generation uint64) error {
	if c == nil || c.inner == nil {
		return ErrPageCachePinned
	}
	err := c.inner.DirtyReservationRefusal(length, generation)
	if err == nil {
		return nil
	}
	msg := strings.NewReplacer(
		fmt.Sprintf("generation %d holds ", generation),
		fmt.Sprintf("generation %d's own transaction holds ", generation),
		"other dirty hold ",
		"frames awaiting a checkpoint hold ",
		" unfenced)",
		" of them buffered writes no checkpoint has copied yet)",
	).Replace(err.Error())
	return fmt.Errorf("%w: %s", ErrPageCachePinned, msg)
}

func (c *PageCache) sealDirtyFrame(index int, ref PageRef, dirtyGeneration uint64, header PageHeader, _ []byte) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	if !header.matches(c.options.StoreID, ref) {
		return fmt.Errorf("%w: dirty page identity does not match reservation", ErrPageCacheReference)
	}
	return wrapPageCacheErr(c.inner.SealDirty(index, refToKey(ref), dirtyGeneration, int(header.PayloadLength)))
}

func (c *PageCache) releaseFrameWrite(write Write, generation uint64) {
	if c == nil || c.inner == nil || !write.frameNative() {
		return
	}
	index := int(write.frameIndex)
	locked, err := c.inner.LockFrameWrite(
		index, uint64(write.Offset), write.Length, uint16(write.kind), false, nil,
	)
	if !locked || err != nil {
		return
	}
	page := c.inner.ExtentBytes(index, write.Length)
	var logicalID uint64
	if len(page) >= PageHeaderSize {
		logicalID = binary.LittleEndian.Uint64(page[32:40])
	}
	c.inner.UnlockFrameWrite(index)
	if logicalID == 0 {
		return
	}
	c.inner.ReleaseWritePin(pagecache.Key{
		Offset:     uint64(write.Offset),
		LogicalID:  logicalID,
		Generation: generation,
		Length:     write.Length,
		Kind:       uint16(write.kind),
	})
}

func (c *PageCache) MarkDurable(generation uint64) {
	if c == nil || c.inner == nil {
		return
	}
	c.inner.MarkDurable(generation)
}

func (c *PageCache) MarkUnreachable(refs []PageRef) {
	if c == nil || c.inner == nil || len(refs) == 0 {
		return
	}
	keys := make([]pagecache.Key, len(refs))
	for i, ref := range refs {
		keys[i] = refToKey(ref)
	}
	c.inner.MarkUnreachable(keys)
}

func (c *PageCache) DiscardDirty(generation uint64) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	return wrapPageCacheErr(c.inner.DiscardDirty(generation))
}

func (c *PageCache) ReplaceCanonicalDirty(ref PageRef, before, after []byte, dirtyGeneration uint64) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	err := c.inner.ReplaceCanonicalDirty(refToKey(ref), before, after, dirtyGeneration)
	if err == nil {
		c.clearAllCompactMeta()
	}
	return wrapPageCacheErr(err)
}

func (c *PageCache) RestoreCanonicalDirty(ref PageRef, before, after []byte, dirtyGeneration uint64) error {
	if c == nil || c.inner == nil {
		return ErrPageCacheClosed
	}
	err := c.inner.RestoreCanonicalDirty(refToKey(ref), before, after, dirtyGeneration)
	if err == nil {
		c.clearAllCompactMeta()
	}
	return wrapPageCacheErr(err)
}

func (c *PageCache) ReplaceLeasedCanonicalDirty(
	lease *PageLease,
	from, to PageRef,
	valueOffset uint32,
	before, after []byte,
	dirtyGeneration uint64,
) (uint64, error) {
	if c == nil || c.inner == nil || lease == nil || lease.cache != c {
		return 0, ErrCanonicalPageBusy
	}
	prev, err := c.inner.ReplaceLeasedCanonicalDirty(
		&lease.inner, refToKey(from), refToKey(to), valueOffset, before, after, dirtyGeneration,
	)
	if err == nil {
		c.clearFrameCompactMeta(lease.frame)
	}
	return prev, wrapPageCacheErr(err)
}

func (c *PageCache) clearAllCompactMeta() {
	for i := range c.frameCount {
		c.clearFrameCompactMeta(i)
	}
}

func (c *PageCache) extentBytes(index int, length uint32) []byte {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.ExtentBytes(index, length)
}

func (c *PageCache) Close() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return wrapPageCacheErr(c.inner.Close())
}

func (c *PageCache) CloseDiscard() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return wrapPageCacheErr(c.inner.CloseDiscard())
}
