package memlife

import (
	"errors"
	"sync"
	"sync/atomic"
)

var (
	// ErrClosed is returned when operating on a closed Arena or Region.
	ErrClosed = errors.New("memlife: region or arena closed")
	// ErrDoubleFree is returned by strict Release on an already-released Region
	// or by Unpin when the pin count is already zero.
	ErrDoubleFree = errors.New("memlife: double free")
	// ErrUseAfterClose is returned when accessing Bytes or Pin after close.
	ErrUseAfterClose = errors.New("memlife: use after close")
	// ErrPinned is returned when attempting to close or reset memory with active pins.
	ErrPinned = errors.New("memlife: region or arena is pinned")
	// ErrInvalidSize is returned for negative sizes or sizes exceeding arena capacity.
	ErrInvalidSize = errors.New("memlife: invalid allocation size")
	// ErrBackendClosed is returned when allocating from a closed Backend.
	ErrBackendClosed = errors.New("memlife: backend closed")
)

// Backend defines the pluggable allocator interface for off-heap or arena-backed
// memory. A future jemalloc (or other native arena) backend implements Backend
// without requiring changes to callers or losing strict ownership tracking.
type Backend interface {
	// Name identifies the allocator implementation (e.g. "heap", "mmap", "jemalloc").
	Name() string
	// Alloc allocates an owned Region of size bytes charged to tag.
	Alloc(size int, tag Tag) (*Region, error)
	// NewArena allocates a fixed-capacity bump/resettable Arena charged to tag.
	NewArena(tag Tag, capBytes int) (Arena, error)
	// Close releases any backend-global resources. Idempotent.
	Close() error
}

// Arena owns a bounded backing block from which sub-regions are carved.
// All allocated Regions must be released before Reset or Close succeeds.
type Arena interface {
	Tag() Tag
	Cap() int
	Used() int
	Alloc(size int) (*Region, error)
	Reset() error
	Close() error
}

// Region is an explicitly owned byte region with optional pin counting and
// lifecycle enforcement.
//
// Ownership contract:
//   - Callers must not retain slices returned by Bytes after Close/Release.
//   - Close is idempotent (safe for defer).
//   - Release is strict: calling Release twice records a double-free and
//     returns ErrDoubleFree.
//   - Active Pin calls block Close/Release with ErrPinned until matched by Unpin.
type Region struct {
	tag        Tag
	trackID    uint64
	data       []byte
	release    func([]byte) error
	arena      *heapArena
	pins       atomic.Int64
	closed     atomic.Bool
	arenaOwned bool
}

// NewRegion wraps an already-allocated backing slice with strict ownership and
// lifecycle tracking. release is invoked exactly once when Close or Release
// succeeds; if release returns a non-nil error, the Region remains charged in
// memlife counters so LiveBytes reflects still-mapped OS memory.
func NewRegion(tag Tag, data []byte, release func([]byte) error) *Region {
	var id uint64
	if cap(data) > 0 {
		id = RecordAlloc(tag, uint64(cap(data)))
	}
	return &Region{
		tag:     tag,
		trackID: id,
		data:    data,
		release: release,
	}
}

// Tag returns the subsystem tag charged for this Region.
func (r *Region) Tag() Tag {
	if r == nil {
		return NumTags
	}
	return r.tag
}

// Len returns the logical length of the Region, or 0 if nil or closed.
func (r *Region) Len() int {
	if r == nil || r.closed.Load() {
		return 0
	}
	return len(r.data)
}

// Bytes returns the mutable view of the Region. Accessing a closed Region
// records a use-after-close violation and returns ErrUseAfterClose.
func (r *Region) Bytes() ([]byte, error) {
	if r == nil {
		return nil, ErrClosed
	}
	if r.closed.Load() {
		RecordUseAfterClose(r.tag)
		return nil, ErrUseAfterClose
	}
	return r.data, nil
}

// Pin increments the active borrow count, preventing Close or Release until
// matched by Unpin.
func (r *Region) Pin() error {
	if r == nil {
		return ErrClosed
	}
	if r.closed.Load() {
		RecordUseAfterClose(r.tag)
		return ErrUseAfterClose
	}
	r.pins.Add(1)
	if r.closed.Load() {
		r.pins.Add(-1)
		RecordUseAfterClose(r.tag)
		return ErrUseAfterClose
	}
	return nil
}

// Unpin decrements the active borrow count. Calling Unpin without a matching
// Pin records a double-free violation and returns ErrDoubleFree.
func (r *Region) Unpin() error {
	if r == nil {
		return ErrClosed
	}
	for {
		cur := r.pins.Load()
		if cur <= 0 {
			RecordDoubleFree(r.tag)
			return ErrDoubleFree
		}
		if r.pins.CompareAndSwap(cur, cur-1) {
			return nil
		}
	}
}

// Close releases the Region idempotently. Returns ErrPinned if pins > 0.
func (r *Region) Close() error {
	if r == nil {
		return nil
	}
	return r.releaseInternal(false)
}

// Release releases the Region strictly once. Calling Release on an already
// released Region records a double-free violation and returns ErrDoubleFree.
func (r *Region) Release() error {
	if r == nil {
		return ErrDoubleFree
	}
	return r.releaseInternal(true)
}

func (r *Region) releaseInternal(strict bool) error {
	if r.closed.Load() {
		if strict {
			RecordDoubleFree(r.tag)
			return ErrDoubleFree
		}
		return nil
	}
	if r.pins.Load() > 0 {
		return ErrPinned
	}
	if !r.closed.CompareAndSwap(false, true) {
		if strict {
			RecordDoubleFree(r.tag)
			return ErrDoubleFree
		}
		return nil
	}
	// Re-check pins after publishing closed to serialize against a racing Pin.
	if r.pins.Load() > 0 {
		r.closed.Store(false)
		return ErrPinned
	}
	data := r.data
	fn := r.release
	arena := r.arena
	if fn != nil {
		if err := fn(data); err != nil {
			// Leave the Region open and charged when the underlying free/unmap fails.
			r.closed.Store(false)
			return err
		}
	} else if arena != nil {
		arena.mu.Lock()
		arena.active--
		arena.mu.Unlock()
	}
	r.data = nil
	r.release = nil
	r.arena = nil
	if !r.arenaOwned && cap(data) > 0 {
		RecordFree(r.tag, r.trackID, uint64(cap(data)))
	}
	r.trackID = 0
	return nil
}

// HeapBackend is the default zero-CGO, zero-unsafe Backend backed by Go byte slices.
// It serves as both the fallback allocator and the executable contract
// reference for future native (e.g. jemalloc) backends.
type HeapBackend struct {
	closed atomic.Bool
}

// NewHeapBackend returns a new HeapBackend.
func NewHeapBackend() *HeapBackend { return &HeapBackend{} }

// Name returns "heap".
func (*HeapBackend) Name() string { return "heap" }

// Alloc allocates a zeroed Region of size bytes charged to tag.
func (b *HeapBackend) Alloc(size int, tag Tag) (*Region, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if size < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return NewRegion(tag, nil, nil), nil
	}
	buf := make([]byte, size)
	return NewRegion(tag, buf, nil), nil
}

// NewArena allocates a fixed-capacity bump Arena charged to tag.
func (b *HeapBackend) NewArena(tag Tag, capBytes int) (Arena, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if capBytes < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	var buf []byte
	var trackID uint64
	if capBytes > 0 {
		buf = make([]byte, capBytes)
		trackID = RecordAlloc(tag, uint64(cap(buf)))
	}
	return &heapArena{
		tag:     tag,
		buf:     buf,
		trackID: trackID,
	}, nil
}

// Close marks the backend closed. Existing Arenas and Regions remain valid
// until individually closed.
func (b *HeapBackend) Close() error {
	if b == nil {
		return nil
	}
	b.closed.Store(true)
	return nil
}

type heapArena struct {
	mu      sync.Mutex
	tag     Tag
	buf     []byte
	trackID uint64
	release func([]byte) error
	used    int
	active  int
	closed  bool
}

func (a *heapArena) Tag() Tag { return a.tag }

func (a *heapArena) Cap() int {
	a.mu.Lock()
	c := len(a.buf)
	a.mu.Unlock()
	return c
}

func (a *heapArena) Used() int {
	a.mu.Lock()
	u := a.used
	a.mu.Unlock()
	return u
}

func (a *heapArena) Alloc(size int) (*Region, error) {
	if size < 0 {
		return nil, ErrInvalidSize
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		RecordUseAfterClose(a.tag)
		return nil, ErrUseAfterClose
	}
	// Align sub-allocations to 8 bytes to match native allocator alignment.
	aligned := (size + 7) &^ 7
	if aligned < 0 || aligned > len(a.buf)-a.used {
		return nil, ErrInvalidSize
	}
	start := a.used
	a.used += aligned
	a.active++
	slice := a.buf[start : start+size : start+size]
	return &Region{
		tag:        a.tag,
		data:       slice,
		arena:      a,
		arenaOwned: true,
	}, nil
}

func (a *heapArena) Reset() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if a.active > 0 {
		return ErrPinned
	}
	clear(a.buf[:a.used])
	a.used = 0
	return nil
}

func (a *heapArena) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	if a.active > 0 {
		a.mu.Unlock()
		return ErrPinned
	}
	buf := a.buf
	id := a.trackID
	fn := a.release
	if fn != nil && cap(buf) > 0 {
		if err := fn(buf[:cap(buf)]); err != nil {
			a.mu.Unlock()
			return err
		}
	}
	a.closed = true
	a.buf = nil
	a.used = 0
	a.trackID = 0
	a.release = nil
	a.mu.Unlock()

	if cap(buf) > 0 {
		RecordFree(a.tag, id, uint64(cap(buf)))
	}
	return nil
}
