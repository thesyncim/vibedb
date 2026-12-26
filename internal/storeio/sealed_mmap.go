package storeio

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// SectionAlign is the 64 KiB alignment boundary used for the header page
	// and every non-empty section in sealed v2 mmap sidecars. 64 KiB is an
	// integer multiple of 4 KiB Linux pages, 16 KiB Apple Silicon pages, 64 KiB
	// Linux/ARM64 pages, and Windows 64 KiB MapViewOfFile allocation granularity.
	SectionAlign = 65536

	// SealedContainerVersion is the binary container format version for v2
	// 64 KiB-aligned read-only mmap sidecars.
	SealedContainerVersion uint32 = 2

	// MaxSealedSections bounds the number of sections in a sealed v2 file.
	MaxSealedSections = 64

	// SealedHeaderSize is the fixed byte size of SealedHeaderV2.
	SealedHeaderSize = 128

	// SealedSectionDescSize is the fixed byte size of SealedSectionDesc.
	SealedSectionDescSize = 32

	sealedIOBufSize = 256 << 10

	// pinClosedBit marks a MmapRegion as closing/closed in pinState while the
	// low bits count in-flight readers.
	pinClosedBit int64 = 1 << 62
)

var (
	// ErrTooLarge reports that a sealed file or typed view exceeds the platform
	// addressable slice/mmap limit (for example > math.MaxInt on 32-bit 386).
	ErrTooLarge = errors.New("storeio: sealed mmap size exceeds platform address limit")
	// ErrSealedBadMagic reports an unrecognized sealed v2 magic header.
	ErrSealedBadMagic = errors.New("storeio: invalid sealed file magic")
	// ErrSealedBadVersion reports an unsupported sealed container version.
	ErrSealedBadVersion = errors.New("storeio: unsupported sealed file version")
	// ErrSealedCorrupt reports structural corruption, truncation, or invalid metadata.
	ErrSealedCorrupt = errors.New("storeio: corrupt sealed file")
	// ErrSealedChecksum reports a header CRC32C, section CRC32C, or SHA-256 mismatch.
	ErrSealedChecksum = errors.New("storeio: sealed file checksum mismatch")
	// ErrSealedClosed reports access to a closed MmapRegion or sealed sidecar.
	ErrSealedClosed = errors.New("storeio: sealed mmap region is closed")
	// ErrSealedMisaligned reports a section offset or typed slice pointer that
	// violates alignment invariants.
	ErrSealedMisaligned = errors.New("storeio: sealed section or slice misaligned")
	// ErrSealedSectionNotFound reports a missing required section ID.
	ErrSealedSectionNotFound = errors.New("storeio: sealed section not found")
	// ErrMappedFault reports a memory fault inside a pinned MmapRegion's virtual
	// address range recovered via debug.SetPanicOnFault.
	ErrMappedFault = errors.New("storeio: memory fault accessing mapped sealed file")
	// ErrSealedEndianUnsupported reports opening or viewing little-endian sealed
	// v2 mmap files on a big-endian host architecture.
	ErrSealedEndianUnsupported = errors.New("storeio: big-endian sealed v2 unsupported")
)

var sealedCRC32CTable = crc32c.Table

// SealedScalar constrains zero-copy typed views to fixed-size, pointer-free
// numeric scalar types so pointer-containing types can never compile.
type SealedScalar interface {
	~uint8 | ~int8 | ~uint16 | ~int16 | ~uint32 | ~int32 | ~uint64 | ~int64 | ~float32 | ~float64
}

// SealedRecord marks a fixed-size, pointer-free little-endian struct whose
// binary geometry is compile-time asserted with unsafe.Sizeof/unsafe.Offsetof.
// ViewRecords additionally verifies recursively at runtime via reflect that T
// contains no Go pointers.
type SealedRecord interface {
	SealedRecordMarker()
}

// SealedHeaderV2 is the fixed 128-byte little-endian container header written
// at offset 0 of every sealed v2 sidecar file. Every field is naturally aligned
// with explicit padding so Sizeof and Offsetof are identical on 64-bit and 386.
type SealedHeaderV2 struct {
	Magic        [8]byte
	Version      uint32
	Flags        uint32
	SectionAlign uint32
	SectionCount uint32
	Generation   uint64
	OrdinalCount uint32
	TierACount   uint32
	FileSize     uint64
	MetaSize     uint32
	HeaderCRC32C uint32
	Reserved0    uint64
	FileSHA256   [32]byte
	Reserved1    [32]byte
}

// SealedSectionDesc is the fixed 32-byte little-endian section table entry
// stored immediately after SealedHeaderV2 at offset 128.
type SealedSectionDesc struct {
	ID       uint32
	Flags    uint32
	Offset   uint64
	Length   uint64
	CRC32C   uint32
	ElemSize uint32
}

// Compile-time layout assertions guaranteeing identical binary geometry on
// 64-bit and 32-bit (386) targets.
const (
	_ uint = SealedHeaderSize - uint(unsafe.Sizeof(SealedHeaderV2{}))
	_ uint = uint(unsafe.Sizeof(SealedHeaderV2{})) - SealedHeaderSize

	_ uint = 0 - uint(unsafe.Offsetof(SealedHeaderV2{}.Magic))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Magic)) - 0
	_ uint = 8 - uint(unsafe.Offsetof(SealedHeaderV2{}.Version))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Version)) - 8
	_ uint = 12 - uint(unsafe.Offsetof(SealedHeaderV2{}.Flags))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Flags)) - 12
	_ uint = 16 - uint(unsafe.Offsetof(SealedHeaderV2{}.SectionAlign))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.SectionAlign)) - 16
	_ uint = 20 - uint(unsafe.Offsetof(SealedHeaderV2{}.SectionCount))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.SectionCount)) - 20
	_ uint = 24 - uint(unsafe.Offsetof(SealedHeaderV2{}.Generation))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Generation)) - 24
	_ uint = 32 - uint(unsafe.Offsetof(SealedHeaderV2{}.OrdinalCount))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.OrdinalCount)) - 32
	_ uint = 36 - uint(unsafe.Offsetof(SealedHeaderV2{}.TierACount))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.TierACount)) - 36
	_ uint = 40 - uint(unsafe.Offsetof(SealedHeaderV2{}.FileSize))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.FileSize)) - 40
	_ uint = 48 - uint(unsafe.Offsetof(SealedHeaderV2{}.MetaSize))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.MetaSize)) - 48
	_ uint = 52 - uint(unsafe.Offsetof(SealedHeaderV2{}.HeaderCRC32C))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.HeaderCRC32C)) - 52
	_ uint = 56 - uint(unsafe.Offsetof(SealedHeaderV2{}.Reserved0))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Reserved0)) - 56
	_ uint = 64 - uint(unsafe.Offsetof(SealedHeaderV2{}.FileSHA256))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.FileSHA256)) - 64
	_ uint = 96 - uint(unsafe.Offsetof(SealedHeaderV2{}.Reserved1))
	_ uint = uint(unsafe.Offsetof(SealedHeaderV2{}.Reserved1)) - 96

	_ uint = SealedSectionDescSize - uint(unsafe.Sizeof(SealedSectionDesc{}))
	_ uint = uint(unsafe.Sizeof(SealedSectionDesc{})) - SealedSectionDescSize

	_ uint = 0 - uint(unsafe.Offsetof(SealedSectionDesc{}.ID))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.ID)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(SealedSectionDesc{}.Flags))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.Flags)) - 4
	_ uint = 8 - uint(unsafe.Offsetof(SealedSectionDesc{}.Offset))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.Offset)) - 8
	_ uint = 16 - uint(unsafe.Offsetof(SealedSectionDesc{}.Length))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.Length)) - 16
	_ uint = 24 - uint(unsafe.Offsetof(SealedSectionDesc{}.CRC32C))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.CRC32C)) - 24
	_ uint = 28 - uint(unsafe.Offsetof(SealedSectionDesc{}.ElemSize))
	_ uint = uint(unsafe.Offsetof(SealedSectionDesc{}.ElemSize)) - 28

	_ uint = 16 - uint(unsafe.Sizeof(OrdinalMeta{}))
	_ uint = uint(unsafe.Sizeof(OrdinalMeta{})) - 16
	_ uint = 0 - uint(unsafe.Offsetof(OrdinalMeta{}.Generation))
	_ uint = uint(unsafe.Offsetof(OrdinalMeta{}.Generation)) - 0
	_ uint = 8 - uint(unsafe.Offsetof(OrdinalMeta{}.Count))
	_ uint = uint(unsafe.Offsetof(OrdinalMeta{}.Count)) - 8
	_ uint = 12 - uint(unsafe.Offsetof(OrdinalMeta{}.TierACount))
	_ uint = uint(unsafe.Offsetof(OrdinalMeta{}.TierACount)) - 12
)

// CRC32C computes the Castagnoli CRC-32C checksum of b.
func CRC32C(b []byte) uint32 {
	return crc32.Checksum(b, sealedCRC32CTable)
}

// CheckedAddUint64 adds a + b without overflow while enforcing <= limit.
func CheckedAddUint64(a, b, limit uint64) (uint64, bool) {
	return checkedSizeAdd(a, b, limit)
}

// CheckedMulUint64 multiplies a * b without overflow while enforcing <= limit.
func CheckedMulUint64(a, b, limit uint64) (uint64, bool) {
	return checkedSizeMul(a, b, limit)
}

// SectionLenMatches verifies without uint64 overflow that len(raw) == count*elemSize
// and that the byte product fits within the platform signed int limit.
func SectionLenMatches(raw []byte, count, elemSize uint64) bool {
	need, ok := checkedSizeMul(count, elemSize, uint64(maxIntValue))
	return ok && uint64(len(raw)) == need
}

// AlignUpSection rounds n up to the next multiple of SectionAlign without
// wrapping uint64.
func AlignUpSection(n uint64) (uint64, bool) {
	const mask = uint64(SectionAlign - 1)
	if n > ^uint64(0)-mask {
		return 0, false
	}
	return (n + mask) &^ mask, true
}

// CheckMmapSize verifies that size fits within the current platform's signed
// int address limit before mapping or constructing slices.
func CheckMmapSize(size uint64) (int, error) {
	return CheckMmapSizeLimit(size, uint64(maxIntValue))
}

// CheckMmapSizeLimit verifies that size fits within both limit and the current
// platform's signed int address limit, returning ErrTooLarge otherwise.
func CheckMmapSizeLimit(size, limit uint64) (int, error) {
	n, ok := checkedSizeInt(size, limit)
	if !ok {
		return 0, fmt.Errorf("%w: size %d exceeds limit %d", ErrTooLarge, size, limit)
	}
	return n, nil
}

// WithPanicOnFaultRegion pins r, enables debug.SetPanicOnFault(true) on the
// current goroutine, restores the prior setting on return, and converts a
// memory fault whose faulting address lies strictly within [base, base+len) of
// r into ErrMappedFault. Any fault outside r's address range (including nil
// pointer dereferences) or non-fault panic is re-panicked untouched.
func WithPanicOnFaultRegion(r *MmapRegion, fn func() error) (err error) {
	if r == nil || !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()

	base := r.baseAddr
	end := base + r.mappedLen

	prev := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(prev)
	defer func() {
		if rec := recover(); rec != nil {
			if isRegionFaultPanic(rec, base, end) {
				err = fmt.Errorf("%w: %v", ErrMappedFault, rec)
				return
			}
			panic(rec)
		}
	}()
	return fn()
}

func isRegionFaultPanic(rec any, base, end uintptr) bool {
	if _, ok := rec.(runtime.Error); !ok {
		return false
	}
	type addrError interface {
		Addr() uintptr
	}
	ae, ok := rec.(addrError)
	if !ok {
		return false
	}
	addr := ae.Addr()
	return base != 0 && end > base && addr >= base && addr < end
}

// SliceBytes3 clamps b using a 3-index slice expression so cap == len.
// Accidental append on a clamped read-only mmap slice allocates a new heap
// backing array instead of writing into read-only mapped memory (SIGBUS).
func SliceBytes3(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b[:len(b):len(b)]
}

// ViewBytes returns a bounds-checked 3-index subslice of b with cap == len.
func ViewBytes(b []byte, offset, length uint64) ([]byte, error) {
	total := uint64(len(b))
	end, ok := checkedSizeAdd(offset, length, total)
	if !ok {
		return nil, fmt.Errorf("%w: range [%d, +%d) exceeds length %d", ErrSealedCorrupt, offset, length, total)
	}
	if length == 0 {
		return nil, nil
	}
	return b[offset:end:end], nil
}

// ViewSlice reinterprets a little-endian, aligned byte slice b as a read-only
// typed scalar slice []T with cap == len. Constrained to SealedScalar so
// pointer-containing types cannot compile.
func ViewSlice[T SealedScalar](b []byte) ([]T, error) {
	if err := checkSealedHostEndian(); err != nil {
		return nil, err
	}
	var zero T
	elemSize := uint64(unsafe.Sizeof(zero))
	if elemSize == 0 {
		return nil, fmt.Errorf("%w: zero-sized element type", ErrSealedCorrupt)
	}
	if len(b) == 0 {
		return nil, nil
	}
	if uint64(len(b))%elemSize != 0 {
		return nil, fmt.Errorf("%w: byte length %d is not a multiple of element size %d", ErrSealedCorrupt, len(b), elemSize)
	}
	return ViewSliceN[T](b, uint64(len(b))/elemSize)
}

// ViewSliceN reinterprets the leading count scalar elements of b as a read-only
// typed slice []T with cap == len.
func ViewSliceN[T SealedScalar](b []byte, count uint64) ([]T, error) {
	if err := checkSealedHostEndian(); err != nil {
		return nil, err
	}
	return viewUncheckedPodN[T](b, count)
}

// ViewRecords reinterprets a little-endian, aligned byte slice b as a read-only
// slice of pointer-free, fixed-width SealedRecord structs with cap == len.
// Rejects big-endian hosts, pointers, bool, and architecture-sized int/uint/uintptr.
func ViewRecords[T SealedRecord](b []byte) ([]T, error) {
	if err := checkSealedHostEndian(); err != nil {
		return nil, err
	}
	if !isAllowedSealedRecordType(reflect.TypeFor[T]()) {
		return nil, fmt.Errorf("%w: sealed record type %T contains unsupported non-fixed-width or pointer fields", ErrSealedCorrupt, *new(T))
	}
	var zero T
	elemSize := uint64(unsafe.Sizeof(zero))
	if elemSize == 0 {
		return nil, fmt.Errorf("%w: zero-sized record type", ErrSealedCorrupt)
	}
	if len(b) == 0 {
		return nil, nil
	}
	if uint64(len(b))%elemSize != 0 {
		return nil, fmt.Errorf("%w: byte length %d is not a multiple of record size %d", ErrSealedCorrupt, len(b), elemSize)
	}
	return viewUncheckedPodN[T](b, uint64(len(b))/elemSize)
}

func viewUncheckedPodN[T any](b []byte, count uint64) ([]T, error) {
	var zero T
	elemSize := uint64(unsafe.Sizeof(zero))
	if elemSize == 0 {
		return nil, fmt.Errorf("%w: zero-sized element type", ErrSealedCorrupt)
	}
	if count == 0 {
		return nil, nil
	}
	n, err := CheckMmapSize(count)
	if err != nil {
		return nil, err
	}
	need, ok := checkedSizeMul(count, elemSize, uint64(len(b)))
	if !ok || need > uint64(len(b)) {
		return nil, fmt.Errorf("%w: slice length %d smaller than required %d bytes", ErrSealedCorrupt, len(b), need)
	}
	ptr := unsafe.SliceData(b)
	align := unsafe.Alignof(zero)
	if uintptr(unsafe.Pointer(ptr))%align != 0 {
		return nil, fmt.Errorf("%w: address 0x%x is not %d-byte aligned", ErrSealedMisaligned, uintptr(unsafe.Pointer(ptr)), align)
	}
	s := unsafe.Slice((*T)(unsafe.Pointer(ptr)), n)
	return s[:n:n], nil
}

func isAllowedSealedRecordType(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	case reflect.Array:
		return isAllowedSealedRecordType(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if !isAllowedSealedRecordType(t.Field(i).Type) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// ViewUint16 returns a 3-index []uint16 view (cap == len) over b.
func ViewUint16(b []byte) ([]uint16, error) { return ViewSlice[uint16](b) }

// ViewUint32 returns a 3-index []uint32 view (cap == len) over b.
func ViewUint32(b []byte) ([]uint32, error) { return ViewSlice[uint32](b) }

// ViewUint64 returns a 3-index []uint64 view (cap == len) over b.
func ViewUint64(b []byte) ([]uint64, error) { return ViewSlice[uint64](b) }

// ViewFloat32 returns a 3-index []float32 view (cap == len) over b.
func ViewFloat32(b []byte) ([]float32, error) { return ViewSlice[float32](b) }

// MmapRegion owns a read-only memory-mapped file region with explicit,
// idempotent Close lifecycle (no runtime.SetFinalizer) and lock-free reader
// pinning so Close drains in-flight readers before unmapping.
type MmapRegion struct {
	mu              sync.Mutex
	pinState        atomic.Int64
	drainCh         chan struct{}
	unmapped        bool
	data            []byte
	baseAddr        uintptr
	mappedLen       uintptr
	handle          mmapPlatformHandle
	size            int64
	memID           uint64
	memTrackedBytes uint64
}

// OpenMmapReadOnly opens path read-only and maps its complete contents into
// virtual memory. All returned slices are clamped with 3-index expressions so
// cap == len. Fails with ErrTooLarge before mapping if file size exceeds the
// platform int bound.
func OpenMmapReadOnly(path string) (*MmapRegion, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q is not a regular file", ErrSealedCorrupt, path)
	}
	size := info.Size()
	if size <= 0 {
		return nil, fmt.Errorf("%w: invalid file size %d", ErrSealedCorrupt, size)
	}
	n, err := CheckMmapSize(uint64(size))
	if err != nil {
		return nil, err
	}
	data, handle, err := mmapFileReadOnly(f, n)
	if err != nil {
		return nil, err
	}
	clamped := SliceBytes3(data)
	var memID, memTrackedBytes uint64
	if handle.isOSMapped() {
		memTrackedBytes = uint64(len(clamped))
		memID = memlife.RecordAlloc(memlife.TagStoreIOArena, memTrackedBytes)
	}
	return &MmapRegion{
		drainCh:         make(chan struct{}),
		data:            clamped,
		baseAddr:        uintptr(unsafe.Pointer(unsafe.SliceData(clamped))),
		mappedLen:       uintptr(len(clamped)),
		handle:          handle,
		size:            size,
		memID:           memID,
		memTrackedBytes: memTrackedBytes,
	}, nil
}

// NewReadOnlyRegionFromBytes wraps an existing read-only byte slice as a
// non-OS-mapped MmapRegion with cap == len. Used by portable fallbacks, fuzz
// harnesses, and custom guard-page test mappings.
func NewReadOnlyRegionFromBytes(data []byte) (*MmapRegion, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty sealed region", ErrSealedCorrupt)
	}
	if _, err := CheckMmapSize(uint64(len(data))); err != nil {
		return nil, err
	}
	clamped := SliceBytes3(data)
	return &MmapRegion{
		drainCh:   make(chan struct{}),
		data:      clamped,
		baseAddr:  uintptr(unsafe.Pointer(unsafe.SliceData(clamped))),
		mappedLen: uintptr(len(clamped)),
		size:      int64(len(clamped)),
	}, nil
}

// Pin increments the in-flight reader count if r is open, preventing Close from
// unmapping backing memory until the matching Unpin call. Runs lock-free with
// 0 allocations.
func (r *MmapRegion) Pin() bool {
	if r == nil {
		return false
	}
	for {
		st := r.pinState.Load()
		if st&pinClosedBit != 0 {
			return false
		}
		if r.pinState.CompareAndSwap(st, st+1) {
			return true
		}
	}
}

// Unpin releases one reader pin acquired via Pin. Panics on unbalanced underflow.
// Runs lock-free with 0 allocations; only the final in-flight reader observing
// Close() signals drainCh.
func (r *MmapRegion) Unpin() {
	if r == nil {
		return
	}
	for {
		st := r.pinState.Load()
		if st&^pinClosedBit == 0 {
			panic("storeio: unbalanced MmapRegion.Unpin")
		}
		next := st - 1
		if r.pinState.CompareAndSwap(st, next) {
			if next == pinClosedBit && r.drainCh != nil {
				close(r.drainCh)
			}
			return
		}
	}
}

// Close marks r closed, blocks until all pinned in-flight readers call Unpin,
// and unmaps the underlying memory region. Close is idempotent and safe to
// call concurrently with pinned readers. memlife counters are decremented only
// after the OS unmap succeeds, so a failed unmap remains tracked and retryable.
func (r *MmapRegion) Close() error {
	return r.closeWith(munmapRegion)
}

func (r *MmapRegion) closeWith(unmap func([]byte, mmapPlatformHandle) error) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unmapped {
		return nil
	}
	var prev int64
	for {
		st := r.pinState.Load()
		if st&pinClosedBit != 0 {
			prev = st
			break
		}
		if r.pinState.CompareAndSwap(st, st|pinClosedBit) {
			prev = st
			break
		}
	}
	if prev&^pinClosedBit != 0 && r.drainCh != nil {
		<-r.drainCh
	}
	if err := unmap(r.data, r.handle); err != nil {
		return err
	}
	r.unmapped = true
	r.data = nil
	r.handle = mmapPlatformHandle{}
	if r.memTrackedBytes != 0 {
		memID, tracked := r.memID, r.memTrackedBytes
		r.memID = 0
		r.memTrackedBytes = 0
		memlife.RecordFree(memlife.TagStoreIOArena, memID, tracked)
	}
	return nil
}

// Closed reports whether Close has been initiated on r.
func (r *MmapRegion) Closed() bool {
	return r == nil || (r.pinState.Load()&pinClosedBit) != 0
}

// Len returns the mapped length in bytes (0 after Close).
func (r *MmapRegion) Len() int {
	if !r.Pin() {
		return 0
	}
	n := len(r.data)
	r.Unpin()
	return n
}

// Size returns the original mapped byte size.
func (r *MmapRegion) Size() int64 {
	if r == nil {
		return 0
	}
	return r.size
}

// Bytes returns the full mapped read-only byte slice with cap == len, or nil if
// closed. Callers that dereference the returned slice concurrently with Close
// must hold Pin()/Unpin() for the duration of the borrow.
func (r *MmapRegion) Bytes() []byte {
	if !r.Pin() {
		return nil
	}
	data := r.data
	r.Unpin()
	return data
}

// Slice returns a bounds-checked 3-index subslice (cap == len) of r.
func (r *MmapRegion) Slice(offset, length uint64) ([]byte, error) {
	if !r.Pin() {
		return nil, ErrSealedClosed
	}
	defer r.Unpin()
	return ViewBytes(r.data, offset, length)
}

// MadviseRandom advises the OS that the entire region will be accessed randomly.
func (r *MmapRegion) MadviseRandom() error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if !r.handle.isOSMapped() {
		return nil
	}
	return madviseRandomRegion(r.data)
}

// MadviseRandomRange advises the OS that [offset, offset+length) will be
// accessed randomly (best-effort on unsupported platforms).
func (r *MmapRegion) MadviseRandomRange(offset, length uint64) error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if length == 0 || !r.handle.isOSMapped() {
		return nil
	}
	sub, err := ViewBytes(r.data, offset, length)
	if err != nil {
		return err
	}
	return madviseRandomRegion(sub)
}

// MadviseSequential advises the OS that the entire region will be scanned sequentially.
func (r *MmapRegion) MadviseSequential() error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if !r.handle.isOSMapped() {
		return nil
	}
	return madviseSequentialRegion(r.data)
}

// MadviseSequentialRange advises the OS that [offset, offset+length) will be
// accessed sequentially (best-effort on unsupported platforms).
func (r *MmapRegion) MadviseSequentialRange(offset, length uint64) error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if length == 0 || !r.handle.isOSMapped() {
		return nil
	}
	sub, err := ViewBytes(r.data, offset, length)
	if err != nil {
		return err
	}
	return madviseSequentialRegion(sub)
}

// Prewarm hints to the OS to fault pages of the mapped region into page cache.
func (r *MmapRegion) Prewarm() error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if !r.handle.isOSMapped() {
		return nil
	}
	return prewarmRegion(r.data)
}

// PrewarmRange hints to the OS to prefetch pages in [offset, offset+length).
func (r *MmapRegion) PrewarmRange(offset, length uint64) error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if length == 0 || !r.handle.isOSMapped() {
		return nil
	}
	sub, err := ViewBytes(r.data, offset, length)
	if err != nil {
		return err
	}
	return prewarmRegion(sub)
}

// Mlock attempts to lock the entire mapped region in physical RAM.
// Callers should treat errors as best-effort/non-fatal (for example under
// restrictive RLIMIT_MEMLOCK settings).
func (r *MmapRegion) Mlock() error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if !r.handle.isOSMapped() {
		return nil
	}
	return mlockRegion(r.data)
}

// MlockRange attempts best-effort physical memory locking on [offset, offset+length).
func (r *MmapRegion) MlockRange(offset, length uint64) error {
	if !r.Pin() {
		return ErrSealedClosed
	}
	defer r.Unpin()
	if length == 0 || !r.handle.isOSMapped() {
		return nil
	}
	sub, err := ViewBytes(r.data, offset, length)
	if err != nil {
		return err
	}
	return mlockRegion(sub)
}

// SealedSectionInput describes one 64 KiB-aligned section to stream into a
// sealed v2 container file. Sections with Length == 0 are omitted from the
// section table (present-but-empty section descriptors are invalid on open).
type SealedSectionInput struct {
	ID       uint32
	Flags    uint32
	ElemSize uint32
	Length   uint64
	Write    func(w io.Writer) error
}

// SealedOpenOptions configures verification and OS page hints on container open.
type SealedOpenOptions struct {
	// VerifyFullSHA256 verifies the full-file SHA-256 digest in addition to the
	// header CRC32C and per-section CRC32C checksums.
	VerifyFullSHA256 bool
	// Prewarm issues an OS prefetch hint (MADV_WILLNEED) on the mapped file.
	Prewarm bool
	// Mlock attempts best-effort Mlock on the mapped file (failures are non-fatal).
	Mlock bool
	// HasExpectedGeneration enables fail-closed generation verification against
	// ExpectedGeneration in the container header.
	HasExpectedGeneration bool
	ExpectedGeneration    uint64
}

// SealedContainerV2 is a verified, 64 KiB-aligned sealed v2 sidecar container
// backed by a read-only MmapRegion.
type SealedContainerV2 struct {
	region      *MmapRegion
	header      SealedHeaderV2
	sections    []SealedSectionDesc
	sidecarMeta []byte
}

// sealedSectionSeen tracks unique section IDs without allocating a heap map
// for typical sealed files (<= 32 sections).
type sealedSectionSeen struct {
	inline [32]uint32
	n      int
	m      map[uint32]struct{}
}

func (s *sealedSectionSeen) add(id uint32) bool {
	if s.m != nil {
		if _, dup := s.m[id]; dup {
			return false
		}
		s.m[id] = struct{}{}
		return true
	}
	for i := range s.n {
		if s.inline[i] == id {
			return false
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = id
		s.n++
		return true
	}
	s.m = make(map[uint32]struct{}, len(s.inline)*2)
	for i := range s.n {
		s.m[s.inline[i]] = struct{}{}
	}
	s.m[id] = struct{}{}
	return true
}

// WriteSealedV2Atomic streams sections into a crash-safe, 64 KiB-aligned sealed
// v2 container at path using temp file -> chmod 0600 -> write -> fsync -> close
// -> rename -> dir fsync.
//
// Portability note (Windows): renaming over a target file that is currently
// memory-mapped by an open reader fails on Windows with a sharing violation.
// Callers must seal into generation-versioned filenames and retire old files
// only after all active readers release their leases (for example via
// GenerationLeases) and call Close().
func WriteSealedV2Atomic(
	path string,
	magic [8]byte,
	flags uint32,
	meta OrdinalMeta,
	sidecarMeta []byte,
	sections []SealedSectionInput,
) error {
	if err := meta.Validate(); err != nil {
		return err
	}
	var seenIDs sealedSectionSeen
	nonEmpty := make([]SealedSectionInput, 0, len(sections))
	for i, s := range sections {
		if s.ID == 0 {
			return fmt.Errorf("%w: section %d has zero ID", ErrSealedCorrupt, i)
		}
		if !seenIDs.add(s.ID) {
			return fmt.Errorf("%w: duplicate section ID %d", ErrSealedCorrupt, s.ID)
		}
		if s.Flags != 0 {
			return fmt.Errorf("%w: section %d has unsupported flags 0x%x", ErrSealedCorrupt, s.ID, s.Flags)
		}
		if s.ElemSize == 0 {
			return fmt.Errorf("%w: section %d has zero ElemSize", ErrSealedCorrupt, s.ID)
		}
		if s.Length%uint64(s.ElemSize) != 0 {
			return fmt.Errorf("%w: section %d length %d not divisible by ElemSize %d", ErrSealedCorrupt, s.ID, s.Length, s.ElemSize)
		}
		if s.Length == 0 {
			continue
		}
		if s.Write == nil {
			return fmt.Errorf("%w: section %d has nil Write callback", ErrSealedCorrupt, s.ID)
		}
		nonEmpty = append(nonEmpty, s)
	}
	if len(nonEmpty) > MaxSealedSections {
		return fmt.Errorf("%w: section count %d exceeds max %d", ErrSealedCorrupt, len(nonEmpty), MaxSealedSections)
	}
	headerUsed := uint64(SealedHeaderSize) + uint64(len(nonEmpty))*uint64(SealedSectionDescSize) + uint64(len(sidecarMeta))
	if headerUsed > SectionAlign {
		return fmt.Errorf("%w: header page payload %d exceeds %d", ErrSealedCorrupt, headerUsed, SectionAlign)
	}

	descs := make([]SealedSectionDesc, len(nonEmpty))
	curOffset := uint64(SectionAlign)
	for i, s := range nonEmpty {
		alignedLen, ok := AlignUpSection(s.Length)
		if !ok {
			return fmt.Errorf("%w: section %d aligned length overflow", ErrSealedCorrupt, s.ID)
		}
		nextOff, ok := checkedSizeAdd(curOffset, alignedLen, ^uint64(0))
		if !ok {
			return fmt.Errorf("%w: section %d offset overflow", ErrSealedCorrupt, s.ID)
		}
		descs[i] = SealedSectionDesc{
			ID:       s.ID,
			Flags:    0,
			Offset:   curOffset,
			Length:   s.Length,
			ElemSize: s.ElemSize,
		}
		curOffset = nextOff
	}
	totalFileSize := curOffset

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vseal-*.tmp")
	if err != nil {
		return fmt.Errorf("storeio: create temp sealed file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: chmod temp sealed file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, sealedIOBufSize)

	// Write a 64 KiB placeholder for page 0; finalized header with section CRCs
	// and full-file SHA-256 is written via WriteAt(0) after streaming all sections.
	var page0 [SectionAlign]byte
	if _, err := bw.Write(page0[:]); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: write header placeholder: %w", err)
	}

	shaH := sha256.New()
	var zeroPad [SectionAlign]byte
	for i, s := range nonEmpty {
		crcH := crc32.New(sealedCRC32CTable)
		sw := &sealedSectionWriter{w: bw, crc: crcH, sha: shaH}
		if err := s.Write(sw); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("storeio: write section %d: %w", s.ID, err)
		}
		if sw.n != s.Length {
			_ = tmp.Close()
			return fmt.Errorf("%w: section %d wrote %d bytes, expected %d", ErrSealedCorrupt, s.ID, sw.n, s.Length)
		}
		descs[i].CRC32C = crcH.Sum32()

		alignedLen, _ := AlignUpSection(s.Length)
		padLen := alignedLen - s.Length
		if padLen > 0 {
			padSlice := zeroPad[:padLen]
			if _, err := bw.Write(padSlice); err != nil {
				_ = tmp.Close()
				return fmt.Errorf("storeio: write section %d padding: %w", s.ID, err)
			}
			_, _ = shaH.Write(padSlice)
		}
	}

	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: flush sealed file: %w", err)
	}

	// Encode finalized header page (initially with HeaderCRC32C=0, FileSHA256=0).
	hdr := SealedHeaderV2{
		Magic:        magic,
		Version:      SealedContainerVersion,
		Flags:        flags,
		SectionAlign: SectionAlign,
		SectionCount: uint32(len(descs)),
		Generation:   meta.Generation,
		OrdinalCount: meta.Count,
		TierACount:   meta.TierACount,
		FileSize:     totalFileSize,
		MetaSize:     uint32(len(sidecarMeta)),
	}
	encodeSealedHeaderV2(page0[:SealedHeaderSize], hdr)
	off := SealedHeaderSize
	for i := range descs {
		encodeSealedSectionDesc(page0[off:off+SealedSectionDescSize], descs[i])
		off += SealedSectionDescSize
	}
	copy(page0[off:off+len(sidecarMeta)], sidecarMeta)

	// Full-file SHA-256 integrity-checks all aligned sections [SectionAlign:FileSize)
	// followed by the full 64 KiB header page with HeaderCRC32C and FileSHA256 zeroed.
	_, _ = shaH.Write(page0[:])
	shaH.Sum(page0[64:64])

	// HeaderCRC32C integrity-checks the entire 64 KiB header page INCLUDING FileSHA256
	// (with only the 4-byte HeaderCRC32C slot at [52:56) omitted).
	hdrCRC := computeHeaderPageCRC32C(page0[:])
	binary.LittleEndian.PutUint32(page0[52:56], hdrCRC)

	if _, err := tmp.WriteAt(page0[:], 0); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: write finalized header page: %w", err)
	}
	if err := dataSync(tmp); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: fsync sealed file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("storeio: close temp sealed file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("storeio: atomic rename sealed file: %w", err)
	}
	cleanup = false

	if err := syncDirPlatform(dir); err != nil {
		return fmt.Errorf("storeio: fsync directory: %w", err)
	}
	return nil
}

// OpenSealedV2 opens, memory-maps, and strictly verifies a sealed v2 container
// file at path. Fails closed on endianness/magic/version/alignment/bounds/CRC/SHA errors.
func OpenSealedV2(path string, wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	if err := checkSealedHostEndian(); err != nil {
		return nil, err
	}
	region, err := OpenMmapReadOnly(path)
	if err != nil {
		return nil, err
	}
	return OpenSealedV2Region(region, wantMagic, opts)
}

// OpenSealedV2Region validates a sealed v2 container backed by region. On error,
// region is closed automatically so mappings never leak.
func OpenSealedV2Region(region *MmapRegion, wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	if err := checkSealedHostEndian(); err != nil {
		if region != nil {
			_ = region.Close()
		}
		return nil, err
	}
	if region == nil || region.Closed() {
		return nil, ErrSealedClosed
	}
	var container *SealedContainerV2
	err := WithPanicOnFaultRegion(region, func() error {
		c, openErr := parseAndVerifySealedContainer(region, wantMagic, opts)
		if openErr != nil {
			return openErr
		}
		container = c
		return nil
	})
	if err != nil {
		_ = region.Close()
		return nil, err
	}
	if opts.Prewarm {
		_ = region.Prewarm()
	}
	if opts.Mlock {
		_ = region.Mlock()
	}
	return container, nil
}

func parseAndVerifySealedContainer(region *MmapRegion, wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	// Caller (WithPanicOnFaultRegion) holds a pin on region.
	data := region.data
	totalLen := uint64(len(data))
	if totalLen < SectionAlign {
		return nil, fmt.Errorf("%w: file size %d smaller than header page %d", ErrSealedCorrupt, totalLen, SectionAlign)
	}
	if totalLen%SectionAlign != 0 {
		return nil, fmt.Errorf("%w: file size %d not aligned to %d", ErrSealedMisaligned, totalLen, SectionAlign)
	}

	hdr := decodeSealedHeaderV2(data[:SealedHeaderSize])
	if hdr.Magic != wantMagic {
		return nil, fmt.Errorf("%w: got %q, want %q", ErrSealedBadMagic, hdr.Magic, wantMagic)
	}
	if hdr.Version != SealedContainerVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrSealedBadVersion, hdr.Version, SealedContainerVersion)
	}
	gotHdrCRC := computeHeaderPageCRC32C(data[:SectionAlign])
	if gotHdrCRC != hdr.HeaderCRC32C {
		return nil, fmt.Errorf("%w: header CRC32C got 0x%08x, want 0x%08x", ErrSealedChecksum, gotHdrCRC, hdr.HeaderCRC32C)
	}
	if hdr.Reserved0 != 0 || hdr.Reserved1 != [32]byte{} {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrSealedCorrupt)
	}
	if hdr.SectionAlign != SectionAlign {
		return nil, fmt.Errorf("%w: header SectionAlign %d != %d", ErrSealedMisaligned, hdr.SectionAlign, SectionAlign)
	}
	if hdr.FileSize != totalLen {
		return nil, fmt.Errorf("%w: header FileSize %d != mapped size %d", ErrSealedCorrupt, hdr.FileSize, totalLen)
	}
	if hdr.SectionCount > MaxSealedSections {
		return nil, fmt.Errorf("%w: section count %d exceeds max %d", ErrSealedCorrupt, hdr.SectionCount, MaxSealedSections)
	}
	ordMeta := OrdinalMeta{
		Generation: hdr.Generation,
		Count:      hdr.OrdinalCount,
		TierACount: hdr.TierACount,
	}
	if err := ordMeta.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSealedCorrupt, err)
	}
	if opts.HasExpectedGeneration && hdr.Generation != opts.ExpectedGeneration {
		return nil, fmt.Errorf("%w: header generation %d != expected %d", ErrOrdinalSpaceMismatch, hdr.Generation, opts.ExpectedGeneration)
	}

	tableBytes := uint64(hdr.SectionCount) * uint64(SealedSectionDescSize)
	metaStart := uint64(SealedHeaderSize) + tableBytes
	metaEnd, ok := checkedSizeAdd(metaStart, uint64(hdr.MetaSize), SectionAlign)
	if !ok {
		return nil, fmt.Errorf("%w: header metadata exceeds 64 KiB header page", ErrSealedCorrupt)
	}
	if !isAllZero(data[metaEnd:SectionAlign]) {
		return nil, fmt.Errorf("%w: non-zero header page tail padding", ErrSealedCorrupt)
	}

	descs := make([]SealedSectionDesc, hdr.SectionCount)
	var seenIDs sealedSectionSeen
	expectedOff := uint64(SectionAlign)
	off := uint64(SealedHeaderSize)
	for i := uint32(0); i < hdr.SectionCount; i++ {
		d := decodeSealedSectionDesc(data[off : off+SealedSectionDescSize])
		off += SealedSectionDescSize
		if d.ID == 0 {
			return nil, fmt.Errorf("%w: section %d has zero ID", ErrSealedCorrupt, i)
		}
		if !seenIDs.add(d.ID) {
			return nil, fmt.Errorf("%w: duplicate section ID %d", ErrSealedCorrupt, d.ID)
		}
		if d.Flags != 0 {
			return nil, fmt.Errorf("%w: section %d has non-zero flags 0x%x", ErrSealedCorrupt, d.ID, d.Flags)
		}
		if d.ElemSize == 0 {
			return nil, fmt.Errorf("%w: section %d has zero ElemSize", ErrSealedCorrupt, d.ID)
		}
		if d.Length == 0 {
			return nil, fmt.Errorf("%w: section %d is present with zero length", ErrSealedCorrupt, d.ID)
		}
		if d.Length%uint64(d.ElemSize) != 0 {
			return nil, fmt.Errorf("%w: section %d length %d not divisible by ElemSize %d", ErrSealedCorrupt, d.ID, d.Length, d.ElemSize)
		}
		if d.Offset < SectionAlign || d.Offset%SectionAlign != 0 {
			return nil, fmt.Errorf("%w: section %d offset %d misaligned", ErrSealedMisaligned, d.ID, d.Offset)
		}
		if d.Offset != expectedOff {
			return nil, fmt.Errorf("%w: section %d offset %d != expected %d", ErrSealedCorrupt, d.ID, d.Offset, expectedOff)
		}
		end, ok := checkedSizeAdd(d.Offset, d.Length, totalLen)
		if !ok {
			return nil, fmt.Errorf("%w: section %d range [%d, +%d) exceeds file size %d", ErrSealedCorrupt, d.ID, d.Offset, d.Length, totalLen)
		}
		alignedLen, ok := AlignUpSection(d.Length)
		if !ok {
			return nil, fmt.Errorf("%w: section %d aligned length overflow", ErrSealedCorrupt, d.ID)
		}
		alignedEnd, ok := checkedSizeAdd(d.Offset, alignedLen, totalLen)
		if !ok {
			return nil, fmt.Errorf("%w: section %d aligned end exceeds file size %d", ErrSealedCorrupt, d.ID, totalLen)
		}
		secBytes := data[d.Offset:end:end]
		if gotCRC := CRC32C(secBytes); gotCRC != d.CRC32C {
			return nil, fmt.Errorf("%w: section %d CRC32C got 0x%08x, want 0x%08x", ErrSealedChecksum, d.ID, gotCRC, d.CRC32C)
		}
		if !isAllZero(data[end:alignedEnd]) {
			return nil, fmt.Errorf("%w: section %d has non-zero alignment padding", ErrSealedCorrupt, d.ID)
		}
		expectedOff = alignedEnd
		descs[i] = d
	}
	if expectedOff != totalLen {
		return nil, fmt.Errorf("%w: unexpected trailing bytes (expected file size %d, got %d)", ErrSealedCorrupt, expectedOff, totalLen)
	}

	if opts.VerifyFullSHA256 {
		gotSHA := computeFullFileSHA256(data)
		if !bytes.Equal(gotSHA[:], hdr.FileSHA256[:]) {
			return nil, fmt.Errorf("%w: full-file SHA-256 mismatch", ErrSealedChecksum)
		}
	}

	var sidecarMeta []byte
	if hdr.MetaSize > 0 {
		sidecarMeta = data[metaStart:metaEnd:metaEnd]
	}

	return &SealedContainerV2{
		region:      region,
		header:      hdr,
		sections:    descs,
		sidecarMeta: sidecarMeta,
	}, nil
}

// Header returns a copy of the validated SealedHeaderV2.
func (c *SealedContainerV2) Header() SealedHeaderV2 { return c.header }

// OrdinalMeta returns the generation and dense ordinal metadata from the header.
func (c *SealedContainerV2) OrdinalMeta() OrdinalMeta {
	return OrdinalMeta{
		Generation: c.header.Generation,
		Count:      c.header.OrdinalCount,
		TierACount: c.header.TierACount,
	}
}

// SidecarMeta returns the read-only 3-index slice (cap == len) holding the
// sidecar-specific metadata from page 0.
func (c *SealedContainerV2) SidecarMeta() []byte { return c.sidecarMeta }

// Region returns the underlying MmapRegion.
func (c *SealedContainerV2) Region() *MmapRegion { return c.region }

// Sections returns a copy of the validated section descriptors.
func (c *SealedContainerV2) Sections() []SealedSectionDesc {
	out := make([]SealedSectionDesc, len(c.sections))
	copy(out, c.sections)
	return out
}

// Section returns the descriptor and 3-index read-only byte slice (cap == len)
// for section id, or ok=false if absent.
func (c *SealedContainerV2) Section(id uint32) (SealedSectionDesc, []byte, bool) {
	if c == nil || c.region == nil || !c.region.Pin() {
		return SealedSectionDesc{}, nil, false
	}
	defer c.region.Unpin()
	data := c.region.data
	for _, d := range c.sections {
		if d.ID == id {
			end := d.Offset + d.Length
			return d, data[d.Offset:end:end], true
		}
	}
	return SealedSectionDesc{}, nil, false
}

// SectionAlignedExtent returns the 64 KiB-aligned [offset, alignedLen) extent
// of desc suitable for page-aligned Madvise/Prewarm/Mlock calls.
func SectionAlignedExtent(desc SealedSectionDesc) (offset, alignedLen uint64) {
	if desc.Length == 0 {
		return 0, 0
	}
	al, ok := AlignUpSection(desc.Length)
	if !ok {
		return desc.Offset, desc.Length
	}
	return desc.Offset, al
}

// Close unmaps the underlying MmapRegion after draining pinned readers. Idempotent.
func (c *SealedContainerV2) Close() error {
	if c == nil || c.region == nil {
		return nil
	}
	return c.region.Close()
}

func encodeSealedHeaderV2(dst []byte, h SealedHeaderV2) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.Flags)
	binary.LittleEndian.PutUint32(dst[16:20], h.SectionAlign)
	binary.LittleEndian.PutUint32(dst[20:24], h.SectionCount)
	binary.LittleEndian.PutUint64(dst[24:32], h.Generation)
	binary.LittleEndian.PutUint32(dst[32:36], h.OrdinalCount)
	binary.LittleEndian.PutUint32(dst[36:40], h.TierACount)
	binary.LittleEndian.PutUint64(dst[40:48], h.FileSize)
	binary.LittleEndian.PutUint32(dst[48:52], h.MetaSize)
	binary.LittleEndian.PutUint32(dst[52:56], h.HeaderCRC32C)
	binary.LittleEndian.PutUint64(dst[56:64], h.Reserved0)
	copy(dst[64:96], h.FileSHA256[:])
	copy(dst[96:128], h.Reserved1[:])
}

func decodeSealedHeaderV2(src []byte) SealedHeaderV2 {
	var h SealedHeaderV2
	copy(h.Magic[:], src[0:8])
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	h.Flags = binary.LittleEndian.Uint32(src[12:16])
	h.SectionAlign = binary.LittleEndian.Uint32(src[16:20])
	h.SectionCount = binary.LittleEndian.Uint32(src[20:24])
	h.Generation = binary.LittleEndian.Uint64(src[24:32])
	h.OrdinalCount = binary.LittleEndian.Uint32(src[32:36])
	h.TierACount = binary.LittleEndian.Uint32(src[36:40])
	h.FileSize = binary.LittleEndian.Uint64(src[40:48])
	h.MetaSize = binary.LittleEndian.Uint32(src[48:52])
	h.HeaderCRC32C = binary.LittleEndian.Uint32(src[52:56])
	h.Reserved0 = binary.LittleEndian.Uint64(src[56:64])
	copy(h.FileSHA256[:], src[64:96])
	copy(h.Reserved1[:], src[96:128])
	return h
}

func encodeSealedSectionDesc(dst []byte, d SealedSectionDesc) {
	binary.LittleEndian.PutUint32(dst[0:4], d.ID)
	binary.LittleEndian.PutUint32(dst[4:8], d.Flags)
	binary.LittleEndian.PutUint64(dst[8:16], d.Offset)
	binary.LittleEndian.PutUint64(dst[16:24], d.Length)
	binary.LittleEndian.PutUint32(dst[24:28], d.CRC32C)
	binary.LittleEndian.PutUint32(dst[28:32], d.ElemSize)
}

func decodeSealedSectionDesc(src []byte) SealedSectionDesc {
	return SealedSectionDesc{
		ID:       binary.LittleEndian.Uint32(src[0:4]),
		Flags:    binary.LittleEndian.Uint32(src[4:8]),
		Offset:   binary.LittleEndian.Uint64(src[8:16]),
		Length:   binary.LittleEndian.Uint64(src[16:24]),
		CRC32C:   binary.LittleEndian.Uint32(src[24:28]),
		ElemSize: binary.LittleEndian.Uint32(src[28:32]),
	}
}

func computeHeaderPageCRC32C(page0 []byte) uint32 {
	var crc uint32
	crc = crc32.Update(crc, sealedCRC32CTable, page0[0:52])
	crc = crc32.Update(crc, sealedCRC32CTable, page0[56:SectionAlign])
	return crc
}

func computeFullFileSHA256(data []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(data[SectionAlign:])
	_, _ = h.Write(data[0:52])
	var zero4 [4]byte
	_, _ = h.Write(zero4[:])
	_, _ = h.Write(data[56:64])
	var zero32 [32]byte
	_, _ = h.Write(zero32[:])
	_, _ = h.Write(data[96:SectionAlign])
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func isAllZero(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

type sealedSectionWriter struct {
	w   io.Writer
	crc hash.Hash32
	sha hash.Hash
	n   uint64
}

func (s *sealedSectionWriter) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if n > 0 {
		chunk := p[:n]
		_, _ = s.crc.Write(chunk)
		_, _ = s.sha.Write(chunk)
		s.n += uint64(n)
	}
	return n, err
}
