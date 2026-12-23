package recfile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Open and OpenBytes validation and fault-guard behavior.
type OpenOption func(*openConfig)

type openConfig struct {
	expectedSchemaTag uint64
	verifyChecksum    bool
	panicOnFault      bool
}

func defaultOpenConfig() openConfig {
	return openConfig{
		verifyChecksum: true,
		panicOnFault:   true,
	}
}

// WithExpectedSchemaTag requires Header().SchemaTag to equal tag on Open when
// tag is non-zero, failing closed with ErrSchemaMismatch otherwise. Passing 0
// disables schema tag enforcement.
func WithExpectedSchemaTag(tag uint64) OpenOption {
	return func(c *openConfig) { c.expectedSchemaTag = tag }
}

// WithVerifyChecksum controls whether Open verifies Header().BodyChecksum
// against all body bytes (default true). Header invariants, size bounds,
// flags, and reserved-zero bytes are always verified regardless of this option.
func WithVerifyChecksum(verify bool) OpenOption {
	return func(c *openConfig) { c.verifyChecksum = verify }
}

// WithPanicOnFault controls whether Open, VerifyChecksum, and VerifyOrder
// execute under a region-scoped debug.SetPanicOnFault guard converting
// in-region OS memory faults into ErrFault (default true).
func WithPanicOnFault(enable bool) OpenOption {
	return func(c *openConfig) { c.panicOnFault = enable }
}

// Reader provides concurrent, zero-allocation read-only access to a VREC0001
// memory-mapped (or in-memory) fixed-width record file.
//
// Concurrency and lifetime:
//   - Every data-reading method pins the underlying storeio.MmapRegion via a
//     lock-free atomic reference count, so concurrent Close drains in-flight
//     readers before unmapping and post-close reads fail closed safely.
//   - AtSlice returns a zero-copy 3-index read-only subslice (cap == len ==
//     RecordSize()) valid only while the Reader remains open. Callers that
//     may Close the Reader concurrently must copy with At or iterate inside
//     ForEachRange*.
type Reader struct {
	region       *storeio.MmapRegion
	raw          []byte
	body         []byte
	header       Header
	count        uint64
	recSize      uint32
	keyOff       uint16
	keyLen       uint16
	keyOrder     uint32
	allowDup     bool
	panicOnFault bool
}

// Open memory-maps path read-only and validates the VREC0001 header, file
// geometry, reserved bytes, schema tag (when configured), and body XXH64
// checksum (enabled by default).
func Open(path string, opts ...OpenOption) (*Reader, error) {
	region, err := storeio.OpenMmapReadOnly(path)
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

// OpenBytes opens a VREC0001 image backed by an immutable in-memory byte slice.
// The caller must keep data immutable for the lifetime of the returned Reader.
func OpenBytes(data []byte, opts ...OpenOption) (*Reader, error) {
	if len(data) < HeaderSize {
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorrupt, len(data), HeaderSize)
	}
	region, err := storeio.NewReadOnlyRegionFromBytes(data)
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

func openRegion(region *storeio.MmapRegion, opts ...OpenOption) (*Reader, error) {
	if region == nil || region.Closed() {
		return nil, ErrClosed
	}
	if region.Size() < HeaderSize {
		_ = region.Close()
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorrupt, region.Size(), HeaderSize)
	}
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var out *Reader
	validate := func() error {
		data := region.Bytes()
		actualSize := uint64(len(data))
		if actualSize < HeaderSize {
			return fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorrupt, actualSize, HeaderSize)
		}

		hdr := decodeHeaderRaw(data[:HeaderSize])
		bodyBytes, err := validateLayoutLimit(hdr, actualSize, uint64(math.MaxInt))
		if err != nil {
			return err
		}
		if cfg.expectedSchemaTag != 0 && hdr.SchemaTag != cfg.expectedSchemaTag {
			return fmt.Errorf("%w: got 0x%x, want 0x%x", ErrSchemaMismatch, hdr.SchemaTag, cfg.expectedSchemaTag)
		}

		var body []byte
		if bodyBytes > 0 {
			end := HeaderSize + bodyBytes
			body = data[HeaderSize:end:end]
		}
		if cfg.verifyChecksum {
			if bodyBytes > 0 {
				_ = region.MadviseSequential()
			}
			got := computeFileChecksum(data[:HeaderSize], body)
			if got != hdr.BodyChecksum {
				return fmt.Errorf("%w: got 0x%016x, want 0x%016x", ErrChecksumMismatch, got, hdr.BodyChecksum)
			}
		}

		out = &Reader{
			region:       region,
			raw:          data[:actualSize:actualSize],
			body:         body,
			header:       hdr,
			count:        hdr.Count,
			recSize:      hdr.RecordSize,
			keyOff:       hdr.KeyOffset,
			keyLen:       hdr.KeyLen,
			keyOrder:     hdr.KeyOrder(),
			allowDup:     hdr.AllowDuplicateKeys(),
			panicOnFault: cfg.panicOnFault,
		}
		return nil
	}

	var err error
	if cfg.panicOnFault {
		err = mapStoreIOErr(storeio.WithPanicOnFaultRegion(region, validate))
	} else {
		err = func() error {
			if !region.Pin() {
				return ErrClosed
			}
			defer region.Unpin()
			return validate()
		}()
	}
	if err != nil {
		_ = region.Close()
		return nil, err
	}
	if out.count > 0 {
		_ = region.MadviseRandom()
	}
	return out, nil
}

// Close marks r closed, waits for any in-flight pinned readers to finish, and
// unmaps the backing region. Close is idempotent and concurrency-safe.
func (r *Reader) Close() error {
	if r == nil || r.region == nil {
		return nil
	}
	return r.region.Close()
}

// Closed reports whether r is nil or has been closed.
func (r *Reader) Closed() bool {
	return r == nil || r.region == nil || r.region.Closed()
}

// Header returns a copy of the validated VREC0001 header.
func (r *Reader) Header() Header {
	if r == nil {
		return Header{}
	}
	return r.header
}

// Count returns the number of fixed-width records recorded in the header.
func (r *Reader) Count() uint64 {
	if r == nil {
		return 0
	}
	return r.count
}

// RecordSize returns the fixed record width in bytes.
func (r *Reader) RecordSize() uint32 {
	if r == nil {
		return 0
	}
	return r.recSize
}

// VerifyChecksum recomputes the XXH64 checksum across all body bytes and the
// canonical 64-byte header (bytes [32..40) zeroed) and compares it against
// Header().BodyChecksum.
func (r *Reader) VerifyChecksum() error {
	return r.runGuarded(func() error {
		got := computeFileChecksum(r.raw[:HeaderSize], r.body)
		if got != r.header.BodyChecksum {
			return fmt.Errorf("%w: got 0x%016x, want 0x%016x", ErrChecksumMismatch, got, r.header.BodyChecksum)
		}
		return nil
	})
}

// VerifyOrder scans all records and verifies that embedded sort keys satisfy
// the monotonic ordering declared in Header().Flags. Returns nil for
// ordinal-only files (KeyLen == 0) or files with fewer than 2 records.
func (r *Reader) VerifyOrder() error {
	return r.runGuarded(func() error {
		if r.keyLen == 0 || r.count < 2 {
			return nil
		}
		body := r.body
		recSize := int(r.recSize)
		keyOff := int(r.keyOff)
		keyLen := int(r.keyLen)

		switch r.keyOrder {
		case KeyOrderUint32LE:
			prev := binary.LittleEndian.Uint32(body[keyOff : keyOff+4])
			for i := uint64(1); i < r.count; i++ {
				off := int(i)*recSize + keyOff
				cur := binary.LittleEndian.Uint32(body[off : off+4])
				if r.allowDup {
					if cur < prev {
						return fmt.Errorf("%w: record %d uint32 key %d < %d", ErrUnsortedKey, i, cur, prev)
					}
				} else if cur <= prev {
					return fmt.Errorf("%w: record %d uint32 key %d <= %d", ErrUnsortedKey, i, cur, prev)
				}
				prev = cur
			}
		case KeyOrderUint64LE:
			prev := binary.LittleEndian.Uint64(body[keyOff : keyOff+8])
			for i := uint64(1); i < r.count; i++ {
				off := int(i)*recSize + keyOff
				cur := binary.LittleEndian.Uint64(body[off : off+8])
				if r.allowDup {
					if cur < prev {
						return fmt.Errorf("%w: record %d uint64 key %d < %d", ErrUnsortedKey, i, cur, prev)
					}
				} else if cur <= prev {
					return fmt.Errorf("%w: record %d uint64 key %d <= %d", ErrUnsortedKey, i, cur, prev)
				}
				prev = cur
			}
		case KeyOrderBytes:
			prev := body[keyOff : keyOff+keyLen]
			for i := uint64(1); i < r.count; i++ {
				off := int(i)*recSize + keyOff
				cur := body[off : off+keyLen]
				cmp := bytes.Compare(cur, prev)
				if r.allowDup {
					if cmp < 0 {
						return fmt.Errorf("%w: record %d byte key precedes previous key", ErrUnsortedKey, i)
					}
				} else if cmp <= 0 {
					return fmt.Errorf("%w: record %d byte key not strictly greater than previous key", ErrUnsortedKey, i)
				}
				prev = cur
			}
		}
		return nil
	})
}

// WithFaultGuard pins r and invokes fn under a region-scoped
// debug.SetPanicOnFault(true) guard, converting any memory fault strictly
// inside r's mapped range into ErrFault. Callers must not invoke Close
// synchronously inside fn.
func (r *Reader) WithFaultGuard(fn func() error) error {
	if r == nil || r.region == nil {
		return ErrClosed
	}
	if fn == nil {
		if r.region.Closed() {
			return ErrClosed
		}
		return nil
	}
	return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r.region, fn))
}

func (r *Reader) runGuarded(fn func() error) error {
	if r == nil || r.region == nil {
		return ErrClosed
	}
	if r.panicOnFault {
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r.region, fn))
	}
	if !r.region.Pin() {
		return ErrClosed
	}
	defer r.region.Unpin()
	return fn()
}

// At copies the fixed-width record at ordinal index into dst[:RecordSize()]
// and reports whether index was in bounds, dst was large enough, and r was
// open. Zero allocations.
func (r *Reader) At(index uint64, dst []byte) bool {
	if r == nil || r.region == nil || index >= r.count || len(dst) < int(r.recSize) {
		return false
	}
	if !r.region.Pin() {
		return false
	}
	defer r.region.Unpin()
	recSize := int(r.recSize)
	off := int(index) * recSize
	copy(dst[:recSize], r.body[off:off+recSize])
	return true
}

// AtSlice returns a zero-copy, read-only 3-index subslice (cap == len ==
// RecordSize()) of the record at ordinal index.
//
// The returned slice aliases the underlying mapping and is only valid while r
// remains open. Callers that may close r concurrently must copy via At or read
// inside ForEachRange*. Zero allocations.
func (r *Reader) AtSlice(index uint64) ([]byte, bool) {
	if r == nil || r.region == nil || index >= r.count {
		return nil, false
	}
	if !r.region.Pin() {
		return nil, false
	}
	defer r.region.Unpin()
	recSize := int(r.recSize)
	off := int(index) * recSize
	end := off + recSize
	return r.body[off:end:end], true
}

// FindUint32 binary-searches a KeyOrderUint32LE file for key, copies the first
// matching record into dst[:RecordSize()], and reports whether a match was
// found. Returns false if r is closed, uses a different key order, has no
// match, or len(dst) < RecordSize(). Zero allocations.
func (r *Reader) FindUint32(key uint32, dst []byte) bool {
	if r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint32LE || r.keyLen != 4 || len(dst) < int(r.recSize) {
		return false
	}
	if !r.region.Pin() {
		return false
	}
	defer r.region.Unpin()
	idx, ok := r.lowerBoundUint32Pinned(key)
	if !ok {
		return false
	}
	recSize := int(r.recSize)
	off := int(idx) * recSize
	copy(dst[:recSize], r.body[off:off+recSize])
	return true
}

// RangeUint32 binary-searches a KeyOrderUint32LE file and returns the half-open
// ordinal interval [start, end) of all records matching key, or (0, 0) if none
// match, r is closed, or r does not use KeyOrderUint32LE. Zero allocations.
func (r *Reader) RangeUint32(key uint32) (start, end uint64) {
	if r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint32LE || r.keyLen != 4 {
		return 0, 0
	}
	if !r.region.Pin() {
		return 0, 0
	}
	defer r.region.Unpin()
	return r.rangeUint32Pinned(key)
}

// FindUint64 binary-searches a KeyOrderUint64LE file for key, copies the first
// matching record into dst[:RecordSize()], and reports whether a match was
// found. Returns false if r is closed, uses a different key order, has no
// match, or len(dst) < RecordSize(). Zero allocations.
func (r *Reader) FindUint64(key uint64, dst []byte) bool {
	if r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint64LE || r.keyLen != 8 || len(dst) < int(r.recSize) {
		return false
	}
	if !r.region.Pin() {
		return false
	}
	defer r.region.Unpin()
	idx, ok := r.lowerBoundUint64Pinned(key)
	if !ok {
		return false
	}
	recSize := int(r.recSize)
	off := int(idx) * recSize
	copy(dst[:recSize], r.body[off:off+recSize])
	return true
}

// RangeUint64 binary-searches a KeyOrderUint64LE file and returns the half-open
// ordinal interval [start, end) of all records matching key, or (0, 0) if none
// match, r is closed, or r does not use KeyOrderUint64LE. Zero allocations.
func (r *Reader) RangeUint64(key uint64) (start, end uint64) {
	if r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint64LE || r.keyLen != 8 {
		return 0, 0
	}
	if !r.region.Pin() {
		return 0, 0
	}
	defer r.region.Unpin()
	return r.rangeUint64Pinned(key)
}

// FindBytes binary-searches any keyed file (KeyOrderBytes, KeyOrderUint32LE,
// or KeyOrderUint64LE) using the raw KeyLen-byte key representation, copies
// the first matching record into dst[:RecordSize()], and reports whether a
// match was found. Zero allocations.
func (r *Reader) FindBytes(key []byte, dst []byte) bool {
	if r == nil || r.region == nil || r.count == 0 || r.keyLen == 0 || len(key) != int(r.keyLen) || len(dst) < int(r.recSize) {
		return false
	}
	if !r.region.Pin() {
		return false
	}
	defer r.region.Unpin()
	idx, ok := r.lowerBoundBytesPinned(key)
	if !ok {
		return false
	}
	recSize := int(r.recSize)
	off := int(idx) * recSize
	copy(dst[:recSize], r.body[off:off+recSize])
	return true
}

// RangeBytes binary-searches any keyed file using the raw KeyLen-byte key
// representation and returns the half-open ordinal interval [start, end) of
// matching records, or (0, 0) if absent, closed, or unkeyed. Zero allocations.
func (r *Reader) RangeBytes(key []byte) (start, end uint64) {
	if r == nil || r.region == nil || r.count == 0 || r.keyLen == 0 || len(key) != int(r.keyLen) {
		return 0, 0
	}
	if !r.region.Pin() {
		return 0, 0
	}
	defer r.region.Unpin()
	return r.rangeBytesPinned(key)
}

// ForEachRangeUint32 pins r once and invokes fn with a read-only 3-index slice
// (cap == len == RecordSize()) for each record matching key in a
// KeyOrderUint32LE file until all matches are visited or fn returns false.
//
// The mapping stays pinned across the entire loop so concurrent Close waits
// until iteration returns. Callers must not invoke Close synchronously inside
// fn or retain rec after fn returns. Zero allocations.
func (r *Reader) ForEachRangeUint32(key uint32, fn func(rec []byte) bool) {
	if fn == nil || r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint32LE || r.keyLen != 4 {
		return
	}
	if !r.region.Pin() {
		return
	}
	defer r.region.Unpin()
	start, end := r.rangeUint32Pinned(key)
	if start == end {
		return
	}
	r.visitRangePinned(start, end, fn)
}

// ForEachRangeUint64 pins r once and invokes fn for each record matching key
// in a KeyOrderUint64LE file until all matches are visited or fn returns false.
// Zero allocations.
func (r *Reader) ForEachRangeUint64(key uint64, fn func(rec []byte) bool) {
	if fn == nil || r == nil || r.region == nil || r.count == 0 || r.keyOrder != KeyOrderUint64LE || r.keyLen != 8 {
		return
	}
	if !r.region.Pin() {
		return
	}
	defer r.region.Unpin()
	start, end := r.rangeUint64Pinned(key)
	if start == end {
		return
	}
	r.visitRangePinned(start, end, fn)
}

// ForEachRangeBytes pins r once and invokes fn for each record matching key in
// any keyed file until all matches are visited or fn returns false. Zero
// allocations.
func (r *Reader) ForEachRangeBytes(key []byte, fn func(rec []byte) bool) {
	if fn == nil || r == nil || r.region == nil || r.count == 0 || r.keyLen == 0 || len(key) != int(r.keyLen) {
		return
	}
	if !r.region.Pin() {
		return
	}
	defer r.region.Unpin()
	start, end := r.rangeBytesPinned(key)
	if start == end {
		return
	}
	r.visitRangePinned(start, end, fn)
}

// ForEach pins r once and invokes fn with a read-only 3-index slice
// (cap == len == RecordSize()) for every record in ordinal order [0, Count())
// until all records are visited or fn returns false.
//
// The mapping stays pinned across the entire loop so concurrent Close waits
// until iteration returns. Callers must not invoke Close synchronously inside
// fn or retain rec after fn returns. Zero allocations.
func (r *Reader) ForEach(fn func(rec []byte) bool) {
	if fn == nil || r == nil || r.region == nil || r.count == 0 {
		return
	}
	if !r.region.Pin() {
		return
	}
	defer r.region.Unpin()
	r.visitRangePinned(0, r.count, fn)
}

func (r *Reader) visitRangePinned(start, end uint64, fn func(rec []byte) bool) {
	body := r.body
	recSize := int(r.recSize)
	for i := start; i < end; i++ {
		off := int(i) * recSize
		recEnd := off + recSize
		if !fn(body[off:recEnd:recEnd]) {
			return
		}
	}
}

func (r *Reader) lowerBoundUint32Pinned(key uint32) (uint64, bool) {
	n := r.count
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)

	lo, hi := uint64(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid)*recSize + keyOff
		if binary.LittleEndian.Uint32(body[off:off+4]) < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo)*recSize + keyOff
	if binary.LittleEndian.Uint32(body[off:off+4]) != key {
		return 0, false
	}
	return lo, true
}

func (r *Reader) rangeUint32Pinned(key uint32) (uint64, uint64) {
	lo, ok := r.lowerBoundUint32Pinned(key)
	if !ok {
		return 0, 0
	}
	if !r.allowDup {
		return lo, lo + 1
	}
	n := r.count
	next := lo + 1
	if next >= n {
		return lo, next
	}
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)
	nextOff := int(next)*recSize + keyOff
	if binary.LittleEndian.Uint32(body[nextOff:nextOff+4]) != key {
		return lo, next
	}
	uLo, uHi := next+1, n
	for uLo < uHi {
		mid := uLo + (uHi-uLo)/2
		mOff := int(mid)*recSize + keyOff
		if binary.LittleEndian.Uint32(body[mOff:mOff+4]) <= key {
			uLo = mid + 1
		} else {
			uHi = mid
		}
	}
	return lo, uLo
}

func (r *Reader) lowerBoundUint64Pinned(key uint64) (uint64, bool) {
	n := r.count
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)

	lo, hi := uint64(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid)*recSize + keyOff
		if binary.LittleEndian.Uint64(body[off:off+8]) < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo)*recSize + keyOff
	if binary.LittleEndian.Uint64(body[off:off+8]) != key {
		return 0, false
	}
	return lo, true
}

func (r *Reader) rangeUint64Pinned(key uint64) (uint64, uint64) {
	lo, ok := r.lowerBoundUint64Pinned(key)
	if !ok {
		return 0, 0
	}
	if !r.allowDup {
		return lo, lo + 1
	}
	n := r.count
	next := lo + 1
	if next >= n {
		return lo, next
	}
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)
	nextOff := int(next)*recSize + keyOff
	if binary.LittleEndian.Uint64(body[nextOff:nextOff+8]) != key {
		return lo, next
	}
	uLo, uHi := next+1, n
	for uLo < uHi {
		mid := uLo + (uHi-uLo)/2
		mOff := int(mid)*recSize + keyOff
		if binary.LittleEndian.Uint64(body[mOff:mOff+8]) <= key {
			uLo = mid + 1
		} else {
			uHi = mid
		}
	}
	return lo, uLo
}

func (r *Reader) lowerBoundBytesPinned(key []byte) (uint64, bool) {
	switch r.keyOrder {
	case KeyOrderUint32LE:
		return r.lowerBoundUint32Pinned(binary.LittleEndian.Uint32(key))
	case KeyOrderUint64LE:
		return r.lowerBoundUint64Pinned(binary.LittleEndian.Uint64(key))
	case KeyOrderBytes:
	default:
		return 0, false
	}
	n := r.count
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)
	keyLen := int(r.keyLen)

	lo, hi := uint64(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid)*recSize + keyOff
		if bytes.Compare(body[off:off+keyLen], key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo)*recSize + keyOff
	if !bytes.Equal(body[off:off+keyLen], key) {
		return 0, false
	}
	return lo, true
}

func (r *Reader) rangeBytesPinned(key []byte) (uint64, uint64) {
	switch r.keyOrder {
	case KeyOrderUint32LE:
		return r.rangeUint32Pinned(binary.LittleEndian.Uint32(key))
	case KeyOrderUint64LE:
		return r.rangeUint64Pinned(binary.LittleEndian.Uint64(key))
	case KeyOrderBytes:
	default:
		return 0, 0
	}
	lo, ok := r.lowerBoundBytesPinned(key)
	if !ok {
		return 0, 0
	}
	if !r.allowDup {
		return lo, lo + 1
	}
	n := r.count
	next := lo + 1
	if next >= n {
		return lo, next
	}
	body := r.body
	recSize := int(r.recSize)
	keyOff := int(r.keyOff)
	keyLen := int(r.keyLen)
	nextOff := int(next)*recSize + keyOff
	if !bytes.Equal(body[nextOff:nextOff+keyLen], key) {
		return lo, next
	}
	uLo, uHi := next+1, n
	for uLo < uHi {
		mid := uLo + (uHi-uLo)/2
		mOff := int(mid)*recSize + keyOff
		if bytes.Compare(body[mOff:mOff+keyLen], key) <= 0 {
			uLo = mid + 1
		} else {
			uHi = mid
		}
	}
	return lo, uLo
}

func mapStoreIOErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, storeio.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	case errors.Is(err, storeio.ErrSealedClosed):
		return fmt.Errorf("%w: %w", ErrClosed, err)
	case errors.Is(err, storeio.ErrMappedFault):
		return fmt.Errorf("%w: %w", ErrFault, err)
	case errors.Is(err, storeio.ErrSealedCorrupt):
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	default:
		return err
	}
}
