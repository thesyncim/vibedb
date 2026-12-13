package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/pierrec/lz4/v4"
)

const (
	OverflowPagePayloadHeaderSize = 60
	overflowPageVersion           = DevelopmentFormatVersion

	// OverflowFlagLZ4 marks that the piece bytes after the 60-byte overflow
	// payload header are an LZ4 block encoding the piece's declared uncompressed
	// length (payload[56:60]). Because flags occupy the existing reserved 4-byte
	// header slot [4:8], compression adds zero framing overhead.
	OverflowFlagLZ4 uint32 = 1 << 0

	// MaxOverflowValueBytes bounds the uncompressed length of a single overflow
	// piece admitted by the overflow codec so untrusted headers cannot trigger
	// oversized buffer allocations or integer overflow.
	MaxOverflowValueBytes = uint64(MaxPhysicalPageSize)

	// overflowLZ4MinBytes skips LZ4 attempts on tiny pieces where block framing
	// cannot beat the 12.5% space-savings threshold.
	overflowLZ4MinBytes = 32

	// overflowLZ4MaxPooledScratchBytes caps retained per-entry scratch capacity
	// in overflowLZ4Pool so multi-megabyte outliers do not pin large slabs while
	// keeping warm 2 KiB..1 MiB overflow workloads at 0 allocs/op.
	overflowLZ4MaxPooledScratchBytes = (1 << 20) + (64 << 10)
)

// ErrOverflowPageCorrupt reports a malformed separately checksummed large-
// value extent.
var ErrOverflowPageCorrupt = errors.New("vibedb: corrupt Store overflow page")

type overflowLZ4Scratch struct {
	comp lz4.Compressor
	buf  []byte
}

var overflowLZ4Pool = sync.Pool{
	New: func() any { return &overflowLZ4Scratch{} },
}

func acquireOverflowLZ4Scratch(minBuf int) (*overflowLZ4Scratch, []byte) {
	s := overflowLZ4Pool.Get().(*overflowLZ4Scratch)
	if minBuf <= 0 {
		return s, nil
	}
	if cap(s.buf) >= minBuf {
		return s, s.buf[:minBuf]
	}
	if minBuf <= overflowLZ4MaxPooledScratchBytes {
		s.buf = make([]byte, minBuf)
		return s, s.buf
	}
	return s, make([]byte, minBuf)
}

func releaseOverflowLZ4Scratch(s *overflowLZ4Scratch) {
	if cap(s.buf) > overflowLZ4MaxPooledScratchBytes {
		s.buf = nil
	}
	overflowLZ4Pool.Put(s)
}

// overflowLZ4SavesSpace reports whether storing compressedLen bytes saves at
// least 12.5% compared to raw uncompressedLen bytes (compressedLen <= 7/8 *
// uncompressedLen). Header overhead is zero because OverflowFlagLZ4 lives in
// the existing 60-byte payload header.
func overflowLZ4SavesSpace(compressedLen, uncompressedLen int) bool {
	if compressedLen <= 0 || uncompressedLen < overflowLZ4MinBytes {
		return false
	}
	return uint64(compressedLen) <= uint64(uncompressedLen)*7/8
}

// overflowLZ4LengthPlausible enforces the mathematical upper bound of LZ4 block
// decompression before any destination buffer is sized. Every byte of a valid
// LZ4 block can expand to at most 255 output bytes (plus constant sequence
// framing slack), so a tiny compressed payload claiming a multi-megabyte
// uncompressed length fails closed immediately without allocating.
func overflowLZ4LengthPlausible(storedLen int, uncompressedLen uint64) bool {
	if storedLen <= 0 || uncompressedLen == 0 ||
		uncompressedLen > MaxOverflowValueBytes ||
		uncompressedLen > uint64(maxIntValue) ||
		uint64(storedLen) >= uncompressedLen {
		return false
	}
	return uncompressedLen <= uint64(storedLen)*255+24
}

func overflowExtentForStored(storedLen int, allocationQuantum uint32) (uint32, bool) {
	if storedLen <= 0 || !validPhysicalPageSize(allocationQuantum) {
		return 0, false
	}
	raw, ok := checkedSizeAdd(
		uint64(PageHeaderSize+PageTrailerSize+OverflowPagePayloadHeaderSize),
		uint64(storedLen),
		uint64(MaxPhysicalPageSize),
	)
	if !ok {
		return 0, false
	}
	quantum := uint64(allocationQuantum)
	if rem := raw % quantum; rem != 0 {
		raw, ok = checkedSizeAdd(raw, quantum-rem, uint64(MaxPhysicalPageSize))
		if !ok {
			return 0, false
		}
	}
	if raw < quantum || raw > uint64(MaxPhysicalPageSize) {
		return 0, false
	}
	extent := uint32(raw)
	if !validPageExtentSize(PageOverflow, extent) {
		return 0, false
	}
	return extent, true
}

// OverflowCompressBlockBound returns the worst-case compressed scratch size
// needed by PrepareOverflowPiece for an uncompressed piece of n bytes.
func OverflowCompressBlockBound(n int) int {
	if n <= 0 || uint64(n) > MaxOverflowValueBytes {
		return 0
	}
	return lz4.CompressBlockBound(n)
}

// OverflowPageHeader describes one ordered piece of a JSON value. Offset is
// the uncompressed byte position of the piece in the complete value, and Total
// is the complete uncompressed value length. Next is zero only for the final
// piece.
type OverflowPageHeader struct {
	StoreID    [16]byte
	Generation uint64
	LogicalID  uint64
	PageSize   uint32
	Total      uint64
	Offset     uint64
	Next       PageRef
}

// OverflowPreparedPiece is a pre-compressed (or raw-bypassed) overflow piece
// ready for exact-quantum extent allocation and zero-recompression encoding.
// Its fields are private so only PrepareOverflowPiece can mint a valid layout.
type OverflowPreparedPiece struct {
	stored          []byte
	uncompressedLen int
	flags           uint32
	extentSize      uint32
}

// Stored returns the exact bytes to place in the overflow payload (LZ4 block if
// Compressed, otherwise the original raw piece).
func (p OverflowPreparedPiece) Stored() []byte { return p.stored }

// StoredLen returns the on-disk payload byte length (excluding the 60-byte
// overflow payload header).
func (p OverflowPreparedPiece) StoredLen() int { return len(p.stored) }

// UncompressedLen returns the logical uncompressed piece length in bytes.
func (p OverflowPreparedPiece) UncompressedLen() int { return p.uncompressedLen }

// ExtentSize returns the minimum quantum-aligned PageOverflow extent size that
// holds this piece.
func (p OverflowPreparedPiece) ExtentSize() uint32 { return p.extentSize }

// Compressed reports whether LZ4 compression met the 12.5% space-savings gate.
func (p OverflowPreparedPiece) Compressed() bool { return p.flags&OverflowFlagLZ4 != 0 }

// Flags returns the canonical overflow payload header flags word.
func (p OverflowPreparedPiece) Flags() uint32 { return p.flags }

// PrepareOverflowPiece evaluates transparent LZ4 compression for data once and
// computes the minimum quantum-aligned extent size. When cap(scratch) is at
// least lz4.CompressBlockBound(len(data)), compression runs with zero
// allocations; if LZ4 saves at least 12.5%, the returned piece borrows scratch
// and sets OverflowFlagLZ4, otherwise it borrows data uncompressed.
func PrepareOverflowPiece(scratch, data []byte, allocationQuantum uint32) (OverflowPreparedPiece, error) {
	if len(data) == 0 || uint64(len(data)) > MaxOverflowValueBytes || !validPhysicalPageSize(allocationQuantum) {
		return OverflowPreparedPiece{}, fmt.Errorf("%w: overflow piece length or quantum", ErrInvalidWrite)
	}
	stored := data
	var flags uint32
	if len(data) >= overflowLZ4MinBytes {
		bound := lz4.CompressBlockBound(len(data))
		if bound > 0 && bound <= maxIntValue {
			var compDst []byte
			if cap(scratch) >= bound {
				compDst = scratch[:bound]
			} else {
				compDst = make([]byte, bound)
			}
			s, _ := acquireOverflowLZ4Scratch(0)
			n, err := s.comp.CompressBlock(data, compDst)
			releaseOverflowLZ4Scratch(s)
			if err == nil && overflowLZ4SavesSpace(n, len(data)) {
				stored = compDst[:n:n]
				flags = OverflowFlagLZ4
			}
		}
	}
	extent, ok := overflowExtentForStored(len(stored), allocationQuantum)
	if !ok {
		return OverflowPreparedPiece{}, fmt.Errorf("%w: overflow extent size", ErrInvalidWrite)
	}
	return OverflowPreparedPiece{
		stored:          stored[:len(stored):len(stored)],
		uncompressedLen: len(data),
		flags:           flags,
		extentSize:      extent,
	}, nil
}

// OverflowPageCompressedExtentSize reports the minimum quantum-aligned extent
// size and stored payload length for data after applying the transparent LZ4
// savings gate. Warm calls run with zero allocations using the pooled LZ4
// scratch buffer.
func OverflowPageCompressedExtentSize(data []byte, allocationQuantum uint32) (extentSize uint32, storedLen int, compressed bool, err error) {
	if len(data) == 0 || uint64(len(data)) > MaxOverflowValueBytes || !validPhysicalPageSize(allocationQuantum) {
		return 0, 0, false, fmt.Errorf("%w: overflow piece length or quantum", ErrInvalidWrite)
	}
	storedLen = len(data)
	if len(data) >= overflowLZ4MinBytes {
		bound := lz4.CompressBlockBound(len(data))
		if bound > 0 && bound <= maxIntValue {
			s, workBuf := acquireOverflowLZ4Scratch(bound)
			n, compErr := s.comp.CompressBlock(data, workBuf)
			releaseOverflowLZ4Scratch(s)
			if compErr == nil && overflowLZ4SavesSpace(n, len(data)) {
				storedLen = n
				compressed = true
			}
		}
	}
	extent, ok := overflowExtentForStored(storedLen, allocationQuantum)
	if !ok {
		return 0, 0, false, fmt.Errorf("%w: overflow extent size", ErrInvalidWrite)
	}
	return extent, storedLen, compressed, nil
}

// OverflowPageView is one checksum- and integrity-verified overflow value piece.
type OverflowPageView struct {
	header          OverflowPageHeader
	raw             []byte
	uncompressedLen uint32
	flags           uint32
}

// EncodeOverflowPage writes one complete value piece, transparently applying
// LZ4 block compression when it saves at least 12.5% of the piece bytes.
// allocationQuantum is the Store's base page size; overflow extents may be any
// whole number of allocation quanta and every physical offset remains
// quantum-aligned. Warm calls perform zero allocations via pooled LZ4 scratch.
func EncodeOverflowPage(dst []byte, header OverflowPageHeader, data []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) ([]byte, error) {
	if len(data) == 0 || uint64(len(data)) > MaxOverflowValueBytes {
		return nil, fmt.Errorf("%w: overflow identity, bounds, or location", ErrInvalidWrite)
	}
	var (
		s       *overflowLZ4Scratch
		workBuf []byte
		stored  = data
		flags   uint32
	)
	if len(data) >= overflowLZ4MinBytes {
		bound := lz4.CompressBlockBound(len(data))
		if bound > 0 && bound <= maxIntValue {
			s, workBuf = acquireOverflowLZ4Scratch(bound)
			n, err := s.comp.CompressBlock(data, workBuf)
			if err == nil && overflowLZ4SavesSpace(n, len(data)) {
				stored = workBuf[:n]
				flags = OverflowFlagLZ4
			}
		}
	}
	page, err := encodeOverflowPageStored(dst, header, stored, len(data), flags, fileEnd, nextLogicalID, allocationQuantum)
	if s != nil {
		releaseOverflowLZ4Scratch(s)
	}
	return page, err
}

// EncodePreparedOverflowPage encodes a piece previously prepared by
// PrepareOverflowPiece without re-compressing its bytes.
func EncodePreparedOverflowPage(dst []byte, header OverflowPageHeader, piece OverflowPreparedPiece, fileEnd, nextLogicalID uint64, allocationQuantum uint32) ([]byte, error) {
	if piece.uncompressedLen <= 0 || len(piece.stored) == 0 || piece.flags&^OverflowFlagLZ4 != 0 {
		return nil, fmt.Errorf("%w: prepared overflow piece", ErrInvalidWrite)
	}
	if piece.Compressed() {
		if !overflowLZ4SavesSpace(len(piece.stored), piece.uncompressedLen) {
			return nil, fmt.Errorf("%w: prepared overflow piece", ErrInvalidWrite)
		}
	} else if len(piece.stored) != piece.uncompressedLen {
		return nil, fmt.Errorf("%w: prepared overflow piece", ErrInvalidWrite)
	}
	return encodeOverflowPageStored(dst, header, piece.stored, piece.uncompressedLen, piece.flags, fileEnd, nextLogicalID, allocationQuantum)
}

func encodeOverflowPageStored(
	dst []byte,
	header OverflowPageHeader,
	stored []byte,
	uncompressedLen int,
	flags uint32,
	fileEnd, nextLogicalID uint64,
	allocationQuantum uint32,
) ([]byte, error) {
	if err := validateOverflowPageStored(
		header, uint64(uncompressedLen), len(stored), flags&OverflowFlagLZ4 != 0,
		fileEnd, nextLogicalID, allocationQuantum,
	); err != nil {
		return nil, err
	}
	payloadLength := OverflowPagePayloadHeaderSize + len(stored)
	// The payload header and stored bytes below fill the payload exactly, so
	// the page is written in one pass rather than cleared and then overwritten.
	payload, err := initPageAroundPayload(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation, LogicalID: header.LogicalID,
		PageSize: header.PageSize, PayloadLength: uint32(payloadLength), Kind: PageOverflow,
	})
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], overflowPageVersion)
	binary.LittleEndian.PutUint32(payload[4:8], flags)
	encodePageRef(payload[8:8+PageRefSize], header.Next)
	binary.LittleEndian.PutUint64(payload[40:48], header.Total)
	binary.LittleEndian.PutUint64(payload[48:56], header.Offset)
	binary.LittleEndian.PutUint32(payload[56:60], uint32(uncompressedLen))
	copy(payload[OverflowPagePayloadHeaderSize:], stored)
	page := dst[:int(header.PageSize)]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// OpenOverflowPage validates one complete value piece (including LZ4 stream
// integrity when compressed) against the selecting state-root bounds.
func OpenOverflowPage(src []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageView, error) {
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return OverflowPageView{}, fmt.Errorf("%w: %w", ErrOverflowPageCorrupt, err)
	}
	return openOverflowPagePayload(pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
}

// AdmittedCachedOverflowPage validates and opens an overflow page whose
// enclosing page checksum and identity were already verified by PageCache
// admission. It performs all structural, snapshot-bound, and LZ4 integrity
// checks without re-hashing the page CRC32C.
func AdmittedCachedOverflowPage(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageView, error) {
	if pageHeader.PayloadLength != uint32(len(payload)) {
		return OverflowPageView{}, fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	return openOverflowPagePayload(pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
}

// ValidateOverflowPage verifies an overflow page's CRC32C, structure, bounds,
// and (when LZ4-compressed) decompression integrity using pooled scratch with
// zero warm allocations.
func ValidateOverflowPage(src []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageHeader, error) {
	view, err := OpenOverflowPage(src, fileEnd, nextLogicalID, allocationQuantum)
	if err != nil {
		return OverflowPageHeader{}, err
	}
	return view.header, nil
}

// ValidateAdmittedCachedOverflowPage verifies an already CRC-admitted overflow
// page's structure, bounds, and LZ4 decompression integrity with zero warm
// allocations.
func ValidateAdmittedCachedOverflowPage(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageHeader, error) {
	view, err := AdmittedCachedOverflowPage(pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
	if err != nil {
		return OverflowPageHeader{}, err
	}
	return view.header, nil
}

// PeekAdmittedCachedOverflowHeader validates an already CRC-admitted overflow
// page's header, bounds, and length plausibility without decompressing its
// payload. Callers that must enforce admission or reserve destination capacity
// before decoding call this first and then decode in one pass with
// ReadAdmittedCachedOverflowPage.
func PeekAdmittedCachedOverflowHeader(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageHeader, error) {
	if pageHeader.PayloadLength != uint32(len(payload)) {
		return OverflowPageHeader{}, fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	header, _, _, _, err := parseOverflowPagePayload(pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
	if err != nil {
		return OverflowPageHeader{}, err
	}
	return header, nil
}

// CarryAdmittedCachedOverflowPiece validates an already CRC-admitted overflow
// page's structure and bounds, appends its stored bytes to arena, and returns
// its header and a prepared piece that borrows the appended copy, with the
// grown arena. The stored bytes are carried, not decoded: encoding the piece
// under a new identity with EncodePreparedOverflowPage writes them unchanged,
// so moving a chain to new extents costs no LZ4 work, and the page equals the
// one PrepareOverflowPiece and EncodePreparedOverflowPage make from the
// piece's uncompressed bytes. Readers verify the LZ4 stream of the new page as
// they do of any page. Earlier pieces stay valid when arena grows.
func CarryAdmittedCachedOverflowPiece(
	arena []byte, pageHeader PageHeader, payload []byte,
	fileEnd, nextLogicalID uint64, allocationQuantum uint32,
) (OverflowPageHeader, OverflowPreparedPiece, []byte, error) {
	if pageHeader.PayloadLength != uint32(len(payload)) {
		return OverflowPageHeader{}, OverflowPreparedPiece{}, arena,
			fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	header, stored, uncompressedLen, flags, err := parseOverflowPagePayload(
		pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum,
	)
	if err != nil {
		return OverflowPageHeader{}, OverflowPreparedPiece{}, arena, err
	}
	extent, ok := overflowExtentForStored(len(stored), allocationQuantum)
	if !ok || flags&OverflowFlagLZ4 != 0 &&
		!overflowLZ4SavesSpace(len(stored), int(uncompressedLen)) {
		return OverflowPageHeader{}, OverflowPreparedPiece{}, arena,
			fmt.Errorf("%w: carried piece layout", ErrOverflowPageCorrupt)
	}
	start := len(arena)
	arena = append(arena, stored...)
	return header, OverflowPreparedPiece{
		stored:          arena[start:len(arena):len(arena)],
		uncompressedLen: int(uncompressedLen),
		flags:           flags,
		extentSize:      extent,
	}, arena, nil
}

// ReadOverflowPage validates one overflow page and appends its uncompressed
// piece bytes directly into dst in a single pass. When dst has sufficient spare
// capacity, both raw and LZ4-compressed reads perform zero allocations.
func ReadOverflowPage(dst, src []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageHeader, []byte, error) {
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return OverflowPageHeader{}, dst, fmt.Errorf("%w: %w", ErrOverflowPageCorrupt, err)
	}
	return readOverflowPagePayload(dst, pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
}

// ReadAdmittedCachedOverflowPage validates an already CRC-admitted overflow
// page and appends its uncompressed piece bytes directly into dst in a single
// pass with zero allocations when dst has sufficient capacity.
func ReadAdmittedCachedOverflowPage(dst []byte, pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageHeader, []byte, error) {
	if pageHeader.PayloadLength != uint32(len(payload)) {
		return OverflowPageHeader{}, dst, fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	return readOverflowPagePayload(dst, pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum)
}

func parseOverflowPagePayload(
	pageHeader PageHeader,
	payload []byte,
	fileEnd, nextLogicalID uint64,
	allocationQuantum uint32,
) (header OverflowPageHeader, stored []byte, uncompressedLen uint32, flags uint32, err error) {
	if pageHeader.Kind != PageOverflow || len(payload) < OverflowPagePayloadHeaderSize ||
		binary.LittleEndian.Uint32(payload[0:4]) != overflowPageVersion ||
		!pageRefReservedZero(payload[8:8+PageRefSize]) {
		return OverflowPageHeader{}, nil, 0, 0, fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	flags = binary.LittleEndian.Uint32(payload[4:8])
	if flags&^OverflowFlagLZ4 != 0 {
		return OverflowPageHeader{}, nil, 0, 0, fmt.Errorf("%w: header, version, or reserved bytes", ErrOverflowPageCorrupt)
	}
	header = OverflowPageHeader{
		StoreID: pageHeader.StoreID, Generation: pageHeader.Generation,
		LogicalID: pageHeader.LogicalID, PageSize: pageHeader.PageSize,
		Next:   decodePageRef(payload[8 : 8+PageRefSize]),
		Total:  binary.LittleEndian.Uint64(payload[40:48]),
		Offset: binary.LittleEndian.Uint64(payload[48:56]),
	}
	uncompressedLen = binary.LittleEndian.Uint32(payload[56:60])
	stored = payload[OverflowPagePayloadHeaderSize:]
	stored = stored[:len(stored):len(stored)]
	compressed := flags&OverflowFlagLZ4 != 0
	if validateOverflowPageStored(
		header, uint64(uncompressedLen), len(stored), compressed,
		fileEnd, nextLogicalID, allocationQuantum,
	) != nil {
		return OverflowPageHeader{}, nil, 0, 0, fmt.Errorf("%w: value bounds, link, or location", ErrOverflowPageCorrupt)
	}
	return header, stored, uncompressedLen, flags, nil
}

func openOverflowPagePayload(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64, allocationQuantum uint32) (OverflowPageView, error) {
	header, stored, uncompressedLen, flags, err := parseOverflowPagePayload(
		pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum,
	)
	if err != nil {
		return OverflowPageView{}, err
	}
	if flags&OverflowFlagLZ4 != 0 {
		if err := validateOverflowLZ4Payload(stored, int(uncompressedLen)); err != nil {
			return OverflowPageView{}, err
		}
	}
	return OverflowPageView{
		header:          header,
		raw:             stored,
		uncompressedLen: uncompressedLen,
		flags:           flags,
	}, nil
}

func readOverflowPagePayload(
	dst []byte,
	pageHeader PageHeader,
	payload []byte,
	fileEnd, nextLogicalID uint64,
	allocationQuantum uint32,
) (OverflowPageHeader, []byte, error) {
	header, stored, uncompressedLen, flags, err := parseOverflowPagePayload(
		pageHeader, payload, fileEnd, nextLogicalID, allocationQuantum,
	)
	if err != nil {
		return OverflowPageHeader{}, dst, err
	}
	view := OverflowPageView{
		header:          header,
		raw:             stored,
		uncompressedLen: uncompressedLen,
		flags:           flags,
	}
	out, err := view.AppendData(dst)
	if err != nil {
		return OverflowPageHeader{}, dst, err
	}
	return header, out, nil
}

func validateOverflowLZ4Payload(stored []byte, uncompressedLen int) error {
	if !overflowLZ4LengthPlausible(len(stored), uint64(uncompressedLen)) {
		return fmt.Errorf("%w: lz4 length bounds", ErrOverflowPageCorrupt)
	}
	s, workBuf := acquireOverflowLZ4Scratch(uncompressedLen)
	n, err := lz4.UncompressBlock(stored, workBuf)
	releaseOverflowLZ4Scratch(s)
	if err != nil || n != uncompressedLen {
		return fmt.Errorf("%w: lz4 decode", ErrOverflowPageCorrupt)
	}
	return nil
}

// Header returns value-only piece metadata.
func (v OverflowPageView) Header() OverflowPageHeader { return v.header }

// Compressed reports whether this overflow piece is stored LZ4-compressed.
func (v OverflowPageView) Compressed() bool { return v.flags&OverflowFlagLZ4 != 0 }

// Flags returns the canonical overflow payload flags word.
func (v OverflowPageView) Flags() uint32 { return v.flags }

// StoredLen returns the on-disk byte length of the piece payload (after the
// 60-byte overflow payload header).
func (v OverflowPageView) StoredLen() int { return len(v.raw) }

// UncompressedLen returns the uncompressed byte length of this piece.
func (v OverflowPageView) UncompressedLen() int { return int(v.uncompressedLen) }

// StoredData returns the capacity-clipped raw on-disk payload bytes (borrowed
// from the enclosing page; LZ4-compressed when Compressed is true).
func (v OverflowPageView) StoredData() []byte { return v.raw }

// AppendData appends the uncompressed piece bytes directly to dst. When dst has
// sufficient spare capacity, both raw and LZ4-compressed pages decode with zero
// allocations.
func (v OverflowPageView) AppendData(dst []byte) ([]byte, error) {
	if !v.Compressed() {
		return append(dst, v.raw...), nil
	}
	need := int(v.uncompressedLen)
	if !overflowLZ4LengthPlausible(len(v.raw), uint64(need)) {
		return dst, fmt.Errorf("%w: lz4 length bounds", ErrOverflowPageCorrupt)
	}
	start := len(dst)
	if start > maxIntValue-need {
		return dst, fmt.Errorf("%w: overflow destination size", ErrOverflowPageCorrupt)
	}
	if cap(dst)-start >= need {
		dst = dst[:start+need]
	} else {
		dst = slices.Grow(dst, need)
		dst = dst[:start+need]
	}
	n, err := lz4.UncompressBlock(v.raw, dst[start:])
	if err != nil || n != need {
		return dst[:start], fmt.Errorf("%w: lz4 decode", ErrOverflowPageCorrupt)
	}
	return dst, nil
}

// Data returns the capacity-clipped uncompressed piece bytes. For uncompressed
// pages this borrows the page buffer with zero allocations; for LZ4-compressed
// pages it materializes the decompressed bytes. Callers that reuse a buffer
// should prefer AppendData or ReadOverflowPage for zero-allocation decoding.
func (v OverflowPageView) Data() []byte {
	if !v.Compressed() {
		return v.raw
	}
	if v.uncompressedLen == 0 {
		return nil
	}
	out := make([]byte, int(v.uncompressedLen))
	n, err := lz4.UncompressBlock(v.raw, out)
	if err != nil || n != int(v.uncompressedLen) {
		return nil
	}
	return out[:n:n]
}

func validateOverflowPageStored(
	header OverflowPageHeader,
	uncompressedLen uint64,
	storedLen int,
	compressed bool,
	fileEnd, nextLogicalID uint64,
	allocationQuantum uint32,
) error {
	if header.StoreID == ([16]byte{}) || header.Generation == 0 ||
		header.LogicalID == 0 || header.LogicalID >= nextLogicalID ||
		!validPageExtentSize(PageOverflow, header.PageSize) ||
		!validPhysicalPageSize(allocationQuantum) ||
		header.PageSize < allocationQuantum || header.PageSize%allocationQuantum != 0 {
		return fmt.Errorf("%w: overflow identity, bounds, or location", ErrInvalidWrite)
	}
	maxStored := uint64(header.PageSize) - PageHeaderSize - PageTrailerSize - OverflowPagePayloadHeaderSize
	if storedLen <= 0 || uint64(storedLen) > maxStored ||
		uncompressedLen == 0 || uncompressedLen > MaxOverflowValueBytes ||
		uncompressedLen > uint64(maxIntValue) ||
		header.Total == 0 || header.Offset >= header.Total || uncompressedLen > header.Total-header.Offset {
		return fmt.Errorf("%w: overflow identity, bounds, or location", ErrInvalidWrite)
	}
	if compressed {
		if !overflowLZ4LengthPlausible(storedLen, uncompressedLen) {
			return fmt.Errorf("%w: overflow compressed bounds", ErrInvalidWrite)
		}
	} else if uint64(storedLen) != uncompressedLen {
		return fmt.Errorf("%w: overflow raw length mismatch", ErrInvalidWrite)
	}
	end := header.Offset + uncompressedLen
	if header.Next == (PageRef{}) {
		if end != header.Total {
			return fmt.Errorf("%w: truncated final overflow piece", ErrInvalidWrite)
		}
		return nil
	}
	if end >= header.Total || !pageRefWithinFile(header.Next, PageOverflow, header, fileEnd, nextLogicalID, allocationQuantum) ||
		header.Next.LogicalID <= header.LogicalID {
		return fmt.Errorf("%w: overflow continuation", ErrInvalidWrite)
	}
	return nil
}

func pageRefWithinFile(ref PageRef, kind PageKind, header OverflowPageHeader, fileEnd, nextLogicalID uint64, allocationQuantum uint32) bool {
	quantum := uint64(allocationQuantum)
	length := uint64(ref.Length)
	layout, err := MutableStoreLayout(allocationQuantum)
	if err != nil {
		return false
	}
	return fileEnd >= layout.DataStart && fileEnd <= maxSuperblockFileOffset && fileEnd%quantum == 0 &&
		ref.Kind == kind &&
		validPageExtentSize(PageOverflow, ref.Length) &&
		ref.Length >= allocationQuantum && ref.Length%allocationQuantum == 0 &&
		ref.Generation != 0 && ref.Generation <= header.Generation &&
		ref.LogicalID != 0 && ref.LogicalID < nextLogicalID && ref.LogicalID != header.LogicalID &&
		ref.Offset >= layout.DataStart && ref.Offset%quantum == 0 &&
		ref.Offset <= maxSuperblockFileOffset && length <= fileEnd && ref.Offset <= fileEnd-length
}
