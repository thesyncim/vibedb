package recfile

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

// VREC0001 binary format constants.
const (
	// Magic identifies the VREC0001 fixed-width record sidecar format.
	Magic = "VREC0001"

	// HeaderSize is the exact serialized size of a VREC0001 header in bytes.
	HeaderSize = 64

	// MaxRecordSize is the maximum permitted fixed record width in bytes (64 KiB).
	MaxRecordSize uint32 = 65536

	headerChecksumOff = 32
	headerChecksumEnd = 40
)

// Header flag bits and key ordering modes stored in Header.Flags (bytes 40..44).
const (
	keyOrderMask uint32 = 0xFF

	// KeyOrderBytes orders sort keys lexicographically byte-by-byte (default).
	KeyOrderBytes uint32 = 0

	// KeyOrderUint32LE orders 4-byte little-endian uint32 sort keys numerically.
	// Requires KeyLen == 4.
	KeyOrderUint32LE uint32 = 1

	// KeyOrderUint64LE orders 8-byte little-endian uint64 sort keys numerically.
	// Requires KeyLen == 8.
	KeyOrderUint64LE uint32 = 2

	// FlagAllowDuplicateKeys permits equal adjacent sort keys (non-decreasing
	// order) so Range* lookups return contiguous matching intervals.
	FlagAllowDuplicateKeys uint32 = 1 << 8

	knownFlagsMask uint32 = keyOrderMask | FlagAllowDuplicateKeys
)

var magicBytes = [8]byte{'V', 'R', 'E', 'C', '0', '0', '0', '1'}

// Header describes the 64-byte little-endian VREC0001 file header at offset 0.
//
// Binary layout (64 bytes, little-endian):
//
//	[0..8)   Magic        [8]byte   "VREC0001"
//	[8..12)  RecordSize   uint32    fixed record width in bytes (1..MaxRecordSize)
//	[12..14) KeyOffset    uint16    sort-key byte offset within each record
//	[14..16) KeyLen       uint16    sort-key length in bytes (0 = ordinal-only)
//	[16..24) Count        uint64    number of fixed-width records
//	[24..32) SchemaTag    uint64    opaque caller-defined schema tag
//	[32..40) BodyChecksum uint64    XXH64 digest over all body bytes followed by
//	                                the canonical 64-byte header with bytes [32..40) zeroed
//	[40..44) Flags        uint32    key-order mode (bits 0..7) and option flags
//	[44..64) Reserved     [20]byte  must be all zero
type Header struct {
	Magic        [8]byte
	RecordSize   uint32
	KeyOffset    uint16
	KeyLen       uint16
	Count        uint64
	SchemaTag    uint64
	BodyChecksum uint64
	Flags        uint32
	Reserved     [20]byte
}

// KeyOrder returns the key ordering mode encoded in h.Flags.
func (h Header) KeyOrder() uint32 {
	return h.Flags & keyOrderMask
}

// AllowDuplicateKeys reports whether FlagAllowDuplicateKeys is set in h.Flags.
func (h Header) AllowDuplicateKeys() bool {
	return (h.Flags & FlagAllowDuplicateKeys) != 0
}

// HasKey reports whether records carry a sort key (KeyLen > 0).
func (h Header) HasKey() bool {
	return h.KeyLen > 0
}

// BodyBytes returns Count * RecordSize, reporting false on uint64 overflow.
func (h Header) BodyBytes() (uint64, bool) {
	hi, lo := bits.Mul64(h.Count, uint64(h.RecordSize))
	return lo, hi == 0
}

// FileSize returns HeaderSize + Count * RecordSize, reporting false on uint64
// overflow.
func (h Header) FileSize() (uint64, bool) {
	body, ok := h.BodyBytes()
	if !ok {
		return 0, false
	}
	total, carry := bits.Add64(HeaderSize, body, 0)
	return total, carry == 0
}

// Config configures the record layout, sort key, flags, and schema tag written
// by a Writer.
type Config struct {
	// RecordSize is the fixed byte width of every record (1..MaxRecordSize).
	RecordSize uint32
	// KeyOffset is the byte offset of the sort key inside each record.
	// Must be 0 when KeyLen == 0.
	KeyOffset uint16
	// KeyLen is the byte length of the sort key inside each record.
	// Use 0 for an unsorted ordinal-only record table.
	KeyLen uint16
	// SchemaTag is an opaque caller-defined schema identifier stored in the header.
	SchemaTag uint64
	// Flags combines a key ordering mode (KeyOrderBytes, KeyOrderUint32LE, or
	// KeyOrderUint64LE) with optional flags (such as FlagAllowDuplicateKeys).
	// Must be 0 when KeyLen == 0.
	Flags uint32
}

// Validate checks that c describes a valid VREC0001 record layout.
func (c Config) Validate() error {
	return validateRecordSpec(c.RecordSize, c.KeyOffset, c.KeyLen, c.Flags, ErrInvalidConfig)
}

func validateRecordSpec(recSize uint32, keyOff, keyLen uint16, flags uint32, sentinel error) error {
	if recSize == 0 || recSize > MaxRecordSize {
		return fmt.Errorf("%w: record size %d outside [1, %d]", sentinel, recSize, MaxRecordSize)
	}
	if flags&^knownFlagsMask != 0 {
		return fmt.Errorf("%w: unknown flags 0x%x", sentinel, flags)
	}
	order := flags & keyOrderMask
	switch order {
	case KeyOrderBytes, KeyOrderUint32LE, KeyOrderUint64LE:
	default:
		return fmt.Errorf("%w: unknown key order %d", sentinel, order)
	}
	if keyLen == 0 {
		if keyOff != 0 {
			return fmt.Errorf("%w: non-zero key offset %d with zero key length", sentinel, keyOff)
		}
		if flags != 0 {
			return fmt.Errorf("%w: non-zero flags 0x%x with zero key length", sentinel, flags)
		}
		return nil
	}
	if uint32(keyOff)+uint32(keyLen) > recSize {
		return fmt.Errorf("%w: key range [%d, +%d) exceeds record size %d", sentinel, keyOff, keyLen, recSize)
	}
	switch order {
	case KeyOrderUint32LE:
		if keyLen != 4 {
			return fmt.Errorf("%w: KeyOrderUint32LE requires key length 4, got %d", sentinel, keyLen)
		}
	case KeyOrderUint64LE:
		if keyLen != 8 {
			return fmt.Errorf("%w: KeyOrderUint64LE requires key length 8, got %d", sentinel, keyLen)
		}
	}
	return nil
}

// EncodeHeader validates h and encodes it into the first 64 bytes of dst in
// deterministic little-endian byte order.
func EncodeHeader(dst []byte, h Header) error {
	if len(dst) < HeaderSize {
		return fmt.Errorf("%w: destination buffer %d smaller than header size %d", ErrCorrupt, len(dst), HeaderSize)
	}
	if h.Magic == ([8]byte{}) {
		h.Magic = magicBytes
	}
	if err := validateHeaderFields(h); err != nil {
		return err
	}
	if _, ok := h.FileSize(); !ok {
		return fmt.Errorf("%w: record count %d * record size %d overflows uint64", ErrCorrupt, h.Count, h.RecordSize)
	}
	encodeHeaderUnchecked(dst, h)
	return nil
}

func encodeHeaderUnchecked(dst []byte, h Header) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.RecordSize)
	binary.LittleEndian.PutUint16(dst[12:14], h.KeyOffset)
	binary.LittleEndian.PutUint16(dst[14:16], h.KeyLen)
	binary.LittleEndian.PutUint64(dst[16:24], h.Count)
	binary.LittleEndian.PutUint64(dst[24:32], h.SchemaTag)
	binary.LittleEndian.PutUint64(dst[32:40], h.BodyChecksum)
	binary.LittleEndian.PutUint32(dst[40:44], h.Flags)
	copy(dst[44:64], h.Reserved[:])
}

// DecodeHeader decodes and strictly validates a 64-byte VREC0001 header from
// src. It fails closed on short slices, invalid magic, invalid record/key
// geometry, unknown flags, non-zero reserved bytes, uint64 size overflow, or
// total file size exceeding the host platform's addressable slice limit.
func DecodeHeader(src []byte) (Header, error) {
	return decodeHeaderWithLimit(src, uint64(math.MaxInt))
}

func decodeHeaderWithLimit(src []byte, maxBytes uint64) (Header, error) {
	if len(src) < HeaderSize {
		return Header{}, fmt.Errorf("%w: header length %d smaller than %d", ErrCorrupt, len(src), HeaderSize)
	}
	h := decodeHeaderRaw(src)
	if err := validateHeaderFields(h); err != nil {
		return Header{}, err
	}
	totalSize, ok := h.FileSize()
	if !ok {
		return Header{}, fmt.Errorf("%w: record count %d * record size %d overflows uint64", ErrCorrupt, h.Count, h.RecordSize)
	}
	if totalSize > maxBytes {
		return Header{}, fmt.Errorf("%w: file size %d exceeds platform limit %d", ErrTooLarge, totalSize, maxBytes)
	}
	return h, nil
}

func decodeHeaderRaw(src []byte) Header {
	var h Header
	copy(h.Magic[:], src[0:8])
	h.RecordSize = binary.LittleEndian.Uint32(src[8:12])
	h.KeyOffset = binary.LittleEndian.Uint16(src[12:14])
	h.KeyLen = binary.LittleEndian.Uint16(src[14:16])
	h.Count = binary.LittleEndian.Uint64(src[16:24])
	h.SchemaTag = binary.LittleEndian.Uint64(src[24:32])
	h.BodyChecksum = binary.LittleEndian.Uint64(src[32:40])
	h.Flags = binary.LittleEndian.Uint32(src[40:44])
	copy(h.Reserved[:], src[44:64])
	return h
}

func validateHeaderFields(h Header) error {
	if h.Magic != magicBytes {
		return fmt.Errorf("%w: got %q, want %q", ErrBadMagic, h.Magic, Magic)
	}
	if h.Reserved != ([20]byte{}) {
		return fmt.Errorf("%w: non-zero reserved header bytes", ErrCorrupt)
	}
	return validateRecordSpec(h.RecordSize, h.KeyOffset, h.KeyLen, h.Flags, ErrCorrupt)
}

// validateLayoutLimit checks that hdr is structurally valid, its total size
// fits within maxBytes (returning ErrTooLarge on overflow past maxBytes), and
// 64 + Count*RecordSize == actualFileSize strictly.
func validateLayoutLimit(hdr Header, actualFileSize, maxBytes uint64) (bodyBytes uint64, err error) {
	if actualFileSize > maxBytes {
		return 0, fmt.Errorf("%w: file size %d exceeds platform limit %d", ErrTooLarge, actualFileSize, maxBytes)
	}
	if actualFileSize < HeaderSize {
		return 0, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorrupt, actualFileSize, HeaderSize)
	}
	if err := validateHeaderFields(hdr); err != nil {
		return 0, err
	}
	bodyBytes, ok := hdr.BodyBytes()
	if !ok {
		return 0, fmt.Errorf("%w: record count %d * record size %d overflows uint64", ErrCorrupt, hdr.Count, hdr.RecordSize)
	}
	expectedSize, carry := bits.Add64(HeaderSize, bodyBytes, 0)
	if carry != 0 {
		return 0, fmt.Errorf("%w: header + body byte size overflows uint64", ErrCorrupt)
	}
	if expectedSize != actualFileSize {
		return 0, fmt.Errorf("%w: expected file size %d (64 + %d*%d), got %d",
			ErrCorrupt, expectedSize, hdr.Count, hdr.RecordSize, actualFileSize)
	}
	return bodyBytes, nil
}

// computeFileChecksum computes the VREC0001 XXH64 integrity digest over all
// body bytes followed by the canonical 64-byte header with bytes [32..40)
// zeroed. Hashing the body first lets Writer stream records in a single pass
// and finalize the header (including final Count) without re-reading the file,
// while authenticating every header metadata field and every body byte.
func computeFileChecksum(hdrBytes, body []byte) uint64 {
	var d xxhash.Digest
	d.Reset()
	if len(body) > 0 {
		_, _ = d.Write(body)
	}
	var hdrZeroed [HeaderSize]byte
	copy(hdrZeroed[:], hdrBytes[:HeaderSize])
	clear(hdrZeroed[headerChecksumOff:headerChecksumEnd])
	_, _ = d.Write(hdrZeroed[:])
	return d.Sum64()
}
