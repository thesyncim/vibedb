// Package delta implements a unified single-write commit/version/delta log
// engine where each encoded VDR1 record serves simultaneously as the WAL entry,
// MVCC version, leaf micro-delta, time-travel delta, replication entry, and IVM
// input. Zero unsafe, zero CGO, zero background goroutines.
package delta

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
)

const (
	// MagicVDR1 is the canonical 4-byte little-endian magic for VDR1 records.
	MagicVDR1 uint32 = 0x31524456 // "VDR1"

	// HeaderSize is the fixed VDR1 record header size in bytes.
	HeaderSize = 24
	// TrailerSize is the trailing Castagnoli CRC32C checksum size in bytes.
	TrailerSize = 4
	// MaxPayloadBytes is the maximum payload size representable in the uint16 field.
	MaxPayloadBytes = 65535
)

// Record flags stored in Header.Flags. Reserved bits must remain zero.
const (
	FlagCompressed uint16 = 1 << 0 // Payload is zero-run RLE compressed XOR delta.
	FlagFoldMarker uint16 = 1 << 1 // Record marks an inline leaf fold retiring prior deltas.
	FlagDelete     uint16 = 1 << 2 // Record represents a logical delete patch.

	knownFlagsMask = FlagCompressed | FlagFoldMarker | FlagDelete
)

var (
	castagnoliTable = crc32c.Table

	// ErrCorrupt is returned on magic, reserved-flag, CRC32C, or bounds errors.
	ErrCorrupt = errors.New("delta: corrupt VDR1 record")
	// ErrTruncated is returned when fewer bytes remain than required for a record.
	ErrTruncated = errors.New("delta: truncated VDR1 record")
	// ErrPayloadTooLarge is returned when a record payload exceeds MaxPayloadBytes.
	ErrPayloadTooLarge = errors.New("delta: payload exceeds MaxPayloadBytes")
	// ErrIndexFull is returned when the preallocated DeltaIndex has no free slots.
	ErrIndexFull = errors.New("delta: delta index full")
)

// Header is the fixed 24-byte VDR1 record header:
//
//	[0:4]   Magic ("VDR1")
//	[4:8]   LeafID
//	[8:12]  LSN
//	[12:16] CommitTS
//	[16:18] OpCount
//	[18:20] Flags
//	[20:22] ColMask
//	[22:24] PayloadLen
type Header struct {
	LeafID     uint32
	LSN        uint32
	CommitTS   uint32
	OpCount    uint16
	Flags      uint16
	ColMask    uint16
	PayloadLen uint16
}

// Record holds a header and payload bytes for encoding into the delta log.
type Record struct {
	Header  Header
	Payload []byte
}

// RecordView is a zero-copy decoded view whose Payload aliases the source buffer.
type RecordView struct {
	Header  Header
	Payload []byte
}

// EncodedSize returns the exact wire size of a record with payloadLen bytes.
func EncodedSize(payloadLen int) int {
	return HeaderSize + payloadLen + TrailerSize
}

// EncodeRecordInto encodes r into a CRC32C-authenticated VDR1 wire frame appended
// to dst. Allocates 0 B/op, 0 allocs/op when dst has sufficient capacity.
func EncodeRecordInto(dst []byte, r Record) ([]byte, error) {
	if r.Header.Flags&^knownFlagsMask != 0 {
		return dst, ErrCorrupt
	}
	if len(r.Payload) > MaxPayloadBytes {
		return dst, ErrPayloadTooLarge
	}
	pLen := len(r.Payload)
	start := len(dst)
	need := HeaderSize + pLen + TrailerSize
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	buf := dst[start:]
	binary.LittleEndian.PutUint32(buf[0:4], MagicVDR1)
	binary.LittleEndian.PutUint32(buf[4:8], r.Header.LeafID)
	binary.LittleEndian.PutUint32(buf[8:12], r.Header.LSN)
	binary.LittleEndian.PutUint32(buf[12:16], r.Header.CommitTS)
	binary.LittleEndian.PutUint16(buf[16:18], r.Header.OpCount)
	binary.LittleEndian.PutUint16(buf[18:20], r.Header.Flags)
	binary.LittleEndian.PutUint16(buf[20:22], r.Header.ColMask)
	binary.LittleEndian.PutUint16(buf[22:24], uint16(pLen))
	copy(buf[HeaderSize:], r.Payload)

	crcOff := HeaderSize + pLen
	crc := crc32.Checksum(buf[:crcOff], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[crcOff:crcOff+TrailerSize], crc)
	return dst, nil
}

// DecodeRecordView validates framing, reserved flags, bounds, and trailing
// Castagnoli CRC32C, returning a zero-copy RecordView and total bytes consumed.
// Allocates 0 B/op, 0 allocs/op.
func DecodeRecordView(src []byte) (RecordView, int, error) {
	if len(src) < HeaderSize+TrailerSize {
		return RecordView{}, 0, ErrTruncated
	}
	if binary.LittleEndian.Uint32(src[0:4]) != MagicVDR1 {
		return RecordView{}, 0, ErrCorrupt
	}
	flags := binary.LittleEndian.Uint16(src[18:20])
	if flags&^knownFlagsMask != 0 {
		return RecordView{}, 0, ErrCorrupt
	}
	pLen := int(binary.LittleEndian.Uint16(src[22:24]))
	totalU64 := uint64(HeaderSize) + uint64(pLen) + uint64(TrailerSize)
	if totalU64 > uint64(len(src)) {
		return RecordView{}, 0, ErrTruncated
	}
	total := int(totalU64)
	crcOff := HeaderSize + pLen
	wantCRC := binary.LittleEndian.Uint32(src[crcOff:total])
	if crc32.Checksum(src[:crcOff], castagnoliTable) != wantCRC {
		return RecordView{}, 0, ErrCorrupt
	}
	var payload []byte
	if pLen > 0 {
		payload = src[HeaderSize:crcOff]
	}
	return RecordView{
		Header: Header{
			LeafID:     binary.LittleEndian.Uint32(src[4:8]),
			LSN:        binary.LittleEndian.Uint32(src[8:12]),
			CommitTS:   binary.LittleEndian.Uint32(src[12:16]),
			OpCount:    binary.LittleEndian.Uint16(src[16:18]),
			Flags:      flags,
			ColMask:    binary.LittleEndian.Uint16(src[20:22]),
			PayloadLen: uint16(pLen),
		},
		Payload: payload,
	}, total, nil
}

// PayloadKeyFingerprint extracts the leading uint16 key fingerprint from a delta
// payload, returning 0 when the payload is empty or shorter than 2 bytes.
func PayloadKeyFingerprint(payload []byte) uint16 {
	if len(payload) < 2 {
		return 0
	}
	return binary.LittleEndian.Uint16(payload[0:2])
}

// CompressXORInto compresses a sparse XOR byte slice using zero-run RLE:
//   - 0x00, count (1..255): run of count zero bytes
//   - tag (1..127), tag literal bytes: non-zero literal span
//
// Allocates 0 B/op, 0 allocs/op when dst has sufficient capacity.
func CompressXORInto(dst, src []byte) []byte {
	i := 0
	n := len(src)
	for i < n {
		if src[i] == 0 {
			j := i
			for j < n && src[j] == 0 && j-i < 255 {
				j++
			}
			dst = append(dst, 0x00, byte(j-i))
			i = j
			continue
		}
		j := i
		for j < n && src[j] != 0 && j-i < 127 {
			j++
		}
		dst = append(dst, byte(j-i))
		dst = append(dst, src[i:j]...)
		i = j
	}
	return dst
}

// DecompressXORInto expands a zero-run RLE XOR slice produced by CompressXORInto.
// Fails closed on truncated runs or reserved tag bytes (>= 128).
// Allocates 0 B/op, 0 allocs/op when dst has sufficient capacity.
func DecompressXORInto(dst, comp []byte) ([]byte, error) {
	i := 0
	n := len(comp)
	for i < n {
		tag := comp[i]
		i++
		if tag == 0 {
			if i >= n || comp[i] == 0 {
				return dst, ErrCorrupt
			}
			run := int(comp[i])
			i++
			for range run {
				dst = append(dst, 0)
			}
			continue
		}
		if tag >= 128 {
			return dst, ErrCorrupt
		}
		lit := int(tag)
		if i+lit > n {
			return dst, ErrCorrupt
		}
		dst = append(dst, comp[i:i+lit]...)
		i += lit
	}
	return dst, nil
}
