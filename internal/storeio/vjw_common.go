package storeio

import "encoding/binary"

// Shared constants and wire primitives for the canonical VJW codec family.
// Batch records embedded inside sector-padded VRED recovery journals use
// vjwBatchMagic, while standalone binary WAL frames use vjwWALMagic so the two
// framing layers remain fail-closed and mutually unambiguous.
const (
	vjwBatchMagic uint32 = 0x31574a56 // "VJW1", little-endian.
	vjwWALMagic   uint32 = 0x32574a56 // "VJW2", little-endian.
)

var vjwWALMagicBytes = [4]byte{'V', 'J', 'W', '2'}

// vjwChecksum returns the Castagnoli CRC32C checksum shared by all VJW framing.
func vjwChecksum(b []byte) uint32 {
	return PageChecksum(b)
}

func appendVJWVarint(dst []byte, v uint64) []byte {
	if v < 0x80 {
		return append(dst, byte(v))
	}
	var uvar [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(uvar[:], v)
	return append(dst, uvar[:n]...)
}

func readVJWVarint(buf []byte) (uint64, int) {
	if len(buf) > 0 && buf[0] < 0x80 {
		return uint64(buf[0]), 1
	}
	return binary.Uvarint(buf)
}

func appendVJWTaggedVarint(dst []byte, tag uint8, v uint64) []byte {
	var hdr [1 + binary.MaxVarintLen64]byte
	hdr[0] = tag
	if v < 0x80 {
		hdr[1] = byte(v)
		return append(dst, hdr[:2]...)
	}
	n := 1 + binary.PutUvarint(hdr[1:], v)
	return append(dst, hdr[:n]...)
}

func vjwCommonPrefix(a, b []byte) int {
	limit := min(len(a), len(b))
	i := 0
	for i+8 <= limit {
		if binary.LittleEndian.Uint64(a[i:]) != binary.LittleEndian.Uint64(b[i:]) {
			break
		}
		i += 8
	}
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}

func vjwAllZeroBytes(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}
