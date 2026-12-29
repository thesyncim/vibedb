package storeio

import "encoding/binary"

// Shared constants and wire primitives for the canonical VJW1 codec.
// Batch records embedded inside sector-padded VRED recovery journals use
// vjwBatchMagic.
const vjwBatchMagic uint32 = 0x31574a56 // "VJW1", little-endian.

// vjwChecksum returns the Castagnoli CRC32C checksum shared by VJW framing.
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
