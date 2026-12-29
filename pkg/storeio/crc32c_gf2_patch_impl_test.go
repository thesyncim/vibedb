package storeio

import (
	"github.com/thesyncim/vibecodec/crc32cpatch"
	"github.com/thesyncim/vibekit/crc32c"
)

var crc32cCastagnoliTable = crc32c.Table

// CRC32CPatchBytes returns the updated Castagnoli CRC32C checksum when a
// contiguous span oldSlice inside a message is replaced with same-length
// newSlice, with tailZeroBytes bytes following the end of the span.
//
// Exploits GF(2) linearity of CRC32C via vibecodec/crc32cpatch. Performs
// 0 B/op and 0 allocs/op.
//
// Panics if len(oldSlice) != len(newSlice) or tailZeroBytes < 0.
func CRC32CPatchBytes(oldCRC uint32, oldSlice, newSlice []byte, tailZeroBytes int) uint32 {
	return crc32cpatch.PatchBytes(oldCRC, oldSlice, newSlice, tailZeroBytes)
}
