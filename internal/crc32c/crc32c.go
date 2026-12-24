// Package crc32c provides a single shared Castagnoli CRC-32C table and
// zero-allocation checksum helpers for the entire repository.
package crc32c

import "hash/crc32"

// Table is the shared Castagnoli CRC-32C lookup table.
// Initialized once at package init; safe for concurrent use.
var Table = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the Castagnoli CRC-32C checksum of b.
func Checksum(b []byte) uint32 {
	return crc32.Checksum(b, Table)
}

// Update returns the result of adding bytes in b to the running Castagnoli crc.
func Update(crc uint32, b []byte) uint32 {
	return crc32.Update(crc, Table, b)
}
