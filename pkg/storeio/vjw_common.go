package storeio

import "github.com/thesyncim/vibecodec/vjw1"

// Shared constants and wire primitives for the canonical VJW1 codec, backed by
// github.com/thesyncim/vibecodec/vjw1.
const vjwBatchMagic uint32 = vjw1.BatchMagic

func vjwChecksum(b []byte) uint32 {
	return vjw1.Checksum(b)
}

func appendVJWVarint(dst []byte, v uint64) []byte {
	return vjw1.AppendVarint(dst, v)
}

func readVJWVarint(buf []byte) (uint64, int) {
	return vjw1.ReadVarint(buf)
}

func vjwCommonPrefix(a, b []byte) int {
	return vjw1.CommonPrefix(a, b)
}
