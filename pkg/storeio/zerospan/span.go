// Package zerospan checks reserved storage and log padding.
package zerospan

import (
	"encoding/binary"
	"math/bits"
)

type scalarBlock [32]byte

func (b *scalarBlock) zero() bool {
	return binary.LittleEndian.Uint64(b[:8])|binary.LittleEndian.Uint64(b[8:16])|
		binary.LittleEndian.Uint64(b[16:24])|binary.LittleEndian.Uint64(b[24:]) == 0
}

const blockBytes = len(block{})

// All reports whether every byte is zero, including for an empty slice.
func All(b []byte) bool {
	for len(b) >= blockBytes {
		if !(*block)(b).zero() {
			return false
		}
		b = b[blockBytes:]
	}
	return allScalar(b)
}

func allScalar(b []byte) bool {
	for len(b) >= 32 {
		if !(*scalarBlock)(b).zero() {
			return false
		}
		b = b[32:]
	}
	for len(b) >= 8 {
		if binary.LittleEndian.Uint64(b) != 0 {
			return false
		}
		b = b[8:]
	}
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// Trailing returns the exact length of the zero suffix. Only the first
// nonempty block from the right needs a word-by-word search.
func Trailing(b []byte) int {
	end := len(b)
	for end >= blockBytes && (*block)(b[end-blockBytes:end]).zero() {
		end -= blockBytes
	}
	return len(b) - end + trailingScalar(b[:end])
}

func trailingScalar(b []byte) int {
	i := len(b)
	for i >= 8 {
		if w := binary.LittleEndian.Uint64(b[i-8 : i]); w != 0 {
			return len(b) - i + bits.LeadingZeros64(w)/8
		}
		i -= 8
	}
	for i > 0 && b[i-1] == 0 {
		i--
	}
	return len(b) - i
}
