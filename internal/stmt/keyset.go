package stmt

import (
	"bytes"
	"hash/maphash"
	"math/bits"
)

// keySet finds repeated keys within one statement. It is an open-addressed
// table of row numbers, half full at most, so it holds no pointers and no
// copy of a key.
type keySet struct {
	seed  maphash.Seed
	slots []uint32 // row + 1; zero is empty
}

// reset empties the set and sizes it for n keys.
func (s *keySet) reset(n int) {
	if n < 2 {
		return
	}
	if s.slots == nil {
		s.seed = maphash.MakeSeed()
	}
	size := 1 << bits.Len(uint(2*n-1))
	if cap(s.slots) < size {
		s.slots = make([]uint32, size)
		return
	}
	s.slots = s.slots[:size]
	clear(s.slots)
}

// add records keys[i] and reports whether it is new among the rows added.
func (s *keySet) add(keys [][]byte, i int) bool {
	mask := uint64(len(s.slots) - 1)
	for at := maphash.Bytes(s.seed, keys[i]) & mask; ; at = (at + 1) & mask {
		switch row := s.slots[at]; {
		case row == 0:
			s.slots[at] = uint32(i + 1)
			return true
		case bytes.Equal(keys[row-1], keys[i]):
			return false
		}
	}
}
