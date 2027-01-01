package query

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
)

const colTextRadixMin = 32

type colTextTask struct {
	lo, hi int
	lcp    int
	step   uint8 // 0..7 byte within current 8-byte word; 8 means reload next word
	diff   uint64
}

func (k *colSortKey) textBytes(row int32) []byte {
	code := k.vec.ints[row]
	if k.texts != nil {
		return k.texts.textAt(code)
	}
	return k.vec.dict[code].text
}

// colCommonPrefixLen returns the length of the longest common prefix of a and b
// starting at offset from, scanning 8 bytes at a time.
func colCommonPrefixLen(a, b []byte, from int) int {
	n := min(len(a), len(b))
	i := from
	for i+8 <= n {
		wa := binary.LittleEndian.Uint64(a[i:])
		wb := binary.LittleEndian.Uint64(b[i:])
		if diff := wa ^ wb; diff != 0 {
			return i + bits.TrailingZeros64(diff)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// colLoadBE64 loads up to 8 bytes starting at off packed into a big-endian uint64,
// zero-padded past the end of b.
func colLoadBE64(b []byte, off int) uint64 {
	if off >= len(b) {
		return 0
	}
	rem := b[off:]
	if len(rem) >= 8 {
		return binary.BigEndian.Uint64(rem)
	}
	var word uint64
	switch len(rem) {
	case 7:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16 | uint64(rem[6])<<8
	case 6:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16
	case 5:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24
	case 4:
		word = uint64(binary.BigEndian.Uint32(rem)) << 32
	case 3:
		word = uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40
	case 2:
		word = uint64(binary.BigEndian.Uint16(rem)) << 48
	case 1:
		word = uint64(rem[0]) << 56
	}
	return word
}

// sortTextKey sorts items by key k (which must be a non-constant colText key),
// resolves ties using keys k+1..len(s.keys) and row number, and guarantees
// items[:min(len(items), keep)] are in exact final order while restoring the
// original packed key into items[:len(items)] (or items[:keep] when stopped early).
func (s *colSort) sortTextKey(items []colKeyed, k, keep int) {
	if keep <= 0 || len(items) == 0 {
		return
	}
	if keep > len(items) {
		keep = len(items)
	}
	savedKey := items[0].key
	key := &s.keys[k]
	v := &key.vec
	n := len(items)
	s.spare = colGrow(s.spare, n)

	// Step 1: partition NULLs from non-NULLs.
	workLo, workHi := 0, n
	nullLo, nullHi := 0, 0
	if v.nulls != nil {
		nonNulls, nulls := 0, 0
		for _, item := range items {
			if v.nulls[item.row] {
				nulls++
			} else {
				nonNulls++
			}
		}
		if nulls > 0 {
			if key.nullsFirst {
				nullLo, nullHi = 0, nulls
				workLo, workHi = nulls, n
			} else {
				workLo, workHi = 0, nonNulls
				nullLo, nullHi = nonNulls, n
			}
			wAt, nAt := workLo, nullLo
			for _, item := range items {
				if v.nulls[item.row] {
					s.spare[nAt] = item
					nAt++
				} else {
					s.spare[wAt] = item
					wAt++
				}
			}
			copy(items, s.spare[:n])
		}
	}

	// Sort NULL slice if it intersects [0, keep).
	if nullHi > nullLo && nullLo < keep {
		s.finishEqualTextRun(items[nullLo:nullHi], k+1, savedKey, min(nullHi, keep)-nullLo)
	}

	// Sort non-NULL slice using LCP-skipping word-wise MSD radix sort.
	if workHi > workLo && workLo < keep {
		subKeep := min(workHi, keep) - workLo
		if workHi-workLo < colTextRadixMin {
			s.sortTextSmall(items[workLo:workHi], k, savedKey)
		} else {
			s.sortTextRun(items[workLo:workHi], k, subKeep, savedKey)
		}
	}
}

func (s *colSort) sortTextSmall(items []colKeyed, k int, savedKey uint64) {
	if len(items) > 1 {
		total := len(s.keys)
		slices.SortFunc(items, func(a, b colKeyed) int {
			if c := s.compare(a.row, b.row, k, total); c != 0 {
				return c
			}
			return cmp.Compare(a.row, b.row)
		})
	}
	for i := range items {
		items[i].key = savedKey
	}
}

func (s *colSort) finishEqualTextRun(items []colKeyed, nextKey int, savedKey uint64, keep int) {
	if keep <= 0 || len(items) == 0 {
		return
	}
	for i := range items {
		items[i].key = savedKey
	}
	if len(items) <= 1 {
		return
	}
	total := len(s.keys)
	if nextKey >= total {
		slices.SortFunc(items, func(a, b colKeyed) int {
			return cmp.Compare(a.row, b.row)
		})
		return
	}
	slices.SortFunc(items, func(a, b colKeyed) int {
		if c := s.compare(a.row, b.row, nextKey, total); c != 0 {
			return c
		}
		return cmp.Compare(a.row, b.row)
	})
}

func (s *colSort) sortTextRun(items []colKeyed, k, keep int, savedKey uint64) {
	key := &s.keys[k]
	desc := key.desc
	var descMask uint64
	if desc {
		descMask = ^uint64(0)
	}
	spare := s.spare[:len(items)]
	var counts [256]int32
	var offsets [256]int32
	stack := s.txtStack[:0]
	stack = append(stack, colTextTask{lo: 0, hi: len(items), lcp: 0, step: 8})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff := task.lo, task.hi, task.lcp, task.step, task.diff
		if lo >= keep {
			continue
		}
		if hi-lo <= 1 {
			if lo < hi {
				items[lo].key = savedKey
			}
			continue
		}
		if hi-lo < colTextRadixMin {
			s.sortTextSmall(items[lo:hi], k, savedKey)
			continue
		}
		if step == 8 {
			// Skip common prefix across the bucket in 8-byte words.
			ref := key.textBytes(items[lo].row)
			cand := colCommonPrefixLen(ref, key.textBytes(items[hi-1].row), lcp)
			if cand > lcp {
				mid := lo + (hi-lo)/2
				cand = colCommonPrefixLen(ref[:cand], key.textBytes(items[mid].row), lcp)
				for i := lo + 1; i < hi && cand > lcp; i++ {
					cand = colCommonPrefixLen(ref[:cand], key.textBytes(items[i].row), lcp)
				}
				lcp = cand
			}
			// Load the next 8 bytes packed as big-endian uint64 (inverted for DESC).
			firstWord := colLoadBE64(ref, lcp) ^ descMask
			items[lo].key = firstWord
			var orDiff uint64
			hasShort := len(ref) <= lcp+8
			for i := lo + 1; i < hi; i++ {
				t := key.textBytes(items[i].row)
				w := colLoadBE64(t, lcp) ^ descMask
				items[i].key = w
				orDiff |= w ^ firstWord
				if len(t) <= lcp+8 {
					hasShort = true
				}
			}
			if orDiff == 0 {
				if !hasShort {
					// All strings share the full 8-byte word and extend past lcp+8.
					stack = append(stack, colTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
					continue
				}
				stack = s.splitTextWordTie(items, spare, lo, hi, lcp, k, desc, keep, savedKey, stack)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		// MSD 1-byte radix pass on the current varying byte of the packed uint64.
		shift := uint(7-step) * 8
		clear(counts[:])
		for i := lo; i < hi; i++ {
			counts[(items[i].key>>shift)&0xff]++
		}
		at := int32(0)
		for b, c := range counts {
			offsets[b] = at
			at += c
		}
		for i := lo; i < hi; i++ {
			b := (items[i].key >> shift) & 0xff
			spare[lo+int(offsets[b])] = items[i]
			offsets[b]++
		}
		// Copy back only buckets that intersect [0, keep).
		subLo := lo
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		var subTasks [256]colTextTask
		nt := 0
		for b := 0; b < 256 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if c == 1 {
				items[subLo].key = savedKey
			} else if nextStep < 8 {
				subTasks[nt] = colTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff}
				nt++
			} else {
				stack = s.splitTextWordTie(items, spare, subLo, subHi, lcp, k, desc, keep, savedKey, stack)
			}
			subLo = subHi
		}
		// Push in reverse order so the lowest-rank bucket is popped first.
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	s.txtStack = stack[:0]
}

// splitTextWordTie separates a bucket whose strings share the exact same 8-byte
// zero-padded word at [lcp, lcp+8). Shorter strings (len <= lcp+8) are strictly
// ordered by their exact length, and equal-length short strings are byte-for-byte
// identical. Longer strings (len > lcp+8) recurse at lcp+8.
func (s *colSort) splitTextWordTie(
	items, spare []colKeyed, lo, hi, lcp, k int, desc bool, keep int, savedKey uint64, stack []colTextTask,
) []colTextTask {
	key := &s.keys[k]
	// Buckets 0..8 hold strings of length lcp+0 .. lcp+8; bucket 9 holds len > lcp+8.
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(key.textBytes(items[i].row)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
	}
	at := int32(0)
	if !desc {
		for b := 0; b < 10; b++ {
			offsets[b] = at
			at += counts[b]
		}
	} else {
		for b := 9; b >= 0; b-- {
			offsets[b] = at
			at += counts[b]
		}
	}
	for i := lo; i < hi; i++ {
		rem := len(key.textBytes(items[i].row)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		spare[lo+int(offsets[rem])] = items[i]
		offsets[rem]++
	}
	subLo := lo
	if !desc {
		for b := 0; b < 10 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				s.finishEqualTextRun(items[subLo:subHi], k+1, savedKey, min(subHi, keep)-subLo)
			}
			subLo = subHi
		}
	} else {
		for b := 9; b >= 0 && subLo < keep; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if b == 9 {
				stack = append(stack, colTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
			} else {
				s.finishEqualTextRun(items[subLo:subHi], k+1, savedKey, min(subHi, keep)-subLo)
			}
			subLo = subHi
		}
	}
	return stack
}
