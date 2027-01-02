package query

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
)

const colTextRadixMin = 32

type colTextTask struct {
	lo, hi  int
	lcp     int
	bitPos  uint8 // 0..63 next bit from MSB within current 8-byte word; 64 means reload next word
	inSpare bool  // false: bucket is in items[lo:hi]; true: bucket is in spare[lo:hi]
	allLong bool  // true: every string in bucket has len > lcp+8
	diff    uint64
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

	// Sort non-NULL slice using LCP-skipping 11-bit ping-pong MSD radix sort.
	if workHi > workLo && workLo < keep {
		subKeep := min(workHi, keep) - workLo
		if workHi-workLo < colTextRadixMin {
			s.sortTextSmall(items[workLo:workHi], k, 0, false, savedKey)
		} else {
			s.sortTextRun(items[workLo:workHi], k, subKeep, savedKey)
		}
	}
}

func (s *colSort) sortTextSmall(items []colKeyed, k, lcp int, hasWord bool, savedKey uint64) {
	if len(items) > 1 {
		key := &s.keys[k]
		desc := key.desc
		total := len(s.keys)
		switch {
		case hasWord:
			slices.SortFunc(items, func(a, b colKeyed) int {
				if c := cmp.Compare(a.key, b.key); c != 0 {
					return c
				}
				c := colCmpBytesAtWord(key.textBytes(a.row), key.textBytes(b.row), lcp)
				if c != 0 {
					if desc {
						return -c
					}
					return c
				}
				if k+1 < total {
					if c := s.compare(a.row, b.row, k+1, total); c != 0 {
						return c
					}
				}
				return cmp.Compare(a.row, b.row)
			})
		case lcp > 0:
			slices.SortFunc(items, func(a, b colKeyed) int {
				c := colCmpBytesFrom(key.textBytes(a.row), key.textBytes(b.row), lcp)
				if c != 0 {
					if desc {
						return -c
					}
					return c
				}
				if k+1 < total {
					if c := s.compare(a.row, b.row, k+1, total); c != 0 {
						return c
					}
				}
				return cmp.Compare(a.row, b.row)
			})
		default:
			slices.SortFunc(items, func(a, b colKeyed) int {
				if c := s.compare(a.row, b.row, k, total); c != 0 {
					return c
				}
				return cmp.Compare(a.row, b.row)
			})
		}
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
	const maxRadix = 1 << colRadixBits
	counts := colGrow(s.txtCounts, maxRadix)
	offsets := colGrow(s.txtOffsets, maxRadix)
	s.txtCounts, s.txtOffsets = counts, offsets
	stack := s.txtStack[:0]
	stack = append(stack, colTextTask{lo: 0, hi: len(items), lcp: 0, bitPos: 64})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, bitPos, inSpare, allLong, diff := task.lo, task.hi, task.lcp, task.bitPos, task.inSpare, task.allLong, task.diff
		if lo >= keep {
			continue
		}
		if hi-lo <= 1 {
			if lo < hi {
				if inSpare {
					items[lo] = spare[lo]
				}
				items[lo].key = savedKey
			}
			continue
		}
		if hi-lo < colTextRadixMin {
			if inSpare {
				copy(items[lo:hi], spare[lo:hi])
			}
			s.sortTextSmall(items[lo:hi], k, lcp, bitPos < 64, savedKey)
			continue
		}
		src, dst := items, spare
		if inSpare {
			src, dst = spare, items
		}
		if bitPos == 64 {
			// Skip multi-word common prefix across the bucket when the sample predicts >= 8 bytes.
			ref := key.textBytes(src[lo].row)
			cand := colCommonPrefixLen(ref, key.textBytes(src[hi-1].row), lcp)
			if cand >= lcp+8 {
				mid := lo + (hi-lo)/2
				cand = colCommonPrefixLen(ref[:cand], key.textBytes(src[mid].row), lcp)
				for i := lo + 1; i < hi && cand >= lcp+8; i++ {
					cand = colCommonPrefixLen(ref[:cand], key.textBytes(src[i].row), lcp)
				}
				if cand >= lcp+8 {
					lcp = cand
				}
			}
			// Load the next 8 bytes packed as big-endian uint64 (inverted for DESC).
			firstWord := colLoadBE64(ref, lcp) ^ descMask
			src[lo].key = firstWord
			var orDiff uint64
			allLong = len(ref) > lcp+8
			for i := lo + 1; i < hi; i++ {
				t := key.textBytes(src[i].row)
				w := colLoadBE64(t, lcp) ^ descMask
				src[i].key = w
				orDiff |= w ^ firstWord
				if len(t) <= lcp+8 {
					allLong = false
				}
			}
			if orDiff == 0 {
				if allLong {
					// All strings share the full 8-byte word and extend past lcp+8.
					stack = append(stack, colTextTask{lo: lo, hi: hi, lcp: lcp + 8, bitPos: 64, inSpare: inSpare})
					continue
				}
				stack = s.splitTextWordTie(items, spare, lo, hi, lcp, k, desc, keep, savedKey, inSpare, stack)
				continue
			}
			bitPos = uint8(bits.LeadingZeros64(orDiff))
			diff = orDiff
		}

		// Adaptive 11-bit (or narrower for small buckets / tight diff span) MSD radix pass.
		endBit := uint8(64 - bits.TrailingZeros64(diff))
		rem := int(endBit - bitPos)
		width := colRadixBits
		if hi-lo < 2048 && width > 8 {
			width = 8
		}
		if width > rem {
			width = rem
		}
		radix := 1 << width
		mask := uint64(radix - 1)
		shift := uint(64 - int(bitPos) - width)
		clear(counts[:radix])
		for i := lo; i < hi; i++ {
			counts[(src[i].key>>shift)&mask]++
		}
		at := int32(0)
		for b := range radix {
			offsets[b] = at
			at += counts[b]
		}
		for i := lo; i < hi; i++ {
			b := (src[i].key >> shift) & mask
			dst[lo+int(offsets[b])] = src[i]
			offsets[b]++
		}

		// Skip constant bits between this pass and the next varying bit.
		nextBit := bitPos + uint8(width)
		if nextBit < 64 {
			if subDiff := diff & ((^uint64(0)) >> nextBit); subDiff != 0 {
				nextBit = uint8(bits.LeadingZeros64(subDiff))
			} else {
				nextBit = 64
			}
		}

		// Push intersecting buckets in reverse order so the lowest-rank bucket pops first.
		// Ping-pong avoids copying intermediate buckets back to items.
		childInSpare := !inSpare
		for b := radix - 1; b >= 0; b-- {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := lo + int(offsets[b])
			subLo := subHi - c
			if subLo >= keep {
				continue
			}
			if c == 1 {
				if childInSpare {
					items[subLo] = spare[subLo]
				}
				items[subLo].key = savedKey
			} else if nextBit < 64 {
				stack = append(stack, colTextTask{
					lo: subLo, hi: subHi, lcp: lcp, bitPos: nextBit, inSpare: childInSpare, allLong: allLong, diff: diff,
				})
			} else if allLong {
				stack = append(stack, colTextTask{
					lo: subLo, hi: subHi, lcp: lcp + 8, bitPos: 64, inSpare: childInSpare,
				})
			} else {
				stack = s.splitTextWordTie(items, spare, subLo, subHi, lcp, k, desc, keep, savedKey, childInSpare, stack)
			}
		}
	}
	s.txtStack = stack[:0]
}

// splitTextWordTie separates a bucket whose strings share the exact same 8-byte
// zero-padded word at [lcp, lcp+8). Shorter strings (len <= lcp+8) are strictly
// ordered by their exact length, and equal-length short strings are byte-for-byte
// identical. Longer strings (len > lcp+8) recurse at lcp+8.
func (s *colSort) splitTextWordTie(
	items, spare []colKeyed, lo, hi, lcp, k int, desc bool, keep int, savedKey uint64, inSpare bool, stack []colTextTask,
) []colTextTask {
	key := &s.keys[k]
	src, dst := items, spare
	if inSpare {
		src, dst = spare, items
	}
	// Buckets 0..8 hold strings of length lcp+0 .. lcp+8; bucket 9 holds len > lcp+8.
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(key.textBytes(src[i].row)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colTextTask{lo: lo, hi: hi, lcp: lcp + 8, bitPos: 64, inSpare: inSpare})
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
		rem := len(key.textBytes(src[i].row)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		dst[lo+int(offsets[rem])] = src[i]
		offsets[rem]++
	}
	childInSpare := !inSpare
	subLo := lo
	if !desc {
		for b := 0; b < 10 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if b == 9 {
				stack = append(stack, colTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, bitPos: 64, inSpare: childInSpare})
			} else {
				if childInSpare {
					copy(items[subLo:subHi], spare[subLo:subHi])
				}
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
			if b == 9 {
				stack = append(stack, colTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, bitPos: 64, inSpare: childInSpare})
			} else {
				if childInSpare {
					copy(items[subLo:subHi], spare[subLo:subHi])
				}
				s.finishEqualTextRun(items[subLo:subHi], k+1, savedKey, min(subHi, keep)-subLo)
			}
			subLo = subHi
		}
	}
	return stack
}
