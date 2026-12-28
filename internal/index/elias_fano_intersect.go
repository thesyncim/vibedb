package index

import "math/bits"

// IntersectInto computes the sorted unique intersection of lists, appending
// matching values to dst[:0] and returning the result. Zero allocations occur
// when dst has sufficient capacity and len(lists) <= 8.
func IntersectInto(dst []uint64, lists []*EliasFano) []uint64 {
	out := dst[:0]
	k := len(lists)
	if k == 0 {
		return out
	}
	for _, ef := range lists {
		if ef == nil || ef.n == 0 {
			return out
		}
	}
	if k == 1 {
		return lists[0].appendAll(out)
	}

	// Copy and sort lists by length ascending without heap allocation for k <= 8.
	var stackOrder [8]*EliasFano
	var order []*EliasFano
	if k <= len(stackOrder) {
		order = stackOrder[:k]
	} else {
		order = make([]*EliasFano, k)
	}
	copy(order, lists)
	for i := 1; i < k; i++ {
		cur := order[i]
		j := i - 1
		for j >= 0 && order[j].n > cur.n {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = cur
	}

	// Compute tight common value range [loBound, hiBound].
	loBound := order[0].base
	hiBound := order[0].last
	for i := 1; i < k; i++ {
		if order[i].base > loBound {
			loBound = order[i].base
		}
		if order[i].last < hiBound {
			hiBound = order[i].last
		}
	}
	if loBound > hiBound {
		return out
	}

	if k == 2 {
		return order[0].intersect2(out, order[1], loBound, hiBound)
	}
	if k == 3 {
		return order[0].intersect3(out, order[1], order[2], loBound, hiBound)
	}
	return intersectN(out, order, loBound, hiBound)
}

func (ef *EliasFano) appendAll(dst []uint64) []uint64 {
	if ef.n == 0 {
		return dst
	}
	var i uint64
	base := ef.base
	lb := ef.lowBits
	for wi, raw := range ef.upper {
		w := raw
		basePos := uint64(wi) << 6
		for w != 0 && i < ef.n {
			tz := bits.TrailingZeros64(w)
			hi := basePos + uint64(tz) - i
			dst = append(dst, base+(hi<<lb)+ef.getLow(i))
			w &= w - 1
			i++
		}
		if i >= ef.n {
			break
		}
	}
	return dst
}

// efCursor tracks position inside an EliasFano sequence on the stack so
// sequential driver steps and monotone nearby seeks stay within the current
// upper-bitmap word instead of re-querying the select0 directory.
type efCursor struct {
	ef  *EliasFano
	idx uint64
	pos uint64
	hi  uint64
	val uint64
	ok  bool
}

func (ef *EliasFano) cursor() efCursor {
	c := efCursor{ef: ef}
	if ef.n == 0 {
		return c
	}
	wi := 0
	for ef.upper[wi] == 0 {
		wi++
	}
	pos := (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	c.idx = 0
	c.pos = pos
	c.hi = pos
	c.val = ef.base + (pos << ef.lowBits) + ef.getLow(0)
	c.ok = true
	return c
}

// next advances the cursor by exactly one element using the upper bitmap.
func (c *efCursor) next() {
	ef := c.ef
	ni := c.idx + 1
	if ni >= ef.n {
		c.idx = ef.n
		c.ok = false
		return
	}
	np := c.pos + 1
	wi := int(np >> 6)
	off := np & 63
	w := ef.upper[wi] >> off
	if w != 0 {
		np += uint64(bits.TrailingZeros64(w))
	} else {
		wi++
		for ef.upper[wi] == 0 {
			wi++
		}
		np = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	}
	hi := np - ni
	c.idx = ni
	c.pos = np
	c.hi = hi
	c.val = ef.base + (hi << ef.lowBits) + ef.getLow(ni)
}

// seekGEQ advances the cursor to the first element >= target. When target is
// within a few upper-bitmap words of the current position, it scans directly
// in-word without touching sel0Super; otherwise it jumps via O(1) NextGEQ.
func (c *efCursor) seekGEQ(target uint64) bool {
	if !c.ok {
		return false
	}
	if target <= c.val {
		return true
	}
	ef := c.ef
	if target > ef.last {
		c.idx = ef.n
		c.ok = false
		return false
	}

	delta := target - ef.base
	targetHi := delta >> ef.lowBits
	// Fast path: advance within the same or next few upper-bitmap words
	// (avoids sel0Super lookup and select64 during monotone intersections).
	if targetHi >= c.hi && targetHi-c.hi <= 32 {
		// Still in the current bucket?
		if targetHi == c.hi {
			targetLo := delta & ef.lowMask
			ni := c.idx
			np := c.pos
			for {
				ni++
				if ni >= ef.n {
					c.idx = ef.n
					c.ok = false
					return false
				}
				np++
				if (ef.upper[np>>6] & (uint64(1) << (np & 63))) == 0 {
					// Bucket ended; find next 1-bit.
					wi := int(np >> 6)
					off := np & 63
					w := ef.upper[wi] >> off
					if w != 0 {
						np += uint64(bits.TrailingZeros64(w))
					} else {
						wi++
						for ef.upper[wi] == 0 {
							wi++
						}
						np = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
					}
					hi := np - ni
					c.idx = ni
					c.pos = np
					c.hi = hi
					c.val = ef.base + (hi << ef.lowBits) + ef.getLow(ni)
					return true
				}
				lo := ef.getLow(ni)
				if lo >= targetLo {
					c.idx = ni
					c.pos = np
					c.val = ef.base + (targetHi << ef.lowBits) + lo
					return true
				}
			}
		}

		// Target bucket is 1..32 zeros ahead: step word-by-word counting 0s and 1s.
		needZeros := targetHi - c.hi
		wi := int((c.pos + 1) >> 6)
		off := (c.pos + 1) & 63
		// Invert bits to locate 0-bits (bucket boundaries).
		w0 := (^ef.upper[wi]) &^ ((uint64(1) << off) - 1)
		idx := c.idx + 1
		pos := c.pos + 1
		for {
			zc := uint64(bits.OnesCount64(w0))
			if needZeros <= zc {
				zBit := select64(w0, int(needZeros-1))
				zPos := (uint64(wi) << 6) + uint64(zBit)
				// Count 1-bits strictly between pos and zPos.
				consumed := zPos - pos // total bits strictly between pos and zPos
				onesBefore := consumed - (needZeros - 1)
				idx += onesBefore
				pos = zPos + 1
				break
			}
			// Consume rest of word.
			needZeros -= zc
			bitsInWord := uint64(64) - (pos & 63)
			idx += bitsInWord - zc
			wi++
			pos = uint64(wi) << 6
			w0 = ^ef.upper[wi]
		}
		// Find first 1-bit at or after pos.
		wi = int(pos >> 6)
		off = pos & 63
		w1 := ef.upper[wi] >> off
		if w1 != 0 {
			pos += uint64(bits.TrailingZeros64(w1))
		} else {
			wi++
			for ef.upper[wi] == 0 {
				wi++
			}
			pos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
		}
		hi := pos - idx
		c.idx = idx
		c.pos = pos
		c.hi = hi
		c.val = ef.base + (hi << ef.lowBits) + ef.getLow(idx)
		if c.val >= target {
			return true
		}
		// Landed in targetHi with lo < targetLo: scan forward in the same bucket.
		targetLo := delta & ef.lowMask
		for {
			idx++
			if idx >= ef.n {
				c.idx = ef.n
				c.ok = false
				return false
			}
			pos++
			if (ef.upper[pos>>6] & (uint64(1) << (pos & 63))) == 0 {
				wi = int(pos >> 6)
				off = pos & 63
				w1 = ef.upper[wi] >> off
				if w1 != 0 {
					pos += uint64(bits.TrailingZeros64(w1))
				} else {
					wi++
					for ef.upper[wi] == 0 {
						wi++
					}
					pos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
				}
				hi = pos - idx
				c.idx = idx
				c.pos = pos
				c.hi = hi
				c.val = ef.base + (hi << ef.lowBits) + ef.getLow(idx)
				return true
			}
			lo := ef.getLow(idx)
			if lo >= targetLo {
				c.idx = idx
				c.pos = pos
				c.val = ef.base + (targetHi << ef.lowBits) + lo
				return true
			}
		}
	}

	idx, v, ok := ef.NextGEQ(target)
	if !ok {
		c.idx = ef.n
		c.ok = false
		return false
	}
	c.idx = uint64(idx)
	c.hi = (v - ef.base) >> ef.lowBits
	c.pos = c.hi + c.idx
	c.val = v
	return true
}

func (a *EliasFano) intersect2(dst []uint64, b *EliasFano, loBound, hiBound uint64) []uint64 {
	ca := a.cursor()
	cb := b.cursor()
	if !ca.seekGEQ(loBound) {
		return dst
	}
	for ca.ok && ca.val <= hiBound {
		cand := ca.val
		if !cb.seekGEQ(cand) || cb.val > hiBound {
			break
		}
		if cb.val == cand {
			dst = append(dst, cand)
			if cand == hiBound {
				break
			}
			ca.next()
			for ca.ok && ca.val == cand {
				ca.next()
			}
		} else {
			ca.seekGEQ(cb.val)
		}
	}
	return dst
}

func (a *EliasFano) intersect3(dst []uint64, b, c *EliasFano, loBound, hiBound uint64) []uint64 {
	ca := a.cursor()
	cb := b.cursor()
	cc := c.cursor()
	if !ca.seekGEQ(loBound) {
		return dst
	}
	for ca.ok && ca.val <= hiBound {
		cand := ca.val
		if !cb.seekGEQ(cand) || cb.val > hiBound {
			break
		}
		if cb.val != cand {
			ca.seekGEQ(cb.val)
			continue
		}
		if !cc.seekGEQ(cand) || cc.val > hiBound {
			break
		}
		if cc.val != cand {
			ca.seekGEQ(cc.val)
			continue
		}
		dst = append(dst, cand)
		if cand == hiBound {
			break
		}
		ca.next()
		for ca.ok && ca.val == cand {
			ca.next()
		}
	}
	return dst
}

func intersectN(dst []uint64, order []*EliasFano, loBound, hiBound uint64) []uint64 {
	var stackCur [8]efCursor
	var curs []efCursor
	if len(order) <= len(stackCur) {
		curs = stackCur[:len(order)]
	} else {
		curs = make([]efCursor, len(order))
	}
	for i, ef := range order {
		curs[i] = ef.cursor()
	}
	if !curs[0].seekGEQ(loBound) {
		return dst
	}
	for curs[0].ok && curs[0].val <= hiBound {
		cand := curs[0].val
		matched := true
		for i := 1; i < len(curs); i++ {
			if !curs[i].seekGEQ(cand) || curs[i].val > hiBound {
				return dst
			}
			if curs[i].val != cand {
				curs[0].seekGEQ(curs[i].val)
				matched = false
				break
			}
		}
		if matched {
			dst = append(dst, cand)
			if cand == hiBound {
				break
			}
			curs[0].next()
			for curs[0].ok && curs[0].val == cand {
				curs[0].next()
			}
		}
	}
	return dst
}
