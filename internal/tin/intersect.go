package tin

// Sorted-list intersection. intersectInto is the AND hot path: every
// boolean conjunction merges posting runs through it.
//
// A 128-bit vector merge was measured against this loop and lost ~2.2x at
// every size (the scalar merge streams branch-predictably; the vector
// setup plus per-lane extraction costs more than it saves, and archsimd
// offers no wider integer lanes). So the scalar spelling stands alone —
// no dispatch, no dead kernel. See BenchmarkIntersectScalar; re-measure
// before reviving a wide path.
// gallopIntersectRatio selects exponential galloping search over linear merge
// when one sorted list is at least 16x longer than the other.
const gallopIntersectRatio = 16

func intersectInto(a, b []DocID, out []DocID) []DocID {
	na, nb := len(a), len(b)
	if na == 0 || nb == 0 {
		return out
	}
	if a[na-1] < b[0] || b[nb-1] < a[0] {
		return out
	}
	if nb >= gallopIntersectRatio*na {
		return intersectGallop(a, b, out)
	}
	if na >= gallopIntersectRatio*nb {
		return intersectGallop(b, a, out)
	}
	return intersectScalar(a, b, out)
}

// intersectGallop intersects short sorted slice small against much longer
// sorted slice large using exponential galloping + binary search. Safe even
// when out aliases small or large because the write cursor never overtakes
// the read cursor in either input.
func intersectGallop(small, large []DocID, out []DocID) []DocID {
	j, nl := 0, len(large)
	if nl == 0 || len(small) == 0 {
		return out
	}
	lastLarge := large[nl-1]
	for _, target := range small {
		if j >= nl || target > lastLarge {
			break
		}
		cur := large[j]
		if cur > target {
			continue
		}
		if cur == target {
			out = append(out, target)
			j++
			continue
		}
		// Exponential gallop forward from j to bracket target (overflow-safe on 32-bit).
		step := 1
		lo := j
		for step < nl-lo && large[lo+step] < target {
			lo += step
			step <<= 1
		}
		hi := nl
		if step < nl-lo {
			hi = lo + step
		}
		// Binary search in [lo+1, hi).
		lo++
		for lo < hi {
			m := lo + (hi-lo)/2
			if large[m] < target {
				lo = m + 1
			} else {
				hi = m
			}
		}
		j = lo
		if j < nl && large[j] == target {
			out = append(out, target)
			j++
		}
	}
	return out
}

// intersectScalar intersects two sorted lists into out. out may alias a
// (all call sites intersect in place); it must not alias b.
func intersectScalar(a, b []DocID, out []DocID) []DocID {
	na, nb := len(a), len(b)
	if na == 0 || nb == 0 || a[na-1] < b[0] || b[nb-1] < a[0] {
		return out
	}
	i, j := 0, 0
	for i < na && j < nb {
		ai := a[i]
		bj := b[j]
		if ai < bj {
			i++
		} else if ai > bj {
			j++
		} else {
			out = append(out, ai)
			i++
			j++
		}
	}
	return out
}
