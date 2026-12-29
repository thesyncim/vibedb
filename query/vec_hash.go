package query

import "math/bits"

func vecHashInt64(k int64) uint32 {
	return uint32((uint64(k) * 11400714819323198485) >> (64 - 11))
}

type vecHashBase struct {
	Keys [VecAggCap]int64
	Used [vecAggWords]uint64
	Len  int
}

// Reset empties the hash table while keeping it pointer-free.
func (b *vecHashBase) Reset() {
	clear(b.Used[:])
	b.Len = 0
}

func (b *vecHashBase) used(slot uint32) bool {
	return b.Used[slot>>6]&(uint64(1)<<(slot&63)) != 0
}

func (b *vecHashBase) claim(slot uint32, k int64) {
	b.Used[slot>>6] |= uint64(1) << (slot & 63)
	b.Keys[slot] = k
	b.Len++
}

func (b *vecHashBase) find(k int64) (slot uint32, hit, ok bool) {
	slot = vecHashInt64(k)
	for range VecAggCap {
		if !b.used(slot) {
			return slot, false, true
		}
		if b.Keys[slot] == k {
			return slot, true, true
		}
		slot = (slot + 1) & vecAggMask
	}
	return 0, false, false
}

// VecHashAgg is a fixed-capacity, strictly pointer-free open-addressed hash
// aggregator supporting vectorized GROUP BY int64 key SUM/COUNT with 0 allocs.
type VecHashAgg struct {
	vecHashBase
	Sums   [VecAggCap]int64
	Counts [VecAggCap]uint64
}

// AddSum accumulates non-null (key, val) pairs (filtered by sel if non-nil).
// Returns false if the table reaches full capacity.
func (h *VecHashAgg) AddSum(keys, vals *VecInt64Col, sel *VecSelection) bool {
	n := min(keys.Len, vals.Len)
	for w := range (n + 63) >> 6 {
		m := vecMaskWord(&keys.Valid, sel, w, n) & vals.Valid[w]
		base := w << 6
		for m != 0 {
			idx := base + bits.TrailingZeros64(m)
			k, v := keys.Vals[idx], vals.Vals[idx]
			slot, hit, ok := h.find(k)
			if !ok {
				return false
			}
			if !hit {
				h.claim(slot, k)
				h.Sums[slot], h.Counts[slot] = v, 1
			} else {
				h.Sums[slot] += v
				h.Counts[slot]++
			}
			m &= m - 1
		}
	}
	return true
}

// Lookup retrieves the accumulated (sum, count) for key.
func (h *VecHashAgg) Lookup(key int64) (int64, uint64, bool) {
	if slot, hit, _ := h.find(key); hit {
		return h.Sums[slot], h.Counts[slot], true
	}
	return 0, 0, false
}

// VecHashProbe is a fixed-capacity, strictly pointer-free open-addressed hash
// probe table for vectorized equi-join probing.
type VecHashProbe struct {
	vecHashBase
	RowIDs [VecAggCap]uint32
}

// Build populates the probe table from non-null unique keys in keyCol.
// Returns false if the table reaches full capacity.
func (p *VecHashProbe) Build(keyCol *VecInt64Col) bool {
	n := keyCol.Len
	for w := range (n + 63) >> 6 {
		m := vecMaskWord(&keyCol.Valid, nil, w, n)
		base := w << 6
		for m != 0 {
			row := base + bits.TrailingZeros64(m)
			k := keyCol.Vals[row]
			slot := vecHashInt64(k)
			inserted := false
			for range VecAggCap {
				if !p.used(slot) {
					p.claim(slot, k)
					p.RowIDs[slot] = uint32(row)
					inserted = true
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if !inserted {
				return false
			}
			m &= m - 1
		}
	}
	return true
}

// Probe looks up every non-null key in probeKeys, setting out.Mask and writing
// matched build rowIDs (or -1) into matchRows. Returns match count.
func (p *VecHashProbe) Probe(probeKeys *VecInt64Col, out *VecSelection, matchRows *[VecBatchSize]int32) int {
	out.Clear()
	n, hits := probeKeys.Len, 0
	for w := range (n + 63) >> 6 {
		m := vecMaskWord(&probeKeys.Valid, nil, w, n)
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			row := base + tz
			matched := int32(-1)
			if slot, hit, _ := p.find(probeKeys.Vals[row]); hit {
				matched = int32(p.RowIDs[slot])
				out.Mask[w] |= uint64(1) << uint(tz)
				hits++
			}
			if matchRows != nil {
				matchRows[row] = matched
			}
			m &= m - 1
		}
	}
	out.Count, out.HasIdx = hits, false
	return hits
}
