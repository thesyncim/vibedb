package query

import (
	"math/bits"
)

func vecHashInt64(k int64) uint32 {
	return uint32((uint64(k) * 11400714819323198485) >> (64 - 11))
}

// VecHashAgg is a fixed-capacity, strictly pointer-free open-addressed hash
// aggregator supporting vectorized GROUP BY int64 key SUM/COUNT with 0 allocs.
type VecHashAgg struct {
	Keys   [VecAggCap]int64
	Sums   [VecAggCap]int64
	Counts [VecAggCap]uint64
	Used   [vecAggWords]uint64
	Len    int
}

// Reset empties the hash aggregate table while keeping it pointer-free.
func (h *VecHashAgg) Reset() {
	clear(h.Used[:])
	h.Len = 0
}

// AddSum accumulates non-null (key, val) pairs (filtered by sel if non-nil).
// Returns false if the table reaches full capacity.
func (h *VecHashAgg) AddSum(keys, vals *VecInt64Col, sel *VecSelection) bool {
	n := min(keys.Len, vals.Len)
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := keys.Valid[w] & vals.Valid[w]
		if sel != nil {
			m &= sel.Mask[w]
		}
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			idx := base + tz
			k := keys.Vals[idx]
			v := vals.Vals[idx]
			slot := vecHashInt64(k)
			found := false
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if h.Used[sw]&sb == 0 {
					h.Used[sw] |= sb
					h.Keys[slot] = k
					h.Sums[slot] = v
					h.Counts[slot] = 1
					h.Len++
					found = true
					break
				}
				if h.Keys[slot] == k {
					h.Sums[slot] += v
					h.Counts[slot]++
					found = true
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if !found {
				return false
			}
			m &= m - 1
		}
	}
	return true
}

// Lookup retrieves the accumulated (sum, count) for key.
func (h *VecHashAgg) Lookup(key int64) (int64, uint64, bool) {
	slot := vecHashInt64(key)
	for probe := 0; probe < VecAggCap; probe++ {
		sw := slot >> 6
		sb := uint64(1) << (slot & 63)
		if h.Used[sw]&sb == 0 {
			return 0, 0, false
		}
		if h.Keys[slot] == key {
			return h.Sums[slot], h.Counts[slot], true
		}
		slot = (slot + 1) & vecAggMask
	}
	return 0, 0, false
}

// VecHashProbe is a fixed-capacity, strictly pointer-free open-addressed hash
// probe table for vectorized equi-join probing.
type VecHashProbe struct {
	Keys   [VecAggCap]int64
	RowIDs [VecAggCap]uint32
	Used   [vecAggWords]uint64
	Len    int
}

// Reset clears the probe table.
func (p *VecHashProbe) Reset() {
	clear(p.Used[:])
	p.Len = 0
}

// Build populates the probe table from non-null unique keys in keyCol.
// Returns false if the table reaches full capacity.
func (p *VecHashProbe) Build(keyCol *VecInt64Col) bool {
	n := keyCol.Len
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := keyCol.Valid[w]
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			row := base + tz
			k := keyCol.Vals[row]
			slot := vecHashInt64(k)
			inserted := false
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if p.Used[sw]&sb == 0 {
					p.Used[sw] |= sb
					p.Keys[slot] = k
					p.RowIDs[slot] = uint32(row)
					p.Len++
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
	n := probeKeys.Len
	hits := 0
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := probeKeys.Valid[w]
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			row := base + tz
			k := probeKeys.Vals[row]
			matched := int32(-1)
			slot := vecHashInt64(k)
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if p.Used[sw]&sb == 0 {
					break
				}
				if p.Keys[slot] == k {
					matched = int32(p.RowIDs[slot])
					out.Mask[w] |= uint64(1) << uint(tz)
					hits++
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if matchRows != nil {
				matchRows[row] = matched
			}
			m &= m - 1
		}
	}
	out.Count = hits
	out.HasIdx = false
	return hits
}
