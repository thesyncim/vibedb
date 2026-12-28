package query

import (
	"math/bits"
)

// AddInt64BatchHyper executes a high-cardinality non-NULL (keys, vals) GROUP BY
// directly through HyperExecAgg (8-way SWAR + automatic L1/L2 radix partitioning)
// and returns the finalized unique groups without rehashing into the SwissTable
// directory. Warm single-worker calls allocate 0 B/op, 0 allocs/op.
func (t *SwissInt64Agg) AddInt64BatchHyper(keys, vals []int64, cfg HyperConfig) ([]HyperAggGroup, error) {
	t.Reset()
	groups, err := HyperExecAgg(t.ensureHyperArena(), keys, vals, cfg)
	if err != nil {
		return nil, err
	}
	t.hyperGroups = groups
	t.hyperMode = true
	return groups, nil
}

// AddInt64Batch aggregates a batch of keys and optional vals (nil for
// COUNT(*)/DISTINCT), filtered by optional selection vector sel.
// Fresh high-cardinality non-NULL (keys, vals) batches (> hyperDefaultRadixThreshold)
// dispatch live to radix-partitioned HyperExecAgg (0 B/op, 0 allocs/op warm 1w).
func (t *SwissInt64Agg) AddInt64Batch(keys, vals []int64, sel []uint32) {
	if sel == nil && vals != nil && len(keys) == len(vals) &&
		len(keys) > hyperDefaultRadixThreshold &&
		t.len == 0 && !t.hyperMode && !t.hasNull && len(t.valCounts) == 0 {
		if groups, err := HyperExecAgg(t.ensureHyperArena(), keys, vals, HyperConfig{Workers: 1}); err == nil {
			t.hyperGroups = groups
			t.hyperMode = true
			return
		}
	}
	if sel != nil {
		if vals == nil {
			for _, row := range sel {
				t.AddInt64Key(keys[row])
			}
			return
		}
		for _, row := range sel {
			t.AddInt64(keys[row], vals[row])
		}
		return
	}
	if vals == nil {
		for _, k := range keys {
			t.AddInt64Key(k)
		}
		return
	}
	if t.hyperMode {
		t.flushHyper()
	}
	if len(t.valCounts) == t.cap {
		for i, k := range keys {
			t.AddInt64(k, vals[i])
		}
		return
	}
	if t.cap == 0 {
		t.alloc(1)
	}
	n := len(keys)
	if n == 0 {
		return
	}
	_ = vals[n-1]
	ctrl := t.ctrl
	tKeys := t.keys
	counts := t.counts
	sums := t.sums
	mins := t.mins
	maxs := t.maxs
	gMask := t.groupMask
	cCap := t.cap
	maxLoad := t.maxLoad
	tLen := t.len
	seed := t.seed
	trackMM := t.trackMM

	for i := range n {
		k := keys[i]
		v := vals[i]
		h := swissHashInt64(k, seed)
		h2 := byte(h & 0x7f)
		g := (h >> 7) & gMask
		step := uint64(1)
		for {
			base := int(g * swissGroupWidth)
			grp := (*[16]byte)(ctrl[base:])
			found := -1
			if swissUseSparseSWAR {
				m0, m1 := swissMatchH2Sparse(grp, h2)
				for ; m0 != 0; m0 &= m0 - 1 {
					cand := base + (bits.TrailingZeros64(m0) >> 3)
					if tKeys[cand] == k {
						found = cand
						break
					}
				}
				if found < 0 {
					for ; m1 != 0; m1 &= m1 - 1 {
						cand := base + 8 + (bits.TrailingZeros64(m1) >> 3)
						if tKeys[cand] == k {
							found = cand
							break
						}
					}
				}
			} else {
				for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
					cand := base + bits.TrailingZeros16(matches)
					if tKeys[cand] == k {
						found = cand
						break
					}
				}
			}
			if found >= 0 {
				counts[found]++
				sums[found] += v
				if trackMM {
					if v < mins[found] {
						mins[found] = v
					}
					if v > maxs[found] {
						maxs[found] = v
					}
				}
				break
			}
			if lane, ok := swissFirstEmpty(grp); ok {
				if tLen >= maxLoad {
					t.len = tLen
					t.grow()
					ctrl = t.ctrl
					tKeys = t.keys
					counts = t.counts
					sums = t.sums
					mins = t.mins
					maxs = t.maxs
					gMask = t.groupMask
					cCap = t.cap
					maxLoad = t.maxLoad
					tLen = t.len
					g = (h >> 7) & gMask
					step = 1
					continue
				}
				idx := base + lane
				ctrl[idx] = h2
				if idx < swissGroupWidth {
					ctrl[cCap+idx] = h2
				}
				tKeys[idx] = k
				counts[idx] = 1
				sums[idx] = v
				if trackMM {
					mins[idx] = v
					maxs[idx] = v
				}
				tLen++
				break
			}
			g = (g + step) & gMask
			step++
		}
	}
	t.len = tLen
}

// AddInt64BatchNullable aggregates a batch with optional key/value NULL bitmaps
// (bit i set means row i is NULL). NULL keys group together in a single NULL
// group; NULL values increment Count without affecting ValCount/Sum/Min/Max.
func (t *SwissInt64Agg) AddInt64BatchNullable(keys, vals []int64, keyNulls, valNulls []uint64, sel []uint32) {
	if t.hyperMode {
		t.flushHyper()
	}
	if valNulls != nil {
		t.ensureValCounts()
	}
	apply := func(row int) {
		keyNull := keyNulls != nil && (keyNulls[row>>6]>>(uint(row)&63))&1 != 0
		valNull := vals == nil || (valNulls != nil && (valNulls[row>>6]>>(uint(row)&63))&1 != 0)
		if keyNull {
			t.hasNull = true
			t.nullAgg.Count++
			if !valNull {
				v := vals[row]
				if t.nullAgg.ValCount == 0 {
					t.nullAgg.Sum = v
					t.nullAgg.Min = v
					t.nullAgg.Max = v
				} else {
					t.nullAgg.Sum += v
					if v < t.nullAgg.Min {
						t.nullAgg.Min = v
					}
					if v > t.nullAgg.Max {
						t.nullAgg.Max = v
					}
				}
				t.nullAgg.ValCount++
			}
			return
		}
		if valNull {
			t.AddInt64Key(keys[row])
			return
		}
		v := vals[row]
		idx, inserted := t.findOrInsertSlot(keys[row])
		if inserted {
			t.counts[idx] = 1
			t.sums[idx] = v
			if t.trackMM {
				t.mins[idx] = v
				t.maxs[idx] = v
			}
			if len(t.valCounts) == t.cap {
				t.valCounts[idx] = 1
			}
			return
		}
		t.counts[idx]++
		if len(t.valCounts) == t.cap {
			if t.valCounts[idx] == 0 {
				t.sums[idx] = v
				if t.trackMM {
					t.mins[idx] = v
					t.maxs[idx] = v
				}
			} else {
				t.sums[idx] += v
				if t.trackMM {
					if v < t.mins[idx] {
						t.mins[idx] = v
					}
					if v > t.maxs[idx] {
						t.maxs[idx] = v
					}
				}
			}
			t.valCounts[idx]++
			return
		}
		t.sums[idx] += v
		if t.trackMM {
			if v < t.mins[idx] {
				t.mins[idx] = v
			}
			if v > t.maxs[idx] {
				t.maxs[idx] = v
			}
		}
	}
	if sel != nil {
		for _, row := range sel {
			apply(int(row))
		}
		return
	}
	for row := range keys {
		apply(row)
	}
}
