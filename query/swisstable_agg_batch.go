package query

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
		for _, row := range sel {
			if vals == nil {
				t.AddInt64Key(keys[row])
			} else {
				t.AddInt64(keys[row], vals[row])
			}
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
	n := len(keys)
	if n == 0 {
		return
	}
	if t.cap == 0 {
		t.alloc(1)
	}
	_ = vals[n-1]
	trackMM := t.trackMM
	for i := range n {
		k, v := keys[i], vals[i]
		h := swissHashInt64(k, t.seed)
		cand, empty, found := swissProbe(t.ctrl, t.groupMask, h, true, func(c int) bool {
			return t.keys[c] == k
		})
		if found {
			t.counts[cand]++
			t.sums[cand] += v
			if trackMM {
				t.mins[cand] = min(t.mins[cand], v)
				t.maxs[cand] = max(t.maxs[cand], v)
			}
			continue
		}
		if t.len >= t.maxLoad {
			t.grow()
			empty = t.insertEmpty(h)
		} else {
			t.setCtrl(empty, byte(h&0x7f))
		}
		t.keys[empty], t.counts[empty], t.sums[empty] = k, 1, v
		if trackMM {
			t.mins[empty], t.maxs[empty] = v, v
		}
		t.len++
	}
}

func swissRowIsNull(bits []uint64, row int) bool {
	return bits != nil && (bits[row>>6]>>(uint(row)&63))&1 != 0
}

func swissAddNullAgg(hasNull *bool, agg *SwissAgg, vals []int64, row int, valNull bool) {
	*hasNull = true
	agg.Count++
	if valNull {
		return
	}
	v := vals[row]
	if agg.ValCount == 0 {
		agg.Sum, agg.Min, agg.Max = v, v, v
	} else {
		agg.Sum += v
		agg.Min = min(agg.Min, v)
		agg.Max = max(agg.Max, v)
	}
	agg.ValCount++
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
		valNull := vals == nil || swissRowIsNull(valNulls, row)
		if swissRowIsNull(keyNulls, row) {
			swissAddNullAgg(&t.hasNull, &t.nullAgg, vals, row, valNull)
			return
		}
		if valNull {
			t.AddInt64Key(keys[row])
			return
		}
		t.AddInt64(keys[row], vals[row])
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
