package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// AntiJoinOp selects the SQL exclusion semantics executed by EvalAntiJoinInto.
type AntiJoinOp uint8

const (
	// AntiJoinNotExists implements correlated NOT EXISTS:
	// NULL probe keys never match any RHS key and therefore survive.
	AntiJoinNotExists AntiJoinOp = iota + 1
	// AntiJoinNotIn implements strict SQL 3VL NOT IN:
	//   - Empty RHS: all LHS rows survive (including NULL probe keys).
	//   - Non-empty RHS with any NULL: returns 0 rows (within matching tenant_id
	//     partition when tenant-scoped).
	//   - Non-empty RHS without NULLs: NULL probe keys yield UNKNOWN (excluded);
	//     non-null probe keys survive iff absent from RHS.
	AntiJoinNotIn
	// AntiJoinLeftIsNull implements LEFT JOIN r ON l.key = r.key WHERE r.pk IS NULL.
	// Assuming r.pk is non-null, unmatched LHS rows (including NULL probe keys) survive.
	AntiJoinLeftIsNull
)

var (
	// ErrAntiJoinInvalidInput is returned on malformed relation lengths or unknown op.
	ErrAntiJoinInvalidInput = errors.New("query: invalid anti-join input")
	// ErrOrUnionTopKInvalidInput is returned on malformed entities/memberships slices.
	ErrOrUnionTopKInvalidInput = errors.New("query: invalid or-union top-k input")
)

const (
	antiJoinDenseSpanMax = 1 << 18 // 262,144 keys -> 32 KiB L1-resident bitmap
	antiJoinBatchSize    = 8
)

// AntiJoinRelation stores columnar int64 keys for anti-join build/probe.
// When Valid is nil, every row's key is non-null.
// When TenantIDs is non-nil, matching is scoped by tenant_id equality.
// When TenantValid is nil (and TenantIDs is non-nil), every tenant_id is non-null.
type AntiJoinRelation struct {
	Keys        []int64
	Valid       []bool
	TenantIDs   []int64
	TenantValid []bool
}

// AntiJoinStats reports execution counters for observability and benchmarks.
type AntiJoinStats struct {
	InputRows    uint64
	BuildRows    uint64
	OutputRows   uint64
	UsedBitmap   bool
	ShortCircuit bool
}

type antiJoinKeySlot struct {
	epoch uint32
	_     uint32
	key   int64
}

type antiJoinSlot struct {
	epoch uint32
	_     uint32
	key   int64
	tid   int64
}

type antiJoinTenantSlot struct {
	epoch uint32
	_     uint32
	tid   int64
}

// AntiJoinScratch owns reusable flat, pointer-free slabs so steady-state
// EvalAntiJoinInto calls allocate 0 B/op, 0 allocs/op.
type AntiJoinScratch struct {
	epoch          uint32
	bits           []uint64
	bloom          storeio.SplitBlockBloom64
	keySlots       []antiJoinKeySlot
	slots          []antiJoinSlot
	nullTid        []antiJoinTenantSlot
	nullTidCap     uint64
	nonEmptyTid    []antiJoinTenantSlot
	nonEmptyTidCap uint64
}

func (r *AntiJoinRelation) validate() error {
	n := len(r.Keys)
	if len(r.Valid) != 0 && len(r.Valid) != n {
		return ErrAntiJoinInvalidInput
	}
	if len(r.TenantIDs) != 0 && len(r.TenantIDs) != n {
		return ErrAntiJoinInvalidInput
	}
	if len(r.TenantValid) != 0 && len(r.TenantValid) != len(r.TenantIDs) {
		return ErrAntiJoinInvalidInput
	}
	return nil
}

func antiJoinHash64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func antiJoinHashPair(tid, key uint64) uint64 {
	return antiJoinHash64(key ^ (antiJoinHash64(tid) * 0x9e3779b97f4a7c15))
}

func antiJoinNextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

func (sc *AntiJoinScratch) nextEpoch() uint32 {
	sc.epoch++
	if sc.epoch == 0 {
		sc.epoch = 1
		clear(sc.keySlots)
		clear(sc.slots)
		clear(sc.nullTid)
		clear(sc.nonEmptyTid)
	}
	return sc.epoch
}

func (sc *AntiJoinScratch) ensureKeySlots(need int) uint64 {
	size := antiJoinNextPow2(need * 2)
	if len(sc.keySlots) < size {
		sc.keySlots = make([]antiJoinKeySlot, size)
	}
	return uint64(len(sc.keySlots) - 1)
}

func (sc *AntiJoinScratch) insertUnscopedKeyHash(mask uint64, epoch uint32, h uint64, key int64) {
	idx := h & mask
	for {
		s := &sc.keySlots[idx]
		if s.epoch != epoch {
			s.epoch = epoch
			s.key = key
			return
		}
		if s.key == key {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) containsUnscopedKeyHash(mask uint64, epoch uint32, h uint64, key int64) bool {
	idx := h & mask
	for {
		s := &sc.keySlots[idx]
		if s.epoch != epoch {
			return false
		}
		if s.key == key {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) insertUnscopedKey(mask uint64, epoch uint32, key int64) {
	sc.insertUnscopedKeyHash(mask, epoch, antiJoinHash64(uint64(key)), key)
}

func (sc *AntiJoinScratch) ensureSlots(need int) uint64 {
	size := antiJoinNextPow2(need * 2)
	if len(sc.slots) < size {
		sc.slots = make([]antiJoinSlot, size)
	}
	return uint64(len(sc.slots) - 1)
}

func (sc *AntiJoinScratch) ensureNullTid(need int) uint64 {
	size := antiJoinNextPow2(need * 2)
	if len(sc.nullTid) < size {
		sc.nullTid = make([]antiJoinTenantSlot, size)
	}
	sc.nullTidCap = uint64(len(sc.nullTid) - 1)
	return sc.nullTidCap
}

func (sc *AntiJoinScratch) ensureNonEmptyTid(need int) uint64 {
	size := antiJoinNextPow2(need * 2)
	if len(sc.nonEmptyTid) < size {
		sc.nonEmptyTid = make([]antiJoinTenantSlot, size)
	}
	sc.nonEmptyTidCap = uint64(len(sc.nonEmptyTid) - 1)
	return sc.nonEmptyTidCap
}

func (sc *AntiJoinScratch) insertNonEmptyTid(epoch uint32, tid int64) {
	mask := sc.nonEmptyTidCap
	idx := antiJoinHash64(uint64(tid)) & mask
	for {
		s := &sc.nonEmptyTid[idx]
		if s.epoch != epoch {
			s.epoch = epoch
			s.tid = tid
			return
		}
		if s.tid == tid {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) hasNonEmptyTid(epoch uint32, tid int64) bool {
	mask := sc.nonEmptyTidCap
	idx := antiJoinHash64(uint64(tid)) & mask
	for {
		s := &sc.nonEmptyTid[idx]
		if s.epoch != epoch {
			return false
		}
		if s.tid == tid {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) ensureBits(words int) []uint64 {
	if cap(sc.bits) < words {
		sc.bits = make([]uint64, words)
	}
	b := sc.bits[:words]
	clear(b)
	return b
}

func (sc *AntiJoinScratch) insertKey(mask uint64, epoch uint32, tid, key int64) {
	idx := antiJoinHashPair(uint64(tid), uint64(key)) & mask
	for {
		s := &sc.slots[idx]
		if s.epoch != epoch {
			s.epoch = epoch
			s.tid = tid
			s.key = key
			return
		}
		if s.tid == tid && s.key == key {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) containsKey(mask uint64, epoch uint32, tid, key int64) bool {
	idx := antiJoinHashPair(uint64(tid), uint64(key)) & mask
	for {
		s := &sc.slots[idx]
		if s.epoch != epoch {
			return false
		}
		if s.tid == tid && s.key == key {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) insertNullTid(epoch uint32, tid int64) {
	mask := sc.nullTidCap
	idx := antiJoinHash64(uint64(tid)) & mask
	for {
		s := &sc.nullTid[idx]
		if s.epoch != epoch {
			s.epoch = epoch
			s.tid = tid
			return
		}
		if s.tid == tid {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (sc *AntiJoinScratch) hasNullTid(epoch uint32, tid int64) bool {
	mask := sc.nullTidCap
	idx := antiJoinHash64(uint64(tid)) & mask
	for {
		s := &sc.nullTid[idx]
		if s.epoch != epoch {
			return false
		}
		if s.tid == tid {
			return true
		}
		idx = (idx + 1) & mask
	}
}

// EvalAntiJoinInto evaluates NOT EXISTS, strict SQL 3VL NOT IN, or
// LEFT JOIN ... WHERE r.pk IS NULL, appending surviving LHS row indices into dst.
// Reusing dst and sc achieves 0 B/op, 0 allocs/op warm.
func EvalAntiJoinInto(
	dst []uint32,
	op AntiJoinOp,
	lhs, rhs AntiJoinRelation,
	sc *AntiJoinScratch,
) ([]uint32, AntiJoinStats, error) {
	if op != AntiJoinNotExists && op != AntiJoinNotIn && op != AntiJoinLeftIsNull {
		return dst[:0], AntiJoinStats{}, ErrAntiJoinInvalidInput
	}
	if err := lhs.validate(); err != nil {
		return dst[:0], AntiJoinStats{}, err
	}
	if err := rhs.validate(); err != nil {
		return dst[:0], AntiJoinStats{}, err
	}
	scoped := len(lhs.TenantIDs) > 0 || len(rhs.TenantIDs) > 0
	if scoped && (len(lhs.TenantIDs) != len(lhs.Keys) || len(rhs.TenantIDs) != len(rhs.Keys)) {
		return dst[:0], AntiJoinStats{}, ErrAntiJoinInvalidInput
	}

	lhsN := len(lhs.Keys)
	rhsN := len(rhs.Keys)
	stats := AntiJoinStats{
		InputRows: uint64(lhsN),
		BuildRows: uint64(rhsN),
	}
	dst = dst[:0]
	if lhsN == 0 {
		stats.ShortCircuit = true
		return dst, stats, nil
	}
	if rhsN == 0 {
		// Empty RHS: NOT EXISTS, NOT IN, and LEFT JOIN ... IS NULL all preserve every LHS row.
		for i := range lhsN {
			dst = append(dst, uint32(i))
		}
		stats.OutputRows = uint64(lhsN)
		stats.ShortCircuit = true
		return dst, stats, nil
	}

	if sc == nil {
		sc = &AntiJoinScratch{}
	}

	// Unscoped fast paths (dense L1 bitmap or epoch-stamped hash table).
	if !scoped {
		rhsAllValid := len(rhs.Valid) == 0
		lhsAllValid := len(lhs.Valid) == 0

		// Single pass over RHS: enforce strict SQL 3VL NOT IN NULL short-circuit
		// and compute [minK, maxK] for L1 bitmap eligibility, stopping early once
		// span exceeds antiJoinDenseSpanMax when NULL checks are not required.
		var minK, maxK int64
		hasAny := false
		checkDense := true
		needNullScan := op == AntiJoinNotIn && !rhsAllValid
		for i := range rhsN {
			if !rhsAllValid && !rhs.Valid[i] {
				if needNullScan {
					stats.ShortCircuit = true
					return dst, stats, nil
				}
				continue
			}
			if !checkDense {
				continue
			}
			k := rhs.Keys[i]
			if !hasAny {
				minK, maxK = k, k
				hasAny = true
			} else if k < minK {
				minK = k
				if uint64(maxK)-uint64(minK) >= antiJoinDenseSpanMax {
					checkDense = false
					if !needNullScan {
						break
					}
				}
			} else if k > maxK {
				maxK = k
				if uint64(maxK)-uint64(minK) >= antiJoinDenseSpanMax {
					checkDense = false
					if !needNullScan {
						break
					}
				}
			}
		}
		if !hasAny {
			// All RHS rows were NULL (and op != NOT IN, since NOT IN already returned 0).
			for i := range lhsN {
				dst = append(dst, uint32(i))
			}
			stats.OutputRows = uint64(lhsN)
			stats.ShortCircuit = true
			return dst, stats, nil
		}

		spanU := uint64(maxK) - uint64(minK)
		if checkDense && spanU < antiJoinDenseSpanMax {
			stats.UsedBitmap = true
			span := spanU + 1
			words := int((span + 63) >> 6)
			bm := sc.ensureBits(words)
			bmLen := uint64(len(bm))
			minU := uint64(minK)
			for i := range rhsN {
				if !rhsAllValid && !rhs.Valid[i] {
					continue
				}
				off := uint64(rhs.Keys[i]) - minU
				bm[off>>6] |= uint64(1) << (off & 63)
			}

			excludeNullProbe := op == AntiJoinNotIn
			if lhsAllValid && cap(dst) >= lhsN {
				out := dst[:lhsN]
				_ = out[lhsN-1]
				w := 0
				keys := lhs.Keys
				i := 0
				for ; i+antiJoinBatchSize <= lhsN; i += antiJoinBatchSize {
					chunk := keys[i : i+antiJoinBatchSize]
					_ = chunk[antiJoinBatchSize-1]
					for j := range antiJoinBatchSize {
						off := uint64(chunk[j]) - minU
						wIdx := off >> 6
						var bit uint64
						if wIdx < bmLen {
							bit = (bm[wIdx] >> (off & 63)) & 1
						}
						out[w] = uint32(i + j)
						w += int(bit ^ 1)
					}
				}
				for ; i < lhsN; i++ {
					off := uint64(keys[i]) - minU
					wIdx := off >> 6
					var bit uint64
					if wIdx < bmLen {
						bit = (bm[wIdx] >> (off & 63)) & 1
					}
					out[w] = uint32(i)
					w += int(bit ^ 1)
				}
				dst = out[:w]
			} else if lhsAllValid {
				keys := lhs.Keys
				i := 0
				for ; i+antiJoinBatchSize <= lhsN; i += antiJoinBatchSize {
					chunk := keys[i : i+antiJoinBatchSize]
					_ = chunk[antiJoinBatchSize-1]
					for j := range antiJoinBatchSize {
						off := uint64(chunk[j]) - minU
						wIdx := off >> 6
						if wIdx >= bmLen || (bm[wIdx]>>(off&63))&1 == 0 {
							dst = append(dst, uint32(i+j))
						}
					}
				}
				for ; i < lhsN; i++ {
					off := uint64(keys[i]) - minU
					wIdx := off >> 6
					if wIdx >= bmLen || (bm[wIdx]>>(off&63))&1 == 0 {
						dst = append(dst, uint32(i))
					}
				}
			} else {
				keys := lhs.Keys
				for i := range lhsN {
					if !lhs.Valid[i] {
						if !excludeNullProbe {
							dst = append(dst, uint32(i))
						}
						continue
					}
					off := uint64(keys[i]) - minU
					wIdx := off >> 6
					if wIdx >= bmLen || (bm[wIdx]>>(off&63))&1 == 0 {
						dst = append(dst, uint32(i))
					}
				}
			}
			stats.OutputRows = uint64(len(dst))
			return dst, stats, nil
		}

		// Wide-range L1 split-block bloom filter + epoch-stamped hash table path.
		// Every non-matching probe row is rejected in 1 L1 cache-line touch before
		// touching the larger L2/L3 keySlots table (single hash reused for both).
		epoch := sc.nextEpoch()
		mask := sc.ensureKeySlots(rhsN)
		useBloom := rhsN >= 64
		if useBloom {
			sc.bloom.Reset(rhsN)
			for i := range rhsN {
				if !rhsAllValid && !rhs.Valid[i] {
					continue
				}
				k := rhs.Keys[i]
				h := antiJoinHash64(uint64(k))
				sc.bloom.InsertHash(h)
				sc.insertUnscopedKeyHash(mask, epoch, h, k)
			}
		} else {
			sc.bloom.Disable()
			for i := range rhsN {
				if !rhsAllValid && !rhs.Valid[i] {
					continue
				}
				sc.insertUnscopedKey(mask, epoch, rhs.Keys[i])
			}
		}
		excludeNullProbe := op == AntiJoinNotIn
		if lhsAllValid && cap(dst) >= lhsN && useBloom {
			out := dst[:lhsN]
			_ = out[lhsN-1]
			w := 0
			keys := lhs.Keys
			bloom := &sc.bloom
			var hBuf [64]uint64
			for base := 0; base < lhsN; base += 64 {
				n := min(64, lhsN-base)
				chunk := keys[base : base+n]
				for j, k := range chunk {
					hBuf[j] = antiJoinHash64(uint64(k))
				}
				hitMask := bloom.MayContainHashesMask(hBuf[:n])
				if hitMask == 0 {
					outChunk := out[w : w+n]
					for j := range outChunk {
						outChunk[j] = uint32(base + j)
					}
					w += n
					continue
				}
				for j, k := range chunk {
					out[w] = uint32(base + j)
					if (hitMask>>uint(j))&1 == 0 || !sc.containsUnscopedKeyHash(mask, epoch, hBuf[j], k) {
						w++
					}
				}
			}
			dst = out[:w]
		} else if lhsAllValid && useBloom {
			keys := lhs.Keys
			bloom := &sc.bloom
			var hBuf [64]uint64
			for base := 0; base < lhsN; base += 64 {
				n := min(64, lhsN-base)
				chunk := keys[base : base+n]
				for j, k := range chunk {
					hBuf[j] = antiJoinHash64(uint64(k))
				}
				hitMask := bloom.MayContainHashesMask(hBuf[:n])
				if hitMask == 0 {
					for j := range chunk {
						dst = append(dst, uint32(base+j))
					}
					continue
				}
				for j, k := range chunk {
					if (hitMask>>uint(j))&1 == 0 || !sc.containsUnscopedKeyHash(mask, epoch, hBuf[j], k) {
						dst = append(dst, uint32(base+j))
					}
				}
			}
		} else if lhsAllValid {
			keys := lhs.Keys
			for i := range lhsN {
				k := keys[i]
				h := antiJoinHash64(uint64(k))
				if !sc.containsUnscopedKeyHash(mask, epoch, h, k) {
					dst = append(dst, uint32(i))
				}
			}
		} else {
			bloom := &sc.bloom
			for i := range lhsN {
				if !lhs.Valid[i] {
					if !excludeNullProbe {
						dst = append(dst, uint32(i))
					}
					continue
				}
				k := lhs.Keys[i]
				h := antiJoinHash64(uint64(k))
				if (useBloom && !bloom.MayContainHash(h)) || !sc.containsUnscopedKeyHash(mask, epoch, h, k) {
					dst = append(dst, uint32(i))
				}
			}
		}
		stats.OutputRows = uint64(len(dst))
		return dst, stats, nil
	}

	// Tenant-scoped correlated anti-join path:
	//   l.tenant_id = r.tenant_id AND l.key = r.key
	rhsAllValid := len(rhs.Valid) == 0
	rhsAllTidValid := len(rhs.TenantValid) == 0
	lhsAllValid := len(lhs.Valid) == 0
	lhsAllTidValid := len(lhs.TenantValid) == 0

	epoch := sc.nextEpoch()
	mask := sc.ensureSlots(rhsN)
	hasAnyNullTid := false
	hasAnyTenantKey := false
	trackNonEmptyTid := op == AntiJoinNotIn && !lhsAllValid
	if op == AntiJoinNotIn {
		// Track which tenant_ids have at least one NULL key, so per-tenant SQL 3VL NOT IN is exact.
		sc.ensureNullTid(rhsN)
		if trackNonEmptyTid {
			sc.ensureNonEmptyTid(rhsN)
		}
	}
	for i := range rhsN {
		if !rhsAllTidValid && !rhs.TenantValid[i] {
			continue
		}
		tid := rhs.TenantIDs[i]
		if !rhsAllValid && !rhs.Valid[i] {
			if op == AntiJoinNotIn {
				sc.insertNullTid(epoch, tid)
				hasAnyNullTid = true
			}
			continue
		}
		sc.insertKey(mask, epoch, tid, rhs.Keys[i])
		if trackNonEmptyTid {
			sc.insertNonEmptyTid(epoch, tid)
		}
		hasAnyTenantKey = true
	}

	if op == AntiJoinNotIn {
		// For correlated NOT IN by tenant_id:
		//   - NULL l.tenant_id: matching RHS partition is empty -> survives.
		//   - Non-null l.tenant_id with any NULL r.key in that tenant -> 0 rows for that tenant.
		//   - Non-null l.tenant_id with no NULL r.key and no non-null r.key (empty partition) -> survives!
		//   - Non-null l.tenant_id with >=1 non-null r.key and no NULL r.key:
		//       NULL l.key -> UNKNOWN (excluded); non-null l.key -> survives iff absent.
		for i := range lhsN {
			if !lhsAllTidValid && !lhs.TenantValid[i] {
				dst = append(dst, uint32(i))
				continue
			}
			tid := lhs.TenantIDs[i]
			if hasAnyNullTid && sc.hasNullTid(epoch, tid) {
				continue
			}
			if !lhsAllValid && !lhs.Valid[i] {
				// Survives only if tenant has zero RHS rows (since partition has no NULLs).
				if !hasAnyTenantKey || !sc.hasNonEmptyTid(epoch, tid) {
					dst = append(dst, uint32(i))
				}
				continue
			}
			if !hasAnyTenantKey || !sc.containsKey(mask, epoch, tid, lhs.Keys[i]) {
				dst = append(dst, uint32(i))
			}
		}
		stats.OutputRows = uint64(len(dst))
		return dst, stats, nil
	}

	for i := range lhsN {
		if (!lhsAllTidValid && !lhs.TenantValid[i]) || (!lhsAllValid && !lhs.Valid[i]) {
			dst = append(dst, uint32(i))
			continue
		}
		if !hasAnyTenantKey || !sc.containsKey(mask, epoch, lhs.TenantIDs[i], lhs.Keys[i]) {
			dst = append(dst, uint32(i))
		}
	}
	stats.OutputRows = uint64(len(dst))
	return dst, stats, nil
}
