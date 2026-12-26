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
	epoch      uint32
	bits       []uint64
	bloom      storeio.SplitBlockBloom64
	keySlots   []antiJoinKeySlot
	slots      []antiJoinSlot
	nullTid    []antiJoinTenantSlot
	nullTidCap uint64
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

func (sc *AntiJoinScratch) containsUnscopedKey(mask uint64, epoch uint32, key int64) bool {
	return sc.containsUnscopedKeyHash(mask, epoch, antiJoinHash64(uint64(key)), key)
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

		// Strict SQL 3VL NOT IN: any NULL in non-empty RHS forces 0 surviving rows.
		if op == AntiJoinNotIn && !rhsAllValid {
			for i := range rhsN {
				if !rhs.Valid[i] {
					stats.ShortCircuit = true
					return dst, stats, nil
				}
			}
		}

		// Check if RHS non-null keys fit inside a compact L1-resident bitmap.
		var minK, maxK int64
		hasAny := false
		for i := range rhsN {
			if !rhsAllValid && !rhs.Valid[i] {
				continue
			}
			k := rhs.Keys[i]
			if !hasAny {
				minK, maxK = k, k
				hasAny = true
			} else if k < minK {
				minK = k
			} else if k > maxK {
				maxK = k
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
		if spanU < antiJoinDenseSpanMax {
			stats.UsedBitmap = true
			span := spanU + 1
			words := int((span + 63) >> 6)
			bm := sc.ensureBits(words)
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
					for j := range antiJoinBatchSize {
						r := i + j
						off := uint64(keys[r]) - minU
						out[w] = uint32(r)
						if off >= span || (bm[off>>6]>>(off&63))&1 == 0 {
							w++
						}
					}
				}
				for ; i < lhsN; i++ {
					off := uint64(keys[i]) - minU
					out[w] = uint32(i)
					if off >= span || (bm[off>>6]>>(off&63))&1 == 0 {
						w++
					}
				}
				dst = out[:w]
			} else if lhsAllValid {
				i := 0
				for ; i+antiJoinBatchSize <= lhsN; i += antiJoinBatchSize {
					for j := range antiJoinBatchSize {
						r := i + j
						off := uint64(lhs.Keys[r]) - minU
						if off >= span || (bm[off>>6]>>(off&63))&1 == 0 {
							dst = append(dst, uint32(r))
						}
					}
				}
				for ; i < lhsN; i++ {
					off := uint64(lhs.Keys[i]) - minU
					if off >= span || (bm[off>>6]>>(off&63))&1 == 0 {
						dst = append(dst, uint32(i))
					}
				}
			} else {
				for i := range lhsN {
					if !lhs.Valid[i] {
						if !excludeNullProbe {
							dst = append(dst, uint32(i))
						}
						continue
					}
					off := uint64(lhs.Keys[i]) - minU
					if off >= span || (bm[off>>6]>>(off&63))&1 == 0 {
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
					for j := range n {
						out[w] = uint32(base + j)
						w++
					}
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
		} else if lhsAllValid {
			bloom := &sc.bloom
			i := 0
			for ; i+antiJoinBatchSize <= lhsN; i += antiJoinBatchSize {
				for j := range antiJoinBatchSize {
					r := i + j
					k := lhs.Keys[r]
					h := antiJoinHash64(uint64(k))
					if (useBloom && !bloom.MayContainHash(h)) || !sc.containsUnscopedKeyHash(mask, epoch, h, k) {
						dst = append(dst, uint32(r))
					}
				}
			}
			for ; i < lhsN; i++ {
				k := lhs.Keys[i]
				h := antiJoinHash64(uint64(k))
				if (useBloom && !bloom.MayContainHash(h)) || !sc.containsUnscopedKeyHash(mask, epoch, h, k) {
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
	if op == AntiJoinNotIn {
		// Track which tenant_ids have at least one NULL key, so per-tenant SQL 3VL NOT IN is exact.
		sc.ensureNullTid(rhsN)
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
		hasAnyTenantKey = true
	}

	if op == AntiJoinNotIn {
		// For correlated NOT IN by tenant_id:
		//   - NULL l.tenant_id: matching RHS partition is empty -> survives.
		//   - Non-null l.tenant_id with any NULL r.key in that tenant -> 0 rows for that tenant.
		//   - Non-null l.tenant_id with no NULL r.key and no non-null r.key (empty partition) -> survives!
		//   - Non-null l.tenant_id with >=1 non-null r.key and no NULL r.key:
		//       NULL l.key -> UNKNOWN (excluded); non-null l.key -> survives iff absent.
		// Note: we track non-empty partitions using a tiny sentinel key check only when !lhsAllValid.
		// To avoid allocating or doubling memory, store tenant existence in a separate epoch pass
		// via sc.slots with special probe only if needed; here we keep exact partition tracking via
		// a single reusable helper slice on sc when needed.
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
				if !hasAnyTenantKey || !sc.tenantHasNonNullKey(mask, epoch, tid) {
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

// tenantHasNonNullKey reports whether any inserted non-null RHS key belongs to tid.
// Only invoked on the rare correlated NOT IN + NULL probe key path.
func (sc *AntiJoinScratch) tenantHasNonNullKey(mask uint64, epoch uint32, tid int64) bool {
	for i := uint64(0); i <= mask; i++ {
		s := &sc.slots[i]
		if s.epoch == epoch && s.tid == tid {
			return true
		}
	}
	return false
}

// --- Disjunctive Membership-OR-Public UNION Top-K Engine ---------------------

// EntitiesColumnar holds columnar entity attributes for disjunctive
// membership-OR-public UNION Top-K evaluation.
// Optional PublicOrder holds row indices of public_flag=true entities sorted by
// (GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id DESC).
type EntitiesColumnar struct {
	TenantID       []int64
	EntityID       []int64
	PublicFlag     []bool
	LastEventAt    []int64
	LastEventValid []bool
	CreatedAt      []int64
	CreatedValid   []bool
	PublicOrder    []uint32
}

// MembershipsColumnar holds (tenant_id, account_id, entity_id) membership tuples.
type MembershipsColumnar struct {
	TenantID  []int64
	AccountID []int64
	EntityID  []int64
}

// OrUnionTopKRequest identifies the tenant, account, and LIMIT K cutoff.
type OrUnionTopKRequest struct {
	TenantID  int64
	AccountID int64
	Limit     int
}

// OrUnionTopKRow is one winning row ordered by
// (GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id DESC).
type OrUnionTopKRow struct {
	RowIdx    uint32
	EntityID  int64
	SortTS    int64
	SortNull  bool
	ViaMember bool
	ViaPublic bool
}

// OrUnionTopKStats reports pruning and deduplication telemetry.
type OrUnionTopKStats struct {
	MembersScanned uint64
	PublicScanned  uint64
	EntitiesScored uint64
	DedupSkipped   uint64
	CutoffSkips    uint64
	EarlyExits     uint64
	UsedDualBranch bool
}

type entityPKSlot struct {
	occupied bool
	tid      int64
	entityID int64
	rowIdx   uint32
}

type memberEntitySlot struct {
	epoch    uint32
	_        uint32
	entityID int64
}

type memberAcctSlot struct {
	occupied  bool
	tenantID  int64
	accountID int64
	start     uint32
	length    uint32
}

// OrUnionTopKScratch owns reusable flat, pointer-free slabs so steady-state
// EvalOrUnionTopKInto calls allocate 0 B/op, 0 allocs/op.
type OrUnionTopKScratch struct {
	epoch       uint32
	seenEpoch   []uint32
	memberSlots []memberEntitySlot
	memberBuf   []int64
	memberBloom storeio.SplitBlockBloom64
	heap        []OrUnionTopKRow
	pkSlots     []entityPKSlot
	pkMask      uint64
	pkBuiltFor  int
	// Optional CSR membership index keyed by (tenant_id, account_id).
	acctSlots    []memberAcctSlot
	acctMask     uint64
	acctBuiltFor int
	acctEntities []int64
}

func (e *EntitiesColumnar) validate() error {
	n := len(e.EntityID)
	if len(e.TenantID) != n || len(e.PublicFlag) != n {
		return ErrOrUnionTopKInvalidInput
	}
	if len(e.LastEventAt) != n || len(e.CreatedAt) != n {
		return ErrOrUnionTopKInvalidInput
	}
	if len(e.LastEventValid) != 0 && len(e.LastEventValid) != n {
		return ErrOrUnionTopKInvalidInput
	}
	if len(e.CreatedValid) != 0 && len(e.CreatedValid) != n {
		return ErrOrUnionTopKInvalidInput
	}
	for _, r := range e.PublicOrder {
		if int(r) >= n {
			return ErrOrUnionTopKInvalidInput
		}
	}
	return nil
}

func (m *MembershipsColumnar) validate() error {
	n := len(m.EntityID)
	if len(m.TenantID) != n || len(m.AccountID) != n {
		return ErrOrUnionTopKInvalidInput
	}
	return nil
}

// BuildEntityIndex prepares the O(1) (tenant_id, entity_id) -> rowIdx lookup table
// inside sc so repeated queries over the same entities snapshot execute the
// dual-branch membership-OR-public UNION Top-K path with dynamic cutoff early-exit
// and 0 allocs/run warm.
func (sc *OrUnionTopKScratch) BuildEntityIndex(e EntitiesColumnar) error {
	if err := e.validate(); err != nil {
		return err
	}
	n := len(e.EntityID)
	size := antiJoinNextPow2(n * 2)
	if len(sc.pkSlots) < size {
		sc.pkSlots = make([]entityPKSlot, size)
	} else {
		clear(sc.pkSlots[:size])
	}
	mask := uint64(size - 1)
	for r := range n {
		tid := e.TenantID[r]
		eid := e.EntityID[r]
		idx := antiJoinHashPair(uint64(tid), uint64(eid)) & mask
		for {
			s := &sc.pkSlots[idx]
			if !s.occupied {
				s.occupied = true
				s.tid = tid
				s.entityID = eid
				s.rowIdx = uint32(r)
				break
			}
			if s.tid == tid && s.entityID == eid {
				break
			}
			idx = (idx + 1) & mask
		}
	}
	sc.pkMask = mask
	sc.pkBuiltFor = n
	return nil
}

// BuildMemberIndex prepares a flat CSR index on memberships keyed by
// (tenant_id, account_id) so the dual-branch UNION Top-K path runs in
// O(|account_members| + K_public_before_cutoff) with 0 allocs/run warm.
func (sc *OrUnionTopKScratch) BuildMemberIndex(m MembershipsColumnar) error {
	if err := m.validate(); err != nil {
		return err
	}
	n := len(m.EntityID)
	size := antiJoinNextPow2(max(n, 8) * 2)
	if len(sc.acctSlots) < size {
		sc.acctSlots = make([]memberAcctSlot, size)
	} else {
		clear(sc.acctSlots[:size])
	}
	if cap(sc.acctEntities) < n {
		sc.acctEntities = make([]int64, n)
	}
	sc.acctEntities = sc.acctEntities[:n]
	mask := uint64(size - 1)
	if n == 0 {
		sc.acctMask = mask
		sc.acctBuiltFor = 0
		return nil
	}

	// Pass 1: count rows per (tenant_id, account_id).
	for i := range n {
		tid, aid := m.TenantID[i], m.AccountID[i]
		idx := antiJoinHashPair(uint64(tid), uint64(aid)) & mask
		for {
			s := &sc.acctSlots[idx]
			if !s.occupied {
				s.occupied = true
				s.tenantID = tid
				s.accountID = aid
				s.length = 1
				break
			}
			if s.tenantID == tid && s.accountID == aid {
				s.length++
				break
			}
			idx = (idx + 1) & mask
		}
	}
	// Pass 2: prefix-sum offsets (store write cursor in start initially).
	cursor := uint32(0)
	for i := range size {
		s := &sc.acctSlots[i]
		if s.occupied {
			s.start = cursor
			cursor += s.length
			s.length = 0
		}
	}
	// Pass 3: scatter entity_ids into CSR slab.
	for i := range n {
		tid, aid := m.TenantID[i], m.AccountID[i]
		idx := antiJoinHashPair(uint64(tid), uint64(aid)) & mask
		for {
			s := &sc.acctSlots[idx]
			if s.tenantID == tid && s.accountID == aid {
				sc.acctEntities[s.start+s.length] = m.EntityID[i]
				s.length++
				break
			}
			idx = (idx + 1) & mask
		}
	}
	sc.acctMask = mask
	sc.acctBuiltFor = n
	return nil
}

func (sc *OrUnionTopKScratch) lookupMemberEntities(tid, aid int64) []int64 {
	if sc.acctMask == 0 || sc.acctBuiltFor == 0 {
		return nil
	}
	idx := antiJoinHashPair(uint64(tid), uint64(aid)) & sc.acctMask
	for {
		s := &sc.acctSlots[idx]
		if !s.occupied {
			return nil
		}
		if s.tenantID == tid && s.accountID == aid {
			return sc.acctEntities[s.start : s.start+s.length]
		}
		idx = (idx + 1) & sc.acctMask
	}
}

func (sc *OrUnionTopKScratch) lookupEntity(tid, eid int64) (uint32, bool) {
	if sc.pkMask == 0 || sc.pkBuiltFor == 0 {
		return 0, false
	}
	idx := antiJoinHashPair(uint64(tid), uint64(eid)) & sc.pkMask
	for {
		s := &sc.pkSlots[idx]
		if !s.occupied {
			return 0, false
		}
		if s.tid == tid && s.entityID == eid {
			return s.rowIdx, true
		}
		idx = (idx + 1) & sc.pkMask
	}
}

func (sc *OrUnionTopKScratch) nextEpoch(entityCount int) uint32 {
	if cap(sc.seenEpoch) < entityCount {
		sc.seenEpoch = make([]uint32, entityCount)
	}
	sc.seenEpoch = sc.seenEpoch[:entityCount]
	sc.epoch++
	if sc.epoch == 0 {
		sc.epoch = 1
		clear(sc.seenEpoch)
		clear(sc.memberSlots)
	}
	return sc.epoch
}

func (sc *OrUnionTopKScratch) ensureMemberSlots(need int) uint64 {
	size := antiJoinNextPow2(need * 2)
	if len(sc.memberSlots) < size {
		sc.memberSlots = make([]memberEntitySlot, size)
	}
	return uint64(len(sc.memberSlots) - 1)
}

func (sc *OrUnionTopKScratch) insertMemberHash(mask uint64, epoch uint32, h uint64, eid int64) {
	idx := h & mask
	for {
		s := &sc.memberSlots[idx]
		if s.epoch != epoch {
			s.epoch = epoch
			s.entityID = eid
			return
		}
		if s.entityID == eid {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (sc *OrUnionTopKScratch) hasMemberHash(mask uint64, epoch uint32, h uint64, eid int64) bool {
	idx := h & mask
	for {
		s := &sc.memberSlots[idx]
		if s.epoch != epoch {
			return false
		}
		if s.entityID == eid {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (sc *OrUnionTopKScratch) insertMember(mask uint64, epoch uint32, eid int64) {
	sc.insertMemberHash(mask, epoch, antiJoinHash64(uint64(eid)), eid)
}

func (sc *OrUnionTopKScratch) hasMember(mask uint64, epoch uint32, eid int64) bool {
	return sc.hasMemberHash(mask, epoch, antiJoinHash64(uint64(eid)), eid)
}

// greatestTS computes SQL GREATEST(last_event_at, created_at):
// NULL inputs are ignored unless both are NULL.
func greatestTS(e *EntitiesColumnar, r int) (ts int64, isNull bool) {
	leValid := len(e.LastEventValid) == 0 || e.LastEventValid[r]
	crValid := len(e.CreatedValid) == 0 || e.CreatedValid[r]
	var a, b int64
	if leValid {
		a = e.LastEventAt[r]
	}
	if crValid {
		b = e.CreatedAt[r]
	}
	k, ok := GreatestTS(a, leValid, b, crValid)
	return k, !ok
}

var orUnionOrder = OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: false}

// orUnionBetter reports whether candidate a ranks strictly ahead of b under
// ORDER BY sort_ts DESC NULLS LAST, entity_id DESC.
func orUnionBetter(aTS int64, aNull bool, aID int64, bTS int64, bNull bool, bID int64) bool {
	return orUnionOrder.Outranks(aTS, !aNull, uint64(aID), bTS, !bNull, uint64(bID))
}

func orUnionRowBetter(a, b OrUnionTopKRow) bool {
	return orUnionOrder.Outranks(a.SortTS, !a.SortNull, uint64(a.EntityID), b.SortTS, !b.SortNull, uint64(b.EntityID))
}

func orUnionPush(h []OrUnionTopKRow, k int, cand OrUnionTopKRow) ([]OrUnionTopKRow, bool) {
	return TopKPush(h, k, cand, orUnionRowBetter)
}

func orUnionDrainDesc(dst []OrUnionTopKRow, h []OrUnionTopKRow) []OrUnionTopKRow {
	return TopKDrainInto(dst, h, orUnionRowBetter)
}

// EvalOrUnionTopKInto computes:
//
//	SELECT entity_id, GREATEST(last_event_at, created_at) AS sort_ts
//	FROM entities e
//	WHERE e.tenant_id = req.TenantID
//	  AND (
//	    EXISTS (
//	      SELECT 1 FROM memberships m
//	      WHERE m.tenant_id = req.TenantID AND m.entity_id = e.entity_id AND m.account_id = req.AccountID
//	    )
//	    OR e.public_flag = true
//	  )
//	ORDER BY sort_ts DESC NULLS LAST, entity_id DESC
//	LIMIT req.Limit
//
// When sc.BuildEntityIndex(entities) has been called and entities.PublicOrder is
// supplied, it runs the dual-branch UNION Top-K path with epoch-stamped O(1)
// deduplication and dynamic cutoff early-exit on the sorted public stream.
// Otherwise it executes a single-pass dynamic-cutoff scan with epoch-stamped
// membership hash probing. Reusing dst and sc allocates 0 B/op, 0 allocs/op warm.
func EvalOrUnionTopKInto(
	dst []OrUnionTopKRow,
	entities EntitiesColumnar,
	memberships MembershipsColumnar,
	req OrUnionTopKRequest,
	sc *OrUnionTopKScratch,
) ([]OrUnionTopKRow, OrUnionTopKStats, error) {
	if err := entities.validate(); err != nil {
		return dst[:0], OrUnionTopKStats{}, err
	}
	if err := memberships.validate(); err != nil {
		return dst[:0], OrUnionTopKStats{}, err
	}
	dst = dst[:0]
	if req.Limit <= 0 || len(entities.EntityID) == 0 {
		return dst, OrUnionTopKStats{}, nil
	}
	if sc == nil {
		sc = &OrUnionTopKScratch{}
	}
	if cap(sc.heap) < req.Limit {
		sc.heap = make([]OrUnionTopKRow, 0, req.Limit)
	}
	heap := sc.heap[:0]
	var stats OrUnionTopKStats
	epoch := sc.nextEpoch(len(entities.EntityID))

	// Dual-branch indexed UNION Top-K path: O(|memberships| + K_public_before_cutoff),
	// or O(|account_members| + K_public_before_cutoff) when BuildMemberIndex was called.
	if sc.pkBuiltFor == len(entities.EntityID) && sc.pkMask != 0 && len(entities.PublicOrder) > 0 {
		stats.UsedDualBranch = true
		admitMember := func(eid int64) {
			stats.MembersScanned++
			rowIdx, ok := sc.lookupEntity(req.TenantID, eid)
			if !ok {
				return
			}
			if sc.seenEpoch[rowIdx] == epoch {
				stats.DedupSkipped++
				return
			}
			sc.seenEpoch[rowIdx] = epoch
			r := int(rowIdx)
			ts, isNull := greatestTS(&entities, r)
			stats.EntitiesScored++
			var pushed bool
			heap, pushed = orUnionPush(heap, req.Limit, OrUnionTopKRow{
				RowIdx:    rowIdx,
				EntityID:  entities.EntityID[r],
				SortTS:    ts,
				SortNull:  isNull,
				ViaMember: true,
				ViaPublic: entities.PublicFlag[r],
			})
			if !pushed {
				stats.CutoffSkips++
			}
		}
		if sc.acctBuiltFor == len(memberships.EntityID) && sc.acctMask != 0 {
			for _, eid := range sc.lookupMemberEntities(req.TenantID, req.AccountID) {
				admitMember(eid)
			}
		} else {
			memN := len(memberships.EntityID)
			for i := range memN {
				if memberships.TenantID[i] != req.TenantID || memberships.AccountID[i] != req.AccountID {
					continue
				}
				admitMember(memberships.EntityID[i])
			}
		}

		// Public stream is ordered by (GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id DESC).
		// Once heap is full and the current public row cannot beat heap[0], stop immediately.
		for _, rowIdx := range entities.PublicOrder {
			r := int(rowIdx)
			ts, isNull := greatestTS(&entities, r)
			if len(heap) == req.Limit && !orUnionBetter(ts, isNull, entities.EntityID[r], heap[0].SortTS, heap[0].SortNull, heap[0].EntityID) {
				stats.EarlyExits++
				break
			}
			stats.PublicScanned++
			if entities.TenantID[r] != req.TenantID || !entities.PublicFlag[r] {
				continue
			}
			if sc.seenEpoch[rowIdx] == epoch {
				stats.DedupSkipped++
				continue
			}
			sc.seenEpoch[rowIdx] = epoch
			stats.EntitiesScored++
			var pushed bool
			heap, pushed = orUnionPush(heap, req.Limit, OrUnionTopKRow{
				RowIdx:    rowIdx,
				EntityID:  entities.EntityID[r],
				SortTS:    ts,
				SortNull:  isNull,
				ViaPublic: true,
			})
			if !pushed {
				stats.CutoffSkips++
			}
		}

		sc.heap = heap
		return orUnionDrainDesc(dst, heap), stats, nil
	}

	// Single-pass fallback: collect ONLY matching (tenant, account) member IDs
	// first so memberSlots and L1 SplitBlockBloom64 are sized to |account_members|
	// instead of total |memberships| (avoiding multi-MB L3 table probes).
	var memberMask uint64
	hasMembers := false
	useMemberBloom := false
	if sc.acctBuiltFor == len(memberships.EntityID) && sc.acctMask != 0 {
		mids := sc.lookupMemberEntities(req.TenantID, req.AccountID)
		if len(mids) > 0 {
			stats.MembersScanned = uint64(len(mids))
			memberMask = sc.ensureMemberSlots(len(mids))
			useMemberBloom = len(mids) >= 32
			if useMemberBloom {
				sc.memberBloom.Reset(len(mids))
			} else {
				sc.memberBloom.Disable()
			}
			for _, eid := range mids {
				h := antiJoinHash64(uint64(eid))
				if useMemberBloom {
					sc.memberBloom.InsertHash(h)
				}
				sc.insertMemberHash(memberMask, epoch, h, eid)
			}
			hasMembers = true
		}
	} else if len(memberships.EntityID) > 0 {
		sc.memberBuf = sc.memberBuf[:0]
		mTen := memberships.TenantID
		mAcc := memberships.AccountID
		mEnt := memberships.EntityID
		reqT, reqA := req.TenantID, req.AccountID
		for i := range mEnt {
			if mAcc[i] != reqA || mTen[i] != reqT {
				continue
			}
			sc.memberBuf = append(sc.memberBuf, mEnt[i])
		}
		if len(sc.memberBuf) > 0 {
			stats.MembersScanned = uint64(len(sc.memberBuf))
			memberMask = sc.ensureMemberSlots(len(sc.memberBuf))
			useMemberBloom = len(sc.memberBuf) >= 32
			if useMemberBloom {
				sc.memberBloom.Reset(len(sc.memberBuf))
			} else {
				sc.memberBloom.Disable()
			}
			for _, eid := range sc.memberBuf {
				h := antiJoinHash64(uint64(eid))
				if useMemberBloom {
					sc.memberBloom.InsertHash(h)
				}
				sc.insertMemberHash(memberMask, epoch, h, eid)
			}
			hasMembers = true
		}
	}

	entN := len(entities.EntityID)
	mBloom := &sc.memberBloom
	for r := range entN {
		if entities.TenantID[r] != req.TenantID {
			continue
		}
		ts, isNull := greatestTS(&entities, r)
		eid := entities.EntityID[r]
		if len(heap) == req.Limit && !orUnionBetter(ts, isNull, eid, heap[0].SortTS, heap[0].SortNull, heap[0].EntityID) {
			stats.CutoffSkips++
			continue
		}
		isPub := entities.PublicFlag[r]
		isMem := false
		if hasMembers {
			h := antiJoinHash64(uint64(eid))
			if (!useMemberBloom || mBloom.MayContainHash(h)) && sc.hasMemberHash(memberMask, epoch, h, eid) {
				isMem = true
			}
		}
		if !isPub && !isMem {
			continue
		}
		stats.EntitiesScored++
		if isPub {
			stats.PublicScanned++
		}
		heap, _ = orUnionPush(heap, req.Limit, OrUnionTopKRow{
			RowIdx:    uint32(r),
			EntityID:  eid,
			SortTS:    ts,
			SortNull:  isNull,
			ViaMember: isMem,
			ViaPublic: isPub,
		})
	}
	sc.heap = heap
	return orUnionDrainDesc(dst, heap), stats, nil
}
