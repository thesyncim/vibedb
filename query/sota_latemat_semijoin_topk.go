package query

import (
	"math/bits"
	"slices"
)

// AttrPair is one compact dictionary-coded key/value entry for exact attrs @>
// containment checks without allocating maps or decoding JSON documents.
type AttrPair struct {
	Key uint32
	Val uint32
}

// EntityPayload represents wide parent columns that must only be materialized
// for the final Limit winning rows.
type EntityPayload struct {
	Title    string
	Metadata string
	Region   string
	Score    float64
	Extra0   uint64
	Extra1   uint64
}

// EntityColumns stores parent entities in dense, pointer-free (noscan) columnar
// arrays so selective semi-joins filter and rank solely over compact hot arrays.
//
// Optional *Valid bitsets use 1 bit per row (LSB-first per uint64 word):
// when a *Valid slice is nil, every row in that column is treated as non-null.
type EntityColumns struct {
	RowCount int

	EntityID []uint64
	TenantID []uint32
	Kind     []uint16
	AttrBits []uint64

	// Optional CSR dictionary-coded key/value pairs per entity, sorted by Key.
	AttrKVOffs []uint32
	AttrKVData []AttrPair

	// SQL 3-valued boolean columns (valid=0 => NULL, valid=1 & true=0 => false,
	// valid=1 & true=1 => true). Evaluated with exact IS NOT true semantics.
	DisabledValid []uint64
	DisabledTrue  []uint64
	HiddenValid   []uint64
	HiddenTrue    []uint64
	DeletedValid  []uint64
	DeletedTrue   []uint64

	// Nullable event/creation timestamps for GREATEST(last_event_at, created_at).
	LastEventAt      []int64
	LastEventAtValid []uint64
	CreatedAt        []int64
	CreatedAtValid   []uint64

	// Wide row payload accessed exclusively during final winner materialization.
	Payload []EntityPayload
}

// MembershipIndex maps (tenant_id, account_id) to compact entityRowID slices
// stored in a single pointer-free CSR array for cache-friendly semi-join probes.
type MembershipIndex struct {
	entityRows []uint32
	keys       []membershipKey
	spans      []membershipSpan
	used       []uint32
	mask       uint64
}

type membershipKey struct {
	tenantID  uint32
	_         uint32
	accountID uint64
}

type membershipSpan struct {
	off uint32
	len uint32
}

// MembershipEntry is one child row linking (tenant_id, account_id) -> entityRowID.
type MembershipEntry struct {
	TenantID    uint32
	AccountID   uint64
	EntityRowID uint32
}

// BuildMembershipIndex packs child membership rows into an immutable CSR
// lookup index with zero pointers in its bucket or row arrays.
func BuildMembershipIndex(entries []MembershipEntry) *MembershipIndex {
	if len(entries) == 0 {
		return &MembershipIndex{}
	}
	// Group entries by (tenant_id, account_id) via a temporary slice sort.
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b MembershipEntry) int {
		if a.TenantID != b.TenantID {
			if a.TenantID < b.TenantID {
				return -1
			}
			return 1
		}
		if a.AccountID != b.AccountID {
			if a.AccountID < b.AccountID {
				return -1
			}
			return 1
		}
		if a.EntityRowID < b.EntityRowID {
			return -1
		}
		if a.EntityRowID > b.EntityRowID {
			return 1
		}
		return 0
	})

	entityRows := make([]uint32, len(sorted))
	uniqueKeys := 1
	entityRows[0] = sorted[0].EntityRowID
	for i := 1; i < len(sorted); i++ {
		entityRows[i] = sorted[i].EntityRowID
		if sorted[i].TenantID != sorted[i-1].TenantID || sorted[i].AccountID != sorted[i-1].AccountID {
			uniqueKeys++
		}
	}

	capPow2 := 1
	for capPow2 < uniqueKeys*2 {
		capPow2 <<= 1
	}
	keys := make([]membershipKey, capPow2)
	spans := make([]membershipSpan, capPow2)
	used := make([]uint32, capPow2)
	mask := uint64(capPow2 - 1)

	insert := func(k membershipKey, sp membershipSpan) {
		slot := hashMembershipKey(k) & mask
		for used[slot] != 0 {
			slot = (slot + 1) & mask
		}
		used[slot] = 1
		keys[slot] = k
		spans[slot] = sp
	}

	start := 0
	for i := 1; i <= len(sorted); i++ {
		if i == len(sorted) || sorted[i].TenantID != sorted[start].TenantID || sorted[i].AccountID != sorted[start].AccountID {
			insert(
				membershipKey{tenantID: sorted[start].TenantID, accountID: sorted[start].AccountID},
				membershipSpan{off: uint32(start), len: uint32(i - start)},
			)
			start = i
		}
	}

	return &MembershipIndex{
		entityRows: entityRows,
		keys:       keys,
		spans:      spans,
		used:       used,
		mask:       mask,
	}
}

func hashMembershipKey(k membershipKey) uint64 {
	h := k.accountID ^ (uint64(k.tenantID) * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// Lookup returns the compact entityRowID slice for (tenant_id, account_id).
// Executes with 0 B/op, 0 allocs/op.
func (idx *MembershipIndex) Lookup(tenantID uint32, accountID uint64) []uint32 {
	if idx == nil || len(idx.used) == 0 {
		return nil
	}
	k := membershipKey{tenantID: tenantID, accountID: accountID}
	slot := hashMembershipKey(k) & idx.mask
	for idx.used[slot] != 0 {
		if idx.keys[slot] == k {
			sp := idx.spans[slot]
			return idx.entityRows[sp.off : sp.off+sp.len]
		}
		slot = (slot + 1) & idx.mask
	}
	return nil
}

// SemiJoinTopKQuery specifies predicates and ranking bounds for a selective
// child semi-join with late materialization and GREATEST(...) DESC NULLS LAST.
type SemiJoinTopKQuery struct {
	TenantID uint32

	HasKind bool
	Kind    uint16

	// Bitmask attrs @> check: row passes iff (AttrBits[r] & RequiredAttrBits) == RequiredAttrBits.
	RequiredAttrBits uint64

	// Optional exact dictionary-coded KV containment check (sorted or unsorted).
	RequiredAttrPairs []AttrPair

	// SQL 3-valued boolean filters using exact IS NOT true semantics (false & NULL match).
	RequireNotDisabled bool
	RequireNotHidden   bool
	RequireNotDeleted  bool

	// Deduplicate eliminates duplicate entityRowIDs in the driving child slice.
	Deduplicate bool

	Limit  int
	Offset int
}

// MaterializedEntity is one final winning parent row materialized after Top-K.
type MaterializedEntity struct {
	RowID       uint32
	EntityID    uint64
	TenantID    uint32
	Kind        uint16
	SortValid   bool
	SortEventAt int64
	Payload     EntityPayload
}

type semiJoinHeapEntry struct {
	rowID     uint32
	sortValid uint8
	_         [3]byte
	sortTS    int64
	entityID  uint64
}

// SemiJoinTopKScratch holds reusable, pointer-free scratch buffers so warm
// LateMatSemiJoinTopK calls run with 0 B/op, 0 allocs/op.
type SemiJoinTopKScratch struct {
	heap      []semiJoinHeapEntry
	dedupKeys []uint32
	dedupGen  []uint32
	gen       uint32
	out       []MaterializedEntity
}

func (sc *SemiJoinTopKScratch) resetDedup(candidates int) uint64 {
	need := 16
	target := candidates * 2
	if target < 16 {
		target = 16
	}
	for need < target {
		need <<= 1
	}
	if cap(sc.dedupKeys) < need {
		sc.dedupKeys = make([]uint32, need)
		sc.dedupGen = make([]uint32, need)
		sc.gen = 1
	} else {
		sc.dedupKeys = sc.dedupKeys[:need]
		sc.dedupGen = sc.dedupGen[:need]
		sc.gen++
		if sc.gen == 0 {
			clear(sc.dedupGen)
			sc.gen = 1
		}
	}
	return uint64(need - 1)
}

func (sc *SemiJoinTopKScratch) dedupInsert(rowID uint32, mask uint64) bool {
	h := uint64(rowID) * 0x9e3779b1
	slot := (h ^ (h >> 16)) & mask
	gen := sc.gen
	for {
		if sc.dedupGen[slot] != gen {
			sc.dedupGen[slot] = gen
			sc.dedupKeys[slot] = rowID
			return true
		}
		if sc.dedupKeys[slot] == rowID {
			return false
		}
		slot = (slot + 1) & mask
	}
}

// entityRanksBetter reports whether candidate a precedes candidate b under
// GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id ASC.
func entityRanksBetter(aValid uint8, aTS int64, aID uint64, bValid uint8, bTS int64, bID uint64) bool {
	if aValid != bValid {
		return aValid > bValid // non-null (1) beats null (0)
	}
	if aValid != 0 && aTS != bTS {
		return aTS > bTS // DESC
	}
	return aID < bID // deterministic ASC tie-breaker
}

// entityHeapLess defines the min-heap ordering where heap[0] is the WORST
// (lowest-ranked) entry among the retained Top-(Limit+Offset) winners.
func entityHeapLess(a, b semiJoinHeapEntry) bool {
	return entityRanksBetter(b.sortValid, b.sortTS, b.entityID, a.sortValid, a.sortTS, a.entityID)
}

func entitySiftUp(h []semiJoinHeapEntry, i int) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !entityHeapLess(item, h[p]) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func entitySiftDown(h []semiJoinHeapEntry, i int) {
	n := len(h)
	item := h[i]
	for {
		c := i*2 + 1
		if c >= n {
			break
		}
		if r := c + 1; r < n && entityHeapLess(h[r], h[c]) {
			c = r
		}
		if !entityHeapLess(h[c], item) {
			break
		}
		h[i] = h[c]
		i = c
	}
	h[i] = item
}

func entityBitIsSet(bm []uint64, row uint32) bool {
	word := int(row >> 6)
	if word >= len(bm) {
		return false
	}
	return (bm[word] & (uint64(1) << (row & 63))) != 0
}

// colIsTrue evaluates SQL 3-valued boolean truthiness for row: true iff the
// value is non-null AND true. Both false and NULL yield false, so !colIsTrue
// matches exact SQL `col IS NOT true`.
func colIsTrue(valid, val []uint64, row uint32) bool {
	if len(val) == 0 {
		return false
	}
	word := int(row >> 6)
	if word >= len(val) {
		return false
	}
	bit := uint64(1) << (row & 63)
	if valid != nil {
		if word >= len(valid) || (valid[word]&bit) == 0 {
			return false // NULL
		}
	}
	return (val[word] & bit) != 0
}

// greatestPair implements exact PostgreSQL GREATEST(a, b) over nullable int64s:
// ignores NULLs and returns NULL only when both operands are NULL.
func greatestPair(aVal []int64, aValid []uint64, bVal []int64, bValid []uint64, row uint32) (uint8, int64) {
	hasA := int(row) < len(aVal) && (aValid == nil || entityBitIsSet(aValid, row))
	hasB := int(row) < len(bVal) && (bValid == nil || entityBitIsSet(bValid, row))
	if hasA && hasB {
		av := aVal[row]
		bv := bVal[row]
		if bv > av {
			return 1, bv
		}
		return 1, av
	}
	if hasA {
		return 1, aVal[row]
	}
	if hasB {
		return 1, bVal[row]
	}
	return 0, 0
}

func attrPairsContain(offs []uint32, data []AttrPair, row uint32, required []AttrPair) bool {
	if int(row)+1 >= len(offs) {
		return false
	}
	lo := int(offs[row])
	hi := int(offs[row+1])
	if lo < 0 || hi < lo || hi > len(data) {
		return false
	}
	rowPairs := data[lo:hi]
	for _, req := range required {
		// Binary search on Key (CSR slice is sorted by Key).
		l, r := 0, len(rowPairs)
		for l < r {
			m := int(uint(l+r) >> 1)
			if rowPairs[m].Key < req.Key {
				l = m + 1
			} else {
				r = m
			}
		}
		found := false
		for i := l; i < len(rowPairs) && rowPairs[i].Key == req.Key; i++ {
			if rowPairs[i].Val == req.Val {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// LateMatSemiJoinTopK executes a selective child-driven semi-join against
// dense noscan parent EntityColumns using exact SQL 3-valued logic and
// GREATEST(last_event_at, created_at) DESC NULLS LAST ordering, materializing
// ONLY the final Limit winning rows after Offset.
//
// With a pre-warmed caller-owned scratch, this runs at 0 B/op, 0 allocs/op.
func LateMatSemiJoinTopK(
	entities *EntityColumns,
	candidateEntityRows []uint32,
	q SemiJoinTopKQuery,
	sc *SemiJoinTopKScratch,
) []MaterializedEntity {
	if entities == nil || entities.RowCount <= 0 || len(candidateEntityRows) == 0 || q.Limit <= 0 {
		return nil
	}
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}
	heapCap := q.Limit + offset
	if heapCap <= 0 {
		return nil
	}
	if sc == nil {
		sc = &SemiJoinTopKScratch{}
	}

	if cap(sc.heap) < heapCap {
		sc.heap = make([]semiJoinHeapEntry, 0, heapCap)
	} else {
		sc.heap = sc.heap[:0]
	}
	heap := sc.heap

	var dedupMask uint64
	if q.Deduplicate {
		dedupMask = sc.resetDedup(len(candidateEntityRows))
	}

	rowCount := uint32(entities.RowCount)
	tenantIDs := entities.TenantID
	entityIDs := entities.EntityID
	kinds := entities.Kind
	attrBits := entities.AttrBits
	reqBits := q.RequiredAttrBits
	reqPairs := q.RequiredAttrPairs
	hasPairs := len(reqPairs) > 0
	hasKind := q.HasKind
	wantKind := q.Kind
	wantTenant := q.TenantID
	checkDisabled := q.RequireNotDisabled
	checkHidden := q.RequireNotHidden
	checkDeleted := q.RequireNotDeleted

	disValid, disTrue := entities.DisabledValid, entities.DisabledTrue
	hidValid, hidTrue := entities.HiddenValid, entities.HiddenTrue
	delValid, delTrue := entities.DeletedValid, entities.DeletedTrue
	lastTS, lastValid := entities.LastEventAt, entities.LastEventAtValid
	creTS, creValid := entities.CreatedAt, entities.CreatedAtValid

	hasTenantCol := len(tenantIDs) >= entities.RowCount
	hasKindCol := len(kinds) >= entities.RowCount
	hasAttrBitsCol := len(attrBits) >= entities.RowCount

	var worstValid uint8
	var worstTS int64
	var worstID uint64
	full := false

	for _, row := range candidateEntityRows {
		if row >= rowCount {
			continue
		}
		if hasTenantCol && tenantIDs[row] != wantTenant {
			continue
		}
		if hasKind && (!hasKindCol || kinds[row] != wantKind) {
			continue
		}
		if checkDisabled && colIsTrue(disValid, disTrue, row) {
			continue
		}
		if checkHidden && colIsTrue(hidValid, hidTrue, row) {
			continue
		}
		if checkDeleted && colIsTrue(delValid, delTrue, row) {
			continue
		}
		if reqBits != 0 && (!hasAttrBitsCol || (attrBits[row]&reqBits) != reqBits) {
			continue
		}

		// Compute GREATEST(last_event_at, created_at) and check the heap threshold
		// BEFORE any expensive KV containment check or duplicate-table probe.
		sv, sts := greatestPair(lastTS, lastValid, creTS, creValid, row)
		eid := entityIDs[row]
		if full && !entityRanksBetter(sv, sts, eid, worstValid, worstTS, worstID) {
			continue
		}
		if hasPairs && !attrPairsContain(entities.AttrKVOffs, entities.AttrKVData, row, reqPairs) {
			continue
		}
		if q.Deduplicate && !sc.dedupInsert(row, dedupMask) {
			continue
		}

		entry := semiJoinHeapEntry{
			rowID:     row,
			sortValid: sv,
			sortTS:    sts,
			entityID:  eid,
		}
		if !full {
			heap = append(heap, entry)
			entitySiftUp(heap, len(heap)-1)
			if len(heap) == heapCap {
				full = true
				worstValid = heap[0].sortValid
				worstTS = heap[0].sortTS
				worstID = heap[0].entityID
			}
		} else {
			heap[0] = entry
			entitySiftDown(heap, 0)
			worstValid = heap[0].sortValid
			worstTS = heap[0].sortTS
			worstID = heap[0].entityID
		}
	}
	sc.heap = heap

	if len(heap) <= offset {
		return sc.out[:0]
	}

	// Extract winners in strictly ascending rank order (best first) via heap pop
	// in-place (0 allocations, O(H log H) where H = Limit+Offset).
	n := len(heap)
	for end := n - 1; end > 0; end-- {
		heap[0], heap[end] = heap[end], heap[0]
		entitySiftDown(heap[:end], 0)
	}
	// After min-heap sort, heap[0] is BEST (highest priority) and heap[n-1] is WORST.
	winEnd := n
	if winEnd > offset+q.Limit {
		winEnd = offset + q.Limit
	}
	winCount := winEnd - offset
	if cap(sc.out) < winCount {
		sc.out = make([]MaterializedEntity, winCount)
	} else {
		sc.out = sc.out[:winCount]
	}

	// Late materialization: touch wide Payload ONLY for the final winning rows.
	hasPayload := len(entities.Payload) >= entities.RowCount
	for i := range winCount {
		e := heap[offset+i]
		m := MaterializedEntity{
			RowID:       e.rowID,
			EntityID:    e.entityID,
			TenantID:    wantTenant,
			SortValid:   e.sortValid != 0,
			SortEventAt: e.sortTS,
		}
		if hasKindCol {
			m.Kind = kinds[e.rowID]
		}
		if hasPayload {
			m.Payload = entities.Payload[e.rowID]
		}
		sc.out[i] = m
	}
	return sc.out
}

// LookupAndLateMatSemiJoinTopK probes MembershipIndex for (tenant_id, account_id)
// and executes LateMatSemiJoinTopK in one zero-alloc call.
func LookupAndLateMatSemiJoinTopK(
	entities *EntityColumns,
	memberships *MembershipIndex,
	accountID uint64,
	q SemiJoinTopKQuery,
	sc *SemiJoinTopKScratch,
) []MaterializedEntity {
	rows := memberships.Lookup(q.TenantID, accountID)
	if len(rows) == 0 {
		return nil
	}
	return LateMatSemiJoinTopK(entities, rows, q, sc)
}

// EntityColumnsBytes reports the compact hot-column footprint (excluding Payload).
func (e *EntityColumns) HotBytes() int {
	total := len(e.EntityID)*8 + len(e.TenantID)*4 + len(e.Kind)*2 + len(e.AttrBits)*8 +
		len(e.AttrKVOffs)*4 + len(e.AttrKVData)*8 +
		(len(e.DisabledValid)+len(e.DisabledTrue)+len(e.HiddenValid)+len(e.HiddenTrue)+
			len(e.DeletedValid)+len(e.DeletedTrue)+len(e.LastEventAtValid)+len(e.CreatedAtValid))*8 +
		(len(e.LastEventAt)+len(e.CreatedAt))*8
	return total
}

// SetBit sets row's bit in a uint64 bitset slice.
func SetBit(bm []uint64, row int) {
	bm[row>>6] |= uint64(1) << (uint(row) & 63)
}

// CountBits returns the number of set bits in bm.
func CountBits(bm []uint64) int {
	n := 0
	for _, w := range bm {
		n += bits.OnesCount64(w)
	}
	return n
}
