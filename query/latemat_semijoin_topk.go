package query

import "slices"

// AttrPair is one dictionary-coded key/value entry for exact attrs @> checks.
type AttrPair struct {
	Key uint32
	Val uint32
}

// EntityPayload holds wide parent columns materialized only for winning rows.
type EntityPayload struct {
	Title    string
	Metadata string
	Region   string
	Score    float64
	Extra0   uint64
	Extra1   uint64
}

// EntityColumns stores parent entities in dense, pointer-free columnar arrays.
type EntityColumns struct {
	RowCount         int
	EntityID         []uint64
	TenantID         []uint32
	Kind             []uint16
	AttrBits         []uint64
	AttrKVOffs       []uint32
	AttrKVData       []AttrPair
	DisabledValid    []uint64
	DisabledTrue     []uint64
	HiddenValid      []uint64
	HiddenTrue       []uint64
	DeletedValid     []uint64
	DeletedTrue      []uint64
	LastEventAt      []int64
	LastEventAtValid []uint64
	CreatedAt        []int64
	CreatedAtValid   []uint64
	Payload          []EntityPayload
}

// MembershipIndex maps (tenant_id, account_id) to compact entityRowID slices
// stored in a single pointer-free CSR array.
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

// MembershipEntry links (tenant_id, account_id) -> entityRowID.
type MembershipEntry struct {
	TenantID    uint32
	AccountID   uint64
	EntityRowID uint32
}

// BuildMembershipIndex packs child membership rows into an immutable CSR index.
func BuildMembershipIndex(entries []MembershipEntry) *MembershipIndex {
	if len(entries) == 0 {
		return &MembershipIndex{}
	}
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
	sz := tkNextPow2(uniqueKeys * 2)
	keys := make([]membershipKey, sz)
	spans := make([]membershipSpan, sz)
	used := make([]uint32, sz)
	mask := uint64(sz - 1)
	start := 0
	for i := 1; i <= len(sorted); i++ {
		if i == len(sorted) || sorted[i].TenantID != sorted[start].TenantID || sorted[i].AccountID != sorted[start].AccountID {
			k := membershipKey{tenantID: sorted[start].TenantID, accountID: sorted[start].AccountID}
			slot := tkHashPair(uint64(k.tenantID), k.accountID) & mask
			for used[slot] != 0 {
				slot = (slot + 1) & mask
			}
			used[slot], keys[slot], spans[slot] = 1, k, membershipSpan{off: uint32(start), len: uint32(i - start)}
			start = i
		}
	}
	return &MembershipIndex{entityRows: entityRows, keys: keys, spans: spans, used: used, mask: mask}
}

// Lookup returns the compact entityRowID slice for (tenant_id, account_id).
func (idx *MembershipIndex) Lookup(tenantID uint32, accountID uint64) []uint32 {
	if idx == nil || len(idx.used) == 0 {
		return nil
	}
	k := membershipKey{tenantID: tenantID, accountID: accountID}
	for slot := tkHashPair(uint64(tenantID), accountID) & idx.mask; idx.used[slot] != 0; slot = (slot + 1) & idx.mask {
		if idx.keys[slot] == k {
			sp := idx.spans[slot]
			return idx.entityRows[sp.off : sp.off+sp.len]
		}
	}
	return nil
}

// SemiJoinTopKQuery specifies predicates and ranking bounds for semi-join Top-K.
type SemiJoinTopKQuery struct {
	TenantID           uint32
	HasKind            bool
	Kind               uint16
	RequiredAttrBits   uint64
	RequiredAttrPairs  []AttrPair
	RequireNotDisabled bool
	RequireNotHidden   bool
	RequireNotDeleted  bool
	Deduplicate        bool
	Limit              int
	Offset             int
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

// SemiJoinTopKScratch holds reusable scratch buffers for 0-alloc warm calls.
type SemiJoinTopKScratch struct {
	heap      []semiJoinHeapEntry
	dedupKeys []uint32
	dedupGen  []uint32
	gen       uint32
	out       []MaterializedEntity
}

func (sc *SemiJoinTopKScratch) resetDedup(candidates int) uint64 {
	need := tkNextPow2(max(candidates*2, 16))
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
	gen := sc.gen
	for slot := (h ^ (h >> 16)) & mask; ; slot = (slot + 1) & mask {
		if sc.dedupGen[slot] != gen {
			sc.dedupGen[slot], sc.dedupKeys[slot] = gen, rowID
			return true
		}
		if sc.dedupKeys[slot] == rowID {
			return false
		}
	}
}

func entityBitIsSet(bm []uint64, row uint32) bool { return tkBitIsSet(bm, row) }

func semiJoinEntryBetter(a, b semiJoinHeapEntry) bool {
	return DefaultRecencyOrder().Outranks(a.sortTS, a.sortValid != 0, a.entityID, b.sortTS, b.sortValid != 0, b.entityID)
}

func colIsTrue(valid, val []uint64, row uint32) bool {
	if len(val) == 0 || (valid != nil && !tkBitIsSet(valid, row)) {
		return false
	}
	return tkBitIsSet(val, row)
}

func greatestPair(aVal []int64, aValid []uint64, bVal []int64, bValid []uint64, row uint32) (uint8, int64) {
	hasA := int(row) < len(aVal) && (aValid == nil || tkBitIsSet(aValid, row))
	hasB := int(row) < len(bVal) && (bValid == nil || tkBitIsSet(bValid, row))
	var av, bv int64
	if hasA {
		av = aVal[row]
	}
	if hasB {
		bv = bVal[row]
	}
	k, ok := GreatestTS(av, hasA, bv, hasB)
	if !ok {
		return 0, 0
	}
	return 1, k
}

func attrPairsContain(offs []uint32, data []AttrPair, row uint32, required []AttrPair) bool {
	if int(row)+1 >= len(offs) {
		return false
	}
	lo, hi := int(offs[row]), int(offs[row+1])
	if lo < 0 || hi < lo || hi > len(data) {
		return false
	}
	pairs := data[lo:hi]
	for _, req := range required {
		l, r := 0, len(pairs)
		for l < r {
			m := int(uint(l+r) >> 1)
			if pairs[m].Key < req.Key {
				l = m + 1
			} else {
				r = m
			}
		}
		found := false
		for i := l; i < len(pairs) && pairs[i].Key == req.Key; i++ {
			if pairs[i].Val == req.Val {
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

// LateMatSemiJoinTopK executes a selective child-driven semi-join with exact
// SQL 3VL semantics and GREATEST DESC NULLS LAST ordering.
func (entities *EntityColumns) LateMatSemiJoinTopK(candidateEntityRows []uint32, q SemiJoinTopKQuery, sc *SemiJoinTopKScratch) []MaterializedEntity {
	if entities == nil || entities.RowCount <= 0 || len(candidateEntityRows) == 0 || q.Limit <= 0 {
		return nil
	}
	offset := max(q.Offset, 0)
	heapCap := q.Limit + offset
	if heapCap <= 0 {
		return nil
	}
	if sc == nil {
		sc = &SemiJoinTopKScratch{}
	}
	if cap(sc.heap) < heapCap {
		sc.heap = make([]semiJoinHeapEntry, 0, heapCap)
	}
	heap := sc.heap[:0]

	var dedupMask uint64
	if q.Deduplicate {
		dedupMask = sc.resetDedup(len(candidateEntityRows))
	}
	rowCount := uint32(entities.RowCount)
	hasTenant := len(entities.TenantID) >= entities.RowCount
	hasKind := len(entities.Kind) >= entities.RowCount
	hasBits := len(entities.AttrBits) >= entities.RowCount
	hasPairs := len(q.RequiredAttrPairs) > 0
	order := DefaultRecencyOrder()
	var worst semiJoinHeapEntry
	full := false

	for _, row := range candidateEntityRows {
		if row >= rowCount ||
			(hasTenant && entities.TenantID[row] != q.TenantID) ||
			(q.HasKind && (!hasKind || entities.Kind[row] != q.Kind)) ||
			(q.RequireNotDisabled && colIsTrue(entities.DisabledValid, entities.DisabledTrue, row)) ||
			(q.RequireNotHidden && colIsTrue(entities.HiddenValid, entities.HiddenTrue, row)) ||
			(q.RequireNotDeleted && colIsTrue(entities.DeletedValid, entities.DeletedTrue, row)) ||
			(q.RequiredAttrBits != 0 && (!hasBits || (entities.AttrBits[row]&q.RequiredAttrBits) != q.RequiredAttrBits)) {
			continue
		}
		sv, sts := greatestPair(entities.LastEventAt, entities.LastEventAtValid, entities.CreatedAt, entities.CreatedAtValid, row)
		eid := entities.EntityID[row]
		if full && !order.Outranks(sts, sv != 0, eid, worst.sortTS, worst.sortValid != 0, worst.entityID) {
			continue
		}
		if (hasPairs && !attrPairsContain(entities.AttrKVOffs, entities.AttrKVData, row, q.RequiredAttrPairs)) ||
			(q.Deduplicate && !sc.dedupInsert(row, dedupMask)) {
			continue
		}
		entry := semiJoinHeapEntry{rowID: row, sortValid: sv, sortTS: sts, entityID: eid}
		if !full {
			heap = append(heap, entry)
			TopKSiftUp(heap, len(heap)-1, semiJoinEntryBetter)
			if len(heap) == heapCap {
				full, worst = true, heap[0]
			}
		} else {
			heap[0] = entry
			TopKSiftDown(heap, 0, semiJoinEntryBetter)
			worst = heap[0]
		}
	}
	sc.heap = heap
	if len(heap) <= offset {
		return sc.out[:0]
	}
	tkHeapSort(heap, semiJoinEntryBetter)
	winCount := min(len(heap), offset+q.Limit) - offset
	if cap(sc.out) < winCount {
		sc.out = make([]MaterializedEntity, winCount)
	} else {
		sc.out = sc.out[:winCount]
	}
	hasPayload := len(entities.Payload) >= entities.RowCount
	for i := range winCount {
		e := heap[offset+i]
		m := MaterializedEntity{RowID: e.rowID, EntityID: e.entityID, TenantID: q.TenantID, SortValid: e.sortValid != 0, SortEventAt: e.sortTS}
		if hasKind {
			m.Kind = entities.Kind[e.rowID]
		}
		if hasPayload {
			m.Payload = entities.Payload[e.rowID]
		}
		sc.out[i] = m
	}
	return sc.out
}

// LookupAndLateMatSemiJoinTopK probes MembershipIndex and runs LateMatSemiJoinTopK.
func (entities *EntityColumns) LookupAndLateMatSemiJoinTopK(memberships *MembershipIndex, accountID uint64, q SemiJoinTopKQuery, sc *SemiJoinTopKScratch) []MaterializedEntity {
	if rows := memberships.Lookup(q.TenantID, accountID); len(rows) > 0 {
		return entities.LateMatSemiJoinTopK(rows, q, sc)
	}
	return nil
}
