package query

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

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

// greatestTS computes SQL GREATEST(last_event_at, created_at):
// NULL inputs are ignored unless both are NULL.
func (e *EntitiesColumnar) greatestTS(r int) (ts int64, isNull bool) {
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
			ts, isNull := entities.greatestTS(r)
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
			ts, isNull := entities.greatestTS(r)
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
		ts, isNull := entities.greatestTS(r)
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
