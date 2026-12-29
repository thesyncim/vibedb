package query

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// AntiJoinOp selects the SQL exclusion semantics executed by EvalAntiJoinInto.
type AntiJoinOp uint8

const (
	AntiJoinNotExists AntiJoinOp = iota + 1
	AntiJoinNotIn
	AntiJoinLeftIsNull
)

var (
	ErrAntiJoinInvalidInput    = errors.New("query: invalid anti-join input")
	ErrOrUnionTopKInvalidInput = errors.New("query: invalid or-union top-k input")
)

const (
	antiJoinDenseSpanMax = 1 << 18 // 262,144 keys -> 32 KiB L1 bitmap
	antiJoinBatchSize    = 8
)

// AntiJoinRelation stores columnar int64 keys for anti-join build/probe.
type AntiJoinRelation struct {
	Keys, TenantIDs    []int64
	Valid, TenantValid []bool
}

type AntiJoinStats struct {
	InputRows, BuildRows, OutputRows uint64
	UsedBitmap, ShortCircuit         bool
}

type ajPairKey struct{ tid, key int64 }

// AntiJoinScratch owns reusable flat, pointer-free slabs for 0 B/op warm calls.
type AntiJoinScratch struct {
	epoch       uint32
	bits        []uint64
	bloom       storeio.SplitBlockBloom64
	keySlots    []tkEpochSlot[int64]
	slots       []tkEpochSlot[ajPairKey]
	nullTid     []tkEpochSlot[int64]
	nullMask    uint64
	nonEmptyTid []tkEpochSlot[int64]
	nonEMask    uint64
}

func (r *AntiJoinRelation) validate() error {
	n := len(r.Keys)
	if (len(r.Valid) != 0 && len(r.Valid) != n) ||
		(len(r.TenantIDs) != 0 && len(r.TenantIDs) != n) ||
		(len(r.TenantValid) != 0 && len(r.TenantValid) != len(r.TenantIDs)) {
		return ErrAntiJoinInvalidInput
	}
	return nil
}

func (sc *AntiJoinScratch) nextEpoch() uint32 {
	if sc.epoch++; sc.epoch == 0 {
		sc.epoch = 1
		clear(sc.keySlots)
		clear(sc.slots)
		clear(sc.nullTid)
		clear(sc.nonEmptyTid)
	}
	return sc.epoch
}

func insertSlot[K comparable](slots []tkEpochSlot[K], mask uint64, epoch uint32, h uint64, k K) {
	for idx := h & mask; ; idx = (idx + 1) & mask {
		s := &slots[idx]
		if s.epoch != epoch {
			s.epoch, s.key = epoch, k
			return
		}
		if s.key == k {
			return
		}
	}
}

func hasSlot[K comparable](slots []tkEpochSlot[K], mask uint64, epoch uint32, h uint64, k K) bool {
	for idx := h & mask; ; idx = (idx + 1) & mask {
		s := &slots[idx]
		if s.epoch != epoch {
			return false
		}
		if s.key == k {
			return true
		}
	}
}

// EvalAntiJoinInto evaluates NOT EXISTS, strict SQL 3VL NOT IN, or LEFT JOIN IS NULL.
func EvalAntiJoinInto(dst []uint32, op AntiJoinOp, lhs, rhs AntiJoinRelation, sc *AntiJoinScratch) ([]uint32, AntiJoinStats, error) {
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
	lhsN, rhsN := len(lhs.Keys), len(rhs.Keys)
	stats := AntiJoinStats{InputRows: uint64(lhsN), BuildRows: uint64(rhsN)}
	dst = dst[:0]
	if lhsN == 0 {
		stats.ShortCircuit = true
		return dst, stats, nil
	}
	if rhsN == 0 {
		for i := range lhsN {
			dst = append(dst, uint32(i))
		}
		stats.OutputRows, stats.ShortCircuit = uint64(lhsN), true
		return dst, stats, nil
	}
	if sc == nil {
		sc = &AntiJoinScratch{}
	}
	if scoped {
		return evalAntiJoinTenantScoped(dst, op, lhs, rhs, sc, stats), stats, nil
	}
	return evalAntiJoinUnscoped(dst, op, lhs, rhs, sc, stats), stats, nil
}

func evalAntiJoinUnscoped(dst []uint32, op AntiJoinOp, lhs, rhs AntiJoinRelation, sc *AntiJoinScratch, stats AntiJoinStats) []uint32 {
	lhsN, rhsN, rhsAllValid := len(lhs.Keys), len(rhs.Keys), len(rhs.Valid) == 0
	var minK, maxK int64
	hasAny, checkDense, needNull := false, true, op == AntiJoinNotIn && !rhsAllValid
	for i := range rhsN {
		if !rhsAllValid && !rhs.Valid[i] {
			if needNull {
				stats.ShortCircuit = true
				return dst
			}
			continue
		}
		if !checkDense {
			continue
		}
		k := rhs.Keys[i]
		if !hasAny {
			minK, maxK, hasAny = k, k, true
		} else if k < minK {
			minK = k
		} else if k > maxK {
			maxK = k
		}
		if uint64(maxK)-uint64(minK) >= antiJoinDenseSpanMax {
			checkDense = false
			if !needNull {
				break
			}
		}
	}
	if !hasAny {
		for i := range lhsN {
			dst = append(dst, uint32(i))
		}
		stats.OutputRows, stats.ShortCircuit = uint64(lhsN), true
		return dst
	}
	if spanU := uint64(maxK) - uint64(minK); checkDense && spanU < antiJoinDenseSpanMax {
		return evalAntiJoinDenseBitmap(dst, op, lhs, rhs, uint64(minK), spanU, sc, stats)
	}
	return evalAntiJoinHash(dst, op, lhs, rhs, sc, stats)
}

func evalAntiJoinDenseBitmap(dst []uint32, op AntiJoinOp, lhs, rhs AntiJoinRelation, minU, spanU uint64, sc *AntiJoinScratch, stats AntiJoinStats) []uint32 {
	lhsN, rhsAllValid, lhsAllValid := len(lhs.Keys), len(rhs.Valid) == 0, len(lhs.Valid) == 0
	stats.UsedBitmap = true
	words := int((spanU + 64) >> 6)
	if cap(sc.bits) < words {
		sc.bits = make([]uint64, words)
	}
	bm := sc.bits[:words]
	clear(bm)
	bmLen := uint64(len(bm))
	for i, k := range rhs.Keys {
		if rhsAllValid || rhs.Valid[i] {
			off := uint64(k) - minU
			bm[off>>6] |= uint64(1) << (off & 63)
		}
	}
	keys, excludeNull := lhs.Keys, op == AntiJoinNotIn
	if lhsAllValid && cap(dst) >= lhsN {
		out, w, i := dst[:lhsN], 0, 0
		for ; i+antiJoinBatchSize <= lhsN; i += antiJoinBatchSize {
			chunk := keys[i : i+antiJoinBatchSize]
			for j := range antiJoinBatchSize {
				off := uint64(chunk[j]) - minU
				var bit uint64
				if wi := off >> 6; wi < bmLen {
					bit = (bm[wi] >> (off & 63)) & 1
				}
				out[w] = uint32(i + j)
				w += int(bit ^ 1)
			}
		}
		for ; i < lhsN; i++ {
			off := uint64(keys[i]) - minU
			var bit uint64
			if wi := off >> 6; wi < bmLen {
				bit = (bm[wi] >> (off & 63)) & 1
			}
			out[w] = uint32(i)
			w += int(bit ^ 1)
		}
		dst = out[:w]
	} else {
		for i, k := range keys {
			if !lhsAllValid && !lhs.Valid[i] {
				if !excludeNull {
					dst = append(dst, uint32(i))
				}
				continue
			}
			if off := uint64(k) - minU; (off>>6) >= bmLen || (bm[off>>6]>>(off&63))&1 == 0 {
				dst = append(dst, uint32(i))
			}
		}
	}
	stats.OutputRows = uint64(len(dst))
	return dst
}

func evalAntiJoinHash(dst []uint32, op AntiJoinOp, lhs, rhs AntiJoinRelation, sc *AntiJoinScratch, stats AntiJoinStats) []uint32 {
	lhsN, rhsN := len(lhs.Keys), len(rhs.Keys)
	rhsAllValid, lhsAllValid := len(rhs.Valid) == 0, len(lhs.Valid) == 0
	epoch := sc.nextEpoch()
	var mask uint64
	sc.keySlots, mask = tkEnsureEpochSlots(sc.keySlots, rhsN)
	useBloom := rhsN >= 64
	if useBloom {
		sc.bloom.Reset(rhsN)
	} else {
		sc.bloom.Disable()
	}
	for i, k := range rhs.Keys {
		if rhsAllValid || rhs.Valid[i] {
			h := tkHash64(uint64(k))
			if useBloom {
				sc.bloom.InsertHash(h)
			}
			insertSlot(sc.keySlots, mask, epoch, h, k)
		}
	}
	keys, bloom, excludeNull := lhs.Keys, &sc.bloom, op == AntiJoinNotIn
	if lhsAllValid && useBloom {
		var hBuf [64]uint64
		hasCap := cap(dst) >= lhsN
		var out []uint32
		w := 0
		if hasCap {
			out = dst[:lhsN]
		}
		for base := 0; base < lhsN; base += 64 {
			n := min(64, lhsN-base)
			chunk := keys[base : base+n]
			for j, k := range chunk {
				hBuf[j] = tkHash64(uint64(k))
			}
			hitMask := bloom.MayContainHashesMask(hBuf[:n])
			if hasCap {
				if hitMask == 0 {
					for j := range n {
						out[w+j] = uint32(base + j)
					}
					w += n
					continue
				}
				for j, k := range chunk {
					out[w] = uint32(base + j)
					if (hitMask>>uint(j))&1 == 0 || !hasSlot(sc.keySlots, mask, epoch, hBuf[j], k) {
						w++
					}
				}
			} else {
				for j, k := range chunk {
					if (hitMask>>uint(j))&1 == 0 || !hasSlot(sc.keySlots, mask, epoch, hBuf[j], k) {
						dst = append(dst, uint32(base+j))
					}
				}
			}
		}
		if hasCap {
			dst = out[:w]
		}
	} else {
		for i, k := range keys {
			if !lhsAllValid && !lhs.Valid[i] {
				if !excludeNull {
					dst = append(dst, uint32(i))
				}
				continue
			}
			h := tkHash64(uint64(k))
			if (useBloom && !bloom.MayContainHash(h)) || !hasSlot(sc.keySlots, mask, epoch, h, k) {
				dst = append(dst, uint32(i))
			}
		}
	}
	stats.OutputRows = uint64(len(dst))
	return dst
}

func evalAntiJoinTenantScoped(dst []uint32, op AntiJoinOp, lhs, rhs AntiJoinRelation, sc *AntiJoinScratch, stats AntiJoinStats) []uint32 {
	rhsAllV, rhsAllTV := len(rhs.Valid) == 0, len(rhs.TenantValid) == 0
	lhsAllV, lhsAllTV := len(lhs.Valid) == 0, len(lhs.TenantValid) == 0
	epoch := sc.nextEpoch()
	var mask uint64
	sc.slots, mask = tkEnsureEpochSlots(sc.slots, len(rhs.Keys))
	trackNonEmpty := op == AntiJoinNotIn && !lhsAllV
	if op == AntiJoinNotIn {
		sc.nullTid, sc.nullMask = tkEnsureEpochSlots(sc.nullTid, len(rhs.Keys))
		if trackNonEmpty {
			sc.nonEmptyTid, sc.nonEMask = tkEnsureEpochSlots(sc.nonEmptyTid, len(rhs.Keys))
		}
	}
	hasNullTid, hasAnyKey := false, false
	for i, k := range rhs.Keys {
		if !rhsAllTV && !rhs.TenantValid[i] {
			continue
		}
		tid := rhs.TenantIDs[i]
		if !rhsAllV && !rhs.Valid[i] {
			if op == AntiJoinNotIn {
				insertSlot(sc.nullTid, sc.nullMask, epoch, tkHash64(uint64(tid)), tid)
				hasNullTid = true
			}
			continue
		}
		insertSlot(sc.slots, mask, epoch, tkHashPair(uint64(tid), uint64(k)), ajPairKey{tid, k})
		if trackNonEmpty {
			insertSlot(sc.nonEmptyTid, sc.nonEMask, epoch, tkHash64(uint64(tid)), tid)
		}
		hasAnyKey = true
	}
	for i, k := range lhs.Keys {
		if !lhsAllTV && !lhs.TenantValid[i] {
			dst = append(dst, uint32(i))
			continue
		}
		tid := lhs.TenantIDs[i]
		if op == AntiJoinNotIn {
			if hasNullTid && hasSlot(sc.nullTid, sc.nullMask, epoch, tkHash64(uint64(tid)), tid) {
				continue
			}
			if !lhsAllV && !lhs.Valid[i] {
				if !hasAnyKey || !hasSlot(sc.nonEmptyTid, sc.nonEMask, epoch, tkHash64(uint64(tid)), tid) {
					dst = append(dst, uint32(i))
				}
				continue
			}
		} else if !lhsAllV && !lhs.Valid[i] {
			dst = append(dst, uint32(i))
			continue
		}
		if !hasAnyKey || !hasSlot(sc.slots, mask, epoch, tkHashPair(uint64(tid), uint64(k)), ajPairKey{tid, k}) {
			dst = append(dst, uint32(i))
		}
	}
	stats.OutputRows = uint64(len(dst))
	return dst
}

// --- Disjunctive Membership-OR-Public UNION Top-K Engine ---------------------

type EntitiesColumnar struct {
	TenantID, EntityID, LastEventAt, CreatedAt []int64
	PublicFlag, LastEventValid, CreatedValid   []bool
	PublicOrder                                []uint32
}

type MembershipsColumnar struct {
	TenantID, AccountID, EntityID []int64
}

type OrUnionTopKRequest struct {
	TenantID, AccountID int64
	Limit               int
}

type OrUnionTopKRow struct {
	RowIdx              uint32
	EntityID, SortTS    int64
	SortNull, ViaMember bool
	ViaPublic           bool
}

type OrUnionTopKStats struct {
	MembersScanned, PublicScanned, EntitiesScored, DedupSkipped, CutoffSkips, EarlyExits uint64
	UsedDualBranch                                                                       bool
}

type entityPKSlot struct {
	occupied      bool
	tid, entityID int64
	rowIdx        uint32
}

type memberAcctSlot struct {
	occupied            bool
	tenantID, accountID int64
	start, length       uint32
}

// OrUnionTopKScratch owns reusable flat, pointer-free slabs for 0 B/op warm calls.
type OrUnionTopKScratch struct {
	epoch        uint32
	seenEpoch    []uint32
	memberSlots  []tkEpochSlot[int64]
	memberBuf    []int64
	memberBloom  storeio.SplitBlockBloom64
	heap         []OrUnionTopKRow
	pkSlots      []entityPKSlot
	pkMask       uint64
	pkBuiltFor   int
	acctSlots    []memberAcctSlot
	acctMask     uint64
	acctBuiltFor int
	acctEntities []int64
}

func (e *EntitiesColumnar) validate() error {
	n := len(e.EntityID)
	if len(e.TenantID) != n || len(e.PublicFlag) != n || len(e.LastEventAt) != n || len(e.CreatedAt) != n ||
		(len(e.LastEventValid) != 0 && len(e.LastEventValid) != n) ||
		(len(e.CreatedValid) != 0 && len(e.CreatedValid) != n) {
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
	if len(m.TenantID) != len(m.EntityID) || len(m.AccountID) != len(m.EntityID) {
		return ErrOrUnionTopKInvalidInput
	}
	return nil
}

func (e *EntitiesColumnar) greatestTS(r int) (int64, bool) {
	leV, crV := len(e.LastEventValid) == 0 || e.LastEventValid[r], len(e.CreatedValid) == 0 || e.CreatedValid[r]
	var a, b int64
	if leV {
		a = e.LastEventAt[r]
	}
	if crV {
		b = e.CreatedAt[r]
	}
	k, ok := GreatestTS(a, leV, b, crV)
	return k, !ok
}

var orUnionOrder = OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: false}

func orUnionBetter(aTS int64, aNull bool, aID int64, bTS int64, bNull bool, bID int64) bool {
	return orUnionOrder.Outranks(aTS, !aNull, uint64(aID), bTS, !bNull, uint64(bID))
}

func orUnionRowBetter(a, b OrUnionTopKRow) bool {
	return orUnionOrder.Outranks(a.SortTS, !a.SortNull, uint64(a.EntityID), b.SortTS, !b.SortNull, uint64(b.EntityID))
}

// BuildEntityIndex builds the O(1) (tenant_id, entity_id) -> rowIdx lookup table.
func (sc *OrUnionTopKScratch) BuildEntityIndex(e EntitiesColumnar) error {
	if err := e.validate(); err != nil {
		return err
	}
	n := len(e.EntityID)
	size := tkNextPow2(n * 2)
	if len(sc.pkSlots) < size {
		sc.pkSlots = make([]entityPKSlot, size)
	} else {
		clear(sc.pkSlots[:size])
	}
	mask := uint64(size - 1)
	for r := range n {
		tid, eid := e.TenantID[r], e.EntityID[r]
		for idx := tkHashPair(uint64(tid), uint64(eid)) & mask; ; idx = (idx + 1) & mask {
			s := &sc.pkSlots[idx]
			if !s.occupied {
				*s = entityPKSlot{occupied: true, tid: tid, entityID: eid, rowIdx: uint32(r)}
				break
			}
			if s.tid == tid && s.entityID == eid {
				break
			}
		}
	}
	sc.pkMask, sc.pkBuiltFor = mask, n
	return nil
}

// BuildMemberIndex builds a flat CSR index keyed by (tenant_id, account_id).
func (sc *OrUnionTopKScratch) BuildMemberIndex(m MembershipsColumnar) error {
	if err := m.validate(); err != nil {
		return err
	}
	n := len(m.EntityID)
	size := tkNextPow2(max(n, 8) * 2)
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
	sc.acctMask, sc.acctBuiltFor = mask, n
	if n == 0 {
		return nil
	}
	for i := range n {
		tid, aid := m.TenantID[i], m.AccountID[i]
		for idx := tkHashPair(uint64(tid), uint64(aid)) & mask; ; idx = (idx + 1) & mask {
			s := &sc.acctSlots[idx]
			if !s.occupied {
				*s = memberAcctSlot{occupied: true, tenantID: tid, accountID: aid, length: 1}
				break
			}
			if s.tenantID == tid && s.accountID == aid {
				s.length++
				break
			}
		}
	}
	cursor := uint32(0)
	for i := range size {
		if s := &sc.acctSlots[i]; s.occupied {
			s.start, cursor, s.length = cursor, cursor+s.length, 0
		}
	}
	for i := range n {
		tid, aid := m.TenantID[i], m.AccountID[i]
		for idx := tkHashPair(uint64(tid), uint64(aid)) & mask; ; idx = (idx + 1) & mask {
			if s := &sc.acctSlots[idx]; s.tenantID == tid && s.accountID == aid {
				sc.acctEntities[s.start+s.length] = m.EntityID[i]
				s.length++
				break
			}
		}
	}
	return nil
}

func (sc *OrUnionTopKScratch) lookupMemberEntities(tid, aid int64) []int64 {
	if sc.acctMask == 0 || sc.acctBuiltFor == 0 {
		return nil
	}
	for idx := tkHashPair(uint64(tid), uint64(aid)) & sc.acctMask; ; idx = (idx + 1) & sc.acctMask {
		s := &sc.acctSlots[idx]
		if !s.occupied {
			return nil
		}
		if s.tenantID == tid && s.accountID == aid {
			return sc.acctEntities[s.start : s.start+s.length]
		}
	}
}

func (sc *OrUnionTopKScratch) lookupEntity(tid, eid int64) (uint32, bool) {
	if sc.pkMask == 0 || sc.pkBuiltFor == 0 {
		return 0, false
	}
	for idx := tkHashPair(uint64(tid), uint64(eid)) & sc.pkMask; ; idx = (idx + 1) & sc.pkMask {
		s := &sc.pkSlots[idx]
		if !s.occupied {
			return 0, false
		}
		if s.tid == tid && s.entityID == eid {
			return s.rowIdx, true
		}
	}
}

// EvalOrUnionTopKInto computes membership-OR-public UNION Top-K with dynamic cutoff.
func EvalOrUnionTopKInto(
	dst []OrUnionTopKRow, entities EntitiesColumnar, memberships MembershipsColumnar,
	req OrUnionTopKRequest, sc *OrUnionTopKScratch,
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
	if cap(sc.seenEpoch) < len(entities.EntityID) {
		sc.seenEpoch = make([]uint32, len(entities.EntityID))
	}
	sc.seenEpoch = sc.seenEpoch[:len(entities.EntityID)]
	if sc.epoch++; sc.epoch == 0 {
		sc.epoch = 1
		clear(sc.seenEpoch)
		clear(sc.memberSlots)
	}
	epoch := sc.epoch
	var stats OrUnionTopKStats

	if sc.pkBuiltFor == len(entities.EntityID) && sc.pkMask != 0 && len(entities.PublicOrder) > 0 {
		stats.UsedDualBranch = true
		admit := func(eid int64) {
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
			heap, pushed = TopKPush(heap, req.Limit, OrUnionTopKRow{
				RowIdx: rowIdx, EntityID: entities.EntityID[r], SortTS: ts, SortNull: isNull,
				ViaMember: true, ViaPublic: entities.PublicFlag[r],
			}, orUnionRowBetter)
			if !pushed {
				stats.CutoffSkips++
			}
		}
		if sc.acctBuiltFor == len(memberships.EntityID) && sc.acctMask != 0 {
			for _, eid := range sc.lookupMemberEntities(req.TenantID, req.AccountID) {
				admit(eid)
			}
		} else {
			for i := range memberships.EntityID {
				if memberships.TenantID[i] == req.TenantID && memberships.AccountID[i] == req.AccountID {
					admit(memberships.EntityID[i])
				}
			}
		}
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
			heap, pushed = TopKPush(heap, req.Limit, OrUnionTopKRow{
				RowIdx: rowIdx, EntityID: entities.EntityID[r], SortTS: ts, SortNull: isNull, ViaPublic: true,
			}, orUnionRowBetter)
			if !pushed {
				stats.CutoffSkips++
			}
		}
		sc.heap = heap
		return TopKDrainInto(dst, heap, orUnionRowBetter), stats, nil
	}

	var mids []int64
	if sc.acctBuiltFor == len(memberships.EntityID) && sc.acctMask != 0 {
		mids = sc.lookupMemberEntities(req.TenantID, req.AccountID)
	} else {
		sc.memberBuf = sc.memberBuf[:0]
		for i, eid := range memberships.EntityID {
			if memberships.AccountID[i] == req.AccountID && memberships.TenantID[i] == req.TenantID {
				sc.memberBuf = append(sc.memberBuf, eid)
			}
		}
		mids = sc.memberBuf
	}
	var memberMask uint64
	hasMembers, useBloom := len(mids) > 0, len(mids) >= 32
	if hasMembers {
		stats.MembersScanned = uint64(len(mids))
		sc.memberSlots, memberMask = tkEnsureEpochSlots(sc.memberSlots, len(mids))
		if useBloom {
			sc.memberBloom.Reset(len(mids))
		} else {
			sc.memberBloom.Disable()
		}
		for _, eid := range mids {
			h := tkHash64(uint64(eid))
			if useBloom {
				sc.memberBloom.InsertHash(h)
			}
			insertSlot(sc.memberSlots, memberMask, epoch, h, eid)
		}
	}
	for r, eid := range entities.EntityID {
		if entities.TenantID[r] != req.TenantID {
			continue
		}
		ts, isNull := entities.greatestTS(r)
		if len(heap) == req.Limit && !orUnionBetter(ts, isNull, eid, heap[0].SortTS, heap[0].SortNull, heap[0].EntityID) {
			stats.CutoffSkips++
			continue
		}
		isPub, isMem := entities.PublicFlag[r], false
		if hasMembers {
			h := tkHash64(uint64(eid))
			isMem = (!useBloom || sc.memberBloom.MayContainHash(h)) && hasSlot(sc.memberSlots, memberMask, epoch, h, eid)
		}
		if !isPub && !isMem {
			continue
		}
		stats.EntitiesScored++
		if isPub {
			stats.PublicScanned++
		}
		heap, _ = TopKPush(heap, req.Limit, OrUnionTopKRow{
			RowIdx: uint32(r), EntityID: eid, SortTS: ts, SortNull: isNull, ViaMember: isMem, ViaPublic: isPub,
		}, orUnionRowBetter)
	}
	sc.heap = heap
	return TopKDrainInto(dst, heap, orUnionRowBetter), stats, nil
}
