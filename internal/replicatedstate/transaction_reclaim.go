package replicatedstate

import (
	"bytes"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

const (
	// DefaultTransactionRetentionWindow is the number of applied Raft entries
	// after a terminal TransactionControl record's LastAppliedIndex during which
	// the record is retained for exact replay/idempotency before window-based
	// reclamation.
	DefaultTransactionRetentionWindow uint64 = 65536

	// maxRetiredTransactionReclaimPerApply bounds the number of retired
	// TransactionControl records deleted in one Raft entry so GC work per apply
	// stays strictly O(1).
	maxRetiredTransactionReclaimPerApply = 8
)

type retiredTransactionEntry struct {
	lastApplied   uint64
	key           [transactionControlStorageKeyBytes]byte
	residentBytes uint64
}

func retiredTransactionLess(left, right retiredTransactionEntry) bool {
	if left.lastApplied != right.lastApplied {
		return left.lastApplied < right.lastApplied
	}
	return bytes.Compare(left.key[:], right.key[:]) < 0
}

// retiredExclusionSet tracks retired transaction control keys already claimed
// within a single normal batch apply without allocating a Go map.
type retiredExclusionSet struct {
	keys [][transactionControlStorageKeyBytes]byte
}

func (s *retiredExclusionSet) len() int {
	if s == nil {
		return 0
	}
	return len(s.keys)
}

func (s *retiredExclusionSet) has(key [transactionControlStorageKeyBytes]byte) bool {
	if s == nil {
		return false
	}
	for i := range s.keys {
		if s.keys[i] == key {
			return true
		}
	}
	return false
}

func (s *retiredExclusionSet) add(key [transactionControlStorageKeyBytes]byte) {
	if s == nil || s.has(key) {
		return
	}
	s.keys = append(s.keys, key)
}

func (s *retiredExclusionSet) reset(maxCap int) {
	if cap(s.keys) > maxCap {
		s.keys = nil
		return
	}
	s.keys = s.keys[:0]
}

// retiredKeyIndex is a compact pointer-free open-addressed uint32 index into
// retiredTransactionHeap.entries (0 = empty, pos+1 = live heap position).
// Storing only 4-byte indices avoids duplicating 18-byte keys in the hash table.
type retiredKeyIndex struct {
	slots []uint32
}

func (idx *retiredKeyIndex) grow(entries []retiredTransactionEntry, newCap int) {
	slots := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range entries {
		pos := rsTxControlKeyHash(entries[i].key) & mask
		for slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = uint32(i + 1)
	}
	idx.slots = slots
}

func (idx *retiredKeyIndex) findSlot(entries []retiredTransactionEntry, key [transactionControlStorageKeyBytes]byte) (uint64, int, bool) {
	if idx == nil || len(idx.slots) == 0 {
		return 0, -1, false
	}
	mask := uint64(len(idx.slots) - 1)
	pos := rsTxControlKeyHash(key) & mask
	for {
		slot := idx.slots[pos]
		if slot == 0 {
			return pos, -1, false
		}
		at := int(slot - 1)
		if entries[at].key == key {
			return pos, at, true
		}
		pos = (pos + 1) & mask
	}
}

func (idx *retiredKeyIndex) insert(entries []retiredTransactionEntry, key [transactionControlStorageKeyBytes]byte, at int) {
	if len(idx.slots) == 0 {
		idx.grow(entries, 32)
		return
	}
	if len(entries)*4 > len(idx.slots)*3 {
		idx.grow(entries, len(idx.slots)*2)
		return
	}
	mask := uint64(len(idx.slots) - 1)
	pos := rsTxControlKeyHash(key) & mask
	for idx.slots[pos] != 0 {
		pos = (pos + 1) & mask
	}
	idx.slots[pos] = uint32(at + 1)
}

func (idx *retiredKeyIndex) remove(entries []retiredTransactionEntry, key [transactionControlStorageKeyBytes]byte) {
	pos, _, ok := idx.findSlot(entries, key)
	if !ok {
		return
	}
	mask := uint64(len(idx.slots) - 1)
	i := pos
	j := i
	for {
		j = (j + 1) & mask
		slot := idx.slots[j]
		if slot == 0 {
			break
		}
		k := rsTxControlKeyHash(entries[slot-1].key) & mask
		if i <= j {
			if i < k && k <= j {
				continue
			}
		} else {
			if i < k || k <= j {
				continue
			}
		}
		idx.slots[i] = slot
		i = j
	}
	idx.slots[i] = 0
}

type retiredTransactionHeap struct {
	entries []retiredTransactionEntry
	index   *retiredKeyIndex
}

func (h *retiredTransactionHeap) swap(i, j int) {
	if i == j {
		return
	}
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	if h.index != nil && len(h.index.slots) > 0 {
		// Temporarily swap slot pointers matching the already-swapped keys.
		ki, kj := h.entries[i].key, h.entries[j].key
		mask := uint64(len(h.index.slots) - 1)
		var pi, pj uint64
		for p := rsTxControlKeyHash(ki) & mask; ; p = (p + 1) & mask {
			if h.index.slots[p] == uint32(j+1) {
				pi = p
				break
			}
		}
		for p := rsTxControlKeyHash(kj) & mask; ; p = (p + 1) & mask {
			if h.index.slots[p] == uint32(i+1) {
				pj = p
				break
			}
		}
		h.index.slots[pi] = uint32(i + 1)
		h.index.slots[pj] = uint32(j + 1)
	}
}

func (h *retiredTransactionHeap) up(j int) {
	for {
		i := (j - 1) / 2
		if i == j || !retiredTransactionLess(h.entries[j], h.entries[i]) {
			break
		}
		h.swap(i, j)
		j = i
	}
}

func (h *retiredTransactionHeap) down(i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && retiredTransactionLess(h.entries[j2], h.entries[j1]) {
			j = j2
		}
		if !retiredTransactionLess(h.entries[j], h.entries[i]) {
			break
		}
		h.swap(i, j)
		i = j
	}
	return i > i0
}

func (h *retiredTransactionHeap) pushEntry(entry retiredTransactionEntry) {
	if h.index == nil {
		h.index = new(retiredKeyIndex)
	}
	pos := len(h.entries)
	h.entries = append(h.entries, entry)
	h.index.insert(h.entries, entry.key, pos)
	h.up(pos)
}

func (h *retiredTransactionHeap) popEntry() retiredTransactionEntry {
	n := len(h.entries) - 1
	h.swap(0, n)
	h.down(0, n)
	entry := h.entries[n]
	if h.index != nil {
		h.index.remove(h.entries, entry.key)
	}
	h.entries = h.entries[:n]
	return entry
}

func (h *retiredTransactionHeap) fixAt(pos int) {
	if !h.down(pos, len(h.entries)) {
		h.up(pos)
	}
}

func (h *retiredTransactionHeap) removeAt(pos int) {
	n := len(h.entries) - 1
	if n != pos {
		h.swap(pos, n)
		if !h.down(pos, n) {
			h.up(pos)
		}
	}
	entry := h.entries[n]
	if h.index != nil {
		h.index.remove(h.entries, entry.key)
	}
	h.entries = h.entries[:n]
}

// retiredTransactionControls tracks terminal/retired TransactionControl rows
// deterministically by ascending (LastAppliedIndex, StorageKey). It is rebuilt
// identically on every Open and updated only after durable persistence commits.
type retiredTransactionControls struct {
	h retiredTransactionHeap
}

func (r *retiredTransactionControls) reset(entries []retiredTransactionEntry) {
	if len(entries) == 0 {
		r.h.entries = nil
		r.h.index = nil
		return
	}
	cloned := slices.Clone(entries)
	slices.SortFunc(cloned, func(a, b retiredTransactionEntry) int {
		if a.lastApplied != b.lastApplied {
			if a.lastApplied < b.lastApplied {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.key[:], b.key[:])
	})
	idx := new(retiredKeyIndex)
	idx.grow(cloned, rsNextPow2(len(cloned)*2))
	r.h.entries = cloned
	r.h.index = idx
}

func (r *retiredTransactionControls) upsert(entry retiredTransactionEntry) {
	if r.h.index != nil {
		if _, pos, exists := r.h.index.findSlot(r.h.entries, entry.key); exists {
			r.h.entries[pos] = entry
			r.h.fixAt(pos)
			return
		}
	}
	r.h.pushEntry(entry)
}

func (r *retiredTransactionControls) remove(key [transactionControlStorageKeyBytes]byte) {
	if r.h.index == nil {
		return
	}
	_, pos, exists := r.h.index.findSlot(r.h.entries, key)
	if !exists {
		return
	}
	r.h.removeAt(pos)
}

// selectEligible deterministically selects up to maxCount oldest retired
// TransactionControl entries eligible for reclamation without mutating the
// underlying heap (so AdmitCommand and batch planning remain side-effect-free).
func (r *retiredTransactionControls) selectEligible(
	applied uint64,
	retentionWindow uint64,
	currentCount uint64,
	ceiling uint64,
	neededSlots uint64,
	excludeA, excludeB [transactionControlStorageKeyBytes]byte,
	batchExcluded *retiredExclusionSet,
	maxCount int,
	dst []retiredTransactionEntry,
) []retiredTransactionEntry {
	if r == nil || len(r.h.entries) == 0 || maxCount <= 0 {
		return nil
	}
	if maxCount > maxRetiredTransactionReclaimPerApply {
		maxCount = maxRetiredTransactionReclaimPerApply
	}
	var poppedBuf [maxRetiredTransactionReclaimPerApply + 10]retiredTransactionEntry
	selected := dst[:0]
	popped := poppedBuf[:0]
	// Cap inspections to keep planning strictly bounded even when a few oldest
	// entries are excluded by the current command or batch.
	maxInspect := maxCount + batchExcluded.len() + 2
	for inspected := 0; inspected < maxInspect && len(r.h.entries) > 0 && len(selected) < maxCount; inspected++ {
		entry := r.h.entries[0]
		windowEligible := applied > retentionWindow && entry.lastApplied < applied-retentionWindow
		remainingAfter := currentCount - uint64(len(selected))
		ceilingEligible := remainingAfter+neededSlots > ceiling && entry.lastApplied < applied
		if !windowEligible && !ceilingEligible {
			break
		}
		popped = append(popped, r.h.popEntry())
		if entry.key == excludeA || entry.key == excludeB {
			continue
		}
		if batchExcluded.has(entry.key) {
			continue
		}
		selected = append(selected, entry)
	}
	// Restore every popped entry so the heap is unchanged during planning.
	for i := len(popped) - 1; i >= 0; i-- {
		r.h.pushEntry(popped[i])
	}
	return selected
}

func (m *Machine) transactionRetentionWindow() uint64 {
	if m.options.TransactionRetentionWindow != 0 {
		return m.options.TransactionRetentionWindow
	}
	return DefaultTransactionRetentionWindow
}

func (m *Machine) maxRetainedTransactions() uint64 {
	if m.options.MaxRetainedTransactions != 0 {
		return m.options.MaxRetainedTransactions
	}
	return MaxRetainedTransactions
}

func (m *Machine) transactionReclaimDocHeadroom(plan transactionCommandPlan) int {
	// Reserve slots for the state row (+1), any user relation mutations, and
	// the transaction system rows already planned.
	used := len(plan.rows) + len(plan.command.changes) + 1
	if m.options.TxnLimits.MaxDocuments <= used {
		return 0
	}
	headroom := m.options.TxnLimits.MaxDocuments - used
	if headroom > maxRetiredTransactionReclaimPerApply {
		return maxRetiredTransactionReclaimPerApply
	}
	return headroom
}

func (m *Machine) selectRetiredTransactionReclaimCandidates(
	applied uint64,
	state State,
	neededSlots uint64,
	excludeA, excludeB [transactionControlStorageKeyBytes]byte,
	batchExcluded *retiredExclusionSet,
	maxCount int,
	dst []retiredTransactionEntry,
) []retiredTransactionEntry {
	return m.retiredTransactions.selectEligible(
		applied,
		m.transactionRetentionWindow(),
		state.TransactionControlCount,
		m.maxRetainedTransactions(),
		neededSlots,
		excludeA,
		excludeB,
		batchExcluded,
		maxCount,
		dst,
	)
}

func (m *Machine) attachRetiredTransactionReclaim(
	plan *transactionCommandPlan,
	applied uint64,
	state State,
	neededSlots uint64,
	excludeA, excludeB [transactionControlStorageKeyBytes]byte,
	systemSnapshot pointSnapshot,
	batchExcluded *retiredExclusionSet,
) error {
	if plan == nil || plan.command.refusal != nil || plan.command.conflict ||
		plan.command.exactDuplicate || plan.command.resultCode == ResultStaleFence {
		return nil
	}
	headroom := m.transactionReclaimDocHeadroom(*plan)
	if headroom <= 0 {
		return nil
	}
	var candidatesBuf [maxRetiredTransactionReclaimPerApply]retiredTransactionEntry
	candidates := m.selectRetiredTransactionReclaimCandidates(
		applied, state, neededSlots, excludeA, excludeB, batchExcluded, headroom, candidatesBuf[:0],
	)
	for _, entry := range candidates {
		view, found, err := transactionControlAt(systemSnapshot, entry.key)
		if err != nil {
			return err
		}
		if !found || transactionControlActive(view.TransactionControl) ||
			view.ResidentControlBytes != entry.residentBytes ||
			view.LastAppliedIndex != entry.lastApplied {
			continue
		}
		plan.rows = append(plan.rows, newTransactionDelete(bytes.Clone(entry.key[:])))
		plan.delta.controls--
		plan.delta.residentByte -= int64(entry.residentBytes)
		// The floor moves past the reclaimed begin wall, so a delayed
		// creation of this transaction can never recreate the control.
		if view.BeginWall < math.MaxInt64 {
			plan.delta.reclaimFloor = max(plan.delta.reclaimFloor, view.BeginWall+1)
		}
		batchExcluded.add(entry.key)
	}
	return nil
}

func (m *Machine) applyRetiredTransactionRows(rows []transactionRowMutation) {
	if len(rows) == 0 {
		return
	}
	var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	for i := range rows {
		row := rows[i]
		if len(row.key) != transactionControlStorageKeyBytes || row.key[0] != transactionControlPrefix {
			continue
		}
		var key [transactionControlStorageKeyBytes]byte
		copy(key[:], row.key)
		if row.delete {
			m.retiredTransactions.remove(key)
			continue
		}
		view, err := OpenTransactionControlInto(row.value, scopes[:])
		if err != nil {
			continue
		}
		if !transactionControlActive(view.TransactionControl) {
			// Terminal CoordinatorRetired or TargetReleased control row.
			if view.Role == distributedtxn.ReplicatedRoleCoordinator &&
				distributedtxn.CoordinatorState(view.State) != distributedtxn.CoordinatorRetired {
				continue
			}
			m.retiredTransactions.upsert(retiredTransactionEntry{
				lastApplied:   view.LastAppliedIndex,
				key:           key,
				residentBytes: view.ResidentControlBytes,
			})
		} else {
			m.retiredTransactions.remove(key)
		}
	}
}
