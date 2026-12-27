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

type retiredTransactionHeap struct {
	entries []retiredTransactionEntry
	index   map[[transactionControlStorageKeyBytes]byte]int
}

func (h *retiredTransactionHeap) swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	if h.index != nil {
		h.index[h.entries[i].key] = i
		h.index[h.entries[j].key] = j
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
		h.index = make(map[[transactionControlStorageKeyBytes]byte]int)
	}
	pos := len(h.entries)
	h.index[entry.key] = pos
	h.entries = append(h.entries, entry)
	h.up(pos)
}

func (h *retiredTransactionHeap) popEntry() retiredTransactionEntry {
	n := len(h.entries) - 1
	h.swap(0, n)
	h.down(0, n)
	entry := h.entries[n]
	h.entries = h.entries[:n]
	if h.index != nil {
		delete(h.index, entry.key)
	}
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
	h.entries = h.entries[:n]
	if h.index != nil {
		delete(h.index, entry.key)
	}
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
	idx := make(map[[transactionControlStorageKeyBytes]byte]int, len(cloned))
	for i := range cloned {
		idx[cloned[i].key] = i
	}
	r.h.entries = cloned
	r.h.index = idx
}

func (r *retiredTransactionControls) upsert(entry retiredTransactionEntry) {
	if r.h.index != nil {
		if pos, exists := r.h.index[entry.key]; exists {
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
	pos, exists := r.h.index[key]
	if !exists {
		return
	}
	r.h.removeAt(pos)
}

func (r *retiredTransactionControls) count() int {
	return len(r.h.entries)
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
	batchExcluded map[[transactionControlStorageKeyBytes]byte]struct{},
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
	maxInspect := maxCount + len(batchExcluded) + 2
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
		if batchExcluded != nil {
			if _, skip := batchExcluded[entry.key]; skip {
				continue
			}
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
	batchExcluded map[[transactionControlStorageKeyBytes]byte]struct{},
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
	batchExcluded map[[transactionControlStorageKeyBytes]byte]struct{},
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
		if batchExcluded != nil {
			batchExcluded[entry.key] = struct{}{}
		}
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
