package ledger

import "math/bits"

const (
	wheelSlots = 64
	wheelMask  = wheelSlots - 1
)

// RetireFunc retires up to budgetBytes of maintenance I/O for entry (class, id),
// returning the debt bytes retired and actual I/O bytes consumed. Returning
// (0, 0) stops the current retirement pass without dropping the entry.
type RetireFunc func(class Class, id uint64, budgetBytes uint64) (retiredDebt uint64, ioSpent uint64)

// Ledger is a single, goroutine-free, deamortized maintenance debt accountant
// backed by a 64-slot timing wheel and pointer-free []uint64 slabs.
//
// Thread-safety: Ledger is NOT safe for concurrent use without external
// synchronization (intended to sit under the commit coordinator / write path).
// Zero unsafe, zero CGO, and zero background goroutines are used. Warm calls to
// ReportDebt, RecordCommit, and Maintain allocate 0 B/op, 0 allocs/op.
type Ledger struct {
	cfg  Config
	slab debtSlab

	// 64-slot timing wheel indexed by deadline & 63. Each bucket list is kept
	// sorted ascending by (deadline, class, id) so oldestEntry scans only set
	// bits in wheelOccupied (<= 64 iterations, typically 1-4) and returns the
	// exact global oldest unpinned entry across all uint64 deadlines.
	wheelHead     [wheelSlots]uint64
	wheelTail     [wheelSlots]uint64
	wheelOccupied uint64

	// Cumulative telemetry.
	maxObservedDebtBytes     uint64
	maxObservedCommitIORatio float64
	totalBackpressureEvents  uint64
	totalRetiredBytes        uint64
	totalIOSpent             uint64
	totalCommits             uint64
}

// New constructs a Ledger with cfg, preallocating pointer-free slabs so warm
// operations perform zero heap allocations.
func New(cfg Config) (*Ledger, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	initCap := cfg.InitialCapacity
	if initCap <= 0 {
		initCap = 1024
	}
	return &Ledger{
		cfg:  cfg,
		slab: newDebtSlab(initCap),
	}, nil
}

// Config returns the active tax policy configuration.
func (l *Ledger) Config() Config {
	return l.cfg
}

// ActiveDebtBytes returns total reclaimable (unpinned) debt bytes.
func (l *Ledger) ActiveDebtBytes() uint64 {
	return l.slab.activeBytes
}

// PinnedDebtBytes returns total snapshot-pinned debt bytes (excluded from D_max).
func (l *Ledger) PinnedDebtBytes() uint64 {
	return l.slab.pinnedBytes
}

// Stats returns a point-in-time snapshot of debt, pin, and tax telemetry.
func (l *Ledger) Stats() Stats {
	return Stats{
		ActiveDebtBytes:          l.slab.activeBytes,
		PinnedDebtBytes:          l.slab.pinnedBytes,
		MaxObservedDebtBytes:     l.maxObservedDebtBytes,
		MaxObservedCommitIORatio: l.maxObservedCommitIORatio,
		TotalBackpressureEvents:  l.totalBackpressureEvents,
		TotalRetiredBytes:        l.totalRetiredBytes,
		TotalIOSpent:             l.totalIOSpent,
		TotalCommits:             l.totalCommits,
		ActiveEntries:            l.slab.activeEntries,
		PinnedEntries:            l.slab.pinnedEntries,
		ClassActive:              l.slab.classActive,
		ClassPinned:              l.slab.classPinned,
	}
}

// entryEarlier reports whether slot a precedes slot b in deterministic
// oldest-deadline-first order: (deadline ASC, class ASC, id ASC).
func (l *Ledger) entryEarlier(a, b uint64) bool {
	da, db := l.slab.entryDeadline(a), l.slab.entryDeadline(b)
	if da != db {
		return da < db
	}
	ca, cb := l.slab.entryClass(a), l.slab.entryClass(b)
	if ca != cb {
		return ca < cb
	}
	return l.slab.entryID(a) < l.slab.entryID(b)
}

func (l *Ledger) wheelInsert(slot uint64) {
	b := int(l.slab.entryDeadline(slot) & wheelMask)
	head := l.wheelHead[b]
	if head == noSlot {
		l.wheelHead[b] = slot
		l.wheelTail[b] = slot
		l.slab.setLinks(slot, noSlot, noSlot)
		l.wheelOccupied |= uint64(1) << uint(b)
		return
	}
	tail := l.wheelTail[b]
	// Fast path (monotonic deadlines): append at tail in O(1).
	if !l.entryEarlier(slot, tail) {
		l.slab.setLinks(slot, tail, noSlot)
		l.slab.setNext(tail, slot)
		l.wheelTail[b] = slot
		return
	}
	// Out-of-order deadline: walk backward from tail to maintain sorted bucket.
	cur := tail
	for cur != noSlot && l.entryEarlier(slot, cur) {
		cur = l.slab.entryPrev(cur)
	}
	if cur == noSlot {
		l.slab.setLinks(slot, noSlot, head)
		l.slab.setPrev(head, slot)
		l.wheelHead[b] = slot
		return
	}
	next := l.slab.entryNext(cur)
	l.slab.setLinks(slot, cur, next)
	l.slab.setNext(cur, slot)
	if next != noSlot {
		l.slab.setPrev(next, slot)
	} else {
		l.wheelTail[b] = slot
	}
}

func (l *Ledger) wheelRemove(slot uint64) {
	b := int(l.slab.entryDeadline(slot) & wheelMask)
	prev := l.slab.entryPrev(slot)
	next := l.slab.entryNext(slot)
	if prev != noSlot {
		l.slab.setNext(prev, next)
	} else {
		l.wheelHead[b] = next
	}
	if next != noSlot {
		l.slab.setPrev(next, prev)
	} else {
		l.wheelTail[b] = prev
	}
	l.slab.setLinks(slot, noSlot, noSlot)
	if l.wheelHead[b] == noSlot {
		l.wheelOccupied &^= uint64(1) << uint(b)
	}
}

func (l *Ledger) oldestEntry() uint64 {
	occ := l.wheelOccupied
	if occ == 0 {
		return noSlot
	}
	best := noSlot
	for occ != 0 {
		b := bits.TrailingZeros64(occ)
		occ &= occ - 1
		cand := l.wheelHead[b]
		if best == noSlot || l.entryEarlier(cand, best) {
			best = cand
		}
	}
	return best
}

// ReportDebt idempotently inserts or updates debt for (class, id).
// Passing bytes == 0 removes any existing entry. Pinned entries retain their
// pinned state while updating bytes/deadline and stay excluded from D_max.
func (l *Ledger) ReportDebt(class Class, id uint64, bytes uint64, deadline uint64) {
	if !class.valid() {
		return
	}
	slot := l.slab.lookup(class, id)
	if bytes == 0 {
		if slot == noSlot {
			return
		}
		pinned := l.slab.entryPinned(slot)
		oldBytes := l.slab.entryBytes(slot)
		if !pinned {
			l.wheelRemove(slot)
		}
		l.slab.subDebtCounter(class, oldBytes, pinned)
		l.slab.freeSlot(slot)
		return
	}
	if slot != noSlot {
		pinned := l.slab.entryPinned(slot)
		oldBytes := l.slab.entryBytes(slot)
		oldDeadline := l.slab.entryDeadline(slot)
		l.slab.setBytes(slot, bytes)
		l.slab.adjustDebtBytes(class, oldBytes, bytes, pinned)
		if oldDeadline != deadline {
			if !pinned {
				l.wheelRemove(slot)
				l.slab.setDeadline(slot, deadline)
				l.wheelInsert(slot)
			} else {
				l.slab.setDeadline(slot, deadline)
			}
		}
		if l.slab.activeBytes > l.maxObservedDebtBytes {
			l.maxObservedDebtBytes = l.slab.activeBytes
		}
		return
	}
	slot = l.slab.allocSlot(class, id, bytes, deadline)
	l.slab.addDebtCounter(class, bytes, false)
	l.wheelInsert(slot)
	if l.slab.activeBytes > l.maxObservedDebtBytes {
		l.maxObservedDebtBytes = l.slab.activeBytes
	}
}

// PinDebt marks an existing debt entry as snapshot-pinned, excluding its bytes
// from ActiveDebtBytes / D_max and removing it from retirement until UnpinDebt.
func (l *Ledger) PinDebt(class Class, id uint64) bool {
	if !class.valid() {
		return false
	}
	slot := l.slab.lookup(class, id)
	if slot == noSlot || l.slab.entryPinned(slot) {
		return false
	}
	b := l.slab.entryBytes(slot)
	l.wheelRemove(slot)
	l.slab.setPinned(slot, true)
	l.slab.subDebtCounter(class, b, false)
	l.slab.addDebtCounter(class, b, true)
	return true
}

// UnpinDebt releases a snapshot pin on (class, id), moving its bytes back into
// ActiveDebtBytes and scheduling it on the timing wheel by deadline.
func (l *Ledger) UnpinDebt(class Class, id uint64) bool {
	if !class.valid() {
		return false
	}
	slot := l.slab.lookup(class, id)
	if slot == noSlot || !l.slab.entryPinned(slot) {
		return false
	}
	b := l.slab.entryBytes(slot)
	l.slab.setPinned(slot, false)
	l.slab.subDebtCounter(class, b, true)
	l.slab.addDebtCounter(class, b, false)
	l.wheelInsert(slot)
	if l.slab.activeBytes > l.maxObservedDebtBytes {
		l.maxObservedDebtBytes = l.slab.activeBytes
	}
	return true
}

// Lookup returns a snapshot of (class, id) and true if tracked.
func (l *Ledger) Lookup(class Class, id uint64) (DebtEntry, bool) {
	if !class.valid() {
		return DebtEntry{}, false
	}
	slot := l.slab.lookup(class, id)
	if slot == noSlot {
		return DebtEntry{}, false
	}
	return DebtEntry{
		ID:       id,
		Bytes:    l.slab.entryBytes(slot),
		Deadline: l.slab.entryDeadline(slot),
		Class:    class,
		Pinned:   l.slab.entryPinned(slot),
	}, true
}

// RecordCommit charges at most τ·writeBytes (capped at MaxCommitTaxBytes) of
// maintenance I/O against oldest-deadline unpinned debt and returns the tax
// and backpressure outcome.
func (l *Ledger) RecordCommit(writeBytes uint64, retireFn RetireFunc) CommitTaxResult {
	budget := l.cfg.CommitBudget(writeBytes)
	res := l.retireWithBudget(budget, retireFn)
	l.totalCommits++

	if writeBytes > 0 {
		ratio := float64(writeBytes+res.IOSpent) / float64(writeBytes)
		if ratio > l.maxObservedCommitIORatio {
			l.maxObservedCommitIORatio = ratio
		}
	}
	if l.slab.activeBytes > l.maxObservedDebtBytes {
		l.maxObservedDebtBytes = l.slab.activeBytes
	}
	if l.cfg.MaxDebtBytes > 0 && l.slab.activeBytes > l.cfg.MaxDebtBytes {
		res.OverBudget = true
		res.DelayBytes = l.slab.activeBytes - l.cfg.MaxDebtBytes
		l.totalBackpressureEvents++
	}
	res.ActiveDebtBytes = l.slab.activeBytes
	res.PinnedDebtBytes = l.slab.pinnedBytes
	return res
}

// Maintain is an exported goroutine-free idle maintenance hook allowing the
// host to retire oldest-deadline unpinned debt during quiet or read-only windows.
func (l *Ledger) Maintain(budgetBytes uint64, retireFn RetireFunc) CommitTaxResult {
	res := l.retireWithBudget(budgetBytes, retireFn)
	if l.cfg.MaxDebtBytes > 0 && l.slab.activeBytes > l.cfg.MaxDebtBytes {
		res.OverBudget = true
		res.DelayBytes = l.slab.activeBytes - l.cfg.MaxDebtBytes
	}
	res.ActiveDebtBytes = l.slab.activeBytes
	res.PinnedDebtBytes = l.slab.pinnedBytes
	return res
}

func (l *Ledger) retireWithBudget(budget uint64, retireFn RetireFunc) CommitTaxResult {
	res := CommitTaxResult{BudgetBytes: budget}
	if budget == 0 || retireFn == nil || l.wheelOccupied == 0 {
		return res
	}
	remaining := budget
	for remaining > 0 && l.wheelOccupied != 0 {
		slot := l.oldestEntry()
		if slot == noSlot {
			break
		}
		class := l.slab.entryClass(slot)
		id := l.slab.entryID(slot)
		curBytes := l.slab.entryBytes(slot)

		entryBudget := min(curBytes, remaining)
		retired, ioSpent := retireFn(class, id, entryBudget)
		if retired == 0 && ioSpent == 0 {
			break
		}
		if ioSpent >= remaining {
			remaining = 0
		} else {
			remaining -= ioSpent
		}
		res.IOSpent += ioSpent
		l.totalIOSpent += ioSpent

		if retired == 0 {
			continue
		}
		if retired >= curBytes {
			l.wheelRemove(slot)
			l.slab.subDebtCounter(class, curBytes, false)
			l.slab.freeSlot(slot)
			res.RetiredBytes += curBytes
			l.totalRetiredBytes += curBytes
			res.RetiredCount++
		} else {
			newBytes := curBytes - retired
			l.slab.setBytes(slot, newBytes)
			l.slab.adjustDebtBytes(class, curBytes, newBytes, false)
			res.RetiredBytes += retired
			l.totalRetiredBytes += retired
		}
	}
	return res
}
