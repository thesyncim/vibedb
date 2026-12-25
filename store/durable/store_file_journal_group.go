package durable

import (
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// recoveryJournalGroupBeforeSyncHook is a deterministic concurrency-test seam.
// It runs after the leader publishes the exact ticket boundary its Sync covers
// and before entering the device barrier. Production leaves it nil.
var recoveryJournalGroupBeforeSyncHook func(through uint64)

// journalCommitGroup amortizes the buffered-journal lane's per-mutation fsync
// across concurrent callers with group-committed acknowledgements on the
// single writer.
//
// Each caller appends its OWN redo record under c.writer, so journal append
// order still equals publish order still equals generation order — the on-disk
// record stream and every crash-recovery invariant (scanTail monotonicity, torn
// tail truncation) are byte-for-byte what the per-caller path produced. The only
// thing that moves off c.writer is the sync: after depositing, the caller
// releases the writer and blocks here until a journal sync covering its record
// completes. The first waiter to find no sync in flight becomes the LEADER and
// issues one journal sync — outside c.writer — that covers every record appended
// so far, then wakes every waiter that sync covered. This is flat combining: no
// dedicated syncer goroutine and no handoff on the uncontended path (a lone
// writer becomes its own leader and syncs its single record, the pre-group
// behaviour exactly, so the single-client lane never regresses).
//
// Why "one sync covers all records appended before it" is the correct fence
// (design option (b), the replay-prefix argument): records are appended
// (file.WriteAt returns) under c.writer in strictly increasing sequence, and a
// caller returns success only after a sync ISSUED AFTER its append completed. A
// crash inside the window — records appended but the covering sync not yet
// issued, or issued but not yet returned — can lose only records whose callers
// never returned success, which is exactly the volatile window the
// buffered-visible acknowledgement contract already permits. Recovery replays
// whatever contiguous fsync'd prefix the device kept (a torn/unflushed tail
// self-truncates at the first invalid record), and no ACKNOWLEDGED record is
// ever lost because its caller's success strictly followed a completed covering
// sync. See store_file_journal_group_test.go for the multi-caller crash window.
//
// This grouping is deliberately NOT applied to the DurabilitySync lane
// (journalBeforePublishLocked), which must fence BEFORE publish. Option (b) there
// would require releasing c.writer between staging and publish, but a
// staged-but-unpublished mutation is invisible to a concurrent stager on the
// single writer, so the concurrent stager would derive from stale state (two
// same-key writers COWing the same base leaf, lost updates, non-monotonic
// publish generations). Amortizing the sync lane needs the phase-2 tablet tokens
// and shard frames that make concurrent staging coherent; it is phase 1b in the
// design. The buffered lane has no such hole: it publishes UNDER c.writer before
// depositing, so the only work left outside the writer is the sync itself.
type journalCommitGroup struct {
	// journal and powerSafe are the stable references a leader syncs through
	// outside c.writer. They are set once when the journal is paired and never
	// change for the table's life — Recycle mutates the RecoveryJournal in
	// place, it does not swap the pointer — so a leader may read them with no
	// lock. Close drains every waiter (durabilityWait) before it closes the
	// file, so a leader's Sync never races the journal's Close.
	journal   *storeio.RecoveryJournal
	powerSafe bool
	// linger is Options.CommitCoalesce, the optional
	// upper bound a leader waits after taking the sync slot for more deposits to
	// join its group. Zero — the default — takes neither the sleep nor any
	// allocation, so the natural sync-in-flight window is the only window.
	linger time.Duration

	// deposited, mu, and active/next channels share the leader/deposit write line.
	mu   sync.Mutex
	cond sync.Cond // retained for existing test setup compatibility
	// activeDone is closed when the currently lingering or in-flight fence
	// resolves (success, recycle, or failure). Waiters with target <=
	// syncingThrough (or arriving while lingering) block on activeDone.
	activeDone chan struct{}
	// nextDone collects waiters whose target > syncingThrough so they are
	// separated from the in-flight wave. Both channels are allocated lazily
	// only when a waiter actually parks (zero allocations when uncontended).
	nextDone chan struct{}
	// deposited counts redo records appended in append order; a caller's value
	// after its own append (its target) is what it waits to see durable. It is an
	// abstract monotonic ticket DECOUPLED from the journal's internal sequence,
	// so a Recycle that resets the journal sequence never perturbs a parked
	// waiter. It is advanced under c.writer AND this mu (a deposit holds both) and
	// read by the leader under this mu.
	deposited uint64
	// depositedBytes and depositedMutations carry the same cumulative ticket
	// boundary in padded journal bytes and logical mutations. One batch is one
	// deposited record but may advance both by much more than one.
	depositedBytes     uint64
	depositedMutations uint64
	// depositedCut is the newest held cut, 0 when none was held.
	depositedCut uint64

	// synced is the highest deposited ticket a completed sync — or a checkpoint
	// recycle, which folds every deposited record into the durable root — has
	// proven durable. A waiter returns once synced >= its target.
	synced          uint64
	syncedBytes     uint64
	syncedMutations uint64
	// syncState tracks the group leader's explicit lifecycle:
	//   journalSyncIdle      -> no sync leader active
	//   journalSyncLingering -> leader elected, in coalescing window before capture
	//   journalSyncInFlight  -> device Sync in flight covering <= syncingThrough
	syncState      journalSyncState
	syncingThrough uint64
	// failedSyncThrough and failedSync retain the exact per-ticket outcome of a
	// failed device fence independently from the table's first sticky
	// poison. A concurrent later append can therefore remain a definite global
	// ENOSPC while tickets covered by this fence receive unknown+EIO.
	failedSyncThrough uint64
	failedSync        error
	// failed is the terminal fallback for tickets not resolved by successful or
	// failed-sync coverage. It mirrors the table poison, but it never
	// overrides a stronger per-ticket result.
	failed error

	// Isolate the wait-free waiter fast-path atomics onto their own cache line
	// so writer depositBump writes never invalidate 64 awaiting readers.
	_            [64]byte
	syncedAtomic atomic.Uint64
	failedAtomic atomic.Bool
	_            [64 - unsafe.Sizeof(atomic.Uint64{}) - unsafe.Sizeof(atomic.Bool{})]byte
}

type journalSyncState uint8

const (
	journalSyncIdle journalSyncState = iota
	journalSyncLingering
	journalSyncInFlight
)

// initJournalGroupLocked wires the sequencer to the paired journal. It is called
// under c.writer from openRecoveryJournalLocked, before the table is
// reachable, so no waiter can be parked when the references are installed.
func (c *Table) initJournalGroupLocked() {
	g := &c.journalGroup
	g.journal = c.journal
	g.powerSafe = c.journalPowerSafe
	g.linger = c.options.CommitCoalesce
	g.activeDone = nil
	g.nextDone = nil
	g.deposited = 0
	g.depositedBytes = 0
	g.depositedMutations = 0
	g.depositedCut = 0
	g.synced = 0
	g.syncedAtomic.Store(0)
	g.failedAtomic.Store(false)
	g.syncedBytes = 0
	g.syncedMutations = 0
	g.syncState = journalSyncIdle
	g.syncingThrough = 0
	g.failedSyncThrough = 0
	g.failedSync = nil
	g.failed = nil
}

// depositBump records one appended record and returns the caller's target
// ticket. It is called under c.writer, immediately after a successful journal
// Append, so ticket order equals append order.
func (g *journalCommitGroup) depositBump(bytes, mutations uint64) uint64 {
	g.mu.Lock()
	g.deposited++
	g.depositedBytes += bytes
	g.depositedMutations += mutations
	t := g.deposited
	g.mu.Unlock()
	return t
}

// recycleAdvance marks every record deposited so far durable, because a
// checkpoint recycle folded them all into the durable root. It is called under
// c.writer from recycleRecoveryJournalLocked, only after the journal actually
// recycled, so any waiter parked on an earlier ticket completes against the new
// durable root instead of waiting for a sync of records the recycle discarded.
func (g *journalCommitGroup) recycleAdvance(c *Table) {
	g.mu.Lock()
	if g.deposited > g.synced {
		g.synced = g.deposited
		c.showHeldCut(g.depositedCut)
		g.syncedAtomic.Store(g.synced)
		g.syncedBytes = g.depositedBytes
		g.syncedMutations = g.depositedMutations
	}
	active, next := g.activeDone, g.nextDone
	g.activeDone, g.nextDone = nil, nil
	g.mu.Unlock()
	if active != nil {
		close(active)
	}
	if next != nil {
		close(next)
	}
}

// fail records the shared fence's terminal fallback. It is called under
// c.writer when an append or recycle device error kills the journal. Covered
// waiters still resolve from synced/failedSync first, and waiters assigned to an
// in-flight fence wait for that fence's actual result.
func (g *journalCommitGroup) fail(err error) {
	g.mu.Lock()
	if g.failed == nil {
		g.failed = err
		g.failedAtomic.Store(true)
	}
	active, next := g.activeDone, g.nextDone
	g.activeDone, g.nextDone = nil, nil
	g.mu.Unlock()
	if active != nil {
		close(active)
	}
	if next != nil {
		close(next)
	}
}

// journalGroupAwait blocks until a journal sync (or a checkpoint recycle) has
// made the caller's deposited record durable, driving the sync itself as the
// group leader if no other caller is. It is called with NO table lock held
// (the writer was released after the deposit). A sync failure poisons the
// table die-don't-retry and returns the sticky error to every waiter the
// failed sync would have covered. Because each waiter already appended a
// complete record, that error is classified as an unknown commit outcome while
// preserving the device cause.
func (c *Table) journalGroupAwait(target uint64) error {
	g := &c.journalGroup
	if g.syncedAtomic.Load() >= target {
		return nil
	}
	g.mu.Lock()
	for {
		// Coverage is the waiter oracle. A later global poison cannot revoke a
		// completed sync, and a prior global poison cannot hide this ticket's
		// independently failed device fence.
		if g.synced >= target {
			g.mu.Unlock()
			return nil
		}
		if g.failedSync != nil && g.failedSyncThrough >= target {
			err := g.failedSync
			g.mu.Unlock()
			return err
		}
		if g.failed != nil {
			// During coalescing the eventual capture still includes every current
			// deposit. During Sync, only tickets at or below syncingThrough are
			// covered. Do not let the fallback race ahead of that fence result.
			if g.syncState == journalSyncLingering ||
				(g.syncState == journalSyncInFlight && target <= g.syncingThrough) {
				ch := g.activeDone
				if ch == nil {
					ch = make(chan struct{})
					g.activeDone = ch
				}
				g.mu.Unlock()
				<-ch
				if g.syncedAtomic.Load() >= target && !g.failedAtomic.Load() {
					return nil
				}
				g.mu.Lock()
				continue
			}
			err := g.failed
			g.mu.Unlock()
			return err
		}
		if g.syncState != journalSyncIdle {
			var ch chan struct{}
			if g.syncState == journalSyncLingering || target <= g.syncingThrough {
				ch = g.activeDone
				if ch == nil {
					ch = make(chan struct{})
					g.activeDone = ch
				}
			} else {
				ch = g.nextDone
				if ch == nil {
					ch = make(chan struct{})
					g.nextDone = ch
				}
			}
			g.mu.Unlock()
			<-ch
			// Wait-free return: when the closed fence covered target with no
			// failure, all 64 woken waiters return without re-acquiring g.mu.
			if g.syncedAtomic.Load() >= target && !g.failedAtomic.Load() {
				return nil
			}
			g.mu.Lock()
			continue
		}

		// Become the leader for one sync covering everything appended so far.
		// When linger == 0 (the default), skip the intermediate lingering state
		// and capture in this same critical section (halving leader lock ops).
		var captured, capturedBytes, capturedMutations uint64
		var groupSize, groupBytes, groupMutations uint64
		if g.linger > 0 {
			g.syncState = journalSyncLingering
			g.syncingThrough = 0
			g.mu.Unlock()
			time.Sleep(g.linger)
			g.mu.Lock()
			if g.deposited <= g.synced || g.failed != nil {
				g.syncState = journalSyncIdle
				g.syncingThrough = 0
				active, next := g.activeDone, g.nextDone
				g.activeDone, g.nextDone = nil, nil
				g.mu.Unlock()
				if active != nil {
					close(active)
				}
				if next != nil {
					close(next)
				}
				g.mu.Lock()
				continue
			}
		}
		captured = g.deposited
		capturedBytes = g.depositedBytes
		capturedMutations = g.depositedMutations
		capturedCut := g.depositedCut
		g.syncState = journalSyncInFlight
		g.syncingThrough = captured
		groupSize = captured - g.synced
		groupBytes = capturedBytes - g.syncedBytes
		groupMutations = capturedMutations - g.syncedMutations
		g.mu.Unlock()
		if recoveryJournalGroupBeforeSyncHook != nil {
			recoveryJournalGroupBeforeSyncHook(captured)
		}

		started := time.Now()
		err := g.journal.Sync(g.powerSafe)
		if err != nil {
			// Preserve the table's first poison while retaining this fence's
			// own unknown outcome and root sync cause for every covered ticket.
			sticky, fence := c.poisonJournalCommitOutcomeUnknownForFence(err)
			g.mu.Lock()
			if g.failed == nil {
				g.failed = sticky
			}
			g.failedAtomic.Store(true)
			if captured > g.failedSyncThrough {
				g.failedSyncThrough = captured
				g.failedSync = fence
			}
			g.syncState = journalSyncIdle
			g.syncingThrough = 0
			active, next := g.activeDone, g.nextDone
			g.activeDone, g.nextDone = nil, nil
			g.mu.Unlock()
			if active != nil {
				close(active)
			}
			if next != nil {
				close(next)
			}
			// Loop under the mutex: a concurrent recycle may already have made
			// target durable, in which case successful coverage correctly wins.
			g.mu.Lock()
			continue
		}
		c.journalSyncs.Add(1)
		c.journalGroupRecords.observe(groupSize)
		c.journalGroupMutations.observe(groupMutations)
		c.journalGroupBytes.observe(groupBytes)
		c.journalGroupSyncNS.observe(uint64(time.Since(started)))
		for {
			prev := c.journalLargestGroup.Load()
			if uint32(groupSize) <= prev ||
				c.journalLargestGroup.CompareAndSwap(prev, uint32(groupSize)) {
				break
			}
		}
		g.mu.Lock()
		g.syncState = journalSyncIdle
		g.syncingThrough = 0
		if captured > g.synced {
			g.synced = captured
			c.showHeldCut(capturedCut) // before anyone learns of the sync
			g.syncedAtomic.Store(captured)
			g.syncedBytes = capturedBytes
			g.syncedMutations = capturedMutations
		}
		active, next := g.activeDone, g.nextDone
		g.activeDone, g.nextDone = nil, nil
		done := g.synced >= target
		g.mu.Unlock()
		if active != nil {
			close(active)
		}
		if next != nil {
			close(next)
		}
		if done {
			return nil
		}
		g.mu.Lock()
	}
}
