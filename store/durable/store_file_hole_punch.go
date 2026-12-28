package durable

import (
	"fmt"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// fileStoreHolePunchCandidateRuns bounds the fragmented physical runs inspected
// at one explicit durability boundary. Discovery divides this budget across all
// three sources, so sustained churn in one source cannot hide another source.
const fileStoreHolePunchCandidateRuns = 64

// The scheduler snapshots up to CandidateRuns physical runs but spends only
// the largest fixed prefix at this boundary.
const fileStoreHolePunchSelectedCalls = 6

// Selection is byte-bounded independently of fragmentation. Twenty MiB is
// enough to reclaim the complete mature compact VCS1 image measured by the
// qualification harness while keeping one physical checkpoint predictable.
const fileStoreHolePunchSelectedBytes = uint64(20 << 20)

// Interrupted platform calls are retried only a fixed number of times. EINTR
// means no deallocation completed, but an unbounded retry loop would still turn
// one foreground boundary into unbounded writer-held work.
const fileStoreHolePunchMaxAttempts = 4

// Candidate discovery may collapse this many adjacent free identities into one
// physical range. This is an identity-scan bound, independent of the syscall
// bound above: mature compact VCS1 churn commonly leaves hundreds of adjacent 32-KiB
// identities whose union is safe to release with one F_PUNCHHOLE/fallocate.
// The fixed window keeps reader-fenced work deterministic even for a corrupt or
// adversarially fragmented free set.
const fileStoreHolePunchCandidateWindow = 1024

const fileStoreHolePunchSourceCount = 3

// Active sources split the byte budget equally before spare calls and bytes are
// redistributed. One third remains the coalescing/chunk ceiling even when a
// peer source is idle, preventing one syscall from monopolizing the boundary.
const fileStoreHolePunchFairBytes = fileStoreHolePunchSelectedBytes /
	fileStoreHolePunchSourceCount

// Physical offsets are bounded by MaxInt64, so MaxUint64 is an unambiguous
// process-local marker that the current reusable offset sweep reached its end.
const fileStoreHolePunchOffsetSweepDone = ^uint64(0)

const (
	// One inspection window can contain 1,024 exact identities. Keeping twice
	// that many open-addressed slots lets the scheduler retain every successful
	// constituent while it drains the window over several physical roots. The
	// table is cleared when the window advances, so it never grows with history.
	fileStoreHolePunchCompletionSlots = 2048
)

// fileStoreHolePunchPartial retains progress through one oversized identity per
// source. Losing it at process exit is safe (punching an already sparse prefix
// is idempotent); retaining it across foreground boundaries prevents a stable
// large free extent from restarting at its first chunk forever.
type fileStoreHolePunchPartial struct {
	extent    storeio.FreeExtent
	completed uint64
}

func fileStoreHolePunchCompletionSet(extent storeio.FreeExtent) int {
	hash := extent.Offset ^ extent.Length<<17 ^ extent.Length>>47 ^
		extent.RetiredGeneration*0x9e3779b97f4a7c15
	hash ^= hash >> 30
	hash *= 0xbf58476d1ce4e5b9
	hash ^= hash >> 27
	return int(hash & (fileStoreHolePunchCompletionSlots - 1))
}

func (c *Table) holePunchCompleted(extent storeio.FreeExtent) bool {
	base := fileStoreHolePunchCompletionSet(extent)
	for probe := range fileStoreHolePunchCompletionSlots {
		entry := c.holePunchCompletions[(base+probe)&
			(fileStoreHolePunchCompletionSlots-1)]
		if entry.RetiredGeneration == 0 {
			return false
		}
		if entry == extent {
			return true
		}
	}
	return false
}

func (c *Table) rememberHolePunchCompletion(extent storeio.FreeExtent) {
	base := fileStoreHolePunchCompletionSet(extent)
	for probe := range fileStoreHolePunchCompletionSlots {
		entry := &c.holePunchCompletions[(base+probe)&
			(fileStoreHolePunchCompletionSlots-1)]
		if *entry == extent || entry.RetiredGeneration == 0 {
			*entry = extent
			return
		}
	}
	// This cannot occur while draining one bounded inspection window (the table
	// has twice its maximum population). Retain a safe degradation for direct
	// package use: eviction can only cause a redundant future punch.
	way := int(c.holePunchCompletionVictim % fileStoreHolePunchCompletionSlots)
	c.holePunchCompletionVictim++
	c.holePunchCompletions[way] = extent
}

// appendHolePunchOffsetWindow copies one non-circular fixed window from an
// offset-sorted source. The binary search and bounded copy replace the old
// whole-free-set copy performed while readers were fenced. New free ranges
// inserted below cursor explicitly rewind it through rewindHolePunchReusable.
func appendHolePunchOffsetWindow(
	dst, src []storeio.FreeExtent, cursor uint64, limit int,
) ([]storeio.FreeExtent, uint64) {
	if limit <= 0 || len(dst) == cap(dst) ||
		cursor == fileStoreHolePunchOffsetSweepDone {
		return dst, cursor
	}
	if len(src) == 0 {
		return dst, fileStoreHolePunchOffsetSweepDone
	}
	start := 0
	if cursor != 0 {
		low, high := 0, len(src)
		for low < high {
			middle := int(uint(low+high) >> 1)
			if src[middle].Offset < cursor {
				low = middle + 1
			} else {
				high = middle
			}
		}
		if low == len(src) {
			return dst, fileStoreHolePunchOffsetSweepDone
		}
		start = low
	}
	copied := min(len(src)-start, limit, cap(dst)-len(dst))
	dst = append(dst, src[start:start+copied]...)
	if start+copied == len(src) {
		return dst, fileStoreHolePunchOffsetSweepDone
	}
	return dst, src[start+copied].Offset
}

func fileStoreHolePunchAdjacent(
	left, right storeio.FreeExtent,
) bool {
	return left.Length != 0 &&
		left.Offset <= ^uint64(0)-left.Length &&
		left.Offset+left.Length == right.Offset
}

func fileStoreHolePunchRunContinues(
	left, right storeio.FreeExtent, runBytes uint64,
) bool {
	return fileStoreHolePunchAdjacent(left, right) &&
		runBytes <= fileStoreHolePunchFairBytes &&
		right.Length <= fileStoreHolePunchFairBytes-runBytes
}

// fileStoreHolePunchCandidatePrefix is the completion-aware form used by the
// physical-root scheduler. Completed identities remain part of the inspected
// source prefix (and therefore advance its local cursor once the whole window
// drains), but they neither consume a run nor bridge two uncompleted runs.
func fileStoreHolePunchCandidatePrefix(
	src []storeio.FreeExtent, completed []bool, rangeLimit int,
) (identities, ranges int) {
	if len(src) == 0 || rangeLimit <= 0 {
		return 0, 0
	}
	open := false
	runBytes := uint64(0)
	var previous storeio.FreeExtent
	for rank, extent := range src {
		if rank < len(completed) && completed[rank] {
			open = false
			runBytes = 0
			continue
		}
		if open && fileStoreHolePunchRunContinues(previous, extent, runBytes) {
			previous = extent
			runBytes += extent.Length
			continue
		}
		if ranges == rangeLimit {
			return rank, ranges
		}
		ranges++
		open = true
		previous = extent
		runBytes = extent.Length
	}
	return len(src), ranges
}

// appendHolePunchIndexWindow is the corresponding bounded linear copy for the
// small append-only absorbed-retirement source. Newly absorbed entries extend
// the slice after the cursor; merging the slice into reusable resets the cursor.
func appendHolePunchIndexWindow(
	dst, src []storeio.FreeExtent, cursor uint64, limit int,
) ([]storeio.FreeExtent, uint64) {
	if len(src) == 0 || limit <= 0 || len(dst) == cap(dst) {
		return dst, cursor
	}
	if cursor >= uint64(len(src)) {
		return dst, uint64(len(src))
	}
	start := int(cursor)
	copied := min(len(src)-start, limit, cap(dst)-len(dst))
	dst = append(dst, src[start:start+copied]...)
	return dst, uint64(start + copied)
}

// rewindHolePunchReusable makes a newly added/coalesced physical range visible
// to the offset sweep without throwing away progress below the affected point.
// Reuse and removal do not call it: a remaining subset of an already-punched
// hole is still punched, while an unvisited subset remains at or after cursor.
func (c *Table) rewindHolePunchReusable(offset uint64) {
	if c == nil || offset == 0 {
		return
	}
	if c.holePunchReusableCursor == 0 {
		return
	}
	if c.holePunchReusableCursor == fileStoreHolePunchOffsetSweepDone ||
		offset < c.holePunchReusableCursor {
		c.holePunchReusableCursor = offset
	}
}

// Transient platform hole-punch errors (e.g. temporary EAGAIN/EIO) back off
// exponentially on the write path instead of permanently disabling space
// reclamation for the lifetime of the table. Unsupported filesystems
// (!supported / ENOTSUP) still disable permanently.
const (
	fileStoreHolePunchMinBackoff = 100 * time.Millisecond
	fileStoreHolePunchMaxBackoff = 30 * time.Second
)

func (c *Table) holePunchNow() time.Time {
	if c != nil && c.holePunchNowFn != nil {
		return c.holePunchNowFn()
	}
	return time.Now()
}

func (c *Table) holePunchInBackoff() bool {
	return c != nil && !c.holePunchBackoffUntil.IsZero() &&
		c.holePunchNow().Before(c.holePunchBackoffUntil)
}

func (c *Table) recordHolePunchTransientError() {
	c.holePunchConsecutiveErrors++
	base := c.holePunchBaseBackoff
	if base <= 0 {
		base = fileStoreHolePunchMinBackoff
	}
	shift := min(c.holePunchConsecutiveErrors-1, 9)
	backoff := base << shift
	if backoff <= 0 || backoff > fileStoreHolePunchMaxBackoff {
		backoff = fileStoreHolePunchMaxBackoff
	}
	c.holePunchBackoffUntil = c.holePunchNow().Add(backoff)
}

// punchNewPhysicalGenerationLocked grants exactly one bounded scheduler pass
// to each newly authoritative physical generation. Journal-only Flushes never
// call it; repeated Wait/Flush completion for the same root is a scalar no-op.
func (c *Table) punchNewPhysicalGenerationLocked(generation uint64) error {
	if c == nil || generation == 0 || c.holePunchDisabled ||
		c.holePunchInBackoff() ||
		generation <= c.holePunchGeneration {
		return nil
	}
	authority, err := c.punchDurableFreeExtentsBatchLocked()
	if err == nil && authority > c.holePunchGeneration && !c.holePunchInBackoff() {
		// Record the exact coherent generation the planner sampled, not a prior or
		// subsequent atomic observation. The durability callback does not take
		// writer and may otherwise advance between those two observations.
		// Leave holePunchGeneration unadvanced when a transient error triggered
		// backoff so the next flush after backoff retries this generation.
		c.holePunchGeneration = authority
	}
	return err
}

// punchDurableFreeExtentsLocked releases physical blocks for free extents only
// after the corresponding root is durable and the recovery journal has been
// recycled. The caller holds writer. Hole punching never edits reusable,
// retirementAbsorbed, the reclaimer, or the durable free log: it changes only
// filesystem allocation beneath byte ranges every possible reader/root has
// already proved dead.
func (c *Table) punchDurableFreeExtentsLocked() error {
	_, err := c.punchDurableFreeExtentsBatchLocked()
	return err
}

type holePunchBatch struct {
	state            *fileStoreState
	ranges           []storeio.FreeExtent
	limit            int
	reusableCursor   uint64
	pendingCursor    storeio.PunchableExtentCursor
	absorbedCursor   uint64
	source           int
	current          uint64
	fallback         uint64
	candidateRanges  [fileStoreHolePunchCandidateRuns][2]int
	candidateSources [fileStoreHolePunchCandidateRuns]uint8
	sourceCandidates [fileStoreHolePunchSourceCount]int
	completed        [fileStoreHolePunchCandidateWindow]bool
	sourceActive     [fileStoreHolePunchSourceCount]bool
	activeCount      int
	candidateCount   int
	sourceByteBudget [fileStoreHolePunchSourceCount]uint64
	physical         [fileStoreHolePunchCandidateRuns]storeio.FreeExtent
	deferred         [fileStoreHolePunchCandidateRuns]bool
	partialCandidate [fileStoreHolePunchCandidateRuns]bool
	partialFinishes  [fileStoreHolePunchCandidateRuns]bool
	partialProgress  [fileStoreHolePunchCandidateRuns]uint64
	attempted        [fileStoreHolePunchCandidateRuns]bool
	sourceResolved   [fileStoreHolePunchSourceCount]int
	selected         int
	selectedBytes    uint64
}

func (c *Table) prepareHolePunchBatchLocked() (state *fileStoreState, current, fallback uint64, ready bool, err error) {
	if c == nil || c.file == nil || c.committer == nil || c.reclaimer == nil ||
		c.holePunchDisabled || c.holePunchInBackoff() ||
		c.syncDeferral.Deferred() ||
		(cap(c.freeImageScratch) == 0 && c.freeImageScratchCapacity == 0) {
		return nil, 0, 0, false, nil
	}
	if c.freeImageScratchInUse {
		return nil, 0, 0, false, fmt.Errorf(
			"%w: hole punch raced free-image planner",
			storeio.ErrFreeLogCorrupt,
		)
	}
	if len(c.reusable) == 0 && c.reclaimer.PendingCount() == 0 &&
		len(c.retirementAbsorbed) == 0 {
		return nil, 0, 0, false, nil
	}
	if cap(c.freeImageScratch) < fileStoreHolePunchCandidateWindow &&
		c.freeImageScratchCapacity > 0 {
		if err := c.ensureFreeScratchCapacityLocked(
			0, fileStoreHolePunchCandidateWindow,
		); err != nil {
			return nil, 0, 0, false, err
		}
	}

	// durableState is promoted by the private persistence worker without taking
	// writer. Sample it, the committer roots, and journal authority under the same
	// gate used by that callback; the generation returned from this function is
	// therefore exactly the generation whose safety floor the planner used.
	c.snapshotGate.Lock()
	state = c.durableState.Load()
	if state == nil || state.root.Generation == 0 {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	current = c.committer.DurableGeneration()
	fallback = c.effectiveRecoveryFloor(state.root.Generation)
	if current == 0 || fallback == 0 || state.root.Generation < current {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	// recycleRecoveryJournalLocked can deliberately retain a newer carried
	// suffix while an older physical cut drains. A nil return in that case is a
	// safe recycle no-op, not authority to deallocate beneath replay. Wait for a
	// later physical root whose successful recycle covers this exact watermark.
	if c.journalEnabled() && c.journal.BaseGeneration() < current {
		c.snapshotGate.Unlock()
		return nil, 0, 0, false, nil
	}
	return state, current, fallback, true, nil
}

func (c *Table) probeHolePunchSources(b *holePunchBatch) {
	// Probe one identity per source before partitioning the fixed discovery
	// budget. Equal fixed thirds strand two thirds of the work whenever pending
	// and absorbed are empty, which lets the reusable sweep fall behind sustained
	// churn even though the foreground bound has ample room. Three fixed probes
	// keep the decision bounded; the full 1,024-identity/64-run budget is then
	// divided only among sources that currently have work.
	for turn := 0; turn < fileStoreHolePunchSourceCount; turn++ {
		candidateSource := (b.source + turn) % fileStoreHolePunchSourceCount
		var probe [1]storeio.FreeExtent
		switch candidateSource {
		case 0:
			copied, next := appendHolePunchOffsetWindow(
				probe[:0], c.reusable, b.reusableCursor, 1,
			)
			b.sourceActive[candidateSource] = len(copied) != 0
			if !b.sourceActive[candidateSource] {
				b.reusableCursor = next
			}
		case 1:
			copied, next, _ := c.reclaimer.AppendPunchableAfter(
				probe[:0], b.current, b.fallback, b.pendingCursor, 1,
			)
			b.sourceActive[candidateSource] = len(copied) != 0
			if !b.sourceActive[candidateSource] {
				b.pendingCursor = next
			}
		case 2:
			copied, next := appendHolePunchIndexWindow(
				probe[:0], c.retirementAbsorbed, b.absorbedCursor, 1,
			)
			b.sourceActive[candidateSource] = len(copied) != 0
			if !b.sourceActive[candidateSource] {
				b.absorbedCursor = next
			}
		}
		if b.sourceActive[candidateSource] {
			b.activeCount++
		}
	}
}

func (c *Table) appendHolePunchSource(
	b *holePunchBatch, candidateSource, identityLimit, rangeLimit int,
) (identities, candidateRuns int, done bool) {
	if identityLimit <= 0 || rangeLimit <= 0 {
		return 0, 0, false
	}
	before := len(b.ranges)
	switch candidateSource {
	case 0:
		beforeCursor := b.reusableCursor
		b.ranges, b.reusableCursor = appendHolePunchOffsetWindow(
			b.ranges, c.reusable, b.reusableCursor, identityLimit,
		)
		done = b.reusableCursor == fileStoreHolePunchOffsetSweepDone
		for rank := before; rank < len(b.ranges); rank++ {
			b.completed[rank] = c.holePunchCompleted(b.ranges[rank])
		}
		kept, _ := fileStoreHolePunchCandidatePrefix(
			b.ranges[before:], b.completed[before:len(b.ranges)], rangeLimit,
		)
		if kept < len(b.ranges)-before {
			b.ranges = b.ranges[:before]
			b.reusableCursor = beforeCursor
			b.ranges, b.reusableCursor = appendHolePunchOffsetWindow(
				b.ranges, c.reusable, b.reusableCursor, kept,
			)
			for rank := before; rank < len(b.ranges); rank++ {
				b.completed[rank] = c.holePunchCompleted(b.ranges[rank])
			}
			done = false
		}
	case 1:
		beforeCursor := b.pendingCursor
		b.ranges, b.pendingCursor, done = c.reclaimer.AppendPunchableAfter(
			b.ranges, b.current, b.fallback, b.pendingCursor, identityLimit,
		)
		for rank := before; rank < len(b.ranges); rank++ {
			b.completed[rank] = c.holePunchCompleted(b.ranges[rank])
		}
		kept, _ := fileStoreHolePunchCandidatePrefix(
			b.ranges[before:], b.completed[before:len(b.ranges)], rangeLimit,
		)
		if kept < len(b.ranges)-before {
			b.ranges = b.ranges[:before]
			b.pendingCursor = beforeCursor
			b.ranges, b.pendingCursor, _ = c.reclaimer.AppendPunchableAfter(
				b.ranges, b.current, b.fallback, b.pendingCursor, kept,
			)
			for rank := before; rank < len(b.ranges); rank++ {
				b.completed[rank] = c.holePunchCompleted(b.ranges[rank])
			}
			done = false
		}
	case 2:
		beforeCursor := b.absorbedCursor
		b.ranges, b.absorbedCursor = appendHolePunchIndexWindow(
			b.ranges, c.retirementAbsorbed, b.absorbedCursor, identityLimit,
		)
		done = b.absorbedCursor >= uint64(len(c.retirementAbsorbed))
		for rank := before; rank < len(b.ranges); rank++ {
			b.completed[rank] = c.holePunchCompleted(b.ranges[rank])
		}
		kept, _ := fileStoreHolePunchCandidatePrefix(
			b.ranges[before:], b.completed[before:len(b.ranges)], rangeLimit,
		)
		if kept < len(b.ranges)-before {
			b.ranges = b.ranges[:before+kept]
			b.absorbedCursor = beforeCursor + uint64(kept)
			done = false
		}
	}
	identities = len(b.ranges) - before
	candidateRuns = recordHolePunchCandidateRuns(b, candidateSource, before)
	return identities, candidateRuns, done
}

func recordHolePunchCandidateRuns(
	b *holePunchBatch, candidateSource, before int,
) int {
	candidateRuns := 0
	first, previous := -1, -1
	runBytes := uint64(0)
	for rank := before; rank <= len(b.ranges); rank++ {
		if rank != len(b.ranges) && b.completed[rank] {
			if first >= 0 {
				b.candidateRanges[b.candidateCount] = [2]int{first, rank}
				b.candidateSources[b.candidateCount] = uint8(candidateSource)
				b.candidateCount++
				candidateRuns++
				b.sourceCandidates[candidateSource]++
				first = -1
			}
			previous = -1
			runBytes = 0
			continue
		}
		if rank != len(b.ranges) && first < 0 {
			first, previous = rank, rank
			runBytes = b.ranges[rank].Length
			continue
		}
		if rank != len(b.ranges) && previous >= 0 &&
			fileStoreHolePunchRunContinues(
				b.ranges[previous], b.ranges[rank], runBytes,
			) {
			previous = rank
			runBytes += b.ranges[rank].Length
			continue
		}
		if first >= 0 {
			b.candidateRanges[b.candidateCount] = [2]int{first, rank}
			b.candidateSources[b.candidateCount] = uint8(candidateSource)
			b.candidateCount++
			candidateRuns++
			b.sourceCandidates[candidateSource]++
		}
		if rank != len(b.ranges) {
			first, previous = rank, rank
			runBytes = b.ranges[rank].Length
		}
	}
	return candidateRuns
}

func (c *Table) discoverHolePunchCandidates(b *holePunchBatch) {
	c.probeHolePunchSources(b)
	// Give every active source an equal first share. If one source exhausts its
	// window early, repeat with the unused identities/runs divided among the
	// survivors. The fixed three-round cap keeps mixed contiguous/fragmented
	// source shapes from turning quota redistribution into a long control loop;
	// any residual budget waits for the next physical generation. Global copy and
	// run totals never exceed the original fixed bounds.
	remainingIdentities := b.limit
	remainingRuns := fileStoreHolePunchCandidateRuns
	for round := 0; round < fileStoreHolePunchSourceCount &&
		b.activeCount != 0 && remainingIdentities != 0 && remainingRuns != 0; round++ {
		roundActive := b.activeCount
		roundIdentities := remainingIdentities
		roundRuns := remainingRuns
		activeRank := 0
		progress := false
		for turn := 0; turn < fileStoreHolePunchSourceCount; turn++ {
			candidateSource := (b.source + turn) % fileStoreHolePunchSourceCount
			if !b.sourceActive[candidateSource] {
				continue
			}
			identityShare := roundIdentities / roundActive
			if activeRank < roundIdentities%roundActive {
				identityShare++
			}
			runShare := roundRuns / roundActive
			if activeRank < roundRuns%roundActive {
				runShare++
			}
			activeRank++
			identities, runs, done := c.appendHolePunchSource(
				b, candidateSource, identityShare, runShare,
			)
			remainingIdentities -= identities
			remainingRuns -= runs
			progress = progress || identities != 0 || runs != 0
			if done {
				b.sourceActive[candidateSource] = false
				b.activeCount--
			}
		}
		if !progress {
			break
		}
	}
	if c.holePunchCandidateFenced != nil {
		c.holePunchCandidateFenced()
	}
}

func (c *Table) refreshHolePunchCompletions(b *holePunchBatch) {
	var retained [fileStoreHolePunchCandidateWindow]storeio.FreeExtent
	retainedCount := 0
	for rank := range len(b.ranges) {
		if b.completed[rank] {
			retained[retainedCount] = b.ranges[rank]
			retainedCount++
		}
	}
	clear(c.holePunchCompletions[:])
	c.holePunchCompletionVictim = 0
	for rank := range retainedCount {
		c.rememberHolePunchCompletion(retained[rank])
	}
}

func (c *Table) validateAndCoalesceHolePunchRuns(
	b *holePunchBatch, dataStart, pageSize uint64,
) error {
	logicalFileEnd := b.state.fileEnd
	if logical := c.state.Load(); logical != nil &&
		logical.root.Generation >= b.state.root.Generation {
		logicalFileEnd = max(logicalFileEnd, logical.fileEnd)
	}
	for candidate := 0; candidate < b.candidateCount; candidate++ {
		first, last := b.candidateRanges[candidate][0], b.candidateRanges[candidate][1]
		for rank := first; rank < last; rank++ {
			validationFileEnd := b.state.fileEnd
			if b.candidateSources[candidate] != 1 {
				validationFileEnd = logicalFileEnd
			}
			if err := validateFileStoreHolePunchExtent(
				b.ranges[rank], dataStart, pageSize, validationFileEnd,
			); err != nil {
				return err
			}
			if b.ranges[rank].Offset+b.ranges[rank].Length > b.state.fileEnd {
				// Reusable and exact-absorbed sources can legitimately contain
				// logical future-root debt. Keep their source window pinned and
				// continue reclaiming independent in-root sources. Pending reached
				// here only through the strict physical/fallback floor above, so its
				// out-of-root form was rejected by validation.
				b.deferred[candidate] = true
			}
		}
		extent := b.ranges[first]
		end := extent.Offset + extent.Length
		for rank := first + 1; rank < last; rank++ {
			next := b.ranges[rank]
			if next.Offset != end {
				return fmt.Errorf(
					"%w: non-adjacent hole-punch range %+v after end %d",
					storeio.ErrFreeLogCorrupt, next, end,
				)
			}
			end += next.Length
			extent.RetiredGeneration = max(
				extent.RetiredGeneration, next.RetiredGeneration,
			)
		}
		extent.Length = end - extent.Offset
		b.physical[candidate] = extent
	}
	// The three candidate sources are disjoint by allocator construction. Check
	// that invariant before the first destructive syscall rather than letting a
	// bookkeeping bug turn the fixed budget into overlapping duplicate work.
	for i := 0; i < b.candidateCount; i++ {
		iEnd := b.physical[i].Offset + b.physical[i].Length
		for j := 0; j < i; j++ {
			jEnd := b.physical[j].Offset + b.physical[j].Length
			if b.physical[i].Offset < jEnd && b.physical[j].Offset < iEnd {
				return fmt.Errorf(
					"%w: overlapping hole-punch candidates %+v and %+v",
					storeio.ErrFreeLogCorrupt, b.physical[j], b.physical[i],
				)
			}
		}
	}
	return nil
}

func (c *Table) planHolePunchBudgetsAndPartials(
	b *holePunchBatch, pageSize uint64,
) error {
	var activeSources [fileStoreHolePunchSourceCount]bool
	spendActiveCount := 0
	for candidate := 0; candidate < b.candidateCount; candidate++ {
		sourceIndex := int(b.candidateSources[candidate])
		if !b.deferred[candidate] && !activeSources[sourceIndex] {
			activeSources[sourceIndex] = true
			spendActiveCount++
		}
	}
	if spendActiveCount != 0 {
		budgetPages := fileStoreHolePunchSelectedBytes / pageSize
		activeRank := 0
		for turn := 0; turn < fileStoreHolePunchSourceCount; turn++ {
			candidateSource := (b.source + turn) % fileStoreHolePunchSourceCount
			if !activeSources[candidateSource] {
				continue
			}
			pages := budgetPages / uint64(spendActiveCount)
			if uint64(activeRank) < budgetPages%uint64(spendActiveCount) {
				pages++
			}
			b.sourceByteBudget[candidateSource] = pages * pageSize
			activeRank++
		}
	}
	// A source can expose more than one oversized identity in its fair window,
	// but one retained partial is enough: advance the existing partial when it is
	// present, otherwise the first oversized identity. Other identities stay
	// unresolved at the same exact source cursor.
	activeOversize := [fileStoreHolePunchSourceCount]int{-1, -1, -1}
	firstOversize := [fileStoreHolePunchSourceCount]int{-1, -1, -1}
	for candidate := 0; candidate < b.candidateCount; candidate++ {
		sourceIndex := int(b.candidateSources[candidate])
		if b.deferred[candidate] ||
			b.physical[candidate].Length <= b.sourceByteBudget[sourceIndex] {
			continue
		}
		first, last := b.candidateRanges[candidate][0], b.candidateRanges[candidate][1]
		if last != first+1 {
			return fmt.Errorf(
				"%w: oversized coalesced hole-punch candidate %+v",
				storeio.ErrFreeLogCorrupt, b.physical[candidate],
			)
		}
		if firstOversize[sourceIndex] < 0 {
			firstOversize[sourceIndex] = candidate
		}
		partial := c.holePunchPartials[sourceIndex]
		if partial.completed != 0 && partial.extent == b.ranges[first] {
			activeOversize[sourceIndex] = candidate
		}
	}
	for sourceIndex := range fileStoreHolePunchSourceCount {
		if activeOversize[sourceIndex] < 0 {
			activeOversize[sourceIndex] = firstOversize[sourceIndex]
		}
	}
	for candidate := 0; candidate < b.candidateCount; candidate++ {
		sourceIndex := int(b.candidateSources[candidate])
		if b.physical[candidate].Length <= b.sourceByteBudget[sourceIndex] {
			continue
		}
		if candidate != activeOversize[sourceIndex] {
			b.deferred[candidate] = true
			continue
		}
		parent := b.ranges[b.candidateRanges[candidate][0]]
		progress := uint64(0)
		partial := c.holePunchPartials[sourceIndex]
		if partial.extent == parent && partial.completed < parent.Length {
			progress = partial.completed
		}
		chunk := min(parent.Length-progress, b.sourceByteBudget[sourceIndex])
		b.physical[candidate] = storeio.FreeExtent{
			Offset:            parent.Offset + progress,
			Length:            chunk,
			RetiredGeneration: parent.RetiredGeneration,
		}
		b.partialCandidate[candidate] = true
		b.partialProgress[candidate] = progress
		b.partialFinishes[candidate] = progress+chunk == parent.Length
	}
	sortHolePunchCandidatesDescending(b)
	return nil
}

func sortHolePunchCandidatesDescending(b *holePunchBatch) {
	// Put the largest ranges first without allocating. CandidateCount is fixed
	// above, so this bounded selection sort is cheaper than maintaining another
	// heap in the reader-fenced discovery pass.
	for left := 0; left < b.candidateCount; left++ {
		largest := left
		for right := left + 1; right < b.candidateCount; right++ {
			if b.physical[right].Length > b.physical[largest].Length {
				largest = right
			}
		}
		b.physical[left], b.physical[largest] = b.physical[largest], b.physical[left]
		b.candidateRanges[left], b.candidateRanges[largest] =
			b.candidateRanges[largest], b.candidateRanges[left]
		b.candidateSources[left], b.candidateSources[largest] =
			b.candidateSources[largest], b.candidateSources[left]
		b.deferred[left], b.deferred[largest] = b.deferred[largest], b.deferred[left]
		b.partialCandidate[left], b.partialCandidate[largest] =
			b.partialCandidate[largest], b.partialCandidate[left]
		b.partialFinishes[left], b.partialFinishes[largest] =
			b.partialFinishes[largest], b.partialFinishes[left]
		b.partialProgress[left], b.partialProgress[largest] =
			b.partialProgress[largest], b.partialProgress[left]
	}
}

func (c *Table) selectAndPunchHolePunchCandidate(b *holePunchBatch, candidate int) bool {
	extent := b.physical[candidate]
	first, last := b.candidateRanges[candidate][0], b.candidateRanges[candidate][1]
	if b.attempted[candidate] || b.deferred[candidate] ||
		b.selected == fileStoreHolePunchSelectedCalls ||
		extent.Length > fileStoreHolePunchSelectedBytes-b.selectedBytes {
		return true
	}
	b.attempted[candidate] = true
	constituents := b.ranges[first:last]
	if b.partialCandidate[candidate] {
		constituents = nil
	}
	if !c.punchFileStoreConstituents(extent, constituents) {
		return false
	}
	b.selected++
	b.selectedBytes += extent.Length
	sourceIndex := int(b.candidateSources[candidate])
	if !b.partialCandidate[candidate] {
		b.sourceResolved[sourceIndex]++
		return true
	}
	parent := b.ranges[first]
	if b.partialFinishes[candidate] {
		c.rememberHolePunchCompletion(parent)
		c.holePunchPartials[sourceIndex] = fileStoreHolePunchPartial{}
		b.sourceResolved[sourceIndex]++
		return true
	}
	c.holePunchPartials[sourceIndex] = fileStoreHolePunchPartial{
		extent: parent, completed: b.partialProgress[candidate] + extent.Length,
	}
	return true
}

func (c *Table) executeHolePunchBatch(b *holePunchBatch) bool {
	// Reserve one call and the fair byte share for every active source before
	// redistributing spare work by descending range size.
	for turn := 0; turn < fileStoreHolePunchSourceCount; turn++ {
		candidateSource := (b.source + turn) % fileStoreHolePunchSourceCount
		for candidate := 0; candidate < b.candidateCount; candidate++ {
			if int(b.candidateSources[candidate]) != candidateSource ||
				b.deferred[candidate] ||
				b.physical[candidate].Length > b.sourceByteBudget[candidateSource] {
				continue
			}
			if !c.selectAndPunchHolePunchCandidate(b, candidate) {
				return false
			}
			break
		}
	}
	for candidate := 0; candidate < b.candidateCount; candidate++ {
		if !c.selectAndPunchHolePunchCandidate(b, candidate) {
			return false
		}
	}
	return true
}

func (c *Table) finalizeHolePunchCursors(b *holePunchBatch) {
	allResolved := true
	for sourceIndex := range fileStoreHolePunchSourceCount {
		if b.sourceResolved[sourceIndex] != b.sourceCandidates[sourceIndex] {
			allResolved = false
			continue
		}
		switch sourceIndex {
		case 0:
			c.holePunchReusableCursor = b.reusableCursor
		case 1:
			c.holePunchPendingCursor = b.pendingCursor
		case 2:
			c.holePunchAbsorbedCursor = b.absorbedCursor
		}
	}
	c.holePunchCandidateSource = uint8(
		(b.source + 1) % fileStoreHolePunchSourceCount,
	)
	if allResolved {
		clear(c.holePunchCompletions[:])
		c.holePunchCompletionVictim = 0
	}
}

// punchDurableFreeExtentsBatchLocked does nothing while DeferSyncs is in
// effect. Neither fence it must follow has been issued then, and the load that
// deferred them reuses the freed extents it would punch, so the punch would
// only be paid for twice. The pass returns authority zero, so the first
// physical generation after ResumeSyncs runs it as usual.
func (c *Table) punchDurableFreeExtentsBatchLocked() (uint64, error) {
	state, current, fallback, ready, err := c.prepareHolePunchBatchLocked()
	if err != nil || !ready {
		return 0, err
	}

	c.beginReaderFence()
	readerFenceHeld := true
	defer func() {
		if readerFenceHeld {
			c.endReaderFence()
			c.snapshotGate.Unlock()
		}
	}()

	var batch holePunchBatch
	batch.state = state
	batch.ranges = c.freeImageScratch[:0]
	defer func() {
		clear(batch.ranges)
		c.freeImageScratch = c.freeImageScratch[:0]
	}()
	batch.limit = min(cap(batch.ranges), fileStoreHolePunchCandidateWindow)
	batch.reusableCursor = c.holePunchReusableCursor
	batch.pendingCursor = c.holePunchPendingCursor
	batch.absorbedCursor = c.holePunchAbsorbedCursor
	batch.source = int(c.holePunchCandidateSource % fileStoreHolePunchSourceCount)
	batch.current = current
	batch.fallback = fallback

	c.discoverHolePunchCandidates(&batch)
	// The exact reader/recovery floors have now been sampled and the bounded
	// candidate values copied while new readers were diverted. The caller still
	// holds writer, so no allocator can reuse those extents; a reader admitted
	// after this point can select only the unchanged current root and therefore
	// cannot address them. Release the reader fence before validation and, most
	// importantly, before any filesystem deallocation syscall.
	readerFenceHeld = false
	c.endReaderFence()
	c.snapshotGate.Unlock()

	c.refreshHolePunchCompletions(&batch)
	if len(batch.ranges) == 0 || batch.candidateCount == 0 {
		c.holePunchReusableCursor = batch.reusableCursor
		c.holePunchPendingCursor = batch.pendingCursor
		c.holePunchAbsorbedCursor = batch.absorbedCursor
		c.holePunchCandidateSource = uint8(
			(batch.source + 1) % fileStoreHolePunchSourceCount,
		)
		if len(batch.ranges) != 0 {
			clear(c.holePunchCompletions[:])
		}
		return current, nil
	}

	layout, err := storeio.MutableStoreLayout(state.root.PageSize)
	if err != nil {
		return current, err
	}
	pageSize := uint64(state.root.PageSize)
	if err := c.validateAndCoalesceHolePunchRuns(&batch, layout.DataStart, pageSize); err != nil {
		return current, err
	}
	if err := c.planHolePunchBudgetsAndPartials(&batch, pageSize); err != nil {
		return current, err
	}
	if !c.executeHolePunchBatch(&batch) {
		return current, nil
	}
	c.finalizeHolePunchCursors(&batch)
	return current, nil
}

func validateFileStoreHolePunchExtent(
	extent storeio.FreeExtent,
	dataStart, pageSize, fileEnd uint64,
) error {
	if extent.Offset < dataStart || extent.Length == 0 ||
		extent.RetiredGeneration == 0 ||
		extent.Offset%pageSize != 0 || extent.Length%pageSize != 0 ||
		extent.Offset > math.MaxInt64 || extent.Length > math.MaxInt64 ||
		extent.Offset > ^uint64(0)-extent.Length {
		return fmt.Errorf(
			"%w: invalid hole-punch extent %+v",
			storeio.ErrFreeLogCorrupt, extent,
		)
	}
	end := extent.Offset + extent.Length
	if end > fileEnd || end > math.MaxInt64 {
		return fmt.Errorf(
			"%w: out-of-bounds hole-punch extent %+v fileEnd=%d",
			storeio.ErrFreeLogCorrupt, extent, fileEnd,
		)
	}
	return nil
}

// punchFileStoreExtent performs at most one successful deallocation operation
// for one durable free identity.
// Completion tracking is only an idempotence optimization: the exact source
// cursor advances after either a cache hit or a success, so eviction cannot
// affect convergence. Any optional platform failure disables this optimization
// for the process instead of repeatedly taxing later foreground boundaries.
func (c *Table) punchFileStoreExtent(extent storeio.FreeExtent) bool {
	if c != nil && c.holePunchCompleted(extent) {
		return true
	}
	constituents := [1]storeio.FreeExtent{extent}
	return c.punchFileStoreConstituents(extent, constituents[:])
}

// punchFileStoreConstituents deallocates one adjacent physical union, then and
// only then records every exact source identity it covered. Recording the
// synthetic union would be wrong: reusing one constituent and re-retiring it at
// a newer generation must make that constituent visible again.
func (c *Table) punchFileStoreConstituents(
	extent storeio.FreeExtent, constituents []storeio.FreeExtent,
) bool {
	if c == nil || c.holePunchDisabled || c.holePunchInBackoff() {
		return false
	}
	punch := c.holePunch
	if punch == nil {
		punch = punchFileStoreHole
	}
	supported, punchErr := punch(c.file, extent.Offset, extent.Length)
	if !supported {
		c.holePunchDisabled = true
		c.holePunchUnsupported.Add(1)
		c.holePunchSkippedRanges.Add(1)
		return false
	}
	if punchErr != nil {
		c.holePunchErrors.Add(1)
		c.holePunchSkippedRanges.Add(1)
		c.recordHolePunchTransientError()
		return false
	}
	c.holePunchConsecutiveErrors = 0
	c.holePunchBackoffUntil = time.Time{}
	c.holePunchRanges.Add(1)
	c.holePunchBytes.Add(extent.Length)
	for _, constituent := range constituents {
		c.rememberHolePunchCompletion(constituent)
	}
	return true
}
