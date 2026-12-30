package durable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

var nextTableSnapshotOrder atomic.Uint64

func (c *Table) snapshotOrderID() uint64 {
	if id := c.snapshotOrder.Load(); id != 0 {
		return id
	}
	id := nextTableSnapshotOrder.Add(1)
	if c.snapshotOrder.CompareAndSwap(0, id) {
		return id
	}
	return c.snapshotOrder.Load()
}

func cmpTableSnapshotOrder(a, b *Table) int {
	left, right := a.snapshotOrder.Load(), b.snapshotOrder.Load()
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	default:
		return 0
	}
}

func sortTableSnapshotOrder(collections []*Table) {
	for _, collection := range collections {
		collection.snapshotOrderID()
	}
	slices.SortFunc(collections, cmpTableSnapshotOrder)
}

func sortNamedTableSnapshotOrder(ordered []NamedTable) {
	for i := range ordered {
		ordered[i].Table.snapshotOrderID()
	}
	slices.SortFunc(ordered, func(a, b NamedTable) int {
		return cmpTableSnapshotOrder(a.Table, b.Table)
	})
}

// snapshotCutHold is the writer-and-gate hold seized across a no-skew database
// cut. It records how much of the cut [seizeSnapshotCut] acquired so [release]
// can undo exactly that much in LIFO order, whether the cut completed or a
// materialize aborted it midway.
type snapshotCutHold struct {
	order   []*Table
	gates   int
	writers int
}

// seizeSnapshotCut holds the cut over tables given in a total lock order.
// It is the shared acquisition both database-cut entry points use:
// [Database.SnapshotInto] over its process-global snapshotOrder, and
// [SnapshotTables] over the same handle order derived from caller-owned
// tables. Using one order everywhere is what lets overlapping catalogs that
// name the same handles differently avoid choosing opposite lock orders.
//
// It locks every writer first, then walks the tables a second time,
// materializing each deferred primary lane under its writer and immediately
// taking that table's read publication gate. The materialize and the read
// gate interleave per table, and that interleave is the whole correctness
// of the cut: materializePrimaryParentsLocked publishes under the table's
// snapshotGate WRITE side, so if every materialize ran before any read gate, a
// capture that blocked materializing some member — contending an in-flight
// committer-callback promotion that takes the gate WITHOUT the writer lock —
// would wait there holding no gates, leaving every other member free to publish
// behind its back and skew the cut. Taking member X's read gate before
// materializing member X+1 means the capture already holds every earlier
// member's gate the instant it can block. That is exactly what
// TestDurableDatabaseSnapshotHoldsEveryGateAtOnce and
// TestSnapshotTablesHoldsEveryPublicationGate assert.
//
// By return every writer and every read gate is held; the caller pins each
// member with the whole cut seized, then calls release. Deadlock freedom: a
// blocked acquisition here waits only on an in-flight gate writer (a
// committer-callback promotion) that runs to completion without the writer lock
// or any gate this hold owns, so ordered acquisition over the fixed member set
// cannot cycle. On a materialize error the partial hold is released and the
// error returned.
func seizeSnapshotCut(order []*Table) (snapshotCutHold, error) {
	return seizeSnapshotCutContext(nil, order)
}

// seizeSnapshotCutContext acquires writer + snapshotGate across order,
// checking ctx between steps when ctx != nil.
func seizeSnapshotCutContext(
	ctx context.Context, order []*Table,
) (snapshotCutHold, error) {
	hold := snapshotCutHold{order: order}
	fail := func(err error) (snapshotCutHold, error) {
		hold.release()
		return snapshotCutHold{}, err
	}
	checkCtx := func() error { return snapshotCaptureContextErr(ctx) }
	for _, collection := range order {
		if err := checkCtx(); err != nil {
			return fail(err)
		}
		collection.writer.Lock()
		hold.writers++
		if err := checkCtx(); err != nil {
			return fail(err)
		}
	}
	for _, collection := range order {
		if err := checkCtx(); err != nil {
			return fail(err)
		}
		if collection.closed {
			return fail(ErrClosed)
		}
		if collection.deferredCanonicalLane() &&
			collection.primaryRouter.Load() != nil &&
			(len(collection.primaryPendingParents) != 0 ||
				collection.overlay().hasPending()) {
			if err := collection.materializePrimaryParentsLocked(primaryMaterializationSnapshot); err != nil {
				return fail(err)
			}
		}
		if err := checkCtx(); err != nil {
			return fail(err)
		}
		collection.snapshotGate.RLock()
		hold.gates++
		if err := checkCtx(); err != nil {
			return fail(err)
		}
	}
	return hold, nil
}

// seizeSnapshotCutWithRetry acquires the cut over order, retrying once after
// checkpointing a shared checkpoint group when ErrCheckpointGroupPressure fires.
func seizeSnapshotCutWithRetry(
	ctx context.Context, order []*Table,
) (snapshotCutHold, error) {
	hold, err := seizeSnapshotCutContext(ctx, order)
	if errors.Is(err, ErrCheckpointGroupPressure) {
		if group := commonCheckpointGroup(order); group != nil {
			if checkpointErr := group.Checkpoint(); checkpointErr != nil {
				return snapshotCutHold{}, errors.Join(err, checkpointErr)
			}
			hold, err = seizeSnapshotCutContext(ctx, order)
		}
	}
	return hold, err
}

func snapshotCaptureContextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// release undoes the hold in LIFO order — read gates first, then writers — over
// exactly the prefix that was acquired. Releasing the gates before the writers
// keeps a reclaimer waiting on a gate from proceeding until no writer this cut
// held could still be mid-publish.
func (h snapshotCutHold) release() {
	for i := h.gates - 1; i >= 0; i-- {
		h.order[i].snapshotGate.RUnlock()
	}
	for i := h.writers - 1; i >= 0; i-- {
		h.order[i].writer.Unlock()
	}
}

func commonCheckpointGroup(collections []*Table) *CheckpointGroup {
	var group *CheckpointGroup
	for _, collection := range collections {
		if collection == nil {
			continue
		}
		current := collection.checkpointGroup.Load()
		if current == nil {
			return nil
		}
		if group == nil {
			group = current
			continue
		}
		if group != current {
			return nil
		}
	}
	return group
}

func duplicateTableNames(
	ordered []NamedTable, collection *Table,
) (first, second string) {
	for i := range ordered {
		if ordered[i].Table != collection {
			continue
		}
		if first == "" {
			first = ordered[i].Name
			continue
		}
		return first, ordered[i].Name
	}
	return first, second
}

func (s *DatabaseSnapshot) prepareSnapshotEntries(
	count int,
) []databaseSnapshotEntry {
	if len(s.storage) < count {
		s.storage = slices.Grow(s.storage, count-len(s.storage))
		s.storage = s.storage[:count]
	}
	return s.storage[:count]
}

func (s *DatabaseSnapshot) clearSnapshotTableScratch() {
	clear(s.ordered)
	s.ordered = s.ordered[:0]
	clear(s.gateOrder)
	s.gateOrder = s.gateOrder[:0]
}

func closeDatabaseSnapshotEntries(entries []databaseSnapshotEntry) error {
	var first error
	for i := range entries {
		if entries[i].snapshot != nil {
			if err := entries[i].snapshot.Close(); err != nil && first == nil {
				first = err
			}
		}
		entries[i].snapshot = nil
	}
	return first
}

// snapshotGateHeld acquires a generation lease with the caller already holding
// the table's publication gate on its read side.
//
// It exists so a multi-table capture can hold every gate across every
// lease acquisition. [Table.Snapshot] cannot be reused for that: it takes
// and releases the gate itself, and releasing between two tables is
// precisely the window that makes two independent snapshots skew.
func (c *Table) snapshotGateHeld() (*Snapshot, error) {
	if c == nil {
		return nil, ErrClosed
	}
	snapshot := new(Snapshot)
	if err := c.snapshotGateHeldFreshInto(snapshot); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// snapshotGateHeldInto is snapshotGateHeld using reusable caller-owned
// Snapshot storage. The caller holds the table's publication gate and
// writer lock as part of a multi-table cut.
func (c *Table) snapshotGateHeldInto(snapshot *Snapshot) error {
	if c == nil {
		return ErrClosed
	}
	if snapshot == nil {
		return fmt.Errorf("vibedb: snapshot capture requires non-nil storage")
	}
	if err := snapshot.Close(); err != nil {
		return err
	}
	snapshot.once = sync.Once{}
	snapshot.tinClosed.Store(false)
	return c.snapshotGateHeldFreshInto(snapshot)
}

// snapshotGateHeldFreshInto binds unowned storage. The caller has already
// validated/reset the destination and holds the publication gate.
func (c *Table) snapshotGateHeldFreshInto(snapshot *Snapshot) error {
	state, stateErr := c.readerFileState()
	if stateErr != nil {
		if c.leases.Closing() {
			return ErrClosed
		}
		return stateErr
	}
	// The catalog and epoch pointer must come from one publication generation,
	// exactly as in pinSnapshot. Online CREATE INDEX replaces both under
	// snapshotGate, so a database-wide capture cannot read either later.
	indexes := c.options.indexes
	indexNameIDs := c.options.indexNameIDs
	indexDefinitions := c.snapshotIndexDefinitions()
	epoch := c.primaryEpoch
	primaryRouter := c.primaryRouter.Load()
	lease, err := c.leases.Acquire(state.retentionGeneration())
	if err != nil {
		return publicReaderLeaseError(err)
	}
	snapshot.collection = c
	snapshot.state = state
	snapshot.primaryRouter = primaryRouter
	snapshot.indexes = indexes
	snapshot.indexNameIDs = indexNameIDs
	snapshot.indexDefinitions = indexDefinitions
	snapshot.epoch = epoch
	snapshot.lease = lease
	return nil
}

// validateSnapshotTables sorts ordered by table name, verifies non-empty unique
// names, populates gateOrder with non-nil handles sorted in global snapshot
// order, and rejects any handle registered under two names.
func validateSnapshotTables(
	ctx context.Context, ordered []NamedTable, gateOrder []*Table,
) ([]*Table, error) {
	slices.SortFunc(ordered, func(a, b NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	if err := snapshotCaptureContextErr(ctx); err != nil {
		return gateOrder, err
	}
	gateOrder = slices.Grow(gateOrder[:0], len(ordered))
	for i := range ordered {
		entry := &ordered[i]
		if entry.Name == "" {
			return gateOrder, ErrTableName
		}
		if i != 0 && ordered[i-1].Name == entry.Name {
			return gateOrder, ErrTableExists
		}
		if entry.Table != nil {
			gateOrder = append(gateOrder, entry.Table)
		}
		if err := snapshotCaptureContextErr(ctx); err != nil {
			return gateOrder, err
		}
	}
	sortTableSnapshotOrder(gateOrder)
	if err := snapshotCaptureContextErr(ctx); err != nil {
		return gateOrder, err
	}
	for i := 1; i < len(gateOrder); i++ {
		if gateOrder[i-1] != gateOrder[i] {
			continue
		}
		first, second := duplicateTableNames(ordered, gateOrder[i])
		return gateOrder, fmt.Errorf(
			"vibedb: one durable table cannot be cataloged as both %q and %q",
			first, second,
		)
	}
	return gateOrder, nil
}

func snapshotTablesInto(
	ctx context.Context,
	dst *DatabaseSnapshot,
	collections []NamedTable,
) error {
	if dst == nil {
		return fmt.Errorf(
			"vibedb: SnapshotTablesInto requires non-nil destination",
		)
	}
	if err := dst.Close(); err != nil {
		return err
	}
	if err := snapshotCaptureContextErr(ctx); err != nil {
		return err
	}
	if len(collections) > MaxSnapshotTables {
		return fmt.Errorf(
			"%w: %d > %d",
			ErrSnapshotTablesLimit, len(collections),
			MaxSnapshotTables,
		)
	}
	if len(collections) == 0 {
		return nil
	}

	dst.ordered = slices.Grow(dst.ordered[:0], len(collections))
	dst.ordered = append(dst.ordered, collections...)
	defer dst.clearSnapshotTableScratch()

	var err error
	if dst.gateOrder, err = validateSnapshotTables(ctx, dst.ordered, dst.gateOrder); err != nil {
		return err
	}

	staged := dst.prepareSnapshotEntries(len(dst.ordered))
	for i := range dst.ordered {
		input := &dst.ordered[i]
		entry := &staged[i]
		if entry.name != input.Name {
			prior := entry.name
			if entry.previous == input.Name {
				entry.name = entry.previous
			} else {
				entry.name = strings.Clone(input.Name)
			}
			entry.previous = ""
			if len(prior) <= 128 {
				entry.previous = prior
			}
		}
		entry.snapshot = nil
		if input.Table != nil && entry.storage == nil {
			entry.storage = new(Snapshot)
		}
	}
	if err := snapshotCaptureContextErr(ctx); err != nil {
		return err
	}

	hold, err := seizeSnapshotCutWithRetry(ctx, dst.gateOrder)
	if err != nil {
		return err
	}
	defer hold.release()

	for i := range dst.ordered {
		if err := snapshotCaptureContextErr(ctx); err != nil {
			closeDatabaseSnapshotEntries(staged)
			return err
		}
		input := &dst.ordered[i]
		if input.Table == nil {
			continue
		}
		entry := &staged[i]
		if err := input.Table.snapshotGateHeldInto(entry.storage); err != nil {
			closeDatabaseSnapshotEntries(staged)
			return err
		}
		entry.snapshot = entry.storage
	}
	if err := snapshotCaptureContextErr(ctx); err != nil {
		closeDatabaseSnapshotEntries(staged)
		return err
	}

	// Publication is one slice-header assignment after every member is pinned.
	dst.entries = staged
	return nil
}
