package durable

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// onlineIndexDrop describes one catalog removal. physical is the outgoing
// physical exact index ID when no remaining alias shares its path vector,
// else -1 (an alias or a tin declaration: catalog-only).
type onlineIndexDrop struct {
	name     string
	physical int
}

// removes reports whether candidate is old without d.name.
func (d *onlineIndexDrop) removes(old, candidate normalizedFileStoreOptions) bool {
	if _, kept := lookupIndexNameID(candidate.indexNameIDs, d.name); kept {
		return false
	}
	for _, tin := range candidate.tinIndexes {
		if tin.Name == d.name {
			return false
		}
	}
	if _, existed := lookupIndexNameID(old.indexNameIDs, d.name); existed {
		return true
	}
	for _, tin := range old.tinIndexes {
		if tin.Name == d.name {
			return true
		}
	}
	return false
}

// dropIndexOwned removes one exact or tin index from the catalog in a single
// publication. An alias or tin declaration is catalog-only. The last alias of
// a physical index also drops the physical index: the remaining indexes'
// leaves and catalogs carry by reference into a reindexed epoch and root, and
// the dropped index's leaf and catalog pages retire in the same transaction,
// so no later reclaim pass is needed. The work under the writer is
// proportional to the dropped index's page count, which its own build staged
// in one transaction. Dropping an absent name returns store.ErrIndexNotFound.
func (c *Table) dropIndexOwned(
	ctx context.Context,
	owner indexDDLOwner,
	name string,
) error {
	if c == nil {
		return ErrClosed
	}
	if err := owner.admit(c); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.onlineIndexBuild.CompareAndSwap(false, true) {
		return ErrIndexBuildInProgress
	}
	defer c.onlineIndexBuild.Store(false)

	owner.lock(c)
	defer owner.unlock(c)
	if c.closed {
		return ErrClosed
	}
	candidateOptions := c.options.Options
	candidateOptions.Indexes = make([]store.IndexDefinition, 0, len(c.options.Indexes)+len(c.options.tinIndexes))
	found := false
	for _, index := range c.options.Indexes {
		if index.Name == name {
			found = true
			continue
		}
		candidateOptions.Indexes = append(candidateOptions.Indexes, index)
	}
	for _, tin := range c.options.tinIndexes {
		if tin.Name == name {
			found = true
			continue
		}
		candidateOptions.Indexes = append(candidateOptions.Indexes, tin)
	}
	if !found {
		return store.ErrIndexNotFound
	}
	candidate, err := candidateOptions.normalized()
	if err != nil {
		return err
	}
	candidate.maxTransactionPages = c.options.maxTransactionPages
	candidate.singleDocumentFreeFoldLimit = c.options.singleDocumentFreeFoldLimit
	candidate.freeFoldLimit = c.options.freeFoldLimit

	drop := &onlineIndexDrop{name: name, physical: -1}
	if oldID, exact := lookupIndexNameID(c.options.indexNameIDs, name); exact {
		if exactIndexID(candidate.indexes, c.options.indexes[oldID]) < 0 {
			drop.physical = int(oldID)
		}
	}
	if drop.physical < 0 {
		return owner.publish(c, candidate, nil, 0, drop, nil)
	}

	// The carried epoch is built from the folded current epoch.
	if err := owner.flushPendingForStructural(c); err != nil {
		return err
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return err
	}
	current := c.primaryEpoch
	if current == nil || !current.overlayEmpty() ||
		drop.physical >= len(current.exact) {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	if len(candidate.indexes) == 0 {
		return owner.publish(c, candidate, nil, 0, drop, nil)
	}
	epoch := c.takePrimaryExactEpochLocked(len(candidate.indexes))
	epoch.baseGen = current.baseGen
	c.installPatchedLiveTable(current.live, epoch, nil)
	lookup := epoch.live.lookup
	for candidateID, index := range candidate.indexes {
		resident := &epoch.exact[candidateID]
		clear(resident.leaves)
		resident.leaves = resident.leaves[:0]
		resident.catalog = resident.catalog[:0]
		oldID := exactIndexID(c.options.indexes, index)
		if oldID < 0 || oldID >= len(current.exact) {
			c.recycleUnpublishedOnlineEpochLocked(epoch)
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		source := &current.exact[oldID]
		resident.catalog = append(resident.catalog, source.catalog...)
		for at := range source.leaves {
			carried := source.leaves[at]
			carried.view = carried.view.WithLive(lookup)
			resident.leaves = append(resident.leaves, carried)
		}
	}
	prepared := primaryExactPrepared{active: true, epoch: epoch}
	err = owner.publish(c, candidate, &prepared, 0, drop, nil)
	if err != nil && prepared.epoch != nil {
		c.recycleUnpublishedOnlineEpochLocked(prepared.epoch)
	}
	return err
}

// stageDroppedExactRootLocked stages the exact root for a drop. A
// catalog-only drop keeps the physical set, so the root is unchanged. A
// physical drop carries every remaining entry by reference into a reindexed
// root (or none when no physical index remains) and retires the old root and
// every leaf and catalog page of the dropped index.
func (c *Table) stageDroppedExactRootLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	candidate normalizedFileStoreOptions,
	drop *onlineIndexDrop,
) (storeio.PageRef, error) {
	if drop.physical < 0 {
		return state.root.ExactIndexRoot, nil
	}
	current := c.primaryEpoch
	if current == nil || drop.physical >= len(current.exact) ||
		state.root.ExactIndexRoot == (storeio.PageRef{}) {
		return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	dropped := &current.exact[drop.physical]
	// A pack's members are consecutive leaves, but a fold that re-cut one
	// member leaves its siblings around the new pack, so a pack can recur.
	// Retire each distinct pack once, and packs written together (an
	// off-writer build's region, or one fold's staging) as one extent.
	packs := make([]storeio.PageRef, 0, len(dropped.leaves))
	for at := range dropped.leaves {
		if ref := dropped.leaves[at].ref; ref != (storeio.PageRef{}) {
			packs = append(packs, ref)
		}
	}
	slices.SortFunc(packs, func(a, b storeio.PageRef) int { return cmp.Compare(a.Offset, b.Offset) })
	packs = slices.Compact(packs)
	var run storeio.FreeExtent
	for _, ref := range packs {
		c.rememberRetiredRef(ref)
		if run.Length != 0 && run.Offset+run.Length == ref.Offset {
			run.Length += uint64(ref.Length)
			continue
		}
		if err := c.appendExtentRetirement(state, run); err != nil {
			return storeio.PageRef{}, fmt.Errorf("vibedb: retire dropped index leaf: %w", err)
		}
		run = storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)}
	}
	if err := c.appendExtentRetirement(state, run); err != nil {
		return storeio.PageRef{}, fmt.Errorf("vibedb: retire dropped index leaf: %w", err)
	}
	for _, ref := range dropped.catalog {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return storeio.PageRef{}, fmt.Errorf("vibedb: retire dropped index catalog: %w", err)
		}
	}
	if err := c.appendPrimaryRetirement(state, state.root.ExactIndexRoot); err != nil {
		return storeio.PageRef{}, err
	}
	if len(candidate.indexes) == 0 {
		return storeio.PageRef{}, nil
	}

	lease, err := c.cache.Acquire(state.root.ExactIndexRoot)
	if err != nil {
		return storeio.PageRef{}, err
	}
	oldRoot, err := storeio.OpenPrimaryExactRootPage(
		lease.Page(), state.root.ExactIndexRoot, c.primaryExactBounds(state),
	)
	if err != nil {
		lease.Release()
		return storeio.PageRef{}, err
	}
	entries := make([]storeio.PrimaryExactRootEntry, len(candidate.indexes))
	for candidateID, index := range candidate.indexes {
		oldID := exactIndexID(c.options.indexes, index)
		entry, ok := oldRoot.Entry(uint32(oldID))
		if oldID < 0 || !ok {
			lease.Release()
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		entries[candidateID] = entry
	}
	lease.Release()
	rootPage, err := tx.Allocate(
		storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0,
	)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), c.storeID, generation,
		rootPage.Ref().LogicalID, entries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return rootPage.Ref(), nil
}

// DropMemberIndex removes one index from a WAL-backed group member's catalog.
// The publication is device-silent and made durable by the next group
// checkpoint; a crash before that reopens the member with the index, and the
// replicated DDL drops it again. Replaying a drop of an absent index
// succeeds.
func (g *CheckpointGroup) DropMemberIndex(
	ctx context.Context,
	member, name string,
) error {
	c, err := g.memberForIndexDDL(member)
	if err != nil {
		return err
	}
	err = c.dropIndexOwned(ctx, indexDDLOwner{group: g}, name)
	if err == store.ErrIndexNotFound {
		return nil
	}
	return err
}

// DropIndexContext removes one exact or tin index from a standalone table in
// one publication; see dropIndexOwned. A checkpoint-group member refuses;
// its group's DropMemberIndex is the replicated path.
func (c *Table) DropIndexContext(ctx context.Context, name string) error {
	return c.dropIndexOwned(ctx, indexDDLOwner{}, name)
}
