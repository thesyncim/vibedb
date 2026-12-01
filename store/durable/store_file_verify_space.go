package durable

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// verifySpaceFindingLimit caps the individual "leak" findings one walk
// reports; a final finding summarises the rest.
const verifySpaceFindingLimit = 16

// checkSpaceAccounting proves that every byte of the file between the fixed
// layout prefix and the root's file end is accounted for: reachable from the
// root, in the durable free set (fenced extents included), a page of the
// free log itself, or owned by an online migration the root still names.
// Allocation never rounds past what a page reference or free extent records,
// so any other byte is space the store can no longer reach or reuse.
func (w *verifyWalker) checkSpaceAccounting() {
	if !w.freeReplayed {
		return
	}
	layout, err := storeio.MutableStoreLayout(w.pageSize)
	if err != nil {
		w.fail("leak", 0, 0, "store layout: %v", err)
		return
	}
	covered := make([]storeio.FreeExtent, 0, len(w.reachable)+len(w.free)+len(w.freePages)+1)
	covered = append(covered, storeio.FreeExtent{Offset: 0, Length: layout.DataStart})
	for _, extent := range w.reachable {
		covered = append(covered, storeio.FreeExtent{Offset: extent.offset, Length: extent.length})
	}
	covered = append(covered, w.free...)
	covered = append(covered, w.freePages...)
	owned, ok := w.migrationOwnedExtents()
	if !ok {
		return
	}
	covered = append(covered, owned...)
	slices.SortFunc(covered, func(a, b storeio.FreeExtent) int { return cmp.Compare(a.Offset, b.Offset) })
	at, leaks, leakedBytes := uint64(0), 0, uint64(0)
	note := func(offset, end uint64) {
		leaks++
		leakedBytes += end - offset
		if leaks <= verifySpaceFindingLimit {
			w.fail("leak", offset, 0,
				"[%d,%d) is neither reachable, free, free-log, nor owned by a migration%s",
				offset, end, w.describePageAt(offset))
		}
	}
	for _, extent := range covered {
		if extent.Offset >= w.fileEnd {
			break
		}
		if extent.Offset > at {
			note(at, extent.Offset)
		}
		at = max(at, extent.Offset+extent.Length)
	}
	if at < w.fileEnd {
		note(at, w.fileEnd)
	}
	if leaks > verifySpaceFindingLimit {
		w.fail("leak", 0, 0, "%d unaccounted ranges hold %d bytes", leaks, leakedBytes)
	}
}

// describePageAt names the page whose header starts at offset, when one
// decodes there.
func (w *verifyWalker) describePageAt(offset uint64) string {
	page := make([]byte, w.pageSize)
	if _, err := w.file.ReadAt(page, int64(offset)); err != nil {
		return ""
	}
	header, _, err := storeio.OpenPage(page)
	if err != nil {
		return "; no page header there"
	}
	return fmt.Sprintf("; page kind %d logical %d generation %d (root generation %d)",
		header.Kind, header.LogicalID, header.Generation, w.root.Generation)
}

// migrationOwnedExtents returns the extents an online migration named by the
// root still owns: the manifest slots, and either every staging extent (a
// target that was never installed) or the retirement list's own extents and
// the entries not yet retired (an installed target).
func (w *verifyWalker) migrationOwnedExtents() ([]storeio.FreeExtent, bool) {
	offset := w.root.MigrationManifestOffset
	if offset == 0 {
		return nil, true
	}
	owned := []storeio.FreeExtent{{Offset: offset, Length: uint64(2 * storeio.GenerationMigrationManifestBytes)}}
	manifestStore, err := storeio.OpenGenerationMigrationManifestStore(w.file, int64(offset))
	if err != nil {
		w.fail("migration", offset, 0, "open manifest: %v", err)
		return nil, false
	}
	manifest, err := manifestStore.Load()
	if err != nil {
		w.fail("migration", offset, 0, "load manifest: %v", err)
		return nil, false
	}
	scratch := make([]byte, w.maxPageSize)
	retiringList := manifest.Phase == storeio.GenerationMigrationAbandoned && manifest.RetirementListWritten()
	if !retiringList && !onlineMigrationTargetRootInstalled(w.root, manifest) {
		owned, err = storeio.AppendGenerationMigrationStagingRetirements(
			owned, w.file, manifest, scratch, max(w.root.Generation, 1),
		)
		if err != nil {
			w.fail("migration", offset, 0, "staging chain: %v", err)
			return nil, false
		}
		// A growth whose allocator root is durable but whose chain link is
		// not; open links it.
		if manifest.PendingExtentBytes != 0 {
			reservation, state, err := storeio.InspectGenerationMigrationPendingExtent(
				manifest, w.fileEnd, w.root.NextLogicalID,
			)
			if err == nil && state == storeio.GenerationMigrationPendingPublished {
				owned = append(owned, storeio.FreeExtent{Offset: reservation.Offset, Length: reservation.Length})
			}
		}
		return owned, true
	}
	if owned, err = storeio.AppendGenerationMigrationListExtents(owned, w.file, manifest, scratch); err != nil {
		w.fail("migration", offset, 0, "retirement list extents: %v", err)
		return nil, false
	}
	if err := storeio.VisitGenerationMigrationRetirementList(
		w.file, manifest, manifest.RetirementCursor, scratch,
		func(extent storeio.FreeExtent) error {
			owned = append(owned, extent)
			return nil
		},
	); err != nil {
		w.fail("migration", offset, 0, "retirement list: %v", err)
		return nil, false
	}
	return owned, true
}
