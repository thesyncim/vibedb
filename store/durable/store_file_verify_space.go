package durable

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// verifySpaceFindingLimit caps the individual "leak" and "overlap" findings
// one walk reports of each kind; a final finding summarises the rest.
const verifySpaceFindingLimit = 16

// spaceOwner is one class of owner in the space accounting.
type spaceOwner uint8

const (
	spaceLayout spaceOwner = iota
	spaceReachable
	spaceFree
	spaceFreeLog
	spaceMigration
	spaceStaging
)

func (o spaceOwner) String() string {
	return [...]string{"layout prefix", "reachable", "free", "free-log", "migration-owned", "index staging"}[o]
}

type ownedExtent struct {
	offset, end uint64
	owner       spaceOwner
}

// checkSpaceAccounting proves that every byte of the file between the start
// and the root's file end has exactly one owner: the fixed layout prefix, a
// page reachable from the root, the durable free set (fenced extents
// included), a page of the free log itself, an online migration the root
// still names, or the index staging region the root names. A byte with no owner is a "leak": space the store can no
// longer reach or reuse. A byte with two owners of different classes is an
// "overlap": for example a free extent or a migration's list entry over a
// live page, which a later allocation or retirement would overwrite.
// Allocation never rounds past what a page reference or free extent records,
// so the accounting is exact.
func (w *verifyWalker) checkSpaceAccounting() {
	if !w.freeReplayed {
		return
	}
	layout, err := storeio.MutableStoreLayout(w.pageSize)
	if err != nil {
		w.fail("leak", 0, 0, "store layout: %v", err)
		return
	}
	owned, ok := w.migrationOwnedExtents()
	if !ok {
		return
	}
	extents := make([]ownedExtent, 0, len(w.reachable)+len(w.free)+len(w.freePages)+len(owned)+1)
	add := func(offset, length uint64, owner spaceOwner) {
		if length == 0 {
			return
		}
		if offset > ^uint64(0)-length {
			w.fail("bounds", offset, 0, "%s extent [%d,+%d) overflows uint64", owner, offset, length)
			return
		}
		end := offset + length
		if owner != spaceLayout && end > w.fileEnd {
			w.fail("bounds", offset, 0, "%s extent [%d,%d) extends past file end %d", owner, offset, end, w.fileEnd)
		}
		extents = append(extents, ownedExtent{offset: offset, end: end, owner: owner})
	}
	add(0, layout.DataStart, spaceLayout)
	for _, extent := range w.reachable {
		add(extent.offset, extent.length, spaceReachable)
	}
	for _, extent := range w.free {
		add(extent.Offset, extent.Length, spaceFree)
	}
	for _, extent := range w.freePages {
		add(extent.Offset, extent.Length, spaceFreeLog)
	}
	for _, extent := range owned {
		add(extent.Offset, extent.Length, spaceMigration)
	}
	// An online index build's reserved region is named by the root and owned
	// by it until the publication or the next open releases it.
	add(w.root.StagingRegion.Offset, w.root.StagingRegion.Length, spaceStaging)
	slices.SortFunc(extents, func(a, b ownedExtent) int {
		return cmp.Or(cmp.Compare(a.offset, b.offset), cmp.Compare(a.owner, b.owner))
	})
	var leaks, overlaps int
	var leakedBytes, overlapBytes uint64
	leak := func(offset, end uint64) {
		leaks++
		leakedBytes += end - offset
		if leaks <= verifySpaceFindingLimit {
			w.fail("leak", offset, 0,
				"[%d,%d) is neither reachable, free, free-log, nor owned by a migration or index staging%s",
				offset, end, w.describePageAt(offset))
		}
	}
	overlap := func(offset, end uint64, first, second spaceOwner) {
		overlaps++
		overlapBytes += end - offset
		if overlaps <= verifySpaceFindingLimit {
			w.fail("overlap", offset, 0, "[%d,%d) is both %s and %s%s",
				offset, end, first, second, w.describePageAt(offset))
		}
	}
	// covered is how far the sweep has accounted for; holder owns the
	// extent that reaches furthest so far.
	var covered uint64
	var holder spaceOwner
	for _, extent := range extents {
		if extent.offset >= w.fileEnd {
			break
		}
		if extent.offset > covered {
			leak(covered, extent.offset)
		}
		if extent.offset < covered &&
			(extent.owner != holder || extent.owner == spaceFree) {
			overlap(extent.offset, min(covered, extent.end), holder, extent.owner)
		}
		if extent.end > covered {
			covered, holder = extent.end, extent.owner
		}
	}
	if covered < w.fileEnd {
		leak(covered, w.fileEnd)
	}
	if leaks > verifySpaceFindingLimit {
		w.fail("leak", 0, 0, "%d unaccounted ranges hold %d bytes", leaks, leakedBytes)
	}
	if overlaps > verifySpaceFindingLimit {
		w.fail("overlap", 0, 0, "%d ranges with two owners hold %d bytes", overlaps, overlapBytes)
	}
}

// describePageAt names the page whose header starts at offset, when one
// decodes there.
func (w *verifyWalker) describePageAt(offset uint64) string {
	if uint64(cap(w.describeScratch)) < uint64(w.pageSize) {
		w.describeScratch = make([]byte, w.pageSize)
	}
	page := w.describeScratch[:w.pageSize]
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
// root still owns, reading the manifest the way open would settle it:
//
//   - The manifest slots, always.
//   - A target that is not installed (Copying, Ready without the root's
//     install marker, or Abandoned before its abandon list is recorded): every
//     staging extent the chain names, and a growth whose reservation root
//     published but whose chain link did not.
//   - An installed target, or Abandoned with its list: the list's own extents
//     and the list entries from the cursor on. A retirement intent whose root
//     the selected root has reached counts from the intent's cursor, as open
//     adopts it.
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
	installed, err := onlineMigrationInstalled(w.root, manifest)
	if err != nil {
		w.fail("migration", offset, 0, "%v", err)
		return nil, false
	}
	scratch := make([]byte, w.maxPageSize)
	retiringList := manifest.Phase == storeio.GenerationMigrationAbandoned && manifest.RetirementListWritten()
	if !retiringList && !installed {
		owned, err = storeio.AppendGenerationMigrationStagingRetirements(
			owned, w.file, manifest, scratch, max(w.root.Generation, 1),
		)
		if err != nil {
			w.fail("migration", offset, 0, "staging chain: %v", err)
			return nil, false
		}
		if manifest.PendingExtentBytes != 0 {
			reservation, state, err := storeio.InspectGenerationMigrationPendingExtent(
				manifest, w.fileEnd, w.root.NextLogicalID,
			)
			if err != nil {
				w.fail("migration", offset, 0, "pending staging growth: %v", err)
				return nil, false
			}
			if state == storeio.GenerationMigrationPendingPublished {
				owned = append(owned, storeio.FreeExtent{Offset: reservation.Offset, Length: reservation.Length})
			}
		}
		return owned, true
	}
	if owned, err = storeio.AppendGenerationMigrationListExtents(owned, w.file, manifest, scratch); err != nil {
		w.fail("migration", offset, 0, "retirement list extents: %v", err)
		return nil, false
	}
	cursor := manifest.RetirementCursor
	if manifest.RetirementIntentGeneration != 0 && w.root.Generation >= manifest.RetirementIntentGeneration {
		cursor = manifest.RetirementIntentCursor
	}
	if err := storeio.VisitGenerationMigrationRetirementList(
		w.file, manifest, cursor, scratch,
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
