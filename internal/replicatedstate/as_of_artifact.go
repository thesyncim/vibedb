package replicatedstate

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
)

// MaxAsOfArtifactUndoBytes bounds the before-image records one as-of
// snapshot artifact rewinds. It equals the process-wide window budget: an
// export never refuses history the window still holds.
const MaxAsOfArtifactUndoBytes = beforeImageBudgetBytes

// asOfUndoEntry is one key's state at the cut timestamp. key and before alias
// the cut's pinned before-image segments; nothing is copied.
type asOfUndoEntry struct {
	relation replication.RelationID
	existed  bool
	key      []byte
	before   []byte
}

func compareAsOfUndoEntry(a, b asOfUndoEntry) int {
	if a.relation != b.relation {
		if a.relation < b.relation {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.key, b.key)
}

// collectArtifactUndo indexes, once per cut, the earliest before-image above
// the cut timestamp of every key changed after it, sorted by relation and key.
// Later calls reuse the index, so a two-pass export rewinds identically and
// charges the bound once. Reusing a closed cut reuses the entry storage.
func (cut *AsOfReadCut) collectArtifactUndo() error {
	if cut.undoIndexed {
		return nil
	}
	limit := cut.undoLimit
	if limit == 0 {
		limit = MaxAsOfArtifactUndoBytes
	}
	entries := cut.undo[:0]
	var charged uint64
	if beforeImageFaultInjected != beforeImageFaultNoUndo {
		for i := range cut.views {
			data := cut.views[i].data
			for offset := 0; offset < len(data); {
				record := decodeBeforeImageRecord(data, offset)
				offset += record.size
				if !cut.at.Less(record.ts) {
					continue
				}
				if charged+uint64(record.size) > limit {
					cut.undo = entries[:0]
					return &AsOfUndoBoundError{Limit: limit}
				}
				charged += uint64(record.size)
				entries = append(entries, asOfUndoEntry{
					relation: record.relation, existed: record.found,
					key: record.key, before: record.before,
				})
			}
		}
	}
	// Views and records are in apply order, so a stable sort keeps the
	// earliest change of every key first; compacting keeps only that one,
	// whose before-image is the key's state at the cut timestamp.
	slices.SortStableFunc(entries, compareAsOfUndoEntry)
	entries = slices.CompactFunc(entries, func(a, b asOfUndoEntry) bool {
		return compareAsOfUndoEntry(a, b) == 0
	})
	cut.undo = entries
	cut.undoIndexed = true
	return nil
}

// artifactUndo returns the sorted undo entries of one relation.
func (cut *AsOfReadCut) artifactUndo(id replication.RelationID) []asOfUndoEntry {
	start, _ := slices.BinarySearchFunc(cut.undo, id, func(entry asOfUndoEntry, id replication.RelationID) int {
		if entry.relation < id {
			return -1
		}
		if entry.relation > id {
			return 1
		}
		return 0
	})
	end := start
	for end < len(cut.undo) && cut.undo[end].relation == id {
		end++
	}
	return cut.undo[start:end]
}

// checkArtifactSnapshot proves the cut can rewind snapshot: both pin the same
// group binding and relation manifest, and the cut's applied state is not
// older than the snapshot's, so its window holds every change above the cut
// timestamp that the snapshot contains.
func (cut *AsOfReadCut) checkArtifactSnapshot(snapshot *ReadSnapshot) error {
	if cut == nil || !cut.data.open || snapshot == nil {
		return fmt.Errorf("%w: closed as-of cut", ErrSnapshotArtifact)
	}
	cutFence, snapshotFence := cut.data.Fence(), snapshot.Fence()
	if cutFence.Binding != snapshotFence.Binding ||
		cutFence.RelationManifestDigest != snapshotFence.RelationManifestDigest ||
		cutFence.Applied < snapshotFence.Applied {
		return fmt.Errorf("%w: as-of cut does not cover snapshot", ErrSnapshotArtifact)
	}
	if snapshot.Publication().CommitClock.Less(cut.at) {
		return fmt.Errorf("%w: snapshot precedes as-of timestamp", ErrSnapshotArtifact)
	}
	for i := range snapshot.relations {
		if _, ok := cut.data.Relation(snapshot.relations[i].id); !ok {
			return fmt.Errorf("%w: as-of cut lacks relation %d", ErrSnapshotArtifact, snapshot.relations[i].id)
		}
	}
	return cut.collectArtifactUndo()
}

// asOfRelationRange streams rows in bytewise key order as of the cut
// timestamp: it merges base, the snapshot's live rows, with the relation's
// sorted undo entries. A key changed after the timestamp yields its
// before-image, or nothing when it did not exist then; every other key yields
// its live row. The merge allocates nothing per row.
type asOfRelationRange struct {
	base func(func(key, value []byte) error) error
	undo []asOfUndoEntry
	next int
	emit func(key, value []byte) error
	// visitFn and rowsFn bind visit and rangeRows once per cut.
	visitFn func(key, value []byte) error
	rowsFn  func(func(key, value []byte) error) error
}

// relationRows returns base rewound with undo. It reuses the cut's merge
// state, so the bound method values allocate once per cut, not per export.
func (cut *AsOfReadCut) relationRows(
	base func(func(key, value []byte) error) error, undo []asOfUndoEntry,
) func(func(key, value []byte) error) error {
	r := &cut.rewind
	if r.rowsFn == nil {
		r.visitFn, r.rowsFn = r.visit, r.rangeRows
	}
	r.base, r.undo = base, undo
	return r.rowsFn
}

func (r *asOfRelationRange) visit(key, value []byte) error {
	for r.next < len(r.undo) {
		entry := &r.undo[r.next]
		order := bytes.Compare(entry.key, key)
		if order > 0 {
			break
		}
		r.next++
		if order == 0 {
			if !entry.existed {
				return nil
			}
			return r.emit(entry.key, entry.before)
		}
		if entry.existed {
			if err := r.emit(entry.key, entry.before); err != nil {
				return err
			}
		}
	}
	return r.emit(key, value)
}

func (r *asOfRelationRange) rangeRows(emit func(key, value []byte) error) error {
	r.emit, r.next = emit, 0
	defer func() { r.emit, r.base, r.undo = nil, nil, nil }()
	if err := r.base(r.visitFn); err != nil {
		return err
	}
	for ; r.next < len(r.undo); r.next++ {
		if entry := &r.undo[r.next]; entry.existed {
			if err := r.emit(entry.key, entry.before); err != nil {
				return err
			}
		}
	}
	return nil
}
