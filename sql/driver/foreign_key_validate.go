package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
)

// appendOrderedScalarFromRaw appends the canonical orderedkey representation of
// a single JSON scalar value (bool, number, or string) to dst.
func appendOrderedScalarFromRaw(dst []byte, raw []byte) ([]byte, bool) {
	trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
	if len(trimmed) == 0 {
		return dst, false
	}
	switch trimmed[0] {
	case '"':
		return orderedkey.AppendJSONString(dst, trimmed, orderedkey.Ascending)
	case 't':
		if bytes.Equal(trimmed, []byte("true")) {
			return orderedkey.AppendBool(dst, true, orderedkey.Ascending)
		}
		return dst, false
	case 'f':
		if bytes.Equal(trimmed, []byte("false")) {
			return orderedkey.AppendBool(dst, false, orderedkey.Ascending)
		}
		return dst, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return orderedkey.AppendNumber(dst, trimmed, orderedkey.Ascending)
	default:
		return dst, false
	}
}

func appendOrderedTupleFromRaw(dst []byte, rawVals [][]byte, perm []int) ([]byte, bool) {
	start := len(dst)
	if perm == nil {
		for _, raw := range rawVals {
			var ok bool
			dst, ok = appendOrderedScalarFromRaw(dst, raw)
			if !ok {
				return dst[:start], false
			}
		}
		return dst, true
	}
	for _, srcIdx := range perm {
		var ok bool
		dst, ok = appendOrderedScalarFromRaw(dst, rawVals[srcIdx])
		if !ok {
			return dst[:start], false
		}
	}
	return dst, true
}

func compileFKPointers(paths []string) ([]vibejson.CompiledPointer, error) {
	ptrs := make([]vibejson.CompiledPointer, len(paths))
	for i, p := range paths {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return nil, fmt.Errorf("vibedb: compile foreign key path %q: %w", p, err)
		}
		ptrs[i] = cp
	}
	return ptrs, nil
}

// extractFKRawValues extracts raw JSON bytes for each pointer from doc.
// Under MATCH SIMPLE, if any column is missing or JSON null, returns hasNull=true.
func extractFKRawValues(doc []byte, ptrs []vibejson.CompiledPointer, dst [][]byte) ([][]byte, bool, error) {
	dst = dst[:0]
	for _, cp := range ptrs {
		val, found, err := cp.GetRaw(doc)
		if err != nil {
			return nil, false, fmt.Errorf("vibedb: read foreign key column: %w", err)
		}
		if !found || val.IsNull() {
			return nil, true, nil
		}
		switch val.Kind() {
		case jsondoc.Bool, jsondoc.Number, jsondoc.String:
			dst = append(dst, val.Bytes())
		default:
			return nil, false, fmt.Errorf("%w: foreign key column must hold a scalar value", ErrForeignKeyViolation)
		}
	}
	return dst, false, nil
}

func buildIndexProbesFromRaw(
	rawVals [][]byte,
	perm []int,
	values *[store.MaxIndexColumns]vibejson.Index,
	entries *[store.MaxIndexColumns]vibejson.IndexEntry,
) ([]vibejson.Index, error) {
	n := len(rawVals)
	if perm != nil {
		n = len(perm)
	}
	for i := 0; i < n; i++ {
		srcIdx := i
		if perm != nil {
			srcIdx = perm[i]
		}
		built, err := vibejson.BuildIndex(rawVals[srcIdx], entries[i:i+1:i+1])
		if err != nil {
			return nil, fmt.Errorf("vibedb: build foreign key index probe: %w", err)
		}
		values[i] = built
	}
	return values[:n], nil
}

type fkSnapshotCache struct {
	inline        [8]fkSnapshotEntry
	n             int
	overflowIdx   *bytemap.Table[uint32]
	overflowSnaps []*durable.Snapshot
}

type fkSnapshotEntry struct {
	name string
	snap *durable.Snapshot
}

func (c *fkSnapshotCache) lookup(name string) (*durable.Snapshot, bool) {
	for i := range c.n {
		if c.inline[i].name == name {
			return c.inline[i].snap, true
		}
	}
	if c.overflowIdx != nil {
		if idx, ok := c.overflowIdx.GetString(name); ok {
			return c.overflowSnaps[idx], true
		}
	}
	return nil, false
}

func (c *fkSnapshotCache) set(name string, snap *durable.Snapshot) {
	if c.n < len(c.inline) {
		c.inline[c.n] = fkSnapshotEntry{name: name, snap: snap}
		c.n++
		return
	}
	if c.overflowIdx == nil {
		c.overflowIdx = bytemap.NewTable[uint32](8)
	}
	if idx, ok := c.overflowIdx.GetString(name); ok {
		c.overflowSnaps[idx] = snap
		return
	}
	idx := uint32(len(c.overflowSnaps))
	c.overflowSnaps = append(c.overflowSnaps, snap)
	c.overflowIdx.PutString(name, idx)
}

func (c *fkSnapshotCache) close() {
	for i := range c.n {
		if s := c.inline[i].snap; s != nil {
			_ = s.Close()
		}
		c.inline[i] = fkSnapshotEntry{}
	}
	c.n = 0
	for i, s := range c.overflowSnaps {
		if s != nil {
			_ = s.Close()
		}
		c.overflowSnaps[i] = nil
	}
	c.overflowSnaps = c.overflowSnaps[:0]
	if c.overflowIdx != nil {
		c.overflowIdx.Reset()
	}
}

func appendFKIndexMasks(
	snap *durable.Snapshot,
	workspace *durable.IndexWorkspace,
	masks []store.Mask,
	indexName string,
	rawVals [][]byte,
	perm []int,
) ([]store.Mask, error) {
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	probes, err := buildIndexProbesFromRaw(rawVals, perm, &values, &entries)
	if err != nil {
		return masks, err
	}
	return snap.AppendIndexMasksInto(masks[:0], workspace, indexName, probes...)
}

func probeUniqueIndexExists(
	parentSnap *durable.Snapshot,
	workspace *durable.IndexWorkspace,
	masks []store.Mask,
	indexName string,
	rawVals [][]byte,
	perm []int,
) (bool, []store.Mask, error) {
	var err error
	masks, err = appendFKIndexMasks(parentSnap, workspace, masks, indexName, rawVals, perm)
	if err != nil {
		return false, masks, fmt.Errorf("vibedb: probe parent unique index %q: %w", indexName, err)
	}
	for _, m := range masks {
		if bits.OnesCount64(m.Bits) != 0 {
			return true, masks, nil
		}
	}
	return false, masks, nil
}

func checkParentSnapshotTupleExists(
	childName string,
	fk *foreignKeyMeta,
	parentTable *table,
	parentSnap *durable.Snapshot,
	isPK bool,
	indexName string,
	perm []int,
	rawVals [][]byte,
	keyStack *[128]byte,
	workspace *durable.IndexWorkspace,
	masks []store.Mask,
	direct bool,
) ([]store.Mask, error) {
	if isPK {
		keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
		if !ok {
			return masks, fkViolationError(childName, fk.Name, fk.RefTable)
		}
		var exists bool
		var err error
		if direct && parentTable.collection != nil {
			exists, err = parentTable.collectionContainsKey(keyBytes)
		} else if parentSnap != nil {
			exists, err = parentTable.snapshotContainsKey(parentSnap, keyBytes)
		}
		if err != nil {
			return masks, err
		}
		if !exists {
			return masks, fkViolationError(childName, fk.Name, fk.RefTable)
		}
		return masks, nil
	}
	if parentSnap == nil {
		return masks, fkViolationError(childName, fk.Name, fk.RefTable)
	}
	var matched bool
	var err error
	if parentTable.isColumnar() {
		var handled bool
		matched, handled, err = columnarTupleExistsInSnapshot(context.Background(), parentTable, parentSnap, fk.RefColumns, perm, rawVals, nil)
		if err != nil {
			return masks, err
		}
		if !handled {
			refPtrs, pErr := compileFKPointers(fk.RefColumns)
			if pErr != nil {
				return masks, pErr
			}
			targetTuple, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
			if !ok {
				return masks, fkViolationError(childName, fk.Name, fk.RefTable)
			}
			var docValsBuf [store.MaxIndexColumns][]byte
			var tupleBuf [128]byte
			scanErr := parentTable.rangeSnapshotRaw(parentSnap, parentTable.collection.MaxKeyBytes(), func(_, doc []byte) error {
				okMatch, mErr := fkDocMatchesTuple(doc, refPtrs, perm, targetTuple, docValsBuf[:0], tupleBuf[:0])
				if mErr != nil {
					return mErr
				}
				if okMatch {
					matched = true
					return errFKMatch
				}
				return nil
			})
			if scanErr != nil && !errors.Is(scanErr, errFKMatch) {
				return masks, scanErr
			}
		}
	} else {
		matched, masks, err = probeUniqueIndexExists(parentSnap, workspace, masks, indexName, rawVals, perm)
		if err != nil {
			return masks, err
		}
	}
	if !matched {
		return masks, fkViolationError(childName, fk.Name, fk.RefTable)
	}
	return masks, nil
}

// validateInsertForeignKeysAutocommitLocked validates outgoing FKs for an
// autocommit INSERT batch (VALUES or INSERT ... SELECT). Uses direct O(log N)
// PK ContainsKey / unique index probes with zero full-table scans on parent.
func (d *database) validateInsertForeignKeysAutocommitLocked(
	ctx context.Context,
	childName string,
	childTable *table,
	seeds []seedDocument,
) error {
	if childTable == nil || childTable.meta == nil || len(childTable.meta.ForeignKeys) == 0 || len(seeds) == 0 {
		return nil
	}
	compiled := childTable.meta.compiledConstraintsFor()
	if compiled.fkErr != nil {
		return compiled.fkErr
	}
	// Cache parent snapshots per parent table name for this statement.
	var snaps fkSnapshotCache
	defer snaps.close()
	getSnap := func(name string) (*durable.Snapshot, error) {
		if s, ok := snaps.lookup(name); ok {
			return s, nil
		}
		pt := d.tables.get(name)
		if pt == nil || pt.collection == nil {
			snaps.set(name, nil)
			return nil, nil
		}
		s := new(durable.Snapshot)
		if err := pt.collection.SnapshotLatestInto(s); err != nil {
			return nil, err
		}
		snaps.set(name, s)
		return s, nil
	}

	var selfSeedKeys *bytemap.Set
	var rawBuf [store.MaxIndexColumns][]byte
	var keyStack [128]byte
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	cancellable := contextCanCancel(ctx)

	for fkIdx := range childTable.meta.ForeignKeys {
		fk := &childTable.meta.ForeignKeys[fkIdx]
		parentTable := d.tables.get(fk.RefTable)
		if parentTable == nil || parentTable.meta == nil {
			return fmt.Errorf("%w: referenced table %q does not exist", ErrForeignKeyViolation, fk.RefTable)
		}
		isPK, indexName, perm, ok := parentTable.meta.matchUniqueBacking(fk.RefColumns)
		if !ok {
			return fmt.Errorf("%w: referenced table %q has no matching unique constraint for %q", ErrForeignKeyViolation, fk.RefTable, fk.Name)
		}
		childPtrs := compiled.fkPaths[fkIdx]
		// A single PK probe runs under the same catalog write lock as
		// publication. No separate snapshot or index workspace is needed.
		direct := isPK && len(seeds) == 1
		var parentSnap *durable.Snapshot
		if !direct {
			var err error
			parentSnap, err = getSnap(fk.RefTable)
			if err != nil {
				return err
			}
		}
		isSelf := fk.RefTable == childName
		var selfUniqueTuples *bytemap.Set
		if isSelf {
			if isPK {
				if selfSeedKeys == nil {
					selfSeedKeys = bytemap.NewSet(len(seeds))
					for i := range seeds {
						selfSeedKeys.AddString(seeds[i].key)
					}
				}
			} else {
				refPtrs, err := compileFKPointers(fk.RefColumns)
				if err != nil {
					return err
				}
				selfUniqueTuples = bytemap.NewSet(len(seeds))
				for i := range seeds {
					rvals, hasNull, err := extractFKRawValues(seeds[i].document, refPtrs, rawBuf[:0])
					if err != nil {
						return err
					}
					if hasNull {
						continue
					}
					tk, ok := appendOrderedTupleFromRaw(keyStack[:0], rvals, perm)
					if ok {
						selfUniqueTuples.Add(tk)
					}
				}
			}
		}

		for i := range seeds {
			if cancellable && i&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			rawVals, hasNull, err := extractFKRawValues(seeds[i].document, childPtrs, rawBuf[:0])
			if err != nil {
				return err
			}
			if hasNull {
				continue
			}
			if isSelf {
				if keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm); ok {
					if (isPK && selfSeedKeys.Has(keyBytes)) || (!isPK && selfUniqueTuples.Has(keyBytes)) {
						continue
					}
				} else if isPK {
					return fmt.Errorf("%w: constraint %q on table %q: invalid key value", ErrForeignKeyViolation, fk.Name, childName)
				}
			}
			masks, err = checkParentSnapshotTupleExists(
				childName, fk, parentTable, parentSnap, isPK, indexName, perm,
				rawVals, &keyStack, &workspace, masks, direct,
			)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// validateExistingRowsForForeignKeyLocked checks all committed rows in childTable
// against a newly added FK (used by ALTER TABLE ADD FOREIGN KEY).
func (d *database) validateExistingRowsForForeignKeyLocked(
	ctx context.Context,
	childName string,
	childTable *table,
	fk foreignKeyMeta,
) error {
	if childTable == nil || childTable.collection == nil {
		return nil
	}
	parentTable := d.tables.get(fk.RefTable)
	if parentTable == nil || parentTable.meta == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, fk.RefTable)
	}
	isPK, indexName, perm, ok := parentTable.meta.matchUniqueBacking(fk.RefColumns)
	if !ok {
		return fmt.Errorf("%w: referenced table %q has no matching unique constraint", ErrInvalidForeignKey, fk.RefTable)
	}
	childPtrs, err := compileFKPointers(fk.Columns)
	if err != nil {
		return err
	}
	childSnap, err := childTable.collection.Snapshot()
	if err != nil {
		return err
	}
	defer childSnap.Close()

	var parentSnap *durable.Snapshot
	if fk.RefTable == childName {
		parentSnap = childSnap
	} else if parentTable.collection != nil {
		parentSnap, err = parentTable.collection.Snapshot()
		if err != nil {
			return err
		}
		defer parentSnap.Close()
	}

	var rawBuf [store.MaxIndexColumns][]byte
	var keyStack [128]byte
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask

	return childTable.rangeSnapshotRaw(childSnap, childTable.collection.MaxKeyBytes(), func(_, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		rawVals, hasNull, err := extractFKRawValues(doc, childPtrs, rawBuf[:0])
		if err != nil || hasNull {
			return err
		}
		masks, err = checkParentSnapshotTupleExists(
			childName, &fk, parentTable, parentSnap, isPK, indexName, perm,
			rawVals, &keyStack, &workspace, masks, false,
		)
		return err
	})
}

// ReferencedTableError refuses a TRUNCATE or DROP TABLE that would leave rows
// of another table without the rows they reference. Its text, detail and
// SQLSTATE are PostgreSQL's.
type ReferencedTableError struct {
	Table, Child, Constraint string
	Drop                     bool
}

func (e *ReferencedTableError) Error() string {
	if e.Drop {
		return fmt.Sprintf("cannot drop table %s because other objects depend on it", e.Table)
	}
	return "cannot truncate a table referenced in a foreign key constraint"
}

func (e *ReferencedTableError) SQLState() string {
	if e.Drop {
		return "2BP01"
	}
	return "0A000"
}

func (e *ReferencedTableError) SQLDetail() string {
	if e.Drop {
		return fmt.Sprintf("constraint %s on table %s depends on table %s", e.Constraint, e.Child, e.Table)
	}
	return fmt.Sprintf("Table %q references %q.", e.Child, e.Table)
}

func (e *ReferencedTableError) Is(target error) bool { return target == ErrDependentObjects }
