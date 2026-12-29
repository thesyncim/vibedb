package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

var errStopUniqueProbe = errors.New("stop unique probe")

// resolveInsertConflictTarget finds the unique index an ON CONFLICT column
// target names: nil for the primary key, or for no target at all.
func resolveInsertConflictTarget(insert *sqlast.InsertStmt, meta *tableMeta) (*indexMeta, error) {
	if insert == nil || insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 {
		return nil, nil
	}
	targets, single := insert.ConflictTargets, [1]*sqlast.PathExpr{insert.ConflictTarget}
	if len(targets) == 0 {
		targets = single[:]
	}
	if meta != nil {
		primary, column := meta.PrimaryKeys, [1]string{meta.PrimaryKey}
		if len(primary) == 0 && meta.PrimaryKey != "" && !isSyntheticRowID(meta.PrimaryKey) {
			primary = column[:]
		}
		if targetsName(targets, primary) {
			return nil, nil
		}
		for i := range meta.Indexes {
			if index := &meta.Indexes[i]; index.Unique && index.Method == "" && targetsName(targets, index.Paths) {
				return index, nil
			}
		}
	}
	return nil, ErrConflictTarget
}

// targetsName reports whether targets, in which a column may repeat, name just
// the columns.
func targetsName(targets []*sqlast.PathExpr, columns []string) bool {
	if len(targets) == 1 && len(columns) == 1 {
		return targets[0].IsPointer(columns[0])
	}
	for _, target := range targets {
		if !slices.ContainsFunc(columns, target.IsPointer) {
			return false
		}
	}
	for _, column := range columns {
		if !slices.ContainsFunc(targets, func(target *sqlast.PathExpr) bool { return target.IsPointer(column) }) {
			return false
		}
	}
	return len(columns) != 0
}

func (meta *indexMeta) compileSingleUniqueIndex() (compiledUniqueIndex, error) {
	compiled, err := compileUniqueIndexes([]indexMeta{*meta})
	if err != nil {
		return compiledUniqueIndex{}, err
	}
	return compiled[0], nil
}

// findUniqueConflictRowLocked locates the existing row in snapshot whose
// compiledIdx tuple matches document (when all index columns are non-NULL).
// Uses the physical exact index in O(log N) for row-oriented tables, falling
// back to a snapshot scan only for columnar tables.
func findUniqueConflictRowLocked(
	ctx context.Context,
	t *table,
	snapshot *durable.Snapshot,
	compiledIdx compiledUniqueIndex,
	document []byte,
	targetTuple []byte,
	workspace *durable.IndexWorkspace,
	masks *[]store.Mask,
	dstDoc []byte,
	maxKeyBytes int,
) (existingKey string, existingDoc []byte, found bool, err error) {
	if snapshot == nil {
		return "", dstDoc[:0], false, nil
	}
	if !t.isColumnar() {
		var values [store.MaxIndexColumns]vibejson.Index
		var entries [store.MaxIndexColumns]vibejson.IndexEntry
		probe, present, probeErr := uniqueProbeValues(document, compiledIdx, &values, &entries)
		if probeErr != nil {
			return "", dstDoc[:0], false, probeErr
		}
		if !present {
			return "", dstDoc[:0], false, nil
		}
		*masks, err = snapshot.AppendIndexMasksInto((*masks)[:0], workspace, compiledIdx.name, probe...)
		if err != nil {
			return "", dstDoc[:0], false, fmt.Errorf(
				"vibedb: probe unique index %q: %w", compiledIdx.name, err,
			)
		}
		hasMatch := false
		for _, m := range *masks {
			if bits.OnesCount64(m.Bits) > 0 {
				hasMatch = true
				break
			}
		}
		if !hasMatch {
			return "", dstDoc[:0], false, nil
		}
		vrt := snapshot.TypedTupleSchema()
		scanErr := snapshot.RangeMasksRaw(*masks, func(key, raw []byte) error {
			existingKey = string(key)
			if vrt != nil && durable.IsTypedTuple(raw) {
				var derr error
				existingDoc, derr = durable.AppendVRT1AsCanonicalJSON(dstDoc[:0], vrt, raw)
				if derr != nil {
					return derr
				}
			} else {
				existingDoc = append(dstDoc[:0], raw...)
			}
			found = true
			return errStopUniqueProbe
		})
		if scanErr != nil && !errors.Is(scanErr, errStopUniqueProbe) {
			return "", dstDoc[:0], false, scanErr
		}
		return existingKey, existingDoc, found, nil
	}

	var rowTupleBuf [128]byte
	scanErr := t.rangeSnapshotRaw(snapshot, maxKeyBytes, func(key, raw []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		rowTuple, present, tupleErr := appendUniqueTupleKey(rowTupleBuf[:0], raw, compiledIdx)
		if tupleErr != nil {
			return tupleErr
		}
		if present && bytes.Equal(rowTuple, targetTuple) {
			existingKey = string(key)
			existingDoc = append(dstDoc[:0], raw...)
			found = true
			return errStopUniqueProbe
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStopUniqueProbe) {
		return "", dstDoc[:0], false, scanErr
	}
	return existingKey, existingDoc, found, nil
}
