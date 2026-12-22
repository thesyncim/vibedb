package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

var errStopUniqueProbe = errors.New("stop unique probe")

// resolveInsertConflictTarget validates an INSERT ON CONFLICT column target
// against the table's declared primary key or any declared single- or
// multi-column UNIQUE constraint/index.
//
// Returns (nil, nil) when the target is omitted or matches the primary key
// (handled by the primary-key conflict path). Returns (&meta.Indexes[i], nil)
// when the target matches a secondary UNIQUE index.
func resolveInsertConflictTarget(
	source string,
	insert *sqlast.InsertStmt,
	meta *tableMeta,
) (*indexMeta, error) {
	if insert == nil || (insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0) {
		return nil, nil
	}
	targets := insert.ConflictTargets
	if len(targets) == 0 && insert.ConflictTarget != nil {
		targets = []*sqlast.PathExpr{insert.ConflictTarget}
	}
	if meta == nil {
		return nil, sqlast.NewFeatureNotSupportedError(source, targets[0].Pos,
			"ON CONFLICT target must match the table's declared primary key or a declared UNIQUE constraint/index")
	}

	var targetPtrsBuf [8]string
	targetPtrs := targetPtrsBuf[:0]
	for _, tgt := range targets {
		ptr := string(tgt.AppendPointer(nil))
		for _, prev := range targetPtrs {
			if prev == ptr {
				return nil, sqlast.NewFeatureNotSupportedError(source, tgt.Pos,
					"ON CONFLICT target lists the same column more than once")
			}
		}
		targetPtrs = append(targetPtrs, ptr)
	}

	pkList := meta.PrimaryKeys
	if len(pkList) == 0 && meta.PrimaryKey != "" {
		pkList = []string{meta.PrimaryKey}
	}
	if pointerSetEqual(targetPtrs, pkList) {
		return nil, nil
	}

	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		if !idx.Unique || idx.Method != "" {
			continue
		}
		if pointerSetEqual(targetPtrs, idx.Paths) {
			return idx, nil
		}
	}

	return nil, sqlast.NewFeatureNotSupportedError(source, targets[0].Pos,
		"ON CONFLICT target must match the table's declared primary key or a declared UNIQUE constraint/index")
}

func pointerSetEqual(a, b []string) bool {
	if len(a) != len(b) || len(a) == 0 {
		return false
	}
	for _, x := range a {
		found := false
		for _, y := range b {
			if x == y {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func compileSingleUniqueIndex(meta *indexMeta) (compiledUniqueIndex, error) {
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
		scanErr := snapshot.RangeMasksRaw(*masks, func(key, raw []byte) error {
			existingKey = string(key)
			existingDoc = append(dstDoc[:0], raw...)
			found = true
			return errStopUniqueProbe
		})
		if scanErr != nil && !errors.Is(scanErr, errStopUniqueProbe) {
			return "", dstDoc[:0], false, scanErr
		}
		return existingKey, existingDoc, found, nil
	}

	var rowTupleBuf [128]byte
	scanErr := rangeTableSnapshotRaw(t, snapshot, maxKeyBytes, func(key, raw []byte) error {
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
