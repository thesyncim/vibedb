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
	"github.com/thesyncim/vibejson/x/byteview"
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
	def := compiledUniqueIndex{
		name:  meta.Name,
		paths: make([]vibejson.CompiledPointer, len(meta.Paths)),
	}
	for i, path := range meta.Paths {
		ptr, err := vibejson.CompilePointer(path)
		if err != nil {
			return compiledUniqueIndex{}, fmt.Errorf(
				"vibedb: compile unique index %q path %q: %w",
				meta.Name, path, err,
			)
		}
		def.paths[i] = ptr
	}
	return def, nil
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

// uniqueInsertSelectMatcher tracks secondary UNIQUE conflict arbitration during
// INSERT ... SELECT ... ON CONFLICT (unique_col) DO NOTHING.
type uniqueInsertSelectMatcher struct {
	t           *table
	compiledIdx compiledUniqueIndex
	snapshot    *durable.Snapshot
	workspace   durable.IndexWorkspace
	masks       []store.Mask
	tupleArena  []byte
	seenUnique  map[string]struct{}
	docScratch  []byte
}

func newUniqueInsertSelectMatcher(
	t *table,
	targetIdx *indexMeta,
) (*uniqueInsertSelectMatcher, error) {
	if targetIdx == nil {
		return nil, nil
	}
	compiledIdx, err := compileSingleUniqueIndex(targetIdx)
	if err != nil {
		return nil, err
	}
	m := &uniqueInsertSelectMatcher{
		t:           t,
		compiledIdx: compiledIdx,
		seenUnique:  make(map[string]struct{}),
	}
	if t.collection != nil {
		snap, err := t.collection.Snapshot()
		if err != nil {
			return nil, err
		}
		m.snapshot = snap
	}
	return m, nil
}

func (m *uniqueInsertSelectMatcher) close() {
	if m == nil {
		return
	}
	m.workspace.Release()
	if m.snapshot != nil {
		_ = m.snapshot.Close()
		m.snapshot = nil
	}
}

// shouldSkipRow reports whether document conflicts on the target secondary
// UNIQUE index (in either the current SELECT batch or the pre-statement
// snapshot) and therefore must be skipped by ON CONFLICT (unique_col) DO NOTHING.
func (m *uniqueInsertSelectMatcher) shouldSkipRow(
	ctx context.Context,
	document []byte,
	maxKeyBytes int,
) (bool, error) {
	if m == nil {
		return false, nil
	}
	var tupleBuf [128]byte
	tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], document, m.compiledIdx)
	if err != nil {
		return false, err
	}
	if !present {
		return false, nil
	}
	if _, dup := m.seenUnique[string(tuple)]; dup {
		return true, nil
	}
	if m.snapshot != nil {
		_, _, found, err := findUniqueConflictRowLocked(
			ctx, m.t, m.snapshot, m.compiledIdx, document, tuple,
			&m.workspace, &m.masks, m.docScratch[:0], maxKeyBytes,
		)
		if err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	start := len(m.tupleArena)
	m.tupleArena = append(m.tupleArena, tuple...)
	m.seenUnique[byteview.String(m.tupleArena[start:len(m.tupleArena):len(m.tupleArena)])] = struct{}{}
	return false, nil
}
