package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/query"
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

// resolveUniqueConflictCandidatesLocked resolves INSERT ... ON CONFLICT
// (unique_col[, ...]) DO NOTHING / DO UPDATE candidates against both the
// statement-local batch and the immutable table snapshot.
func (c *conn) resolveUniqueConflictCandidatesLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	targetIdx *indexMeta,
	candidates []seedDocument,
	limits durable.Options,
) ([]seedDocument, error) {
	tree := statement.Tree().Insert
	conflictUpdate := tree.OnConflictUpdate
	compiledIdx, err := compileSingleUniqueIndex(targetIdx)
	if err != nil {
		return nil, err
	}

	var snapshot *durable.Snapshot
	if t.collection != nil {
		snapshot, err = t.collection.Snapshot()
		if err != nil {
			return nil, err
		}
		defer snapshot.Close()
	}

	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	var tupleBuf [128]byte
	var tupleArena []byte
	var seenUnique map[string]struct{}
	if len(candidates) > 1 {
		seenUnique = make(map[string]struct{}, len(candidates))
	}

	seeds := make([]seedDocument, 0, len(candidates))
	scratch := c.pointRaw[:0]
	defer func() { c.pointRaw = scratch[:0] }()
	stagedBytes := 0
	cancellable := contextCanCancel(ctx)

	for i := range candidates {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
		}
		candidate := candidates[i]
		tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], candidate.document, compiledIdx)
		if tupleErr != nil {
			return nil, tupleErr
		}
		if present && seenUnique != nil {
			if _, dup := seenUnique[string(tuple)]; dup {
				if tree.OnConflictDoNothing {
					continue
				}
				return nil, fmt.Errorf(
					"%w: ON CONFLICT DO UPDATE command cannot affect row a second time on unique index %q",
					ErrUpsertCardinality, targetIdx.Name,
				)
			}
			start := len(tupleArena)
			tupleArena = append(tupleArena, tuple...)
			seenUnique[byteview.String(tupleArena[start:len(tupleArena):len(tupleArena)])] = struct{}{}
		}

		var (
			existingKey string
			found       bool
		)
		if present && snapshot != nil {
			existingKey, scratch, found, err = findUniqueConflictRowLocked(
				ctx, t, snapshot, compiledIdx, candidate.document, tuple,
				&workspace, &masks, scratch[:0], limits.MaxKeyBytes,
			)
			if err != nil {
				return nil, err
			}
		}

		if found {
			if tree.OnConflictDoNothing {
				continue
			}
			finalDocument, matched, matErr := materializeConflictUpdateWithMeta(
				statement, &c.exec, scratch, candidate.document, args,
				limits.MaxDocumentBytes, t.meta, &c.seqSession,
			)
			if matErr != nil {
				return nil, matErr
			}
			if !matched {
				continue
			}
			finalDocument, err = applyGeneratedColumns(finalDocument, t.meta, limits.MaxDocumentBytes, false)
			if err != nil {
				return nil, err
			}
			if err := validateDocument(
				t.schema, finalDocument, limits.MaxDocumentBytes, &c.insertTape,
			); err != nil {
				return nil, err
			}
			if err := validateCheckConstraints(t.meta, finalDocument); err != nil {
				return nil, err
			}
			if err := c.checkUpsertShardKeyImmutable(tree.Table, scratch, finalDocument); err != nil {
				return nil, err
			}
			finalKey, err := tableDocumentKey(t, finalDocument, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if finalKey != existingKey {
				return nil, fmt.Errorf(
					"%w: conflict replacement key %q does not match existing key %q",
					ErrUpdatePrimaryKey, finalKey, existingKey,
				)
			}
			if len(existingKey) > limits.MaxBatchBytes-stagedBytes ||
				len(finalDocument) > limits.MaxBatchBytes-stagedBytes-len(existingKey) {
				return nil, fmt.Errorf(
					"vibedb: INSERT conflict action exceeds the %d-byte mutation batch limit for table %q: %w",
					limits.MaxBatchBytes, tree.Table, durable.ErrBatchTooLarge,
				)
			}
			seeds = append(seeds, seedDocument{key: existingKey, document: finalDocument})
			stagedBytes += len(existingKey) + len(finalDocument)
			continue
		}

		// Non-conflicting on target unique index: PK conflict is NOT arbitrated
		// by this conflict target and must still fail with ErrDuplicatePrimaryKey.
		if snapshot != nil {
			pkExists, pkErr := snapshotContainsKeyForTable(t, snapshot, byteview.Bytes(candidate.key))
			if pkErr != nil {
				return nil, pkErr
			}
			if pkExists {
				return nil, fmt.Errorf("%w: %q already exists", ErrDuplicatePrimaryKey, candidate.key)
			}
		}
		if len(candidate.key) > limits.MaxBatchBytes-stagedBytes ||
			len(candidate.document) > limits.MaxBatchBytes-stagedBytes-len(candidate.key) {
			return nil, fmt.Errorf(
				"vibedb: INSERT conflict action exceeds the %d-byte mutation batch limit for table %q: %w",
				limits.MaxBatchBytes, tree.Table, durable.ErrBatchTooLarge,
			)
		}
		seeds = append(seeds, seedDocument{key: candidate.key, document: candidate.document})
		stagedBytes += len(candidate.key) + len(candidate.document)
	}

	_ = conflictUpdate
	return seeds, nil
}

// captureUniqueInsertConflictImagesLocked mirrors captureInsertConflictImagesLocked
// when ON CONFLICT targets a secondary UNIQUE constraint/index rather than the
// primary key.
func (s *stmt) captureUniqueInsertConflictImagesLocked(
	ctx context.Context,
	args []any,
	t *table,
	targetIdx *indexMeta,
	limits durable.Options,
	visit func(key, before, after []byte) error,
) error {
	statement := s.mutation
	tree := statement.Tree().Insert
	c := s.conn
	conflictUpdate := tree.OnConflictUpdate
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tree.Table, mutationTargetRelation(tree.Table, tree.Alias),
			t.meta, conflictUpdate,
		); err != nil {
			return err
		}
		if err := validateColumnAssignmentBindings(conflictUpdate.Assignments, args); err != nil {
			return err
		}
		if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return err
		}
	}
	compiledIdx, err := compileSingleUniqueIndex(targetIdx)
	if err != nil {
		return err
	}

	candidates := make([]seedDocument, 0, len(tree.Rows))
	var seenPK map[string]struct{}
	if len(tree.Rows) > 1 {
		seenPK = make(map[string]struct{}, len(tree.Rows))
	}
	candidateBytes := 0
	for i := range tree.Rows {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		document, key, err := resolveInsertRow(
			statement, tree, &tree.Rows[i], args,
			t.meta, t.primary, limits, &c.seqSession,
		)
		if err == nil && len(t.primaries) > 1 {
			key, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		}
		if err != nil {
			return err
		}
		if err := validateDocument(t.schema, document, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return err
		}
		if err := validateCheckConstraints(t.meta, document); err != nil {
			return err
		}
		if _, dupPK := seenPK[key]; dupPK {
			return fmt.Errorf("%w: %q appears twice in one VALUES batch", ErrDuplicatePrimaryKey, key)
		}
		if seenPK != nil {
			seenPK[key] = struct{}{}
		}
		if len(key) > limits.MaxBatchBytes-candidateBytes ||
			len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
			return fmt.Errorf(
				"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		candidateBytes += len(key) + len(document)
		candidates = append(candidates, seedDocument{key: key, document: document})
	}
	if err := c.routeInsertSeeds(tree.Table, candidates); err != nil {
		return err
	}

	type capturedConflictRow struct {
		key    []byte
		before []byte
		after  []byte
	}
	captured := make([]capturedConflictRow, 0, len(candidates))
	postimages := make([]seedDocument, 0, len(candidates))

	var snapshot *durable.Snapshot
	if t.collection != nil {
		snapshot, err = t.collection.Snapshot()
		if err != nil {
			return err
		}
		defer snapshot.Close()
	}

	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	var tupleBuf [128]byte
	var tupleArena []byte
	var seenUnique map[string]struct{}
	if len(candidates) > 1 {
		seenUnique = make(map[string]struct{}, len(candidates))
	}
	scratch := c.pointRaw[:0]
	defer func() { c.pointRaw = scratch[:0] }()

	for i := range candidates {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		cand := candidates[i]
		tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], cand.document, compiledIdx)
		if tupleErr != nil {
			return tupleErr
		}
		if present && seenUnique != nil {
			if _, dup := seenUnique[string(tuple)]; dup {
				if tree.OnConflictDoNothing {
					continue
				}
				return fmt.Errorf(
					"%w: ON CONFLICT DO UPDATE command cannot affect row a second time on unique index %q",
					ErrUpsertCardinality, targetIdx.Name,
				)
			}
			start := len(tupleArena)
			tupleArena = append(tupleArena, tuple...)
			seenUnique[byteview.String(tupleArena[start:len(tupleArena):len(tupleArena)])] = struct{}{}
		}

		var (
			existingKey string
			found       bool
		)
		if present && snapshot != nil {
			existingKey, scratch, found, err = findUniqueConflictRowLocked(
				ctx, t, snapshot, compiledIdx, cand.document, tuple,
				&workspace, &masks, scratch[:0], limits.MaxKeyBytes,
			)
			if err != nil {
				return err
			}
		}

		if !found {
			if snapshot != nil {
				pkExists, pkErr := snapshotContainsKeyForTable(t, snapshot, byteview.Bytes(cand.key))
				if pkErr != nil {
					return pkErr
				}
				if pkExists {
					return fmt.Errorf("%w: %q already exists", ErrDuplicatePrimaryKey, cand.key)
				}
			}
			canonAfter, err := canonicalMutationCapturePostimage(cand.document, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			captured = append(captured, capturedConflictRow{
				key:    []byte(cand.key),
				before: nil,
				after:  canonAfter,
			})
			postimages = append(postimages, seedDocument{key: cand.key, document: canonAfter})
			continue
		}

		beforeCopy := append([]byte(nil), scratch...)
		if tree.OnConflictDoNothing {
			captured = append(captured, capturedConflictRow{
				key:    []byte(existingKey),
				before: beforeCopy,
				after:  beforeCopy,
			})
			continue
		}
		finalDoc, matched, matErr := materializeConflictUpdate(
			statement, &c.exec, scratch, cand.document, args, limits.MaxDocumentBytes,
		)
		if matErr != nil {
			return matErr
		}
		if !matched {
			captured = append(captured, capturedConflictRow{
				key:    []byte(existingKey),
				before: beforeCopy,
				after:  beforeCopy,
			})
			continue
		}
		finalDoc, err = applyUpdateAssignmentDefaults(finalDoc, conflictUpdate.Assignments, t.meta, limits.MaxDocumentBytes, &c.seqSession)
		if err != nil {
			return err
		}
		finalDoc, err = applyGeneratedColumns(finalDoc, t.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(t.schema, finalDoc, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return err
		}
		if err := validateCheckConstraints(t.meta, finalDoc); err != nil {
			return err
		}
		if err := c.checkUpsertShardKeyImmutable(tree.Table, scratch, finalDoc); err != nil {
			return err
		}
		newKey, err := tableDocumentKey(t, finalDoc, limits.MaxKeyBytes)
		if err != nil {
			return err
		}
		if newKey != existingKey {
			return fmt.Errorf(
				"%w: replacement key %q does not match existing key %q",
				ErrUpdatePrimaryKey, newKey, existingKey,
			)
		}
		canonAfter, err := canonicalMutationCapturePostimage(finalDoc, limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
		captured = append(captured, capturedConflictRow{
			key:    []byte(existingKey),
			before: beforeCopy,
			after:  canonAfter,
		})
		postimages = append(postimages, seedDocument{key: existingKey, document: canonAfter})
	}

	if err := validateTableUniquePostimages(ctx, t, postimages, nil); err != nil {
		return err
	}
	for i := range captured {
		if err := visit(captured[i].key, captured[i].before, captured[i].after); err != nil {
			return err
		}
	}
	return nil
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
