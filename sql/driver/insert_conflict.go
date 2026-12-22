package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// validateConflictAction checks an ON CONFLICT DO UPDATE clause and its
// arguments before any row is read. A statement without one passes.
func validateConflictAction(statement *query.DMLStatement, table string, meta *tableMeta, args []any) error {
	tree := statement.Tree().Insert
	action := tree.OnConflictUpdate
	if action == nil {
		return nil
	}
	if err := validateUpsertConflictAction(table, mutationTargetRelation(table, tree.Alias), meta, action); err != nil {
		return err
	}
	if err := validateColumnAssignmentBindings(action.Assignments, args); err != nil {
		return err
	}
	return statement.ValidateConflictUpdateExpressionBindings(args)
}

// conflictCandidates resolves every VALUES row before any conflict is looked
// up. A key that appears twice fails, unless DO NOTHING arbitrates the
// primary key itself, which keeps the first. With any unique index
// arbitrating, resolve decides, since the first may itself be skipped.
func (f *valuesInsert) conflictCandidates(ctx context.Context, arbiter *indexMeta, limits durable.Options) ([]seedDocument, error) {
	rows := f.insert.Rows
	candidates := make([]seedDocument, 0, len(rows))
	seen := make(map[string]struct{}, len(rows))
	size := 0
	for i := range rows {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		document, key, err := f.row(&rows[i])
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[key]; duplicate {
			switch {
			case arbitratesEveryIndex(f.insert, f.rows.meta):
			case arbiter != nil:
				return nil, fmt.Errorf("%w: %q appears twice in one VALUES batch", ErrDuplicatePrimaryKey, key)
			case f.insert.OnConflictDoNothing:
				continue
			default:
				return nil, fmt.Errorf("%w: candidate key %q appears twice in one VALUES batch", ErrUpsertCardinality, key)
			}
		}
		seen[key] = struct{}{}
		if len(key)+len(document) > limits.MaxBatchBytes-size {
			return nil, fmt.Errorf("vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				limits.MaxBatchBytes, durable.ErrBatchTooLarge)
		}
		size += len(key) + len(document)
		candidates = append(candidates, seedDocument{key: key, document: document})
	}
	return candidates, nil
}

// arbitratesEveryIndex reports ON CONFLICT DO NOTHING without a target on a
// table with unique indexes: a row that meets a conflict on any of them, or
// on the primary key, is skipped.
func arbitratesEveryIndex(insert *sqlast.InsertStmt, meta *tableMeta) bool {
	return insert.OnConflictDoNothing && insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 &&
		meta != nil && slices.ContainsFunc(meta.Indexes, func(index indexMeta) bool { return index.Unique })
}

// conflictRows is what an INSERT ... ON CONFLICT reads: a snapshot, or a
// transaction's view of its table. Both append the stored row to dst.
type conflictRows interface {
	appendRow(dst []byte, key string) ([]byte, bool, error)
	// appendUnique finds the row that holds tuple, document's key in index.
	appendUnique(ctx context.Context, dst []byte, index compiledUniqueIndex, document, tuple []byte) (row []byte, key string, found bool, err error)
}

// insertConflicts arbitrates the candidates of one INSERT ... ON CONFLICT,
// by the primary key or, with arbiter set, by a unique index.
type insertConflicts struct {
	conn       *conn
	statement  *query.DMLStatement
	args       []any
	table      string
	schema     *store.Schema
	meta       *tableMeta
	limits     durable.Options
	arbiter    *indexMeta
	rowActions bool
	rows       conflictRows
	key        func(document []byte) (string, error)
}

// resolve calls emit for each candidate in order. before is the row it
// conflicts with, nil for a new row, and is valid only during the call. after
// is the row to store, nil when the statement leaves before as it is.
func (r *insertConflicts) resolve(ctx context.Context, candidates []seedDocument, emit func(key string, before, after []byte) error) error {
	tree := r.statement.Tree().Insert
	if arbitratesEveryIndex(tree, r.meta) {
		return r.skipConflicts(ctx, candidates, emit)
	}
	var index compiledUniqueIndex
	var seen map[string]struct{}
	if r.arbiter != nil {
		var err error
		if index, err = compileSingleUniqueIndex(r.arbiter); err != nil {
			return err
		}
		seen = make(map[string]struct{}, len(candidates))
	}
	key := r.key
	if r.meta != nil && isSyntheticRowID(r.meta.PrimaryKey) {
		key = nil
	}
	scratch := r.conn.pointRaw[:0]
	defer func() { r.conn.pointRaw = scratch[:0] }()
	var tuple []byte
	for i := range candidates {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		candidate := &candidates[i]
		existing, found := candidate.key, false
		var err error
		if r.arbiter != nil {
			var present bool
			if tuple, present, err = appendUniqueTupleKey(tuple[:0], candidate.document, index); err != nil {
				return err
			}
			if present {
				if _, again := seen[byteview.String(tuple)]; again {
					if tree.OnConflictDoNothing {
						continue
					}
					return fmt.Errorf("%w: ON CONFLICT DO UPDATE command cannot affect row a second time on unique index %q",
						ErrUpsertCardinality, r.arbiter.Name)
				}
				seen[string(tuple)] = struct{}{}
				if scratch, existing, found, err = r.rows.appendUnique(ctx, scratch[:0], index, candidate.document, tuple); err != nil {
					return err
				}
			}
			if !found {
				// The index does not arbitrate a primary key conflict.
				if scratch, found, err = r.rows.appendRow(scratch[:0], candidate.key); err != nil {
					return err
				}
				if found {
					return fmt.Errorf("%w: %q already exists", ErrDuplicatePrimaryKey, candidate.key)
				}
			}
		} else if scratch, found, err = r.rows.appendRow(scratch[:0], candidate.key); err != nil {
			return err
		}
		switch {
		case !found:
			err = emit(candidate.key, nil, candidate.document)
		case tree.OnConflictDoNothing:
			err = emit(existing, scratch, nil)
		default:
			var after []byte
			after, _, err = r.conn.resolveConflictUpdateDocument(
				r.statement, r.table, existing, scratch, candidate.document, r.args,
				r.schema, r.meta, r.limits, &r.conn.insertTape, key, r.rowActions,
			)
			if err == nil {
				err = emit(existing, scratch, after)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// skipConflicts emits the candidates that conflict with no stored row and no
// earlier emitted one, on the primary key or any unique index.
func (r *insertConflicts) skipConflicts(ctx context.Context, candidates []seedDocument, emit func(key string, before, after []byte) error) error {
	indexes, err := compileUniqueIndexes(r.meta.Indexes)
	if err != nil {
		return err
	}
	keys := make(map[string]struct{}, len(candidates))
	claimed := make([]map[string]struct{}, len(indexes))
	for i := range claimed {
		claimed[i] = make(map[string]struct{}, len(candidates))
	}
	scratch := r.conn.pointRaw[:0]
	defer func() { r.conn.pointRaw = scratch[:0] }()
	tuples := make([][]byte, len(indexes))
candidate:
	for i := range candidates {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		row := &candidates[i]
		if _, again := keys[row.key]; again {
			continue
		}
		var found bool
		if scratch, found, err = r.rows.appendRow(scratch[:0], row.key); err != nil {
			return err
		} else if found {
			continue
		}
		for j := range indexes {
			var present bool
			if tuples[j], present, err = appendUniqueTupleKey(tuples[j][:0], row.document, indexes[j]); err != nil {
				return err
			}
			if !present { // a NULL never conflicts
				tuples[j] = tuples[j][:0]
				continue
			}
			if _, again := claimed[j][byteview.String(tuples[j])]; again {
				continue candidate
			}
			if scratch, _, found, err = r.rows.appendUnique(ctx, scratch[:0], indexes[j], row.document, tuples[j]); err != nil {
				return err
			} else if found {
				continue candidate
			}
		}
		keys[row.key] = struct{}{}
		for j := range tuples {
			if len(tuples[j]) != 0 {
				claimed[j][string(tuples[j])] = struct{}{}
			}
		}
		if err := emit(row.key, nil, row.document); err != nil {
			return err
		}
	}
	return nil
}

// tableConflicts arbitrates against t's committed rows. close ends the read.
func (c *conn) tableConflicts(statement *query.DMLStatement, args []any, t *table, arbiter *indexMeta, limits durable.Options) (r *insertConflicts, close func(), err error) {
	rows := &snapshotConflictRows{table: t, maxKeyBytes: limits.MaxKeyBytes}
	if t.collection != nil {
		if err := t.collection.SnapshotInto(&c.insertSnapshot); err != nil {
			return nil, nil, err
		}
		rows.snapshot = &c.insertSnapshot
	}
	return &insertConflicts{
		conn: c, statement: statement, args: args, table: statement.Tree().Insert.Table,
		schema: t.schema, meta: t.meta, limits: limits, arbiter: arbiter, rows: rows,
		key: func(document []byte) (string, error) { return tableDocumentKey(t, document, limits.MaxKeyBytes) },
	}, rows.close, nil
}

// resolveConflictSeeds returns the rows an INSERT ... ON CONFLICT stores in t.
func (c *conn) resolveConflictSeeds(ctx context.Context, statement *query.DMLStatement, args []any, t *table, arbiter *indexMeta, candidates []seedDocument, limits durable.Options) ([]seedDocument, error) {
	conflicts, closeRows, err := c.tableConflicts(statement, args, t, arbiter, limits)
	if err != nil {
		return nil, err
	}
	defer closeRows()
	seeds := make([]seedDocument, 0, len(candidates))
	size := 0
	err = conflicts.resolve(ctx, candidates, func(key string, _, after []byte) error {
		if after == nil {
			return nil
		}
		if len(key)+len(after) > limits.MaxBatchBytes-size {
			return fmt.Errorf("vibedb: INSERT conflict action exceeds the %d-byte mutation batch limit for table %q: %w",
				limits.MaxBatchBytes, conflicts.table, durable.ErrBatchTooLarge)
		}
		size += len(key) + len(after)
		seeds = append(seeds, seedDocument{key: key, document: after})
		return nil
	})
	return seeds, err
}

type snapshotConflictRows struct {
	table       *table
	snapshot    *durable.Snapshot
	maxKeyBytes int
	workspace   durable.IndexWorkspace
	masks       []store.Mask
}

func (s *snapshotConflictRows) close() {
	s.workspace.Release()
	if s.snapshot != nil {
		_ = s.snapshot.Close()
	}
}

func (s *snapshotConflictRows) appendRow(dst []byte, key string) ([]byte, bool, error) {
	if s.snapshot == nil {
		return dst, false, nil
	}
	return snapshotAppendRawForTable(s.table, s.snapshot, dst, byteview.Bytes(key))
}

func (s *snapshotConflictRows) appendUnique(ctx context.Context, dst []byte, index compiledUniqueIndex, document, tuple []byte) ([]byte, string, bool, error) {
	key, row, found, err := findUniqueConflictRowLocked(ctx, s.table, s.snapshot, index, document, tuple,
		&s.workspace, &s.masks, dst, s.maxKeyBytes)
	return row, key, found, err
}

type txConflictRows struct {
	tx        *tx
	state     *txTable
	indexes   []string // physical indexes the snapshot holds
	workspace durable.IndexWorkspace
	masks     []store.Mask
}

func newTxConflictRows(t *tx, state *txTable) *txConflictRows {
	r := &txConflictRows{tx: t, state: state}
	if state.snapshot != nil && !state.truncated && (state.incarnation == nil || !state.incarnation.isColumnar()) {
		for _, info := range state.snapshot.AppendIndexes(nil) {
			r.indexes = append(r.indexes, info.Name)
		}
	}
	return r
}

func (r *txConflictRows) appendRow(dst []byte, key string) ([]byte, bool, error) {
	r.tx.trackSerializablePointRead(r.state, key)
	return r.state.appendRaw(dst, key)
}

func (r *txConflictRows) appendUnique(ctx context.Context, dst []byte, index compiledUniqueIndex, document, tuple []byte) ([]byte, string, bool, error) {
	key, row, found, err := findUniqueConflictRowInTxLocked(ctx, r.state, index, document, tuple, slices.Contains(r.indexes, index.name),
		&r.workspace, &r.masks, dst, r.state.limits.MaxKeyBytes)
	if found {
		r.tx.trackSerializablePointRead(r.state, key)
	}
	return row, key, found, err
}

// captureInsertConflictImagesLocked evaluates an INSERT ... ON CONFLICT and
// visits each row's images without storing anything. Every row is computed
// and checked before the first visit.
func (s *stmt) captureInsertConflictImagesLocked(ctx context.Context, args []any, t *table, limits durable.Options, visit func(key, before, after []byte) error) error {
	c, statement := s.conn, s.mutation
	tree := statement.Tree().Insert
	if !tree.HasConflictAction() {
		return errors.New("vibedb: mutation image capture requires INSERT ON CONFLICT")
	}
	if tree.Source != nil {
		return sqlast.NewFeatureNotSupportedError(statement.SQL(), tree.SourcePos,
			"mutation image capture does not support INSERT ... SELECT with ON CONFLICT")
	}
	arbiter, err := resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
	if err != nil {
		return err
	}
	if err := validateConflictAction(statement, tree.Table, t.meta, args); err != nil {
		return err
	}
	inserts := valuesInsert{
		rows:      newInsertRows(t.meta, t.schema, tree.Overriding, c.exprEnv(&c.seqSession), limits.MaxDocumentBytes, &c.insertTape),
		statement: statement, insert: tree, args: args,
		primary: t.primary, primaries: t.primaries, maxKeyBytes: limits.MaxKeyBytes,
	}
	if inserts.rows.triggers {
		return errTriggerShape
	}
	candidates, err := inserts.conflictCandidates(ctx, arbiter, limits)
	if err != nil {
		return err
	}
	if err := c.routeInsertSeeds(tree.Table, candidates); err != nil {
		return err
	}
	conflicts, closeRows, err := c.tableConflicts(statement, args, t, arbiter, limits)
	if err != nil {
		return err
	}
	defer closeRows()
	type image struct{ key, before, after []byte }
	images := make([]image, 0, len(candidates))
	postimages := make([]seedDocument, 0, len(candidates))
	err = conflicts.resolve(ctx, candidates, func(key string, before, after []byte) error {
		row := image{key: []byte(key), before: bytes.Clone(before)}
		if after == nil {
			row.after = row.before
		} else {
			var err error
			if row.after, err = canonicalMutationCapturePostimage(after, limits.MaxDocumentBytes); err != nil {
				return err
			}
			postimages = append(postimages, seedDocument{key: key, document: row.after})
		}
		images = append(images, row)
		return nil
	})
	if err != nil {
		return err
	}
	if arbiter != nil {
		if err := validateTableUniquePostimages(ctx, t, postimages, nil); err != nil {
			return err
		}
	}
	for _, row := range images {
		if err := visit(row.key, row.before, row.after); err != nil {
			return err
		}
	}
	return nil
}
