package driver

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// materializeUpdateFromJoinLocked executes the compiled UPDATE ... FROM join
// projection and materializes, validates, and routes every post-image document
// (deduplicating target keys so the first matching join row wins, matching
// PostgreSQL UPDATE ... FROM semantics).
func (c *conn) materializeUpdateFromJoinLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	jf *query.Statement,
	args []any,
	t *table,
	assignments []sqlast.UpdateAssignment,
	limits durable.Options,
	canonicalize bool,
	joined *joinedReturning,
) ([]string, []seedDocument, error) {
	cursor, err := c.runJoinFilterLocked(ctx, statement.Tree().Update.Filter, jf, args, t)
	if err != nil {
		return nil, nil, err
	}
	seen := make(map[string]struct{})
	var seeds []seedDocument
	var keys []string
	var patchBuf [8]jsonObjectPatch
	patches := patchBuf[:0]
	if len(assignments) > len(patchBuf) {
		patches = make([]jsonObjectPatch, len(assignments))
	} else {
		patches = patchBuf[:len(assignments)]
	}
	stagedBytes := 0
	var routeScratch []byte
	for cursor.Next() {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, nil, err
		}
		oldDoc := cursor.Cell(0).Payload()
		key, err := joinedTargetKey(t, &cursor, limits.MaxKeyBytes)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		for i, a := range assignments {
			cell := cursor.Cell(1 + i)
			val := cell.JSON()
			if cell.IsNull() || len(val) == 0 {
				val = jsonNullBytes
			} else if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
					val = integer
				}
			}
			patches[i] = jsonObjectPatch{
				column: a.Column,
				value:  val,
			}
		}
		patched, err := patchJSONObject(oldDoc, patches, limits.MaxDocumentBytes)
		if err != nil {
			return nil, nil, err
		}
		patched, err = applyUpdateAssignmentDefaults(
			patched, assignments, t.meta, limits.MaxDocumentBytes, c.exprEnv(&c.seqSession),
		)
		if err != nil {
			return nil, nil, err
		}
		patched, err = applyGeneratedColumns(patched, t.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return nil, nil, err
		}
		if canonicalize {
			patched, err = canonicalMutationCapturePostimage(patched, limits.MaxDocumentBytes)
			if err != nil {
				return nil, nil, err
			}
		}
		if err := validateDocument(t.schema, patched, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return nil, nil, err
		}
		if err := validateCheckConstraints(t.meta, patched, c.sqlClock()); err != nil {
			return nil, nil, err
		}
		routeScratch, err = c.routeUpdateInto(statement, args, patched, routeScratch[:0])
		if err != nil {
			return nil, nil, err
		}
		if !isSyntheticRowID(t.meta.PrimaryKey) {
			newKey, err := tableDocumentKey(t, patched, limits.MaxKeyBytes)
			if err != nil {
				return nil, nil, err
			}
			if newKey != key {
				return nil, nil, fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, key,
				)
			}
		}
		if len(key) > limits.MaxBatchBytes-stagedBytes ||
			len(patched) > limits.MaxBatchBytes-stagedBytes-len(key) {
			return nil, nil, fmt.Errorf(
				"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
				limits.MaxBatchBytes, statement.Table(), durable.ErrBatchTooLarge,
			)
		}
		stagedBytes += len(key) + len(patched)
		joined.capture(&cursor, statement.Tree().Update)
		keys = append(keys, key)
		seeds = append(seeds, seedDocument{key: key, document: patched})
	}
	if tableHasUniqueIndexes(t) && len(seeds) > 0 {
		if err := validateTableUniquePostimages(ctx, t, seeds, keys); err != nil {
			return nil, nil, err
		}
	}
	if len(seeds) > 0 {
		if err := c.db.validateExcludeConstraintsLocked(statement.Table(), seeds, keys, true); err != nil {
			return nil, nil, err
		}
	}
	return keys, seeds, nil
}

// Ownership of keys passes to staged writes and conflict tracking, which
// can outlive the join cursor. Validate the binary row ID before staging.
func joinedTargetKey(t *table, cursor *query.Cursor, maxKeyBytes int) (string, error) {
	if !isSyntheticRowID(t.meta.PrimaryKey) {
		return tableDocumentKey(t, cursor.Cell(0).Payload(), maxKeyBytes)
	}
	key := cursor.TargetKey()
	if len(key) != syntheticRowIDKeyBytes || key[0] != 1 {
		return "", fmt.Errorf("vibedb: missing physical key for joined mutation")
	}
	return strings.Clone(key), nil
}

func runMutationJoin(jf *query.Statement, exec *query.Exec, src query.Source, args []any, t *table) (query.Cursor, error) {
	if t != nil && isSyntheticRowID(t.meta.PrimaryKey) {
		if t.isColumnar() {
			return query.Cursor{}, fmt.Errorf("vibedb: columnar joined mutations require a primary key")
		}
		return jf.RunWithTargetKeysInto(exec, src, args)
	}
	return jf.RunInto(exec, src, args)
}

// joinedReturning owns only the projected source cells of each winning row.
// A join cursor borrows the executor, which validation and later writes can
// reuse. Keep these values separate from the postimages sent to storage.
type joinedReturning struct {
	values  []byte
	ends    []int
	scratch []byte
}

func (r *joinedReturning) capture(cur *query.Cursor, upd *sqlast.UpdateStmt) {
	if r == nil || len(upd.ReturningSources) == 0 {
		return
	}
	for i := range upd.ReturningSources {
		r.values = append(r.values, ',')
		r.values = cur.Cell(1 + len(upd.Assignments) + i).AppendJSON(r.values)
	}
	r.ends = append(r.ends, len(r.values))
}

func (r *joinedReturning) document(i int, postimage []byte) []byte {
	if r == nil || len(r.ends) == 0 {
		return postimage
	}
	start := 0
	if i > 0 {
		start = r.ends[i-1]
	}
	buf := append(r.scratch[:0], '[')
	buf = append(buf, postimage...)
	buf = append(buf, r.values[start:r.ends[i]]...)
	r.scratch = append(buf, ']')
	return r.scratch
}
