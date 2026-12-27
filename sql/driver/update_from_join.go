package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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
	cursor, err := c.runJoinFilterLocked(ctx, statement.Tree().Update.Filter, jf, statement.JoinKey(), args, t)
	if err != nil {
		return nil, nil, err
	}
	var seen bytemap.Set
	var seeds []seedDocument
	var keys []string
	var patchBuf [8]jsonObjectPatch
	var patches []jsonObjectPatch
	var singleBuf [8]singlePassJSONPatch
	var singlePatches []singlePassJSONPatch
	if len(assignments) > len(patchBuf) {
		patches = make([]jsonObjectPatch, len(assignments))
		singlePatches = make([]singlePassJSONPatch, len(assignments))
	} else {
		patches = patchBuf[:len(assignments)]
		singlePatches = singleBuf[:len(assignments)]
	}
	stagedBytes := 0
	var routeScratch, oldScratch, keyBuf, keyScratch, patchedBuf []byte
	for cursor.Next() {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, nil, err
		}
		keyBuf, key, err := joinedTargetKeyInto(t, &cursor, statement.JoinKey(), limits.MaxKeyBytes, keyBuf[:0], &keyScratch)
		if err != nil {
			return nil, nil, err
		}
		if key == "" {
			if !seen.Add(keyBuf) {
				continue
			}
			key = string(keyBuf)
		} else if !seen.AddString(key) {
			continue
		}
		oldDoc := cursor.Cell(0).Payload()
		if statement.JoinKey() != 0 {
			var found bool
			if oldScratch, found, err = t.collection.LatestAppendDocument(oldScratch[:0], byteview.Bytes(key)); err != nil {
				return nil, nil, err
			}
			if !found {
				return nil, nil, ErrTransactionConflict
			}
			oldDoc = oldScratch
		}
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
			singlePatches[i] = singlePassJSONPatch{
				column: a.Column,
				value:  val,
			}
		}
		var patched []byte
		if out, ok := patchJSONObjectSinglePass(patchedBuf[:0], oldDoc, singlePatches, limits.MaxDocumentBytes); ok {
			patchedBuf = out
			patched = out
		} else {
			patched, err = patchJSONObjectInto(patchedBuf[:0], oldDoc, patches, limits.MaxDocumentBytes)
			if err != nil {
				return nil, nil, err
			}
			if len(patched) > 0 && cap(patched) <= maxRetainedAccessBytes {
				patchedBuf = patched
			}
		}
		patched, err = applyUpdateAssignmentDefaults(
			patched, assignments, t.meta, limits.MaxDocumentBytes, c.exprEnv(),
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
		if len(patched) > 0 && len(patchedBuf) > 0 && &patched[0] == &patchedBuf[0] {
			owned := make([]byte, len(patched))
			copy(owned, patched)
			patched = owned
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
		if err := checkTableUnique(ctx, t, seeds); err != nil {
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
// joinedTargetKey is the key of the row a mutation's join matched. width is
// the statement's JoinKey.
func joinedTargetKey(t *table, cursor *query.Cursor, width, maxKeyBytes int) (string, error) {
	if width != 0 {
		var scratch []byte
		key, err := appendJoinedKey(nil, &scratch, t, cursor, width, maxKeyBytes)
		return byteview.String(key), err
	}
	if !isSyntheticRowID(t.meta.PrimaryKey) {
		return tableDocumentKey(t, cursor.Cell(0).Payload(), maxKeyBytes)
	}
	key := cursor.TargetKey()
	if len(key) != syntheticRowIDKeyBytes || key[0] != 1 {
		return "", fmt.Errorf("vibedb: missing physical key for joined mutation")
	}
	return strings.Clone(key), nil
}

// joinedTargetKeyInto extracts the key into keyBuf when width != 0 (returning
// ownedKey == ""), or returns an owned key string otherwise.
func joinedTargetKeyInto(
	t *table,
	cursor *query.Cursor,
	width, maxKeyBytes int,
	keyBuf []byte,
	scratch *[]byte,
) (outBuf []byte, ownedKey string, err error) {
	if width != 0 {
		outBuf, err = appendJoinedKey(keyBuf, scratch, t, cursor, width, maxKeyBytes)
		return outBuf, "", err
	}
	ownedKey, err = joinedTargetKey(t, cursor, 0, maxKeyBytes)
	return keyBuf, ownedKey, err
}

// appendJoinedKey appends the key whose width columns cursor selects.
func appendJoinedKey(dst []byte, scratch *[]byte, t *table, cursor *query.Cursor, width, maxKeyBytes int) ([]byte, error) {
	pointers := t.meta.PrimaryKeys
	if len(pointers) <= 1 {
		if width != 1 {
			return dst, errJoinedKeyWidth
		}
		return appendJoinedKeyColumn(dst, scratch, cursor.Cell(0), t.meta.PrimaryKey, maxKeyBytes)
	}
	if len(pointers) != width {
		return dst, errJoinedKeyWidth
	}
	start, last := len(dst), cursor.Width()-width
	for i, pointer := range pointers {
		cell := cursor.Cell(0)
		if i != 0 {
			cell = cursor.Cell(last + i)
		}
		var err error
		if dst, err = appendJoinedKeyColumn(dst, scratch, cell, pointer, maxKeyBytes-(len(dst)-start)); err != nil {
			return dst[:start], err
		}
	}
	return dst, nil
}

var errJoinedKeyWidth = errors.New("vibedb: internal mutation key width does not match its table")

func appendJoinedKeyColumn(dst []byte, scratch *[]byte, cell query.Cell, pointer string, maxKeyBytes int) ([]byte, error) {
	*scratch = cell.AppendJSON((*scratch)[:0])
	return rowkey.AppendJSON(dst, *scratch, pointer, maxKeyBytes)
}

// joinKeyColumns returns the primary key of a mutation's target as typed
// paths, or nil when its join has to select the whole row. The caller holds
// the catalog lock.
func (c *conn) joinKeyColumns(tree *sqlast.Statement, name string) []sqlast.PathExpr {
	if c.db == nil {
		return nil
	}
	if c.temps != nil && len(c.temps.tables) != 0 {
		// Writes that read temporary tables build new rows from the join's.
		if c.lookupTempTable(name) != nil {
			return nil
		}
		for _, dependency := range dmlExecutablePhysicalDependencies(tree) {
			if c.lookupTempTable(dependency.name) != nil {
				return nil
			}
		}
	}
	t := c.db.tables[name]
	if t == nil || t.meta == nil || t.isColumnar() || isSyntheticRowID(t.meta.PrimaryKey) {
		return nil
	}
	pointers := tableMetaPrimaryKeys(t.meta)
	key := make([]sqlast.PathExpr, 0, len(pointers))
	for _, pointer := range pointers {
		if len(pointer) < 2 || pointer[0] != '/' || strings.ContainsAny(pointer[1:], "/~") {
			return nil
		}
		segments := []sqlast.Segment{{Key: pointer[1:]}}
		key = append(key, sqlast.PathExpr{Segments: segments, Type: c.ResolveColumnType(name, segments)})
	}
	return key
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
