package driver

import (
	"bytes"
	"context"
	"fmt"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// updateRows computes the rows of one UPDATE, in PostgreSQL's order: SET and
// its defaults, BEFORE ROW triggers, generated columns, types and NOT NULL,
// CHECK, then the key.
type updateRows struct {
	conn      *conn
	statement *query.DMLStatement
	args      []any
	// document replaces the whole row when the statement has no SET list.
	document []byte
	// joined holds the SET values of a join-selected statement.
	joined     *joinTargets
	meta       *tableMeta
	schema     *store.Schema
	primary    vibejson.CompiledPointer
	primaries  []vibejson.CompiledPointer
	limits     durable.Options
	env        ExprEnv
	extensions *ext.Manager
	functions  *wasmFuncRegistry
	triggers   bool
	synthetic  bool
	tape       *[]vibejson.IndexEntry

	// Reused from row to row and between statements.
	set       columnUpdateScratch
	patches   []jsonObjectPatch
	evaluated query.Cursor
	image     []byte
	docs      []byte // the rows returned since Reset
	keys      []byte
}

// Reset implements dml.RowUpdater.
func (u *updateRows) Reset() { u.docs, u.keys = u.docs[:0], u.keys[:0] }

// end drops what the statement lent and keeps small buffers.
func (u *updateRows) end() {
	clear(u.patches)
	kept := updateRows{set: columnUpdateScratch{doc: u.set.doc, tape: u.set.tape}, patches: u.patches[:0], image: u.image, docs: u.docs[:0], keys: u.keys[:0]}
	if cap(kept.set.tape) > 16<<10 {
		kept.set.tape = nil
	}
	if cap(kept.docs) > maxRetainedAccessBytes {
		kept.docs = nil
	}
	if cap(kept.keys) > maxRetainedAccessBytes {
		kept.keys = nil
	}
	*u = kept
}

// UpdateRow implements dml.RowUpdater.
func (u *updateRows) UpdateRow(_ context.Context, row int, key, old []byte) ([]byte, []byte, error) {
	maxBytes := u.limits.MaxDocumentBytes
	document := u.document
	assignments := u.statement.Tree().Update.Assignments
	var err error
	switch {
	case u.joined != nil:
		u.patches = u.patches[:0]
		for i, value := range u.joined.row(row) {
			u.patches = append(u.patches, jsonObjectPatch{column: assignments[i].Column, value: value})
		}
		if document, err = patchJSONObject(old, u.patches, maxBytes); err != nil {
			return nil, nil, err
		}
		if document, err = applyUpdateAssignmentDefaults(document, assignments, u.meta, maxBytes, u.env); err != nil {
			return nil, nil, err
		}
	case len(assignments) != 0:
		var evaluated *query.Cursor
		if u.statement.HasUpdateExpressions() {
			if u.evaluated, err = u.statement.EvaluateUpdateExpressions(&u.conn.exec, old, u.args, maxBytes); err != nil {
				return nil, nil, err
			}
			evaluated = &u.evaluated
		}
		document, err = applyColumnAssignmentsInto(&u.set, old, nil, assignments, u.args, evaluated, maxBytes, u.meta, u.env)
		if err != nil {
			return nil, nil, err
		}
	}
	if u.triggers {
		document, err = rewriteTriggerImageReusing(&u.image, u.meta, document, old, sqlast.TriggerUpdate, maxBytes)
		if err != nil {
			return nil, nil, err
		}
	}
	document, err = applyGeneratedColumnsWithRuntime(document, u.meta, maxBytes, false, u.extensions, u.functions)
	if err != nil {
		return nil, nil, err
	}
	if err := validateDocument(u.schema, document, maxBytes, u.tape); err != nil {
		return nil, nil, err
	}
	if err := validateRowChecks(u.meta, document, !u.triggers, u.env); err != nil {
		return nil, nil, err
	}
	if err := u.conn.routeUpdate(u.statement, u.args, document); err != nil {
		return nil, nil, err
	}
	newKey := key
	if !u.synthetic {
		start := len(u.keys)
		if u.keys, err = u.appendKey(u.keys, document); err != nil {
			return nil, nil, err
		}
		newKey = u.keys[start:len(u.keys):len(u.keys)]
		if len(assignments) == 0 && !bytes.Equal(newKey, key) {
			return nil, nil, fmt.Errorf("%w: replacement key %q does not match selected key %q", ErrUpdatePrimaryKey, newKey, key)
		}
	}
	if len(document) == 0 || len(u.document) != 0 && &document[0] == &u.document[0] {
		return newKey, document, nil
	}
	// The next row reuses the buffers this one was built in.
	start := len(u.docs)
	u.docs = append(u.docs, document...)
	return newKey, u.docs[start:len(u.docs):len(u.docs)], nil
}

func (u *updateRows) appendKey(dst, document []byte) ([]byte, error) {
	if len(u.primaries) <= 1 {
		dst, _, err := appendDocumentKey(dst, document, u.meta.PrimaryKey, u.primary, u.limits.MaxKeyBytes)
		return dst, err
	}
	start := len(dst)
	for i, primary := range u.primaries {
		var err error
		dst, _, err = appendDocumentKey(dst, document, u.meta.PrimaryKeys[i], primary, u.limits.MaxKeyBytes-(len(dst)-start))
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

// rowRemovals runs the BEFORE ROW triggers of a DELETE.
type rowRemovals struct {
	meta     *tableMeta
	maxBytes int
}

// Apply implements dml.Rules.
func (r *rowRemovals) Apply(_ context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	for i := from; i < in.Len(); i++ {
		key, old := in.Old(i)
		if _, err := rewriteTriggerImagesInto(nil, r.meta, nil, old, sqlast.TriggerDelete, r.maxBytes); err != nil {
			return i - from, err
		}
		out.Delete(key, old)
	}
	return in.Len() - from, nil
}
