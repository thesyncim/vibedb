package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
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
	joined      *joinTargets
	meta        *tableMeta
	schema      *store.Schema
	primary     vibejson.CompiledPointer
	primaries   []vibejson.CompiledPointer
	limits      durable.Options
	env         ExprEnv
	extensions  *ext.Manager
	functions   *wasmFuncRegistry
	triggers    bool
	synthetic   bool
	oneRow      bool // file statement with exactly one selected key
	triggerPlan *localTriggerPlan
	tape        *[]vibejson.IndexEntry

	// Reused from row to row and between statements.
	set       columnUpdateScratch
	patches   []jsonObjectPatch
	sp        []singlePassJSONPatch
	patchBuf  []byte
	evaluated query.Cursor
	image     []byte
	docs      []byte // the rows returned since Reset
	keys      []byte
	values    []byte // the SET list as an object
	lanes     []*updateRows
	plan      updatePlan
}

// updatePlan is what the SET list of a statement allows, once it is known.
type updatePlan uint8

const (
	updateUnplanned updatePlan = iota
	updateInOrder              // a row takes every rule, one after another
	updateAlone                // a row depends on nothing but its old row and values
	updateKeepsKey             // and keeps its key
)

// planUpdate tells how much of a row's work the statement needs. A SET list
// that a join computed, without defaults, triggers, generated columns, checks
// or shards, changes the columns that it names and nothing else.
func (u *updateRows) planUpdate() updatePlan {
	if u.joined == nil || u.triggers || u.meta.hasGeneratedColumns() ||
		len(u.meta.Checks)+len(u.meta.Triggers) != 0 || u.conn.clusterBinding(u.statement.Table()) != nil {
		return updateInOrder
	}
	plan := updateKeepsKey
	var pointer []byte
	for _, assignment := range u.statement.Tree().Update.Assignments {
		if assignment.Value.Kind == sqlast.OperandDefault {
			return updateInOrder
		}
		pointer = appendUpdateColumnPointer(pointer[:0], assignment.Column)
		if !u.synthetic && (pointerWithin(u.meta.PrimaryKey, pointer) ||
			slices.ContainsFunc(u.meta.PrimaryKeys, func(key string) bool { return pointerWithin(key, pointer) })) {
			plan = updateAlone
		}
	}
	return plan
}

// pointerWithin reports whether path is the member at pointer or inside it.
func pointerWithin(path string, pointer []byte) bool {
	return len(path) >= len(pointer) && path[:len(pointer)] == string(pointer) &&
		(len(path) == len(pointer) || path[len(pointer)] == '/')
}

// Split implements dml.Splitter.
func (u *updateRows) Split(i int) dml.RowUpdater {
	if u.plan == updateUnplanned {
		u.plan = u.planUpdate()
	}
	if u.plan == updateInOrder {
		return nil
	}
	if i == 0 {
		return u
	}
	for len(u.lanes) < i {
		u.lanes = append(u.lanes, new(updateRows))
	}
	lane := u.lanes[i-1]
	if lane.statement == nil {
		lane.statement, lane.args, lane.meta, lane.schema = u.statement, u.args, u.meta, u.schema
		lane.primary, lane.primaries, lane.limits, lane.synthetic = u.primary, u.primaries, u.limits, u.synthetic
		lane.conn, lane.env, lane.plan, lane.tape = u.conn, u.env, u.plan, &lane.set.tape
		lane.joined = u.joined.share()
	}
	return lane
}

// updateAlone computes a row that depends on nothing but its old row and the
// values that a join computed.
func (u *updateRows) updateAlone(row int, key, old []byte) ([]byte, []byte, error) {
	maxBytes := u.limits.MaxDocumentBytes
	assignments := u.statement.Tree().Update.Assignments
	u.patches, u.sp, u.values = u.patches[:0], u.sp[:0], append(u.values[:0], '{')
	for i, value := range u.joined.row(row) {
		u.patches = append(u.patches, jsonObjectPatch{column: assignments[i].Column, value: value})
		u.sp = append(u.sp, singlePassJSONPatch{column: assignments[i].Column, value: value})
		if i != 0 {
			u.values = append(u.values, ',')
		}
		u.values = append(appendJSONString(u.values, assignments[i].Column), ':')
		u.values = append(u.values, value...)
	}
	u.values = append(u.values, '}')
	// The other columns had their types applied when they were stored.
	now := u.env.transactionNow()
	coerced, err := coerceDeclaredColumnsAt(u.values, u.meta, maxBytes, now)
	if err != nil {
		return nil, nil, err
	}
	start := len(u.docs)
	var document []byte
	if out, ok := patchJSONObjectSinglePass(u.patchBuf[:0], old, u.sp, maxBytes); ok {
		u.patchBuf = out
		document = out
	} else {
		document, err = patchJSONObjectInto(u.patchBuf[:0], old, u.patches, maxBytes)
		if err != nil {
			return nil, nil, err
		}
		if len(document) > 0 && cap(document) <= maxRetainedAccessBytes {
			u.patchBuf = document
		}
	}
	if !bytes.Equal(coerced, u.values) {
		if document, err = coerceDeclaredColumnsAt(document, u.meta, maxBytes, now); err != nil {
			return nil, nil, err
		}
	}
	if err := validateDocument(u.schema, document, maxBytes, u.tape); err != nil {
		return nil, nil, err
	}
	if free := cap(u.docs) - start; free < len(document) {
		// The rows before keep the buffer that they are in.
		u.docs, start = make([]byte, 0, max(min(2*cap(u.docs), 1<<20), 4<<10, len(document))), 0
	}
	u.docs = u.docs[:start+len(document)]
	copy(u.docs[start:], document)
	document = u.docs[start:len(u.docs):len(u.docs)]
	if u.synthetic || u.plan == updateKeepsKey {
		return key, document, nil
	}
	start = len(u.keys)
	if u.keys, err = u.appendKey(u.keys, document); err != nil {
		return nil, nil, err
	}
	return u.keys[start:len(u.keys):len(u.keys)], document, nil
}

// Reset implements dml.RowUpdater.
func (u *updateRows) Reset() { u.docs, u.keys = u.docs[:0], u.keys[:0] }

// end drops what the statement lent and keeps small buffers.
func (u *updateRows) end() {
	clear(u.patches)
	clear(u.sp)
	kept := updateRows{
		set:     columnUpdateScratch{doc: u.set.doc, tape: u.set.tape},
		patches: u.patches[:0], sp: u.sp[:0], patchBuf: u.patchBuf[:0],
		image: u.image, docs: u.docs[:0], keys: u.keys[:0], values: u.values[:0],
		lanes: u.lanes,
	}
	if cap(kept.set.tape) > 16<<10 {
		kept.set.tape = nil
	}
	if cap(kept.patchBuf) > maxRetainedAccessBytes {
		kept.patchBuf = nil
	}
	if cap(kept.docs) > maxRetainedAccessBytes {
		kept.docs = nil
	}
	if cap(kept.keys) > maxRetainedAccessBytes {
		kept.keys = nil
	}
	if cap(kept.values) > maxRetainedAccessBytes {
		kept.values = nil
	}
	for _, lane := range kept.lanes {
		if lane.statement != nil {
			lane.end()
		}
	}
	*u = kept
}

// UpdateRow implements dml.RowUpdater.
func (u *updateRows) UpdateRow(ctx context.Context, row int, key, old []byte) ([]byte, []byte, error) {
	maxBytes := u.limits.MaxDocumentBytes
	if u.plan == updateUnplanned {
		u.plan = u.planUpdate()
	}
	if u.plan != updateInOrder {
		return u.updateAlone(row, key, old)
	}
	document := u.document
	assignments := u.statement.Tree().Update.Assignments
	var err error
	switch {
	case u.joined != nil:
		u.patches, u.sp = u.patches[:0], u.sp[:0]
		for i, value := range u.joined.row(row) {
			u.patches = append(u.patches, jsonObjectPatch{column: assignments[i].Column, value: value})
			u.sp = append(u.sp, singlePassJSONPatch{column: assignments[i].Column, value: value})
		}
		if out, ok := patchJSONObjectSinglePass(u.patchBuf[:0], old, u.sp, maxBytes); ok {
			u.patchBuf = out
			document = out
		} else {
			if document, err = patchJSONObjectInto(u.patchBuf[:0], old, u.patches, maxBytes); err != nil {
				return nil, nil, err
			}
			if len(document) > 0 && cap(document) <= maxRetainedAccessBytes {
				u.patchBuf = document
			}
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
		document, err = u.set.applyAssignments(old, nil, assignments, u.args, evaluated, maxBytes, u.meta, u.env)
		if err != nil {
			return nil, nil, err
		}
	}
	if u.triggers {
		var txBuf [1]TriggerTransaction
		var tx []TriggerTransaction
		if u.triggerPlan != nil {
			prev := u.triggerPlan.ctx
			u.triggerPlan.ctx = ctx
			defer func() { u.triggerPlan.ctx = prev }()
			txBuf[0] = u.triggerPlan
			tx = txBuf[:]
		}
		document, err = rewriteTriggerImageReusing(&u.image, u.meta, document, old, sqlast.TriggerUpdate, maxBytes, tx...)
		if err != nil {
			return nil, nil, err
		}
	}
	document, err = applyGeneratedColumnsWithRuntimeAt(document, u.meta, maxBytes, false, u.extensions, u.functions, u.env.transactionNow())
	if err != nil {
		return nil, nil, err
	}
	if err := validateDocument(u.schema, document, maxBytes, u.tape); err != nil {
		return nil, nil, err
	}
	if err := u.meta.validateRowChecks(document, !u.triggers, u.env); err != nil {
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
	// A one-row statement can lend the assignment buffer until Commit.
	// No following row can overwrite it. Other transformations may return
	// shorter-lived storage, so only lend our own buffer.
	if u.oneRow && cap(u.set.doc) != 0 && &document[0] == &u.set.doc[:1][0] {
		return newKey, document[:len(document):len(document)], nil
	}
	// The next row reuses the buffers this one was built in.
	start := len(u.docs)
	u.docs = append(u.docs, document...)
	return newKey, u.docs[start:len(u.docs):len(u.docs)], nil
}

func (u *updateRows) appendKey(dst, document []byte) ([]byte, error) {
	return appendPrimaryKey(dst, document, u.meta.PrimaryKey, u.primary, u.meta.PrimaryKeys, u.primaries, u.limits.MaxKeyBytes)
}

// rowRemovals runs the BEFORE ROW triggers of a DELETE.
type rowRemovals struct {
	meta        *tableMeta
	maxBytes    int
	image       []byte
	triggerPlan *localTriggerPlan
}

// Apply implements dml.Rules.
func (r *rowRemovals) Apply(ctx context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	var txBuf [1]TriggerTransaction
	var tx []TriggerTransaction
	if r.triggerPlan != nil {
		prev := r.triggerPlan.ctx
		r.triggerPlan.ctx = ctx
		defer func() { r.triggerPlan.ctx = prev }()
		txBuf[0] = r.triggerPlan
		tx = txBuf[:]
	}
	for i := from; i < in.Len(); i++ {
		key, old := in.Old(i)
		if _, err := rewriteTriggerImageReusing(&r.image, r.meta, nil, old, sqlast.TriggerDelete, r.maxBytes, tx...); err != nil {
			return i - from, err
		}
		out.Delete(key, old)
	}
	return in.Len() - from, nil
}
