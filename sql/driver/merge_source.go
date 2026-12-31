package driver

import (
	"context"
	"encoding/binary"
	"errors"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

// MergeSource turns a MERGE into row changes, for the shared statement loop.
//
// The join of the source with the target runs once, over the rows as they were
// when the statement began. Then each source row is completed and checked in
// order and followed by the next, as in PostgreSQL: the row's action
// expressions, the refusal to change one row twice, the BEFORE ROW triggers,
// generated columns, types and NOT NULL, and CHECK. Whether a key is free is
// the writer's to say. When a row breaks a rule the changes before it are made
// first, so an earlier duplicate key decides the statement's error.
type MergeSource struct {
	Plan *MergePlan
	Args []any
	// Rows are the source's rows.
	Rows [][]byte
	// Target visits the target's rows under the keys the writer knows them by.
	Target func(visit func(key, doc []byte) error) error
	// Key appends the key of a row to store. old is the key of the row it
	// replaces, or nil.
	Key func(dst, doc, old []byte) ([]byte, error)
	// Exec runs the statement's expressions.
	Exec query.ExecOptions
	// Canonical rows are stored in canonical form.
	Canonical bool

	// Inserted, Updated and Deleted count the changes.
	Inserted, Updated, Deleted int64

	meta        *tableMeta
	schema      *store.Schema
	env         ExprEnv
	maxBytes    int
	triggers    bool
	triggerPlan *localTriggerPlan
	tape        []vibejson.IndexEntry

	exec          query.Exec
	pair          store.Database // the matched row and the source row, for UPDATE
	target        *store.Table
	source        *store.Table
	alone         query.ValidatedRawSource // the source row, for INSERT
	patches       []jsonObjectPatch
	singlePatches []singlePassJSONPatch
	patchBuf      []byte
	image         []byte
	changed       bytemap.Set
	decideArgs    []any
	arena         []byte // the rows of the batch
}

// Into sets the rules of the cluster table the MERGE writes.
func (s *MergeSource) Into(c *ClusterTableConstraints, env ExprEnv, maxDocumentBytes int) {
	if c == nil {
		s.into(nil, nil, env, maxDocumentBytes)
		return
	}
	s.into(c.meta, c.schema, c.resolveSequenceProvider(env), maxDocumentBytes)
}

func (s *MergeSource) into(meta *tableMeta, schema *store.Schema, env ExprEnv, maxDocumentBytes int) {
	s.meta, s.schema, s.env, s.maxBytes = meta, schema, env, maxDocumentBytes
	s.triggers = meta.hasTriggerActions()
}

// Each implements stmt.Source.
func (s *MergeSource) Each(ctx context.Context, c *tableaccess.Changes, emit dml.Emitter) error {
	if len(s.Rows) == 0 {
		return nil
	}
	s.exec.Options = s.Exec
	defer s.exec.Release()
	cursor, release, err := s.decide()
	if err != nil {
		return err
	}
	defer release()
	inserts := newInsertRows(0, s.meta, s.schema, sqlast.InsertOverridingNone, s.env, s.maxBytes, &s.tape)
	inserts.triggerPlan = s.triggerPlan
	if s.triggerPlan != nil {
		prev := s.triggerPlan.ctx
		s.triggerPlan.ctx = ctx
		defer func() { s.triggerPlan.ctx = prev }()
	}
	s.changed.Reset()
	flush := func() error {
		err := emit.Emit()
		s.arena = s.arena[:0]
		inserts.canonical = inserts.canonical[:0]
		return err
	}
	for cursor.Next() {
		err := contextCheckpoint(ctx)
		if err == nil {
			err = s.row(&cursor, &inserts, c)
		}
		if err != nil {
			if first := flush(); first != nil {
				return first
			}
			return err
		}
		if c.Len() == tableaccess.DefaultBatchRows {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

// decide joins the source, in order, with the target. Every matched row
// carries its target's key, so a table without a declared key, or with
// byte-identical rows, is written exactly where it matched.
func (s *MergeSource) decide() (query.Cursor, func(), error) {
	p := s.Plan
	deps := [2]physicalDependency{{name: p.sourceAlias}, {name: p.targetAlias}}
	joined, err := joinRows(s.Exec, deps[:], p.sourceAlias, func(visit joinRowVisitor) error {
		var key [8]byte
		for i, doc := range s.Rows {
			// Big-endian ordinals keep the source in order.
			binary.BigEndian.PutUint64(key[:], uint64(i))
			if err := visit(p.sourceAlias, key[:], doc); err != nil {
				return err
			}
		}
		return s.Target(func(key, doc []byte) error { return visit(p.targetAlias, key, doc) })
	})
	if err != nil {
		return query.Cursor{}, nil, err
	}
	s.decideArgs = s.decideArgs[:0]
	for _, span := range p.decideArgs {
		s.decideArgs = append(s.decideArgs, sliceMergeArgs(s.Args, span.base, span.count)...)
	}
	// The rows below run the action expressions, so the join keeps its own
	// execution.
	exec := &query.Exec{Options: s.Exec}
	cursor, err := p.decide.RunWithRelationKeysInto(exec, joined, s.decideArgs, p.targetAlias)
	if err != nil {
		exec.Release()
		return query.Cursor{}, nil, err
	}
	return cursor, exec.Release, nil
}

// row adds the change of one joined row, if a WHEN clause gives it one.
func (s *MergeSource) row(cursor *query.Cursor, inserts *InsertRows, c *tableaccess.Changes) error {
	choice, ok := cursor.Cell(2).Int64()
	if !ok || choice < 0 {
		return nil
	}
	cl, cp := &s.Plan.merge.Clauses[choice], &s.Plan.clauses[choice]
	if cl.Action == sqlast.MergeActionDoNothing {
		return nil
	}
	if !cl.Matched {
		doc, err := s.insert(cl, cp, cursor.Cell(1).JSON())
		if err != nil {
			return err
		}
		if s.Canonical {
			doc, err = inserts.Prepare(doc, false)
		} else if doc, err = inserts.rewrite(doc); err == nil {
			err = inserts.check(doc)
		}
		if err != nil {
			return err
		}
		key, err := s.key(doc, nil)
		if err != nil {
			return err
		}
		c.Insert(key, doc)
		s.Inserted++
		return nil
	}
	// The cursor lends the row only until it moves on.
	oldKey := s.keep([]byte(cursor.TargetKey()))
	if len(oldKey) == 0 {
		return errors.New("vibedb: missing physical key for MERGE target row")
	}
	old := s.keep(cursor.Cell(0).Payload())
	var doc []byte
	var err error
	if cl.Action == sqlast.MergeActionUpdate {
		if doc, err = s.assign(cl, cp, old, cursor.Cell(1).JSON()); err != nil {
			return err
		}
	}
	if !s.changed.Add(oldKey) {
		return ErrMergeCardinality
	}
	if cl.Action == sqlast.MergeActionDelete {
		if s.triggers {
			var txBuf [1]TriggerTransaction
			var tx []TriggerTransaction
			if s.triggerPlan != nil {
				txBuf[0] = s.triggerPlan
				tx = txBuf[:]
			}
			if _, err := rewriteTriggerImageReusing(&s.image, s.meta, nil, old, sqlast.TriggerDelete, s.maxBytes, tx...); err != nil {
				return err
			}
		}
		c.Delete(oldKey, old)
		s.Deleted++
		return nil
	}
	if doc, err = s.updated(cp, doc, old); err != nil {
		return err
	}
	if len(doc) > 0 && len(s.patchBuf) > 0 && &doc[0] == &s.patchBuf[0] {
		doc = s.keep(doc)
	}
	key, err := s.key(doc, oldKey)
	if err != nil {
		return err
	}
	c.Update(oldKey, old, key, doc)
	s.Updated++
	return nil
}

// updated applies the table's rules to a row an UPDATE clause wrote.
func (s *MergeSource) updated(cp *mergeClausePlan, doc, old []byte) ([]byte, error) {
	doc, err := applyUpdateAssignmentDefaults(doc, cp.updates, s.meta, s.maxBytes, s.env)
	if err != nil {
		return nil, err
	}
	if s.triggers {
		var txBuf [1]TriggerTransaction
		var tx []TriggerTransaction
		if s.triggerPlan != nil {
			txBuf[0] = s.triggerPlan
			tx = txBuf[:]
		}
		if doc, err = rewriteTriggerImagesInto(nil, s.meta, doc, old, sqlast.TriggerUpdate, s.maxBytes, tx...); err != nil {
			return nil, err
		}
	}
	extMgr, customFuncs := s.env.runtime()
	if doc, err = applyGeneratedColumnsWithRuntimeAt(doc, s.meta, s.maxBytes, false, extMgr, customFuncs, s.env.transactionNow()); err != nil {
		return nil, err
	}
	if s.Canonical {
		start := len(s.arena)
		if s.arena, err = vibejson.AppendCanonicalize(s.arena, doc); err != nil {
			s.arena = s.arena[:start]
			return nil, err
		}
		doc = s.arena[start:len(s.arena):len(s.arena)]
	}
	if err := validateDocument(s.schema, doc, s.maxBytes, &s.tape); err != nil {
		return nil, err
	}
	return doc, s.meta.validateRowChecks(doc, !s.triggers, s.env)
}

var mergeZeroKey = []byte("0")

// assign evaluates an UPDATE clause's SET list.
func (s *MergeSource) assign(cl *sqlast.MergeWhenClause, cp *mergeClausePlan, old, source []byte) ([]byte, error) {
	s.patches = s.patches[:0]
	s.singlePatches = s.singlePatches[:0]
	if cp.project != nil {
		if s.target == nil {
			var err error
			if s.target, err = s.pair.CreateTable(s.Plan.targetAlias, store.Options{}); err != nil {
				return nil, err
			}
			if s.source, err = s.pair.CreateTable(s.Plan.sourceAlias, store.Options{}); err != nil {
				return nil, err
			}
		}
		if _, err := s.target.Put(mergeZeroKey, old); err != nil {
			return nil, err
		}
		if _, err := s.source.Put(mergeZeroKey, source); err != nil {
			return nil, err
		}
		cursor, err := s.project(cl, cp, query.FromDatabase(s.pair.Snapshot(), s.Plan.targetAlias))
		if err != nil {
			return nil, err
		}
		value := 0
		for _, a := range cp.updates {
			if a.Value.Kind == sqlast.OperandDefault {
				continue
			}
			v := mergeCellValue(cursor.Cell(value), s.maxBytes)
			s.patches = append(s.patches, jsonObjectPatch{column: a.Column, value: v})
			s.singlePatches = append(s.singlePatches, singlePassJSONPatch{column: a.Column, value: v})
			value++
		}
	}
	if len(s.patches) == 0 {
		return old, nil
	}
	if out, ok := patchJSONObjectSinglePass(s.patchBuf[:0], old, s.singlePatches, s.maxBytes); ok {
		s.patchBuf = out
		return out, nil
	}
	out, err := patchJSONObjectInto(s.patchBuf[:0], old, s.patches, s.maxBytes)
	if err == nil && len(out) > 0 && cap(out) <= 64<<10 {
		s.patchBuf = out
	}
	return out, err
}

// insert evaluates an INSERT clause's VALUES.
func (s *MergeSource) insert(cl *sqlast.MergeWhenClause, cp *mergeClausePlan, source []byte) ([]byte, error) {
	var cursor query.Cursor
	if cp.project != nil {
		s.alone.Bind(source)
		var err error
		if cursor, err = s.project(cl, cp, query.FromValidatedRaw(&s.alone)); err != nil {
			return nil, err
		}
	}
	start := len(s.arena)
	doc := append(s.arena, '{')
	for _, f := range cp.insertField {
		if f.value < 0 {
			continue
		}
		if len(doc) > start+1 {
			doc = append(doc, ',')
		}
		doc = append(append(doc, f.key...), mergeCellValue(cursor.Cell(f.value), s.maxBytes)...)
	}
	s.arena = append(doc, '}')
	return s.arena[start:len(s.arena):len(s.arena)], nil
}

func (s *MergeSource) project(cl *sqlast.MergeWhenClause, cp *mergeClausePlan, from query.Source) (query.Cursor, error) {
	cursor, err := cp.project.RunInto(&s.exec, from, sliceMergeArgs(s.Args, cl.ActionParamBase, cl.ActionParamCount))
	if err == nil && !cursor.Next() {
		err = errors.New("vibedb: MERGE action expressions returned no row")
	}
	return cursor, err
}

func (s *MergeSource) key(doc, old []byte) ([]byte, error) {
	start := len(s.arena)
	arena, err := s.Key(s.arena, doc, old)
	if err != nil {
		return nil, err
	}
	s.arena = arena
	return arena[start:len(arena):len(arena)], nil
}

// keep copies b until the batch is written.
func (s *MergeSource) keep(b []byte) []byte {
	start := len(s.arena)
	s.arena = append(s.arena, b...)
	return s.arena[start:len(s.arena):len(s.arena)]
}

// mergeCellValue spells a computed value as a document member. Exact SQL
// numbers keep their plain integer spelling, as UPDATE ... FROM writes them.
func mergeCellValue(cell query.Cell, maxBytes int) []byte {
	val := cell.JSON()
	if cell.IsNull() || len(val) == 0 {
		return jsonNullBytes
	}
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalComputedInteger(val, maxBytes); ok {
			return integer
		}
	}
	return val
}
