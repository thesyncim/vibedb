package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

// clusterForeignKeys enforces the foreign keys of one statement of a
// distributed transaction.
type clusterForeignKeys struct {
	check   stmt.ForeignKeys
	session *DistributedTxSession
	snap    *Snapshot
	keys    []*clusterForeignKey
	batch   tableaccess.RowBatch
	parents requiredParentsScratch
}

var _ stmt.ForeignKeyEngine = (*clusterForeignKeys)(nil)

// clusterForeignKey is one foreign key and what the statement knows of it.
type clusterForeignKey struct {
	stmt.ForeignKey
	child []vibejson.CompiledPointer
	// parents are the referenced rows that exist. The commit looks again.
	parents requiredParents
	known   map[string]struct{}
}

var clusterForeignKeysPool = sync.Pool{New: func() any { return new(clusterForeignKeys) }}

// enforceForeignKeys checks the foreign keys of the rows a statement wrote to
// table and runs the referential actions they cause. What must wait for the
// statement's own AFTER triggers runs in finishCascades.
func (s *DistributedTxSession) enforceForeignKeys(ctx context.Context, snap *Snapshot, table string, c *tableaccess.Changes) error {
	if c.Len() == 0 || len(snap.declaredTableConstraints(table).ForeignKeys()) == 0 && len(snap.referencingForeignKeys(table)) == 0 {
		return nil
	}
	k := clusterForeignKeysPool.Get().(*clusterForeignKeys)
	k.session, k.snap, k.check.Engine, k.check.Table = s, snap, k, table
	err := k.check.Changed(ctx, c)
	if err == nil {
		err = k.check.Done(ctx)
	}
	if err != nil || !k.check.Pending() {
		k.release()
		return err
	}
	s.cascades = append(s.cascades, k)
	return nil
}

// finishCascades ends the statement that found base cascades waiting when it
// began.
func (s *DistributedTxSession) finishCascades(ctx context.Context, base int) error {
	for i := base; i < len(s.cascades); i++ {
		if err := s.cascades[i].check.Cascades().Done(ctx); err != nil {
			return err
		}
	}
	s.dropCascades(base)
	return nil
}

func (s *DistributedTxSession) dropCascades(base int) {
	for i := base; i < len(s.cascades); i++ {
		s.cascades[i].release()
		s.cascades[i] = nil
	}
	s.cascades = s.cascades[:base]
}

func (k *clusterForeignKeys) release() {
	k.check.Close()
	clear(k.keys)
	k.session, k.snap, k.keys = nil, nil, k.keys[:0]
	k.batch.Reset()
	k.parents.reset()
	clusterForeignKeysPool.Put(k)
}

func (k *clusterForeignKeys) ForeignKeys(table string) (declared, referring []*stmt.ForeignKey, err error) {
	add := func(keys []*stmt.ForeignKey, child string, fk *driver.ClusterForeignKey) ([]*stmt.ForeignKey, error) {
		key, err := k.key(child, fk)
		if err != nil {
			return nil, err
		}
		return append(keys, &key.ForeignKey), nil
	}
	fks := k.snap.declaredTableConstraints(table).ForeignKeys()
	for i := range fks {
		if declared, err = add(declared, table, &fks[i]); err != nil {
			return nil, nil, err
		}
	}
	refs := k.snap.referencingForeignKeys(table)
	for i := range refs {
		if referring, err = add(referring, refs[i].childTable, &refs[i].fk); err != nil {
			return nil, nil, err
		}
	}
	return declared, referring, nil
}

// key returns the statement's one copy of a foreign key.
func (k *clusterForeignKeys) key(child string, fk *driver.ClusterForeignKey) (*clusterForeignKey, error) {
	for _, key := range k.keys {
		if key.Child == child && key.Name == fk.Name && slices.Equal(key.ChildPaths, fk.Pointers) {
			return key, nil
		}
	}
	_, parentColumns := resolveParentRefColumns(k.snap, fk.RefTable, fk.RefColumns)
	if len(fk.Pointers) == 0 || len(fk.Pointers) != len(parentColumns) {
		return nil, fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
			driver.ErrForeignKeyViolation, fk.Name, child)
	}
	pointers, err := compileFKPointers(fk.Pointers)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid foreign key pointer on constraint %q: %v", driver.ErrForeignKeyViolation, fk.Name, err)
	}
	paths := make([]string, len(parentColumns))
	for i, column := range parentColumns {
		paths[i] = columnToJSONPointer(column)
	}
	key := &clusterForeignKey{
		ForeignKey: stmt.ForeignKey{
			Reference: tableaccess.Reference{
				Child: child, Parent: fk.RefTable, ChildColumns: fk.Columns, ParentColumns: parentColumns,
			},
			Name: fk.Name, ChildPaths: fk.Pointers, ParentPaths: paths,
			OnDelete: fk.OnDelete, OnUpdate: fk.OnUpdate,
		},
		child: pointers,
	}
	key.parents = requiredParents{session: k.session, key: &key.ForeignKey}
	k.keys = append(k.keys, key)
	return key, nil
}

func (k *clusterForeignKeys) find(ref *tableaccess.Reference) *clusterForeignKey {
	return k.keys[slices.IndexFunc(k.keys, func(key *clusterForeignKey) bool { return &key.Reference == ref })]
}

func (k *clusterForeignKeys) MissingParent(fk *stmt.ForeignKey, child []byte) error {
	pointers, err := compileFKPointers(fk.ChildPaths)
	if err != nil {
		return err
	}
	tuple, _, err := extractScalarTuple(child, pointers)
	if err != nil {
		return err
	}
	return missingParentError(fk, tuple)
}

func missingParentError(fk *stmt.ForeignKey, tuple []distribution.Scalar) error {
	return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
		driver.ErrForeignKeyViolation, fk.Child, fk.Name, fk.Parent, formatScalarTuple(tuple))
}

func (k *clusterForeignKeys) StillReferenced(fk *stmt.ForeignKey, _ []byte) error {
	return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
		driver.ErrForeignKeyViolation, fk.Parent, fk.Name, fk.Child)
}

// HasParent looks each distinct parent up once in a statement.
func (k *clusterForeignKeys) HasParent(ctx context.Context, ref *tableaccess.Reference, children [][]byte, found []bool) error {
	key := k.find(ref)
	if key.known == nil {
		key.known = make(map[string]struct{})
	}
	asked := make(map[string][]int)
	var (
		names  []string
		tuples [][]distribution.Scalar
	)
	for i, doc := range children {
		tuple, complete, err := extractScalarTuple(doc, key.child)
		if err != nil {
			return fmt.Errorf("%w: constraint %q on table %q: %v", driver.ErrForeignKeyViolation, key.Name, key.Child, err)
		}
		if !complete {
			found[i] = true
			continue
		}
		name, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return err
		}
		if _, ok := key.known[name]; ok {
			found[i] = true
			continue
		}
		if _, ok := asked[name]; !ok {
			names, tuples = append(names, name), append(tuples, tuple)
		}
		asked[name] = append(asked[name], i)
	}
	if len(names) == 0 {
		return nil
	}
	exist, err := k.parentsExist(ctx, key, names, tuples)
	if err != nil {
		return err
	}
	for i, name := range names {
		if exist[i] {
			key.known[name] = struct{}{}
			for _, at := range asked[name] {
				found[at] = true
			}
		}
	}
	return nil
}

// parentsExist looks up distinct referenced keys. It may stop at the first
// that is missing.
func (k *clusterForeignKeys) parentsExist(ctx context.Context, key *clusterForeignKey, names []string, tuples [][]distribution.Scalar) ([]bool, error) {
	exist := make([]bool, len(tuples))
	s := k.session
	pkColumns := resolveParentPrimaryKeyColumns(k.snap, key.Parent)
	pkPaths := make([]string, len(pkColumns))
	for i, col := range pkColumns {
		pkPaths[i] = columnToJSONPointer(col)
	}
	scalars := make([]distribution.Scalar, len(key.ParentColumns))
	if matchPointerSets(key.ParentColumns, pkColumns) && s.tableShardedByPrimaryKey(k.snap, key.Parent, pkPaths) {
		if len(tuples) == 1 {
			for i, col := range pkColumns {
				scalars[i] = tuples[0][slices.Index(key.ParentColumns, col)]
			}
			ordered, ok := appendReplicatedSQLTupleKey(nil, scalars)
			if !ok {
				return nil, fmt.Errorf("%w: constraint %q on table %q: invalid key value", driver.ErrForeignKeyViolation, key.Name, key.Child)
			}
			group, _, err := s.routeTableKey(k.snap, key.Parent, ordered)
			if err != nil {
				return nil, fmt.Errorf("%w: referenced table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
			}
			stored, _, err := encodeTableDistributedKey(key.Parent, ordered)
			if err != nil {
				return nil, fmt.Errorf("%w: constraint %q on table %q: invalid key value", driver.ErrForeignKeyViolation, key.Name, key.Child)
			}
			exist[0], err = key.parents.require(ctx, group, stored, tuples[0])
			return exist, err
		}
		ps := &k.parents
		n := len(tuples)
		ps.groups = slices.Grow(ps.groups[:0], n)[:n]
		ps.keys = slices.Grow(ps.keys[:0], n)[:n]
		ps.ends = slices.Grow(ps.ends[:0], n)[:n]
		ps.colOrder = slices.Grow(ps.colOrder[:0], len(pkColumns))[:len(pkColumns)]
		ps.arena = ps.arena[:0]
		for i, col := range pkColumns {
			ps.colOrder[i] = slices.Index(key.ParentColumns, col)
		}
		for at, tuple := range tuples {
			for i, pos := range ps.colOrder {
				scalars[i] = tuple[pos]
			}
			var ok bool
			ps.ordered, ok = appendReplicatedSQLTupleKey(ps.ordered[:0], scalars)
			if !ok {
				return nil, fmt.Errorf("%w: constraint %q on table %q: invalid key value", driver.ErrForeignKeyViolation, key.Name, key.Child)
			}
			group, _, err := s.routeTableKey(k.snap, key.Parent, ps.ordered)
			if err != nil {
				return nil, fmt.Errorf("%w: referenced table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
			}
			ps.groups[at] = group
			ps.arena = append(ps.arena, key.Parent...)
			ps.arena = append(ps.arena, 0, 0)
			ps.arena = append(ps.arena, ps.ordered...)
			ps.ends[at] = len(ps.arena)
		}
		start := 0
		for at, end := range ps.ends {
			ps.keys[at] = ps.arena[start:end:end]
			start = end
		}
		return key.parents.requireBatch(ctx, ps, ps.groups, ps.keys, tuples)
	}
	if index, order, ok := findReadyUniqueGlobalIndexForColumns(k.snap, key.Parent, key.ParentPaths); ok {
		var ws GlobalIndexWorkspace
		if len(tuples) == 1 {
			for i := range scalars {
				scalars[i] = tuples[0][order[i]]
			}
			route, err := index.RouteKey(scalars, &ws)
			if err != nil {
				return nil, fmt.Errorf("%w: referenced table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
			}
			group := DistributedShardGroupID(index.indexSpec.Name, route.IndexTarget.Shard)
			stored := EncodeDistributedGlobalIndexKey(key.Parent, index.metadata.Name, route.KeyTuple)
			exist[0], err = key.parents.require(ctx, group, stored, tuples[0])
			return exist, err
		}
		ps := &k.parents
		n := len(tuples)
		ps.groups = slices.Grow(ps.groups[:0], n)[:n]
		ps.keys = slices.Grow(ps.keys[:0], n)[:n]
		ps.ends = slices.Grow(ps.ends[:0], n)[:n]
		ps.arena = ps.arena[:0]
		for at, tuple := range tuples {
			for i := range scalars {
				scalars[i] = tuple[order[i]]
			}
			route, err := index.RouteKey(scalars, &ws)
			if err != nil {
				return nil, fmt.Errorf("%w: referenced table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
			}
			ps.groups[at] = DistributedShardGroupID(index.indexSpec.Name, route.IndexTarget.Shard)
			ps.arena = append(ps.arena, distributedGlobalIndexKeyPrefix...)
			ps.arena = append(ps.arena, key.Parent...)
			ps.arena = append(ps.arena, 0)
			ps.arena = append(ps.arena, index.metadata.Name...)
			ps.arena = append(ps.arena, 0)
			ps.arena = append(ps.arena, route.KeyTuple...)
			ps.ends[at] = len(ps.arena)
		}
		start := 0
		for at, end := range ps.ends {
			ps.keys[at] = ps.arena[start:end:end]
			start = end
		}
		return key.parents.requireBatch(ctx, ps, ps.groups, ps.keys, tuples)
	}
	// No unique index answers yet: read the parent table until every key was
	// seen.
	pointers, err := compileFKPointers(key.ParentPaths)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid referenced columns on table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
	}
	var missing map[string]int
	remaining := len(names)
	if len(names) > 16 {
		missing = make(map[string]int, len(names))
		for i, name := range names {
			missing[name] = i
		}
	}
	err = s.forEachTableRow(ctx, k.snap, key.Parent, func(row distributedCandidateRow) error {
		tuple, ok, err := extractScalarTuple(row.doc, pointers)
		if err != nil || !ok {
			return nil
		}
		name, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return nil
		}
		if missing != nil {
			if at, ok := missing[name]; ok {
				exist[at] = true
				if delete(missing, name); len(missing) == 0 {
					return errStopTableScan
				}
			}
			return nil
		}
		for i, want := range names {
			if !exist[i] && want == name {
				exist[i] = true
				remaining--
				if remaining == 0 {
					return errStopTableScan
				}
				break
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopTableScan) {
		var catalog *CatalogError
		if errors.As(err, &catalog) || isCatalogTableNotFound(err) {
			return nil, fmt.Errorf("%w: referenced table %q: %v", driver.ErrForeignKeyViolation, key.Parent, err)
		}
		return nil, err
	}
	return exist, nil
}

func (k *clusterForeignKeys) Children(ctx context.Context, ref *tableaccess.Reference, parents [][]byte, refuse error, batchRows int, sink tableaccess.Sink) error {
	key := k.find(ref)
	pointers, err := compileFKPointers(key.ParentPaths)
	if err != nil {
		return err
	}
	_, tuples, err := extractDistinctFKTuples(parents, pointers)
	if err != nil || len(tuples) == 0 {
		return err
	}
	rows, err := k.session.referencingRows(ctx, k.snap, key, tuples, refuse)
	if err != nil {
		return err
	}
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	defer k.batch.Reset()
	prefix := len(key.Child) + 2
	for page := range slices.Chunk(rows, batchRows) {
		k.batch.Reset()
		for i := range page {
			tableaccess.AppendBorrowed(&k.batch, page[i].key[prefix:], page[i].doc)
		}
		if err := sink(&k.batch); err != nil {
			return stopped(err)
		}
	}
	return nil
}

// cascadedTable is a table that referential actions change.
type cascadedTable struct {
	*clusterTable
	snap     *Snapshot
	rules    *driver.ClusterTableConstraints
	event    sqlast.TriggerEvent
	keys     *rowkey.Encoder
	maxBytes int
	assign   []sqlast.UpdateAssignment
	// triggers and slot are the statement's own when it performs the event on
	// this table itself.
	triggers *distributedTriggerEmitter
	slot     int
	borrowed bool
}

func (k *clusterForeignKeys) Cascaded(ctx context.Context, table string, event sqlast.TriggerEvent) (to stmt.Cascaded, began bool, err error) {
	t, err := newClusterTable(k.session, k.snap, table)
	if err != nil {
		return nil, false, err
	}
	paths, maxBytes := distributedInsertMeta(k.snap, table)
	keys, err := borrowRowKey(paths)
	if err != nil {
		return nil, false, err
	}
	c := &cascadedTable{
		clusterTable: t, snap: k.snap, rules: k.snap.declaredTableConstraints(table),
		event: event, keys: keys, maxBytes: maxBytes,
	}
	if own := k.session.statement; own != nil && table == k.check.Table {
		if c.slot, began = own.Take(event); began {
			c.triggers = own.Engine.(*distributedTriggerEmitter)
			return c, true, nil
		}
	}
	c.triggers, c.borrowed = k.session.borrowTriggerEmitter(ctx, k.snap), true
	return c, false, nil
}

func (t *cascadedTable) Close() {
	releaseRowKey(t.keys)
	if t.borrowed {
		t.triggers.release()
	}
}

func (t *cascadedTable) Triggers() (statement, row, rewrites bool) {
	actions := t.rules.HasRowActions()
	return t.rules.HasStatementTriggers(t.event), actions, actions || t.rules.HasGenerated()
}

func (t *cascadedTable) Statement(ctx context.Context, after bool) (again bool, err error) {
	err = t.triggers.FireStatement(ctx, t.rules, t.slot, t.event, after)
	if frame := t.triggers.frames[t.slot]; after && frame != nil {
		releaseTransitionAggregates(frame)
		t.triggers.frames[t.slot] = nil
		again = true
	}
	return again, err
}

func (t *cascadedTable) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	n, err := t.clusterTable.Apply(ctx, c)
	if errors.Is(err, tableaccess.ErrKeyExists) {
		err = driver.ErrDuplicatePrimaryKey
	}
	return n, err
}

func (t *cascadedTable) Row(ctx context.Context, doc, old []byte) error {
	return t.triggers.FireRow(ctx, t.rules, t.slot, t.event, doc, old)
}

func (t *cascadedTable) Follow(ctx context.Context, c *tableaccess.Changes, fk *stmt.ForeignKey, action sqlast.ReferentialAction, key, child, parent []byte) error {
	if t.event == sqlast.TriggerDelete {
		if t.rules.HasDeleteTriggers() {
			if _, err := t.rules.BeforeImages(nil, child, sqlast.TriggerDelete, t.maxBytes); err != nil {
				return err
			}
		}
		c.Delete(key, child)
		return nil
	}
	doc, err := t.assigned(ctx, fk, action, child, parent)
	if err != nil {
		return err
	}
	if t.rules.HasGenerated() {
		if doc, err = t.rules.ApplyGenerated(doc, t.maxBytes); err != nil {
			return err
		}
	}
	if doc, err = vibejson.AppendCanonicalize(nil, doc); err != nil {
		return err
	}
	if t.rules.HasRowActions() {
		if doc, err = t.rules.BeforeImages(doc, child, sqlast.TriggerUpdate, t.maxBytes); err != nil {
			return err
		}
	}
	if t.rules.HasSchema() {
		if err := t.rules.ValidateSchema(doc, t.maxBytes); err != nil {
			return err
		}
	}
	if t.rules.HasChecks() {
		if err := t.rules.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
			return err
		}
	}
	moved, err := t.keys.Append(nil, doc, t.maxBytes)
	if err != nil {
		return err
	}
	c.Update(key, child, moved, doc)
	return nil
}

// assigned returns child with its foreign key set as action says.
func (t *cascadedTable) assigned(ctx context.Context, fk *stmt.ForeignKey, action sqlast.ReferentialAction, child, parent []byte) ([]byte, error) {
	t.assign = t.assign[:0]
	for i, col := range fk.ChildColumns {
		value := sqlast.Operand{Kind: sqlast.OperandNull}
		switch action {
		case sqlast.ReferentialSetDefault:
			value.Kind = sqlast.OperandDefault
		case sqlast.ReferentialCascade:
			pointer, err := vibejson.CompilePointer(fk.ParentPaths[i])
			if err != nil {
				return nil, err
			}
			held, found, err := pointer.GetRaw(parent)
			if err != nil {
				return nil, err
			}
			if !found || held.IsNull() {
				break
			}
			scalar, err := rawValueToFKScalar(held)
			if err != nil {
				return nil, err
			}
			var ok bool
			if value, ok = scalarToUpdateOperand(scalar); !ok {
				return nil, fmt.Errorf("%w: unsupported cascaded foreign key value on %q.%q", driver.ErrForeignKeyViolation, fk.Child, col)
			}
		}
		if value.Kind == sqlast.OperandNull && childColumnRequired(t.snap, fk.Child, col) {
			return nil, &store.SchemaViolationError{Path: columnToJSONPointer(col), Actual: jsondoc.Null}
		}
		t.assign = append(t.assign, sqlast.UpdateAssignment{Column: col, Value: value})
	}
	return driver.ApplyColumnAssignmentsWithDefaults(child, t.assign, nil, t.maxBytes, t.rules,
		sqlExprEnv(ctx, t.session.executor.clusterIDGen()))
}
