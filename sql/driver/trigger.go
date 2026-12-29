package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// Each immutable binding carries the resolved predicate so recovery and
// validation never depend on an external function registry or its lifetime.
type triggerMeta = TriggerInfo

var errTriggerDependency = &wasmFuncError{"2BP01", "drop dependent triggers before altering the table"}

func (c *conn) hasTriggerFunctionLocked(name string) bool {
	matches := func(m *tableMeta) bool {
		if m == nil {
			return false
		}
		for _, tr := range m.Triggers {
			if tr.Function == name {
				return true
			}
		}
		return false
	}
	if c.temps != nil {
		for _, t := range c.temps.tables.all {
			if matches(t.meta) {
				return true
			}
		}
	}
	if c.tx != nil && !c.tx.done && c.tx.ddl != nil {
		for _, st := range c.tx.tables.all {
			if st != nil && st.incarnation != nil && matches(st.incarnation.meta) {
				return true
			}
		}
	}
	if c.memory == nil {
		for _, t := range c.db.tables.all {
			if matches(t.meta) {
				return true
			}
		}
		for owner, refs := range c.db.tempTriggerFuncs {
			if owner != c && refs[name] > 0 {
				return true
			}
		}
	}
	return false
}

// syncTriggerFuncRefsLocked publishes this session's temporary and uncommitted
// transactional trigger function references into db.tempTriggerFuncs so other
// sessions observe them under db.mu without touching c.temps or c.tx.
func (c *conn) syncTriggerFuncRefsLocked() {
	if c.memory != nil || c.db == nil {
		return
	}
	var refs map[string]int
	addMeta := func(m *tableMeta) {
		if m == nil {
			return
		}
		for _, tr := range m.Triggers {
			if refs == nil {
				refs = make(map[string]int)
			}
			refs[tr.Function]++
		}
	}
	if c.temps != nil {
		for _, t := range c.temps.tables.all {
			if t != nil {
				addMeta(t.meta)
			}
		}
		if c.temps.inTx && c.temps.txBase.valid {
			for i := range c.temps.txBase.tables {
				if t := c.temps.txBase.tables[i].val; t != nil {
					addMeta(t.meta)
				}
			}
		}
	}
	if c.tx != nil && !c.tx.done && c.tx.ddl != nil {
		for _, st := range c.tx.tables.all {
			if st != nil && st.incarnation != nil {
				addMeta(st.incarnation.meta)
			}
		}
	}
	if len(refs) == 0 {
		if c.db.tempTriggerFuncs != nil {
			delete(c.db.tempTriggerFuncs, c)
		}
		c.hasTrackedTriggerRefs = false
		return
	}
	if c.db.tempTriggerFuncs == nil {
		c.db.tempTriggerFuncs = make(map[*conn]map[string]int)
	}
	c.db.tempTriggerFuncs[c] = refs
	c.hasTrackedTriggerRefs = true
}

func (c *conn) syncTriggerFuncRefs() {
	if !c.hasTrackedTriggerRefs || c.db == nil {
		return
	}
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.syncTriggerFuncRefsLocked()
}

func (c *conn) clearTriggerFuncRefs() {
	if !c.hasTrackedTriggerRefs || c.db == nil {
		return
	}
	c.db.mu.Lock()
	if c.db.tempTriggerFuncs != nil {
		delete(c.db.tempTriggerFuncs, c)
	}
	c.db.mu.Unlock()
	c.hasTrackedTriggerRefs = false
}

func buildTriggerChange(meta *tableMeta, s *ast.Statement, name string, lookup func(string) (*sqlfunc.Trigger, error)) (old, tr *TriggerInfo, next []triggerMeta, err error) {
	prev := meta.Triggers
	view := TriggerTable{
		Triggers: prev, PrimaryKey: meta.PrimaryKey, PrimaryKeys: meta.PrimaryKeys,
		Declared: meta.Schema != nil && !meta.Columnar, Generated: meta.hasGeneratedColumns(),
		Column: func(col string) (generated, found bool) {
			for _, f := range meta.Schema.Fields {
				if field, ok := unescapeTopLevelPointerKey(f.Path); ok && field == col {
					return f.GeneratedExpr != "", true
				}
			}
			return false, false
		},
	}
	old, tr, err = view.Change(s, lookup)
	if err != nil || (old == nil && tr == nil) {
		return old, tr, nil, err
	}
	// Triggers fire in the order of their names.
	pos, found := slices.BinarySearchFunc(prev, name, func(t triggerMeta, n string) int { return strings.Compare(t.Name, n) })
	next = slices.Clone(prev)
	switch {
	case tr == nil:
		next = slices.Delete(next, pos, pos+1)
	case found:
		next[pos] = *tr
	default:
		next = slices.Insert(next, pos, *tr)
	}
	if tr != nil {
		if err := (&tableMeta{Schema: meta.Schema, PrimaryKey: meta.PrimaryKey, PrimaryKeys: meta.PrimaryKeys, Triggers: next}).validateRules(); err != nil {
			return nil, nil, nil, err
		}
	}
	return old, tr, next, nil
}

func (c *conn) changeTrigger(ctx context.Context, s *ast.Statement) (driver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	var tableName, name string
	if create := s.CreateTrigger; create != nil {
		tableName, name = create.Table, create.Name
	} else {
		tableName, name = s.DropTrigger.Table, s.DropTrigger.Name
	}
	var meta *tableMeta
	d := c.db
	// A temporary table, which shadows a durable one of the same name,
	// keeps its triggers in the session, as a memory session keeps all.
	temporary := c.memory != nil
	if t := c.lookupTempTable(tableName); t != nil {
		temporary = true
		if t.materialization == nil {
			meta = t.meta
		}
	}
	if !temporary && c.inActiveTx() {
		return c.tx.stageChangeTrigger(ctx, s, tableName, name)
	}
	if temporary {
		if c.inActiveTx() && (c.tx != nil && c.tx.refusesWrites() || c.temps != nil && c.temps.inTx && c.temps.txReadOnly) {
			return nil, ErrReadOnlyTransaction
		}
		if c.memory == nil {
			// The function catalog of a file session loads under the
			// database lock.
			if err := lockContext(ctx, &d.mu); err != nil {
				return nil, err
			}
			defer d.mu.Unlock()
			if d.closed {
				return nil, driver.ErrBadConn
			}
		}
	} else {
		if err := lockContext(ctx, &d.mu); err != nil {
			return nil, err
		}
		defer d.mu.Unlock()
		if d.closed {
			return nil, driver.ErrBadConn
		}
		if err := d.settleCatalogLocked(); err != nil {
			return nil, err
		}
		if t := d.tables.get(tableName); t != nil && !t.meta.isMaterializedView() {
			meta = t.meta
		}
	}
	if meta == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	old, tr, next, err := buildTriggerChange(meta, s, name, c.lookupTriggerFunction)
	if err != nil {
		return nil, err
	}
	if old == nil && tr == nil {
		return result{}, nil
	}
	if temporary {
		c.temps.beforeWrite()
		// Re-fetch after beforeWrite may have snapshotted the table.
		meta = c.lookupTempTable(tableName).meta
		meta.Triggers = next
		meta.invalidateCompiledConstraints()
		c.temps.epoch++
		c.syncTriggerFuncRefsLocked()
		return result{}, nil
	}
	// Install a new descriptor instead of modifying a transaction's pinned
	// schema. Publish the layout epoch even on an uncertain post-rename sync.
	// Commit compares the table identity, not just its schema revision.
	// Give the new incarnation its own conflict clock. Existing writers
	// must retry before they can publish a row checked under the old rules.
	current := d.tables.get(tableName)
	replacement := current.cloneShadow()
	replacement.file, replacement.collection = current.file, current.collection
	replacement.meta.Triggers = next
	d.catalog.Tables.set(tableName, replacement.meta)
	published, err := d.persistCatalogLocked()
	if !published {
		d.catalog.Tables.set(tableName, meta)
		return nil, err
	}
	replacement.schemaRev = d.nextTableSchemaRevLocked()
	d.tables.set(tableName, replacement)
	d.advanceLayoutEpochLocked()
	if err != nil {
		return nil, err
	}
	return result{}, nil
}

func (t *tx) stageChangeTrigger(ctx context.Context, s *ast.Statement, tableName, name string) (driver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, driver.ErrBadConn
	}
	tbl, exists := t.effectiveTableLocked(tableName)
	if !exists || tbl == nil || tbl.meta.isMaterializedView() {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	old, tr, next, err := buildTriggerChange(tbl.meta, s, name, t.conn.lookupTriggerFunction)
	if err != nil {
		return nil, err
	}
	if old == nil && tr == nil {
		return result{}, nil
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, tableName)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(tableName)
	nextTable := state.incarnation.cloneShadow()
	nextTable.meta.Triggers = next
	nextTable.meta.invalidateCompiledConstraints()
	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	info, hasInfo := ddl.tableInfo(tableName)
	if !hasInfo {
		info = txShadowTableMeta{originName: tableName}
	}
	info.altered = true
	ddl.setTableInfo(tableName, info)
	ddl.opCount++
	t.conn.syncTriggerFuncRefsLocked()
	return result{}, nil
}

func triggerQuery(predicate string) string { return "SELECT * FROM _check WHERE (" + predicate + ")" }

const maxTableTriggers = 128

func appendTriggers(w vibejson.TrustedAppender, triggers []triggerMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`,"triggers":[`)
	for i, t := range triggers {
		if i > 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.RawByteUnchecked('[').String(t.Name).RawByteUnchecked(',').String(t.Function).RawByteUnchecked(',').String(t.Predicate).RawByteUnchecked(',').String(t.Message)
		if t.special() {
			w = w.RawByteUnchecked(',').String(t.options())
		}
		w = w.RawByteUnchecked(']')
	}
	return w.RawByteUnchecked(']')
}

func decodeTriggers(c *vibejson.DecodeCursor, dst *[]triggerMeta) error {
	invalid := errors.New("vibedb: invalid SQL catalog trigger binding")
	if err := c.BeginArray("triggers"); err != nil {
		return err
	}
	for {
		ok, err := c.NextElement(len(*dst) == 0)
		if err != nil || !ok {
			return err
		}
		if len(*dst) >= maxTableTriggers {
			return invalid
		}
		if err := c.BeginArray("trigger binding"); err != nil {
			return err
		}
		var t triggerMeta
		for i, v := range [...]*string{&t.Name, &t.Function, &t.Predicate, &t.Message} {
			ok, err := c.NextElement(i == 0)
			if err != nil || !ok {
				return invalid
			}
			if err := decodeBoundedCatalogString(c, v, maxCatalogBytes, "trigger field"); err != nil {
				return err
			}
		}
		if extra, err := c.NextElement(false); err != nil {
			return invalid
		} else if extra {
			var opts string
			if decodeBoundedCatalogString(c, &opts, maxCatalogBytes, "trigger options") != nil || !t.readOptions(opts) {
				return invalid
			}
			if extra, err = c.NextElement(false); err != nil || extra {
				return invalid
			}
		}
		if _, err := validateTriggerFields(t); err != nil {
			return invalid
		}
		if t.Name == "" || t.Function == "" || len(*dst) > 0 && (*dst)[len(*dst)-1].Name >= t.Name {
			return invalid
		}
		*dst = append(*dst, t)
	}
}

// Legacy zero masks denote INSERT OR UPDATE only.
func (m *tableMeta) hasDeleteTriggers() bool {
	if m != nil {
		for i := range m.Triggers {
			if m.Triggers[i].Events&uint8(ast.TriggerDelete) != 0 {
				return true
			}
		}
	}
	return false
}
