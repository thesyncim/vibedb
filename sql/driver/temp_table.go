package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

const tempRowIDField = "__vibedb_temp_rowid"

// tempTable holds one session-scoped in-memory temporary table.
type tempTable struct {
	materialization *viewMeta
	name            string
	meta            *tableMeta
	schema          *store.Schema
	primary         vibejson.CompiledPointer
	primaries       []vibejson.CompiledPointer
	syntheticPK     bool
	nextRowID       int64
	onCommit        sqlast.TempTableOnCommit
	rows            memoryRows
	fks             []memoryFK
	incoming        int
}

func (t *tempTable) clone() *tempTable {
	cp := t.cloneRows()
	if cp != nil {
		cp.fks = cloneMemoryFKs(t.fks)
	}
	return cp
}

// Statement staging only touches rows. The FK planner updates the live
// reverse lookups once, after all checks pass.
func (t *tempTable) cloneRows() *tempTable {
	if t == nil {
		return nil
	}
	cp := &tempTable{
		materialization: t.materialization,
		incoming:        t.incoming,
		name:            t.name,
		meta:            cloneTableMeta(t.meta),
		schema:          t.schema,
		primary:         t.primary,
		primaries:       slices.Clone(t.primaries),
		syntheticPK:     t.syntheticPK,
		nextRowID:       t.nextRowID,
		onCommit:        t.onCommit,
		rows:            t.rows.clone(),
	}
	if cp.rows.columns != nil && t.rows.columns.schema == t.meta.Schema {
		cp.rows.columns.schema = cp.meta.Schema
	}
	return cp
}

func (t *tempTable) asTableWrapper() *table {
	return &table{
		meta:      t.meta,
		schema:    t.schema,
		primary:   t.primary,
		primaries: t.primaries,
	}
}

func (t *tempTable) nextSyntheticKey() string {
	t.nextRowID++
	return fmt.Sprintf("__row_%020d", t.nextRowID)
}

func (t *tempTable) documentKey(document []byte, maxKeyBytes int) (string, error) {
	if t.syntheticPK {
		return t.nextSyntheticKey(), nil
	}
	return tableDocumentKey(t.asTableWrapper(), document, maxKeyBytes)
}

func (t *tempTable) truncateRows() {
	t.rows = memoryRows{}
	for i := range t.fks {
		t.fks[i].reset()
	}
}

func injectTempRowID(doc []byte, key string) []byte {
	trimmed := bytes.TrimSpace(doc)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return doc
	}
	inner := bytes.TrimSpace(trimmed[1 : len(trimmed)-1])
	var buf []byte
	buf = append(buf, `{"`+tempRowIDField+`":`...)
	buf = strconv.AppendQuote(buf, key)
	if len(inner) > 0 {
		buf = append(buf, ',')
		buf = append(buf, inner...)
	}
	buf = append(buf, '}')
	return buf
}

var tempRowIDPointer = func() vibejson.CompiledPointer {
	cp, err := vibejson.CompilePointer("/" + tempRowIDField)
	if err != nil {
		panic("driver: compile temp rowid pointer: " + err.Error())
	}
	return cp
}()

func extractTempRowID(doc []byte) (string, bool) {
	val, found, err := tempRowIDPointer.GetRaw(doc)
	if err != nil || !found || val.Kind() != jsondoc.String {
		return "", false
	}
	var s string
	if err := vibejson.Unmarshal(val.Bytes(), &s); err != nil {
		return "", false
	}
	return s, true
}

type tempNamedEntry[V any] struct {
	name string
	val  V
}

type tempCatalogSnapshot struct {
	valid          bool
	extensions     *ext.Manager
	views          []tempNamedEntry[*viewMeta]
	propertyGraphs []tempNamedEntry[*propertyGraph]
	tables         []tempNamedEntry[*tempTable]
	sequences      []tempNamedEntry[*localSequence]
}

func snapshotMapEntries[V any](src map[string]V) []tempNamedEntry[V] {
	if len(src) == 0 {
		return nil
	}
	out := make([]tempNamedEntry[V], 0, len(src))
	for k, v := range src {
		out = append(out, tempNamedEntry[V]{name: k, val: v})
	}
	return out
}

func restoreMapEntries[V any](dst map[string]V, src []tempNamedEntry[V], makeIfEmpty bool) map[string]V {
	if len(src) == 0 {
		if dst != nil {
			clear(dst)
			return dst
		}
		if makeIfEmpty {
			return make(map[string]V)
		}
		return nil
	}
	if dst == nil {
		dst = make(map[string]V, len(src))
	} else {
		clear(dst)
	}
	for i := range src {
		dst[src[i].name] = src[i].val
	}
	return dst
}

type tempSavepointFrame struct {
	portalMark uint64
	name       string
	snap       tempCatalogSnapshot
}

// tempCatalog owns all session-scoped temporary tables and their owned
// sequences for one connection/session. It is strictly single-consumer.
type tempCatalog struct {
	portals         *PortalRegistry
	recycled        *memoryColumns
	spareProjection *columnProjection
	updateScratch   *columnUpdateScratch
	extensions      *ext.Manager
	readSet         []query.NamedSnapshot // the last read's tables, never modified in place
	views           map[string]*viewMeta
	propertyGraphs  map[string]*propertyGraph
	tables          map[string]*tempTable
	sequences       map[string]*localSequence
	epoch           uint64
	inTx            bool
	txReadOnly      bool
	local           localSettings
	txBase          tempCatalogSnapshot
	savepoints      []tempSavepointFrame
	// The ordinary CALL opens one mark. Nesting grows the slice as usual.
	firstMark [1]tempSavepointFrame
}

func newTempCatalog() *tempCatalog {
	return &tempCatalog{
		tables:    make(map[string]*tempTable),
		sequences: make(map[string]*localSequence),
		epoch:     1,
	}
}

func (tc *tempCatalog) snapshot() tempCatalogSnapshot {
	var tables []tempNamedEntry[*tempTable]
	if len(tc.tables) > 0 {
		tables = make([]tempNamedEntry[*tempTable], 0, len(tc.tables))
		for k, v := range tc.tables {
			tables = append(tables, tempNamedEntry[*tempTable]{name: k, val: v.clone()})
		}
	}
	return tempCatalogSnapshot{
		valid:          true,
		extensions:     tc.extensions,
		views:          snapshotMapEntries(tc.views),
		propertyGraphs: snapshotMapEntries(tc.propertyGraphs),
		tables:         tables,
		sequences:      snapshotMapEntries(tc.sequences),
	}
}

func (tc *tempCatalog) restore(snap tempCatalogSnapshot) {
	tc.readSet = nil
	tc.extensions = snap.extensions
	tc.views = restoreMapEntries(tc.views, snap.views, false)
	tc.propertyGraphs = restoreMapEntries(tc.propertyGraphs, snap.propertyGraphs, false)
	if tc.tables == nil {
		tc.tables = make(map[string]*tempTable, len(snap.tables))
	} else {
		clear(tc.tables)
	}
	for i := range snap.tables {
		tc.tables[snap.tables[i].name] = snap.tables[i].val.clone()
	}
	tc.sequences = restoreMapEntries(tc.sequences, snap.sequences, true)
	tc.epoch++
}

func (tc *tempCatalog) beginTx(readOnly bool) {
	if tc == nil {
		return
	}
	tc.inTx = true
	tc.txReadOnly = readOnly
	tc.local = localSettings{}
	tc.txBase = tc.snapshot()
	tc.savepoints = tc.savepoints[:0]
}

// Memory transactions own the connection until commit or rollback. Reads,
// DELETE misses and nextval cannot mutate the catalog. Leave the
// rollback image absent until the first write. An explicit valid flag
// distinguishes an empty captured snapshot from an uncaptured one.
func (tc *tempCatalog) beginMemoryTx(readOnly bool) {
	tc.inTx = true
	tc.txReadOnly = readOnly
	tc.local = localSettings{}
	tc.savepoints = tc.savepoints[:0]
}

func (tc *tempCatalog) beforeWrite() {
	if tc.inTx && !tc.txBase.valid {
		tc.txBase = tc.snapshot()
		// Marks taken before the first write share the immutable base.
		// restore clones it, so rollback to one mark preserves all others.
		for i := range tc.savepoints {
			tc.savepoints[i].snap = tc.txBase
		}
	}
}

func (tc *tempCatalog) savepoint(name string) error {
	if tc == nil || !tc.inTx {
		return ErrNoTransaction
	}
	if name == "" {
		return errors.New("vibedb: SAVEPOINT requires a name")
	}
	if len(tc.savepoints) >= maxSavepointFrames {
		return fmt.Errorf("%w: at most %d SAVEPOINT marks per transaction", ErrTooManySavepoints, maxSavepointFrames)
	}
	var snap tempCatalogSnapshot
	if tc.txBase.valid {
		snap = tc.snapshot()
	}
	var mark uint64
	if tc.portals != nil {
		mark = tc.portals.Mark()
	}
	if tc.savepoints == nil {
		tc.savepoints = tc.firstMark[:0]
	}
	tc.savepoints = append(tc.savepoints, tempSavepointFrame{
		portalMark: mark,
		name:       name,
		snap:       snap,
	})
	if len(tc.savepoints) == 2 {
		// Growth moved the first frame. Do not retain its catalog snapshot.
		tc.firstMark[0] = tempSavepointFrame{}
	}
	return nil
}

func (tc *tempCatalog) releaseSavepoint(name string) error {
	if tc == nil || !tc.inTx {
		return ErrNoTransaction
	}
	for i := len(tc.savepoints) - 1; i >= 0; i-- {
		if tc.savepoints[i].name == name {
			clear(tc.savepoints[i:])
			tc.savepoints = tc.savepoints[:i]
			return nil
		}
	}
	return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
}

func (tc *tempCatalog) rollbackToSavepoint(name string) error {
	if tc == nil || !tc.inTx {
		return ErrNoTransaction
	}
	for i := len(tc.savepoints) - 1; i >= 0; i-- {
		if tc.savepoints[i].name == name {
			if tc.portals != nil {
				tc.portals.RollbackTo(tc.savepoints[i].portalMark)
			}
			if snap := tc.savepoints[i].snap; snap.valid {
				tc.restore(snap)
			}
			clear(tc.savepoints[i+1:])
			tc.savepoints = tc.savepoints[:i+1]
			return nil
		}
	}
	return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
}

func (tc *tempCatalog) commitTx() {
	if tc == nil {
		return
	}
	// A memory transaction without a rollback image performed
	// no writes. Its bounded read cache remains valid unless an ON
	// COMMIT action changes a table below.
	if tc.txBase.valid {
		tc.readSet = nil
	}
	tc.endTx()
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) rollbackTx() {
	if tc == nil {
		return
	}
	if tc.inTx && tc.txBase.valid {
		tc.restore(tc.txBase)
	}
	tc.endTx()
}

func (tc *tempCatalog) endTx() {
	if tc.portals != nil {
		tc.portals.Reset()
		tc.portals = nil
	}
	tc.inTx = false
	tc.txReadOnly = false
	tc.txBase = tempCatalogSnapshot{}
	clear(tc.savepoints)
	if cap(tc.savepoints) > 4 {
		tc.savepoints = nil
	} else {
		tc.savepoints = tc.savepoints[:0]
	}
}

func (tc *tempCatalog) applyOnCommit() {
	if tc == nil || len(tc.tables) == 0 {
		return
	}
	tc.readSet = nil
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) applyOnCommitActions() {
	var toDrop []string
	for name, tbl := range tc.tables {
		switch tbl.onCommit {
		case sqlast.OnCommitDrop:
			tc.readSet = nil
			toDrop = append(toDrop, name)
		case sqlast.OnCommitDeleteRows:
			tc.readSet = nil
			tbl.truncateRows()
		}
	}
	for _, name := range toDrop {
		tc.dropTableMetadata(name)
	}
}

// dropReferencingForeignKeys removes every foreign key of another table that
// references name, as DROP TABLE ... CASCADE does: the referencing tables
// and their rows stay. A transaction snapshot holds its own table clones, so
// rollback restores the constraints.
func (tc *tempCatalog) dropReferencingForeignKeys(name string) {
	for childName, child := range tc.tables {
		if childName == name || child == nil || child.meta == nil {
			continue
		}
		parallel := len(child.fks) == len(child.meta.ForeignKeys)
		var keptMeta []foreignKeyMeta
		var keptFKs []memoryFK
		removed := 0
		for i, fk := range child.meta.ForeignKeys {
			if fk.RefTable == name {
				removed++
				continue
			}
			keptMeta = append(keptMeta, fk)
			if parallel {
				keptFKs = append(keptFKs, child.fks[i])
			}
		}
		if removed == 0 {
			continue
		}
		child.meta.ForeignKeys = keptMeta
		if parallel {
			child.fks = keptFKs
		}
		if parent := tc.tables[name]; parent != nil {
			parent.incoming -= removed
		}
	}
	tc.epoch++
}

func (tc *tempCatalog) dropTableMetadata(name string) {
	if t := tc.tables[name]; t != nil && t.meta != nil {
		if tc.recycled != nil && tc.recycled.schema == t.meta.Schema {
			tc.recycled = nil
		}
		for _, fk := range t.meta.ForeignKeys {
			if parent := tc.tables[fk.RefTable]; parent != nil {
				parent.incoming--
			}
		}
	}
	delete(tc.tables, name)
	for seqName, seq := range tc.sequences {
		if seq.table == name {
			delete(tc.sequences, seqName)
		}
	}
	tc.epoch++
}

func (tc *tempCatalog) discardAll() {
	if tc == nil {
		return
	}
	clear(tc.tables)
	tc.readSet = nil
	tc.recycled = nil
	tc.spareProjection = nil
	clear(tc.views)
	clear(tc.propertyGraphs)
	clear(tc.sequences)
	tc.txBase = tempCatalogSnapshot{}
	tc.savepoints = nil
	if tc.portals != nil {
		tc.portals.Reset()
		tc.portals = nil
	}
	tc.inTx = false
	tc.txReadOnly = false
	tc.epoch++
}

func (tc *tempCatalog) allocateOwnedSequenceName(table, column string, pending *bytemap.Set) string {
	return columnSequenceName(table, column, func(name string) bool {
		return (pending != nil && pending.HasString(name)) || tc.sequences[name] != nil || tc.tables[name] != nil || tc.views[name] != nil
	})
}

func stripPGTempPrefix(name string) (bare string, explicitTemp bool) {
	if strings.HasPrefix(name, "pg_temp.") {
		return strings.TrimPrefix(name, "pg_temp."), true
	}
	return name, false
}

func (tc *tempCatalog) lookup(name string) (tbl *tempTable, bare string, explicitTemp bool) {
	bare, explicitTemp = stripPGTempPrefix(name)
	if tc == nil {
		return nil, bare, explicitTemp
	}
	return tc.tables[bare], bare, explicitTemp
}

func (tc *tempCatalog) tableInfos() []TableInfo {
	if tc == nil || len(tc.tables) == 0 {
		return nil
	}
	out := make([]TableInfo, 0, len(tc.tables))
	for name, tbl := range tc.tables {
		out = append(out, tableInfoFromMeta(name, tbl.meta))
	}
	slices.SortFunc(out, func(a, b TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// ensureTemps lazily initializes the session's in-memory temporary catalog.
// If called mid-transaction (after BEGIN or SAVEPOINT), it synchronizes the
// transaction base and any active savepoint marks so ROLLBACK / ROLLBACK TO
// cleanly undo temporary tables created later in the transaction.
func (c *conn) ensureTemps() *tempCatalog {
	if c.temps == nil {
		c.temps = newTempCatalog()
		if c.tx != nil && !c.tx.done {
			c.temps.beginTx(c.tx.readOnly)
			for i := range c.tx.savepoints {
				_ = c.temps.savepoint(c.tx.savepoints[i].name)
			}
		}
	}
	return c.temps
}

func (c *conn) tempEpoch() uint64 {
	if c == nil || c.temps == nil {
		return 0
	}
	return c.temps.epoch
}

func (c *conn) lookupTempTable(name string) *tempTable {
	if c == nil || c.temps == nil {
		return nil
	}
	tbl, _, _ := c.temps.lookup(name)
	return tbl
}

func (c *conn) isTempName(name string) bool {
	if name == "" {
		return false
	}
	bare, explicit := stripPGTempPrefix(name)
	if explicit {
		return true
	}
	return c != nil && c.temps != nil && c.temps.tables[bare] != nil
}

func (c *conn) isTempIndex(indexName, tableName string) bool {
	if c == nil || c.temps == nil {
		return false
	}
	if tableName != "" {
		if _, explicit := stripPGTempPrefix(tableName); explicit {
			return true
		}
		if tbl := c.lookupTempTable(tableName); tbl != nil {
			return true
		}
		return false
	}
	for _, tbl := range c.temps.tables {
		if tbl.meta != nil {
			for _, idx := range tbl.meta.Indexes {
				if idx.Name == indexName {
					return true
				}
			}
		}
	}
	return false
}

func (c *conn) inActiveTx() bool {
	if c == nil {
		return false
	}
	if c.tx != nil {
		return !c.tx.done
	}
	return c.temps != nil && c.temps.inTx
}

func (c *conn) isReadOnlyTx() bool {
	if c == nil {
		return false
	}
	if c.tx != nil {
		return c.tx.refusesWrites()
	}
	return c.temps != nil && c.temps.inTx && c.temps.txReadOnly
}

// classifyTempStatement inspects tree to determine whether it is a temp-target
// operation (tempOp) and/or depends on at least one temp table (hasTempDep).
func (c *conn) classifyTempStatement(tree *sqlast.Statement) (tempOp bool, hasTempDep bool) {
	if tree == nil {
		return false, false
	}
	checkDeps := func(deps []physicalDependency) bool {
		for _, dep := range deps {
			if c.isTempName(dep.name) {
				return true
			}
		}
		return false
	}
	switch tree.Kind {
	case sqlast.KindCreateTable:
		if tree.CreateTable != nil && tree.CreateTable.Temporary {
			return true, true
		}
		if tree.CreateTable != nil && tree.CreateTable.AsQuery != nil {
			if checkDeps(selectExecutablePhysicalDependencies(tree.CreateTable.AsQuery)) {
				return false, true
			}
		}
		return false, false
	case sqlast.KindDropTable:
		if tree.DropTable != nil && c.isTempName(tree.DropTable.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindTruncate:
		if tree.Truncate != nil {
			tables := tree.Truncate.Tables
			if len(tables) == 0 && tree.Truncate.Table != "" {
				tables = []string{tree.Truncate.Table}
			}
			for _, name := range tables {
				if c.isTempName(name) {
					return true, true
				}
			}
		}
		return false, false
	case sqlast.KindAlterTable:
		if tree.AlterTable != nil && c.isTempName(tree.AlterTable.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindCreateIndex:
		if tree.CreateIndex != nil && c.isTempName(tree.CreateIndex.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindDropIndex:
		if tree.DropIndex != nil && c.isTempIndex(tree.DropIndex.Name, tree.DropIndex.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindInsert:
		if tree.Insert == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Insert.Table)
		sourceTemp := false
		if tree.Insert.Source != nil {
			sourceTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Insert.Source))
		}
		return targetTemp, targetTemp || sourceTemp
	case sqlast.KindUpdate:
		if tree.Update == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Update.Table)
		filterTemp := false
		if tree.Update.Filter != nil {
			filterTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Update.Filter))
		}
		return targetTemp, targetTemp || filterTemp
	case sqlast.KindDelete:
		if tree.Delete == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Delete.Table)
		filterTemp := false
		if tree.Delete.Filter != nil {
			filterTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Delete.Filter))
		}
		return targetTemp, targetTemp || filterTemp
	case sqlast.KindMerge:
		if tree.Merge == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Merge.TargetTable)
		srcTemp := tree.Merge.SourceTable != "" && c.isTempName(tree.Merge.SourceTable)
		if !srcTemp && tree.Merge.SourceQuery != nil {
			srcTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Merge.SourceQuery))
		}
		return targetTemp, targetTemp || srcTemp
	case sqlast.KindSelect:
		if tree.Select != nil && selectReferencesTemp(c, tree.Select) {
			return false, true
		}
		return false, false
	}
	return false, false
}

func selectReferencesTemp(c *conn, sel *sqlast.SelectStmt) bool {
	if sel == nil {
		return false
	}
	if plainTableRead(sel) {
		return c.isTempName(sel.From[0].Name)
	}
	for _, dep := range selectExecutablePhysicalDependencies(sel) {
		if c.isTempName(dep.name) {
			return true
		}
	}
	// Also walk lexical CTE bodies and FROM/subqueries in case an unreferenced CTE names pg_temp.
	var visited []*sqlast.SelectStmt
	var walkSel func(*sqlast.SelectStmt) bool
	var walkExpr func(*sqlast.Expr) bool
	var walkSet func(*sqlast.SetExpr) bool
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if e.Subquery != nil && walkSel(e.Subquery) {
			return true
		}
		for _, k := range e.Kids {
			if walkExpr(k) {
				return true
			}
		}
		return false
	}
	walkSet = func(se *sqlast.SetExpr) bool {
		if se == nil {
			return false
		}
		switch se.Kind {
		case sqlast.SetSelectExpr, sqlast.SetTableExpr:
			return walkSel(se.Select)
		case sqlast.SetBinaryExpr:
			return walkSet(se.Left) || walkSet(se.Right)
		case sqlast.SetGroupExpr:
			return walkSet(se.Child)
		}
		return false
	}
	walkSel = func(q *sqlast.SelectStmt) bool {
		if q == nil {
			return false
		}
		for _, v := range visited {
			if v == q {
				return false
			}
		}
		visited = append(visited, q)
		if q.With != nil {
			for i := range q.With.CTEs {
				if walkSel(q.With.CTEs[i].Query) {
					return true
				}
			}
		}
		if q.Set != nil && walkSet(q.Set.Root) {
			return true
		}
		for i := range q.From {
			rel := &q.From[i]
			switch rel.Kind {
			case sqlast.RelationTable:
				if c.isTempName(rel.Name) {
					return true
				}
			case sqlast.RelationDerived, sqlast.RelationCTE:
				if walkSel(rel.Query) {
					return true
				}
			}
			if rel.On != nil && walkExpr(rel.On.Expr) {
				return true
			}
		}
		return walkExpr(q.Where) || walkExpr(q.Having)
	}
	return walkSel(sel)
}

// Only scalar bounds are consumed here. Normalization builds a page
// catalog, so do it once rather than for every lookup and mutation.
var tempMutationLimits = sync.OnceValue(func() durable.Options {
	opts, err := durable.NormalizeOptions(durable.Options{})
	if err != nil {
		panic(err)
	}
	return opts
})

// --- Execution Entry Points --------------------------------------------------

func (s *stmt) execTemp(ctx context.Context, args []any) (sqldriver.Result, error) {
	if s == nil || s.tree == nil {
		return nil, errors.New("vibedb: internal temp statement is nil")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.tree.Kind != sqlast.KindRefreshMaterializedView {
		s.conn.ensureTemps().readSet = nil
	}
	if s.conn.isReadOnlyTx() {
		return nil, ErrReadOnlyTransaction
	}
	if s.conn.memory != nil {
		s.conn.exec.Options.Extensions = s.conn.temps.extensions
		if err := s.validateMemoryViews(ctx); err != nil {
			return nil, err
		}
	}
	switch s.tree.Kind {
	case sqlast.KindCreateExtension, sqlast.KindDropExtension:
		return s.conn.temps.execMemoryExtension(s.extDDL)
	case sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView, sqlast.KindAnalyze:
		return s.conn.execMemoryView(ctx, s.views.ddl)
	case sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence:
		return s.conn.execMemorySequence(s.seqDDL)
	case sqlast.KindCreateTable:
		if s.tree.CreateTable != nil && s.tree.CreateTable.Temporary {
			if s.tree.CreateTable.AsQuery != nil {
				return s.conn.execCreateTempTableAsSelect(ctx, s.tree.CreateTable, args)
			}
			return s.conn.execCreateTempTable(ctx, s)
		}
		// Permanent CTAS reading from temp table(s):
		return s.conn.execCreateTableAsSelect(ctx, s.tree.CreateTable, args)
	case sqlast.KindDropTable:
		return s.conn.execDropTempTable(ctx, s.tree.DropTable)
	case sqlast.KindTruncate:
		return s.conn.execTruncateTempTables(ctx, s.tree.Truncate)
	case sqlast.KindAlterTable:
		return s.conn.execAlterTempTable(ctx, s)
	case sqlast.KindCreateIndex:
		return s.conn.execCreateTempIndex(ctx, s)
	case sqlast.KindDropIndex:
		return s.conn.execDropTempIndex(ctx, s.tree.DropIndex)
	case sqlast.KindInsert:
		if s.tempOp {
			return s.conn.execInsertTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execInsertPermFromTemp(ctx, s, args, nil, nil)
	case sqlast.KindUpdate:
		if s.tempOp {
			return s.conn.execUpdateTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execPermUpdateWithTempDep(ctx, s, args, nil, nil)
	case sqlast.KindDelete:
		if s.tempOp {
			return s.conn.execDeleteTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execPermDeleteWithTempDep(ctx, s, args, nil, nil)
	case sqlast.KindMerge:
		return s.conn.execMergeContext(ctx, s.tree.Merge, args)
	default:
		return nil, fmt.Errorf("vibedb: unsupported temporary table statement %s", s.tree.Kind)
	}
}

func (s *stmt) queryTempRows(ctx context.Context, args []any, open pagedReader) (*rows, error) {
	if s == nil || s.tree == nil {
		return nil, errors.New("vibedb: internal temp query is nil")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.conn.memory != nil {
		s.conn.exec.Options.Extensions = s.conn.temps.extensions
		if err := s.validateMemoryViews(ctx); err != nil {
			return nil, err
		}
	}
	if s.tree.Kind != sqlast.KindSelect {
		s.conn.ensureTemps().readSet = nil
	}
	if s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil && s.tree.Merge.Returning != nil {
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		cursor, err := s.conn.queryMergeReturningCursor(ctx, s.tree.Merge, args, s.query.Columns())
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	// Mutation RETURNING on a temp table or permanent table with temp source:
	if s.mutation != nil && s.tree.Kind != sqlast.KindSelect {
		if s.conn.isReadOnlyTx() {
			return nil, ErrReadOnlyTransaction
		}
		var cursor query.Cursor
		var err error
		switch s.tree.Kind {
		case sqlast.KindInsert:
			if s.tempOp {
				_, err = s.conn.execInsertTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execInsertPermFromTemp(ctx, s, args, s.query, &cursor)
			}
		case sqlast.KindUpdate:
			if s.tempOp {
				_, err = s.conn.execUpdateTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execPermUpdateWithTempDep(ctx, s, args, s.query, &cursor)
			}
		case sqlast.KindDelete:
			if s.tempOp {
				_, err = s.conn.execDeleteTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execPermDeleteWithTempDep(ctx, s, args, s.query, &cursor)
			}
		default:
			return nil, fmt.Errorf("vibedb: unsupported temporary RETURNING statement %s", s.tree.Kind)
		}
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}

	// Revalidate the primary key against the current table. A prepared
	// statement can outlive DROP/CREATE or transaction rollback.
	if s.pointCandidate && s.conn.memory != nil {
		if tbl, _, _ := s.conn.temps.lookup(s.query.Table()); tbl != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && tbl.meta.PrimaryKey == s.pointPath {
			if tbl.rows.columns != nil {
				if cur, used, err := s.queryColumns(tbl, args); used {
					if err != nil {
						return nil, err
					}
					if err := contextCheckpoint(ctx); err != nil {
						return nil, err
					}
					s.conn.open = true
					return s.conn.resetRows(s, cur, nil), nil
				}
			}
			keys, err := s.conn.bindPointPredicateKeys(s.pointPredicate, args, tempMutationLimits().MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if len(keys) <= 1 {
				source := query.FromSnapshot(store.Snapshot{})
				if len(keys) == 1 {
					if _, doc := tbl.rows.readKey(keys[0], &s.conn.pointRaw); doc != nil {
						s.conn.pointSource.Bind(doc)
						source = query.FromValidatedRaw(&s.conn.pointSource)
					}
				}
				cursor, err := s.query.RunInto(&s.conn.exec, source, args)
				s.conn.pointSource.Bind(nil)
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
		}
	}

	// SELECT / EXPLAIN / EXPLAIN ANALYZE involving temp tables:
	deps := s.dependencies
	// Memory plans always compute dependencies during preparation. An
	// empty set is final for a scalar SELECT such as nextval().
	if s.conn.memory == nil && len(deps) == 0 && s.tree.Select != nil {
		deps = selectExecutablePhysicalDependencies(s.tree.Select)
	}
	driving := s.query.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}

	if s.explain && !s.analyze {
		// Validate all referenced tables exist before explaining.
		if err := s.validateTempSelectDependencies(ctx, deps); err != nil {
			return nil, err
		}
		plan, err := s.query.ExplainBoundWith(args, query.ExplainOptions{})
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
	}

	if open != nil && s.pageJoinEligible(true) {
		return nil, open.openPaged(ctx, s, args, nil, nil)
	}
	if open != nil && s.pageCursorEligible() {
		if tbl, _, _ := s.conn.temps.lookup(driving); tbl != nil && !tbl.meta.isUnpopulatedMatView() {
			if call, ok := open.(*procedureCall); ok {
				if used, err := s.openColumns(ctx, call, &tbl.rows); used {
					return nil, err
				}
			}
			if tbl.rows.count <= cursorPageRows {
				return s.openSmallPage(ctx, args, &tbl.rows, open)
			}
			return nil, open.openPaged(ctx, s, args, &tbl.rows, nil)
		}
	}
	started := time.Now()
	tables, err := s.conn.readTables(ctx, deps)
	if err != nil {
		return nil, err
	}
	cursor, err := s.query.RunInto(&s.conn.exec, query.FromNamedSnapshots(tables, driving), args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.explain && s.analyze {
		returned := 0
		for cursor.Next() {
			returned++
		}
		stats := s.conn.exec.Stats
		plan, planErr := s.query.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: time.Since(started).Nanoseconds(),
			Rows:               returned,
			ActualAccessPath:   "temp-scan",
			Stats:              stats,
		})
		if planErr != nil {
			return nil, planErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func (s *stmt) validateTempSelectDependencies(ctx context.Context, deps []physicalDependency) error {
	for _, dep := range deps {
		tbl, _, explicitTemp := s.conn.temps.lookup(dep.name)
		if tbl != nil {
			continue
		}
		if explicitTemp {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
		if isVirtualCatalogTable(dep.name) {
			continue
		}
		if s.conn.db == nil {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
		if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
			return err
		}
		_, exists := s.conn.db.tables[dep.name]
		s.conn.db.mu.RUnlock()
		if !exists {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
	}
	return nil
}

// --- Temp DDL ----------------------------------------------------------------

func (c *conn) execCreateTempTable(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tc := c.ensureTemps()
	ct := s.tree.CreateTable
	if ct == nil {
		return nil, errors.New("vibedb: internal CREATE TEMP TABLE AST is nil")
	}
	definition, err := s.mutation.LowerTable()
	if err != nil {
		return nil, err
	}
	name, _ := stripPGTempPrefix(definition.Name)
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE: %w", err)
	}
	if tc.tables[name] != nil || c.memory != nil && (tc.sequences[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil) {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}
	if len(ct.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE supports at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}

	syntheticPK := len(ct.PrimaryKey) == 0
	var pointer string
	var primary vibejson.CompiledPointer
	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer

	if !syntheticPK {
		pointers := make([]string, len(ct.PrimaryKey))
		primaries := make([]vibejson.CompiledPointer, len(ct.PrimaryKey))
		for i, path := range ct.PrimaryKey {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE %q primary key: %w", name, err)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
		if len(pointers) > 1 {
			primaryKeysMeta = pointers
			tablePrimaries = primaries
		}
	}

	var uniqueIndexes []indexMeta
	idxOrdinal := 0
	addUnique := func(paths []string) {
		if len(paths) == 0 || (!syntheticPK && len(paths) == 1 && len(primaryKeysMeta) == 0 && paths[0] == pointer) {
			return
		}
		idxOrdinal++
		uniqueIndexes = append(uniqueIndexes, indexMeta{
			Name:   fmt.Sprintf("%s_uq_%d", name, idxOrdinal),
			Paths:  paths,
			Unique: true,
		})
	}
	for _, col := range ct.Columns {
		if col.Unique && col.Path != nil {
			addUnique([]string{string(col.Path.AppendPointer(nil))})
		}
	}
	if len(ct.Excludes) != 0 {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
	}
	for _, uq := range ct.UniqueConstraints {
		paths := make([]string, 0, len(uq))
		for _, p := range uq {
			if p != nil {
				paths = append(paths, string(p.AppendPointer(nil)))
			}
		}
		addUnique(paths)
	}

	if err := validateGeneratedColumnDefs(ct.Columns); err != nil {
		return nil, err
	}

	schemaMetaVal := schemaMetaForCreate(definition.Schema, ct)
	var checkSQLs []string
	var checkNames []string
	addCheck := func(cname, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, cname)
	}

	var createdSeqIdx bytemap.Set
	var createdSeqs []tempNamedEntry[*localSequence]
	if schemaMetaVal != nil {
		type tempColAttr struct {
			path         string
			defaultSQL   string
			identity     string
			identitySeq  string
			generatedSQL string
			sqlType      string
			exactNumeric bool
		}
		var attrBuf [16]tempColAttr
		attrs := attrBuf[:0]
		if len(ct.Columns) > len(attrBuf) {
			attrs = make([]tempColAttr, 0, len(ct.Columns))
		}
		var pathBuf [64]byte
		for _, col := range ct.Columns {
			if col.Path != nil {
				colPath := string(col.Path.AppendPointer(pathBuf[:0]))
				colName := strings.TrimPrefix(colPath, "/")
				attr := tempColAttr{
					path:         colPath,
					exactNumeric: col.ExactNumeric,
					sqlType:      col.SQLType,
				}
				if col.HasDefault && col.DefaultSQL != "" {
					attr.defaultSQL = col.DefaultSQL
				}
				if col.HasGenerated && col.GeneratedSQL != "" {
					attr.generatedSQL = col.GeneratedSQL
				}
				if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
					seqName := tc.allocateOwnedSequenceName(name, colName, &createdSeqIdx)
					state, err := columnSequence(col.Serial, col.IdentityOptions, name, colName)
					if err != nil {
						return nil, err
					}
					createdSeqIdx.AddString(seqName)
					createdSeqs = append(createdSeqs, tempNamedEntry[*localSequence]{
						name: seqName,
						val:  newLocalSequence(seqName, state),
					})
					attr.identitySeq = seqName
					if col.Serial != sqlast.SerialNone {
						attr.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
					} else if col.Identity == sqlast.IdentityAlways {
						attr.identity = "always"
					} else if col.Identity == sqlast.IdentityByDefault {
						attr.identity = "by_default"
					}
				}
				attrs = append(attrs, attr)
			}
			if col.CheckSQL != "" {
				addCheck(col.CheckName, col.CheckSQL)
			}
		}
		var attrIdx bytemap.Table[uint32]
		if len(attrs) > 16 {
			attrIdx.Reserve(len(attrs))
			for i := range attrs {
				attrIdx.PutString(attrs[i].path, uint32(i))
			}
		}
		for i := range schemaMetaVal.Fields {
			f := &schemaMetaVal.Fields[i]
			pos := -1
			if attrIdx.Len() > 0 {
				if v, ok := attrIdx.GetString(f.Path); ok {
					pos = int(v)
				}
			} else {
				for j := range attrs {
					if attrs[j].path == f.Path {
						pos = j
						break
					}
				}
			}
			if pos < 0 {
				continue
			}
			a := &attrs[pos]
			if a.defaultSQL != "" {
				f.DefaultSQL = a.defaultSQL
			}
			if a.identity != "" {
				f.Identity = a.identity
			}
			if a.identitySeq != "" {
				f.IdentitySequence = a.identitySeq
			}
			if a.generatedSQL != "" {
				f.GeneratedExpr = a.generatedSQL
			}
			if a.exactNumeric {
				f.ExactNumeric = true
			}
			if a.sqlType != "" {
				f.SQLType = a.sqlType
			}
		}
	} else {
		for _, col := range ct.Columns {
			if col.CheckSQL != "" {
				addCheck(col.CheckName, col.CheckSQL)
			}
		}
	}
	for i, chkSQL := range ct.CheckSQLs {
		if chkSQL != "" {
			chkName := ""
			if i < len(ct.CheckNames) {
				chkName = ct.CheckNames[i]
			}
			addCheck(chkName, chkSQL)
		}
	}

	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
	}
	if hasNonEmptyString(checkNames) {
		meta.CheckNames = checkNames
	}

	if err := meta.validateRules(); err != nil {
		return nil, err
	}

	var fks []memoryFK
	if c.memory != nil {
		fks, err = tc.prepareFKs(name, meta, ct)
		if err != nil {
			return nil, err
		}
	} else if len(collectCreateTableForeignKeys(ct)) != 0 {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "temporary tables cannot have foreign keys")
	}
	for i := range createdSeqs {
		tc.sequences[createdSeqs[i].name] = createdSeqs[i].val
	}
	tc.tables[name] = &tempTable{
		fks:         fks,
		name:        name,
		meta:        meta,
		schema:      definition.Schema,
		primary:     primary,
		primaries:   tablePrimaries,
		syntheticPK: syntheticPK,
		onCommit:    ct.OnCommit,
	}
	for _, fk := range meta.ForeignKeys {
		tc.tables[fk.RefTable].incoming++
	}
	tc.epoch++
	if !c.inActiveTx() {
		tc.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execCreateTempTableAsSelect(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
	args []any,
) (sqldriver.Result, error) {
	if ct == nil || ct.AsQuerySQL == "" {
		return nil, errors.New("vibedb: CREATE TEMP TABLE AS requires a SELECT query")
	}
	tc := c.ensureTemps()
	name, _ := stripPGTempPrefix(ct.Table)
	if tc.tables[name] != nil || c.memory != nil && (tc.sequences[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil) {
		if ct.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}

	rawStmt, err := c.PrepareContext(ctx, ct.AsQuerySQL)
	if err != nil {
		return nil, err
	}
	qStmt, ok := rawStmt.(*stmt)
	if !ok {
		_ = rawStmt.Close()
		return nil, errors.New("vibedb: unexpected statement type in CREATE TEMP TABLE AS")
	}
	namedArgs := make([]sqldriver.NamedValue, len(args))
	for i, a := range args {
		namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: a}
	}
	rowset, err := qStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		_ = qStmt.Close()
		return nil, err
	}
	cols := rowset.Columns()
	if len(cols) == 0 {
		_ = rowset.Close()
		_ = qStmt.Close()
		return nil, errors.New("vibedb: CREATE TEMP TABLE AS SELECT produced no columns")
	}
	var collected [][]sqldriver.Value
	for {
		vals := make([]sqldriver.Value, len(cols))
		nextErr := rowset.Next(vals)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			_ = rowset.Close()
			_ = qStmt.Close()
			return nil, nextErr
		}
		collected = append(collected, vals)
	}
	_ = rowset.Close()
	_ = qStmt.Close()

	// Build schema without forcing a primary key so duplicate rows from SELECT
	// are preserved identically to PostgreSQL CREATE TEMP TABLE ... AS SELECT.
	var schema *store.Schema
	var schemaMetaVal *schemaMeta
	wholeDoc := len(cols) == 1 && cols[0] == sqlast.DocumentColumn
	if !wholeDoc {
		fields := make([]store.SchemaField, len(cols))
		for i, col := range cols {
			fields[i] = store.SchemaField{
				Path:     "/" + col,
				Types:    store.SchemaAny,
				Required: false,
			}
		}
		compiled, err := store.CompileSchema(store.SchemaDefinition{
			Root:   store.SchemaObject,
			Fields: fields,
		})
		if err != nil {
			return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE AS %q: %w", name, err)
		}
		schema = compiled
		schemaMetaVal = schemaMetaFrom(schema)
	}

	tbl := &tempTable{
		name:        name,
		meta:        &tableMeta{Schema: schemaMetaVal},
		schema:      schema,
		syntheticPK: true,
		onCommit:    ct.OnCommit,
	}

	colKeyJSON := make([][]byte, len(cols))
	for i, col := range cols {
		colKeyJSON[i] = strconv.AppendQuote(nil, col)
	}
	for _, r := range collected {
		var doc []byte
		if wholeDoc {
			switch v := r[0].(type) {
			case []byte:
				doc = append([]byte(nil), v...)
			case string:
				doc = []byte(v)
			default:
				return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE AS expected JSON document, got %T", r[0])
			}
		} else {
			var buf []byte
			buf = append(buf, '{')
			for i := range cols {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = append(buf, colKeyJSON[i]...)
				buf = append(buf, ':')
				var encErr error
				buf, encErr = appendScalarJSON(buf, r[i])
				if encErr != nil {
					return nil, encErr
				}
			}
			buf = append(buf, '}')
			doc = buf
		}
		key := tbl.nextSyntheticKey()
		tbl.rows.insert(key, doc)
	}

	tc.tables[name] = tbl
	tc.epoch++
	if !c.inActiveTx() {
		tc.applyOnCommit()
	}
	return result{affected: int64(len(collected))}, nil
}

func (c *conn) execDropTempTable(ctx context.Context, drop *sqlast.DropTableStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop == nil {
		return nil, errors.New("vibedb: internal DROP TABLE AST is nil")
	}
	tbl, bare, _ := c.temps.lookup(drop.Table)
	if tbl == nil {
		if c.memory != nil && c.temps.propertyGraphs[bare] != nil {
			return nil, wrongPropertyGraphObjectType("DROP TABLE", bare, drop.Pos)
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
	}
	if drop.Cascade {
		if err := c.temps.checkMatViewDependents(bare, false); err != nil {
			return nil, err
		}
		for _, dep := range dependentViews(c.temps.views, bare, false) {
			delete(c.temps.views, dep)
		}
	} else if err := c.temps.checkViewDependents(bare, false); err != nil {
		return nil, err
	}
	if c.memory != nil && len(c.temps.propertyGraphs) != 0 {
		if drop.Cascade {
			for name, p := range c.temps.propertyGraphs {
				if p != nil && (p.Vertices == bare || p.Edges == bare) {
					delete(c.temps.propertyGraphs, name)
				}
			}
		} else if dep := firstDependentMemoryPropertyGraph(c.temps.propertyGraphs, bare); dep != "" {
			return nil, fmt.Errorf("%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE", ErrDependentObjects, bare, dep)
		}
	}
	if tbl.incoming > 0 {
		if drop.Cascade {
			c.temps.dropReferencingForeignKeys(bare)
		} else if child, fk := c.temps.fkSchema().firstReferencingForeignKeyLocked(bare, true); child != "" {
			return nil, fmt.Errorf("%w: %q is referenced by %s.%s", ErrDependentObjects, bare, child, fk)
		}
	}
	c.temps.dropTableMetadata(bare)
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execTruncateTempTables(ctx context.Context, trunc *sqlast.TruncateStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if trunc == nil {
		return nil, errors.New("vibedb: internal TRUNCATE AST is nil")
	}
	names := trunc.Tables
	if len(names) == 0 && trunc.Table != "" {
		names = []string{trunc.Table}
	}
	var single [1]*tempTable
	var singleName [1]string
	targets := single[:0]
	bareNames := singleName[:0]
	for _, rawName := range names {
		tbl, bare, explicit := c.temps.lookup(rawName)
		if tbl == nil {
			if explicit || c.db == nil {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, rawName)
			}
			return nil, fmt.Errorf("vibedb: TRUNCATE cannot mix permanent table %q with temporary tables in one statement", rawName)
		}
		if tbl.materialization != nil {
			return nil, fmt.Errorf("%w: cannot truncate materialized view %q", ErrWrongObjectType, bare)
		}
		targets = append(targets, tbl)
		bareNames = append(bareNames, bare)
	}
	for _, tbl := range targets {
		if tbl.incoming > 0 {
			for _, ref := range c.temps.fkSchema().referencingForeignKeysLocked(tbl.name) {
				if !slices.Contains(bareNames, ref.childTable) {
					return nil, fkReferencingError(tbl.name, ref.fk.Name, ref.childTable)
				}
			}
		}
	}
	for i, tbl := range targets {
		if d := tbl.rows.columns; d != nil && !c.inActiveTx() && d.schema == tbl.meta.Schema && d.resetForReuse() {
			c.temps.recycled = d
		}
		tbl.truncateRows()
		if trunc.RestartIdentity && c.temps != nil {
			for seqName, seq := range c.temps.sequences {
				if seq.table == bareNames[i] {
					state, err := restartSequence(seq.Position())
					if err != nil {
						return nil, err
					}
					c.temps.sequences[seqName] = seq.with(state)
				}
			}
		}
	}
	if !c.inActiveTx() && c.temps != nil {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execCreateTempIndex(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	def, err := s.mutation.LowerIndex()
	if err != nil {
		return nil, err
	}
	tbl, _, _ := c.temps.lookup(def.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, def.Table)
	}
	idxName := def.Definition.Name
	for _, existing := range tbl.meta.Indexes {
		if existing.Name == idxName {
			if def.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
		}
	}
	method := ""
	if def.Definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(def.Definition); err != nil {
			return nil, err
		}
		method = "tin"
	}
	newIdx := indexMeta{
		Name:   idxName,
		Paths:  slices.Clone(def.Definition.Paths),
		Method: method,
		Unique: def.Unique,
	}
	if def.Unique {
		if err := validateTempUniqueIndexOverDocs(tbl, []indexMeta{newIdx}, &tbl.rows); err != nil {
			return nil, err
		}
	}
	tbl.meta.Indexes = append(tbl.meta.Indexes, newIdx)
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execDropTempIndex(ctx context.Context, drop *sqlast.DropIndexStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop == nil {
		return nil, errors.New("vibedb: internal DROP INDEX AST is nil")
	}
	var target *tempTable
	if drop.HasTable {
		tbl, _, _ := c.temps.lookup(drop.Table)
		if tbl == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		target = tbl
	} else if c.temps != nil {
		var matches []*tempTable
		for _, tbl := range c.temps.tables {
			if tbl.meta == nil {
				continue
			}
			for _, idx := range tbl.meta.Indexes {
				if idx.Name == drop.Name {
					matches = append(matches, tbl)
					break
				}
			}
		}
		if len(matches) > 1 {
			return nil, fmt.Errorf("%w: %q", ErrIndexAmbiguous, drop.Name)
		}
		if len(matches) == 1 {
			target = matches[0]
		}
	}
	if target == nil {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
	}
	if target.incoming != 0 {
		for _, ref := range c.temps.fkSchema().referencingForeignKeysLocked(target.name) {
			if _, name, _, ok := matchUniqueBacking(target.meta, ref.fk.RefColumns); ok && name == drop.Name {
				return nil, ErrDependentObjects
			}
		}
	}
	found := false
	next := target.meta.Indexes[:0]
	for _, idx := range target.meta.Indexes {
		if idx.Name == drop.Name {
			found = true
			continue
		}
		next = append(next, idx)
	}
	if !found {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
	}
	target.meta.Indexes = next
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execAlterTempTable(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	def, err := s.mutation.LowerAlterTable()
	if err != nil {
		return nil, err
	}
	tbl, bare, _ := c.temps.lookup(def.Table)
	if tbl == nil {
		if def.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, def.Table)
	}
	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	alt := s.tree.AlterTable
	if c.memory == nil && alt != nil && (alt.ForeignKey != nil || alt.Column.ForeignKey != nil) {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "temporary tables cannot have foreign keys")
	}
	switch def.Action {
	case sqlast.AlterRenameTable, sqlast.AlterRenameColumn, sqlast.AlterDropColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
		if c.memory != nil && len(c.temps.propertyGraphs) != 0 {
			if dep := firstDependentMemoryPropertyGraph(c.temps.propertyGraphs, bare); dep != "" {
				if def.Action == sqlast.AlterRenameTable {
					return nil, fmt.Errorf("%w: cannot rename table %q because property graph %q depends on it", ErrDependentObjects, bare, dep)
				}
				return nil, fmt.Errorf("%w: cannot alter table %q because property graph %q depends on it", ErrDependentObjects, bare, dep)
			}
		}
		if def.Action == sqlast.AlterDropNotNull || def.Action == sqlast.AlterDropConstraint {
			break
		}
		if tbl.incoming > 0 || len(tbl.fks) > 0 {
			return nil, fmt.Errorf("%w: ALTER would invalidate memory foreign keys", ErrDependentObjects)
		}
		if err := c.temps.checkViewDependents(bare, false); err != nil {
			return nil, err
		}
	}
	limits := tempMutationLimits()
	next := tbl.clone()

	switch def.Action {
	case sqlast.AlterAddColumn:
		var fields []store.SchemaField
		if next.meta.Schema != nil {
			fields = make([]store.SchemaField, len(next.meta.Schema.Fields))
			for i, f := range next.meta.Schema.Fields {
				fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
			}
		}
		for _, f := range fields {
			if f.Path == def.Field.Path {
				if def.IfNotExists {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: %q", ErrColumnExists, def.Field.Path)
			}
		}
		fields = append(fields, def.Field)
		schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
		if err != nil {
			return nil, fmt.Errorf("vibedb: ALTER TABLE ADD COLUMN: %w", err)
		}
		if !next.syntheticPK {
			if err := validatePrimarySchema(next.meta.PrimaryKey, schema); err != nil {
				return nil, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
			}
		}
		prevMeta := next.meta.Schema
		next.meta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(next.meta.Schema, prevMeta)
		next.schema = schema
		added, err := newAddedColumn(&alt.Column, c.exprEnv())
		if err != nil {
			return nil, err
		}
		if added.ownsSequence() {
			sequence := c.temps.allocateOwnedSequenceName(bare, added.key, nil)
			if err := added.newSequence(sequence, bare); err != nil {
				return nil, err
			}
		}
		added.declare(next.meta)
		if err := added.prepare(next.meta); err != nil {
			return nil, err
		}
		for key, document := range next.rows.all {
			row, err := added.rewrite(document, next.schema, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(key, row)
		}
		if alt != nil && alt.Column.ForeignKey != nil {
			if err := c.addMemoryForeignKey(ctx, next, bare, *alt.Column.ForeignKey); err != nil {
				return nil, err
			}
		}
		if added.sequence != nil {
			c.temps.sequences[added.sequence.Name()] = added.sequence
		}

	case sqlast.AlterDropColumn:
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("%w: cannot drop PRIMARY KEY column %q", ErrInvalidTableDefinition, def.Field.Path)
		}
		if next.meta.Schema == nil {
			if def.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
		}
		foundIdx := -1
		fields := make([]store.SchemaField, 0, len(next.meta.Schema.Fields))
		for i, f := range next.meta.Schema.Fields {
			if f.Path == def.Field.Path {
				foundIdx = i
				continue
			}
			fields = append(fields, store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required})
		}
		if foundIdx < 0 {
			if def.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
		}
		var schema *store.Schema
		var newMeta *schemaMeta
		if len(fields) > 0 {
			var err error
			schema, err = store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
			if err != nil {
				return nil, err
			}
			newMeta = schemaMetaFrom(schema)
			preserveSchemaFieldMetadata(newMeta, next.meta.Schema)
		}
		next.meta.Schema = newMeta
		next.meta.invalidateCompiledConstraints()
		next.schema = schema
		// Drop column field from existing rows.
		colName, ok := unescapeTopLevelPointerKey(def.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}
		for k, doc := range next.rows.all {
			updated, err := RewriteJSONDocumentDropColumn(doc, colName, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(k, updated)
		}
		if c.memory != nil {
			c.temps.alterOwnedSequenceColumn(bare, colName, "")
		}

	case sqlast.AlterSetNotNull:
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Required = true
			f.Types &^= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return nil, err
		}

	case sqlast.AlterDropNotNull:
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, def.Field.Path)
		}
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Required = false
			f.Types |= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}

	case sqlast.AlterSetType:
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			newTypes := def.Field.Types
			if !f.Required {
				newTypes |= store.SchemaNull
			}
			f.Types = newTypes
			return nil
		}); err != nil {
			return nil, err
		}
		if alt != nil && next.meta.Schema != nil {
			for i := range next.meta.Schema.Fields {
				if next.meta.Schema.Fields[i].Path == def.Field.Path {
					next.meta.Schema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
					next.meta.Schema.Fields[i].SQLType = alt.Column.SQLType
					break
				}
			}
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return nil, err
		}

	case sqlast.AlterSetDefault:
		if alt != nil && alt.Column.Path != nil && next.meta.Schema != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range next.meta.Schema.Fields {
				if next.meta.Schema.Fields[i].Path == ptr {
					if next.meta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if next.meta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					next.meta.Schema.Fields[i].DefaultSQL = alt.Column.DefaultSQL
					next.meta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterDropDefault:
		if alt != nil && alt.Column.Path != nil && next.meta.Schema != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range next.meta.Schema.Fields {
				if next.meta.Schema.Fields[i].Path == ptr {
					if next.meta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if next.meta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					next.meta.Schema.Fields[i].DefaultSQL = ""
					next.meta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterRenameColumn:
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", def.Field.Path)
		}
		oldCol, ok := unescapeTopLevelPointerKey(def.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
		}
		newPtr := string(appendUpdateColumnPointer(nil, def.NewName))
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Path = newPtr
			return nil
		}); err != nil {
			return nil, err
		}
		for k, doc := range next.rows.all {
			updated, err := rewriteJSONDocumentRenameColumn(doc, oldCol, def.NewName, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(k, updated)
		}
		if c.memory != nil {
			c.temps.alterOwnedSequenceColumn(bare, oldCol, def.NewName)
		}

	case sqlast.AlterRenameTable:
		newName, _ := stripPGTempPrefix(def.NewName)
		if err := validateCatalogTableName(newName); err != nil {
			return nil, err
		}
		if c.temps.tables[newName] != nil || c.memory != nil && (c.temps.sequences[newName] != nil || c.temps.views[newName] != nil || c.temps.propertyGraphs[newName] != nil) {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, newName)
		}
		next.name = newName
		delete(c.temps.tables, bare)
		for seqName, seq := range c.temps.sequences {
			if seq.table == bare {
				renamed := *seq
				renamed.table = newName
				c.temps.sequences[seqName] = &renamed
			}
		}
		c.temps.tables[newName] = next
		c.temps.epoch++
		if !c.inActiveTx() {
			c.temps.applyOnCommit()
		}
		return result{}, nil

	case sqlast.AlterAddConstraint:
		if alt != nil && len(alt.PrimaryKey) > 0 {
			return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "adding a primary key to a temporary or memory table is not supported")
		}
		if alt != nil && alt.Exclude != nil {
			return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
		}
		if alt != nil && len(alt.UniqueColumns) > 0 {
			if err := addTempUniqueConstraint(next, bare, alt.NewName, alt.UniqueColumns); err != nil {
				return nil, err
			}
		}
		if alt != nil && alt.ForeignKey != nil {
			if err := c.addMemoryForeignKey(ctx, next, bare, *alt.ForeignKey); err != nil {
				return nil, err
			}
		}
		if alt != nil && alt.Column.CheckSQL != "" {
			next.meta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
			if err := next.meta.validateRules(); err != nil {
				return nil, err
			}
			if err := c.revalidateTempTableRows(next, limits); err != nil {
				return nil, err
			}
		}

	case sqlast.AlterDropConstraint:
		if alt != nil {
			if !c.temps.dropMemoryForeignKey(next, alt.NewName) && !next.meta.dropCheckConstraint(alt.NewName) {
				if !def.IfExists && !alt.IfExists {
					return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.NewName, bare)
				}
			}
		}

	case sqlast.AlterRenameConstraint:
		if alt != nil {
			if next.meta.hasConstraintName(alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, alt.NewName, bare)
			}
			if !next.meta.renameCheckConstraint(alt.OldName, alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.OldName, bare)
			}
		}
	}

	c.temps.tables[bare] = next
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func isTempPKPath(meta *tableMeta, ptr string) bool {
	if meta == nil {
		return false
	}
	if meta.PrimaryKey == ptr {
		return true
	}
	for _, pk := range meta.PrimaryKeys {
		if pk == ptr {
			return true
		}
	}
	return false
}

func mutateTempColumnField(tbl *tempTable, ptr string, mutate func(*store.SchemaField) error) error {
	if tbl.meta == nil || tbl.meta.Schema == nil {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	fields := make([]store.SchemaField, len(tbl.meta.Schema.Fields))
	foundIdx := -1
	for i, f := range tbl.meta.Schema.Fields {
		fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
		if f.Path == ptr {
			foundIdx = i
		}
	}
	if foundIdx < 0 {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	if err := mutate(&fields[foundIdx]); err != nil {
		return err
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
	if err != nil {
		return err
	}
	newMeta := schemaMetaFrom(schema)
	preserveSchemaFieldMetadata(newMeta, tbl.meta.Schema)
	if fields[foundIdx].Path != ptr {
		for _, old := range tbl.meta.Schema.Fields {
			if old.Path == ptr {
				for i := range newMeta.Fields {
					if newMeta.Fields[i].Path == fields[foundIdx].Path {
						newMeta.Fields[i].DefaultSQL = old.DefaultSQL
						newMeta.Fields[i].Identity = old.Identity
						newMeta.Fields[i].IdentitySequence = old.IdentitySequence
						newMeta.Fields[i].GeneratedExpr = old.GeneratedExpr
						newMeta.Fields[i].ExactNumeric = old.ExactNumeric
						newMeta.Fields[i].SQLType = old.SQLType
						break
					}
				}
				break
			}
		}
	}
	tbl.meta.Schema = newMeta
	tbl.meta.invalidateCompiledConstraints()
	tbl.schema = schema
	return nil
}

func (c *conn) revalidateTempTableRows(tbl *tempTable, limits durable.Options) error {
	var tape []vibejson.IndexEntry
	for k, doc := range tbl.rows.all {
		doc, err := applyGeneratedColumns(doc, tbl.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(tbl.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return err
		}
		if err := validateCheckConstraints(tbl.meta, doc, c.sqlClock()); err != nil {
			return err
		}
		tbl.rows.put(k, doc)
	}
	return nil
}

// --- Temp DML ----------------------------------------------------------------

// addTempUniqueConstraint adds a unique index to next, a private table clone,
// after checking that its rows hold no duplicate.
func addTempUniqueConstraint(next *tempTable, bare, name string, cols []*sqlast.PathExpr) error {
	idx, err := uniqueConstraintIndex(bare, name, cols, next.meta)
	if err != nil {
		return err
	}
	if err := validateTempUniqueIndexOverDocs(next, []indexMeta{idx}, &next.rows); err != nil {
		return err
	}
	next.meta.Indexes = append(next.meta.Indexes, idx)
	return nil
}

func validateTempUniqueIndexOverDocs(tbl *tempTable, indexes []indexMeta, rows *memoryRows) error {
	compiled, err := compileUniqueIndexes(indexes)
	if err != nil {
		return err
	}
	if len(compiled) == 0 {
		return nil
	}
	var scratch []byte
	for _, idx := range compiled {
		seen := bytemap.NewTable[string](rows.count)
		for pk, doc := range rows.all {
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], doc, idx)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			if prevPK, dup := seen.Get(scratch); dup && prevPK != pk {
				return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.name, tbl.name)
			}
			seen.Put(scratch, pk)
		}
	}
	return nil
}

// --- Hybrid DML in Embedded sql/driver (permanent target + temp source) ------

func rawValueToGoScalar(v vibejson.RawValue) (any, error) {
	switch v.Kind() {
	case jsondoc.Null:
		return nil, nil
	case jsondoc.Bool:
		b, _ := v.Bool()
		return b, nil
	case jsondoc.Number:
		nb, _ := v.NumberBytes()
		return query.Number(nb), nil
	case jsondoc.String:
		var s string
		if err := vibejson.Unmarshal(v.Bytes(), &s); err != nil {
			return nil, err
		}
		return s, nil
	default:
		return nil, fmt.Errorf("vibedb: non-scalar primary key value %s", v.Kind())
	}
}

// NewTempSession creates an isolated, purely in-memory Session for
// session-scoped temporary tables with zero disk, lock-file, or Raft overhead.
func NewTempSession() *Session {
	cn := &conn{
		exec: query.Exec{Options: query.ExecOptions{
			Workers: driverQueryWorkers,
		}},
	}
	cn.sequences.Source = connSequences{cn}
	cn.exec.Options.Sequences = &cn.sequences
	cn.ensureTemps()
	return &Session{
		conn:  cn,
		state: SessionIdle,
	}
}

func (s *Session) beginTempOnly(options TxOptions) error {
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	if s.conn.memory != nil {
		s.conn.temps.beginMemoryTx(options.ReadOnly)
	} else {
		s.conn.ensureTemps().beginTx(options.ReadOnly)
	}
	s.conn.beginTransactionClock()
	s.state = SessionInTransaction
	return nil
}

func (s *Session) commitTempOnly() error {
	if s.state == SessionFailedTransaction {
		if s.conn.temps != nil {
			s.conn.temps.rollbackTx()
		}
		s.state = SessionIdle
		return ErrTransactionFailed
	}
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	if s.conn.temps != nil {
		s.conn.temps.commitTx()
	}
	s.state = SessionIdle
	return nil
}

func (s *Session) rollbackTempOnly() error {
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return ErrNoTransaction
	}
	if s.conn.temps != nil {
		s.conn.temps.rollbackTx()
	}
	s.state = SessionIdle
	return nil
}

func (s *Session) savepointTempOnly(name string) error {
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	return s.fail(s.conn.ensureTemps().savepoint(name))
}

func (s *Session) releaseSavepointTempOnly(name string) error {
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	return s.fail(s.conn.ensureTemps().releaseSavepoint(name))
}

func (s *Session) rollbackToTempOnly(name string) error {
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return ErrNoTransaction
	}
	if err := s.conn.ensureTemps().rollbackToSavepoint(name); err != nil {
		if s.state == SessionInTransaction {
			s.state = SessionFailedTransaction
		}
		return err
	}
	s.state = SessionInTransaction
	return nil
}

// HasTempTable reports whether name (bare or pg_temp-qualified) resolves to a
// live temporary table in this session.
func (s *Session) HasTempTable(name string) bool {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return false
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	return tbl != nil
}

// ResolveColumnType answers the declared type of a column of one of this
// session's temporary tables.
func (s *Session) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return sqlast.SQLTypeUnknown
	}
	if t, _, _ := s.conn.temps.lookup(table); t != nil {
		return t.meta.ResolveColumnType(table, segments)
	}
	return sqlast.SQLTypeUnknown
}

// HasAnyTempTables reports whether this session currently holds at least one
// live temporary table.
func (s *Session) HasAnyTempTables() bool {
	return s != nil && s.conn != nil && s.conn.temps != nil && len(s.conn.temps.tables) > 0
}

// TempEpoch returns the session's monotonic temporary-table catalog epoch.
func (s *Session) TempEpoch() uint64 {
	if s == nil || s.conn == nil {
		return 0
	}
	return s.conn.tempEpoch()
}

// TempTableSnapshot returns the named session temporary table's immutable heap
// snapshot, reusing the cached snapshot when the table has not changed.
func (s *Session) TempTableSnapshot(ctx context.Context, name string) (store.Snapshot, bool, error) {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return store.Snapshot{}, false, nil
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return store.Snapshot{}, false, nil
	}
	snap, err := tbl.heapSnapshot(ctx, s.conn.exec.Options.Cancel, false)
	if err != nil {
		return store.Snapshot{}, true, err
	}
	return snap, true, nil
}

// TempTableReaderInto resets dst to read the named session temporary table's
// immutable heap snapshot through the tableaccess contract without allocating
// a reader when dst is reused.
func (s *Session) TempTableReaderInto(ctx context.Context, name string, dst *tableaccess.HeapReader) (bool, error) {
	if dst == nil {
		return false, tableaccess.ErrUnsupported
	}
	snap, ok, err := s.TempTableSnapshot(ctx, name)
	if !ok || err != nil {
		return ok, err
	}
	dst.Reset(snap)
	return true, nil
}

// TempTableBatchScratch retains column buffers and compiled pointers across
// TempTableBatchInto calls so warm hybrid reads allocate nothing.
type TempTableBatchScratch struct {
	Cols     [][]query.Cell
	Arena    []byte
	Decoded  []byte
	names    []string
	pointers []vibejson.CompiledPointer
	fieldIdx []int
}

func (sc *TempTableBatchScratch) ensureCols(cols []string) error {
	if len(sc.names) == len(cols) && slices.Equal(sc.names, cols) {
		return nil
	}
	sc.names = append(sc.names[:0], cols...)
	if cap(sc.Cols) < len(cols) {
		sc.Cols = make([][]query.Cell, len(cols))
	} else {
		sc.Cols = sc.Cols[:len(cols)]
	}
	if cap(sc.pointers) < len(cols) {
		sc.pointers = make([]vibejson.CompiledPointer, len(cols))
	} else {
		sc.pointers = sc.pointers[:len(cols)]
	}
	if cap(sc.fieldIdx) < len(cols) {
		sc.fieldIdx = make([]int, len(cols))
	} else {
		sc.fieldIdx = sc.fieldIdx[:len(cols)]
	}
	var ptrBuf []byte
	for i, name := range cols {
		ptrBuf = append(ptrBuf[:0], '/')
		for j := 0; j < len(name); j++ {
			switch name[j] {
			case '~':
				ptrBuf = append(ptrBuf, '~', '0')
			case '/':
				ptrBuf = append(ptrBuf, '~', '1')
			default:
				ptrBuf = append(ptrBuf, name[j])
			}
		}
		ptr, err := vibejson.CompilePointer(string(ptrBuf))
		if err != nil {
			sc.names = nil
			return err
		}
		sc.pointers[i] = ptr
	}
	return nil
}

// TempTableBatchInto extracts only the named top-level columns of a session
// temporary table into a query.TableBatch backed by scratch, avoiding building
// a store.Table or store.Snapshot. Columnar integer/dictionary temp tables are
// read directly without JSON encoding or parsing.
func (s *Session) TempTableBatchInto(
	ctx context.Context,
	name string,
	cols []string,
	scratch *TempTableBatchScratch,
) (query.TableBatch, bool, error) {
	if err := ctx.Err(); err != nil {
		return query.TableBatch{}, false, err
	}
	if s == nil || s.conn == nil || s.conn.temps == nil || scratch == nil {
		return query.TableBatch{}, false, nil
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return query.TableBatch{}, false, nil
	}
	if err := scratch.ensureCols(cols); err != nil {
		return query.TableBatch{}, true, err
	}
	rows := tbl.rows.count
	for c := range cols {
		if cap(scratch.Cols[c]) < rows {
			scratch.Cols[c] = make([]query.Cell, rows)
		} else {
			scratch.Cols[c] = scratch.Cols[c][:rows]
		}
	}
	if rows == 0 || len(cols) == 0 {
		return query.TableBatch{Table: name, Rows: rows, Columns: scratch.Cols}, true, nil
	}
	// Fast path: columnar temp table (integer or text PK) reads cells straight
	// from typed pages, dictionaries, and text key slabs with zero whole-row
	// JSON serialization.
	if d := tbl.rows.columns; d != nil {
		allFound := true
		for c, colName := range cols {
			fi := -1
			for i := range d.fields {
				if d.fields[i].name == colName {
					fi = i
					break
				}
			}
			if fi < 0 {
				allFound = false
				break
			}
			scratch.fieldIdx[c] = fi
		}
		if allFound {
			scratch.Arena = scratch.Arena[:0]
			scratch.Decoded = scratch.Decoded[:0]
			for c := range cols {
				fi := scratch.fieldIdx[c]
				f := &d.fields[fi]
				dst := scratch.Cols[c]
				if fi == d.primary && d.keys != nil {
					for r := range rows {
						start := len(scratch.Arena)
						scratch.Arena = d.keys.appendJSON(scratch.Arena, r)
						cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
						if parseErr != nil {
							return query.TableBatch{}, true, parseErr
						}
						dst[r] = cell
					}
				} else if f.text != nil {
					vals := f.text.values
					for r := range rows {
						dst[r] = vals[f.code(r)]
					}
				} else {
					for r := range rows {
						dst[r] = query.Int64Cell(d.integer(fi, r, tbl.rows.first))
					}
				}
			}
			return query.TableBatch{Table: name, Rows: rows, Columns: scratch.Cols}, true, nil
		}
	}
	scratch.Arena = scratch.Arena[:0]
	scratch.Decoded = scratch.Decoded[:0]
	var rowErr error
	r := 0
	tbl.rows.all(func(_ string, doc []byte) bool {
		if r&63 == 0 {
			if err := ctx.Err(); err != nil {
				rowErr = err
				return false
			}
		}
		if handled, err := extractTempRowFields(doc, cols, scratch, r); err != nil {
			rowErr = err
			return false
		} else if handled {
			r++
			return true
		}
		for c := range cols {
			raw, ok, err := scratch.pointers[c].GetRawTrusted(doc)
			if err != nil {
				rowErr = err
				return false
			}
			if !ok {
				scratch.Cols[c][r] = query.Cell{}
				continue
			}
			b := raw.Bytes()
			start := len(scratch.Arena)
			scratch.Arena = append(scratch.Arena, b...)
			cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
			if parseErr != nil {
				rowErr = parseErr
				return false
			}
			scratch.Cols[c][r] = cell
		}
		r++
		return true
	})
	if rowErr != nil {
		return query.TableBatch{}, true, rowErr
	}
	return query.TableBatch{Table: name, Rows: r, Columns: scratch.Cols}, true, nil
}

// extractTempRowFields scans a trusted JSON object once and extracts all
// requested top-level columns into scratch.Cols[c][row]. It returns handled=false
// for non-objects or escaped keys so the caller falls back to CompiledPointer.
func extractTempRowFields(doc []byte, cols []string, scratch *TempTableBatchScratch, row int) (bool, error) {
	i := skipJSONWS(doc, 0)
	if i >= len(doc) || doc[i] != '{' {
		return false, nil
	}
	i++
	// Clear target slots up front so missing columns stay invalid Cell{}.
	for c := range cols {
		scratch.Cols[c][row] = query.Cell{}
	}
	remaining := len(cols)
	first := true
	for {
		i = skipJSONWS(doc, i)
		if i >= len(doc) {
			return false, nil
		}
		if doc[i] == '}' {
			return true, nil
		}
		if !first {
			if doc[i] != ',' {
				return false, nil
			}
			i = skipJSONWS(doc, i+1)
		}
		first = false
		if i >= len(doc) || doc[i] != '"' {
			return false, nil
		}
		kStart := i + 1
		kEnd := kStart
		for kEnd < len(doc) && doc[kEnd] != '"' {
			if doc[kEnd] == '\\' {
				return false, nil
			}
			kEnd++
		}
		if kEnd >= len(doc) {
			return false, nil
		}
		key := doc[kStart:kEnd]
		i = skipJSONWS(doc, kEnd+1)
		if i >= len(doc) || doc[i] != ':' {
			return false, nil
		}
		vStart := skipJSONWS(doc, i+1)
		vEnd, ok := skipTrustedJSONVal(doc, vStart)
		if !ok {
			return false, nil
		}
		i = vEnd
		// Match against requested columns (handles duplicate names cleanly).
		var matchedCell query.Cell
		matched := false
		for c, col := range cols {
			if len(key) == len(col) && bytes.Equal(key, byteview.Bytes(col)) {
				if !matched {
					start := len(scratch.Arena)
					scratch.Arena = append(scratch.Arena, doc[vStart:vEnd]...)
					cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
					if parseErr != nil {
						return true, parseErr
					}
					matchedCell = cell
					matched = true
				}
				scratch.Cols[c][row] = matchedCell
				remaining--
			}
		}
		if remaining == 0 {
			return true, nil
		}
	}
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func skipTrustedJSONVal(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		i++
		for i < len(b) {
			if b[i] == '\\' {
				i += 2
				continue
			}
			if b[i] == '"' {
				return i + 1, true
			}
			i++
		}
		return 0, false
	case '{', '[':
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i++
				for i < len(b) {
					if b[i] == '\\' {
						i += 2
						continue
					}
					if b[i] == '"' {
						i++
						break
					}
					i++
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		return i, depth == 0
	default:
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				return i, true
			}
			i++
		}
		return i, true
	}
}

// TempTableDocs returns a snapshot copy of all live raw JSON documents in the
// named session temporary table (in deterministic insertion order).
func (s *Session) TempTableDocs(name string) ([][]byte, bool) {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return nil, false
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return nil, false
	}
	out := make([][]byte, 0, tbl.rows.count)
	for _, doc := range tbl.rows.all {
		out = append(out, slices.Clone(doc))
	}
	return out, true
}

// HasTempIndex reports whether an index belongs to a session temporary table.
func (s *Session) HasTempIndex(indexName, tableName string) bool {
	if s == nil || s.conn == nil {
		return false
	}
	return s.conn.isTempIndex(indexName, tableName)
}

// DiscardTemp destroys all session temporary tables and owned sequences
// (backing DISCARD ALL).
func (s *Session) DiscardTemp() {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return
	}
	s.conn.temps.discardAll()
}

// SessionLocal reports whether this prepared statement operates on or depends
// on session-scoped temporary tables. Protocol adapters use this to avoid
// routing temp operations onto independent pooled connections or recording
// temp DDL in the global catalog metadata registry.
func (p *Prepared) SessionLocal() bool {
	return p != nil && p.statement != nil && (p.statement.tempOp || p.statement.hasTempDep)
}

// A small OPEN can execute directly against the connection's transient
// segment. Avoid building a database snapshot or opening merge runs for
// a single input page. The portal copies its rows before the next query.
func (s *stmt) openSmallPage(ctx context.Context, args []any, m *memoryRows, open pagedReader) (*rows, error) {
	c := s.conn
	docs := &c.pointDocs
	docs.Reset()
	docs.Reserve(m.count, m.count*64, m.count*12)
	size := 0
	appendDoc := func(doc []byte) error {
		size += len(doc)
		if size > 64<<10 {
			return errEndCursorPages
		}
		_, err := docs.Append(doc)
		return err
	}
	var err error
	if m.columns != nil {
		for i := 0; i < m.count; i++ {
			c.pointRaw = m.columns.appendDocument(c.pointRaw[:0], i, m.first)
			err = appendDoc(c.pointRaw)
			if err != nil {
				break
			}
		}
		if cap(c.pointRaw) > 64<<10 {
			c.pointRaw = nil
		}
	} else {
		for _, doc := range m.all {
			if err = appendDoc(doc); err != nil {
				break
			}
		}
	}
	if err == errEndCursorPages {
		docs.Reset()
		return nil, open.openPaged(ctx, s, args, m, nil)
	}
	if err != nil {
		return nil, err
	}
	cur, err := s.query.RunInto(&c.exec, query.FromSegment(docs), args)
	if err != nil {
		return nil, err
	}
	if err = contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	c.open = true
	return c.resetRows(s, cur, nil), nil
}
