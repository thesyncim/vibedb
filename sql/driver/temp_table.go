package driver

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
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
		materialization: t.materialization, incoming: t.incoming, name: t.name,
		meta: t.meta.clone(), schema: t.schema, primary: t.primary,
		primaries: slices.Clone(t.primaries), syntheticPK: t.syntheticPK,
		nextRowID: t.nextRowID, onCommit: t.onCommit, rows: t.rows.clone(),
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
	const prefix = "__row_"
	var buf [len(prefix) + 20]byte
	copy(buf[:], prefix)
	v := uint64(t.nextRowID)
	for i := len(buf) - 1; i >= len(prefix); i-- {
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[:])
}

func (t *tempTable) documentKey(document []byte, maxKeyBytes int) (string, error) {
	if t.syntheticPK {
		return t.nextSyntheticKey(), nil
	}
	return t.asTableWrapper().documentKey(document, maxKeyBytes)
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
	const prefix = `{"` + tempRowIDField + `":`
	extra := 1
	if len(inner) > 0 {
		extra = 2 + len(inner)
	}
	buf := make([]byte, 0, len(prefix)+len(key)+2+extra)
	buf = append(buf, prefix...)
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

type tempCatalogSnapshot struct {
	valid          bool
	extensions     *ext.Manager
	views          []namedMetaEntry[*viewMeta]
	propertyGraphs []namedMetaEntry[*propertyGraph]
	tables         []namedMetaEntry[*tempTable]
	sequences      []namedMetaEntry[*localSequence]
}

type tempSavepointFrame struct {
	portalMark uint64
	name       string
	snap       tempCatalogSnapshot
}

type tempTxUndo struct {
	tbl *tempTable
	key string
	old []byte
}

// tempCatalog owns all session-scoped temporary tables and their owned
// sequences for one connection/session. It is strictly single-consumer.
type tempCatalog struct {
	portals          *PortalRegistry
	recycled         *memoryColumns
	spareProjection  *columnProjection
	updateScratch    *columnUpdateScratch
	extensions       *ext.Manager
	readSet          []query.NamedSnapshot // the last read's tables, never modified in place
	views            *nameTable[*viewMeta]
	propertyGraphs   *nameTable[*propertyGraph]
	tables           *nameTable[*tempTable]
	mutCTEReadTables *nameTable[*tempTable]
	mutCTEModified   map[string]*bytemap.Set
	sequences        *nameTable[*localSequence]
	epoch            uint64
	inTx             bool
	txReadOnly       bool
	local            localSettings
	txBase           tempCatalogSnapshot
	txUndo           []tempTxUndo
	savepoints       []tempSavepointFrame
	// The ordinary CALL opens one mark. Nesting grows the slice as usual.
	firstMark [1]tempSavepointFrame
}

func newTempCatalog() *tempCatalog {
	return &tempCatalog{
		tables:    newNameTable[*tempTable](0),
		sequences: newNameTable[*localSequence](0),
		epoch:     1,
	}
}

func (tc *tempCatalog) snapshot() tempCatalogSnapshot {
	var tables []namedMetaEntry[*tempTable]
	if tc.tables.len() > 0 {
		tables = make([]namedMetaEntry[*tempTable], 0, tc.tables.len())
		for k, v := range tc.tables.all {
			tables = append(tables, namedMetaEntry[*tempTable]{name: k, val: v.clone()})
		}
	}
	return tempCatalogSnapshot{
		valid: true, extensions: tc.extensions, views: tc.views.snapshot(),
		propertyGraphs: tc.propertyGraphs.snapshot(), tables: tables, sequences: tc.sequences.snapshot(),
	}
}

func (tc *tempCatalog) restore(snap tempCatalogSnapshot) {
	tc.readSet = nil
	tc.extensions = snap.extensions
	tc.views = tc.views.restore(snap.views, false)
	tc.propertyGraphs = tc.propertyGraphs.restore(snap.propertyGraphs, false)
	if tc.tables == nil {
		tc.tables = newNameTable[*tempTable](len(snap.tables))
	} else {
		tc.tables.reset()
	}
	for i := range snap.tables {
		tc.tables.set(snap.tables[i].name, snap.tables[i].val.clone())
	}
	tc.sequences = tc.sequences.restore(snap.sequences, true)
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

func (tc *tempCatalog) canUseRowUndo(tbl *tempTable) bool {
	return tc != nil && tc.inTx && !tc.txBase.valid && len(tc.savepoints) == 0 &&
		tbl != nil && tbl.rows.count > 0 && tbl.rows.columns == nil &&
		len(tbl.fks) == 0 && tbl.incoming == 0 && !hasUniqueIndex(tbl.meta.Indexes) && !tbl.syntheticPK
}

func (tc *tempCatalog) clearTxUndo() {
	if cap(tc.txUndo) > 256 {
		tc.txUndo = nil
		return
	}
	clear(tc.txUndo)
	tc.txUndo = tc.txUndo[:0]
}

func applyTxUndoRow(u tempTxUndo) {
	if u.old == nil {
		u.tbl.rows.remove(u.key)
	} else {
		u.tbl.rows.put(u.key, u.old)
	}
	u.tbl.rows.heap = nil
}

func (tc *tempCatalog) replayTxUndo() {
	for i := len(tc.txUndo) - 1; i >= 0; i-- {
		applyTxUndoRow(tc.txUndo[i])
	}
	tc.readSet = nil
	tc.clearTxUndo()
}

func (tc *tempCatalog) materializeTxBase() {
	saved := make([]tempTxUndo, len(tc.txUndo))
	for i := len(tc.txUndo) - 1; i >= 0; i-- {
		u := tc.txUndo[i]
		saved[i] = tempTxUndo{tbl: u.tbl, key: u.key, old: u.tbl.rows.get(u.key)}
		applyTxUndoRow(u)
	}
	tc.txBase = tc.snapshot()
	for _, s := range saved {
		applyTxUndoRow(s)
	}
	tc.clearTxUndo()
}

func (tc *tempCatalog) beforeWrite() {
	if tc.inTx && !tc.txBase.valid {
		if len(tc.txUndo) > 0 {
			tc.materializeTxBase()
		} else {
			tc.txBase = tc.snapshot()
		}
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
	if !tc.txBase.valid && len(tc.txUndo) > 0 {
		tc.materializeTxBase()
	}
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

func (tc *tempCatalog) findSavepoint(name string) (int, error) {
	if tc == nil || !tc.inTx {
		return -1, ErrNoTransaction
	}
	for i := len(tc.savepoints) - 1; i >= 0; i-- {
		if tc.savepoints[i].name == name {
			return i, nil
		}
	}
	return -1, fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
}

func (tc *tempCatalog) releaseSavepoint(name string) error {
	i, err := tc.findSavepoint(name)
	if err != nil {
		return err
	}
	clear(tc.savepoints[i:])
	tc.savepoints = tc.savepoints[:i]
	return nil
}

func (tc *tempCatalog) rollbackToSavepoint(name string) error {
	i, err := tc.findSavepoint(name)
	if err != nil {
		return err
	}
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

func (tc *tempCatalog) commitTx() {
	if tc == nil {
		return
	}
	// A memory transaction without a rollback image performed
	// no writes. Its bounded read cache remains valid unless an ON
	// COMMIT action changes a table below.
	if tc.txBase.valid || len(tc.txUndo) > 0 {
		tc.readSet = nil
	}
	if tc.portals != nil {
		tc.portals.CommitTx()
	}
	tc.endTx()
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) rollbackTx() {
	if tc == nil {
		return
	}
	if tc.portals != nil {
		tc.portals.RollbackTo(0)
	}
	if tc.inTx {
		if tc.txBase.valid {
			tc.restore(tc.txBase)
		} else if len(tc.txUndo) > 0 {
			tc.replayTxUndo()
		}
	}
	tc.endTx()
}

func (tc *tempCatalog) endTx() {
	tc.portals = nil
	tc.inTx = false
	tc.txReadOnly = false
	tc.txBase = tempCatalogSnapshot{}
	tc.clearTxUndo()
	clear(tc.savepoints)
	if cap(tc.savepoints) > 4 {
		tc.savepoints = nil
	} else {
		tc.savepoints = tc.savepoints[:0]
	}
}

func (tc *tempCatalog) applyOnCommit() {
	if tc == nil || tc.tables.len() == 0 {
		return
	}
	tc.readSet = nil
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) applyOnCommitActions() {
	var stackDrop [4]string
	toDrop := stackDrop[:0]
	for name, tbl := range tc.tables.all {
		switch tbl.onCommit {
		case sqlast.OnCommitDrop:
			tc.readSet = nil
			toDrop = append(toDrop, name)
		case sqlast.OnCommitDeleteRows:
			tc.readSet = nil
			tbl.truncateRows()
		}
	}
	if len(toDrop) > 1 {
		slices.Sort(toDrop)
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
	parent := tc.tables.get(name)
	for childName, child := range tc.tables.all {
		if childName == name || child == nil || child.meta == nil {
			continue
		}
		if !slices.ContainsFunc(child.meta.ForeignKeys, func(fk foreignKeyMeta) bool {
			return fk.RefTable == name
		}) {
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
		child.meta.ForeignKeys = keptMeta
		if parallel {
			child.fks = keptFKs
		}
		if parent != nil {
			parent.incoming -= removed
		}
	}
	tc.epoch++
}

func (tc *tempCatalog) dropTableMetadata(name string) {
	if t := tc.tables.get(name); t != nil && t.meta != nil {
		if tc.recycled != nil && tc.recycled.schema == t.meta.Schema {
			tc.recycled = nil
		}
		for _, fk := range t.meta.ForeignKeys {
			if parent := tc.tables.get(fk.RefTable); parent != nil {
				parent.incoming--
			}
		}
	}
	tc.tables.remove(name)
	for seqName, seq := range tc.sequences.all {
		if seq.table == name {
			tc.sequences.remove(seqName)
		}
	}
	tc.epoch++
}

func (tc *tempCatalog) discardAll() {
	if tc == nil {
		return
	}
	tc.tables.reset()
	tc.mutCTEReadTables = nil
	tc.mutCTEModified = nil
	tc.readSet = nil
	tc.recycled = nil
	tc.spareProjection = nil
	tc.views.reset()
	tc.propertyGraphs.reset()
	tc.sequences.reset()
	tc.txBase = tempCatalogSnapshot{}
	tc.txUndo = nil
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
		return (pending != nil && pending.HasString(name)) || tc.sequences.get(name) != nil || tc.tables.get(name) != nil || tc.views.get(name) != nil
	})
}

func stripPGTempPrefix(name string) (bare string, explicitTemp bool) {
	if strings.HasPrefix(name, "pg_temp.") {
		return strings.TrimPrefix(name, "pg_temp."), true
	}
	return name, false
}

func (tc *tempCatalog) nameExists(name string, includeMemoryObjects bool) bool {
	return tc.tables.get(name) != nil || includeMemoryObjects && (tc.sequences.get(name) != nil || tc.views.get(name) != nil || tc.propertyGraphs.get(name) != nil)
}

func (tc *tempCatalog) lookup(name string) (tbl *tempTable, bare string, explicitTemp bool) {
	bare, explicitTemp = stripPGTempPrefix(name)
	if tc == nil {
		return nil, bare, explicitTemp
	}
	return tc.tables.get(bare), bare, explicitTemp
}

func (tc *tempCatalog) readLookup(name string) (tbl *tempTable, bare string, explicitTemp bool) {
	bare, explicitTemp = stripPGTempPrefix(name)
	if tc == nil {
		return nil, bare, explicitTemp
	}
	if tc.mutCTEReadTables != nil {
		return tc.mutCTEReadTables.get(bare), bare, explicitTemp
	}
	return tc.tables.get(bare), bare, explicitTemp
}

func (tc *tempCatalog) markMutCTEModified(tableName, key string) {
	if tc == nil || tc.mutCTEReadTables == nil {
		return
	}
	if tc.mutCTEModified == nil {
		tc.mutCTEModified = make(map[string]*bytemap.Set)
	}
	set := tc.mutCTEModified[tableName]
	if set == nil {
		set = bytemap.NewSet(8)
		tc.mutCTEModified[tableName] = set
	}
	set.AddString(key)
}

func (tc *tempCatalog) isMutCTEModified(tableName, key string) bool {
	if tc == nil || tc.mutCTEReadTables == nil || len(tc.mutCTEModified) == 0 {
		return false
	}
	set := tc.mutCTEModified[tableName]
	return set != nil && set.HasString(key)
}

func (tc *tempCatalog) tableInfos() []TableInfo {
	if tc == nil || tc.tables.len() == 0 {
		return nil
	}
	out := make([]TableInfo, 0, tc.tables.len())
	for name, tbl := range tc.tables.all {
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
	return c != nil && c.temps != nil && c.temps.tables.get(bare) != nil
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
	for _, tbl := range c.temps.tables.all {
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

func (c *conn) finishTempDDL(bumpEpoch bool) {
	if bumpEpoch && c.temps != nil {
		c.temps.epoch++
	}
	if !c.inActiveTx() && c.temps != nil {
		c.temps.applyOnCommit()
	}
}

func truncateTableNames(trunc *sqlast.TruncateStmt, single *[1]string) []string {
	if len(trunc.Tables) != 0 {
		return trunc.Tables
	}
	if trunc.Table != "" {
		single[0] = trunc.Table
		return single[:]
	}
	return nil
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
