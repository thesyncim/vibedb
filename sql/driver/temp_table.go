package driver

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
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
	var stackDrop [4]string
	toDrop := stackDrop[:0]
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
	parent := tc.tables[name]
	for childName, child := range tc.tables {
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

func (tc *tempCatalog) nameExists(name string, includeMemoryObjects bool) bool {
	return tc.tables[name] != nil || includeMemoryObjects && (tc.sequences[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil)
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
