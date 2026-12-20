package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

const tempRowIDField = "__vibedb_temp_rowid"

// tempSeqState holds a temporary table sequence or a memory catalog sequence.
type tempSeqState struct {
	owner     string
	memory    *memorySequenceSession
	meta      sequenceMeta
	curValue  int64
	curCalled bool
}

func (s *tempSeqState) clone() *tempSeqState {
	// Memory snapshots share ordinary nextval/setval advances. DDL replaces
	// the state so a rollback can still restore the prior counter and bounds.
	if s == nil || s.memory != nil {
		return s
	}
	cp := *s
	return &cp
}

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

func (t *tempTable) populateTable(col *store.Table, injectRowID bool) error {
	for key, doc := range t.rows.all {
		payload := doc
		if injectRowID {
			payload = injectTempRowID(doc, key)
		}
		if _, err := col.Put(key, payload); err != nil {
			return err
		}
	}
	return nil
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

type tempCatalogSnapshot struct {
	extensions     *ext.Manager
	views          map[string]*viewMeta
	propertyGraphs map[string]*propertyGraph
	tables         map[string]*tempTable
	sequences      map[string]*tempSeqState
	seqGen         uint64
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
	insertDocs      [][]byte
	recycled        *memoryColumns
	spareProjection *columnProjection
	updateScratch   *columnUpdateScratch
	extensions      *ext.Manager
	readSnapshot    store.DatabaseSnapshot
	views           map[string]*viewMeta
	propertyGraphs  map[string]*propertyGraph
	tables          map[string]*tempTable
	sequences       map[string]*tempSeqState
	seqGen          uint64
	epoch           uint64
	inTx            bool
	txReadOnly      bool
	local           localSettings
	txBase          tempCatalogSnapshot
	savepoints      []tempSavepointFrame
	// The ordinary CALL opens one mark. Nesting grows the slice as usual.
	firstMark [1]tempSavepointFrame

	seqMu   sync.Mutex
	currval map[string]int64
	hasLast bool
	lastval int64
}

func newTempCatalog() *tempCatalog {
	return &tempCatalog{
		tables:    make(map[string]*tempTable),
		sequences: make(map[string]*tempSeqState),
		epoch:     1,
	}
}

func (tc *tempCatalog) snapshot() tempCatalogSnapshot {
	tables := make(map[string]*tempTable, len(tc.tables))
	for k, v := range tc.tables {
		tables[k] = v.clone()
	}
	seqs := make(map[string]*tempSeqState, len(tc.sequences))
	for k, v := range tc.sequences {
		seqs[k] = v.clone()
	}
	return tempCatalogSnapshot{
		extensions:     tc.extensions,
		views:          maps.Clone(tc.views),
		propertyGraphs: maps.Clone(tc.propertyGraphs),
		tables:         tables,
		sequences:      seqs,
		seqGen:         tc.seqGen,
	}
}

func (tc *tempCatalog) restore(snap tempCatalogSnapshot) {
	tc.readSnapshot = store.DatabaseSnapshot{}
	tc.extensions = snap.extensions
	tc.views = maps.Clone(snap.views)
	tc.propertyGraphs = maps.Clone(snap.propertyGraphs)
	tc.tables = make(map[string]*tempTable, len(snap.tables))
	for k, v := range snap.tables {
		tc.tables[k] = v.clone()
	}
	tc.sequences = make(map[string]*tempSeqState, len(snap.sequences))
	for k, v := range snap.sequences {
		tc.sequences[k] = v.clone()
	}
	tc.seqGen = snap.seqGen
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

// Memory transactions own the connection until commit or rollback. With no
// sequences, reads and DELETE misses cannot mutate the catalog. Leave the
// rollback image absent until the first write. Even an empty
// snapshot owns a non-nil tables map, so no additional flag is needed.
func (tc *tempCatalog) beginMemoryTx(readOnly bool) {
	tc.inTx = true
	tc.txReadOnly = readOnly
	tc.local = localSettings{}
	tc.savepoints = tc.savepoints[:0]
	if len(tc.sequences) != 0 {
		tc.beforeWrite()
	}
}

func (tc *tempCatalog) beforeWrite() {
	if tc.inTx && tc.txBase.tables == nil {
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
	if tc.txBase.tables != nil {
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
			if snap := tc.savepoints[i].snap; snap.tables != nil {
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
	if tc.txBase.tables != nil {
		tc.readSnapshot = store.DatabaseSnapshot{}
	}
	tc.endTx()
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) rollbackTx() {
	if tc == nil {
		return
	}
	if tc.inTx && tc.txBase.tables != nil {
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
	tc.readSnapshot = store.DatabaseSnapshot{}
	tc.applyOnCommitActions()
}

func (tc *tempCatalog) applyOnCommitActions() {
	var toDrop []string
	for name, tbl := range tc.tables {
		switch tbl.onCommit {
		case sqlast.OnCommitDrop:
			tc.readSnapshot = store.DatabaseSnapshot{}
			toDrop = append(toDrop, name)
		case sqlast.OnCommitDeleteRows:
			tc.readSnapshot = store.DatabaseSnapshot{}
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
		if seq != nil && seq.meta.OwnerTable == name {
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
	tc.readSnapshot = store.DatabaseSnapshot{}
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
	tc.seqMu.Lock()
	clear(tc.currval)
	tc.hasLast = false
	tc.lastval = 0
	tc.seqMu.Unlock()
	tc.epoch++
}

func (tc *tempCatalog) allocateOwnedSequenceName(tableName, colName string, pending map[string]*tempSeqState) string {
	base := tableName + "_" + colName + "_seq"
	if tc.sequences[base] == nil && tc.tables[base] == nil && tc.views[base] == nil {
		if _, p := pending[base]; !p {
			return base
		}
	}
	for i := 1; ; i++ {
		cand := fmt.Sprintf("%s%d", base, i)
		if tc.sequences[cand] == nil && tc.tables[cand] == nil && tc.views[cand] == nil {
			if _, p := pending[cand]; !p {
				return cand
			}
		}
	}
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

// tempSeqProvider resolves session-private temp table sequences before falling
// back to the connection's permanent database sequences.
type tempSeqProvider struct {
	memorySession *byte
	lastMemory    *memorySequenceSession
	conn          *conn
}

var _ query.SequenceProvider = (*tempSeqProvider)(nil)

func (p *tempSeqProvider) NextVal(name string) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
			if p.conn.isReadOnlyTx() {
				return 0, ErrReadOnlyTransaction
			}
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok && seq != nil {
			var next int64
			if !seq.curCalled {
				next = seq.curValue
			} else {
				var err error
				next, _, err = stepSequenceValue(name, seq.curValue, seq.meta.Increment, seq.meta.MinValue, seq.meta.MaxValue, seq.meta.Cycle)
				if err != nil {
					return 0, err
				}
			}
			seq.curValue = next
			seq.curCalled = true
			if seq.memory != nil {
				p.recordMemoryValue(seq.memory, next)
				p.lastMemory = seq.memory
				return next, nil
			}
			tc.seqMu.Lock()
			if tc.currval == nil {
				tc.currval = make(map[string]int64, 4)
			}
			tc.currval[name] = next
			tc.hasLast = true
			tc.lastval = next
			tc.seqMu.Unlock()
			return next, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		val, err := p.conn.seqSession.NextVal(name)
		if err == nil && p.conn.temps != nil {
			p.conn.temps.seqMu.Lock()
			p.conn.temps.hasLast = true
			p.conn.temps.lastval = val
			p.conn.temps.seqMu.Unlock()
		}
		return val, err
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) CurrVal(name string) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok {
			if seq.memory != nil {
				return seq.memory.currval(p.memorySession)
			}
			tc.seqMu.Lock()
			val, defined := tc.currval[name]
			tc.seqMu.Unlock()
			if !defined {
				return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", ErrSequenceStateNotInitialized, name)
			}
			return val, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		return p.conn.seqSession.CurrVal(name)
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) SetVal(name string, value int64, isCalled bool) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
			if p.conn.isReadOnlyTx() {
				return 0, ErrReadOnlyTransaction
			}
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok && seq != nil {
			if value < seq.meta.MinValue || value > seq.meta.MaxValue {
				return 0, fmt.Errorf("%w: setval: value %d is out of bounds for sequence %q (%d..%d)",
					ErrSequenceValueOutOfRange, value, name, seq.meta.MinValue, seq.meta.MaxValue)
			}
			seq.curValue = value
			seq.curCalled = isCalled
			if seq.memory != nil {
				if isCalled {
					p.recordMemoryValue(seq.memory, value)
				}
				return value, nil
			}
			if isCalled {
				tc.seqMu.Lock()
				if tc.currval == nil {
					tc.currval = make(map[string]int64, 4)
				}
				tc.currval[name] = value
				tc.hasLast = true
				tc.lastval = value
				tc.seqMu.Unlock()
			}
			return value, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		val, err := p.conn.seqSession.SetVal(name, value, isCalled)
		if err == nil && isCalled && p.conn.temps != nil {
			p.conn.temps.seqMu.Lock()
			p.conn.temps.hasLast = true
			p.conn.temps.lastval = val
			p.conn.temps.seqMu.Unlock()
		}
		return val, err
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) LastVal() (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		tc := p.conn.temps
		if p.conn.memory != nil {
			if last := p.lastMemory; last != nil {
				if seq := tc.sequences[last.name]; seq != nil && seq.memory == last {
					return last.value, nil
				}
			}
			return 0, ErrSequenceStateNotInitialized
		}
		tc.seqMu.Lock()
		hasLast := tc.hasLast
		lastval := tc.lastval
		tc.seqMu.Unlock()
		if hasLast {
			return lastval, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		return p.conn.seqSession.LastVal()
	}
	return 0, fmt.Errorf("%w: lastval is not yet defined in this session", ErrSequenceStateNotInitialized)
}

// ensureTemps lazily initializes the session's in-memory temporary catalog.
// If called mid-transaction (after BEGIN or SAVEPOINT), it synchronizes the
// transaction base and any active savepoint marks so ROLLBACK / ROLLBACK TO
// cleanly undo temporary tables created later in the transaction.
func (c *conn) ensureTemps() *tempCatalog {
	if c.temps == nil {
		c.temps = newTempCatalog()
		c.exec.Options.Sequences = &tempSeqProvider{conn: c}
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

func (c *conn) activeSeqProvider() query.SequenceProvider {
	if c != nil && c.temps != nil {
		if provider, ok := c.exec.Options.Sequences.(*tempSeqProvider); ok && provider != nil && provider.conn == c {
			return provider
		}
		return &tempSeqProvider{conn: c}
	}
	if c != nil && c.db != nil {
		return &c.seqSession
	}
	return nil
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
	if s.conn.memory != nil && s.tree.Kind != sqlast.KindRefreshMaterializedView {
		s.conn.temps.readSnapshot = store.DatabaseSnapshot{}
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

func (s *stmt) queryTempRows(ctx context.Context, args []any, open *procedureCall) (*rows, error) {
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
	if s.conn.memory != nil && s.tree.Kind != sqlast.KindSelect {
		s.conn.temps.readSnapshot = store.DatabaseSnapshot{}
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
			if used, err := s.openColumns(ctx, open, &tbl.rows); used {
				return nil, err
			}
			if tbl.rows.count <= cursorPageRows {
				return s.openSmallPage(ctx, args, &tbl.rows, open)
			}
			return nil, open.openPaged(ctx, s, args, &tbl.rows, nil)
		}
	}
	started := time.Now()
	snapshot, err := s.conn.tempReadSnapshot(ctx, deps)
	if err != nil {
		return nil, err
	}
	cursor, err := s.query.RunInto(&s.conn.exec, query.FromDatabase(snapshot, driving), args)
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

// buildMixedStoreDB constructs an in-memory store.Database containing every
// referenced temp table, permanent table (from active tx overlay or coherent
// snapshot released before scanning), and virtual pg_catalog table.
func (c *conn) buildMixedStoreDB(
	ctx context.Context,
	deps []physicalDependency,
	injectRowIDFor string,
) (*store.Database, error) {
	var memDB store.Database
	var permDeps []physicalDependency
	var virtualDeps []string
	seen := make(map[string]struct{}, len(deps))

	for _, dep := range deps {
		if dep.name == "" {
			continue
		}
		if _, dup := seen[dep.name]; dup {
			continue
		}
		seen[dep.name] = struct{}{}
		tbl, _, explicitTemp := c.temps.lookup(dep.name)
		if tbl != nil {
			if tbl.meta.isUnpopulatedMatView() {
				return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotPopulated, dep.name)
			}
			col, err := memDB.CreateTable(dep.name, store.Options{})
			if err != nil {
				return nil, err
			}
			inject := injectRowIDFor != "" && dep.name == injectRowIDFor && tbl.syntheticPK
			if err := tbl.populateTable(col, inject); err != nil {
				return nil, err
			}
			// Publish search definitions on the same immutable snapshot the
			// query will read. The store builds postings on first use.
			for _, idx := range tbl.meta.Indexes {
				if idx.Method == "tin" {
					if _, err := col.CreateIndex(store.IndexDefinition{Name: idx.Name, Paths: idx.Paths, Kind: store.IndexTin}); err != nil {
						return nil, err
					}
				}
			}
			continue
		}
		if explicitTemp {
			return nil, missingTableDependency(dep.name, dep.pos, c.inActiveTx())
		}
		if isVirtualCatalogTable(dep.name) {
			if strings.HasPrefix(strings.ToLower(dep.name), "pg_catalog.") || c.db == nil {
				virtualDeps = append(virtualDeps, dep.name)
				continue
			}
			// Unqualified pg_catalog name: check if shadowed by permanent table.
			if err := rlockContext(ctx, &c.db.mu); err != nil {
				return nil, err
			}
			_, permExists := c.db.tables[dep.name]
			c.db.mu.RUnlock()
			if !permExists {
				virtualDeps = append(virtualDeps, dep.name)
				continue
			}
		}
		if c.db == nil {
			return nil, missingTableDependency(dep.name, dep.pos, c.inActiveTx())
		}
		permDeps = append(permDeps, dep)
	}

	if len(virtualDeps) > 0 && (c.db != nil || c.memory != nil) {
		var catSnap *pgCatalogSnapshot
		if c.memory != nil {
			catSnap = c.temps.snapshotMemoryCatalog(virtualDeps)
		} else {
			if err := rlockContext(ctx, &c.db.mu); err != nil {
				return nil, err
			}
			catSnap = c.db.snapshotPGCatalogLocked()
			c.db.mu.RUnlock()
		}
		for _, depName := range virtualDeps {
			col, err := memDB.CreateTable(depName, store.Options{})
			if err != nil {
				return nil, err
			}
			if err := populateVirtualCatalogTable(col, canonicalVirtualCatalogTable(depName), catSnap); err != nil {
				return nil, err
			}
		}
	}

	if len(permDeps) == 0 {
		return &memDB, nil
	}

	budgetLimit := c.exec.Options.IntermediateBytes
	switch {
	case budgetLimit < -1:
		return nil, fmt.Errorf("query: IntermediateBytes must be -1, zero, or positive, got %d", budgetLimit)
	case budgetLimit == 0:
		budgetLimit = query.DefaultIntermediateBytes
	}
	cancelFlag := c.exec.Options.Cancel
	var materializedBytes int64
	rowsCopied := 0
	checkRow := func(keyLen, docLen int) error {
		if rowsCopied&63 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			if cancelFlag != nil && cancelFlag.Canceled() {
				return query.ErrCanceled
			}
		}
		rowsCopied++
		if budgetLimit < 0 {
			return nil
		}
		rowBytes := insertSelectSaturatedAdd(int64(keyLen)+int64(docLen), 64)
		next := insertSelectSaturatedAdd(materializedBytes, rowBytes)
		if next > budgetLimit {
			return &query.IntermediateBudgetError{
				Resource: "temporary table join materialization",
				Bytes:    next,
				Limit:    budgetLimit,
			}
		}
		materializedBytes = next
		return nil
	}

	if c.tx != nil {
		if err := c.tx.refreshStatementCut(ctx, permDeps[0].name, permDeps, nil); err != nil {
			return nil, err
		}
		for _, dep := range permDeps {
			state, ok := c.tx.tables[dep.name]
			if !ok {
				return nil, missingTableDependency(dep.name, dep.pos, true)
			}
			if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
				return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
			}
			col, err := memDB.CreateTable(dep.name, store.Options{})
			if err != nil {
				return nil, err
			}
			if state.snapshot != nil && !state.truncated {
				if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
					if shadowed := state.writes.has(string(key)); shadowed {
						return nil
					}
					if !state.Keep(key) {
						return nil
					}
					if err := checkRow(len(key), len(doc)); err != nil {
						return err
					}
					_, putErr := col.Put(string(key), doc)
					return putErr
				}); err != nil {
					return nil, err
				}
			}
			for wi := range state.writes.count() {
				key, mut := state.writes.at(wi)
				if mut.remove {
					continue
				}
				if err := checkRow(len(key), len(mut.document())); err != nil {
					return nil, err
				}
				if _, err := col.Put(key, mut.document()); err != nil {
					return nil, err
				}
			}
		}
		return &memDB, nil
	}

	// Autocommit: capture immutable durable snapshots under RLock and scan outside.
	type permSnap struct {
		name        string
		table       *table
		snap        *durable.Snapshot
		maxKeyBytes int
	}
	snaps := make([]permSnap, 0, len(permDeps))
	closeSnaps := func() {
		for i := range snaps {
			if snaps[i].snap != nil {
				_ = snaps[i].snap.Close()
				snaps[i].snap = nil
			}
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	for _, dep := range permDeps {
		t, ok := c.db.tables[dep.name]
		if !ok {
			closeSnaps()
			c.db.mu.RUnlock()
			return nil, missingTableDependency(dep.name, dep.pos, false)
		}
		if t.meta.isUnpopulatedMatView() {
			closeSnaps()
			c.db.mu.RUnlock()
			return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
		}
		var snap *durable.Snapshot
		var maxKeyBytes int
		if t.collection != nil {
			var snapErr error
			snap, snapErr = t.collection.Snapshot()
			if snapErr != nil {
				closeSnaps()
				c.db.mu.RUnlock()
				return nil, snapErr
			}
			maxKeyBytes = t.collection.MaxKeyBytes()
		}
		snaps = append(snaps, permSnap{
			name:        dep.name,
			table:       t,
			snap:        snap,
			maxKeyBytes: maxKeyBytes,
		})
	}
	c.db.mu.RUnlock()
	defer closeSnaps()

	for i := range snaps {
		ps := &snaps[i]
		col, err := memDB.CreateTable(ps.name, store.Options{})
		if err != nil {
			return nil, err
		}
		if ps.snap == nil {
			continue
		}
		if err := rangeTableSnapshotRaw(ps.table, ps.snap, ps.maxKeyBytes, func(key, doc []byte) error {
			if err := checkRow(len(key), len(doc)); err != nil {
				return err
			}
			_, putErr := col.Put(string(key), doc)
			return putErr
		}); err != nil {
			return nil, err
		}
	}
	return &memDB, nil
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

	var createdSeqs map[string]*tempSeqState
	if schemaMetaVal != nil {
		defaultByPath := make(map[string]string)
		identityByPath := make(map[string]string)
		identitySeqByPath := make(map[string]string)
		generatedByPath := make(map[string]string)
		exactNumericByPath := make(map[string]bool)
		sqlTypeByPath := make(map[string]string)
		for _, col := range ct.Columns {
			if col.Path != nil {
				colPath := string(col.Path.AppendPointer(nil))
				colName := strings.TrimPrefix(colPath, "/")
				if col.HasDefault && col.DefaultSQL != "" {
					defaultByPath[colPath] = col.DefaultSQL
				}
				if col.HasGenerated && col.GeneratedSQL != "" {
					generatedByPath[colPath] = col.GeneratedSQL
				}
				if col.ExactNumeric {
					exactNumericByPath[colPath] = true
				}
				if col.SQLType != "" {
					sqlTypeByPath[colPath] = col.SQLType
				}
				if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
					if createdSeqs == nil {
						createdSeqs = make(map[string]*tempSeqState)
					}
					seqName := tc.allocateOwnedSequenceName(name, colName, createdSeqs)
					tc.seqGen++
					var seqOpts sqlast.SequenceOptions
					defaultDT := "BIGINT"
					if col.Serial != sqlast.SerialNone {
						defaultDT = serialDefaultDataType(col.Serial)
					} else if col.IdentityOptions != nil {
						seqOpts = *col.IdentityOptions
					}
					seqMeta, seqErr := buildSequenceMetaFromOptions(
						seqName, seqOpts, defaultDT, name, colName, tc.seqGen,
					)
					if seqErr != nil {
						return nil, seqErr
					}
					createdSeqs[seqName] = &tempSeqState{
						meta:      *seqMeta,
						curValue:  seqMeta.Start,
						curCalled: false,
					}
					if c.memory != nil {
						createdSeqs[seqName].memory = &memorySequenceSession{name: seqName}
					}
					identitySeqByPath[colPath] = seqName
					if col.Serial != sqlast.SerialNone {
						defaultByPath[colPath] = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
					} else if col.Identity == sqlast.IdentityAlways {
						identityByPath[colPath] = "always"
					} else if col.Identity == sqlast.IdentityByDefault {
						identityByPath[colPath] = "by_default"
					}
				}
			}
			if col.CheckSQL != "" {
				addCheck(col.CheckName, col.CheckSQL)
			}
		}
		for i := range schemaMetaVal.Fields {
			p := schemaMetaVal.Fields[i].Path
			if defSQL, ok := defaultByPath[p]; ok {
				schemaMetaVal.Fields[i].DefaultSQL = defSQL
			}
			if idKind, ok := identityByPath[p]; ok {
				schemaMetaVal.Fields[i].Identity = idKind
			}
			if idSeq, ok := identitySeqByPath[p]; ok {
				schemaMetaVal.Fields[i].IdentitySequence = idSeq
			}
			if genSQL, ok := generatedByPath[p]; ok {
				schemaMetaVal.Fields[i].GeneratedExpr = genSQL
			}
			if exactNumericByPath[p] {
				schemaMetaVal.Fields[i].ExactNumeric = true
			}
			if st, ok := sqlTypeByPath[p]; ok {
				schemaMetaVal.Fields[i].SQLType = st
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

	// Pre-compile defaults/checks to catch invalid default/check syntax at CREATE time.
	if cc := meta.compiledConstraintsFor(); cc != nil {
		for i := range cc.checks {
			if cc.checks[i].runner.compileErr != nil {
				return nil, fmt.Errorf("vibedb: CHECK constraint %q: %w", cc.checks[i].sql, cc.checks[i].runner.compileErr)
			}
		}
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
	for seqName, seqState := range createdSeqs {
		tc.sequences[seqName] = seqState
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
	if err := c.temps.checkViewDependents(bare, false); err != nil {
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
				if seq != nil && seq.meta.OwnerTable == bareNames[i] {
					updated := *seq
					updated.curValue, updated.curCalled = seq.meta.Start, false
					c.temps.sequences[seqName] = &updated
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
		newMeta := schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(newMeta, prevMeta)
		if alt != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range newMeta.Fields {
				if newMeta.Fields[i].Path == ptr {
					if alt.Column.HasDefault {
						newMeta.Fields[i].DefaultSQL = alt.Column.DefaultSQL
					}
					if alt.Column.HasGenerated {
						newMeta.Fields[i].GeneratedExpr = alt.Column.GeneratedSQL
					}
					newMeta.Fields[i].ExactNumeric = alt.Column.ExactNumeric
					newMeta.Fields[i].SQLType = alt.Column.SQLType
					break
				}
			}
			if alt.Column.CheckSQL != "" {
				next.meta.addCheckConstraint(alt.Column.CheckName, alt.Column.CheckSQL)
			}
		}
		next.meta.Schema = newMeta
		next.meta.invalidateCompiledConstraints()
		next.schema = schema

		// Backfill DEFAULT/generated values on existing rows and validate.
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return nil, err
		}
		if alt != nil && alt.Column.ForeignKey != nil {
			if err := c.addMemoryForeignKey(ctx, next, bare, *alt.Column.ForeignKey); err != nil {
				return nil, err
			}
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
			if seq != nil && seq.meta.OwnerTable == bare {
				updated := *seq
				updated.meta.OwnerTable = newName
				c.temps.sequences[seqName] = &updated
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
			next.meta.invalidateCompiledConstraints()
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
	seqProv := c.activeSeqProvider()
	for k, doc := range tbl.rows.all {
		var err error
		doc, err = applyColumnDefaultsAndIdentityOnly(doc, tbl.meta, limits.MaxDocumentBytes, sqlast.InsertOverridingNone, seqProv)
		if err != nil {
			return err
		}
		doc, err = applyGeneratedColumns(doc, tbl.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(tbl.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return err
		}
		if err := validateCheckConstraints(tbl.meta, doc); err != nil {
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
		seen := make(map[string]string, rows.count)
		for pk, doc := range rows.all {
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], doc, idx)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			tupleKey := string(scratch)
			if prevPK, dup := seen[tupleKey]; dup && prevPK != pk {
				return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.name, tbl.name)
			}
			seen[tupleKey] = pk
		}
	}
	return nil
}

// Probe staged rows so earlier candidates in this statement participate.
// The two tuple buffers grow only with the widest observed key.
func (m *memoryRows) uniqueConflict(ctx context.Context, idx compiledUniqueIndex, doc []byte) (string, bool, error) {
	var needle, scratch [128]byte
	want, ok, err := appendUniqueTupleKey(needle[:0], doc, idx)
	if err != nil || !ok {
		return "", false, err
	}
	buf := scratch[:0]
	for key, row := range m.all {
		if err := contextCheckpoint(ctx); err != nil {
			return "", false, err
		}
		buf, ok, err = appendUniqueTupleKey(buf[:0], row, idx)
		if err != nil {
			return "", false, err
		}
		if ok && bytes.Equal(buf, want) {
			return key, true, nil
		}
	}
	return "", false, nil
}

func (c *conn) execInsertTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Insert
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	c.temps.beforeWrite()
	actions := hasTriggerActions(tbl.meta)
	var triggers dmlTriggers
	if actions {
		meta := tbl.meta
		if s.transitionChild != nil {
			meta = s.transitionChild
		}
		triggers = newDMLTriggers(s, meta, sqlast.TriggerInsert, tree.OnConflictUpdate != nil)
	}
	after := triggers.afterRows
	statement := triggers.beforeStatement || triggers.afterStatement
	if actions {
		if (after || statement) && c.triggerDepth == 0 {
			tx, err := s.beginMemoryTrigger(tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(tx, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	limits := tempMutationLimits()
	seqProv := c.activeSeqProvider()

	var arbiter compiledUniqueIndex
	target, targetErr := resolveInsertConflictTarget(s.mutation.SQL(), tree, tbl.meta)
	if targetErr != nil {
		return nil, targetErr
	}
	if target != nil {
		var err error
		arbiter, err = compileSingleUniqueIndex(target)
		if err != nil {
			return nil, err
		}
	} else if tbl.syntheticPK && (tree.ConflictTarget != nil || len(tree.ConflictTargets) > 0) {
		return nil, sqlast.NewFeatureNotSupportedError(s.mutation.SQL(), 0, "ON CONFLICT target requires a declared key")
	}
	conflictUpdate := tree.OnConflictUpdate
	if s.insertSource != nil && conflictUpdate != nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			s.mutation.SQL(), tree.Pos,
			"INSERT ... SELECT ... ON CONFLICT DO UPDATE is not supported for temporary tables",
		)
	}
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tbl.name, mutationTargetRelation(tree.Table, tree.Alias), tbl.meta, conflictUpdate,
		); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(conflictUpdate.Assignments, args); err != nil {
			return nil, err
		}
		if err := s.mutation.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}

	if !actions && c.memory != nil && c.triggerDepth == 0 && returning == nil && s.insertSource == nil {
		if ok, err := s.insertColumns(ctx, tbl, args); err != nil {
			return nil, err
		} else if ok {
			if !c.inActiveTx() {
				c.temps.applyOnCommit()
			}
			return result{affected: int64(len(tree.Rows))}, nil
		}
	}
	// Collect candidate documents from either INSERT ... SELECT or VALUES.
	var candidateDocs [][]byte
	if s.insertSource != nil {
		deps := s.insertSource.dependencies
		if len(deps) == 0 && s.insertSource.tree != nil {
			deps = selectExecutablePhysicalDependencies(s.insertSource.tree)
		}
		memDB, err := c.buildMixedStoreDB(ctx, deps, "")
		if err != nil {
			return nil, err
		}
		driving := s.insertSource.statement.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		var source query.Source
		if len(deps) > 0 {
			source = query.FromDatabase(memDB.Snapshot(), driving)
		}
		srcArgs := args
		if n := s.insertSource.statement.NumParams(); len(srcArgs) > n {
			srcArgs = srcArgs[:n]
		}
		srcCur, err := s.insertSource.statement.RunInto(&c.exec, source, srcArgs)
		if err != nil {
			return nil, err
		}

		rowIdx := 0
		for srcCur.Next() {
			var doc []byte
			if len(s.insertSource.fields) > 0 {
				doc = s.insertSource.appendRow(nil, &srcCur, limits.MaxDocumentBytes)
			} else {
				cell := srcCur.Cell(0)
				if cell.Kind() != query.TypeJSON {
					return nil, &query.InsertSelectShapeError{
						Pos: insertSelectOutputPosition(tree), Columns: 1,
						Type: cell.Kind(), Row: rowIdx,
					}
				}
				doc = append([]byte(nil), cell.Payload()...)
			}
			candidateDocs = append(candidateDocs, doc)
			rowIdx++
		}
	} else {
		var single [1][]byte
		candidateDocs = single[:0]
		if n := len(tree.Rows); n > 1 {
			if n <= maxRetainedInsertSeeds {
				c.temps.insertDocs = slices.Grow(c.temps.insertDocs[:0], n)
				candidateDocs = c.temps.insertDocs
				defer clear(candidateDocs[:n])
			} else {
				candidateDocs = make([][]byte, 0, n)
			}
		}
		// Pack a batch into a reusable buffer. Cap each candidate at its
		// own boundary before defaults or generated fields can append to it.
		flat := c.flatInsertBuf[:0]
		for i := range tree.Rows {
			row := &tree.Rows[i]
			var doc []byte
			var err error
			if len(tree.Columns) == 0 {
				doc, err = operandDocument(s.mutation, row.Values[0], args)
				if err == nil {
					doc = append([]byte(nil), doc...)
				}
			} else if len(row.Exprs) > 0 {
				doc, err = encodeFlatInsertDocumentWithExprs(
					s.mutation.SQL(), tree, row, args, limits.MaxDocumentBytes, seqProv, tbl.meta,
				)
			} else {
				start := len(flat)
				flat, err = encodeFlatInsertDocumentInto(
					flat, s.mutation.InsertFlatFieldOrdinals(), s.mutation.InsertFlatKeyJSONBytes(),
					tree, row, args, limits.MaxDocumentBytes, c.argsRawValidated, tbl.meta,
				)
				if err != nil {
					return nil, err
				}
				doc = flat[start:len(flat):len(flat)]
				if cap(flat) <= maxRetainedFlatInsertBuf {
					c.flatInsertBuf = flat[:0]
				} else {
					flat = nil
				}
			}
			if err != nil {
				return nil, err
			}
			candidateDocs = append(candidateDocs, doc)
		}
	}

	// An append-only VALUES batch can roll back by removing its suffix.
	// All input expressions have already run. No other session can observe
	// these private rows. Cascades, updates and unique checks still stage
	// separately when an existing row might change.
	staged := tbl
	var fkKeys []string
	hasUnique := len(tbl.meta.Indexes) != 0 && tableHasUniqueIndexes(tbl.asTableWrapper())
	batch := len(candidateDocs) > 1
	stageRows := tbl.syntheticPK || hasUnique || returning != nil || batch && (conflictUpdate != nil || len(tbl.fks) != 0)
	plannedFK := len(tbl.fks) != 0 && (stageRows || conflictUpdate != nil || !tbl.directFKs()) ||
		tbl.incoming != 0 && conflictUpdate != nil
	published := false
	if plannedFK || stageRows {
		staged = tbl.cloneRows()
		// A successful staged statement replaces the live table. It may
		// fill the unused suffix, which the original never reads. Cascades
		// instead publish back into the original and need a separate tail.
		if !plannedFK {
			staged.rows.tail = tbl.rows.tail
		}
	} else if batch && tbl.rows.columns != nil {
		// The first ordinary row insert builds a separate directory and
		// leaves the column pages untouched. Restore the original layout on
		// error, including when a duplicate appears at the end of the batch.
		before := tbl.rows
		defer func() {
			if !published {
				tbl.rows = before
			}
		}()
	} else if batch {
		before := tbl.rows.count
		defer func() {
			if !published {
				tbl.rows.rewind(before)
			}
		}()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	var firstRow [1]memoryTriggerRow
	afterRows := firstRow[:0]
	var batchSeen map[string]struct{}
	if batch && conflictUpdate != nil {
		batchSeen = make(map[string]struct{}, len(candidateDocs))
	}
	borrowInsertKey := staged == tbl && conflictUpdate == nil && len(staged.primaries) <= 1
	if borrowInsertKey {
		defer c.resetInsertKeyRaw()
	}
	affected := int64(0)

	for _, rawDoc := range candidateDocs {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		doc, err := applyColumnDefaultsAndIdentity(rawDoc, staged.meta, limits.MaxDocumentBytes, tree.Overriding, seqProv)
		if err != nil {
			return nil, err
		}
		if actions {
			doc, err = c.rewriteMemoryRow(staged.meta, doc, nil, sqlast.TriggerInsert, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
		}
		if err := validateDocument(staged.schema, doc, limits.MaxDocumentBytes, &c.insertTape); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(staged.meta, doc); err != nil {
			return nil, err
		}
		var key string
		if borrowInsertKey {
			// The lookup borrows the key buffer. Only a new row needs an owned key.
			var lookup string
			c.insertKeyRaw, lookup, err = appendDocumentKey(c.insertKeyRaw[:0], doc, staged.meta.PrimaryKey, staged.primary, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			key = lookup
		} else {
			key, err = staged.documentKey(doc, limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		if target != nil {
			matched, found, err := staged.rows.uniqueConflict(ctx, arbiter, doc)
			if err != nil {
				return nil, err
			}
			if found {
				key = matched
			} else if staged.rows.contains(key) {
				// A secondary arbiter cannot suppress an unrelated primary violation.
				return nil, c.duplicateKey(key)
			}
		}
		if _, duplicate := batchSeen[key]; duplicate {
			return nil, ErrUpsertCardinality
		}
		if existing := staged.rows.get(key); existing != nil {
			if tree.OnConflictDoNothing {
				continue
			}
			if conflictUpdate != nil {
				updatedDoc, shouldUpdate, err := materializeConflictUpdateWithMeta(
					s.mutation, &c.exec, existing, doc, args, limits.MaxDocumentBytes, staged.meta, seqProv,
				)
				if err != nil {
					return nil, err
				}
				if !shouldUpdate {
					continue
				}
				updatedDoc, err = applyUpdateAssignmentDefaults(updatedDoc, conflictUpdate.Assignments, staged.meta, limits.MaxDocumentBytes, seqProv)
				if err != nil {
					return nil, err
				}
				if actions {
					// BEFORE UPDATE sees the existing row as OLD.
					updatedDoc, err = c.rewriteMemoryRow(staged.meta, updatedDoc, existing, sqlast.TriggerUpdate, limits.MaxDocumentBytes)
					if err != nil {
						return nil, err
					}
				}
				updatedDoc, err = applyGeneratedColumns(updatedDoc, staged.meta, limits.MaxDocumentBytes, false)
				if err != nil {
					return nil, err
				}
				if err := validateDocument(staged.schema, updatedDoc, limits.MaxDocumentBytes, &c.insertTape); err != nil {
					return nil, err
				}
				if err := validateAfterBeforeRow(staged.meta, updatedDoc); err != nil {
					return nil, err
				}
				var old []byte
				if after {
					old = bytes.Clone(existing)
				}
				if !staged.syntheticPK {
					newKey, err := staged.documentKey(updatedDoc, limits.MaxKeyBytes)
					if err != nil {
						return nil, err
					}
					if newKey != key {
						return nil, fmt.Errorf("%w: conflict update changed key from %q to %q", ErrUpdatePrimaryKey, key, newKey)
					}
				}
				key, doc = staged.rows.put(key, updatedDoc)
				if hasUnique {
					if err := validateTempUniqueIndexOverDocs(staged, staged.meta.Indexes, &staged.rows); err != nil {
						return nil, err
					}
				}
				if batchSeen != nil {
					batchSeen[key] = struct{}{}
				}
				if plannedFK {
					fkKeys = append(fkKeys, key)
				}
				affected++
				if returning != nil {
					returningDocs = append(returningDocs, doc)
				}
				if after {
					afterRows = append(afterRows, memoryTriggerRow{doc: doc, old: old, event: sqlast.TriggerUpdate})
				}
				continue
			}
			return nil, c.duplicateKey(key)
		}

		// Secondary UNIQUE index check on ON CONFLICT DO NOTHING vs error.
		if !plannedFK && len(tbl.fks) > 0 {
			if err := c.temps.checkDirectFKs(tbl, doc); err != nil {
				return nil, err
			}
		}
		key, docCopy := staged.rows.insert(key, doc)
		if hasUnique {
			if uqErr := validateTempUniqueIndexOverDocs(staged, staged.meta.Indexes, &staged.rows); uqErr != nil {
				if tree.OnConflictDoNothing && tree.ConflictTarget == nil && len(tree.ConflictTargets) == 0 {
					staged.rows.remove(key)
					continue
				}
				return nil, uqErr
			}
		}
		if plannedFK {
			fkKeys = append(fkKeys, key)
		} else if len(tbl.fks) > 0 {
			tbl.publishFKs(key)
		}
		if batchSeen != nil {
			batchSeen[key] = struct{}{}
		}
		affected++
		if returning != nil {
			returningDocs = append(returningDocs, docCopy)
		}
		if after {
			afterRows = append(afterRows, memoryTriggerRow{doc: docCopy, event: sqlast.TriggerInsert})
		}
	}

	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for _, doc := range returningDocs {
			if _, err := c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	if plannedFK {
		plan := c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = s
		var updates []fkRowUpdate
		for _, k := range fkKeys {
			old := tbl.rows.get(k)
			doc := staged.rows.get(k)
			plan.recordEdit(tbl.name, k, old, doc, false, old != nil)
			if old != nil {
				updates = append(updates, fkRowUpdate{oldDoc: old, newDoc: doc})
			}
		}
		if err := plan.stageMemoryRows(ctx, tbl, updates); err != nil {
			return nil, err
		}
		tbl.nextRowID = staged.nextRowID
	} else {
		c.temps.tables[tbl.name] = staged
	}
	published = true
	for _, row := range afterRows {
		if err := triggers.fireRow(ctx, row.doc, row.old, row.event); err != nil {
			return nil, err
		}
	}
	if actions {
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() && c.triggerDepth == 0 {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}

// memoryTriggerRow is one row an INSERT wrote, with the event that wrote it.
// An upsert's updated row carries its OLD image.
type memoryTriggerRow struct {
	doc, old []byte
	event    sqlast.TriggerEvent
}

func (c *conn) execUpdateTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Update
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	c.temps.beforeWrite()
	actions := hasTriggerActions(tbl.meta)
	after := actions && hasAfterTriggers(tbl.meta)
	statement := actions && !s.mergeAction && hasStatementTriggers(tbl.meta, sqlast.TriggerUpdate)
	if actions {
		if (after || statement) && c.triggerDepth == 0 {
			tx, err := s.beginMemoryTrigger(tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(tx, resultErr) }()
		}
		if statement {
			if err := s.fireLocalStatementTrigger(ctx, tbl.meta, sqlast.TriggerUpdate, false); err != nil {
				return nil, err
			}
		}
	}
	if !actions && tbl.rows.columns != nil && s.pointCandidate && tbl.meta.PrimaryKey == s.pointPath && s.mutation.JoinFilter() == nil && returning == nil && !c.exec.Options.Cancel.Canceled() {
		if n, ok, err := s.updateColumns(ctx, tbl, args); err != nil {
			return nil, err
		} else if ok {
			if !c.inActiveTx() {
				c.temps.applyOnCommit()
			}
			return result{affected: n}, nil
		}
	}
	limits := tempMutationLimits()
	seqProv := c.activeSeqProvider()
	assignments := tree.Assignments
	if len(assignments) != 0 {
		if err := validateDeclaredColumnAssignments(tbl.name, tbl.meta, assignments); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(assignments, args); err != nil {
			return nil, err
		}
		if err := s.mutation.ValidateUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}

	if !actions && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 &&
		tree.Filter != nil && tree.Filter.Where != nil && len(assignments) > 0 && s.mutation.JoinFilter() == nil {
		point := s.memoryMutationPoint(tbl, tree.Filter.Where)
		if point != nil {
			direct := tbl.incoming == 0 && tbl.directFKs() && (len(tbl.meta.Indexes) == 0 || !tableHasUniqueIndexes(tbl.asTableWrapper()))
			parent := tbl.incoming > 0 && len(tbl.fks) == 0 && tbl.rows.columns == nil
			if direct || parent {
				return c.updateMemoryPoint(ctx, s, tbl, point, args, returning, returned)
			}
		}
	}

	type updateCandidate struct {
		oldKey string
		newDoc []byte
	}
	var candidates []updateCandidate
	var joined joinedReturning
	var tape []vibejson.IndexEntry

	if jf := s.mutation.JoinFilter(); jf != nil {
		deps := selectExecutablePhysicalDependencies(tree.Filter)
		memDB, err := c.buildMixedStoreDB(ctx, deps, tree.Table)
		if err != nil {
			return nil, err
		}
		driving := jf.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		cur, err := jf.RunInto(&c.exec, query.FromDatabase(memDB.Snapshot(), driving), args)
		if err != nil {
			return nil, err
		}
		seen := make(map[string]struct{})
		patches := make([]jsonObjectPatch, len(assignments))
		for cur.Next() {
			rawOld := cur.Cell(0).Payload()
			var key string
			if tbl.syntheticPK {
				var ok bool
				key, ok = extractTempRowID(rawOld)
				if !ok {
					return nil, errors.New("vibedb: internal temp rowid missing in UPDATE join filter")
				}
			} else {
				var kErr error
				key, kErr = tbl.documentKey(rawOld, limits.MaxKeyBytes)
				if kErr != nil {
					return nil, kErr
				}
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			origDoc := tbl.rows.get(key)
			if origDoc == nil {
				continue
			}
			var newDoc []byte
			if len(assignments) == 0 {
				var docErr error
				newDoc, docErr = operandDocument(s.mutation, tree.Doc, args)
				if docErr != nil {
					return nil, docErr
				}
				newDoc = append([]byte(nil), newDoc...)
			} else {
				for i, a := range assignments {
					cell := cur.Cell(1 + i)
					val := cell.JSON()
					if cell.IsNull() || len(val) == 0 {
						val = jsonNullBytes
					} else if cell.Kind() == query.TypeNumber {
						if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
							val = integer
						}
					}
					patches[i] = jsonObjectPatch{column: a.Column, value: val}
				}
				var pErr error
				newDoc, pErr = patchJSONObject(origDoc, patches, limits.MaxDocumentBytes)
				if pErr != nil {
					return nil, pErr
				}
				newDoc, pErr = applyUpdateAssignmentDefaults(newDoc, assignments, tbl.meta, limits.MaxDocumentBytes, seqProv)
				if pErr != nil {
					return nil, pErr
				}
			}
			joined.capture(&cur, tree)
			candidates = append(candidates, updateCandidate{oldKey: key, newDoc: newDoc})
		}
	} else {
		keys, err := c.matchTempFilterKeys(ctx, s.mutation, args, tbl)
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			origDoc := tbl.rows.get(key)
			if origDoc == nil {
				continue
			}
			var newDoc []byte
			if len(assignments) == 0 {
				newDoc, err = operandDocument(s.mutation, tree.Doc, args)
				if err != nil {
					return nil, err
				}
				newDoc = append([]byte(nil), newDoc...)
			} else {
				newDoc, err = materializeColumnAssignmentsWithMeta(
					s.mutation, &c.exec, origDoc, assignments, args, limits.MaxDocumentBytes, tbl.meta, seqProv,
				)
				if err != nil {
					return nil, err
				}
				newDoc, err = applyUpdateAssignmentDefaults(newDoc, assignments, tbl.meta, limits.MaxDocumentBytes, seqProv)
				if err != nil {
					return nil, err
				}
			}
			candidates = append(candidates, updateCandidate{oldKey: key, newDoc: newDoc})
		}
	}

	var plan *fkMutationPlan
	var updates []fkRowUpdate
	// A zero-row UPDATE still fires statement effects. Reuse the current
	// table and skip cloning the directory when there is nothing to stage.
	staged := tbl
	if len(candidates) != 0 {
		if tbl.incoming > 0 || len(tbl.fks) != 0 {
			plan = c.memoryFKPlan()
			defer plan.close()
			plan.triggerOwner = s
		}
		staged = tbl.cloneRows()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	for i := range candidates {
		cand := &candidates[i]
		doc := cand.newDoc
		var gErr error
		if actions {
			doc, gErr = c.rewriteMemoryRow(staged.meta, doc, tbl.rows.get(cand.oldKey), sqlast.TriggerUpdate, limits.MaxDocumentBytes)
			if gErr != nil {
				return nil, gErr
			}
		}
		doc, gErr = applyGeneratedColumns(doc, staged.meta, limits.MaxDocumentBytes, false)
		if gErr != nil {
			return nil, gErr
		}
		if err := validateDocument(staged.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(staged.meta, doc); err != nil {
			return nil, err
		}
		changedKey := cand.oldKey
		if !staged.syntheticPK {
			newKey, err := staged.documentKey(doc, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if newKey != cand.oldKey {
				if len(assignments) == 0 {
					return nil, fmt.Errorf("%w: replacement key %q does not match selected key %q", ErrUpdatePrimaryKey, newKey, cand.oldKey)
				}
				staged.rows.remove(cand.oldKey)
				if staged.rows.get(newKey) != nil {
					return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
				}
				changedKey = newKey
			}
		}
		changedKey, docCopy := staged.rows.put(changedKey, doc)
		if after {
			// The replacement is owned by staged now. Reuse the candidate slot
			// to pin OLD even when the foreign-key planner replaces the live rows.
			cand.newDoc = tbl.rows.get(cand.oldKey)
		}
		if plan != nil {
			old := tbl.rows.get(cand.oldKey)
			if changedKey != cand.oldKey {
				plan.recordEdit(tbl.name, cand.oldKey, old, nil, true, true)
			}
			plan.recordEdit(tbl.name, changedKey, tbl.rows.get(changedKey), docCopy, false, tbl.rows.get(changedKey) != nil)
			updates = append(updates, fkRowUpdate{oldDoc: old, newDoc: docCopy})
		}
		if returning != nil || after {
			returningDocs = append(returningDocs, docCopy)
		}
	}
	if len(staged.meta.Indexes) > 0 && len(candidates) > 0 {
		if err := validateTempUniqueIndexOverDocs(staged, staged.meta.Indexes, &staged.rows); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i, doc := range returningDocs {
			if _, err := c.pointDocs.Append(joined.document(i, doc)); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	if plan != nil {
		if err := plan.stageMemoryRows(ctx, tbl, updates); err != nil {
			return nil, err
		}
	} else {
		c.temps.tables[tbl.name] = staged
	}
	if after {
		for i, doc := range returningDocs {
			if err := s.fireLocalTrigger(ctx, tbl.meta, doc, candidates[i].newDoc, sqlast.TriggerUpdate); err != nil {
				return nil, err
			}
		}
	}
	if statement {
		if err := s.fireLocalStatementTrigger(ctx, tbl.meta, sqlast.TriggerUpdate, true); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: int64(len(candidates))}, nil
}

func (c *conn) execDeleteTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Delete
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	actions := hasDeleteTriggers(tbl.meta)
	// Unconditional deletes have no key selection, predicates or row effects.
	// Keep at most one private page for the next small batch.
	if tree.All && !actions && returning == nil && tree.Limit == nil && len(tree.OrderBy) == 0 && s.mutation.JoinFilter() == nil && tbl.incoming == 0 && len(tbl.fks) == 0 && c.memory != nil && tbl.rows.columns == nil && !c.inActiveTx() && !c.exec.Options.Cancel.Canceled() {
		n := tbl.rows.count
		tbl.rows.clearPrivate()
		c.temps.applyOnCommit()
		return result{affected: int64(n)}, nil
	}
	after := actions && hasAfterTriggers(tbl.meta)
	statement := actions && !s.mergeAction && hasStatementTriggers(tbl.meta, sqlast.TriggerDelete)
	var deferredDelete bool
	if actions {
		// Statement effects can write even when the filter matches no rows.
		c.temps.beforeWrite()
		if (after || statement) && c.triggerDepth == 0 {
			mark, err := s.beginMemoryTrigger(tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(mark, resultErr) }()
			deferredDelete = len(mark.tables) > 0
		}
		if statement {
			if err := s.fireLocalStatementTrigger(ctx, tbl.meta, sqlast.TriggerDelete, false); err != nil {
				return nil, err
			}
		}
	}
	limits := tempMutationLimits()

	var keys []string
	var err error
	if jf := s.mutation.JoinFilter(); jf != nil {
		deps := selectExecutablePhysicalDependencies(tree.Filter)
		memDB, bErr := c.buildMixedStoreDB(ctx, deps, tree.Table)
		if bErr != nil {
			return nil, bErr
		}
		driving := jf.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		cur, rErr := jf.RunInto(&c.exec, query.FromDatabase(memDB.Snapshot(), driving), args)
		if rErr != nil {
			return nil, rErr
		}
		seen := make(map[string]struct{})
		for cur.Next() {
			raw := cur.Cell(0).Payload()
			var key string
			if tbl.syntheticPK {
				var ok bool
				key, ok = extractTempRowID(raw)
				if !ok {
					return nil, errors.New("vibedb: internal temp rowid missing in DELETE join filter")
				}
			} else {
				key, err = tbl.documentKey(raw, limits.MaxKeyBytes)
				if err != nil {
					return nil, err
				}
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	} else {
		var point *sqlast.Expr
		if !actions && returning == nil && tbl.incoming == 0 && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && tree.Filter != nil && tree.Filter.Where != nil {
			point = s.memoryMutationPoint(tbl, tree.Filter.Where)
		}
		if point != nil {
			keys, _, _, err = c.matchMemoryPoint(s, tbl, point, args)
		} else {
			keys, err = c.matchTempFilterKeys(ctx, s.mutation, args, tbl)
		}
		if err != nil {
			return nil, err
		}
	}

	if len(keys) > 0 {
		c.temps.beforeWrite()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	if actions || returning != nil {
		for _, k := range keys {
			if old := tbl.rows.get(k); old != nil {
				if actions {
					if _, err := rewriteTriggerImagesInto(nil, tbl.meta, nil, old, sqlast.TriggerDelete, limits.MaxDocumentBytes); err != nil {
						return nil, err
					}
				}
				if after || returning != nil {
					returningDocs = append(returningDocs, old)
				}
			}
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for _, doc := range returningDocs {
			if _, err := c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	if deferredDelete {
		// No static effect can observe this table. Keep the keys staged until
		// all effects succeed, avoiding a copy of the source row directory.
		if err := s.fireMemoryDeleteEffects(ctx, tbl.meta, returningDocs, after, statement); err != nil {
			return nil, err
		}
	}
	before := tbl.rows.count
	var deleted int64
	if tbl.incoming != 0 && len(keys) > 0 {
		plan := c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = s
		for _, k := range keys {
			plan.recordEdit(tbl.name, k, tbl.rows.get(k), nil, true, true)
		}
		for _, k := range keys {
			if err := plan.propagateDelete(ctx, tbl.name, tbl.rows.get(k), 0); err != nil {
				return nil, err
			}
		}
		if err := plan.commitMemory(ctx); err != nil {
			return nil, err
		}
		deleted = int64(len(keys))
	} else {
		for _, k := range keys {
			for i := range tbl.fks {
				tbl.fks[i].unlink(k)
			}
			tbl.rows.removeRow(k, len(keys) == 1 && !actions && returning == nil && c.memory != nil && c.triggerDepth == 0 && !c.inActiveTx() && len(tbl.fks) == 0)
		}
		deleted = int64(before - tbl.rows.count)
	}
	if !deferredDelete && (after || statement) {
		if err := s.fireMemoryDeleteEffects(ctx, tbl.meta, returningDocs, after, statement); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: deleted}, nil
}

func (s *stmt) fireMemoryDeleteEffects(ctx context.Context, meta *tableMeta, docs [][]byte, after, statement bool) error {
	if after {
		for _, old := range docs {
			if err := s.fireLocalTrigger(ctx, meta, nil, old, sqlast.TriggerDelete); err != nil {
				return err
			}
		}
	}
	if statement {
		return s.fireLocalStatementTrigger(ctx, meta, sqlast.TriggerDelete, true)
	}
	return nil
}

func (c *conn) matchTempFilterKeys(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	tbl *tempTable,
) ([]string, error) {
	limits := tempMutationLimits()
	window, err := newMutationWindow(statement, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		return nil, nil
	}
	var keys []string
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if window.limited {
			selector.add(string(key))
			return nil
		}
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	for key, doc := range tbl.rows.all {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if err := filter.Add([]byte(key), doc); err != nil {
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		return selector.keys, nil
	}
	return keys, nil
}

// --- Hybrid DML in Embedded sql/driver (permanent target + temp source) ------

func (c *conn) execInsertPermFromTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Insert.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	tree := s.tree.Insert
	if tree.OnConflictUpdate != nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			s.mutation.SQL(), tree.Pos,
			"INSERT ... SELECT ... ON CONFLICT DO UPDATE from temporary tables is not supported",
		)
	}
	if s.insertSource == nil {
		return nil, errors.New("vibedb: expected INSERT ... SELECT source")
	}
	deps := s.insertSource.dependencies
	if len(deps) == 0 && s.insertSource.tree != nil {
		deps = selectExecutablePhysicalDependencies(s.insertSource.tree)
	}
	memDB, err := c.buildMixedStoreDB(ctx, deps, "")
	if err != nil {
		return nil, err
	}
	driving := s.insertSource.statement.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}
	var src query.Source
	if len(deps) > 0 {
		src = query.FromDatabase(memDB.Snapshot(), driving)
	}
	srcArgs := args
	if n := s.insertSource.statement.NumParams(); len(srcArgs) > n {
		srcArgs = srcArgs[:n]
	}
	srcCur, err := s.insertSource.statement.RunInto(&c.exec, src, srcArgs)
	if err != nil {
		return nil, err
	}

	var docs []any
	rowIdx := 0
	for srcCur.Next() {
		var docBytes []byte
		if len(s.insertSource.fields) > 0 {
			docBytes = s.insertSource.appendRow(nil, &srcCur, tempMutationLimits().MaxDocumentBytes)
		} else {
			cell := srcCur.Cell(0)
			if cell.Kind() != query.TypeJSON {
				return nil, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(tree), Columns: 1,
					Type: cell.Kind(), Row: rowIdx,
				}
			}
			docBytes = append([]byte(nil), cell.Payload()...)
		}
		docs = append(docs, docBytes)
		rowIdx++
	}
	if len(docs) == 0 {
		if err := c.fireStatementTriggersAlone(ctx, s, tree.Table, sqlast.TriggerInsert); err != nil {
			return nil, err
		}
		if returning != nil && returned != nil {
			c.pointDocs.Reset()
			cur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
			if err != nil {
				return nil, err
			}
			*returned = cur
		}
		return result{affected: 0}, nil
	}

	// Build a parameterized whole-document INSERT INTO perm VALUES (?), ...
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	sb.WriteString(quoteSQLIdent(tree.Table))
	sb.WriteString(" VALUES ")
	for i := range docs {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString("(?)")
	}
	if tree.OnConflictDoNothing {
		sb.WriteString(" ON CONFLICT DO NOTHING")
	}
	if returning != nil {
		// Reconstruct RETURNING clause from original SQL if present.
		if idx := findSQLReturningClause(s.mutation.SQL()); idx >= 0 {
			sb.WriteByte(' ')
			sb.WriteString(strings.TrimSuffix(strings.TrimSpace(s.mutation.SQL()[idx:]), ";"))
		}
	}

	insStmt, err := c.prepareContext(ctx, sb.String())
	if err != nil {
		return nil, err
	}
	defer insStmt.Close()

	if returning != nil {
		var cur query.Cursor
		if c.tx != nil {
			cur, err = c.tx.execPreparedMutationReturningContext(ctx, insStmt, docs)
		} else {
			cur, err = c.preparedMutationReturningContext(ctx, insStmt, docs)
		}
		if err != nil {
			return nil, err
		}
		*returned = cur
		return result{affected: int64(len(docs))}, nil
	}
	if c.tx != nil {
		return c.tx.execPreparedMutationContext(ctx, insStmt, docs)
	}
	return c.execPreparedMutationContext(ctx, insStmt, docs)
}

func (c *conn) execPermUpdateWithTempDep(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Update.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	tree := s.tree.Update
	jf := s.mutation.JoinFilter()
	if jf == nil {
		return nil, errors.New("vibedb: expected join/subquery filter for permanent UPDATE referencing temp table")
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	permTbl, ok := c.db.tables[tree.Table]
	var pkPath string
	triggered := false
	if ok && permTbl != nil && permTbl.meta != nil {
		pkPath = permTbl.meta.PrimaryKey
		triggered = hasTriggerActions(permTbl.meta)
	}
	c.db.mu.RUnlock()
	if !ok || pkPath == "" {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	if triggered {
		return c.execTriggeredTempDependentMutation(ctx, s, args, returning, returned, tree.Filter)
	}
	deps := selectExecutablePhysicalDependencies(tree.Filter)
	memDB, err := c.buildMixedStoreDB(ctx, deps, "")
	if err != nil {
		return nil, err
	}
	driving := jf.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}
	cur, err := jf.RunInto(&c.exec, query.FromDatabase(memDB.Snapshot(), driving), args)
	if err != nil {
		return nil, err
	}
	limits := tempMutationLimits()
	assignments := tree.Assignments
	patches := make([]jsonObjectPatch, len(assignments))
	type matchedRow struct {
		pkVal  any
		newDoc []byte
	}
	pkCol := strings.TrimPrefix(pkPath, "/")
	pkPtr, err := vibejson.CompilePointer(pkPath)
	if err != nil {
		return nil, err
	}
	var rowsToUpdate []matchedRow
	var joined joinedReturning
	seen := make(map[string]struct{})
	for cur.Next() {
		oldDoc := cur.Cell(0).Payload()
		key, kErr := tableDocumentKey(permTbl, oldDoc, limits.MaxKeyBytes)
		if kErr != nil {
			return nil, kErr
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		pkRaw, found, pErr := pkPtr.GetRaw(oldDoc)
		if pErr != nil || !found {
			return nil, errors.New("vibedb: matched permanent row missing primary key")
		}
		pkScalar, sErr := rawValueToGoScalar(pkRaw)
		if sErr != nil {
			return nil, sErr
		}
		for i, a := range assignments {
			cell := cur.Cell(1 + i)
			val := cell.JSON()
			if cell.IsNull() || len(val) == 0 {
				val = jsonNullBytes
			} else if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
					val = integer
				}
			}
			patches[i] = jsonObjectPatch{column: a.Column, value: val}
		}
		newDoc, patchErr := patchJSONObject(oldDoc, patches, limits.MaxDocumentBytes)
		if patchErr != nil {
			return nil, patchErr
		}
		joined.capture(&cur, tree)
		rowsToUpdate = append(rowsToUpdate, matchedRow{pkVal: pkScalar, newDoc: append([]byte(nil), newDoc...)})
	}
	if len(rowsToUpdate) == 0 {
		if returning != nil && returned != nil {
			c.pointDocs.Reset()
			rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
			if err != nil {
				return nil, err
			}
			*returned = rc
		}
		return result{affected: 0}, nil
	}
	updSQL := fmt.Sprintf("UPDATE %s SET \"$doc\" = ? WHERE %s = ?", quoteSQLIdent(tree.Table), quoteSQLIdent(pkCol))
	updStmt, err := c.prepareContext(ctx, updSQL)
	if err != nil {
		return nil, err
	}
	defer updStmt.Close()
	c.pointDocs.Reset()
	for i, r := range rowsToUpdate {
		uArgs := []any{r.newDoc, r.pkVal}
		if c.tx != nil {
			_, err = c.tx.execPreparedMutationContext(ctx, updStmt, uArgs)
		} else {
			_, err = c.execPreparedMutationContext(ctx, updStmt, uArgs)
		}
		if err != nil {
			return nil, err
		}
		if returning != nil {
			if _, err := c.pointDocs.Append(joined.document(i, r.newDoc)); err != nil {
				return nil, err
			}
		}
	}
	if returning != nil {
		rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = rc
	}
	return result{affected: int64(len(rowsToUpdate))}, nil
}

func (c *conn) execPermDeleteWithTempDep(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Delete.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	tree := s.tree.Delete
	jf := s.mutation.JoinFilter()
	if jf == nil {
		return nil, errors.New("vibedb: expected join/subquery filter for permanent DELETE referencing temp table")
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	permTbl, ok := c.db.tables[tree.Table]
	var pkPath string
	triggered := false
	if ok && permTbl != nil && permTbl.meta != nil {
		pkPath = permTbl.meta.PrimaryKey
		triggered = hasDeleteTriggers(permTbl.meta)
	}
	c.db.mu.RUnlock()
	if !ok || pkPath == "" {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	if triggered {
		return c.execTriggeredTempDependentMutation(ctx, s, args, returning, returned, tree.Filter)
	}
	deps := selectExecutablePhysicalDependencies(tree.Filter)
	memDB, err := c.buildMixedStoreDB(ctx, deps, "")
	if err != nil {
		return nil, err
	}
	driving := jf.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}
	cur, err := jf.RunInto(&c.exec, query.FromDatabase(memDB.Snapshot(), driving), args)
	if err != nil {
		return nil, err
	}
	limits := tempMutationLimits()
	pkCol := strings.TrimPrefix(pkPath, "/")
	pkPtr, err := vibejson.CompilePointer(pkPath)
	if err != nil {
		return nil, err
	}
	var pkVals []any
	var retDocs [][]byte
	seen := make(map[string]struct{})
	for cur.Next() {
		oldDoc := cur.Cell(0).Payload()
		key, kErr := tableDocumentKey(permTbl, oldDoc, limits.MaxKeyBytes)
		if kErr != nil {
			return nil, kErr
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		pkRaw, found, pErr := pkPtr.GetRaw(oldDoc)
		if pErr != nil || !found {
			return nil, errors.New("vibedb: matched permanent row missing primary key")
		}
		pkScalar, sErr := rawValueToGoScalar(pkRaw)
		if sErr != nil {
			return nil, sErr
		}
		pkVals = append(pkVals, pkScalar)
		if returning != nil {
			retDocs = append(retDocs, append([]byte(nil), oldDoc...))
		}
	}
	if len(pkVals) == 0 {
		if returning != nil && returned != nil {
			c.pointDocs.Reset()
			rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
			if err != nil {
				return nil, err
			}
			*returned = rc
		}
		return result{affected: 0}, nil
	}
	var sb strings.Builder
	sb.WriteString("DELETE FROM ")
	sb.WriteString(quoteSQLIdent(tree.Table))
	sb.WriteString(" WHERE ")
	sb.WriteString(quoteSQLIdent(pkCol))
	sb.WriteString(" IN (")
	for i := range pkVals {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('?')
	}
	sb.WriteByte(')')
	delStmt, err := c.prepareContext(ctx, sb.String())
	if err != nil {
		return nil, err
	}
	defer delStmt.Close()
	var res sqldriver.Result
	if c.tx != nil {
		res, err = c.tx.execPreparedMutationContext(ctx, delStmt, pkVals)
	} else {
		res, err = c.execPreparedMutationContext(ctx, delStmt, pkVals)
	}
	if err != nil {
		return nil, err
	}
	if returning != nil {
		c.pointDocs.Reset()
		for _, d := range retDocs {
			if _, err := c.pointDocs.Append(d); err != nil {
				return nil, err
			}
		}
		rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = rc
	}
	return res, nil
}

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

func findSQLReturningClause(sqlText string) int {
	upper := strings.ToUpper(sqlText)
	depth := 0
	inSingle, inDouble := false, false
	for i := 0; i < len(upper); i++ {
		ch := upper[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(upper) && upper[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '"' {
				if i+1 < len(upper) && upper[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && strings.HasPrefix(upper[i:], "RETURNING") {
				prevOK := i == 0 || !isIdentByte(upper[i-1])
				after := i + len("RETURNING")
				nextOK := after >= len(upper) || !isIdentByte(upper[after])
				if prevOK && nextOK {
					return i
				}
			}
		}
	}
	return -1
}

func isIdentByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

// --- Standalone In-Memory Temp Session (for cluster gateway) -----------------

// NewTempSession creates an isolated, purely in-memory Session for
// session-scoped temporary tables with zero disk, lock-file, or Raft overhead.
func NewTempSession() *Session {
	cn := &conn{
		exec: query.Exec{Options: query.ExecOptions{
			Workers: driverQueryWorkers,
		}},
	}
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

// TempTableInfo returns catalog introspection metadata for one session
// temporary table.
func (s *Session) TempTableInfo(name string) (TableInfo, bool) {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return TableInfo{}, false
	}
	tbl, bare, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return TableInfo{}, false
	}
	return tableInfoFromMeta(bare, tbl.meta), true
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

// tempReadSnapshot reuses one immutable catalog cut across scans on the
// single-consumer memory connection. Writes, rollback of changes and ON COMMIT actions discard
// the cut. File-backed relations can change concurrently and always rebuild.
func (c *conn) tempReadSnapshot(ctx context.Context, deps []physicalDependency) (store.DatabaseSnapshot, error) {
	if c.memory != nil {
		if len(deps) == 0 {
			return store.DatabaseSnapshot{}, nil
		}
		hit := true
		for _, dep := range deps {
			if _, ok := c.temps.readSnapshot.Table(dep.name); !ok {
				hit = false
				break
			}
		}
		if hit {
			return c.temps.readSnapshot, nil
		}
		c.temps.readSnapshot = store.DatabaseSnapshot{}
	}
	db, err := c.buildMixedStoreDB(ctx, deps, "")
	if err != nil {
		return store.DatabaseSnapshot{}, err
	}
	snap := db.Snapshot()
	if c.memory != nil && c.temps.smallReadSet(deps) {
		c.temps.readSnapshot = snap
	}
	return snap, nil
}

// Limit retained input independently of the size of the user's database.
// Large queries release their materialized catalog after execution.
func (tc *tempCatalog) smallReadSet(deps []physicalDependency) bool {
	if len(deps) > 16 {
		return false
	}
	rows, bytesLeft := 4096, 256<<10
	for _, dep := range deps {
		tbl, _, _ := tc.lookup(dep.name)
		// Installed extensions change only through catalog writes. The
		// available registry, in contrast, can change outside this session.
		if tbl == nil && canonicalVirtualCatalogTable(dep.name) == "pg_extension" {
			continue
		}
		if tbl == nil || tbl.rows.count > rows {
			return false
		}
		rows -= tbl.rows.count
		for k, v := range tbl.rows.all {
			bytesLeft -= len(k) + len(v)
			if bytesLeft < 0 {
				return false
			}
		}
	}
	return true
}

// A small OPEN can execute directly against the connection's transient
// segment. Avoid building a database snapshot or opening merge runs for
// a single input page. The portal copies its rows before the next query.
func (s *stmt) openSmallPage(ctx context.Context, args []any, m *memoryRows, open *procedureCall) (*rows, error) {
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
