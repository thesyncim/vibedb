package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/sequence"
	"github.com/thesyncim/vibemem/memlife"
)

type txDDLBaseTable struct {
	existed     bool
	incarnation *table
	schemaRev   uint64
}

// txDDLBaseSeq is what the transaction read of a sequence it changes: its
// state is what the first ALTER started from.
type txDDLBaseSeq struct {
	existed bool
	altered bool
	version uint64
	state   sequence.State
}

type txShadowTableMeta struct {
	originName  string
	altered     bool
	truncated   bool
	renamedFrom string
	droppedCols []string
}

// ddlRecordMap stores per-object DDL state in a lazy pointer-free byte-keyed
// index paired with a contiguous value slice, avoiding eager map allocations
// and parallel string-keyed maps.
type ddlRecordMap[R any] struct {
	idx  *bytemap.Table[uint32]
	rows []R
}

func (m *ddlRecordMap[R]) reset() {
	if m == nil {
		return
	}
	if cap(m.rows) > 64 {
		m.rows = nil
		m.idx = nil
		return
	}
	if len(m.rows) > 0 {
		clear(m.rows)
		m.rows = m.rows[:0]
	}
	if m.idx != nil {
		if m.idx.SlotCount() > 128 || m.idx.ArenaBytes() > 64<<10 {
			m.idx = nil
		} else {
			m.idx.Reset()
		}
	}
}

func (m *ddlRecordMap[R]) get(name string) (*R, bool) {
	if m == nil || m.idx == nil {
		return nil, false
	}
	i, ok := m.idx.GetString(name)
	if !ok {
		return nil, false
	}
	return &m.rows[i], true
}

func (m *ddlRecordMap[R]) getOrAdd(name string) *R {
	if m.idx == nil {
		m.idx = bytemap.NewTable[uint32](4)
	}
	if i, ok := m.idx.GetString(name); ok {
		return &m.rows[i]
	}
	i := uint32(len(m.rows))
	var zero R
	m.rows = append(m.rows, zero)
	m.idx.PutString(name, i)
	return &m.rows[i]
}

func (m *ddlRecordMap[R]) clone() ddlRecordMap[R] {
	if m.idx == nil || m.idx.Len() == 0 {
		return ddlRecordMap[R]{}
	}
	out := ddlRecordMap[R]{
		idx:  bytemap.NewTable[uint32](m.idx.Len()),
		rows: slices.Clone(m.rows),
	}
	m.idx.Iterate(func(key []byte, val uint32) bool {
		out.idx.Put(key, val)
		return true
	})
	return out
}

func (m *ddlRecordMap[R]) each(fn func(key []byte, rec *R) bool) {
	if m == nil || m.idx == nil {
		return
	}
	m.idx.Iterate(func(key []byte, val uint32) bool {
		return fn(key, &m.rows[val])
	})
}

func (m *ddlRecordMap[R]) any(pred func(*R) bool) bool {
	if m == nil {
		return false
	}
	for i := range m.rows {
		if pred(&m.rows[i]) {
			return true
		}
	}
	return false
}

const (
	ddlTableHasBase uint8 = 1 << iota
	ddlTableHasInfo
	ddlTableDropped
	ddlTableDroppedOrig
	ddlTableDroppedCascade
)

type ddlTableRecord struct {
	flags uint8
	base  txDDLBaseTable
	info  txShadowTableMeta
}

const (
	ddlMetaHasBase uint8 = 1 << iota
	ddlMetaCreated
	ddlMetaDropped
)

type ddlMetaRecord[T any] struct {
	flags uint8
	base  *T
}

const (
	ddlViewHasBase = ddlMetaHasBase
	ddlViewCreated = ddlMetaCreated
	ddlViewDropped = ddlMetaDropped
)

type ddlViewRecord = ddlMetaRecord[viewMeta]

const (
	ddlGraphHasBase = ddlMetaHasBase
	ddlGraphCreated = ddlMetaCreated
	ddlGraphDropped = ddlMetaDropped
)

type ddlPropGraphRecord = ddlMetaRecord[propertyGraphMeta]

const (
	ddlSeqHasBase uint8 = 1 << iota
	ddlSeqDropped
)

type ddlSeqRecord struct {
	flags  uint8
	base   txDDLBaseSeq
	shadow *localSequence
}

type txDDLState struct {
	opCount int

	tables ddlRecordMap[ddlTableRecord]
	views  ddlRecordMap[ddlViewRecord]
	graphs ddlRecordMap[ddlPropGraphRecord]
	// seqs.shadow holds created/altered sequences and those whose owning column
	// was renamed, which share the live sequence.
	seqs ddlRecordMap[ddlSeqRecord]

	viewsCloned          bool
	propertyGraphsCloned bool

	retainedSnapshots []*durable.Snapshot
}

var txDDLStatePool = memlife.NewPool[txDDLState](nil, (*txDDLState).resetForPool)

func newTxDDLState() *txDDLState {
	return txDDLStatePool.Get()
}

func (ddl *txDDLState) resetForPool() bool {
	ddl.opCount = 0
	ddl.tables.reset()
	ddl.views.reset()
	ddl.graphs.reset()
	ddl.seqs.reset()
	ddl.viewsCloned = false
	ddl.propertyGraphsCloned = false
	ddl.retainedSnapshots = memlife.ResetSlice(ddl.retainedSnapshots, 16)
	return true
}

func (ddl *txDDLState) release() {
	txDDLStatePool.Put(ddl)
}

func (ddl *txDDLState) tableInfo(name string) (txShadowTableMeta, bool) {
	if ddl == nil {
		return txShadowTableMeta{}, false
	}
	rec, ok := ddl.tables.get(name)
	if !ok || rec.flags&ddlTableHasInfo == 0 {
		return txShadowTableMeta{}, false
	}
	return rec.info, true
}

func (ddl *txDDLState) setTableInfo(name string, info txShadowTableMeta) {
	rec := ddl.tables.getOrAdd(name)
	rec.flags |= ddlTableHasInfo
	rec.info = info
}

func (ddl *txDDLState) tableInfoOrOrigin(name string) txShadowTableMeta {
	if info, ok := ddl.tableInfo(name); ok {
		return info
	}
	return txShadowTableMeta{originName: name}
}

func (ddl *txDDLState) markTableAltered(name string) {
	info := ddl.tableInfoOrOrigin(name)
	info.altered = true
	ddl.setTableInfo(name, info)
}

func isTxDDLKind(kind query.DMLKind) bool {
	switch kind {
	case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
		query.DDLTruncate, query.DDLDropIndex:
		return true
	default:
		return false
	}
}

func (ddl *txDDLState) markTableDropped(name string) {
	rec := ddl.tables.getOrAdd(name)
	rec.flags &^= ddlTableHasInfo
	rec.flags |= ddlTableDropped
	rec.info = txShadowTableMeta{}
}

func (ddl *txDDLState) unmarkTableDropped(name string) {
	if rec, ok := ddl.tables.get(name); ok {
		rec.flags &^= ddlTableDropped
	}
}

func (ddl *txDDLState) isTableDropped(name string) bool {
	if ddl == nil {
		return false
	}
	rec, ok := ddl.tables.get(name)
	return ok && rec.flags&ddlTableDropped != 0
}

func (ddl *txDDLState) markMetaCreated(recFlags *uint8) {
	*recFlags |= ddlMetaCreated
	*recFlags &^= ddlMetaDropped
}

func (ddl *txDDLState) markMetaDropped(recFlags *uint8) {
	*recFlags &^= ddlMetaCreated
	*recFlags |= ddlMetaDropped
}

func (ddl *txDDLState) markViewCreated(name string) {
	ddl.markMetaCreated(&ddl.views.getOrAdd(name).flags)
}

func (ddl *txDDLState) markViewDropped(name string) {
	ddl.markMetaDropped(&ddl.views.getOrAdd(name).flags)
}

func (ddl *txDDLState) viewChanged(name string) bool {
	if ddl == nil {
		return false
	}
	rec, ok := ddl.views.get(name)
	return ok && rec.flags&(ddlViewCreated|ddlViewDropped) != 0
}

func (ddl *txDDLState) markGraphCreated(name string) {
	ddl.markMetaCreated(&ddl.graphs.getOrAdd(name).flags)
}

func (ddl *txDDLState) markGraphDropped(name string) {
	ddl.markMetaDropped(&ddl.graphs.getOrAdd(name).flags)
}

func (ddl *txDDLState) shadowSequence(name string) *localSequence {
	if ddl == nil {
		return nil
	}
	rec, ok := ddl.seqs.get(name)
	if !ok {
		return nil
	}
	return rec.shadow
}

func (ddl *txDDLState) isSequenceDropped(name string) bool {
	if ddl == nil {
		return false
	}
	rec, ok := ddl.seqs.get(name)
	return ok && rec.flags&ddlSeqDropped != 0
}

func (t *tx) hasPendingDDL() bool {
	return t != nil && t.ddl != nil && t.ddl.opCount > 0
}

func (t *tx) ensureDDLState() *txDDLState {
	if t.ddl == nil {
		t.ddl = newTxDDLState()
	}
	return t.ddl
}

func (t *tx) isDroppedTable(name string) bool {
	return t != nil && t.ddl != nil && t.ddl.isTableDropped(name)
}

func (t *tx) isShadowManagedTable(name string) bool {
	if t == nil || t.ddl == nil {
		return false
	}
	_, ok := t.ddl.tableInfo(name)
	return ok
}

func (t *tx) shadowTableLocal(name string) (*table, bool, bool) {
	if t == nil {
		return nil, false, false
	}
	if t.ddl != nil {
		if t.ddl.isTableDropped(name) {
			return nil, false, false
		}
		if st := t.tables.get(name); st != nil && st.incarnation != nil {
			return st.incarnation, true, false
		}
	}
	if layout, exists := t.tableLayoutAtBegin(name); exists && layout.incarnation != nil {
		return layout.incarnation, true, false
	}
	return nil, false, t.conn != nil && t.conn.db != nil
}

func (t *tx) shadowTableLocked(name string) (*table, bool) {
	if tbl, ok, needDB := t.shadowTableLocal(name); !needDB {
		return tbl, ok
	}
	return t.conn.db.tables.find(name)
}

func (t *tx) shadowTableExists(name string) bool {
	if _, ok, needDB := t.shadowTableLocal(name); !needDB {
		return ok
	}
	t.conn.db.mu.RLock()
	_, ok := t.conn.db.tables.find(name)
	t.conn.db.mu.RUnlock()
	return ok
}

func (t *tx) ensureViewsClonedLocked() {
	ddl := t.ensureDDLState()
	if ddl.viewsCloned {
		return
	}
	t.views = t.views.clone()
	if t.views == nil {
		t.views = newNameTable[*viewMeta](0)
	}
	ddl.viewsCloned = true
}

// effectiveTableLocked returns the table currently visible under name inside t.
// Caller must hold t.conn.db.mu.RLock() (or Lock).
func (t *tx) effectiveTableLocked(name string) (*table, bool) {
	if t == nil {
		return nil, false
	}
	if st := t.tables.get(name); st != nil && st.incarnation != nil {
		return st.incarnation, true
	}
	if t.ddl != nil && t.ddl.isTableDropped(name) {
		return nil, false
	}
	if t.layoutEpoch != nil {
		if layout, ok := t.layoutEpoch.tableLayout(name); ok && layout.incarnation != nil {
			return layout.incarnation, true
		}
		return nil, false
	}
	if t.conn != nil && t.conn.db != nil {
		tbl := t.conn.db.tables.get(name)
		return tbl, tbl != nil
	}
	return nil, false
}

// forEachEffectiveTableLocked invokes fn for each table currently visible
// inside t without allocating an intermediate map. Callers must not mutate
// t.tables or t.ddl.tables during iteration.
// Caller must hold t.conn.db.mu.RLock() (or Lock).
func (t *tx) forEachEffectiveTableLocked(fn func(name string, tbl *table) bool) {
	if t == nil {
		return
	}
	visitBase := func(name string, tbl *table) bool {
		if tbl == nil || (t.ddl != nil && t.ddl.isTableDropped(name)) {
			return true
		}
		if st := t.tables.get(name); st != nil && st.incarnation != nil {
			return true
		}
		return fn(name, tbl)
	}
	if t.layoutEpoch != nil {
		for i := range t.layoutEpoch.tables {
			layout := &t.layoutEpoch.tables[i]
			if !visitBase(layout.name, layout.incarnation) {
				return
			}
		}
	} else if t.conn != nil && t.conn.db != nil {
		for name, tbl := range t.conn.db.tables.all {
			if !visitBase(name, tbl) {
				return
			}
		}
	}
	for name, st := range t.tables.all {
		if st == nil || st.incarnation == nil {
			continue
		}
		if !fn(name, st.incarnation) {
			return
		}
	}
}

func (t *tx) effectiveTableCountLocked() int {
	count := 0
	t.forEachEffectiveTableLocked(func(string, *table) bool {
		count++
		return true
	})
	return count
}

// effectiveTablesLocked builds a map of all tables currently visible inside t.
// Caller must hold t.conn.db.mu.RLock() (or Lock).
func (t *tx) effectiveTablesLocked() *nameTable[*table] {
	db := t.conn.db
	out := newNameTable[*table](db.tables.len() + t.tables.len())
	t.forEachEffectiveTableLocked(func(name string, tbl *table) bool {
		out.set(name, tbl)
		return true
	})
	return out
}

func (t *tx) effectiveSequenceExistsLocked(name string) bool {
	if t.ddl != nil {
		if rec, ok := t.ddl.seqs.get(name); ok {
			if rec.flags&ddlSeqDropped != 0 {
				return false
			}
			if rec.shadow != nil {
				return true
			}
		}
	}
	_, ok := t.conn.db.catalog.Sequences.find(name)
	return ok
}
