package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type txDDLBaseTable struct {
	existed     bool
	incarnation *table
	schemaRev   uint64
}

type txDDLBaseSeq struct {
	existed    bool
	generation uint64
}

type txShadowTableMeta struct {
	originName         string
	altered            bool
	truncated          bool
	recomputeGenerated bool
	renamedFrom        string
}

type txDDLState struct {
	opCount int

	baseTables         map[string]txDDLBaseTable
	baseViews          map[string]*viewMeta
	basePropertyGraphs map[string]*propertyGraphMeta
	baseSequences      map[string]txDDLBaseSeq

	tableInfo        map[string]txShadowTableMeta
	droppedTables    map[string]bool
	droppedOrigNames map[string]bool
	droppedCascade   map[string]bool

	viewsCloned  bool
	createdViews map[string]bool
	droppedViews map[string]bool

	propertyGraphsCloned  bool
	createdPropertyGraphs map[string]bool
	droppedPropertyGraphs map[string]bool

	shadowSequences  map[string]*runtimeSequence
	droppedSequences map[string]bool
	createdSequences map[string]bool
	restartedSeqs    map[string]bool

	retainedSnapshots []*durable.Snapshot
}

type txTableDDLSnapshot struct {
	incarnation       *table
	snapshot          *durable.Snapshot
	writes            txWriteSet
	primaryKey        string
	primary           vibejson.CompiledPointer
	schema            *store.Schema
	uniqueIndexes     []indexMeta
	limits            durable.Options
	conflicts         *txConflictClock
	conflictRevision  uint64
	statementRevision uint64
	stagedBytes       int
	highWaterKeys     int
	highWaterBytes    int
	truncated         bool
}

type txSeqDDLSnapshot struct {
	meta      sequenceMeta
	curValue  int64
	curCalled bool
	dropped   bool
}

type txSavepointDDLBackup struct {
	opCount int

	baseTables         map[string]txDDLBaseTable
	baseViews          map[string]*viewMeta
	basePropertyGraphs map[string]*propertyGraphMeta
	baseSequences      map[string]txDDLBaseSeq

	tableInfo        map[string]txShadowTableMeta
	droppedTables    map[string]bool
	droppedOrigNames map[string]bool
	droppedCascade   map[string]bool

	viewsCloned  bool
	views        map[string]*viewMeta
	createdViews map[string]bool
	droppedViews map[string]bool

	propertyGraphsCloned  bool
	propertyGraphs        map[string]*propertyGraphMeta
	createdPropertyGraphs map[string]bool
	droppedPropertyGraphs map[string]bool

	shadowSequences  map[string]txSeqDDLSnapshot
	droppedSequences map[string]bool
	createdSequences map[string]bool
	restartedSeqs    map[string]bool

	tables map[string]*txTableDDLSnapshot
}

func newTxDDLState() *txDDLState {
	return &txDDLState{
		baseTables:            make(map[string]txDDLBaseTable),
		baseViews:             make(map[string]*viewMeta),
		basePropertyGraphs:    make(map[string]*propertyGraphMeta),
		baseSequences:         make(map[string]txDDLBaseSeq),
		tableInfo:             make(map[string]txShadowTableMeta),
		droppedTables:         make(map[string]bool),
		droppedOrigNames:      make(map[string]bool),
		droppedCascade:        make(map[string]bool),
		createdViews:          make(map[string]bool),
		droppedViews:          make(map[string]bool),
		createdPropertyGraphs: make(map[string]bool),
		droppedPropertyGraphs: make(map[string]bool),
		shadowSequences:       make(map[string]*runtimeSequence),
		droppedSequences:      make(map[string]bool),
		createdSequences:      make(map[string]bool),
		restartedSeqs:         make(map[string]bool),
	}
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
	return t != nil && t.ddl != nil && t.ddl.droppedTables[name]
}

func (t *tx) isShadowManagedTable(name string) bool {
	if t == nil || t.ddl == nil {
		return false
	}
	_, ok := t.ddl.tableInfo[name]
	return ok
}

func (t *tx) isCreatedTable(name string) bool {
	if t == nil || t.ddl == nil {
		return false
	}
	info, ok := t.ddl.tableInfo[name]
	return ok && info.originName == ""
}

func (t *tx) shadowTableLocked(name string) (*table, bool) {
	if t == nil {
		return nil, false
	}
	if t.ddl != nil {
		if t.ddl.droppedTables[name] {
			return nil, false
		}
		if st := t.tables[name]; st != nil && st.incarnation != nil {
			return st.incarnation, true
		}
	}
	if layout, exists := t.tableLayoutAtBegin(name); exists && layout.incarnation != nil {
		return layout.incarnation, true
	}
	if t.conn != nil && t.conn.db != nil {
		tbl, ok := t.conn.db.tables[name]
		return tbl, ok
	}
	return nil, false
}

func (t *tx) shadowTableExists(name string) bool {
	if t == nil {
		return false
	}
	if t.ddl != nil {
		if t.ddl.droppedTables[name] {
			return false
		}
		if st := t.tables[name]; st != nil && st.incarnation != nil {
			return true
		}
	}
	if _, exists := t.tableLayoutAtBegin(name); exists {
		return true
	}
	if t.conn != nil && t.conn.db != nil {
		t.conn.db.mu.RLock()
		_, ok := t.conn.db.tables[name]
		t.conn.db.mu.RUnlock()
		return ok
	}
	return false
}

// effectiveTablesLocked builds a map of all tables currently visible inside t.
// Caller must hold t.conn.db.mu.RLock() (or Lock).
func (t *tx) effectiveTablesLocked() map[string]*table {
	db := t.conn.db
	out := make(map[string]*table, len(db.tables)+len(t.tables))
	if t.layoutEpoch != nil {
		for name, layout := range t.layoutEpoch.tables {
			if layout.incarnation != nil {
				out[name] = layout.incarnation
			}
		}
	} else {
		for name, tbl := range db.tables {
			out[name] = tbl
		}
	}
	if t.ddl != nil {
		for name := range t.ddl.droppedTables {
			delete(out, name)
		}
	}
	for name, st := range t.tables {
		if st != nil && st.incarnation != nil {
			out[name] = st.incarnation
		}
	}
	return out
}

func (t *tx) effectiveSequenceExistsLocked(name string) bool {
	if t.ddl != nil {
		if t.ddl.droppedSequences[name] {
			return false
		}
		if _, ok := t.ddl.shadowSequences[name]; ok {
			return true
		}
	}
	_, ok := t.conn.db.catalog.Sequences[name]
	return ok
}

func (t *tx) recordBaseTableLocked(name string) {
	ddl := t.ensureDDLState()
	if _, recorded := ddl.baseTables[name]; recorded {
		return
	}
	if t.layoutEpoch != nil {
		if layout, ok := t.layoutEpoch.tables[name]; ok && layout.incarnation != nil {
			ddl.baseTables[name] = txDDLBaseTable{
				existed:     true,
				incarnation: layout.incarnation,
				schemaRev:   layout.schemaRev,
			}
			return
		}
	}
	if tbl, ok := t.conn.db.tables[name]; ok && tbl != nil {
		ddl.baseTables[name] = txDDLBaseTable{
			existed:     true,
			incarnation: tbl,
			schemaRev:   tbl.schemaRev,
		}
		return
	}
	ddl.baseTables[name] = txDDLBaseTable{existed: false}
}

func (t *tx) recordBaseViewLocked(name string) {
	ddl := t.ensureDDLState()
	if _, recorded := ddl.baseViews[name]; recorded {
		return
	}
	if t.layoutEpoch != nil {
		ddl.baseViews[name] = t.layoutEpoch.views[name]
		return
	}
	ddl.baseViews[name] = t.conn.db.catalog.Views[name]
}

func (t *tx) recordBaseSequenceLocked(name string) {
	ddl := t.ensureDDLState()
	if _, recorded := ddl.baseSequences[name]; recorded {
		return
	}
	if sm, ok := t.conn.db.catalog.Sequences[name]; ok && sm != nil {
		ddl.baseSequences[name] = txDDLBaseSeq{existed: true, generation: sm.Generation}
		return
	}
	ddl.baseSequences[name] = txDDLBaseSeq{existed: false}
}

// ensureShadowTableMaterializedLocked ensures an existing table is loaded into
// t.tables[name] with its committed snapshot so DDL + DML operate on one
// coherent transaction state. Caller holds d.mu.RLock().
func (t *tx) ensureShadowTableMaterializedLocked(ctx context.Context, name string) (*txTable, error) {
	if t.isDroppedTable(name) {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if state := t.tables[name]; state != nil {
		return state, nil
	}
	layout, exists := t.tableLayoutAtBegin(name)
	if !exists || layout.incarnation == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	// Verify the live table matches our begin incarnation before snapshotting.
	live := t.conn.db.tables[name]
	if live == nil || live != layout.incarnation {
		return nil, fmt.Errorf("%w: table %q was modified concurrently", ErrTransactionConflict, name)
	}
	if t.tables == nil {
		t.tables = make(map[string]*txTable)
	}
	state, err := newTransactionTableState(name, layout, true)
	if err != nil {
		return nil, err
	}
	if layout.incarnation.collection != nil {
		snap, snapErr := layout.incarnation.collection.Snapshot()
		if snapErr != nil {
			return nil, snapErr
		}
		state.snapshot = snap
	}
	if !t.readOnly {
		state.conflicts = &layout.incarnation.conflicts
		state.conflictRevision = state.conflicts.begin()
		state.statementRevision = state.conflictRevision
	}
	t.tables[name] = state
	t.attachTableToSavepoints(state)
	return state, nil
}

// prepareSavepointsForDDL ensures every existing savepoint frame taken before
// this DDL captures the exact transaction state at that savepoint mark, even if
// the savepoint was created before any DDL had occurred in the transaction.
func (t *tx) prepareSavepointsForDDL() error {
	if len(t.savepoints) == 0 {
		return nil
	}
	if err := t.ddlSavepointBackupAllowed(); err != nil {
		return err
	}
	for i := range t.savepoints {
		if t.savepoints[i].ddlBackup != nil {
			continue
		}
		t.savepoints[i].ddlBackup = t.capturePreDDLSavepointFromMark(&t.savepoints[i])
	}
	return nil
}

// ddlSavepointBackupAllowed refuses a DDL savepoint backup once any table's
// write set has spilled to disk: the backup is a deep heap copy of every
// write set and would undo the spill.
func (t *tx) ddlSavepointBackupAllowed() error {
	for _, state := range t.tables {
		if state != nil && state.writes.spill != nil {
			return errSpilledWriteSetClone
		}
	}
	return nil
}

func (t *tx) capturePreDDLSavepointFromMark(frame *savepointFrame) *txSavepointDDLBackup {
	backup := &txSavepointDDLBackup{
		opCount:               0,
		baseTables:            make(map[string]txDDLBaseTable),
		baseViews:             make(map[string]*viewMeta),
		basePropertyGraphs:    make(map[string]*propertyGraphMeta),
		baseSequences:         make(map[string]txDDLBaseSeq),
		tableInfo:             make(map[string]txShadowTableMeta),
		droppedTables:         make(map[string]bool),
		droppedOrigNames:      make(map[string]bool),
		droppedCascade:        make(map[string]bool),
		views:                 cloneViewMetaMap(t.views),
		createdViews:          make(map[string]bool),
		droppedViews:          make(map[string]bool),
		propertyGraphs:        cloneMap(t.propertyGraphs),
		createdPropertyGraphs: make(map[string]bool),
		droppedPropertyGraphs: make(map[string]bool),
		shadowSequences:       make(map[string]txSeqDDLSnapshot),
		droppedSequences:      make(map[string]bool),
		createdSequences:      make(map[string]bool),
		restartedSeqs:         make(map[string]bool),
		tables:                make(map[string]*txTableDDLSnapshot, len(t.tables)),
	}
	for name, state := range t.tables {
		if state == nil {
			continue
		}
		snap := cloneTxTableForDDLSavepoint(state)
		if mark := frame.tables[name]; mark != nil {
			// Rewind cloned pending/order back to the exact state at frame.
			snap.writes.truncate(mark.orderLen, nil)
			for key, prev := range mark.undo {
				if prev == nil {
					continue
				}
				if entry, ok := snap.writes.entry(key); ok {
					entry.existed = prev.existed
					entry.remove = prev.remove
					entry.conflictRevision = prev.conflictRevision
					if prev.remove {
						entry.bytes = nil
					} else {
						entry.bytes = append([]byte(nil), prev.document()...)
					}
				}
			}
			snap.stagedBytes = mark.stagedBytes
		}
		backup.tables[name] = snap
	}
	return backup
}

func (t *tx) captureDDLSavepoint() *txSavepointDDLBackup {
	ddl := t.ddl
	backup := &txSavepointDDLBackup{
		views:          cloneViewMetaMap(t.views),
		propertyGraphs: cloneMap(t.propertyGraphs),
		tables:         make(map[string]*txTableDDLSnapshot, len(t.tables)),
	}
	if ddl != nil {
		backup.opCount = ddl.opCount
		backup.baseTables = cloneMap(ddl.baseTables)
		backup.baseViews = cloneMap(ddl.baseViews)
		backup.basePropertyGraphs = cloneMap(ddl.basePropertyGraphs)
		backup.baseSequences = cloneMap(ddl.baseSequences)
		backup.tableInfo = cloneMap(ddl.tableInfo)
		backup.droppedTables = cloneMap(ddl.droppedTables)
		backup.droppedOrigNames = cloneMap(ddl.droppedOrigNames)
		backup.droppedCascade = cloneMap(ddl.droppedCascade)
		backup.viewsCloned = ddl.viewsCloned
		backup.createdViews = cloneMap(ddl.createdViews)
		backup.droppedViews = cloneMap(ddl.droppedViews)
		backup.propertyGraphsCloned = ddl.propertyGraphsCloned
		backup.createdPropertyGraphs = cloneMap(ddl.createdPropertyGraphs)
		backup.droppedPropertyGraphs = cloneMap(ddl.droppedPropertyGraphs)
		backup.droppedSequences = cloneMap(ddl.droppedSequences)
		backup.createdSequences = cloneMap(ddl.createdSequences)
		backup.restartedSeqs = cloneMap(ddl.restartedSeqs)
		backup.shadowSequences = make(map[string]txSeqDDLSnapshot, len(ddl.shadowSequences))
		for name, rt := range ddl.shadowSequences {
			if rt == nil {
				continue
			}
			rt.mu.Lock()
			backup.shadowSequences[name] = txSeqDDLSnapshot{
				meta:      rt.meta,
				curValue:  rt.curValue,
				curCalled: rt.curCalled,
				dropped:   rt.dropped,
			}
			rt.mu.Unlock()
		}
	} else {
		backup.baseTables = make(map[string]txDDLBaseTable)
		backup.baseViews = make(map[string]*viewMeta)
		backup.basePropertyGraphs = make(map[string]*propertyGraphMeta)
		backup.baseSequences = make(map[string]txDDLBaseSeq)
		backup.tableInfo = make(map[string]txShadowTableMeta)
		backup.droppedTables = make(map[string]bool)
		backup.droppedOrigNames = make(map[string]bool)
		backup.droppedCascade = make(map[string]bool)
		backup.createdViews = make(map[string]bool)
		backup.droppedViews = make(map[string]bool)
		backup.createdPropertyGraphs = make(map[string]bool)
		backup.droppedPropertyGraphs = make(map[string]bool)
		backup.shadowSequences = make(map[string]txSeqDDLSnapshot)
		backup.droppedSequences = make(map[string]bool)
		backup.createdSequences = make(map[string]bool)
		backup.restartedSeqs = make(map[string]bool)
	}
	for name, state := range t.tables {
		if state == nil {
			continue
		}
		backup.tables[name] = cloneTxTableForDDLSavepoint(state)
	}
	return backup
}

func (t *tx) restoreDDLSavepoint(backup *txSavepointDDLBackup) {
	if backup == nil {
		return
	}
	// Preserve any retainedSnapshots already held on t.ddl so every durable
	// snapshot gets closed exactly once at tx finish.
	var retained []*durable.Snapshot
	if t.ddl != nil {
		retained = t.ddl.retainedSnapshots
	}
	for _, st := range t.tables {
		if st != nil && st.snapshot != nil {
			retained = appendUniqueSnapshot(retained, st.snapshot)
		}
	}

	ddl := &txDDLState{
		opCount:               backup.opCount,
		baseTables:            cloneMap(backup.baseTables),
		baseViews:             cloneMap(backup.baseViews),
		basePropertyGraphs:    cloneMap(backup.basePropertyGraphs),
		baseSequences:         cloneMap(backup.baseSequences),
		tableInfo:             cloneMap(backup.tableInfo),
		droppedTables:         cloneMap(backup.droppedTables),
		droppedOrigNames:      cloneMap(backup.droppedOrigNames),
		droppedCascade:        cloneMap(backup.droppedCascade),
		viewsCloned:           backup.viewsCloned,
		createdViews:          cloneMap(backup.createdViews),
		droppedViews:          cloneMap(backup.droppedViews),
		propertyGraphsCloned:  backup.propertyGraphsCloned,
		createdPropertyGraphs: cloneMap(backup.createdPropertyGraphs),
		droppedPropertyGraphs: cloneMap(backup.droppedPropertyGraphs),
		shadowSequences:       make(map[string]*runtimeSequence, len(backup.shadowSequences)),
		droppedSequences:      cloneMap(backup.droppedSequences),
		createdSequences:      cloneMap(backup.createdSequences),
		restartedSeqs:         cloneMap(backup.restartedSeqs),
		retainedSnapshots:     retained,
	}
	for name, sq := range backup.shadowSequences {
		ddl.shadowSequences[name] = &runtimeSequence{
			name:      name,
			meta:      sq.meta,
			curValue:  sq.curValue,
			curCalled: sq.curCalled,
			dropped:   sq.dropped,
		}
	}
	t.ddl = ddl
	t.views = cloneViewMetaMap(backup.views)
	t.propertyGraphs = cloneMap(backup.propertyGraphs)

	restoredTables := make(map[string]*txTable, len(backup.tables))
	for name, snap := range backup.tables {
		st := &txTable{
			name:              name,
			incarnation:       cloneShadowTable(snap.incarnation),
			snapshot:          snap.snapshot,
			writes:            snap.writes.cloneHeap(),
			primaryKey:        snap.primaryKey,
			primary:           snap.primary,
			schema:            snap.schema,
			uniqueIndexes:     cloneIndexMeta(snap.uniqueIndexes),
			limits:            snap.limits,
			conflicts:         snap.conflicts,
			conflictRevision:  snap.conflictRevision,
			statementRevision: snap.statementRevision,
			stagedBytes:       snap.stagedBytes,
			highWaterKeys:     snap.highWaterKeys,
			highWaterBytes:    snap.highWaterBytes,
			truncated:         snap.truncated,
		}
		st.overlaySource = query.NewFileOverlaySource(st)
		restoredTables[name] = st
	}
	t.tables = restoredTables
}

func cloneTxTableForDDLSavepoint(state *txTable) *txTableDDLSnapshot {
	snap := &txTableDDLSnapshot{
		incarnation:       cloneShadowTable(state.incarnation),
		snapshot:          state.snapshot,
		writes:            state.writes.cloneHeap(),
		primaryKey:        state.primaryKey,
		primary:           state.primary,
		schema:            state.schema,
		uniqueIndexes:     cloneIndexMeta(state.uniqueIndexes),
		limits:            state.limits,
		conflicts:         state.conflicts,
		conflictRevision:  state.conflictRevision,
		statementRevision: state.statementRevision,
		stagedBytes:       state.stagedBytes,
		highWaterKeys:     state.highWaterKeys,
		highWaterBytes:    state.highWaterBytes,
		truncated:         state.truncated,
	}
	return snap
}

func cloneShadowTable(src *table) *table {
	if src == nil {
		return nil
	}
	dst := &table{
		meta:           cloneTableMeta(src.meta),
		schema:         src.schema,
		primary:        src.primary,
		primaries:      slices.Clone(src.primaries),
		columnarCols:   slices.Clone(src.columnarCols),
		columnarSchema: src.columnarSchema,
		schemaRev:      src.schemaRev,
	}
	return dst
}

func cloneViewMetaMap(src map[string]*viewMeta) map[string]*viewMeta {
	if src == nil {
		return nil
	}
	dst := make(map[string]*viewMeta, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneMap[K comparable, V any](src map[K]V) map[K]V {
	dst := make(map[K]V, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func appendUniqueSnapshot(list []*durable.Snapshot, snap *durable.Snapshot) []*durable.Snapshot {
	if snap == nil {
		return list
	}
	for _, existing := range list {
		if existing == snap {
			return list
		}
	}
	return append(list, snap)
}

// --- Transactional DDL Staging Entry Points ---

func (t *tx) execDDLStatement(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch statement.Kind() {
	case query.DDLCreateTable:
		return t.stageCreateTable(ctx, statement)
	case query.DDLDropTable:
		return t.stageDropTable(ctx, statement)
	case query.DDLAlterTable:
		return t.stageAlterTable(ctx, statement)
	case query.DDLCreateIndex:
		return t.stageCreateIndex(ctx, statement)
	case query.DDLDropIndex:
		return t.stageDropIndex(ctx, statement)
	case query.DDLTruncate:
		return t.stageTruncate(ctx, statement)
	default:
		return nil, ErrDDLInTransaction
	}
}

func (t *tx) stageCreateTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerTable()
	if err != nil {
		return nil, err
	}
	if err := validateCatalogTableName(definition.Name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE: %w", err)
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}

	effTables := t.effectiveTablesLocked()
	if _, exists := effTables[definition.Name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.Name)
	}
	if _, exists := t.views[definition.Name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: relation %q is an ordinary view", ErrTableExists, definition.Name)
	}
	if _, exists := t.effectivePropertyGraphsLocked()[definition.Name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.Name)
	}
	if err := checkCatalogTableCount(len(effTables) + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", definition.Name, err)
	}
	if len(definition.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TABLE requires at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}
	var pointers []string
	var primaries []vibejson.CompiledPointer
	var pointer string
	var primary vibejson.CompiledPointer
	if len(definition.PrimaryKey) == 0 {
		pointer = syntheticRowIDPath
		compiled, cpErr := vibejson.CompilePointer(pointer)
		if cpErr != nil {
			return nil, fmt.Errorf("vibedb: compile synthetic primary-key path %q: %w", pointer, cpErr)
		}
		primary = compiled
		pointers = []string{pointer}
		primaries = []vibejson.CompiledPointer{primary}
	} else {
		pkPaths := statement.Tree().CreateTable.PrimaryKey
		pointers = make([]string, len(pkPaths))
		primaries = make([]vibejson.CompiledPointer, len(pkPaths))
		for i, path := range pkPaths {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE TABLE %q primary key: %w", definition.Name, err)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
	}
	if err := d.cluster.validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}

	var uniqueIndexes []indexMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		idxOrdinal := 0
		addUnique := func(paths []string) {
			if len(paths) == 0 || slices.Equal(paths, pointers) {
				return
			}
			idxOrdinal++
			uniqueIndexes = append(uniqueIndexes, indexMeta{
				Name:   fmt.Sprintf("%s_uq_%d", definition.Name, idxOrdinal),
				Paths:  paths,
				Unique: true,
			})
		}
		for _, col := range ct.Columns {
			if col.Unique && col.Path != nil {
				addUnique([]string{string(col.Path.AppendPointer(nil))})
			}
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
	}

	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	addCheck := func(name, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, name)
	}
	var createdSeqs map[string]*sequenceMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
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
							createdSeqs = make(map[string]*sequenceMeta)
						}
						seqName := t.allocateShadowSequenceNameLocked(definition.Name, colName, createdSeqs, effTables)
						var seqOpts sqlast.SequenceOptions
						defaultDT := "BIGINT"
						if col.Serial != sqlast.SerialNone {
							defaultDT = serialDefaultDataType(col.Serial)
						} else if col.IdentityOptions != nil {
							seqOpts = *col.IdentityOptions
						}
						seqMeta, seqErr := buildSequenceMetaFromOptions(
							seqName, seqOpts, defaultDT, definition.Name, colName, 1,
						)
						if seqErr != nil {
							return nil, seqErr
						}
						createdSeqs[seqName] = seqMeta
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
	}
	if !hasNonEmptyString(checkNames) {
		checkNames = nil
	}
	columnar := false
	if ct := statement.Tree().CreateTable; ct != nil && ct.AccessMethod != "" {
		switch ct.AccessMethod {
		case "columnar":
			columnar = true
		case "row", "heap", "document":
		default:
			return nil, fmt.Errorf("vibedb: unsupported table access method %q", ct.AccessMethod)
		}
	}
	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
		CheckNames:  checkNames,
		Columnar:    columnar,
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}
	if ct := statement.Tree().CreateTable; ct != nil {
		fkDefs := collectCreateTableForeignKeys(ct)
		if len(fkDefs) > 0 {
			fks, fkErr := buildShadowForeignKeysMeta(definition.Name, meta, fkDefs, effTables)
			if fkErr != nil {
				return nil, fkErr
			}
			meta.ForeignKeys = fks
		}
	}
	candidate := &table{
		meta: meta, schema: definition.Schema, primary: primary, primaries: tablePrimaries,
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q cannot be represented durably: %w", definition.Name, err)
	}
	limits, err := tableMutationLimits(candidate)
	if err != nil {
		return nil, err
	}

	// All validation succeeded — now mutate tx shadow state cleanly.
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(definition.Name)

	if t.tables == nil {
		t.tables = make(map[string]*txTable)
	}
	state := &txTable{
		name:          definition.Name,
		incarnation:   candidate,
		primaryKey:    meta.PrimaryKey,
		primary:       primary,
		schema:        definition.Schema,
		uniqueIndexes: cloneUniqueIndexMeta(meta.Indexes),
		limits:        limits,
	}
	state.overlaySource = query.NewFileOverlaySource(state)
	t.tables[definition.Name] = state
	t.attachTableToSavepoints(state)

	delete(ddl.droppedTables, definition.Name)
	ddl.tableInfo[definition.Name] = txShadowTableMeta{originName: ""}
	for seqName, seqMeta := range createdSeqs {
		t.recordBaseSequenceLocked(seqName)
		delete(ddl.droppedSequences, seqName)
		ddl.createdSequences[seqName] = true
		ddl.shadowSequences[seqName] = &runtimeSequence{
			name:      seqName,
			meta:      *seqMeta,
			curValue:  seqMeta.Start,
			curCalled: false,
		}
	}
	ddl.opCount++
	return result{}, nil
}

func (t *tx) allocateShadowSequenceNameLocked(
	tableName, colName string,
	pending map[string]*sequenceMeta,
	effTables map[string]*table,
) string {
	base := tableName + "_" + colName + "_seq"
	exists := func(candidate string) bool {
		if t.effectiveSequenceExistsLocked(candidate) {
			return true
		}
		if _, ok := pending[candidate]; ok {
			return true
		}
		if _, ok := effTables[candidate]; ok {
			return true
		}
		if _, ok := t.views[candidate]; ok {
			return true
		}
		return false
	}
	if !exists(base) {
		return base
	}
	for i := 1; ; i++ {
		candidate := base + strconv.Itoa(i)
		if !exists(candidate) {
			return candidate
		}
	}
}

func buildShadowForeignKeysMeta(
	tableName string,
	selfMeta *tableMeta,
	fkDefs []sqlast.ForeignKeyDef,
	effTables map[string]*table,
) ([]foreignKeyMeta, error) {
	result := make([]foreignKeyMeta, 0, len(fkDefs))
	for _, fkDef := range fkDefs {
		fk, err := buildShadowForeignKeyMeta(tableName, selfMeta, fkDef, result, effTables)
		if err != nil {
			return nil, err
		}
		result = append(result, fk)
	}
	return result, nil
}

func buildShadowForeignKeyMeta(
	tableName string,
	selfMeta *tableMeta,
	fkDef sqlast.ForeignKeyDef,
	existing []foreignKeyMeta,
	effTables map[string]*table,
) (foreignKeyMeta, error) {
	if len(fkDef.Columns) == 0 || len(fkDef.Columns) > store.MaxIndexColumns {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key must reference between 1 and %d columns", ErrInvalidForeignKey, store.MaxIndexColumns)
	}
	cols := make([]string, len(fkDef.Columns))
	for i, p := range fkDef.Columns {
		if p == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: invalid foreign key column", ErrInvalidForeignKey)
		}
		cols[i] = string(p.AppendPointer(nil))
	}
	var parentMeta *tableMeta
	if fkDef.RefTable == tableName {
		parentMeta = selfMeta
	} else {
		parentTbl, ok := effTables[fkDef.RefTable]
		if !ok || parentTbl == nil || parentTbl.meta == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: referenced table %q does not exist", ErrTableNotFound, fkDef.RefTable)
		}
		parentMeta = parentTbl.meta
	}
	var refCols []string
	if len(fkDef.RefColumns) > 0 {
		if len(fkDef.RefColumns) != len(cols) {
			return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match referenced columns (%d)", ErrInvalidForeignKey, len(cols), len(fkDef.RefColumns))
		}
		refCols = make([]string, len(fkDef.RefColumns))
		for i, p := range fkDef.RefColumns {
			if p == nil {
				return foreignKeyMeta{}, fmt.Errorf("%w: invalid referenced column", ErrInvalidForeignKey)
			}
			refCols[i] = string(p.AppendPointer(nil))
		}
	} else {
		pkPtrs := tablePrimaryKeyPointers(parentMeta)
		if len(pkPtrs) != len(cols) {
			return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match primary key of %q (%d)", ErrInvalidForeignKey, len(cols), fkDef.RefTable, len(pkPtrs))
		}
		refCols = pkPtrs
	}
	if _, _, _, ok := matchUniqueBacking(parentMeta, refCols); !ok {
		return foreignKeyMeta{}, fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q", ErrInvalidForeignKey, fkDef.RefTable)
	}
	name := fkDef.Name
	if name == "" {
		name = allocateForeignKeyName(tableName, cols, existing)
	}
	return foreignKeyMeta{
		Name:       name,
		Columns:    cols,
		RefTable:   fkDef.RefTable,
		RefColumns: refCols,
		OnDelete:   referentialActionToMeta(fkDef.OnDelete),
		OnUpdate:   referentialActionToMeta(fkDef.OnUpdate),
	}, nil
}

func (t *tx) firstDependentShadowView(name string, isView bool) string {
	return firstDependentView(t.views, name, isView)
}

func firstDependentView(views map[string]*viewMeta, name string, isView bool) string {
	var deps []string
	for candidate, meta := range views {
		if candidate == name || meta == nil {
			continue
		}
		list := meta.TableDependencies
		if isView {
			list = meta.ViewDependencies
		}
		for _, dep := range list {
			if dep == name {
				deps = append(deps, candidate)
				break
			}
		}
	}
	if len(deps) == 0 {
		return ""
	}
	sort.Strings(deps)
	return deps[0]
}

func (t *tx) firstReferencingShadowFK(name string, effTables map[string]*table, excludeSelf bool) (string, string) {
	names := make([]string, 0, len(effTables))
	for tblName := range effTables {
		names = append(names, tblName)
	}
	sort.Strings(names)
	for _, tblName := range names {
		if excludeSelf && tblName == name {
			continue
		}
		tbl := effTables[tblName]
		if tbl == nil || tbl.meta == nil {
			continue
		}
		for _, fk := range tbl.meta.ForeignKeys {
			if fk.RefTable == name {
				return tblName, fk.Name
			}
		}
	}
	return "", ""
}

func (t *tx) stageDropTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropTable
	name := drop.Table
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[name]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	effTables := t.effectiveTablesLocked()
	tbl, exists := effTables[name]
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if tbl.meta.isMaterializedView() {
		return nil, wrongMaterializedViewTableTarget(statement.Tree(), effTables)
	}
	if dep := t.firstDependentShadowView(name, false); dep != "" {
		return nil, fmt.Errorf(
			"%w: table %q is required by view %q; DROP dependent views first",
			ErrDependentObjects, name, dep,
		)
	}
	if !drop.Cascade {
		if dep := firstDependentPropertyGraph(t.effectivePropertyGraphsLocked(), name); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, dep,
			)
		}
	}
	if !drop.Cascade {
		if childTable, fkName := t.firstReferencingShadowFK(name, effTables, true); childTable != "" {
			return nil, fmt.Errorf(
				"%w: table %q is referenced by foreign key constraint %q on table %q; drop the constraint or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, fkName, childTable,
			)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	// If CASCADE, remove referencing foreign keys from shadow copies of child tables.
	if drop.Cascade {
		for gName, gMeta := range cloneMap(t.effectivePropertyGraphsLocked()) {
			if gMeta != nil && (gMeta.Vertices == name || gMeta.Edges == name) {
				t.recordBasePropertyGraphLocked(gName)
				graphs := t.ensurePropertyGraphsClonedLocked()
				delete(graphs, gName)
				delete(ddl.createdPropertyGraphs, gName)
				ddl.droppedPropertyGraphs[gName] = true
			}
		}
		for otherName, otherTbl := range effTables {
			if otherName == name || otherTbl == nil || otherTbl.meta == nil || len(otherTbl.meta.ForeignKeys) == 0 {
				continue
			}
			hasRef := false
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == name {
					hasRef = true
					break
				}
			}
			if !hasRef {
				continue
			}
			otherState, err := t.ensureShadowTableMaterializedLocked(ctx, otherName)
			if err != nil {
				return nil, err
			}
			t.recordBaseTableLocked(otherName)
			cloned := cloneShadowTable(otherState.incarnation)
			var remaining []foreignKeyMeta
			for _, fk := range cloned.meta.ForeignKeys {
				if fk.RefTable != name {
					remaining = append(remaining, fk)
				}
			}
			cloned.meta.ForeignKeys = remaining
			otherState.incarnation = cloned
			info, ok := ddl.tableInfo[otherName]
			if !ok {
				info = txShadowTableMeta{originName: otherName}
			}
			info.altered = true
			ddl.tableInfo[otherName] = info
		}
	}

	// Track whether an original committed table needs to be dropped on commit.
	origName := name
	if info, ok := ddl.tableInfo[name]; ok {
		origName = info.originName
	}
	if origName != "" {
		ddl.droppedOrigNames[origName] = true
		if drop.Cascade {
			ddl.droppedCascade[origName] = true
		}
	}

	// Retain any snapshot from t.tables[name] so ROLLBACK TO SAVEPOINT can restore it.
	if st := t.tables[name]; st != nil {
		if st.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, st.snapshot)
		}
		delete(t.tables, name)
	}
	delete(ddl.tableInfo, name)
	ddl.droppedTables[name] = true

	// Drop owned sequences for this table in shadow state.
	for seqName, rt := range ddl.shadowSequences {
		if rt != nil && rt.meta.OwnerTable == name {
			delete(ddl.shadowSequences, seqName)
			delete(ddl.createdSequences, seqName)
			ddl.droppedSequences[seqName] = true
		}
	}
	for seqName, sm := range d.catalog.Sequences {
		if sm != nil && sm.OwnerTable == name {
			t.recordBaseSequenceLocked(seqName)
			ddl.droppedSequences[seqName] = true
		}
	}

	ddl.opCount++
	return result{}, nil
}

// visitVisibleTxRows streams every currently visible (key, doc) pair of state.
// validateVisibleRowsUnique checks that no two rows the transaction sees
// share a non-null tuple of idx.
func validateVisibleRowsUnique(state *txTable, idx indexMeta) error {
	compiled, err := compileUniqueIndexes([]indexMeta{idx})
	if err != nil {
		return err
	}
	seenTuples := make(map[string]struct{})
	var tupleBuf []byte
	return visitVisibleTxRows(state, func(_ string, doc []byte) error {
		var found bool
		var kErr error
		tupleBuf, found, kErr = appendUniqueTupleKey(tupleBuf[:0], doc, compiled[0])
		if kErr != nil || !found {
			return kErr
		}
		ts := string(tupleBuf)
		if _, dup := seenTuples[ts]; dup {
			return fmt.Errorf("%w: index %q found duplicate existing values", ErrUniqueConstraint, idx.Name)
		}
		seenTuples[ts] = struct{}{}
		return nil
	})
}

// validateVisibleRowsForForeignKeyLocked checks every row the transaction
// sees in childName against fk's parent, as ALTER TABLE ... ADD FOREIGN KEY
// does outside a transaction. Parent lookups include the transaction's own
// writes. The caller holds db.mu.
func (t *tx) validateVisibleRowsForForeignKeyLocked(ctx context.Context, childName string, state *txTable, fk foreignKeyMeta) error {
	paths, err := compileFKPointers(fk.Columns)
	if err != nil {
		return err
	}
	plan := newFKMutationPlan(t.conn.db, t, t.conn.exprEnv(&t.conn.seqSession))
	defer plan.close()
	var raw [store.MaxIndexColumns][]byte
	rows := 0
	return visitVisibleTxRows(state, func(_ string, doc []byte) error {
		if rows&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		rows++
		values, null, err := extractFKRawValues(doc, paths, raw[:0])
		if err != nil || null {
			return err
		}
		exists, err := plan.parentTupleExists(fk.RefTable, fk.RefColumns, values)
		if err != nil {
			return err
		}
		if !exists {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
		return nil
	})
}

func visitVisibleTxRows(state *txTable, visit func(key string, doc []byte) error) error {
	if state == nil {
		return nil
	}
	if state.snapshot != nil && !state.truncated {
		if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
			ks := string(key)
			if m, shadowed := state.writes.get(ks); shadowed {
				if m.remove {
					return nil
				}
				return visit(ks, m.document())
			}
			return visit(ks, doc)
		}); err != nil {
			return err
		}
	}
	for wi := range state.writes.count() {
		key, m := state.writes.at(wi)
		if m.remove || (m.existed && !state.truncated) {
			continue
		}
		if err := visit(key, m.document()); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) stageAlterTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerAlterTable()
	if err != nil {
		return nil, err
	}
	alt := statement.Tree().AlterTable
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[definition.Table]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	effTables := t.effectiveTablesLocked()
	tbl, ok := effTables[definition.Table]
	if !ok {
		if definition.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if tbl.meta.isMaterializedView() {
		return nil, wrongMaterializedViewTableTarget(statement.Tree(), effTables)
	}

	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	// Ensure table is materialized into t.tables before mutating.
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(definition.Table)

	cur := state.incarnation
	nextTable := cloneShadowTable(cur)
	nextMeta := nextTable.meta
	nextSchema := nextTable.schema
	var rowRewrites []stagedTxMutation
	var addedSeqName string
	var addedSeqMeta *sequenceMeta
	var dropOwnedCol string
	var renameColOld, renameColNew string
	recomputeGenerated := false

	switch definition.Action {
	case sqlast.AlterAddColumn:
		schema, noOp, err := compileAddedColumnSchema(nextMeta, definition.Field, definition.IfNotExists)
		if err != nil || noOp {
			return result{}, err
		}
		if alt != nil && alt.Column.HasGenerated {
			if err := validateAddedGeneratedColumn(nextMeta.Schema, alt.Column); err != nil {
				return nil, err
			}
			recomputeGenerated = true
		}
		var prevFields []schemaFieldMeta
		if nextMeta.Schema != nil {
			prevFields = append(prevFields, nextMeta.Schema.Fields...)
		}
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, &schemaMeta{Fields: prevFields})
		nextSchema = schema
		nextTable.schema = schema

		if alt != nil && alt.Column.Path != nil {
			col := alt.Column
			colPtr := string(col.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(colPtr, "/")
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path != colPtr {
					continue
				}
				if col.HasDefault && col.DefaultSQL != "" {
					nextMeta.Schema.Fields[i].DefaultSQL = col.DefaultSQL
				}
				if col.HasGenerated && col.GeneratedSQL != "" {
					nextMeta.Schema.Fields[i].GeneratedExpr = col.GeneratedSQL
				}
				if col.ExactNumeric {
					nextMeta.Schema.Fields[i].ExactNumeric = true
				}
				if col.SQLType != "" {
					nextMeta.Schema.Fields[i].SQLType = col.SQLType
				}
				if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
					seqName := t.allocateShadowSequenceNameLocked(definition.Table, colName, nil, effTables)
					var seqOpts sqlast.SequenceOptions
					defaultDT := "BIGINT"
					if col.Serial != sqlast.SerialNone {
						defaultDT = serialDefaultDataType(col.Serial)
					} else if col.IdentityOptions != nil {
						seqOpts = *col.IdentityOptions
					}
					seqMeta, seqErr := buildSequenceMetaFromOptions(seqName, seqOpts, defaultDT, definition.Table, colName, 1)
					if seqErr != nil {
						return nil, seqErr
					}
					addedSeqName = seqName
					addedSeqMeta = seqMeta
					nextMeta.Schema.Fields[i].IdentitySequence = seqName
					if col.Serial != sqlast.SerialNone {
						nextMeta.Schema.Fields[i].DefaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
					} else if col.Identity == sqlast.IdentityAlways {
						nextMeta.Schema.Fields[i].Identity = "always"
					} else if col.Identity == sqlast.IdentityByDefault {
						nextMeta.Schema.Fields[i].Identity = "by_default"
					}
				}
				break
			}
			if col.CheckSQL != "" {
				nextMeta.addCheckConstraint(col.CheckName, col.CheckSQL)
			}
			if err := nextMeta.validateRules(); err != nil {
				return nil, err
			}
			if col.ForeignKey != nil {
				fk, fkErr := buildShadowForeignKeyMeta(definition.Table, nextMeta, *col.ForeignKey, nextMeta.ForeignKeys, effTables)
				if fkErr != nil {
					return nil, fkErr
				}
				if err := t.validateVisibleRowsForForeignKeyLocked(ctx, definition.Table, state, fk); err != nil {
					return nil, err
				}
				nextMeta.ForeignKeys = append(nextMeta.ForeignKeys, fk)
			}
		}
		// Validate all currently visible rows against the new schema (and compute generated columns if added).
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(key string, doc []byte) error {
			candidateDoc := doc
			if recomputeGenerated {
				var genErr error
				candidateDoc, genErr = applyGeneratedColumns(append([]byte(nil), doc...), nextMeta, state.limits.MaxDocumentBytes, false)
				if genErr != nil {
					return genErr
				}
				rowRewrites = append(rowRewrites, stagedTxMutation{key: key, document: candidateDoc})
			}
			if err := validateDocument(nextSchema, candidateDoc, state.limits.MaxDocumentBytes, &tape); err != nil {
				return err
			}
			return validateCheckConstraints(nextMeta, candidateDoc, t.conn.sqlClock())
		}); err != nil {
			return nil, err
		}

	case sqlast.AlterDropColumn:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, definition.Field.Path)
		}
		for otherName, otherTbl := range effTables {
			if otherTbl == nil || otherTbl.meta == nil {
				continue
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == definition.Table && slices.Contains(fk.RefColumns, definition.Field.Path) {
					return nil, fmt.Errorf(
						"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
						ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, fk.Name, otherName,
					)
				}
			}
		}
		if genCol := columnReferencedByGenerated(nextMeta, definition.Field.Path); genCol != "" {
			return nil, fmt.Errorf(
				"%w: cannot drop column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			return append(fields[:idx], fields[idx+1:]...), nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema
		var ok bool
		dropOwnedCol, ok = unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}

	case sqlast.AlterSetNotNull:
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = true
			fields[idx].Types &^= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(_ string, doc []byte) error {
			return validateDocument(schema, doc, state.limits.MaxDocumentBytes, &tape)
		}); err != nil {
			return nil, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterDropNotNull:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = false
			fields[idx].Types |= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterSetType:
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			newTypes := definition.Field.Types
			if !fields[idx].Required {
				newTypes |= store.SchemaNull
			}
			fields[idx].Types = newTypes
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		before := &tableMeta{Schema: nextMeta.Schema}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		if alt != nil {
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == definition.Field.Path {
					nextMeta.Schema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
					nextMeta.Schema.Fields[i].SQLType = alt.Column.SQLType
					break
				}
			}
		}
		// A new typed input function (an integer width, a date/time type)
		// assigns every visible row again, exactly as an INSERT would.
		reassign := typedAssignmentChanged(before, nextMeta)
		nextMeta.compiledConstraints.Store(nil) // compiled for the old layout
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(key string, doc []byte) error {
			if reassign {
				assigned, err := applyGeneratedColumns(append([]byte(nil), doc...), nextMeta, state.limits.MaxDocumentBytes, false)
				if err != nil {
					return err
				}
				if !bytes.Equal(assigned, doc) {
					rowRewrites = append(rowRewrites, stagedTxMutation{key: key, document: assigned})
				}
				doc = assigned
			}
			return validateDocument(schema, doc, state.limits.MaxDocumentBytes, &tape)
		}); err != nil {
			return nil, err
		}
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterRenameColumn:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", definition.Field.Path)
		}
		if genCol := columnReferencedByGenerated(nextMeta, definition.Field.Path); genCol != "" {
			return nil, fmt.Errorf(
				"%w: cannot rename column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		newPtr := string(appendUpdateColumnPointer(nil, definition.NewName))
		var renamedMeta schemaFieldMeta
		if nextMeta.Schema != nil {
			for _, f := range nextMeta.Schema.Fields {
				if f.Path == definition.Field.Path {
					renamedMeta = f
					break
				}
			}
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			for i := range fields {
				if fields[i].Path == newPtr {
					return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPtr)
				}
			}
			fields[idx].Path = newPtr
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		for i := range nextMeta.Schema.Fields {
			if nextMeta.Schema.Fields[i].Path == newPtr {
				nextMeta.Schema.Fields[i].DefaultSQL = renamedMeta.DefaultSQL
				nextMeta.Schema.Fields[i].Identity = renamedMeta.Identity
				nextMeta.Schema.Fields[i].IdentitySequence = renamedMeta.IdentitySequence
				nextMeta.Schema.Fields[i].GeneratedExpr = renamedMeta.GeneratedExpr
				nextMeta.Schema.Fields[i].ExactNumeric = renamedMeta.ExactNumeric
				nextMeta.Schema.Fields[i].SQLType = renamedMeta.SQLType
				break
			}
		}
		nextSchema = schema
		nextTable.schema = schema
		var ok bool
		renameColOld, ok = unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
		}
		renameColNew = definition.NewName
		for i := range nextMeta.Indexes {
			for j, path := range nextMeta.Indexes[i].Paths {
				if path == definition.Field.Path {
					nextMeta.Indexes[i].Paths[j] = newPtr
				}
			}
		}
		for i := range nextMeta.ForeignKeys {
			for j := range nextMeta.ForeignKeys[i].Columns {
				if nextMeta.ForeignKeys[i].Columns[j] == definition.Field.Path {
					nextMeta.ForeignKeys[i].Columns[j] = newPtr
				}
			}
		}

	case sqlast.AlterSetDefault:
		if alt != nil && nextMeta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == ptr {
					if nextMeta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if nextMeta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					nextMeta.Schema.Fields[i].DefaultSQL = alt.Column.DefaultSQL
					nextMeta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterDropDefault:
		if alt != nil && nextMeta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == ptr {
					if nextMeta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if nextMeta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					nextMeta.Schema.Fields[i].DefaultSQL = ""
					nextMeta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterAddConstraint:
		if alt != nil && (len(alt.PrimaryKey) > 0 || alt.Exclude != nil) {
			return nil, sqlast.NewFeatureNotSupportedError("ALTER TABLE", 0, "adding a primary key or EXCLUDE constraint inside a transaction is not supported")
		}
		if alt != nil && len(alt.UniqueColumns) > 0 {
			idx, err := uniqueConstraintIndex(definition.Table, alt.NewName, alt.UniqueColumns, nextMeta)
			if err != nil {
				return nil, err
			}
			if err := d.cluster.validateUniqueIndexLocality(definition.Table, idx.Name, idx.Paths); err != nil {
				return nil, err
			}
			if err := validateVisibleRowsUnique(state, idx); err != nil {
				return nil, err
			}
			nextMeta.Indexes = append(nextMeta.Indexes, idx)
		}
		if alt != nil {
			if alt.ForeignKey != nil {
				fk, fkErr := buildShadowForeignKeyMeta(definition.Table, nextMeta, *alt.ForeignKey, nextMeta.ForeignKeys, effTables)
				if fkErr != nil {
					return nil, fkErr
				}
				if err := t.validateVisibleRowsForForeignKeyLocked(ctx, definition.Table, state, fk); err != nil {
					return nil, err
				}
				nextMeta.ForeignKeys = append(nextMeta.ForeignKeys, fk)
			} else if alt.Column.CheckSQL != "" {
				nextMeta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
				if err := nextMeta.validateRules(); err != nil {
					return nil, err
				}
				if err := visitVisibleTxRows(state, func(_ string, doc []byte) error {
					return validateCheckConstraints(nextMeta, doc, t.conn.sqlClock())
				}); err != nil {
					return nil, err
				}
			}
		}

	case sqlast.AlterDropConstraint:
		if alt != nil {
			cname := alt.NewName
			found := false
			for i := range nextMeta.ForeignKeys {
				if nextMeta.ForeignKeys[i].Name == cname {
					nextMeta.ForeignKeys = append(nextMeta.ForeignKeys[:i], nextMeta.ForeignKeys[i+1:]...)
					found = true
					break
				}
			}
			if !found && nextMeta.dropCheckConstraint(cname) {
				found = true
			}
			if !found {
				if definition.IfExists || alt.IfExists {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, definition.Table)
			}
		}

	case sqlast.AlterRenameConstraint:
		if alt != nil {
			oldName, newName := alt.OldName, alt.NewName
			if nextMeta.hasConstraintName(newName) {
				return nil, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, definition.Table)
			}
			renamed := false
			for i := range nextMeta.ForeignKeys {
				if nextMeta.ForeignKeys[i].Name == oldName {
					nextMeta.ForeignKeys[i].Name = newName
					renamed = true
					break
				}
			}
			if !renamed && nextMeta.renameCheckConstraint(oldName, newName) {
				renamed = true
			}
			if !renamed {
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, definition.Table)
			}
		}

	case sqlast.AlterRenameTable:
		if _, exists := effTables[definition.NewName]; exists {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := t.views[definition.NewName]; exists {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := t.effectivePropertyGraphsLocked()[definition.NewName]; exists {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.NewName)
		}
		if err := checkPropertyGraphsForTableAlter(t.effectivePropertyGraphsLocked(), definition.Table, sqlast.AlterRenameTable, "", nextMeta, func(other string) *tableMeta {
			if ot := effTables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		t.recordBaseTableLocked(definition.NewName)
		info, hasInfo := ddl.tableInfo[definition.Table]
		if !hasInfo {
			info = txShadowTableMeta{originName: definition.Table}
		}
		info.altered = true
		if info.renamedFrom == "" {
			info.renamedFrom = definition.Table
		}
		delete(ddl.tableInfo, definition.Table)
		ddl.tableInfo[definition.NewName] = info
		ddl.droppedTables[definition.Table] = true
		delete(ddl.droppedTables, definition.NewName)

		state.name = definition.NewName
		delete(t.tables, definition.Table)
		t.tables[definition.NewName] = state
		// Update FK references in other shadow tables pointing to definition.Table.
		for otherName, otherTbl := range effTables {
			if otherName == definition.Table || otherTbl == nil || otherTbl.meta == nil {
				continue
			}
			refs := false
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == definition.Table {
					refs = true
					break
				}
			}
			if !refs {
				continue
			}
			otherState, err := t.ensureShadowTableMaterializedLocked(ctx, otherName)
			if err != nil {
				return nil, err
			}
			t.recordBaseTableLocked(otherName)
			otherCloned := cloneShadowTable(otherState.incarnation)
			for i := range otherCloned.meta.ForeignKeys {
				if otherCloned.meta.ForeignKeys[i].RefTable == definition.Table {
					otherCloned.meta.ForeignKeys[i].RefTable = definition.NewName
				}
			}
			otherState.incarnation = otherCloned
			otherInfo, ok := ddl.tableInfo[otherName]
			if !ok {
				otherInfo = txShadowTableMeta{originName: otherName}
			}
			otherInfo.altered = true
			ddl.tableInfo[otherName] = otherInfo
		}
		ddl.opCount++
		return result{}, nil

	case sqlast.AlterOwnerTo:
		if alt != nil {
			if err := t.conn.checkOwnerChangeAllowed(alt.NewName, "ALTER TABLE OWNER TO"); err != nil {
				return nil, err
			}
		}
		return result{}, nil

	default:
		return nil, fmt.Errorf("vibedb: unsupported ALTER TABLE action %d", definition.Action)
	}

	if err := nextTable.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(durableOptions(nextTable)); err != nil {
		return nil, fmt.Errorf("vibedb: ALTER TABLE %q cannot be represented durably: %w", definition.Table, err)
	}
	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	// Transform visible rows before publishing the replacement schema. Existing
	// staged writes take precedence over the snapshot. No mutation becomes
	// visible if a row, cancellation or the statement budget stops the scan.
	if dropOwnedCol != "" || renameColOld != "" {
		transform := schemaDDLTransform{dropKey: dropOwnedCol, renameOldKey: renameColOld, renameNewKey: renameColNew}
		limit := t.conn.exec.Options.IntermediateBytes
		if limit == 0 {
			limit = query.DefaultIntermediateBytes
		}
		var used int64
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(key string, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			updated, err := transform.copyDocument(doc, nextLimits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if bytes.Equal(doc, updated) {
				return nil
			}
			if err := validateDocument(nextSchema, updated, nextLimits.MaxDocumentBytes, &tape); err != nil {
				return err
			}
			used = insertSelectSaturatedAdd(used, insertSelectStagedRowBytes(updated, key, tape))
			if limit >= 0 && used > limit {
				return &query.IntermediateBudgetError{Resource: "ALTER TABLE row rewrites", Bytes: used, Limit: limit}
			}
			rowRewrites = append(rowRewrites, stagedTxMutation{key: key, document: updated})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if err := t.resolveStagedMutationsContext(ctx, state, rowRewrites); err != nil {
		return nil, err
	}
	switch definition.Action {
	case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
		if err := checkPropertyGraphsForTableAlter(t.effectivePropertyGraphsLocked(), definition.Table, definition.Action, definition.Field.Path, nextMeta, func(other string) *tableMeta {
			if ot := effTables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return nil, err
		}
	}

	// Apply validated mutations into tx shadow state.
	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.schema = nextSchema
	state.uniqueIndexes = cloneUniqueIndexMeta(nextMeta.Indexes)
	state.limits = nextLimits

	if err := t.applyResolvedMutations(state, rowRewrites); err != nil {
		return nil, err
	}
	if addedSeqMeta != nil {
		t.recordBaseSequenceLocked(addedSeqName)
		delete(ddl.droppedSequences, addedSeqName)
		ddl.createdSequences[addedSeqName] = true
		ddl.shadowSequences[addedSeqName] = &runtimeSequence{
			name:      addedSeqName,
			meta:      *addedSeqMeta,
			curValue:  addedSeqMeta.Start,
			curCalled: false,
		}
	}
	if dropOwnedCol != "" {
		for seqName, rt := range ddl.shadowSequences {
			if rt != nil && rt.meta.OwnerTable == definition.Table && rt.meta.OwnerColumn == dropOwnedCol {
				delete(ddl.shadowSequences, seqName)
				delete(ddl.createdSequences, seqName)
				ddl.droppedSequences[seqName] = true
			}
		}
		for seqName, sm := range d.catalog.Sequences {
			if sm != nil && sm.OwnerTable == definition.Table && sm.OwnerColumn == dropOwnedCol {
				t.recordBaseSequenceLocked(seqName)
				ddl.droppedSequences[seqName] = true
			}
		}
	}
	if renameColOld != "" && renameColNew != "" {
		for _, rt := range ddl.shadowSequences {
			if rt != nil && rt.meta.OwnerTable == definition.Table && rt.meta.OwnerColumn == renameColOld {
				rt.meta.OwnerColumn = renameColNew
			}
		}
	}
	info, hasInfo := ddl.tableInfo[definition.Table]
	if !hasInfo {
		info = txShadowTableMeta{originName: definition.Table}
	}
	info.altered = true
	if recomputeGenerated {
		info.recomputeGenerated = true
	}
	ddl.tableInfo[definition.Table] = info
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageCreateIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerIndex()
	if err != nil {
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		return nil, err
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[definition.Table]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	effTables := t.effectiveTablesLocked()
	tbl, exists := effTables[definition.Table]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name, definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	for _, index := range tbl.meta.Indexes {
		if index.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(definition.Table)

	nextTable := cloneShadowTable(state.incarnation)
	newIdx := indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	}
	nextTable.meta.Indexes = append(nextTable.meta.Indexes, newIdx)
	if err := durable.ValidateOptions(durableOptions(nextTable)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE INDEX %q cannot be represented durably: %w", definition.Definition.Name, err)
	}

	// If UNIQUE, validate uniqueness across all currently visible rows in tx.
	if definition.Unique {
		if err := validateVisibleRowsUnique(state, newIdx); err != nil {
			return nil, err
		}
	}

	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(nextTable.meta.Indexes)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo[definition.Table]
	if !hasInfo {
		info = txShadowTableMeta{originName: definition.Table}
	}
	info.altered = true
	ddl.tableInfo[definition.Table] = info
	ddl.opCount++
	return result{}, nil
}

func (t *tx) resolveShadowDropIndexLocked(drop *sqlast.DropIndexStmt) (string, bool, error) {
	if drop == nil {
		return "", false, errors.New("vibedb: DROP INDEX has no parsed definition")
	}
	effTables := t.effectiveTablesLocked()
	if drop.HasTable {
		tbl, exists := effTables[drop.Table]
		if !exists {
			if drop.IfExists {
				return "", false, nil
			}
			return "", false, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == drop.Name {
				return drop.Table, true, nil
			}
		}
		if drop.IfExists {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	var tableName string
	var found bool
	names := make([]string, 0, len(effTables))
	for name := range effTables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		tbl := effTables[name]
		if tbl == nil || tbl.meta == nil {
			continue
		}
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name != drop.Name {
				continue
			}
			if found {
				return "", false, fmt.Errorf("%w: %q exists on tables %q and %q; add ON table", ErrIndexAmbiguous, drop.Name, tableName, name)
			}
			tableName, found = name, true
		}
	}
	if found || drop.IfExists {
		return tableName, found, nil
	}
	return "", false, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
}

func (t *tx) stageDropIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropIndex
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if drop.HasTable {
		if _, isView := t.views[drop.Table]; isView {
			return nil, wrongViewTableTarget(statement.Tree(), t.views)
		}
		if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
			return nil, err
		}
	}
	tableName, found, err := t.resolveShadowDropIndexLocked(drop)
	if err != nil {
		return nil, err
	}
	if !found {
		return result{}, nil
	}
	effTables := t.effectiveTablesLocked()
	tbl := effTables[tableName]
	var remaining []indexMeta
	var dropped indexMeta
	for _, idx := range tbl.meta.Indexes {
		if idx.Name == drop.Name {
			dropped = idx
			continue
		}
		remaining = append(remaining, idx)
	}
	if dropped.Unique && dropped.Method == "" {
		prospective := cloneTableMeta(tbl.meta)
		prospective.Indexes = remaining
		for otherName, otherTbl := range effTables {
			if otherTbl == nil || otherTbl.meta == nil {
				continue
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == tableName {
					if _, _, _, stillBacked := matchUniqueBacking(prospective, fk.RefColumns); !stillBacked {
						return nil, fmt.Errorf(
							"%w: cannot drop index %q on table %q because foreign key constraint %q on table %q depends on it",
							ErrDependentObjects, drop.Name, tableName, fk.Name, otherName,
						)
					}
				}
			}
		}
	}

	for gName, gMeta := range t.effectivePropertyGraphsLocked() {
		if gMeta != nil && gMeta.Edges == tableName {
			hasOther := false
			for _, idx := range remaining {
				if idx.Method == "" && len(idx.Paths) == 1 && idx.Paths[0] == gMeta.Source {
					hasOther = true
					break
				}
			}
			if !hasOther {
				return nil, fmt.Errorf("%w: cannot drop index %q on table %q because property graph %q requires an exact index on %s", ErrDependentObjects, drop.Name, tableName, gName, gMeta.Source)
			}
		}
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, tableName)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(tableName)

	nextTable := cloneShadowTable(state.incarnation)
	nextTable.meta.Indexes = remaining
	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(remaining)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo[tableName]
	if !hasInfo {
		info = txShadowTableMeta{originName: tableName}
	}
	info.altered = true
	ddl.tableInfo[tableName] = info
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageTruncate(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	trunc := statement.Tree().Truncate
	if trunc == nil {
		return nil, errors.New("vibedb: TRUNCATE has no parsed definition")
	}
	rawTargets := trunc.Tables
	if len(rawTargets) == 0 && trunc.Table != "" {
		rawTargets = []string{trunc.Table}
	}
	if len(rawTargets) == 0 {
		return nil, errors.New("vibedb: TRUNCATE requires at least one table")
	}

	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()

	targets := make([]string, 0, len(rawTargets))
	targetSet := make(map[string]struct{}, len(rawTargets))
	for i, name := range rawTargets {
		if _, dup := targetSet[name]; dup {
			continue
		}
		pos := trunc.Pos
		if i < len(trunc.Positions) {
			pos = trunc.Positions[i]
		}
		if _, isView := t.views[name]; isView {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "view", expected: "table",
				hint: "truncate a base table instead; views are read-only", pos: pos,
			}
		}
		tbl, ok := effTables[name]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if tbl.meta.isMaterializedView() {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "materialized view", expected: "table",
				hint: "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents", pos: pos,
			}
		}
		targetSet[name] = struct{}{}
		targets = append(targets, name)
	}

	// Check FK RESTRICT / CASCADE against effective tables.
	if trunc.Cascade {
		for i := 0; i < len(targets); i++ {
			parent := targets[i]
			for childName, childTbl := range effTables {
				if childTbl == nil || childTbl.meta == nil {
					continue
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == parent {
						if _, already := targetSet[childName]; !already {
							targetSet[childName] = struct{}{}
							targets = append(targets, childName)
						}
					}
				}
			}
		}
	} else {
		for _, name := range targets {
			for childName, childTbl := range effTables {
				if childName == name || childTbl == nil || childTbl.meta == nil {
					continue
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == name {
						if _, included := targetSet[childName]; !included {
							return nil, fmt.Errorf(
								"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
								ErrDependentObjects, name, fk.Name, childName,
							)
						}
					}
				}
			}
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	for _, name := range targets {
		state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
		if err != nil {
			return nil, err
		}
		t.recordBaseTableLocked(name)
		if state.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
		}
		state.truncated = true
		state.writes.clear()
		state.stagedBytes = 0
		info, hasInfo := ddl.tableInfo[name]
		if !hasInfo {
			info = txShadowTableMeta{originName: name}
		}
		info.truncated = true
		ddl.tableInfo[name] = info
	}

	if trunc.RestartIdentity {
		for seqName, rt := range ddl.shadowSequences {
			if rt != nil && rt.meta.OwnerTable != "" {
				if _, ok := targetSet[rt.meta.OwnerTable]; ok {
					rt.mu.Lock()
					rt.curValue = rt.meta.Start
					rt.curCalled = false
					rt.mu.Unlock()
					ddl.restartedSeqs[seqName] = true
				}
			}
		}
		for seqName, sm := range d.catalog.Sequences {
			if sm == nil || sm.OwnerTable == "" || ddl.droppedSequences[seqName] {
				continue
			}
			if _, ok := targetSet[sm.OwnerTable]; ok {
				if _, alreadyShadow := ddl.shadowSequences[seqName]; !alreadyShadow {
					t.recordBaseSequenceLocked(seqName)
					copied := *sm
					copied.PersistedValue = copied.Start
					copied.IsCalled = false
					ddl.shadowSequences[seqName] = &runtimeSequence{
						name:      seqName,
						meta:      copied,
						curValue:  copied.Start,
						curCalled: false,
					}
					ddl.restartedSeqs[seqName] = true
				}
			}
		}
	}

	ddl.opCount++
	return result{}, nil
}

// --- Transactional View & Materialized View DDL ---

func (t *tx) execViewDDL(
	ctx context.Context,
	prepared *preparedViewDDL,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared view DDL")
	}
	if prepared.analyze != nil {
		return nil, ErrDDLInTransaction
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if prepared.create != nil {
		if prepared.create.Materialized {
			return t.stageCreateMaterializedView(ctx, prepared.create)
		}
		return t.stageCreateView(ctx, prepared.create)
	}
	if prepared.drop != nil {
		if prepared.drop.Materialized {
			return t.stageDropMaterializedView(ctx, prepared.drop)
		}
		return t.stageDropView(ctx, prepared.drop)
	}
	if prepared.refresh != nil {
		return t.stageRefreshMaterializedView(ctx, prepared.refresh)
	}
	return nil, ErrDDLInTransaction
}

func (t *tx) stageCreateView(
	ctx context.Context,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW: %w", err)
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()
	if definition.OrReplace {
		if tbl, exists := effTables[name]; exists {
			return nil, wrongCreateOrReplaceViewObjectType(name, definition.Pos, tbl)
		}
		_, replacing := t.views[name]
		if !replacing {
			if err := checkCatalogViewCount(len(t.views) + 1); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE OR REPLACE VIEW %q: %w", name, err)
			}
		}
		meta, err := buildViewMeta(ctx, t.conn.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns, t.views, effTables, definition.QueryPos)
		if err != nil {
			return nil, err
		}
		var updatedDependents map[string]*viewMeta
		if replacing {
			updatedDependents, err = revalidateShadowDependentViews(ctx, t.conn.exec.Options.Cancel, name, meta, t.views, effTables)
			if err != nil {
				return nil, err
			}
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		if !ddl.viewsCloned {
			t.views = cloneViewMetaMap(t.views)
			if t.views == nil {
				t.views = make(map[string]*viewMeta)
			}
			ddl.viewsCloned = true
		}
		t.recordBaseViewLocked(name)
		t.views[name] = meta
		ddl.createdViews[name] = true
		delete(ddl.droppedViews, name)
		for depName, depMeta := range updatedDependents {
			t.recordBaseViewLocked(depName)
			t.views[depName] = depMeta
			ddl.createdViews[depName] = true
		}
		ddl.opCount++
		return result{}, nil
	}
	if _, exists := effTables[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a table", ErrViewExists, name)
	}
	if _, exists := t.views[name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
	}
	if _, exists := t.effectivePropertyGraphsLocked()[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
	}
	if err := checkCatalogViewCount(len(t.views) + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW %q: %w", name, err)
	}
	meta, err := buildViewMeta(ctx, t.conn.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns, t.views, effTables, definition.QueryPos)
	if err != nil {
		return nil, err
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	if !ddl.viewsCloned {
		t.views = cloneViewMetaMap(t.views)
		if t.views == nil {
			t.views = make(map[string]*viewMeta)
		}
		ddl.viewsCloned = true
	}
	t.recordBaseViewLocked(name)
	t.views[name] = meta
	ddl.createdViews[name] = true
	delete(ddl.droppedViews, name)
	ddl.opCount++
	return result{}, nil
}

func revalidateShadowDependentViews[T *table | *tempTable](
	ctx context.Context,
	cancel *query.CancelFlag,
	replacedName string,
	candidateMeta *viewMeta,
	views map[string]*viewMeta,
	tables map[string]T,
) (map[string]*viewMeta, error) {
	affected := map[string]bool{replacedName: true}
	for {
		added := false
		for candidate, meta := range views {
			if affected[candidate] || meta == nil {
				continue
			}
			for _, dep := range meta.ViewDependencies {
				if affected[dep] {
					affected[candidate] = true
					added = true
					break
				}
			}
		}
		if !added {
			break
		}
	}
	delete(affected, replacedName)
	if len(affected) == 0 {
		return nil, nil
	}
	candidateViews := cloneViewMetaMap(views)
	candidateViews[replacedName] = candidateMeta
	depNames := make([]string, 0, len(affected))
	for depName := range affected {
		depNames = append(depNames, depName)
	}
	sort.Strings(depNames)
	updated := make(map[string]*viewMeta, len(depNames))
	for _, depName := range depNames {
		old := views[depName]
		rebuilt, err := buildViewMeta(ctx, cancel, depName, old.Query, old.Columns, candidateViews, tables, 0)
		if err != nil {
			return nil, fmt.Errorf("vibedb: cannot replace view %q because dependent view %q would become invalid: %w", replacedName, depName, err)
		}
		candidateViews[depName] = rebuilt
		updated[depName] = rebuilt
	}
	return updated, nil
}

func (t *tx) stageDropView(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP VIEW descriptor")
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()
	if _, exists := t.views[drop.Name]; !exists {
		if tbl, tableExists := effTables[drop.Name]; tableExists {
			return nil, wrongDropViewObjectType(drop.Name, drop.Pos, tbl)
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewNotFound, drop.Name)
	}
	if dep := t.firstDependentShadowView(drop.Name, true); dep != "" {
		return nil, fmt.Errorf("%w: view %q is required by view %q; DROP dependent views first", ErrDependentObjects, drop.Name, dep)
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	if !ddl.viewsCloned {
		t.views = cloneViewMetaMap(t.views)
		ddl.viewsCloned = true
	}
	t.recordBaseViewLocked(drop.Name)
	delete(t.views, drop.Name)
	delete(ddl.createdViews, drop.Name)
	ddl.droppedViews[drop.Name] = true
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageCreateMaterializedView(
	ctx context.Context,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW: %w", err)
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if d.closed {
		d.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()
	if tbl, exists := effTables[name]; exists {
		d.mu.RUnlock()
		if tbl.meta.isMaterializedView() && definition.IfNotExists {
			return result{}, nil
		}
		if !tbl.meta.isMaterializedView() {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrMaterializedViewExists, name)
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if _, exists := t.views[name]; exists {
		d.mu.RUnlock()
		return nil, fmt.Errorf("%w: relation %q is a view", ErrMaterializedViewExists, name)
	}
	if _, exists := t.effectivePropertyGraphsLocked()[name]; exists {
		d.mu.RUnlock()
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrMaterializedViewExists, name)
	}
	if len(effTables)+1 > maxCatalogTables {
		d.mu.RUnlock()
		return nil, fmt.Errorf("%w: maximum is %d", ErrTooManyTables, maxCatalogTables)
	}
	validated, err := buildViewMeta(
		ctx, t.conn.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns,
		t.views, effTables, definition.QueryPos,
	)
	d.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	var docs []seedDocument
	if !definition.WithNoData {
		docs, err = t.conn.collectMaterializedViewRows(ctx, definition.QuerySQL, validated.Outputs)
		if err != nil {
			return nil, err
		}
	}

	primary, err := vibejson.CompilePointer(matViewPrimaryKey)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile materialized view key pointer: %w", err)
	}
	meta := &tableMeta{
		PrimaryKey: matViewPrimaryKey,
		MaterializedView: &materializedViewMeta{
			Query:     strings.Clone(definition.QuerySQL),
			Columns:   cloneStrings(definition.Columns),
			Outputs:   cloneStrings(validated.Outputs),
			Populated: !definition.WithNoData,
		},
	}
	candidate := &table{meta: meta, primary: primary}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW %q: %w", name, err)
	}
	limits, err := tableMutationLimits(candidate)
	if err != nil {
		return nil, err
	}

	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)
	d.mu.RUnlock()

	if t.tables == nil {
		t.tables = make(map[string]*txTable)
	}
	state := &txTable{
		name:        name,
		incarnation: candidate,
		primaryKey:  matViewPrimaryKey,
		primary:     primary,
		limits:      limits,
	}
	state.overlaySource = query.NewFileOverlaySource(state)
	for _, doc := range docs {
		if err := t.stageKnown(state, doc.key, doc.document, false, false); err != nil {
			return nil, err
		}
	}
	t.tables[name] = state
	t.attachTableToSavepoints(state)
	delete(ddl.droppedTables, name)
	ddl.tableInfo[name] = txShadowTableMeta{originName: ""}
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageDropMaterializedView(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP MATERIALIZED VIEW descriptor")
	}
	name := drop.Name
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()
	tbl, exists := effTables[name]
	if !exists {
		if _, viewExists := t.views[name]; viewExists {
			return nil, wrongDropMaterializedViewObjectType(name, drop.Pos, "view")
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, name)
	}
	if !tbl.meta.isMaterializedView() {
		return nil, wrongDropMaterializedViewObjectType(name, drop.Pos, "table")
	}
	if dep := t.firstDependentShadowView(name, false); dep != "" {
		return nil, fmt.Errorf("%w: materialized view %q is required by view %q; DROP dependent views first", ErrDependentObjects, name, dep)
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	origName := name
	if info, ok := ddl.tableInfo[name]; ok {
		origName = info.originName
	}
	if origName != "" {
		ddl.droppedOrigNames[origName] = true
	}
	if st := t.tables[name]; st != nil {
		if st.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, st.snapshot)
		}
		delete(t.tables, name)
	}
	delete(ddl.tableInfo, name)
	ddl.droppedTables[name] = true
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageRefreshMaterializedView(
	ctx context.Context,
	refresh *sqlast.RefreshMaterializedViewStmt,
) (sqldriver.Result, error) {
	name := refresh.Name
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if d.closed {
		d.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	if _, viewExists := t.views[name]; viewExists {
		d.mu.RUnlock()
		return nil, wrongRefreshMaterializedViewObjectType(name, refresh.Pos, "view")
	}
	effTables := t.effectiveTablesLocked()
	tbl, exists := effTables[name]
	if !exists {
		d.mu.RUnlock()
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, name)
	}
	if !tbl.meta.isMaterializedView() {
		d.mu.RUnlock()
		return nil, wrongRefreshMaterializedViewObjectType(name, refresh.Pos, "table")
	}
	mvQuery := tbl.meta.MaterializedView.Query
	mvOutputs := cloneStrings(tbl.meta.MaterializedView.Outputs)
	d.mu.RUnlock()

	var docs []seedDocument
	var err error
	if !refresh.WithNoData {
		docs, err = t.conn.collectMaterializedViewRows(ctx, mvQuery, mvOutputs)
		if err != nil {
			return nil, err
		}
	}

	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if err := dbjob.Publish(ctx, uint64(len(docs))); err != nil {
		return nil, err
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
	if err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	if state.snapshot != nil {
		ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
	}
	nextTable := cloneShadowTable(state.incarnation)
	nextTable.meta.MaterializedView.Populated = !refresh.WithNoData
	state.incarnation = nextTable
	state.truncated = true
	state.writes.clear()
	state.stagedBytes = 0
	for _, doc := range docs {
		if err := t.stageKnown(state, doc.key, doc.document, false, false); err != nil {
			return nil, err
		}
	}
	info, hasInfo := ddl.tableInfo[name]
	if !hasInfo {
		info = txShadowTableMeta{originName: name}
	}
	info.altered = true
	info.truncated = true
	ddl.tableInfo[name] = info
	ddl.opCount++
	return result{}, nil
}

// --- Transactional Sequence DDL ---

func (t *tx) execSequenceDDL(
	ctx context.Context,
	prepared *preparedSequenceDDL,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared sequence DDL")
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	effTables := t.effectiveTablesLocked()

	switch {
	case prepared.create != nil:
		st := prepared.create
		name := st.Name
		if err := validateCatalogTableName(name); err != nil {
			return nil, fmt.Errorf("vibedb: CREATE SEQUENCE: %w", err)
		}
		if t.effectiveSequenceExistsLocked(name) {
			if st.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceExists, name)
		}
		if _, exists := effTables[name]; exists {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrSequenceExists, name)
		}
		if _, exists := t.views[name]; exists {
			return nil, fmt.Errorf("%w: relation %q is a view", ErrSequenceExists, name)
		}
		if _, exists := t.effectivePropertyGraphsLocked()[name]; exists {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrSequenceExists, name)
		}
		meta, err := buildSequenceMetaFromOptions(name, st.Options, "BIGINT", "", "", 1)
		if err != nil {
			return nil, err
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		t.recordBaseSequenceLocked(name)
		delete(ddl.droppedSequences, name)
		ddl.createdSequences[name] = true
		ddl.shadowSequences[name] = &runtimeSequence{
			name:      name,
			meta:      *meta,
			curValue:  meta.Start,
			curCalled: false,
		}
		ddl.opCount++
		return result{}, nil

	case prepared.alter != nil:
		st := prepared.alter
		name := normalizeSequenceName(st.Name)
		if st.HasOwnerTo {
			if err := t.conn.checkOwnerChangeAllowed(st.OwnerTo, "ALTER SEQUENCE OWNER TO"); err != nil {
				return nil, err
			}
		}
		if !t.effectiveSequenceExistsLocked(name) {
			if _, isGraph := t.effectivePropertyGraphsLocked()[name]; isGraph {
				return nil, wrongPropertyGraphObjectType("ALTER SEQUENCE", name, st.Pos)
			}
			if st.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
		if st.HasOwnerTo {
			return result{}, nil
		}
		var baseMeta sequenceMeta
		var curVal int64
		var curCalled bool
		if t.ddl != nil && t.ddl.shadowSequences[name] != nil {
			rt := t.ddl.shadowSequences[name]
			rt.mu.Lock()
			baseMeta = rt.meta
			curVal = rt.curValue
			curCalled = rt.curCalled
			rt.mu.Unlock()
		} else {
			d.seqMu.RLock()
			rt := d.sequences[name]
			d.seqMu.RUnlock()
			if rt == nil {
				return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
			}
			rt.mu.Lock()
			baseMeta = rt.meta
			curVal = rt.curValue
			curCalled = rt.curCalled
			rt.mu.Unlock()
		}
		updated, newCur, newCalled, err := applyAlterSequenceOptions(name, baseMeta, curVal, curCalled, st.Options)
		if err != nil {
			return nil, err
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		t.recordBaseSequenceLocked(name)
		ddl.shadowSequences[name] = &runtimeSequence{
			name:      name,
			meta:      updated,
			curValue:  newCur,
			curCalled: newCalled,
		}
		ddl.opCount++
		return result{}, nil

	case prepared.drop != nil:
		st := prepared.drop
		name := st.Name
		if !t.effectiveSequenceExistsLocked(name) {
			if _, isGraph := t.effectivePropertyGraphsLocked()[name]; isGraph {
				return nil, wrongPropertyGraphObjectType("DROP SEQUENCE", name, st.Pos)
			}
			if st.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
		var ownerTable, ownerColumn string
		if t.ddl != nil && t.ddl.shadowSequences[name] != nil {
			ownerTable = t.ddl.shadowSequences[name].meta.OwnerTable
			ownerColumn = t.ddl.shadowSequences[name].meta.OwnerColumn
		} else if sm := d.catalog.Sequences[name]; sm != nil {
			ownerTable = sm.OwnerTable
			ownerColumn = sm.OwnerColumn
		}
		if ownerTable != "" {
			if _, tblExists := effTables[ownerTable]; tblExists {
				return nil, fmt.Errorf("%w: cannot drop sequence %q because column %s.%s requires it", ErrDependentObjects, name, ownerTable, ownerColumn)
			}
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		t.recordBaseSequenceLocked(name)
		delete(ddl.shadowSequences, name)
		delete(ddl.createdSequences, name)
		ddl.droppedSequences[name] = true
		ddl.opCount++
		return result{}, nil

	default:
		return nil, fmt.Errorf("vibedb: invalid sequence DDL")
	}
}

func applyAlterSequenceOptions(
	name string,
	baseMeta sequenceMeta,
	curVal int64,
	curCalled bool,
	opts sqlast.SequenceOptions,
) (sequenceMeta, int64, bool, error) {
	updated := baseMeta
	dt := updated.DataType
	if dt == "" {
		dt = "BIGINT"
	}
	if opts.HasDataType {
		dt = opts.DataType
		updated.DataType = dt
	}
	typeMin, typeMax := sequenceTypeBounds(dt)
	if opts.HasIncrement {
		if opts.Increment == 0 {
			return sequenceMeta{}, 0, false, fmt.Errorf("%w: INCREMENT must not be zero", ErrInvalidSequenceDefinition)
		}
		updated.Increment = opts.Increment
	}
	if opts.NoMinValue {
		if updated.Increment > 0 {
			updated.MinValue = 1
		} else {
			updated.MinValue = typeMin
		}
	} else if opts.HasMinValue {
		updated.MinValue = opts.MinValue
	}
	if opts.NoMaxValue {
		if updated.Increment > 0 {
			updated.MaxValue = typeMax
		} else {
			updated.MaxValue = -1
		}
	} else if opts.HasMaxValue {
		updated.MaxValue = opts.MaxValue
	}
	if opts.HasDataType {
		if updated.MinValue < typeMin {
			updated.MinValue = typeMin
		}
		if updated.MaxValue > typeMax {
			updated.MaxValue = typeMax
		}
	}
	if updated.MinValue >= updated.MaxValue {
		return sequenceMeta{}, 0, false, fmt.Errorf("%w: MINVALUE (%d) must be less than MAXVALUE (%d)", ErrInvalidSequenceDefinition, updated.MinValue, updated.MaxValue)
	}
	if opts.HasStart {
		if opts.Start < updated.MinValue || opts.Start > updated.MaxValue {
			return sequenceMeta{}, 0, false, fmt.Errorf("%w: START value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", ErrInvalidSequenceDefinition, opts.Start, updated.MinValue, updated.MaxValue)
		}
		updated.Start = opts.Start
	} else {
		if updated.Start < updated.MinValue {
			updated.Start = updated.MinValue
		} else if updated.Start > updated.MaxValue {
			updated.Start = updated.MaxValue
		}
	}
	if opts.HasCache {
		if opts.Cache < 1 {
			return sequenceMeta{}, 0, false, fmt.Errorf("%w: CACHE (%d) must be greater than zero", ErrInvalidSequenceDefinition, opts.Cache)
		}
		updated.Cache = opts.Cache
	}
	if opts.HasCycle {
		updated.Cycle = opts.Cycle
	}
	if opts.HasOwnedBy {
		if opts.OwnedByNone {
			updated.OwnerTable = ""
			updated.OwnerColumn = ""
		} else {
			updated.OwnerTable = opts.OwnedByTable
			updated.OwnerColumn = opts.OwnedByColumn
		}
	}
	newCur := curVal
	newCalled := curCalled
	if opts.HasRestart {
		if opts.HasRestartValue {
			if opts.RestartValue < updated.MinValue || opts.RestartValue > updated.MaxValue {
				return sequenceMeta{}, 0, false, fmt.Errorf("%w: RESTART value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", ErrInvalidSequenceDefinition, opts.RestartValue, updated.MinValue, updated.MaxValue)
			}
			newCur = opts.RestartValue
		} else {
			newCur = updated.Start
		}
		newCalled = false
	} else if newCur < updated.MinValue || newCur > updated.MaxValue {
		return sequenceMeta{}, 0, false, fmt.Errorf("%w: sequence %q current value (%d) is out of new bounds [%d, %d]", ErrSequenceValueOutOfRange, name, newCur, updated.MinValue, updated.MaxValue)
	}
	updated.PersistedValue = newCur
	updated.IsCalled = newCalled
	return updated, newCur, newCalled, nil
}

// Shadow sequence runtime operations for connSeqSession (Read-Your-Own-DDL).
func (d *txDDLState) nextShadowSequenceValue(name string) (int64, bool, error) {
	if d == nil {
		return 0, false, nil
	}
	name = normalizeSequenceName(name)
	if d.droppedSequences[name] {
		return 0, true, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
	}
	seq, ok := d.shadowSequences[name]
	if !ok || seq == nil {
		return 0, false, nil
	}
	seq.mu.Lock()
	defer seq.mu.Unlock()
	var next int64
	if !seq.curCalled {
		next = seq.curValue
	} else {
		var err error
		next, _, err = stepSequenceValue(seq.name, seq.curValue, seq.meta.Increment, seq.meta.MinValue, seq.meta.MaxValue, seq.meta.Cycle)
		if err != nil {
			return 0, true, err
		}
	}
	seq.curValue = next
	seq.curCalled = true
	seq.meta.PersistedValue = next
	seq.meta.IsCalled = true
	return next, true, nil
}

func (d *txDDLState) setShadowSequenceValue(name string, value int64, isCalled bool) (int64, bool, error) {
	if d == nil {
		return 0, false, nil
	}
	name = normalizeSequenceName(name)
	if d.droppedSequences[name] {
		return 0, true, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
	}
	seq, ok := d.shadowSequences[name]
	if !ok || seq == nil {
		return 0, false, nil
	}
	seq.mu.Lock()
	defer seq.mu.Unlock()
	if value < seq.meta.MinValue || value > seq.meta.MaxValue {
		return 0, true, fmt.Errorf("%w: setval: value %d is out of bounds for sequence %q (%d..%d)", ErrSequenceValueOutOfRange, value, seq.name, seq.meta.MinValue, seq.meta.MaxValue)
	}
	seq.curValue = value
	seq.curCalled = isCalled
	seq.meta.PersistedValue = value
	seq.meta.IsCalled = isCalled
	return value, true, nil
}

func (d *txDDLState) shadowSequenceExists(name string) (exists bool, handled bool) {
	if d == nil {
		return false, false
	}
	name = normalizeSequenceName(name)
	if d.droppedSequences[name] {
		return false, true
	}
	if _, ok := d.shadowSequences[name]; ok {
		return true, true
	}
	return false, false
}

// --- Atomic Commit of Transactional DDL + DML under d.mu.Lock() ---

func (t *tx) commitWithDDL() error {
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return err
	}
	t.releaseSnapshots()

	d := t.conn.db
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if err := t.checkDistributedTargetLocked(); err != nil {
		return err
	}

	ddl := t.ddl
	// 1. Catalog-revision CAS conflict detection on all touched base tables, views, and sequences.
	for name, base := range ddl.baseTables {
		cur := d.tables[name]
		if !base.existed {
			if cur != nil {
				return fmt.Errorf("%w: table %q was created concurrently", ErrTransactionConflict, name)
			}
			continue
		}
		if cur == nil || cur != base.incarnation || cur.schemaRev != base.schemaRev {
			return fmt.Errorf("%w: table %q schema was modified concurrently", ErrTransactionConflict, name)
		}
	}
	for name, baseView := range ddl.baseViews {
		if d.catalog.Views[name] != baseView {
			return fmt.Errorf("%w: view %q was modified concurrently", ErrTransactionConflict, name)
		}
	}
	for name, baseGraph := range ddl.basePropertyGraphs {
		if d.catalog.PropertyGraphs[name] != baseGraph {
			return fmt.Errorf("%w: property graph %q was modified concurrently", ErrTransactionConflict, name)
		}
	}
	for name, baseSeq := range ddl.baseSequences {
		curSeq := d.catalog.Sequences[name]
		if !baseSeq.existed {
			if curSeq != nil {
				return fmt.Errorf("%w: sequence %q was created concurrently", ErrTransactionConflict, name)
			}
			continue
		}
		if curSeq == nil || curSeq.Generation != baseSeq.generation {
			return fmt.Errorf("%w: sequence %q was modified concurrently", ErrTransactionConflict, name)
		}
	}

	// 2. Serializable read-set checks on untouched existing tables.
	if t.isolation == IsolationSerializable {
		readNames := make([]string, 0, len(t.tables))
		for name, state := range t.tables {
			if state == nil || (!state.serialReadCoarse && len(state.serialReadOrder) == 0) {
				continue
			}
			if info, managed := ddl.tableInfo[name]; managed && info.originName == "" {
				continue
			}
			readNames = append(readNames, name)
		}
		slices.Sort(readNames)
		for _, name := range readNames {
			state := t.tables[name]
			origName := name
			if info, managed := ddl.tableInfo[name]; managed && info.originName != "" {
				origName = info.originName
			}
			tbl := d.tables[origName]
			if tbl == nil {
				return fmt.Errorf("%w: serializable read table %q was dropped after BEGIN", ErrTransactionConflict, origName)
			}
			if state.conflicts != nil {
				if state.serialReadCoarse {
					if state.conflicts.changedSince(state.conflictRevision) {
						return fmt.Errorf("%w: serializable read table %q changed after BEGIN", ErrTransactionConflict, origName)
					}
					continue
				}
				key, historyOverflow, conflict := state.conflicts.conflict(state.conflictRevision, state.serialReadOrder)
				if conflict {
					if historyOverflow {
						return fmt.Errorf("%w: serializable read table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, origName)
					}
					return fmt.Errorf("%w: serializable read table %q key %q changed after BEGIN", ErrTransactionConflict, origName, key)
				}
			}
		}
	}

	// 3. Classify every table action and validate DML conflicts on existing tables.
	// Note: tables created AND later dropped in this tx have originName == "" and
	// are absent from ddl.tableInfo & ddl.droppedOrigNames, so they coalesce to
	// a clean no-op with zero I/O!
	type ddlTablePlan struct {
		finalName          string
		originName         string
		state              *txTable
		oldTable           *table
		candidate          *table
		needsNewStorage    bool
		copyExisting       bool
		recomputeGenerated bool
	}

	var ddlPlans []ddlTablePlan
	var dmlOnlyDirty []commitDirtyTable
	replacedOrigNames := make(map[string]bool)

	sortedTableNames := make([]string, 0, len(t.tables))
	for name := range t.tables {
		sortedTableNames = append(sortedTableNames, name)
	}
	slices.Sort(sortedTableNames)

	for _, name := range sortedTableNames {
		state := t.tables[name]
		if state == nil {
			continue
		}
		info, managed := ddl.tableInfo[name]
		if !managed {
			if !stateHasDirtyOverlay(state) {
				continue
			}
			tbl := d.tables[name]
			if tbl == nil || tbl != state.incarnation {
				return fmt.Errorf("%w: table %q was dropped or replaced after BEGIN", ErrTransactionConflict, name)
			}
			key, historyOverflow, conflict := t.writeConflict(state)
			if conflict {
				if historyOverflow {
					return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, name)
				}
				return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, name, key)
			}
			dmlOnlyDirty = append(dmlOnlyDirty, commitDirtyTable{name: name, state: state, table: tbl})
			continue
		}

		// Shadow-managed table (newly created or altered/truncated/renamed).
		var oldTbl *table
		if info.originName != "" {
			oldTbl = d.tables[info.originName]
			if oldTbl == nil {
				return fmt.Errorf("%w: table %q was dropped concurrently", ErrTransactionConflict, info.originName)
			}
			if !info.truncated && stateHasDirtyOverlay(state) && state.conflicts != nil {
				key, historyOverflow, conflict := t.writeConflict(state)
				if conflict {
					if historyOverflow {
						return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, info.originName)
					}
					return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, info.originName, key)
				}
				if oldTbl.collection != nil {
					if err := t.validateWriteSet(oldTbl.collection, info.originName, state); err != nil {
						return err
					}
				}
			}
			replacedOrigNames[info.originName] = true
		}

		hasRows := txTableHasLivePendingRows(state)
		needsStorage := false
		copyExisting := false
		if info.originName == "" {
			// Newly created table: materialize durable file if it has rows or is a populated matview.
			needsStorage = hasRows || (state.incarnation.meta.isMaterializedView() && state.incarnation.meta.MaterializedView.Populated)
			copyExisting = false
		} else if info.truncated {
			// Truncated existing table: rebuild empty (plus any post-truncate pending rows).
			needsStorage = oldTbl.collection != nil || hasRows
			copyExisting = false
		} else {
			// Altered / indexed / renamed existing table.
			needsStorage = oldTbl.collection != nil || hasRows
			copyExisting = oldTbl.collection != nil
		}

		ddlPlans = append(ddlPlans, ddlTablePlan{
			finalName:          name,
			originName:         info.originName,
			state:              state,
			oldTable:           oldTbl,
			needsNewStorage:    needsStorage,
			copyExisting:       copyExisting,
			recomputeGenerated: info.recomputeGenerated,
		})
	}

	// Collect purely dropped original tables.
	var dropOrigNames []string
	for origName := range ddl.droppedOrigNames {
		if _, ok := d.tables[origName]; ok {
			dropOrigNames = append(dropOrigNames, origName)
		}
	}
	slices.Sort(dropOrigNames)

	// Check if the entire transaction coalesced to a complete no-op!
	hasViewChanges := len(ddl.createdViews) > 0 || len(ddl.droppedViews) > 0
	hasPropertyGraphChanges := len(ddl.createdPropertyGraphs) > 0 || len(ddl.droppedPropertyGraphs) > 0
	hasSeqChanges := len(ddl.shadowSequences) > 0 || len(ddl.droppedSequences) > 0
	if len(ddlPlans) == 0 && len(dropOrigNames) == 0 && len(dmlOnlyDirty) == 0 && !hasViewChanges && !hasPropertyGraphChanges && !hasSeqChanges && t.distributedTarget == nil {
		return nil
	}

	// Check retirement capacity before creating any storage files.
	retireCount := 0
	for _, origName := range dropOrigNames {
		if old := d.tables[origName]; old != nil && (old.collection != nil || old.file != nil) {
			retireCount++
		}
	}
	for i := range ddlPlans {
		if ddlPlans[i].oldTable != nil && ddlPlans[i].needsNewStorage &&
			(ddlPlans[i].oldTable.collection != nil || ddlPlans[i].oldTable.file != nil) {
			retireCount++
		}
	}
	if retireCount > 0 {
		if err := d.checkRetirementCapacityLocked(retireCount); err != nil {
			return err
		}
	}

	// 4. Build all candidate tables and their durable tables in temp files BEFORE mutating d.tables/d.catalog!
	var builtCandidates []*table
	discardBuilt := func() {
		for _, c := range builtCandidates {
			_ = d.discardTableStorageLocked("", c)
		}
	}
	for i := range ddlPlans {
		plan := &ddlPlans[i]
		candMeta := cloneTableMeta(plan.state.incarnation.meta)
		if plan.needsNewStorage || plan.originName == "" {
			identity, idErr := d.newStorageIdentityLocked()
			if idErr != nil {
				discardBuilt()
				return idErr
			}
			candMeta.Storage = identity
			candMeta.Materialized = false
		}
		cand := &table{
			meta:      candMeta,
			schema:    plan.state.schema,
			primary:   plan.state.primary,
			primaries: slices.Clone(plan.state.incarnation.primaries),
			schemaRev: d.nextTableSchemaRevLocked(),
		}
		if err := cand.initColumnarLayout(); err != nil {
			discardBuilt()
			return err
		}
		if err := durable.ValidateOptions(durableOptions(cand)); err != nil {
			discardBuilt()
			return fmt.Errorf("vibedb: commit table %q cannot be represented durably: %w", plan.finalName, err)
		}
		if plan.needsNewStorage {
			if err := d.buildTxDDLStorageLocked(
				backgroundContext, cand, plan.oldTable, plan.state,
				plan.copyExisting, plan.recomputeGenerated,
			); err != nil {
				discardBuilt()
				return transactionBatchError(err)
			}
			builtCandidates = append(builtCandidates, cand)
		} else if plan.oldTable != nil {
			// Metadata-only update on unmaterialized existing table (table == nil).
			cand.meta.Storage = plan.oldTable.meta.Storage
			cand.meta.Materialized = false
		}
		plan.candidate = cand
	}

	// 5. Commit dmlOnlyDirty tables (tables untouched by DDL in this tx).
	if len(dmlOnlyDirty) > 0 {
		for i := range dmlOnlyDirty {
			if dmlOnlyDirty[i].table.collection != nil {
				continue
			}
			if _, err := d.materializeLocked(dmlOnlyDirty[i].name, nil); err != nil {
				discardBuilt()
				return transactionBatchError(err)
			}
			dmlOnlyDirty[i].table = d.tables[dmlOnlyDirty[i].name]
		}
		for i := range dmlOnlyDirty {
			if err := t.validateWriteSet(dmlOnlyDirty[i].table.collection, dmlOnlyDirty[i].name, dmlOnlyDirty[i].state); err != nil {
				discardBuilt()
				return err
			}
		}
		for i := range dmlOnlyDirty {
			if err := validateTransactionUniqueCommit(dmlOnlyDirty[i].table, dmlOnlyDirty[i].state); err != nil {
				discardBuilt()
				return err
			}
		}
		if err := t.validateForeignKeysAtCommitLocked(dmlOnlyDirty); err != nil {
			discardBuilt()
			return err
		}
		if len(dmlOnlyDirty) == 1 && t.distributedTarget == nil {
			if err := t.commitOneTable(dmlOnlyDirty[0].name, dmlOnlyDirty[0].table, dmlOnlyDirty[0].state); err != nil {
				discardBuilt()
				return err
			}
		} else {
			if err := t.commitManyTables(dmlOnlyDirty); err != nil {
				discardBuilt()
				return err
			}
		}
	}

	// 6. Detach replaced/dropped tables and adopt newly built tables in d.txnLog.
	var detachedOld []*durable.Table
	var adoptedNew []*durable.Table
	rollbackTxnLog := func() error {
		var rErr error
		for _, col := range adoptedNew {
			if err := d.txnLog.DetachTable(col); err != nil {
				rErr = errors.Join(rErr, err)
			}
		}
		for _, col := range detachedOld {
			if err := d.txnLog.AdoptTable(col); err != nil {
				d.retainTxnReattachLocked(col)
				rErr = errors.Join(rErr, err)
			}
		}
		return rErr
	}
	if d.txnLog != nil {
		for _, origName := range dropOrigNames {
			if old := d.tables[origName]; old != nil && old.collection != nil {
				if err := d.txnLog.DetachTable(old.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				detachedOld = append(detachedOld, old.collection)
			}
		}
		for i := range ddlPlans {
			plan := &ddlPlans[i]
			if plan.oldTable != nil && plan.needsNewStorage && plan.oldTable.collection != nil {
				if err := d.txnLog.DetachTable(plan.oldTable.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				detachedOld = append(detachedOld, plan.oldTable.collection)
			}
			if plan.candidate != nil && plan.candidate.collection != nil {
				if err := d.txnLog.AdoptTable(plan.candidate.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				adoptedNew = append(adoptedNew, plan.candidate.collection)
			}
		}
	}

	// 7. Save rollback snapshot of in-memory catalog maps before cutting over.
	savedTables := cloneMap(d.tables)
	savedCatalogTables := cloneMap(d.catalog.Tables)
	savedCatalogViews := cloneMap(d.catalog.Views)
	savedCatalogPropertyGraphs := cloneMap(d.catalog.PropertyGraphs)
	savedPropertyGraphs := cloneMap(d.propertyGraphs)
	savedCatalogSeqs := cloneMap(d.catalog.Sequences)
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	grantsChanged := false

	// Apply drops of original tables.
	for _, origName := range dropOrigNames {
		old := d.tables[origName]
		if old != nil && (old.collection != nil || old.file != nil) {
			storagePath := d.tablePathForMeta(old.meta)
			d.retired = append(d.retired, retiredTable{
				name: origName, path: storagePath,
				journal: durable.RecoveryJournalPath(storagePath),
				file:    old.file, collection: old.collection,
			})
		}
		delete(d.tables, origName)
		delete(d.catalog.Tables, origName)
		if d.removeObjectGrantsLocked(origName) {
			grantsChanged = true
		}
	}

	// Apply altered / renamed / newly created tables.
	for i := range ddlPlans {
		plan := &ddlPlans[i]
		if plan.oldTable != nil {
			if plan.needsNewStorage && (plan.oldTable.collection != nil || plan.oldTable.file != nil) {
				storagePath := d.tablePathForMeta(plan.oldTable.meta)
				d.retired = append(d.retired, retiredTable{
					name: plan.originName, path: storagePath,
					journal: durable.RecoveryJournalPath(storagePath),
					file:    plan.oldTable.file, collection: plan.oldTable.collection,
				})
			}
			if plan.originName != plan.finalName {
				delete(d.tables, plan.originName)
				delete(d.catalog.Tables, plan.originName)
				if d.renameObjectGrantsLocked(plan.originName, plan.finalName) {
					grantsChanged = true
				}
			}
		}
		d.tables[plan.finalName] = plan.candidate
		d.catalog.Tables[plan.finalName] = plan.candidate.meta
	}

	// Apply views.
	if hasViewChanges {
		if d.catalog.Views == nil {
			d.catalog.Views = make(map[string]*viewMeta)
		}
		for viewName := range ddl.droppedViews {
			delete(d.catalog.Views, viewName)
			if d.removeObjectGrantsLocked(viewName) {
				grantsChanged = true
			}
		}
		for viewName := range ddl.createdViews {
			if vm, ok := t.views[viewName]; ok && vm != nil {
				d.catalog.Views[viewName] = vm
			}
		}
	}

	// Apply persistent property graphs.
	if hasPropertyGraphChanges {
		if d.catalog.PropertyGraphs == nil {
			d.catalog.PropertyGraphs = make(map[string]*propertyGraphMeta)
		}
		if d.propertyGraphs == nil {
			d.propertyGraphs = make(map[string]*propertyGraph)
		}
		for gName := range ddl.droppedPropertyGraphs {
			delete(d.catalog.PropertyGraphs, gName)
			delete(d.propertyGraphs, gName)
		}
		for gName := range ddl.createdPropertyGraphs {
			if gm, ok := t.propertyGraphs[gName]; ok && gm != nil {
				compiled, cErr := compilePropertyGraphFromMeta(gName, gm)
				if cErr != nil {
					d.tables = savedTables
					d.catalog.Tables = savedCatalogTables
					d.catalog.Views = savedCatalogViews
					d.catalog.PropertyGraphs = savedCatalogPropertyGraphs
					d.propertyGraphs = savedPropertyGraphs
					d.catalog.Sequences = savedCatalogSeqs
					d.catalog.Grants = savedGrants
					d.retired = d.retired[:retiredBefore]
					d.catalogWritePending = previousPending
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(cErr, rErr)
				}
				d.catalog.PropertyGraphs[gName] = gm
				d.propertyGraphs[gName] = compiled
			}
		}
	}

	// Apply sequences into d.catalog.Sequences.
	type committedSeqUpdate struct {
		name      string
		meta      sequenceMeta
		curValue  int64
		curCalled bool
	}
	var seqUpdates []committedSeqUpdate
	var droppedSeqNames []string
	if hasSeqChanges {
		if d.catalog.Sequences == nil {
			d.catalog.Sequences = make(map[string]*sequenceMeta)
		}
		for seqName := range ddl.droppedSequences {
			if _, stillShadow := ddl.shadowSequences[seqName]; stillShadow {
				continue
			}
			if _, existed := d.catalog.Sequences[seqName]; existed {
				delete(d.catalog.Sequences, seqName)
				droppedSeqNames = append(droppedSeqNames, seqName)
			}
		}
		shadowSeqNames := make([]string, 0, len(ddl.shadowSequences))
		for seqName := range ddl.shadowSequences {
			shadowSeqNames = append(shadowSeqNames, seqName)
		}
		slices.Sort(shadowSeqNames)
		for _, seqName := range shadowSeqNames {
			rt := ddl.shadowSequences[seqName]
			if rt == nil {
				continue
			}
			d.seqGen++
			rt.mu.Lock()
			metaCopy := rt.meta
			metaCopy.Generation = d.seqGen
			metaCopy.PersistedValue = rt.curValue
			metaCopy.IsCalled = rt.curCalled
			curVal := rt.curValue
			curCalled := rt.curCalled
			rt.mu.Unlock()
			metaPtr := new(sequenceMeta)
			*metaPtr = metaCopy
			d.catalog.Sequences[seqName] = metaPtr
			seqUpdates = append(seqUpdates, committedSeqUpdate{
				name: seqName, meta: metaCopy, curValue: curVal, curCalled: curCalled,
			})
		}
	}

	// 8. Atomically persist the entire catalog cut!
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		d.tables = savedTables
		d.catalog.Tables = savedCatalogTables
		d.catalog.Views = savedCatalogViews
		d.catalog.PropertyGraphs = savedCatalogPropertyGraphs
		d.propertyGraphs = savedPropertyGraphs
		d.catalog.Sequences = savedCatalogSeqs
		d.catalog.Grants = savedGrants
		d.retired = d.retired[:retiredBefore]
		d.catalogWritePending = previousPending
		rErr := rollbackTxnLog()
		discardBuilt()
		return errors.Join(persistErr, rErr)
	}

	// Update live runtime sequence map & persisted sequence state file.
	if len(droppedSeqNames) > 0 || len(seqUpdates) > 0 {
		d.seqMu.Lock()
		if d.sequences == nil {
			d.sequences = make(map[string]*runtimeSequence)
		}
		for _, seqName := range droppedSeqNames {
			if rt, ok := d.sequences[seqName]; ok {
				rt.mu.Lock()
				rt.dropped = true
				rt.mu.Unlock()
				delete(d.sequences, seqName)
			}
		}
		for _, upd := range seqUpdates {
			if rt, ok := d.sequences[upd.name]; ok {
				rt.mu.Lock()
				rt.meta = upd.meta
				rt.curValue = upd.curValue
				rt.curCalled = upd.curCalled
				rt.logRemaining = 0
				rt.dropped = false
				rt.mu.Unlock()
			} else {
				d.sequences[upd.name] = &runtimeSequence{
					name:      upd.name,
					meta:      upd.meta,
					curValue:  upd.curValue,
					curCalled: upd.curCalled,
				}
			}
		}
		d.seqMu.Unlock()
		if len(droppedSeqNames) > 0 {
			_ = d.deletePersistedSequenceEntries(droppedSeqNames)
		}
		for _, upd := range seqUpdates {
			_ = d.persistSequenceEntry(upd.name, upd.curValue, upd.curCalled, upd.meta.Generation)
		}
	}

	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	d.advanceLayoutEpochLocked()
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func txTableHasLivePendingRows(state *txTable) bool {
	if state == nil {
		return false
	}
	for wi := range state.writes.count() {
		if _, m := state.writes.at(wi); !m.remove {
			return true
		}
	}
	return false
}

// buildTxDDLStorageLocked builds and publishes a fresh durable.Table for
// candidate containing (old committed rows if copyExisting, overlaid with
// state.pending) validated against candidate's schema and indexes.
func (d *database) buildTxDDLStorageLocked(
	ctx context.Context,
	candidate *table,
	old *table,
	state *txTable,
	copyExisting bool,
	recomputeGenerated bool,
) error {
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	path := d.tablePathForMeta(candidate.meta)
	file, err := createPublishableTableTemp(d.dataDir, "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, durableOptions(candidate))
	if err == nil {
		batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
		batchBytes := 0
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if candidate.isColumnar() {
				if putErr := putColumnarSeeds(candidate, collection, batch); putErr != nil {
					return putErr
				}
			} else if updateErr := collection.Update(func(write *durable.WriteBatch) error {
				for i := range batch {
					if putErr := write.Put([]byte(batch[i].key), batch[i].document); putErr != nil {
						return putErr
					}
				}
				return nil
			}); updateErr != nil {
				return updateErr
			}
			for i := range batch {
				batch[i] = seedDocument{}
			}
			batch = batch[:0]
			batchBytes = 0
			return nil
		}
		emitDoc := func(key string, doc []byte) error {
			entryBytes := len(key) + len(doc)
			if entryBytes > collection.MaxBatchBytes() {
				return durable.ErrBatchTooLarge
			}
			if len(batch) == collection.MaxBatchDocuments() ||
				batchBytes > collection.MaxBatchBytes()-entryBytes {
				if flushErr := flush(); flushErr != nil {
					return flushErr
				}
			}
			batch = append(batch, seedDocument{key: key, document: doc})
			batchBytes += entryBytes
			return nil
		}

		if copyExisting && old != nil && old.collection != nil {
			var snap *durable.Snapshot
			snap, err = old.collection.Snapshot()
			if err == nil {
				err = rangeTableSnapshotRaw(old, snap, collection.MaxKeyBytes(), func(key, document []byte) error {
					if cpErr := contextCheckpoint(ctx); cpErr != nil {
						return cpErr
					}
					ks := string(key)
					if m, shadowed := state.writes.get(ks); shadowed {
						if m.remove {
							return nil
						}
						return emitDoc(ks, m.document())
					}
					docCopy := append([]byte(nil), document...)
					if recomputeGenerated {
						var genErr error
						docCopy, genErr = applyGeneratedColumns(docCopy, candidate.meta, collection.MaxDocumentBytes(), false)
						if genErr != nil {
							return genErr
						}
					}
					return emitDoc(ks, docCopy)
				})
				if closeErr := snap.Close(); closeErr != nil {
					err = errors.Join(err, closeErr)
				}
			}
		}
		if err == nil {
			for wi := range state.writes.count() {
				key, m := state.writes.at(wi)
				if m.remove {
					continue
				}
				if copyExisting && old != nil && old.collection != nil && m.existed {
					// Already emitted above during snapshot range.
					continue
				}
				if err = emitDoc(key, m.document()); err != nil {
					break
				}
			}
		}
		if err == nil {
			err = flush()
		}
	}
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, durableOptions(candidate),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish transactional DDL SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}

// --- Shadow Introspection Helpers for Session.Tables / Session.Views ---

func (t *tx) shadowTablesInfoLocked() []TableInfo {
	eff := t.effectiveTablesLocked()
	out := make([]TableInfo, 0, len(eff))
	for name, tbl := range eff {
		if tbl == nil || tbl.meta == nil {
			continue
		}
		out = append(out, tableInfoFromMeta(name, tbl.meta))
	}
	slices.SortFunc(out, func(a, b TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (t *tx) shadowViewsInfoLocked() []ViewInfo {
	out := make([]ViewInfo, 0, len(t.views))
	for name, meta := range t.views {
		if meta == nil {
			continue
		}
		out = append(out, ViewInfo{
			Name:    name,
			Query:   meta.Query,
			Columns: slices.Clone(meta.Columns),
			Outputs: slices.Clone(meta.Outputs),
		})
	}
	slices.SortFunc(out, func(a, b ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (t *tx) hasReferencingShadowForeignKeysLocked(tableName string) bool {
	eff := t.effectiveTablesLocked()
	for _, tbl := range eff {
		if tbl == nil || tbl.meta == nil {
			continue
		}
		for _, fk := range tbl.meta.ForeignKeys {
			if fk.RefTable == tableName {
				return true
			}
		}
	}
	return false
}

func (t *tx) referencingShadowForeignKeysLocked(targetTable string) []referencingFK {
	eff := t.effectiveTablesLocked()
	var names []string
	for name, tbl := range eff {
		if tbl == nil || tbl.meta == nil || len(tbl.meta.ForeignKeys) == 0 {
			continue
		}
		for i := range tbl.meta.ForeignKeys {
			if tbl.meta.ForeignKeys[i].RefTable == targetTable {
				names = append(names, name)
				break
			}
		}
	}
	slices.Sort(names)
	var out []referencingFK
	for _, name := range names {
		tbl := eff[name]
		for _, fk := range tbl.meta.ForeignKeys {
			if fk.RefTable == targetTable {
				out = append(out, referencingFK{childTable: name, fk: fk})
			}
		}
	}
	return out
}

// Unused import guard for byteview (keep file clean).
var _ = byteview.Bytes
