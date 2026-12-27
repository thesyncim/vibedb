package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

type txMutation struct {
	// bytes is the staged row image. It is reached only through document
	// and the txTable setters so its backing storage can change without
	// touching readers.
	bytes            []byte
	remove           bool
	existed          bool
	conflictRevision uint64
}

// document returns the staged row image. The slice is valid until the next
// write to this entry or the end of the transaction, whichever comes first.
func (m *txMutation) document() []byte { return m.bytes }

// stagedTxMutation is one statement-local mutation. existed is resolved for
// every new pending key before any entry is applied, so a failed snapshot read
// cannot leave half of one SQL statement visible in the transaction overlay.
type stagedTxMutation struct {
	key      string
	document []byte
	remove   bool
	existed  bool
}

type primaryMutationGuard struct {
	relation string
	keys     []string
}

type txDMLWork struct {
	insert      insertWork
	change      changeWork
	staged      []stagedTxMutation
	batch, keys []byte
}

// recycle empties the buffers for the next statement and drops each one that
// grew past its bound. The rows of insert's batches are bounded already.
func (w *txDMLWork) recycle() {
	if cap(w.staged) > 512 {
		w.staged = nil
	}
	if w.batch = w.batch[:0]; cap(w.batch) > maxRetainedFlatInsertBuf {
		w.batch = nil
	}
	if w.keys = w.keys[:0]; cap(w.keys) > 64<<10 {
		w.keys = nil
	}
}

type txTable struct {
	work            *txDMLWork
	access          *txTableAccess
	readCut         *driverReadCut
	readRelation    driverRelationID
	filterSource    query.FileFilterSource
	name            string
	incarnation     *table
	snapshot        *durable.Snapshot
	refreshSnapshot *durable.Snapshot
	// idleSnapshot is a closed snapshot kept for its buffers while a live
	// point cut leaves both snapshots above unused.
	idleSnapshot    *durable.Snapshot
	refreshCaptured bool
	// livePointCut marks a READ COMMITTED single-key mutation cut backed by
	// lock-free Table.AppendRaw / Table.ContainsKey instead of a materialized
	// Snapshot, avoiding an eager compact-stripe fold on every autocommit
	// INSERT/UPDATE/DELETE. Any later scan or non-point statement replaces it
	// with a real snapshot via refreshStatementCut.
	livePointCut     bool
	readAck          durable.WriteAck
	refreshLivePoint bool
	writes           txWriteSet
	// pointBacked is the bounded replicated point-read source. It owns one
	// detached document (or an explicit miss) and deliberately has no durable
	// snapshot. appendRaw is the only physical lookup used by candidate-key
	// execution, so the exact key is the complete source boundary.
	pointBacked   bool
	pointKey      string
	pointDocument []byte
	pointFound    bool
	primaryKey    string
	primaryKeys   []string
	primary       vibejson.CompiledPointer
	schema        *store.Schema
	uniqueIndexes []indexMeta
	limits        durable.Options
	// batchDocuments and batchBytes are one durable batch's capacity. A
	// write set past it spills, so that it commits through sorted ingest.
	batchDocuments     int
	batchBytes         int
	conflicts          *txConflictClock
	conflictRevision   uint64
	statementRevision  uint64
	serialReadCoarse   bool
	serialReadSet      *bytemap.Set
	serialReadOrder    []string
	serialReadBytes    int
	serialReadArena    []byte
	serialReadChunks   [][]byte
	serialReadRetained int
	overlaySource      query.FileOverlaySource
	emptyDocs          store.Segment
	existenceScratch   []byte
	validationTape     []vibejson.IndexEntry
	stagedBytes        int
	// highWaterKeys and highWaterBytes track peak overlay occupancy for
	// admission. ROLLBACK TO restores order and stagedBytes but does not lower
	// these watermarks.
	highWaterKeys  int
	highWaterBytes int
	keyChunk       []byte
	keyChunks      [][]byte
	docChunk       []byte
	docChunks      [][]byte
	truncated      bool
	copySorted     bool
	copyBulk       bool
	copyBytes      uint64
	copySegLens    []uint16
	copyHoleLens   []uint16
	copyHoleLensOK bool
	copyHoleCount  int
	copySlab       *txCopyBulkSlab
	copyWide       *wideColumnarCopyWriter
}

// tx owns one coherent generation-leased cut. Read Committed replaces its base
// snapshots at statement boundaries; fixed-cut modes retain the BEGIN cut. The
// dirty set is every table with a non-empty overlay; COMMIT validates each
// target and publishes through Table.Update or UpdateTables.
type txRefreshStaged struct {
	idx     *bytemap.Table[uint32]
	entries []*txTable
}

func (s *txRefreshStaged) len() int {
	return len(s.entries)
}

func (s *txRefreshStaged) get(name string) *txTable {
	if len(s.entries) == 0 {
		return nil
	}
	if s.idx != nil {
		if i, ok := s.idx.GetString(name); ok {
			return s.entries[i]
		}
		return nil
	}
	for _, st := range s.entries {
		if st != nil && st.name == name {
			return st
		}
	}
	return nil
}

func (s *txRefreshStaged) put(name string, state *txTable) {
	if s.idx != nil {
		if i, ok := s.idx.GetString(name); ok {
			s.entries[i] = state
			return
		}
		i := uint32(len(s.entries))
		s.entries = append(s.entries, state)
		s.idx.PutString(name, i)
		return
	}
	for i, existing := range s.entries {
		if existing != nil && existing.name == name {
			s.entries[i] = state
			return
		}
	}
	if len(s.entries) >= 8 {
		s.idx = bytemap.NewTable[uint32](len(s.entries) + 8)
		for i, existing := range s.entries {
			if existing != nil {
				s.idx.PutString(existing.name, uint32(i))
			}
		}
		i := uint32(len(s.entries))
		s.entries = append(s.entries, state)
		s.idx.PutString(name, i)
		return
	}
	s.entries = append(s.entries, state)
}

func (s *txRefreshStaged) reset() {
	if len(s.entries) > 0 {
		clear(s.entries)
		if cap(s.entries) > 32 {
			s.entries = nil
			s.idx = nil
			return
		}
		s.entries = s.entries[:0]
	}
	if s.idx != nil {
		if s.idx.Len() > 32 {
			s.idx = nil
		} else {
			s.idx.Reset()
		}
	}
}

type tx struct {
	mutationCtx       cooperativeContext
	native            bool
	markSpare         [8]*txMarkScratch // a trigger that writes nests several
	borrowedSnapshots bool
	conn              *conn
	// shellsKept reports that this transaction's table shells were already
	// retained by releaseSnapshots. Commit releases read leases before the
	// write fence and finish releases again; without this guard every shell
	// would be kept twice, and the next multi-table transaction would
	// borrow the same shell for two tables, aliasing their leases.
	shellsKept     bool
	tables         map[string]*txTable
	views          map[string]*viewMeta
	propertyGraphs map[string]*propertyGraphMeta
	layoutEpoch    *catalogLayoutEpoch
	refreshStates  []*txTable
	refreshStaged  txRefreshStaged
	savepoints     []savepointFrame
	readOnly       bool
	accessReadOnly bool // see refusesWrites
	isolation      IsolationLevel
	done           bool
	staged         []stagedTxMutation
	// spill backs the write sets that outgrew the heap; nil until one does.
	spill *txSpill
	// stagingErr is an I/O failure that left a statement partly staged. Like
	// a spill failure, it ends the transaction.
	stagingErr           error
	serialReadKeys       int
	serialReadBytes      int
	serialReadRetained   int
	distributedTarget    *distributedTargetCommit
	primaryMutationGuard *primaryMutationGuard
	rowLocks             []rowLockKey
	ddl                  *txDDLState
	local                localSettings
}

var (
	_ sqldriver.Tx      = (*tx)(nil)
	_ query.FileOverlay = (*txTable)(nil)
)

func (c *conn) beginTx(
	ctx context.Context,
	options sqldriver.TxOptions,
	scope *stmt,
) (*tx, error) {
	return c.beginTxInto(ctx, options, scope, nil)
}

func (c *conn) beginTxInto(ctx context.Context, options sqldriver.TxOptions, scope *stmt, transaction *tx) (*tx, error) {
	isolation, err := runtimeIsolationLevel(options.Isolation)
	if err != nil {
		return nil, err
	}
	native := transaction != nil
	if transaction == nil {
		transaction = new(tx)
	} else if isolation != IsolationReadCommitted {
		*transaction = tx{}
	}
	transaction.native = native
	transaction.conn, transaction.readOnly, transaction.isolation, transaction.done = c, options.ReadOnly, isolation, false
	transaction.accessReadOnly = false
	if isolation == IsolationReadCommitted {
		// Read Committed owns no table leases, overlays, or conflict-clock
		// registrations until a statement names a physical dependency. The
		// immutable layout epoch loaded atomically is the complete O(1) BEGIN fence.
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if c.db.closedAtomic.Load() {
			return nil, sqldriver.ErrBadConn
		}
		epoch := c.db.layoutEpoch.Load()
		if epoch == nil {
			return nil, sqldriver.ErrBadConn
		}
		transaction.layoutEpoch = epoch
		transaction.views = epoch.views
		transaction.propertyGraphs = epoch.propertyGraphs
		if c.temps != nil {
			c.temps.beginTx(options.ReadOnly)
		}
		return transaction, nil
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	c.db.drainPendingConflictsLocked()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	transaction.layoutEpoch = c.db.layoutEpoch.Load()
	transaction.views = transaction.layoutEpoch.views
	transaction.propertyGraphs = transaction.layoutEpoch.propertyGraphs
	if names, ok := pinnedReadTables(c.pinnedNames[:0], scope, transaction.layoutEpoch); ok {
		// A single-statement read pin leases only its executable closure:
		// the driving table plus the physical dependencies the join
		// executor trusts. Read-only closures stage no pending mutations.
		// Each table reuses the connection's retained shell when one is
		// available instead of allocating. The closure scratch is consumed
		// synchronously below and dead before the next begin.
		c.pinnedNames = names[:0]
		transaction.tables = make(map[string]*txTable, len(names))
		for _, name := range names {
			layout, _ := transaction.layoutEpoch.tableLayout(name)
			if err := transaction.materializeTable(
				ctx, name, layout, !options.ReadOnly,
			); err != nil {
				transaction.releaseSnapshots()
				return nil, err
			}
		}
	} else {
		transaction.tables = make(map[string]*txTable, len(transaction.layoutEpoch.tables))
		for i := range transaction.layoutEpoch.tables {
			layout := transaction.layoutEpoch.tables[i]
			if err := transaction.materializeTable(ctx, layout.name, layout, true); err != nil {
				transaction.releaseSnapshots()
				return nil, err
			}
		}
	}
	// Snapshot() itself is synchronous. A cancellation that arrived while the
	// final table was being captured must still be observed before the
	// transaction and its leases become visible to the caller.
	if err := contextCheckpoint(ctx); err != nil {
		transaction.releaseSnapshots()
		return nil, err
	}
	if !options.ReadOnly {
		for _, state := range transaction.tables {
			state.conflictRevision = state.conflicts.begin()
			state.statementRevision = state.conflictRevision
		}
	}
	if c.temps != nil {
		c.temps.beginTx(options.ReadOnly)
	}
	return transaction, nil
}

// materializeTable leases one table's snapshot into the transaction. The
// caller holds the database lock and releases every leased snapshot on error.
// The shell comes from the connection's spare list when one is available,
// carrying its closed snapshot objects, which are rebound here with
// SnapshotInto instead of allocating.
func (transaction *tx) materializeTable(
	ctx context.Context,
	name string,
	layout transactionTableLayout,
	allocatePending bool,
) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if layout.limitsErr != nil {
		return layout.limitsErr
	}
	state := transaction.conn.borrowTable(name)
	if state == nil {
		state = &txTable{}
	}
	resetTableState(state, name, layout, allocatePending)
	if layout.incarnation.collection != nil {
		var err error
		if state.snapshot != nil {
			err = layout.incarnation.collection.SnapshotInto(state.snapshot)
		} else {
			state.snapshot, err = layout.incarnation.collection.Snapshot()
		}
		if err != nil {
			return err
		}
	} else {
		// A borrowed spare shell may retain a closed snapshot handle from a
		// previous table; clear it so an unmaterialized empty table never
		// masquerades as a live durable snapshot.
		state.snapshot = nil
	}
	if transaction.readOnly {
		transaction.tables[name] = state
		return nil
	}
	state.conflicts = &layout.incarnation.conflicts
	transaction.tables[name] = state
	return nil
}

// pinnedReadTables resolves one prepared statement's executable closure —
// its driving table plus the physical dependencies the join executor
// trusts — against the pinned layout epoch, appending deduped names to buf.
// It reports false when there is no statement to scope to, or when a closure
// name is already gone from the epoch; the caller then falls back to full
// materialization, preserving legacy behavior across a concurrent DDL
// publish. Closures are tiny, so dedup is a linear scan and callers pass a
// reused buffer: scope resolution allocates nothing on the hottest begin
// path.
func pinnedReadTables(buf []string, scope *stmt, epoch *catalogLayoutEpoch) ([]string, bool) {
	names := buf
	if scope == nil || scope.query == nil || epoch == nil {
		return names, false
	}
	contains := func(name string) bool {
		for _, existing := range names {
			if existing == name {
				return true
			}
		}
		return false
	}
	add := func(name string) bool {
		if name == "" {
			return true
		}
		if _, ok := epoch.tableLayout(name); !ok {
			return false
		}
		if !contains(name) {
			names = append(names, name)
		}
		return true
	}
	if !add(scope.query.Table()) {
		return names, false
	}
	for i := range scope.dependencies {
		if !add(scope.dependencies[i].name) {
			return names, false
		}
	}
	return names, true
}

func newTransactionTableState(
	name string,
	layout transactionTableLayout,
	allocatePending bool,
) (*txTable, error) {
	if layout.limitsErr != nil {
		return nil, layout.limitsErr
	}
	state := &txTable{}
	resetTableState(state, name, layout, allocatePending)
	return state, nil
}

// resetTableState prepares a table shell for one transaction: a fresh shell
// from newTransactionTableState or a retained shell from the connection's
// spare list. Reset is total — every field a fresh shell would zero is
// zeroed here, so a reused shell is indistinguishable from a new one —
// except the retained buffers below, which restart empty, and the snapshot
// objects, which the caller rebinds with SnapshotInto. The overlay source
// captures the shell pointer itself, so rebinding it to the same shell is
// free and always current.
func resetTableState(
	state *txTable,
	name string,
	layout transactionTableLayout,
	allocatePending bool,
) {
	snapshot := state.snapshot
	refreshSnapshot := state.refreshSnapshot
	idleSnapshot := state.idleSnapshot
	writes := state.writes
	serialReadOrder := state.serialReadOrder[:0]
	serialReadSet := state.serialReadSet
	if serialReadSet != nil {
		serialReadSet.Reset()
	}
	serialReadChunks := state.serialReadChunks[:0]
	keyChunks := state.keyChunks[:0]
	existenceScratch := state.existenceScratch[:0]
	serialReadArena := state.serialReadArena[:0]
	keyChunk := state.keyChunk[:0]
	docChunk := state.docChunk
	if len(docChunk) != 0 || len(state.docChunks) != 0 {
		docChunk = docChunk[:0]
	}
	if cap(docChunk) > 256<<10 {
		docChunk = nil
	}
	clear(state.docChunks)
	docChunks := state.docChunks[:0]
	validationTape := state.validationTape[:0]
	releaseCopySlab(state.copySlab)
	if state.copyWide != nil {
		state.copyWide.discard()
		state.copyWide = nil
	}
	*state = txTable{
		work:             state.work,
		access:           state.access,
		name:             name,
		incarnation:      layout.incarnation,
		primaryKey:       layout.primaryKey,
		primaryKeys:      layout.primaryKeys,
		primary:          layout.primary,
		schema:           layout.schema,
		uniqueIndexes:    layout.uniqueIndexes,
		limits:           layout.limits,
		batchDocuments:   layout.batchDocuments,
		batchBytes:       layout.batchBytes,
		snapshot:         snapshot,
		refreshSnapshot:  refreshSnapshot,
		idleSnapshot:     idleSnapshot,
		writes:           writes,
		serialReadSet:    serialReadSet,
		serialReadOrder:  serialReadOrder,
		serialReadChunks: serialReadChunks,
		keyChunks:        keyChunks,
		existenceScratch: existenceScratch,
		serialReadArena:  serialReadArena,
		keyChunk:         keyChunk,
		docChunks:        docChunks,
		docChunk:         docChunk,
		validationTape:   validationTape,
	}
	state.writes.reset(allocatePending)
	state.overlaySource = query.NewFileOverlaySource(state)
}

func (t *tx) ensureTables() {
	if t.tables == nil {
		t.tables = make(map[string]*txTable)
	}
}

func (t *tx) tableLayoutAtBegin(
	name string,
) (transactionTableLayout, bool) {
	if t == nil {
		return transactionTableLayout{}, false
	}
	if t.isDroppedTable(name) {
		return transactionTableLayout{}, false
	}
	if state := t.tables[name]; state != nil {
		return transactionTableLayout{
			name:          state.name,
			incarnation:   state.incarnation,
			primaryKey:    state.primaryKey,
			primaryKeys:   state.primaryKeys,
			primary:       state.primary,
			schema:        state.schema,
			uniqueIndexes: state.uniqueIndexes,
			limits:        state.limits,
		}, true
	}
	if t.layoutEpoch == nil {
		return transactionTableLayout{}, false
	}
	return t.layoutEpoch.tableLayout(name)
}

func runtimeIsolationLevel(level sqldriver.IsolationLevel) (IsolationLevel, error) {
	switch level {
	case 0, 2: // database/sql LevelDefault and LevelReadCommitted.
		return IsolationReadCommitted, nil
	case 4, 5: // LevelRepeatableRead and LevelSnapshot.
		return IsolationRepeatableRead, nil
	case 6: // LevelSerializable.
		return IsolationSerializable, nil
	default:
		return IsolationDefault, fmt.Errorf(
			"%w %d", ErrUnsupportedIsolation, level)
	}
}

func driverIsolationLevel(level IsolationLevel) (sqldriver.IsolationLevel, error) {
	switch level {
	case IsolationDefault, IsolationReadCommitted:
		return sqldriver.IsolationLevel(2), nil
	case IsolationRepeatableRead:
		return sqldriver.IsolationLevel(4), nil
	case IsolationSerializable:
		return sqldriver.IsolationLevel(6), nil
	default:
		return 0, fmt.Errorf("%w %d", ErrUnsupportedIsolation, level)
	}
}

// refreshStatementCut replaces only the committed bases in one statement's
// executable physical dependency closure. Pending mutations and savepoint
// marks remain attached to txTable, so Read Committed sees a fresh coherent cut
// without losing its overlay. Every selected lease is staged under db.mu and
// swapped only after the complete capture and final cancellation check; a
// failure closes staging and leaves every active cut untouched.
func (t *tx) refreshStatementCut(
	ctx context.Context,
	root string,
	dependencies []physicalDependency,
	viewDependencies []viewDependency,
) error {
	return t.refreshStatementCutMode(ctx, root, dependencies, viewDependencies, false, false)
}

// refreshStatementCutMode reads root without a snapshot when the statement is
// pointOnly, and through a live snapshot, which leaves the rows of the last
// writes in memory, when rowReads says that it reads root by row, range or
// index but not by leaf.

func (t *tx) refreshStatementCutMode(
	ctx context.Context,
	root string,
	dependencies []physicalDependency,
	viewDependencies []viewDependency,
	pointOnly, rowReads bool,
) error {
	if t.isolation != IsolationReadCommitted {
		return nil
	}
	if t.done || t.conn == nil || t.conn.db == nil {
		return errors.New("vibedb: transaction is finished")
	}
	// The statement may read rows that wait for their sync, since it waits for
	// them too once it has given up the lock.
	if err := lockWriterContext(ctx, &t.conn.db.mu); err != nil {
		return err
	}
	db := t.conn.db
	db.drainPendingConflictsLocked()
	if db.closed {
		db.mu.Unlock()
		return sqldriver.ErrBadConn
	}
	if err := db.settleCatalogLocked(); err != nil {
		db.mu.Unlock()
		return err
	}
	fail := func(primary error) error {
		cleanupErr := t.closeRefreshSnapshots()
		db.mu.Unlock()
		return joinRefreshError(primary, cleanupErr)
	}
	if db.layoutEpoch.Load() != t.layoutEpoch {
		for i := range viewDependencies {
			dependency := &viewDependencies[i]
			if t.ddl != nil && t.ddl.viewChanged(dependency.name) {
				if t.views[dependency.name] != dependency.meta {
					return fail(&viewDependencyError{
						name: dependency.name, pos: dependency.pos,
						transaction: true,
					})
				}
				continue
			}
			if t.views[dependency.name] != dependency.meta ||
				db.catalog.Views[dependency.name] != dependency.meta {
				return fail(&viewDependencyError{
					name: dependency.name, pos: dependency.pos,
					transaction: true,
				})
			}
		}
	}

	position := func(name string) int {
		for i := range dependencies {
			if dependencies[i].name == name {
				return dependencies[i].pos
			}
		}
		return 0
	}
	capture := func(name string, pos int) error {
		if name == "" {
			return nil
		}
		if t.isDroppedTable(name) {
			return missingTableDependency(name, pos, true)
		}
		if t.isShadowManagedTable(name) {
			state := t.tables[name]
			if state == nil {
				return missingTableDependency(name, pos, true)
			}
			info, _ := t.ddl.tableInfo(name)
			if info.originName != "" {
				var base txDDLBaseTable
				if rec, ok := t.ddl.tables.get(info.originName); ok {
					base = rec.base
				}
				current := db.tables[info.originName]
				if current == nil || current != base.incarnation || current.schemaRev != base.schemaRev {
					return fmt.Errorf(
						"%w: table %q was dropped or replaced during a READ COMMITTED transaction",
						ErrTransactionConflict, info.originName,
					)
				}
			}
			return nil
		}
		state := t.tables[name]
		if state == nil {
			state = t.refreshStaged.get(name)
		}
		if state == nil {
			layout, exists := t.tableLayoutAtBegin(name)
			if !exists {
				return missingTableDependency(name, pos, true)
			}
			if layout.limitsErr != nil {
				return layout.limitsErr
			}
			// The statement parser can recycle its identifier arena on the
			// next Exec. Retain the immutable catalog key for this transaction.
			name = layout.name
			state = t.conn.borrowTable(name)
			if state == nil {
				state = new(txTable)
			}
			resetTableState(state, name, layout, !t.readOnly)
			// Closed snapshot shells carry no logical read cut. Install only
			// the lease obtained for this statement.
			if state.refreshSnapshot == nil {
				state.refreshSnapshot, state.snapshot = state.snapshot, nil
			}
			if layout.incarnation.collection == nil {
				state.snapshot = nil
				state.refreshSnapshot = nil
				state.idleSnapshot = nil
			}
			if !t.readOnly {
				state.conflicts = &layout.incarnation.conflicts
			}
			t.refreshStaged.put(name, state)
		}
		if state.refreshCaptured {
			return nil
		}
		current := db.tables[name]
		if current == nil || current != state.incarnation {
			return fmt.Errorf(
				"%w: table %q was dropped or replaced during a READ COMMITTED transaction",
				ErrTransactionConflict, name,
			)
		}
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		collection := current.collection
		if collection == nil {
			if state.snapshot != nil {
				return fmt.Errorf(
					"%w: table %q lost its storage incarnation during a READ COMMITTED transaction",
					ErrTransactionConflict, name,
				)
			}
		} else if pointOnly &&
			(t.tables[name] == nil || state.snapshot == nil) &&
			!state.truncated &&
			state.writes.count() == 0 &&
			state.copySlab == nil &&
			state.readCut == nil &&
			state.incarnation.meta != nil &&
			!state.incarnation.isColumnar() &&
			len(state.uniqueIndexes) == 0 &&
			len(state.incarnation.meta.ForeignKeys) == 0 &&
			!hasTriggerActions(state.incarnation.meta) &&
			!db.hasReferencingForeignKeysLocked(name) &&
			(db.rangeIdx == nil || !db.rangeIdx.hasExcludes(name)) &&
			!collection.SnapshotLagExceeded() {
			state.refreshLivePoint = true
		} else {
			if state.refreshSnapshot == nil {
				state.refreshSnapshot = state.takeIdleSnapshot()
			}
			snapshot := collection.SnapshotInto
			if rowReads && name == root {
				snapshot = collection.SnapshotLatestInto
			}
			if err := snapshot(state.refreshSnapshot); err != nil {
				return err
			}
			state.refreshLivePoint = false
		}
		state.refreshCaptured = true
		t.refreshStates = append(t.refreshStates, state)
		return nil
	}
	if err := capture(root, position(root)); err != nil {
		return fail(err)
	}
	for i := range dependencies {
		dependency := &dependencies[i]
		if err := capture(dependency.name, dependency.pos); err != nil {
			return fail(err)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return fail(err)
	}
	for _, state := range t.refreshStates {
		if state.refreshLivePoint {
			if state.refreshSnapshot == nil {
				state.refreshSnapshot = state.snapshot
			} else if state.snapshot != nil {
				state.idleSnapshot = state.snapshot
			}
			state.snapshot = nil
			state.livePointCut = true
			state.refreshLivePoint = false
		} else {
			state.livePointCut = false
			state.snapshot, state.refreshSnapshot =
				state.refreshSnapshot, state.snapshot
		}
		state.refreshCaptured = false
	}
	// Sample only after the complete cut has installed, while db.mu still
	// excludes publications. New pending keys inherit this exact statement
	// observation; existing pending keys retain their earlier revision.
	for _, state := range t.refreshStates {
		if t.tables[state.name] == nil {
			t.ensureTables()
			if state.conflicts != nil {
				state.conflictRevision = state.conflicts.begin()
				state.statementRevision = state.conflictRevision
			}
			t.tables[state.name] = state
			t.attachTableToSavepoints(state)
		} else if state.conflicts != nil {
			state.statementRevision = state.conflicts.observe()
		}
		if collection := state.incarnation.collection; collection != nil {
			state.readAck = collection.TakeAck()
		}
	}
	t.refreshStaged.reset()
	db.mu.Unlock()
	var closeErr error
	for i, state := range t.refreshStates {
		if err := state.readAck.Wait(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		state.readAck = durable.WriteAck{}
		if state.refreshSnapshot == nil {
			t.refreshStates[i] = nil
			continue
		}
		if err := state.refreshSnapshot.Close(); err != nil {
			if closeErr == nil {
				closeErr = err
			} else {
				closeErr = errors.Join(closeErr, err)
			}
		}
		t.refreshStates[i] = nil
	}
	t.refreshStates = t.refreshStates[:0]
	return closeErr
}

func (t *tx) closeRefreshSnapshots() error {
	var closeErr error
	for i, state := range t.refreshStates {
		if !state.refreshCaptured {
			t.refreshStates[i] = nil
			continue
		}
		state.refreshCaptured = false
		state.refreshLivePoint = false
		if state.refreshSnapshot != nil {
			if err := state.refreshSnapshot.Close(); err != nil {
				if closeErr == nil {
					closeErr = err
				} else {
					closeErr = errors.Join(closeErr, err)
				}
			}
		}
		t.refreshStates[i] = nil
	}
	t.refreshStates = t.refreshStates[:0]
	t.refreshStaged.reset()
	return closeErr
}

func joinRefreshError(primary, cleanup error) error {
	if cleanup == nil {
		return primary
	}
	return errors.Join(primary, cleanup)
}

// refusesWrites reports whether the transaction is read-only, from BEGIN or
// from a later SET TRANSACTION READ ONLY (accessReadOnly). accessReadOnly only
// refuses writes: readOnly also shapes what the transaction leased and
// registered at BEGIN, so it never changes after BEGIN.
func (t *tx) refusesWrites() bool {
	return t.readOnly || t.accessReadOnly
}

func (t *tx) Rollback() error {
	if t.done {
		return nil
	}
	if t.conn != nil && t.conn.temps != nil {
		t.conn.temps.rollbackTx()
	}
	t.finish()
	return nil
}

func (t *tx) finish() {
	t.done = true
	t.stagingErr = nil
	t.releaseSnapshots()
	for _, state := range t.tables {
		if state != nil && state.copyWide != nil {
			state.copyWide.discard()
			state.copyWide = nil
		}
	}
	if t.spill != nil {
		// Write sets that referenced the file are dropped below; a stray
		// slice into a retired mapping reads zeros rather than faulting.
		_ = t.spill.close()
		t.spill = nil
		for _, state := range t.tables {
			if state != nil {
				state.writes.spill = nil
			}
		}
	}
	if t.conn != nil {
		connection := t.conn
		connection.portals.Reset()
		if len(t.rowLocks) > 0 && connection.db != nil {
			connection.db.rowLocks.releaseOwner(t)
		}
		if !t.readOnly && len(t.tables) > 0 {
			needsFinish := false
			for _, state := range t.tables {
				if state.conflicts != nil {
					needsFinish = true
					break
				}
			}
			if needsFinish {
				connection.db.mu.Lock()
				connection.db.drainPendingConflictsLocked()
				for _, state := range t.tables {
					if state.conflicts != nil {
						state.conflicts.finish(state.conflictRevision)
					}
				}
				connection.db.mu.Unlock()
			}
		}
		if connection.tx == t {
			connection.tx = nil
		}
	}
	// A completed transaction is never executable again. Drop the connection
	// and table graph so retaining the driver.Tx value cannot pin the database,
	// staged documents, validation tapes, or overlay high-water storage.
	if t.native && t.isolation == IsolationReadCommitted && t.ddl == nil && len(t.tables) <= maxConnTableSpare && cap(t.refreshStates) <= 16 && cap(t.savepoints) <= 8 {
		for _, spare := range t.markSpare {
			if spare != nil {
				for i := range spare.entries {
					spare.entries[i].name = ""
					spare.entries[i].mark.reset(0, 0)
				}
			}
		}
		clear(t.tables)
		clear(t.savepoints)
		*t = tx{
			done:          true,
			tables:        t.tables,
			refreshStates: t.refreshStates[:0],
			refreshStaged: t.refreshStaged,
			savepoints:    t.savepoints[:0],
			markSpare:     t.markSpare,
		}
	} else {
		if t.ddl != nil {
			releaseTxDDLState(t.ddl)
		}
		*t = tx{done: true}
	}
}

// maxConnTableSpare bounds the transaction table shells one connection
// retains across transactions. Point reads need one; wide multi-table
// transactions borrow up to the bound and allocate the rest.
const maxConnTableSpare = 8

// borrowTable pops a reusable table shell, or nil when the connection
// holds no spare.
func (c *conn) borrowTable(name string) *txTable {
	if c == nil || len(c.tableSpare) == 0 {
		return nil
	}
	// Prefer the matching shell so that an empty table does not repeatedly
	// discard a sibling table's reusable snapshot buffers. At most eight
	// shells are retained and a single-table call needs no name comparison.
	last := len(c.tableSpare) - 1
	pos := last
	for i := last; i > 0; i-- {
		if c.tableSpare[i].name == name {
			pos = i
			break
		}
		if i == 1 && c.tableSpare[0].name == name {
			pos = 0
		}
	}
	spare := c.tableSpare[pos]
	c.tableSpare[pos] = c.tableSpare[last]
	c.tableSpare[last] = nil
	c.tableSpare = c.tableSpare[:last]
	return spare
}

// keepTable retains a table shell for the connection's next transaction.
// Shells from borrowed-snapshot transactions are never kept: their
// snapshots belong to another cut and rebinding them would corrupt it.
func (c *conn) keepTable(spare *txTable) {
	if c == nil || spare == nil || len(c.tableSpare) >= maxConnTableSpare {
		return
	}
	// One large batch must not pin its overlay on an idle connection.
	if spare.highWaterBytes > 64<<10 || spare.highWaterKeys > maxReusableMutations || cap(spare.keyChunk) > 64<<10 || cap(spare.docChunk) > 256<<10 || cap(spare.existenceScratch) > 64<<10 || cap(spare.validationTape) > 4096 {
		return
	}
	c.tableSpare = append(c.tableSpare, spare)
}

type closedSnapSet struct {
	inline   [8]*durable.Snapshot
	n        int
	overflow map[*durable.Snapshot]struct{}
}

func (s *closedSnapSet) add(snap *durable.Snapshot) bool {
	for i := range s.n {
		if s.inline[i] == snap {
			return false
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = snap
		s.n++
		return true
	}
	if s.overflow == nil {
		s.overflow = make(map[*durable.Snapshot]struct{}, 8)
	}
	if _, done := s.overflow[snap]; done {
		return false
	}
	s.overflow[snap] = struct{}{}
	return true
}

func (t *tx) releaseSnapshots() {
	if t.shellsKept {
		return
	}
	t.shellsKept = true
	var closedSnaps closedSnapSet
	for _, table := range t.tables {
		// Leases are closed but their objects stay attached to the shell:
		// the next transaction rebinds them with SnapshotInto. Shells from
		// borrowed-snapshot or DDL transactions are dropped instead.
		if table.snapshot != nil && !t.borrowedSnapshots {
			if closedSnaps.add(table.snapshot) {
				_ = table.snapshot.Close()
			}
		}
		if table.refreshSnapshot != nil {
			if closedSnaps.add(table.refreshSnapshot) {
				_ = table.refreshSnapshot.Close()
			}
		}
		table.refreshCaptured = false
		if !t.borrowedSnapshots && t.ddl == nil {
			t.conn.keepTable(table)
		}
	}
	if t.ddl != nil && !t.borrowedSnapshots {
		for _, snap := range t.ddl.retainedSnapshots {
			if snap == nil {
				continue
			}
			if closedSnaps.add(snap) {
				_ = snap.Close()
			}
		}
		t.ddl.retainedSnapshots = nil
	}
	if len(t.refreshStates) > 0 {
		clear(t.refreshStates)
		t.refreshStates = t.refreshStates[:0]
	}
	t.refreshStaged.reset()
}
