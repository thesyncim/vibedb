package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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

// txRowMove records that staged[index] is an UPDATE that changed the
// primary key: it puts the row at its new key and from must be removed.
// Kept beside staged so the common entry does not grow.
type txRowMove struct {
	index int
	from  string
}

type insertSelectStageAccount struct {
	budget          insertSelectIntermediateBudget
	sourceRootBytes int64
	active          bool
}

type primaryMutationGuard struct {
	relation string
	keys     []string
}

type txDMLWork struct {
	seen        map[string]struct{}
	staged      []stagedTxMutation
	batch, keys []byte
}
type txTable struct {
	reusable        mutationPool
	work            *txDMLWork
	readCut         *replicatedstate.DataReadCut
	readRelation    replication.RelationID
	filterSource    query.FileFilterSource
	name            string
	incarnation     *table
	snapshot        *durable.Snapshot
	refreshSnapshot *durable.Snapshot
	refreshCaptured bool
	writes          txWriteSet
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
	serialReadSet      map[string]struct{}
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
	truncated      bool
}

// tx owns one coherent generation-leased cut. Read Committed replaces its base
// snapshots at statement boundaries; fixed-cut modes retain the BEGIN cut. The
// dirty set is every table with a non-empty overlay; COMMIT validates each
// target and publishes through Table.Update or UpdateTables.
type tx struct {
	mutationCtx       cooperativeContext
	native            bool
	markSpare         [2]*txMarkScratch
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
	refreshStaged  map[string]*txTable
	savepoints     []savepointFrame
	readOnly       bool
	accessReadOnly bool // see refusesWrites
	isolation      IsolationLevel
	done           bool
	staged         []stagedTxMutation
	// spill backs the write sets that outgrew the heap; nil until one does.
	spill                *txSpill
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
			if err := transaction.materializeTable(
				ctx, name, transaction.layoutEpoch.tables[name], !options.ReadOnly,
			); err != nil {
				transaction.releaseSnapshots()
				return nil, err
			}
		}
	} else {
		transaction.tables = make(map[string]*txTable, len(transaction.layoutEpoch.tables))
		for name, layout := range transaction.layoutEpoch.tables {
			if err := transaction.materializeTable(ctx, name, layout, true); err != nil {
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
		if _, ok := epoch.tables[name]; !ok {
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
	writes := state.writes
	reusable := writes.recycle(state.reusable)
	serialReadOrder := state.serialReadOrder[:0]
	serialReadChunks := state.serialReadChunks[:0]
	keyChunks := state.keyChunks[:0]
	existenceScratch := state.existenceScratch[:0]
	serialReadArena := state.serialReadArena[:0]
	keyChunk := state.keyChunk[:0]
	validationTape := state.validationTape[:0]
	*state = txTable{
		reusable:         reusable,
		work:             state.work,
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
		writes:           writes,
		serialReadOrder:  serialReadOrder,
		serialReadChunks: serialReadChunks,
		keyChunks:        keyChunks,
		existenceScratch: existenceScratch,
		serialReadArena:  serialReadArena,
		keyChunk:         keyChunk,
		validationTape:   validationTape,
	}
	state.writes.reset(allocatePending)
	state.overlaySource = query.NewFileOverlaySource(state)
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
	layout, ok := t.layoutEpoch.tables[name]
	return layout, ok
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
	if t.isolation != IsolationReadCommitted {
		return nil
	}
	if t.done || t.conn == nil || t.conn.db == nil {
		return errors.New("vibedb: transaction is finished")
	}
	if err := lockContext(ctx, &t.conn.db.mu); err != nil {
		return err
	}
	db := t.conn.db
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
			if t.ddl != nil && (t.ddl.createdViews[dependency.name] || t.ddl.droppedViews[dependency.name]) {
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
			info := t.ddl.tableInfo[name]
			if info.originName != "" {
				base := t.ddl.baseTables[info.originName]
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
			state = t.refreshStaged[name]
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
			}
			if !t.readOnly {
				state.conflicts = &layout.incarnation.conflicts
			}
			if t.refreshStaged == nil {
				t.refreshStaged = make(map[string]*txTable)
			}
			t.refreshStaged[name] = state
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
		} else {
			if state.refreshSnapshot == nil {
				state.refreshSnapshot = new(durable.Snapshot)
			}
			if err := collection.SnapshotInto(state.refreshSnapshot); err != nil {
				return err
			}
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
		state.snapshot, state.refreshSnapshot =
			state.refreshSnapshot, state.snapshot
		state.refreshCaptured = false
	}
	// Sample only after the complete cut has installed, while db.mu still
	// excludes publications. New pending keys inherit this exact statement
	// observation; existing pending keys retain their earlier revision.
	for _, state := range t.refreshStates {
		if t.tables[state.name] == nil {
			if t.tables == nil {
				t.tables = make(map[string]*txTable)
			}
			if state.conflicts != nil {
				state.conflictRevision = state.conflicts.begin()
				state.statementRevision = state.conflictRevision
			}
			t.tables[state.name] = state
			t.attachTableToSavepoints(state)
		} else if state.conflicts != nil {
			state.statementRevision = state.conflicts.observe()
		}
	}
	clear(t.refreshStaged)
	db.mu.Unlock()
	var closeErr error
	for i, state := range t.refreshStates {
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
	clear(t.refreshStaged)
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

func (t *tx) markSerializableRead(name string) {
	if t.isolation != IsolationSerializable || t.readOnly {
		return
	}
	if state := t.tables[name]; state != nil {
		t.promoteSerializableRead(state)
	}
}

// trackSerializablePointReads retains exact primary-key dependencies until the
// transaction-wide key or owned-byte bound is reached. Promotion is monotonic:
// a coarse dependency supersedes and releases the table's exact set, and a
// later savepoint rollback can never narrow it again.
func (t *tx) trackSerializablePointReads(state *txTable, keys []string) {
	if t.isolation != IsolationSerializable || t.readOnly || state == nil ||
		state.serialReadCoarse {
		return
	}
	for _, key := range keys {
		if _, exists := state.serialReadSet[key]; exists {
			continue
		}
		if t.serialReadKeys >= txSerializableReadKeys ||
			len(key) > txSerializableReadBytes-t.serialReadBytes {
			t.promoteSerializableRead(state)
			return
		}
		owned, ok := t.ownSerializableReadKey(state, key)
		if !ok {
			t.promoteSerializableRead(state)
			return
		}
		if state.serialReadSet == nil {
			state.serialReadSet = make(map[string]struct{})
		}
		state.serialReadSet[owned] = struct{}{}
		state.serialReadOrder = append(state.serialReadOrder, owned)
		state.serialReadBytes += len(owned)
		t.serialReadKeys++
		t.serialReadBytes += len(owned)
	}
}

func (t *tx) trackSerializablePointRead(state *txTable, key string) {
	keys := [...]string{key}
	t.trackSerializablePointReads(state, keys[:])
}

func (t *tx) ownSerializableReadKey(
	state *txTable,
	key string,
) (string, bool) {
	if len(key) == 0 {
		return "", true
	}
	if cap(state.serialReadArena)-len(state.serialReadArena) < len(key) {
		remaining := txSerializableReadBytes - t.serialReadRetained
		if remaining < len(key) {
			return "", false
		}
		if cap(state.serialReadArena) != 0 {
			state.serialReadChunks = append(
				state.serialReadChunks, state.serialReadArena,
			)
		}
		next := cap(state.serialReadArena) * 2
		if next < 64 {
			next = 64
		}
		if next < len(key) {
			next = len(key)
		}
		if next > remaining {
			next = remaining
		}
		state.serialReadArena = make([]byte, 0, next)
		state.serialReadRetained += next
		t.serialReadRetained += next
	}
	start := len(state.serialReadArena)
	state.serialReadArena = append(state.serialReadArena, key...)
	return byteview.String(
		state.serialReadArena[start:len(state.serialReadArena):len(state.serialReadArena)],
	), true
}

func (t *tx) promoteSerializableRead(state *txTable) {
	if state == nil || state.serialReadCoarse {
		return
	}
	state.serialReadCoarse = true
	if t.serialReadKeys >= len(state.serialReadOrder) {
		t.serialReadKeys -= len(state.serialReadOrder)
	} else {
		t.serialReadKeys = 0
	}
	if t.serialReadBytes >= state.serialReadBytes {
		t.serialReadBytes -= state.serialReadBytes
	} else {
		t.serialReadBytes = 0
	}
	if t.serialReadRetained >= state.serialReadRetained {
		t.serialReadRetained -= state.serialReadRetained
	} else {
		t.serialReadRetained = 0
	}
	state.serialReadSet = nil
	state.serialReadOrder = nil
	state.serialReadBytes = 0
	state.serialReadArena = nil
	state.serialReadChunks = nil
	state.serialReadRetained = 0
}

func (t *tx) serializablePointQuery(statement *stmt) (*txTable, bool) {
	if t.isolation != IsolationSerializable || statement == nil ||
		statement.query == nil || !statement.serialPointSafe {
		return nil, false
	}
	state := t.tables[statement.query.Table()]
	return state, state != nil && statement.pointCandidate &&
		statement.pointPath == state.primaryKey
}

// serializableDirectRelationSelect proves that one SELECT has exactly one
// physical root and no nested execution that could read another row (including
// another reference to the same table, whose dependency name is deduplicated).
// It is intentionally narrower than the executor's single-source fast path.
func serializableDirectRelationSelect(
	statement *sqlast.SelectStmt,
	collection string,
) bool {
	if statement == nil || statement.With != nil || statement.Set != nil ||
		len(statement.From) != 1 {
		return false
	}
	relation := &statement.From[0]
	if relation.Kind != sqlast.RelationTable ||
		relation.Name != collection || relation.Query != nil ||
		relation.Lateral != nil || relation.On != nil {
		return false
	}
	if serializableExprHasSubquery(statement.Where) ||
		serializableExprHasSubquery(statement.Having) {
		return false
	}
	for i := range statement.Columns {
		if serializableScalarHasSubquery(statement.Columns[i].Scalar) {
			return false
		}
	}
	for i := range statement.OrderBy {
		if serializableScalarHasSubquery(statement.OrderBy[i].Scalar) {
			return false
		}
	}
	return true
}

func serializableExprHasSubquery(expression *sqlast.Expr) bool {
	if expression == nil {
		return false
	}
	if expression.Subquery != nil ||
		serializableScalarHasSubquery(expression.ScalarLeft) ||
		serializableScalarHasSubquery(expression.ScalarRight) {
		return true
	}
	for _, child := range expression.Kids {
		if serializableExprHasSubquery(child) {
			return true
		}
	}
	return false
}

func serializableScalarHasSubquery(expression *sqlast.ScalarExpr) bool {
	if expression == nil {
		return false
	}
	if serializableScalarHasSubquery(expression.Left) ||
		serializableScalarHasSubquery(expression.Right) ||
		serializableScalarHasSubquery(expression.Else) {
		return true
	}
	for i := range expression.Whens {
		when := &expression.Whens[i]
		if serializableExprHasSubquery(when.Predicate) ||
			serializableScalarHasSubquery(when.Match) ||
			serializableScalarHasSubquery(when.Result) {
			return true
		}
	}
	return false
}

func (t *tx) beginQueryStatement(ctx context.Context, statement *stmt) error {
	var (
		root  string
		views []viewDependency
	)
	if statement != nil {
		if statement.query != nil {
			root = statement.query.Table()
		}
		if statement.views != nil {
			views = statement.views.dependencies
		}
	}
	if err := t.refreshStatementCut(
		ctx, root, statementDependencies(statement), views,
	); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable || statement == nil {
		return nil
	}
	_, exactDriving := t.serializablePointQuery(statement)
	driving := ""
	if statement.query != nil {
		driving = statement.query.Table()
	}
	for i := range statement.dependencies {
		if exactDriving && statement.dependencies[i].name == driving {
			continue
		}
		t.markSerializableRead(statement.dependencies[i].name)
	}
	if driving != "" && !exactDriving {
		t.markSerializableRead(driving)
	}
	return nil
}

func (t *tx) beginVirtualCatalogQueryStatement(ctx context.Context, statement *stmt, physicalDeps []physicalDependency) error {
	if len(physicalDeps) == 0 {
		return nil
	}
	var views []viewDependency
	if statement != nil && statement.views != nil {
		views = statement.views.dependencies
	}
	if err := t.refreshStatementCut(ctx, physicalDeps[0].name, physicalDeps, views); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable {
		return nil
	}
	for i := range physicalDeps {
		t.markSerializableRead(physicalDeps[i].name)
	}
	return nil
}

func (t *tx) beginMutationStatement(
	ctx context.Context,
	statement *query.DMLStatement,
	prepared *stmt,
) error {
	var dependencies []physicalDependency
	if prepared != nil {
		dependencies = t.conn.durableDependencies(prepared.dependencies)
	} else if statement != nil {
		dependencies = dmlExecutablePhysicalDependencies(statement.Tree())
	}
	return t.beginMutationStatementOver(ctx, statement, prepared, dependencies)
}

// beginMutationStatementOver begins a mutation that reads dependencies from
// the transaction view. A statement that also reads temporary tables names
// only its durable dependencies.
func (t *tx) beginMutationStatementOver(
	ctx context.Context,
	statement *query.DMLStatement,
	prepared *stmt,
	durable []physicalDependency,
) error {
	var (
		root         string
		dependencies []physicalDependency
		views        []viewDependency
	)
	if statement != nil {
		switch statement.Kind() {
		case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
			query.DDLTruncate, query.DDLDropIndex:
		default:
			root = statement.Table()
			dependencies = durable
		}
	}
	if prepared != nil && prepared.views != nil {
		views = prepared.views.dependencies
	}
	if err := t.refreshStatementCut(
		ctx, root, dependencies, views,
	); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable || statement == nil {
		return nil
	}
	target := statement.Table()
	exactTarget := t.serializablePointMutation(statement, prepared)
	if !exactTarget {
		t.markSerializableRead(target)
	}
	for i := range dependencies {
		if prepared == nil {
			break
		}
		if exactTarget && dependencies[i].name == target {
			continue
		}
		t.markSerializableRead(dependencies[i].name)
	}
	if prepared != nil && prepared.insertSource != nil {
		for i := range prepared.insertSource.dependencies {
			t.markSerializableRead(prepared.insertSource.dependencies[i].name)
		}
		if prepared.insertSource.statement != nil {
			t.markSerializableRead(prepared.insertSource.statement.Table())
		}
	}
	return nil
}

func statementDependencies(statement *stmt) []physicalDependency {
	if statement == nil {
		return nil
	}
	return statement.dependencies
}

// serializablePointMutation recognizes target reads whose complete logical
// dependency is a bounded set of primary keys. INSERT SELECT and every scan,
// secondary/range predicate, join, or subquery remain relation-coarse.
func (t *tx) serializablePointMutation(
	statement *query.DMLStatement,
	prepared *stmt,
) bool {
	if statement == nil {
		return false
	}
	state := t.tables[statement.Table()]
	if state == nil {
		return false
	}
	if prepared != nil {
		if !prepared.serialMutationSafe {
			return false
		}
		switch statement.Kind() {
		case query.DMLInsert:
			return true
		case query.DMLUpdate, query.DMLDelete:
			return prepared.pointCandidate &&
				prepared.pointPath == state.primaryKey
		default:
			return false
		}
	}
	tree := statement.Tree()
	if tree == nil {
		return false
	}
	if !serializableDirectMutationShape(tree) {
		return false
	}
	switch statement.Kind() {
	case query.DMLInsert:
		return true
	case query.DMLUpdate:
		return isPrimaryPredicate(tree.Update.Filter.Where, state.primaryKey)
	case query.DMLDelete:
		return isPrimaryPredicate(tree.Delete.Filter.Where, state.primaryKey)
	default:
		return false
	}
}

func serializableDirectMutationShape(statement *sqlast.Statement) bool {
	if statement == nil {
		return false
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		return statement.Insert != nil && statement.Insert.Source == nil &&
			(statement.Insert.Returning == nil || serializableDirectRelationSelect(
				statement.Insert.Returning, statement.Insert.Table,
			))
	case sqlast.KindUpdate:
		return statement.Update != nil && statement.Update.Filter != nil &&
			serializableDirectRelationSelect(
				statement.Update.Filter, statement.Update.Table,
			) && (statement.Update.Returning == nil ||
			serializableDirectRelationSelect(
				statement.Update.Returning, statement.Update.Table,
			))
	case sqlast.KindDelete:
		return statement.Delete != nil && statement.Delete.Filter != nil &&
			serializableDirectRelationSelect(
				statement.Delete.Filter, statement.Delete.Table,
			) && (statement.Delete.Returning == nil ||
			serializableDirectRelationSelect(
				statement.Delete.Returning, statement.Delete.Table,
			))
	default:
		return false
	}
}

func (t *tx) querySource(tableName string) (query.Source, error) {
	if t.done {
		return query.Source{}, errors.New("vibedb: transaction is finished")
	}
	state, ok := t.tables[tableName]
	if !ok {
		return query.Source{}, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName)
	}
	if err := t.spillFailure(); err != nil {
		return query.Source{}, err
	}
	if state.snapshot != nil && !state.truncated {
		if state.readCut != nil && !state.readCut.FullOwnership() {
			if state.writes.count() == 0 {
				return query.FromFileFiltered(state.snapshot, &state.filterSource), nil
			}
			if err := materializeFilteredOverlayInto(&state.emptyDocs, state); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.incarnation.isColumnar() {
			if state.writes.count() == 0 {
				return query.FromFileColumnar(state.snapshot, state.incarnation.columnarSchema), nil
			}
			if err := materializeColumnarOverlayInto(&state.emptyDocs, state); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.writes.count() == 0 {
			return query.FromFile(state.snapshot), nil
		}
		return query.FromFileOverlay(state.snapshot, &state.overlaySource), nil
	}
	if state.pointBacked {
		// A point session has no durable snapshot. Preserve its exact source for
		// callers that use QueryInto directly; QueryCandidateKeysInto reaches the
		// same document through appendRaw and therefore retains identical
		// predicate, projection, aggregate, order, and limit semantics.
		state.emptyDocs.Reset()
		if state.pointFound {
			if _, err := state.emptyDocs.Append(state.pointDocument); err != nil {
				return query.Source{}, err
			}
		}
		return query.FromSegment(&state.emptyDocs), nil
	}

	// A table without a durable file was empty at the selected isolation cut.
	// Its transaction view therefore consists only of the bounded pending set.
	// Refill one retained Segment rather than allocate a heap Table on
	// every read.
	state.emptyDocs.Reset()
	for wi := range state.writes.count() {
		_, mutation := state.writes.at(wi)
		if mutation.remove {
			continue
		}
		if _, err := state.emptyDocs.Append(mutation.document()); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromSegment(&state.emptyDocs), nil
}

// Lookup, RangeInserts, RangePresent, and LenDelta implement query.FileOverlay
// directly over the transaction's bounded pending map. Documents remain stable
// for the execution: the connection refuses another statement while rows are
// open.
func (s *txTable) Lookup(key []byte) (value []byte, present, shadowed bool) {
	mutation, ok := s.writes.get(string(key))
	if !ok {
		return nil, false, false
	}
	if mutation.remove {
		return nil, false, true
	}
	return mutation.document(), true, true
}

func (s *txTable) RangeInserts(visit func(value []byte) error) error {
	for wi := range s.writes.count() {
		_, mutation := s.writes.at(wi)
		if mutation.existed || mutation.remove {
			continue
		}
		if err := visit(mutation.document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) RangePresent(visit func(value []byte) error) error {
	for wi := range s.writes.count() {
		_, mutation := s.writes.at(wi)
		if mutation.remove {
			continue
		}
		if err := visit(mutation.document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) LenDelta() int64 { return s.writes.lenDelta() }

// appendRaw appends the transaction-visible document for key into dst.
func (s *txTable) appendRaw(dst []byte, key string) ([]byte, bool, error) {
	if !s.Keep(byteview.Bytes(key)) {
		return dst, false, nil
	}
	if s.pointBacked {
		if !s.pointFound || key != s.pointKey {
			return dst, false, nil
		}
		return append(dst, s.pointDocument...), true, nil
	}
	if mutation, ok := s.writes.get(key); ok {
		if mutation.remove {
			return dst, false, nil
		}
		return append(dst, mutation.document()...), true, nil
	}
	if s.snapshot == nil || s.truncated {
		return dst, false, nil
	}
	if s.incarnation.isColumnar() {
		return getColumnarRowJSONFromSnapshot(dst, s.snapshot, byteview.Bytes(key))
	}
	return s.snapshot.AppendRaw(dst, byteview.Bytes(key))
}

func (s *txTable) contains(key string) (bool, error) {
	if s.pointBacked {
		return s.pointFound && key == s.pointKey, nil
	}
	if mutation, ok := s.writes.get(key); ok {
		return !mutation.remove, nil
	}
	if s.snapshot == nil || s.truncated {
		return false, nil
	}
	if s.incarnation.isColumnar() {
		return hasColumnarKeyInSnapshot(s.snapshot, byteview.Bytes(key))
	}
	return s.snapshot.ContainsKey(byteview.Bytes(key))
}

func (t *tx) execMutation(statement *query.DMLStatement, args []any) (sqldriver.Result, error) {
	return t.execMutationContext(backgroundContext, statement, args)
}

func (t *tx) execMutationContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
) (sqldriver.Result, error) {
	return t.execMutationCore(ctx, statement, args, nil, nil, nil)
}

func (t *tx) execPreparedMutationContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (sqldriver.Result, error) {
	if prepared == nil {
		return nil, errors.New("vibedb: internal prepared transaction mutation is nil")
	}
	return t.execMutationCore(
		ctx, prepared.mutation, args, nil, nil, prepared,
	)
}

func (t *tx) execPreparedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (query.Cursor, error) {
	if prepared == nil {
		return query.Cursor{}, errors.New(
			"vibedb: internal prepared transaction mutation is nil",
		)
	}
	var cursor query.Cursor
	_, err := t.execMutationCore(
		ctx, prepared.mutation, args, prepared.query, &cursor, prepared,
	)
	return cursor, err
}

func (t *tx) execMutationCore(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	prepared *stmt,
) (res sqldriver.Result, resultErr error) {
	// Nested trigger writes already borrow the outer cancellation context.
	if flag := t.conn.exec.Options.Cancel; flag != nil && ctx != &t.mutationCtx {
		if t.mutationCtx.Context == nil {
			t.mutationCtx = cooperativeContext{ctx, flag}
			defer func() { t.mutationCtx = cooperativeContext{} }()
			ctx = &t.mutationCtx
		} else {
			ctx = withCooperativeCancellation(ctx, flag)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	// Replicated mode takes precedence over read-only and DDL classification so
	// every direct DML/DDL/RETURNING attempt has one typed refusal.
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if prepared != nil {
		if err := prepared.validateTransactionViewDependencies(); err != nil {
			return nil, err
		}
	}
	switch statement.Kind() {
	case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
		query.DDLTruncate, query.DDLDropIndex:
		return t.execDDLStatement(ctx, statement)
	}
	// Object-kind and prepared view-rebind errors are more specific than a
	// missing physical table in a lazily captured Read Committed cut. Run this
	// immutable catalog preflight first; it also rechecks the live catalog, so a
	// mutation can never proceed using a stale table-as-view interpretation.
	if err := t.validateViewTableTarget(statement.Tree()); err != nil {
		return nil, err
	}
	if err := t.beginMutationStatement(ctx, statement, prepared); err != nil {
		return nil, err
	}
	tableName := statement.Table()
	state, ok := t.tables[tableName]
	if !ok {
		return nil, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName)
	}
	if !t.shadowTableExists(tableName) {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	limits := state.limits
	var actionMeta *tableMeta
	event := sqlast.TriggerInsert
	switch statement.Kind() {
	case query.DMLUpdate:
		event = sqlast.TriggerUpdate
	case query.DMLDelete:
		event = sqlast.TriggerDelete
	}
	// Join-selected rows come from the full SELECT engine; this path selects
	// rows by key and would otherwise apply the mutation to the wrong rows.
	if statement.JoinFilter() != nil && statement.Kind() != query.DMLInsert {
		return nil, errors.New("vibedb: internal join-selected mutation reached the key-selected transaction path")
	}
	var triggers dmlTriggers
	if state.incarnation != nil && hasTriggerActions(state.incarnation.meta) && (event != sqlast.TriggerDelete || hasDeleteTriggers(state.incarnation.meta)) {
		if prepared == nil {
			// Trigger actions run as statements prepared on the owner.
			return nil, errTriggerShape
		}
		actionMeta = state.incarnation.meta
		upsert := event == sqlast.TriggerInsert && statement.Tree().Insert.OnConflictUpdate != nil
		triggers = newDMLTriggers(prepared, actionMeta, event, upsert)
	}

	// A BEFORE statement program may have already written to other tables
	// when row selection, constraint checking or a later action fails. The
	// outermost statement owns the undo boundary for its whole trigger tree.
	beforeStatement, afterStatement, after := triggers.beforeStatement, triggers.afterStatement, triggers.afterRows
	if beforeStatement {
		if t.conn.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	// Do not grow stagedTxMutation for tables without triggers. OLD is
	// needed beyond the BEFORE pass only by AFTER UPDATE or DELETE.
	var prior txTriggerImages
	// Park this table's scratch during nested trigger execution. A
	// recursive write to the same table must get a separate backing slice.
	work := state.work
	state.work = nil
	if work == nil {
		work = new(txDMLWork)
	}
	staged := work.staged[:0]
	var moved []txRowMove
	var insertSourceAccount insertSelectStageAccount
	defer func() {
		clear(staged)
		clear(work.seen)
		if cap(staged) <= 128 && cap(work.batch) <= 32<<10 && cap(work.keys) <= 8<<10 {
			work.staged = staged[:0]
			work.batch = work.batch[:0]
			work.keys = work.keys[:0]
			state.work = work
		}
	}()
	switch statement.Kind() {
	case query.DMLInsert:
		tree := statement.Tree().Insert
		if err := validateInsertConflictTarget(statement.SQL(), tree, state.incarnation.meta); err != nil {
			// A streamed INSERT ... SELECT arbitrates a unique index that
			// is not the primary key itself.
			index, resolveErr := resolveInsertConflictTarget(statement.SQL(), tree, state.incarnation.meta)
			if resolveErr != nil || index == nil ||
				!t.insertSelectStreamable(statement, prepared, state, returning, actionMeta) {
				return nil, err
			}
		}
		conflictUpdate := tree.OnConflictUpdate
		if conflictUpdate != nil {
			if err := validateUpsertConflictAction(
				tableName, mutationTargetRelation(tableName, tree.Alias),
				state.incarnation.meta,
				conflictUpdate,
			); err != nil {
				return nil, err
			}
			if err := validateColumnAssignmentBindings(
				conflictUpdate.Assignments, args,
			); err != nil {
				return nil, err
			}
			if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
				return nil, err
			}
		}
		if t.insertSelectStreamable(statement, prepared, state, returning, actionMeta) {
			var streamTriggers *dmlTriggers
			if actionMeta != nil {
				streamTriggers = &triggers
			}
			affected, err := t.streamInsertSelect(
				ctx, statement, args, state, prepared.insertSource,
				streamTriggers, actionMeta, returning, returned,
			)
			if err != nil {
				return nil, err
			}
			return result{affected: affected}, nil
		}
		if prepared != nil && prepared.insertSource != nil {
			var err error
			var images *txTriggerImages
			if after && conflictUpdate != nil {
				images = &prior
			}
			staged, err = t.stageInsertSelect(
				ctx, statement, args, state, prepared.insertSource, staged,
				&insertSourceAccount, actionMeta, images,
			)
			if err != nil {
				return nil, err
			}
			if after || afterStatement {
				// Nested trigger statements reuse the connection's point
				// documents, which hold the staged rows.
				detachStagedDocuments(staged)
			}
			break
		}
		// Counting replaceable tombstones walks the whole overlay, so do it
		// only when the statement could exceed the bound without them.
		remainingDocuments := limits.MaxBatchDocuments - state.writes.count()
		if !tree.HasConflictAction() && len(tree.Rows) > remainingDocuments {
			for wi := range state.writes.count() {
				if _, m := state.writes.at(wi); m.remove {
					remainingDocuments++
				}
			}
		}
		if !tree.HasConflictAction() && len(tree.Rows) > remainingDocuments {
			return nil, fmt.Errorf(
				"%w: INSERT has %d rows but table %q has room for at most %d transaction keys: %w",
				ErrTransactionTooLarge, len(tree.Rows), tableName,
				remainingDocuments, durable.ErrBatchTooLarge,
			)
		}
		// Small maps stay on the stack. Reuse larger duplicate checks only
		// within the same retention bound as staged rows. The deferred
		// clear releases borrowed keys on errors and successful statements.
		var seen map[string]struct{}
		if n := len(tree.Rows); n > 8 && n <= 128 {
			if work.seen == nil {
				work.seen = make(map[string]struct{}, n)
			}
			seen = work.seen
		} else {
			seen = make(map[string]struct{}, n)
		}
		scratch := t.conn.pointRaw[:0]
		prospectiveBytes := state.stagedBytes
		peakBytes := max(state.highWaterBytes, prospectiveBytes)
		candidateBytes := 0
		placement := t.conn.clusterBinding(tableName)
		routeState := insertPreflightState{}
		cancellable := contextCanCancel(ctx)
		var txTableMeta *tableMeta
		if state.incarnation != nil {
			txTableMeta = state.incarnation.meta
		} else if tbl := t.conn.db.tables[tree.Table]; tbl != nil {
			txTableMeta = tbl.meta
		}
		if len(tree.Rows) > 1 && len(tree.Columns) > 0 && cap(work.batch) == 0 {
			work.batch = make([]byte, 0, min(len(tree.Rows)*128, 32<<10))
		}
		for i := range tree.Rows {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
			}
			keyStart := len(work.keys)
			document, key, err := resolveInsertRowIntoWithKeyBuf(
				&work.batch, &work.keys,
				statement, tree, &tree.Rows[i], args,
				txTableMeta, state.primary, limits, t.conn.exprEnv(&t.conn.seqSession),
				t.conn.argsRawValidated,
			)
			if err != nil {
				return nil, err
			}
			// The flat encoder appends the first primary-key component. Keep
			// every component in the transaction's key arena so fan-out inserts
			// sharing a prefix do not collide in pending or durable storage.
			if tab := state.incarnation; tab != nil && len(tab.primaries) > 1 {
				for j := 1; j < len(tab.primaries); j++ {
					work.keys, _, err = appendDocumentKey(work.keys, document, tab.meta.PrimaryKeys[j], tab.primaries[j], limits.MaxKeyBytes-(len(work.keys)-keyStart))
					if err != nil {
						return nil, err
					}
				}
				key = byteview.String(work.keys[keyStart:])
			}
			if actionMeta != nil {
				document, err = rewriteTriggerRow(actionMeta, document, false, limits.MaxDocumentBytes)
				if err != nil {
					return nil, err
				}
			}
			if err := validateAfterBeforeRow(txTableMeta, document, t.conn.sqlClock()); err != nil {
				return nil, err
			}
			if err := validateDocument(
				state.schema, document, limits.MaxDocumentBytes,
				&state.validationTape,
			); err != nil {
				return nil, err
			}
			if len(key) > limits.MaxBatchBytes-candidateBytes ||
				len(document) > limits.MaxBatchBytes-candidateBytes-len(key) {
				t.conn.pointRaw = scratch
				return nil, fmt.Errorf(
					"%w: INSERT candidates exceed the %d-byte batch limit for table %q: %w",
					ErrTransactionTooLarge,
					limits.MaxBatchBytes, tableName, durable.ErrBatchTooLarge,
				)
			}
			candidateBytes += len(key) + len(document)
			if placement != nil {
				if err := routeState.add(placement, document, i); err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
			}
			if _, duplicate := seen[key]; duplicate {
				if tree.OnConflictDoNothing {
					continue
				}
				if conflictUpdate != nil {
					t.conn.pointRaw = scratch
					return nil, fmt.Errorf(
						"%w: candidate key %q appears twice in one VALUES batch",
						ErrUpsertCardinality, key,
					)
				}
				return nil, fmt.Errorf("%w: %q appears twice in one VALUES batch",
					ErrDuplicatePrimaryKey, key)
			}
			seen[key] = struct{}{}
			t.trackSerializablePointRead(state, key)
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], key)
			if err != nil {
				t.conn.pointRaw = scratch
				return nil, err
			}
			if found && tree.OnConflictDoNothing {
				continue
			}
			finalDocument := document
			if found && conflictUpdate != nil {
				var extractKey func([]byte) (string, error)
				if !isSyntheticRowID(state.primaryKey) {
					extractKey = func(doc []byte) (string, error) {
						if state.incarnation != nil {
							return tableDocumentKey(state.incarnation, doc, limits.MaxKeyBytes)
						}
						return documentKey(doc, state.primaryKey, state.primary, limits.MaxKeyBytes)
					}
				}
				var matched bool
				finalDocument, matched, err = t.conn.resolveConflictUpdateDocument(
					statement, tableName, key, scratch, document, args,
					state.schema, txTableMeta, limits, &state.validationTape, extractKey,
					actionMeta != nil,
				)
				if err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
				if !matched {
					continue
				}
			} else if found {
				t.conn.pointRaw = scratch
				return nil, t.conn.duplicateKey(key)
			}
			if previous, ok := state.writes.get(key); ok {
				prospectiveBytes -= len(key) + len(previous.document())
			}
			if len(key) > limits.MaxBatchBytes-prospectiveBytes ||
				len(finalDocument) > limits.MaxBatchBytes-prospectiveBytes-len(key) {
				t.conn.pointRaw = scratch
				return nil, fmt.Errorf(
					"%w: INSERT conflict action would exceed the %d-byte transaction batch limit for table %q: %w",
					ErrTransactionTooLarge, limits.MaxBatchBytes, tableName,
					durable.ErrBatchTooLarge,
				)
			}
			prospectiveBytes += len(key) + len(finalDocument)
			peakBytes = max(peakBytes, prospectiveBytes)
			if prospectiveBytes > limits.MaxBatchBytes {
				t.conn.pointRaw = scratch
				return nil, fmt.Errorf(
					"%w: INSERT would stage %d key/document bytes for table %q, limit %d: %w",
					ErrTransactionTooLarge, prospectiveBytes, tableName,
					limits.MaxBatchBytes, durable.ErrBatchTooLarge,
				)
			}
			if peakBytes > limits.MaxBatchBytes {
				t.conn.pointRaw = scratch
				return nil, fmt.Errorf(
					"%w: INSERT would stage %d key/document bytes for table %q, limit %d: %w",
					ErrTransactionTooLarge, peakBytes, tableName,
					limits.MaxBatchBytes, durable.ErrBatchTooLarge,
				)
			}
			if after && conflictUpdate != nil {
				old, rowEvent := []byte(nil), sqlast.TriggerInsert
				if found {
					old, rowEvent = scratch, sqlast.TriggerUpdate
				}
				if err := prior.addEvent(old, rowEvent, limits.MaxBatchBytes); err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
			}
			staged = append(staged, stagedTxMutation{key: key, document: finalDocument})
		}
		t.conn.pointRaw = scratch
		if err := t.conn.routeInsertStaged(tableName, staged); err != nil {
			return nil, err
		}
	case query.DMLUpdate:
		assignments := statement.Tree().Update.Assignments
		if len(assignments) != 0 {
			if err := validateDeclaredColumnAssignments(
				tableName, state.incarnation.meta, assignments,
			); err != nil {
				return nil, err
			}
			if err := validateColumnAssignmentBindings(assignments, args); err != nil {
				return nil, err
			}
			if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
				return nil, err
			}
			if err := t.conn.routeDelete(statement, args); err != nil {
				return nil, err
			}
			keys, err := t.conn.matchingKeysTransaction(
				ctx, t, statement, args, state, 0,
			)
			if err != nil {
				return nil, err
			}
			if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
				return nil, err
			}
			scratch := t.conn.pointRaw[:0]
			cancellable := contextCanCancel(ctx)
			prospectiveBytes := state.stagedBytes
			peakBytes := max(state.highWaterBytes, prospectiveBytes)
			var (
				moveLive  map[string]bool
				moveProbe []byte
			)
			for _, key := range keys {
				if cancellable {
					if err := contextCheckpoint(ctx); err != nil {
						t.conn.pointRaw = scratch
						return nil, err
					}
				}
				var found bool
				scratch, found, err = state.appendRaw(scratch[:0], key)
				if err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
				if !found {
					t.conn.pointRaw = scratch
					return nil, ErrTransactionConflict
				}
				var updateMeta *tableMeta
				if state.incarnation != nil {
					updateMeta = state.incarnation.meta
				}
				document, err := materializeColumnAssignmentsWithMeta(
					statement, &t.conn.exec, scratch, assignments, args,
					limits.MaxDocumentBytes, updateMeta, t.conn.exprEnv(&t.conn.seqSession),
				)
				if err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
				if actionMeta != nil {
					if after {
						if err := prior.add(scratch, limits.MaxBatchBytes); err != nil {
							return nil, err
						}
					}
					document, err = rewriteTriggerImagesInto(nil, actionMeta, document, scratch, event, limits.MaxDocumentBytes)
					if err != nil {
						return nil, err
					}
				}
				if updateMeta != nil {
					if t.conn.db != nil {
						document, err = applyGeneratedColumnsWithRuntime(document, updateMeta, limits.MaxDocumentBytes, false, t.conn.db.extensions, t.conn.db.wasmFuncs)
					} else {
						document, err = applyGeneratedColumns(document, updateMeta, limits.MaxDocumentBytes, false)
					}
					if err != nil {
						t.conn.pointRaw = scratch
						return nil, err
					}
				}
				if err := validateDocument(
					state.schema, document, limits.MaxDocumentBytes,
					&state.validationTape,
				); err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
				if state.incarnation != nil && state.incarnation.meta != nil {
					if err := validateAfterBeforeRow(state.incarnation.meta, document, t.conn.sqlClock()); err != nil {
						t.conn.pointRaw = scratch
						return nil, err
					}
				}
				if err := t.conn.routeUpdate(statement, args, document); err != nil {
					t.conn.pointRaw = scratch
					return nil, err
				}
				if !isSyntheticRowID(state.primaryKey) {
					var newKey string
					if state.incarnation != nil {
						newKey, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
					} else {
						newKey, err = documentKey(
							document, state.primaryKey, state.primary,
							limits.MaxKeyBytes,
						)
					}
					if err != nil {
						t.conn.pointRaw = scratch
						return nil, err
					}
					if key != newKey {
						// The row moves to newKey. Like PostgreSQL's immediate
						// primary-key check, rows move in scan order and a new
						// key still live at that point is a duplicate.
						if moveLive == nil {
							moveLive = make(map[string]bool, 4)
						}
						moveLive[key] = false
						live, tracked := moveLive[newKey]
						if !tracked {
							var found bool
							moveProbe, found, err = state.appendRaw(moveProbe[:0], newKey)
							if err != nil {
								t.conn.pointRaw = scratch
								return nil, err
							}
							live = found
						}
						if live {
							t.conn.pointRaw = scratch
							return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
						}
						newKey = strings.Clone(newKey)
						moveLive[newKey] = true
						prospectiveBytes += len(newKey) + len(document)
						peakBytes = max(peakBytes, prospectiveBytes)
						if peakBytes > limits.MaxBatchBytes {
							t.conn.pointRaw = scratch
							return nil, fmt.Errorf(
								"%w: UPDATE would stage %d key/document bytes for table %q, limit %d: %w",
								ErrTransactionTooLarge, peakBytes, tableName,
								limits.MaxBatchBytes, durable.ErrBatchTooLarge,
							)
						}
						moved = append(moved, txRowMove{index: len(staged), from: key})
						staged = append(staged, stagedTxMutation{key: newKey, document: document})
						continue
					}
				}
				if previous, ok := state.writes.get(key); ok {
					prospectiveBytes -= len(key) + len(previous.document())
				}
				if len(key) > limits.MaxBatchBytes-prospectiveBytes ||
					len(document) > limits.MaxBatchBytes-prospectiveBytes-len(key) {
					t.conn.pointRaw = scratch
					return nil, fmt.Errorf(
						"%w: UPDATE would stage more than %d key/document bytes for table %q: %w",
						ErrTransactionTooLarge, limits.MaxBatchBytes, tableName,
						durable.ErrBatchTooLarge,
					)
				}
				prospectiveBytes += len(key) + len(document)
				peakBytes = max(peakBytes, prospectiveBytes)
				if peakBytes > limits.MaxBatchBytes {
					t.conn.pointRaw = scratch
					return nil, fmt.Errorf(
						"%w: UPDATE would stage %d key/document bytes for table %q, limit %d: %w",
						ErrTransactionTooLarge, peakBytes, tableName,
						limits.MaxBatchBytes, durable.ErrBatchTooLarge,
					)
				}
				staged = append(staged, stagedTxMutation{
					key: key, document: document,
				})
			}
			t.conn.pointRaw = scratch
			break
		}
		document, err := operandDocument(
			statement, statement.Tree().Update.Doc, args)
		if err != nil {
			return nil, err
		}
		if state.incarnation != nil && state.incarnation.meta != nil {
			if t.conn.db != nil {
				document, err = applyGeneratedColumnsWithRuntime(document, state.incarnation.meta, limits.MaxDocumentBytes, false, t.conn.db.extensions, t.conn.db.wasmFuncs)
			} else {
				document, err = applyGeneratedColumns(document, state.incarnation.meta, limits.MaxDocumentBytes, false)
			}
			if err != nil {
				return nil, err
			}
		}
		if len(document) > limits.MaxDocumentBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		if err := t.conn.routeUpdate(statement, args, document); err != nil {
			return nil, err
		}
		keys, err := t.conn.matchingKeysTransaction(
			ctx, t, statement, args, state, len(document))
		if err != nil {
			return nil, err
		}
		if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
			return nil, err
		}
		if actionMeta != nil {
			for _, key := range keys {
				old, err := t.conn.triggerOld(state, key)
				if err != nil {
					return nil, err
				}
				if after {
					if err := prior.add(old, limits.MaxBatchBytes); err != nil {
						return nil, err
					}
				}
				rewritten, err := rewriteTriggerImagesInto(nil, actionMeta, document, old, event, limits.MaxDocumentBytes)
				if err != nil {
					return nil, err
				}
				if err := validateDocument(state.schema, rewritten, limits.MaxDocumentBytes, &state.validationTape); err != nil {
					return nil, err
				}
				if err := validateAfterBeforeRow(actionMeta, rewritten, t.conn.sqlClock()); err != nil {
					return nil, err
				}
				if err := t.conn.routeUpdate(statement, args, rewritten); err != nil {
					return nil, err
				}
				if !isSyntheticRowID(state.primaryKey) {
					newKey, err := tableDocumentKey(state.incarnation, rewritten, limits.MaxKeyBytes)
					if err != nil {
						return nil, err
					}
					if key != newKey {
						return nil, ErrUpdatePrimaryKey
					}
				}
				staged = append(staged, stagedTxMutation{key: key, document: rewritten})
			}
			break
		}
		if len(keys) != 0 {
			if err := validateDocument(
				state.schema, document, limits.MaxDocumentBytes,
				&state.validationTape,
			); err != nil {
				return nil, err
			}
		}
		if len(keys) > 0 && state.incarnation != nil {
			if err := validateAfterBeforeRow(state.incarnation.meta, document, t.conn.sqlClock()); err != nil {
				return nil, err
			}
		}
		if !isSyntheticRowID(state.primaryKey) {
			var newKey string
			if state.incarnation != nil {
				newKey, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
			} else {
				newKey, err = documentKey(
					document, state.primaryKey, state.primary, limits.MaxKeyBytes,
				)
			}
			if err != nil {
				return nil, err
			}
			for _, key := range keys {
				if key != newKey {
					return nil, errors.New("vibedb: UPDATE cannot change a document's primary key")
				}
			}
		}
		for _, key := range keys {
			staged = append(staged, stagedTxMutation{key: key, document: document})
		}
	case query.DMLDelete:
		if err := t.conn.routeDelete(statement, args); err != nil {
			return nil, err
		}
		keys, err := t.conn.matchingKeysTransaction(
			ctx, t, statement, args, state, 0)
		if err != nil {
			return nil, err
		}
		if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
			return nil, err
		}
		for _, key := range keys {
			if actionMeta != nil {
				old, err := t.conn.triggerOld(state, key)
				if err != nil {
					return nil, err
				}
				if _, err := rewriteTriggerImagesInto(nil, actionMeta, nil, old, event, limits.MaxDocumentBytes); err != nil {
					return nil, err
				}
				if after || (afterStatement && returning != nil) {
					if err := prior.add(old, limits.MaxBatchBytes); err != nil {
						return nil, err
					}
				}
			}
			staged = append(staged, stagedTxMutation{key: key, remove: true})
		}
	default:
		return nil, fmt.Errorf("vibedb: unsupported transaction statement %s", statement.Kind())
	}

	// storage is what the write set receives: a moved row also removes its
	// old key. staged keeps one entry per affected row for triggers and
	// RETURNING.
	storage := staged
	if len(moved) > 0 {
		storage = make([]stagedTxMutation, 0, len(staged)+len(moved))
		for _, mv := range moved {
			storage = append(storage, stagedTxMutation{key: mv.from, remove: true})
		}
		storage = append(storage, staged...)
	}
	limit := limits.MaxBatchDocuments
	distinct := state.highWaterKeys
	if distinct < state.writes.count() {
		distinct = state.writes.count()
	}
	for _, mutation := range storage {
		if _, present := state.writes.get(mutation.key); !present {
			distinct++
		}
	}
	if distinct > limit {
		return nil, fmt.Errorf(
			"%w: statement would bring table %q to %d distinct keys, limit %d: %w",
			ErrTransactionTooLarge, tableName, distinct, limit, durable.ErrBatchTooLarge)
	}
	stagedBytes := state.highWaterBytes
	if stagedBytes < state.stagedBytes {
		stagedBytes = state.stagedBytes
	}
	probeBytes := state.stagedBytes
	for _, mutation := range storage {
		if previous, ok := state.writes.get(mutation.key); ok {
			probeBytes -= len(mutation.key) + len(previous.document())
		}
		probeBytes += len(mutation.key) + len(mutation.document)
		if probeBytes > stagedBytes {
			stagedBytes = probeBytes
		}
		if stagedBytes > limits.MaxBatchBytes {
			return nil, fmt.Errorf(
				"%w: statement would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, stagedBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
	}
	if err := t.resolveStagedMutationsContext(ctx, state, storage); err != nil {
		return nil, err
	}
	if err := validateTransactionUniqueStatement(ctx, state, storage); err != nil {
		return nil, err
	}
	if err := t.conn.db.validateTxExcludeLocked(tableName, state, storage); err != nil {
		return nil, err
	}
	after = after && len(staged) > 0
	applyBeforeReturning := after || afterStatement
	if applyBeforeReturning && !beforeStatement && t.conn.triggerDepth == 0 {
		if err := t.savepoint(triggerMark); err != nil {
			return nil, err
		}
		defer func() { resultErr = finishTriggerMark(t, resultErr) }()
	}
	if applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, moved, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, storage); err != nil {
				return nil, err
			}
		}

		if after {
			for i, row := range staged {
				if err := triggers.fireRow(ctx, row.document, prior.get(i), prior.event(i, event)); err != nil {
					return nil, err
				}
			}
		}
		// AFTER STATEMENT follows all AFTER ROW actions and runs once even
		// when the predicate selected no rows.
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New(
				"vibedb: internal RETURNING cursor is nil",
			)
		}
		insertSource := statement.Kind() == query.DMLInsert &&
			prepared != nil && prepared.insertSource != nil
		// Trigger statements have reused the point documents that held
		// the INSERT ... SELECT rows; rebuild them from the detached rows.
		rebuild := !insertSource || applyBeforeReturning
		if rebuild {
			t.conn.pointDocs.Reset()
		}
		for i := range staged {
			if !rebuild {
				break
			}
			var document []byte
			if statement.Kind() == query.DMLDelete && applyBeforeReturning {
				document = prior.get(i)
			} else if statement.Kind() == query.DMLDelete {
				raw, found, err := state.appendRaw(t.conn.pointRaw[:0], staged[i].key)
				if err != nil {
					return nil, err
				}
				if !found {
					continue
				}
				document = raw
			} else {
				document = staged[i].document
			}
			if _, err := t.conn.pointDocs.Append(document); err != nil {
				return nil, err
			}
		}
		var cursor query.Cursor
		var err error
		if insertSource {
			if !insertSourceAccount.active {
				return nil, errors.New(
					"vibedb: internal transaction INSERT SELECT account is inactive",
				)
			}
			cursor, err = runInsertSelectReturning(
				returning, &t.conn.exec,
				query.FromSegment(&t.conn.pointDocs),
				&insertSourceAccount.budget,
				insertSourceAccount.sourceRootBytes,
			)
		} else {
			cursor, err = returning.RunInto(
				&t.conn.exec, query.FromSegment(&t.conn.pointDocs), nil,
			)
		}
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if !applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, moved, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, storage); err != nil {
				return nil, err
			}
		}
	}
	return result{affected: int64(len(staged))}, nil
}

func (t *tx) consumePrimaryMutationGuard(relation string, selected []string) error {
	guard := t.primaryMutationGuard
	if guard == nil {
		return nil
	}
	t.primaryMutationGuard = nil
	if guard.relation != relation || len(guard.keys) != len(selected) {
		return ErrDistributedTransactionConflict
	}
	ordered := slices.Clone(selected)
	slices.Sort(ordered)
	for i := range ordered {
		if ordered[i] != guard.keys[i] {
			return ErrDistributedTransactionConflict
		}
	}
	return nil
}

// stageInsertSelect evaluates the source against the transaction view that
// existed at statement entry, then resolves every fallible write decision into
// statement-local storage. applyResolvedMutations remains the only publication
// into the transaction overlay, so an error cannot expose a prefix even to the
// next statement in the same transaction.
func (t *tx) stageInsertSelect(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	state *txTable,
	plan *insertSelectPlan,
	dst []stagedTxMutation,
	account *insertSelectStageAccount,
	actionMeta *tableMeta,
	images *txTriggerImages,
) ([]stagedTxMutation, error) {
	if account == nil {
		return dst, errors.New(
			"vibedb: internal transaction INSERT SELECT account is nil",
		)
	}
	*account = insertSelectStageAccount{}
	cursor, sourceRetained, err := t.runInsertSource(ctx, plan, args)
	if err != nil {
		return dst, err
	}
	c := t.conn
	intermediate, err := newInsertSelectIntermediateBudget(
		c.exec.Options, sourceRetained,
	)
	if err != nil {
		return dst, err
	}
	sourceRootBytes := c.exec.Result.RetainedBytes()
	c.pointDocs.Reset()
	c.insertKeyRaw = c.insertKeyRaw[:0]
	if c.insertSeen == nil {
		c.insertSeen = make(map[string]struct{})
	} else {
		clear(c.insertSeen)
	}
	defer clear(c.insertSeen)
	scratch := c.pointRaw[:0]
	prospectiveDistinct := state.writes.count()
	prospectiveBytes := state.stagedBytes
	insert := statement.Tree().Insert
	conflictUpdate := insert.OnConflictUpdate
	placement := c.clusterBinding(insert.Table)
	var txTableMeta *tableMeta
	if state.incarnation != nil {
		txTableMeta = state.incarnation.meta
	} else if tbl := c.db.tables[insert.Table]; tbl != nil {
		txTableMeta = tbl.meta
	}
	if targetUniqueIdx, targetErr := resolveInsertConflictTarget(statement.SQL(), insert, txTableMeta); targetErr != nil {
		return dst, targetErr
	} else if targetUniqueIdx != nil {
		return dst, sqlast.NewFeatureNotSupportedError(
			statement.SQL(), insert.Pos,
			"non-primary-key ON CONFLICT target must execute through the unique-index conflict path",
		)
	}
	var rowDocBuf []byte
	var conflictCandidates []seedDocument
	cancellable := ctx.Done() != nil
	row := 0
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			c.pointRaw = scratch
			return dst, nextErr
		}
		if !next {
			break
		}
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		var document []byte
		if len(plan.fields) > 0 {
			rowDocBuf = plan.appendRow(rowDocBuf[:0], &cursor, state.limits.MaxDocumentBytes)
			document = append([]byte(nil), rowDocBuf...)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				c.pointRaw = scratch
				return dst, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(insert), Columns: 1,
					Type: cell.Kind(), Row: row,
				}
			}
			document = cell.Payload()
		}
		document, err = applyColumnDefaultsAndIdentity(
			document, txTableMeta, state.limits.MaxDocumentBytes, insert.Overriding, c.exprEnv(&c.seqSession),
		)
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if actionMeta != nil {
			document, err = rewriteTriggerRow(actionMeta, document, false, state.limits.MaxDocumentBytes)
			if err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		if txTableMeta != nil {
			if err := validateAfterBeforeRow(txTableMeta, document, t.conn.sqlClock()); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
		}
		if err := validateDocumentWithIntermediateBudget(
			state.schema, document, state.limits.MaxDocumentBytes,
			&state.validationTape, &intermediate,
		); err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		keyStart := len(c.insertKeyRaw)
		var key string
		var keyCharge int64
		if state.incarnation != nil && len(state.incarnation.primaries) > 1 {
			c.insertKeyRaw, key, keyCharge, err = appendTableDocumentKeyBudgeted(
				c.insertKeyRaw, document, state.incarnation,
				state.limits.MaxKeyBytes, &intermediate,
			)
		} else {
			c.insertKeyRaw, key, keyCharge, err = appendDocumentKeyBudgeted(
				c.insertKeyRaw, document, state.primaryKey,
				state.primary, state.limits.MaxKeyBytes, &intermediate,
			)
		}
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if _, duplicate := c.insertSeen[key]; duplicate {
			c.insertKeyRaw = c.insertKeyRaw[:keyStart]
			intermediate.release(keyCharge)
			if insert.OnConflictDoNothing {
				row++
				continue
			}
			if conflictUpdate != nil {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: candidate key %q appears twice in one SELECT source",
					ErrUpsertCardinality, key,
				)
			}
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: %q appears twice in one SELECT source",
				ErrDuplicatePrimaryKey, key,
			)
		}
		c.insertSeen[key] = struct{}{}
		if conflictUpdate != nil {
			if err := intermediate.admit(insertSelectStagedRowBytesFor(
				document, key, state.validationTape,
				int64(unsafe.Sizeof(seedDocument{})),
			)); err != nil {
				c.pointRaw = scratch
				return dst, err
			}
			conflictCandidates = append(conflictCandidates, seedDocument{
				key: strings.Clone(key), document: bytes.Clone(document),
			})
			row++
			continue
		}
		var found bool
		found, err = state.contains(key)
		if err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		if found {
			if insert.OnConflictDoNothing {
				row++
				continue
			}
			c.pointRaw = scratch
			return dst, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
		}
		nextDistinct := prospectiveDistinct
		nextBytes := prospectiveBytes
		if previous, present := state.writes.get(key); present {
			nextBytes -= len(key) + len(previous.document())
		} else {
			nextDistinct++
		}
		if nextDistinct > state.limits.MaxBatchDocuments {
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: INSERT SELECT would bring table %q above %d transaction keys: %w",
				ErrTransactionTooLarge, insert.Table,
				state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
			)
		}
		if len(key) > state.limits.MaxBatchBytes-nextBytes ||
			len(document) > state.limits.MaxBatchBytes-nextBytes-len(key) {
			c.pointRaw = scratch
			return dst, fmt.Errorf(
				"%w: INSERT SELECT exceeds the %d-byte transaction batch limit for table %q: %w",
				ErrTransactionTooLarge, state.limits.MaxBatchBytes,
				insert.Table, durable.ErrBatchTooLarge,
			)
		}
		if err := intermediate.admit(insertSelectStagedRowBytesFor(
			document, key, state.validationTape,
			int64(unsafe.Sizeof(stagedTxMutation{})),
		)); err != nil {
			c.pointRaw = scratch
			return dst, err
		}
		ordinal, appendErr := c.pointDocs.Append(document)
		if appendErr != nil {
			c.pointRaw = scratch
			return dst, appendErr
		}
		dst = append(dst, stagedTxMutation{
			key: key, document: c.pointDocs.DocAt(ordinal).Src,
		})
		prospectiveDistinct = nextDistinct
		prospectiveBytes = nextBytes + len(key) + len(document)
		row++
	}
	if conflictUpdate != nil {
		var extractKey func([]byte) (string, error)
		if !isSyntheticRowID(state.primaryKey) {
			extractKey = func(doc []byte) (string, error) {
				if state.incarnation != nil {
					return tableDocumentKey(state.incarnation, doc, state.limits.MaxKeyBytes)
				}
				return documentKey(doc, state.primaryKey, state.primary, state.limits.MaxKeyBytes)
			}
		}
		for i := range conflictCandidates {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					c.pointRaw = scratch
					return dst, err
				}
			}
			cand := conflictCandidates[i]
			t.trackSerializablePointRead(state, cand.key)
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], cand.key)
			if err != nil {
				c.pointRaw = scratch
				return dst, err
			}
			finalDocument := cand.document
			if found {
				var matched bool
				finalDocument, matched, err = c.resolveConflictUpdateDocument(
					statement, insert.Table, cand.key, scratch, cand.document, args,
					state.schema, txTableMeta, state.limits, &state.validationTape, extractKey,
					actionMeta != nil,
				)
				if err != nil {
					c.pointRaw = scratch
					return dst, err
				}
				if !matched {
					continue
				}
			}
			nextDistinct := prospectiveDistinct
			nextBytes := prospectiveBytes
			if previous, present := state.writes.get(cand.key); present {
				nextBytes -= len(cand.key) + len(previous.document())
			} else {
				nextDistinct++
			}
			if nextDistinct > state.limits.MaxBatchDocuments {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: INSERT SELECT would bring table %q above %d transaction keys: %w",
					ErrTransactionTooLarge, insert.Table,
					state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
				)
			}
			if len(cand.key) > state.limits.MaxBatchBytes-nextBytes ||
				len(finalDocument) > state.limits.MaxBatchBytes-nextBytes-len(cand.key) {
				c.pointRaw = scratch
				return dst, fmt.Errorf(
					"%w: INSERT SELECT exceeds the %d-byte transaction batch limit for table %q: %w",
					ErrTransactionTooLarge, state.limits.MaxBatchBytes,
					insert.Table, durable.ErrBatchTooLarge,
				)
			}
			if images != nil {
				old, rowEvent := []byte(nil), sqlast.TriggerInsert
				if found {
					old, rowEvent = scratch, sqlast.TriggerUpdate
				}
				if err := images.addEvent(old, rowEvent, state.limits.MaxBatchBytes); err != nil {
					c.pointRaw = scratch
					return dst, err
				}
			}
			ordinal, appendErr := c.pointDocs.Append(finalDocument)
			if appendErr != nil {
				c.pointRaw = scratch
				return dst, appendErr
			}
			dst = append(dst, stagedTxMutation{
				key: cand.key, document: c.pointDocs.DocAt(ordinal).Src,
			})
			prospectiveDistinct = nextDistinct
			prospectiveBytes = nextBytes + len(cand.key) + len(finalDocument)
		}
	}
	c.pointRaw = scratch
	if err := c.routeInsertStagedWithBinding(placement, dst); err != nil {
		return dst, err
	}
	account.budget = intermediate
	account.sourceRootBytes = sourceRootBytes
	account.active = true
	return dst, nil
}

func (t *tx) runInsertSource(
	ctx context.Context,
	plan *insertSelectPlan,
	args []any,
) (query.Cursor, int64, error) {
	if plan == nil || plan.statement == nil {
		return query.Cursor{}, 0, errors.New(
			"vibedb: INSERT SELECT has no prepared transaction source plan",
		)
	}
	statement := plan.statement
	if n := statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	if plan.snapshot != nil {
		return statement.RunIntermediateInto(&t.conn.exec, *plan.snapshot, args)
	}
	if sourceIndependentStatement(statement) {
		return statement.RunIntermediateInto(&t.conn.exec, query.Source{}, args)
	}
	requiresCatalog := statement.RequiresCatalog()
	if requiresCatalog {
		for _, dependency := range plan.dependencies {
			if st := t.tables[dependency.name]; st != nil && st.incarnation != nil &&
				st.incarnation.meta.isUnpopulatedMatView() {
				return query.Cursor{}, 0, fmt.Errorf(
					"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
					ErrMaterializedViewNotPopulated, dependency.name,
				)
			}
		}
		source, err := t.conn.materializeTransactionJoinSource(
			ctx, t, statement.Table(), plan.dependencies,
		)
		if err != nil {
			return query.Cursor{}, 0, err
		}
		return statement.RunIntermediateInto(&t.conn.exec, source, args)
	}
	if st := t.tables[statement.Table()]; st != nil && st.incarnation != nil &&
		st.incarnation.meta.isUnpopulatedMatView() {
		return query.Cursor{}, 0, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, statement.Table(),
		)
	}
	source, err := t.querySource(statement.Table())
	if err != nil {
		pos := insertSourceDependencyPosition(plan, statement.Table())
		if errors.Is(err, ErrTableNotFound) {
			return query.Cursor{}, 0, missingTableDependency(
				statement.Table(), pos, true,
			)
		}
		return query.Cursor{}, 0, err
	}
	return statement.RunIntermediateInto(&t.conn.exec, source, args)
}

// matchingKeysTransaction evaluates a DML predicate directly over the BEGIN
// snapshot plus the bounded pending overlay. Primary-key predicates stay
// point reads; every other predicate streams the merged view once. No heap
// table proportional to the base table is built.
func (c *conn) matchingKeysTransaction(
	ctx context.Context,
	transaction *tx,
	statement *query.DMLStatement,
	args []any,
	state *txTable,
	valueBytes int,
) ([]string, error) {
	window, err := newMutationWindow(
		statement, args, state.primaryKey, state.limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		c.matchKeys = c.matchKeys[:0]
		return c.matchKeys, nil
	}
	budget := transactionMatchBudget{
		table:      statement.Table(),
		state:      state,
		valueBytes: valueBytes,
		distinct:   state.writes.count(),
		bytes:      state.stagedBytes,
	}
	var where *sqlast.Expr
	switch statement.Tree().Kind {
	case sqlast.KindUpdate:
		if statement.Tree().Update.Filter != nil {
			where = statement.Tree().Update.Filter.Where
		}
	case sqlast.KindDelete:
		if statement.Tree().Delete.Filter != nil {
			where = statement.Tree().Delete.Filter.Where
		}
	}
	keys, point, err := primaryPredicateKeys(
		where, state.primaryKey, args, c.pointKeys,
		state.limits.MaxKeyBytes)
	c.pointKeys = keys
	if point || err != nil {
		if err != nil {
			return nil, err
		}
		transaction.trackSerializablePointReads(state, keys)
		present := keys[:0]
		selector := newMutationKeySelector(window, state.limits.MaxBatchDocuments)
		selector.keys = c.matchKeys[:0]
		scratch := c.pointRaw[:0]
		cancellable := ctx.Done() != nil
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					c.pointRaw = scratch
					return nil, err
				}
			}
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], key)
			if err != nil {
				c.pointRaw = scratch
				return nil, err
			}
			if found {
				if window.limited {
					selector.add(key)
				} else {
					if err := budget.admit(key); err != nil {
						c.pointRaw = scratch
						return nil, err
					}
					present = append(present, key)
				}
			}
		}
		clear(keys[len(present):])
		c.pointRaw = scratch
		c.pointKeys = present
		if !window.limited {
			return present, nil
		}
		if err := admitTransactionSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, state.limits.MaxBatchDocuments)
	selector.keys = keys
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		owned := string(key)
		if window.limited {
			selector.add(owned)
			return nil
		}
		if err := budget.admit(owned); err != nil {
			return err
		}
		keys = append(keys, owned)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if state.snapshot != nil && !state.truncated {
		if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, document []byte) error {
			if mutation, shadowed := state.writes.get(string(key)); shadowed {
				if mutation.remove {
					return nil
				}
				return filter.Add(key, mutation.document())
			}
			return filter.Add(key, document)
		}); err != nil {
			return nil, err
		}
	}
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		if (mutation.existed && !state.truncated) || mutation.remove {
			continue
		}
		if err := filter.Add(byteview.Bytes(key), mutation.document()); err != nil {
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		if err := admitTransactionSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}
	c.matchKeys = keys
	return keys, nil
}

func admitTransactionSelection(
	budget *transactionMatchBudget,
	keys []string,
) error {
	for _, key := range keys {
		if err := budget.admit(key); err != nil {
			return err
		}
	}
	return nil
}

// transactionMatchBudget applies the transaction's distinct-key and byte
// admission while a filtered mutation is still streaming its isolation cut.
// Existing pending entries are replacements rather than additional keys, and
// their prior value bytes stop counting exactly as they will in execMutation's
// final admission pass.
type transactionMatchBudget struct {
	table      string
	state      *txTable
	valueBytes int
	distinct   int
	bytes      int
}

func (b *transactionMatchBudget) admit(key string) error {
	limits := b.state.limits
	nextDistinct := b.distinct
	nextBytes := b.bytes
	if previous, present := b.state.writes.get(key); present {
		nextBytes -= len(key) + len(previous.document())
	} else {
		nextDistinct++
	}
	if nextDistinct > limits.MaxBatchDocuments {
		return fmt.Errorf(
			"%w: statement would bring table %q above %d distinct transaction keys: %w",
			ErrTransactionTooLarge, b.table, limits.MaxBatchDocuments,
			durable.ErrBatchTooLarge,
		)
	}
	if len(key) > limits.MaxBatchBytes-nextBytes ||
		b.valueBytes > limits.MaxBatchBytes-nextBytes-len(key) {
		return fmt.Errorf(
			"%w: statement would exceed the %d-byte transaction batch limit for table %q: %w",
			ErrTransactionTooLarge, limits.MaxBatchBytes, b.table,
			durable.ErrBatchTooLarge,
		)
	}
	b.distinct = nextDistinct
	b.bytes = nextBytes + len(key) + b.valueBytes
	return nil
}

func (t *tx) stage(state *txTable, key string, document []byte, remove bool) error {
	existed := false
	if entry, present := state.writes.get(key); present {
		existed = entry.existed
	} else {
		t.trackSerializablePointRead(state, key)
		if state.snapshot != nil && !state.truncated {
			var found bool
			var err error
			if state.incarnation.isColumnar() {
				found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(key))
			} else {
				var raw []byte
				raw, found, err = state.snapshot.AppendRaw(
					state.existenceScratch[:0], byteview.Bytes(key),
				)
				state.existenceScratch = raw[:0]
			}
			if err != nil {
				return err
			}
			existed = found
		}
	}
	return t.stageKnown(state, key, document, remove, existed)
}

// applyStagedMutations is the transaction statement's two-phase publication.
// Resolve every potentially fallible snapshot lookup before changing pending;
// once that pass succeeds, stageKnown only updates transaction-owned memory.
func (t *tx) applyStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	if err := t.resolveStagedMutations(state, staged); err != nil {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}

func (t *tx) resolveStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	return t.resolveStagedMutationsContext(
		backgroundContext, state, staged,
	)
}

func (t *tx) resolveStagedMutationsContext(
	ctx context.Context,
	state *txTable,
	staged []stagedTxMutation,
) error {
	cancellable := ctx.Done() != nil
	for i := range staged {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		mutation := &staged[i]
		if entry, present := state.writes.get(mutation.key); present {
			mutation.existed = entry.existed
			continue
		}
		t.trackSerializablePointRead(state, mutation.key)
		if state.snapshot == nil || state.truncated {
			continue
		}
		var found bool
		var err error
		if state.incarnation.isColumnar() {
			found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(mutation.key))
		} else {
			var raw []byte
			raw, found, err = state.snapshot.AppendRaw(
				state.existenceScratch[:0], byteview.Bytes(mutation.key),
			)
			state.existenceScratch = raw[:0]
		}
		if err != nil {
			return err
		}
		mutation.existed = found
	}
	return nil
}

// applyResolvedMutations publishes one resolved statement into state. Only a
// spill I/O failure can fail it, and that poisons the whole transaction, so a
// partly applied statement is never observable by a statement that runs.
func (t *tx) applyResolvedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	for i := range staged {
		mutation := &staged[i]
		if err := t.stageKnown(
			state, mutation.key, mutation.document,
			mutation.remove, mutation.existed,
		); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) stageKnown(
	state *txTable,
	key string,
	document []byte,
	remove, existed bool,
) error {
	if err := t.spillFailure(); err != nil {
		return err
	}
	if err := t.maybeSpill(state, len(key)+len(document)); err != nil {
		return err
	}
	if spill := state.writes.spill; spill != nil {
		previous, present := spill.get(key)
		if present {
			t.recordSavepointOverwrite(state, key, &previous)
			state.stagedBytes -= len(key) + len(previous.document())
			state.writes.delta -= rowDelta(previous)
		}
		if _, _, err := spill.put(key, document, remove, existed, state.statementRevision); err != nil {
			return err
		}
		next := txMutation{remove: remove, existed: existed}
		if present {
			next.existed = previous.existed
		}
		state.writes.delta += rowDelta(next)
		if !remove {
			state.stagedBytes += len(document)
		}
		state.stagedBytes += len(key)
		t.trackHighWater(state)
		return nil
	}
	entry, present := state.writes.entry(key)
	if !present {
		key = state.ownMutationKey(key)
		entry = state.reusable.take()
		entry.existed, entry.conflictRevision = existed, state.statementRevision
		state.writes.insert(key, entry)
	} else {
		t.recordSavepointOverwrite(state, key, entry)
		state.stagedBytes -= len(key) + len(entry.document())
	}
	state.setMutationDocument(entry, document, remove)
	state.stagedBytes += len(key) + len(entry.document())
	t.trackHighWater(state)
	return nil
}

func (t *tx) trackHighWater(state *txTable) {
	if state.writes.count() > state.highWaterKeys {
		state.highWaterKeys = state.writes.count()
	}
	if state.stagedBytes > state.highWaterBytes {
		state.highWaterBytes = state.stagedBytes
	}
}

// spillFailure reports the I/O failure that poisoned this transaction's spill
// file, if any. A poisoned transaction runs no further statement and cannot
// commit.
func (t *tx) spillFailure() error {
	if t.spill != nil {
		return t.spill.err
	}
	return nil
}

// txSpillPastBatch lets tests pin the heap staging-file commit, which
// still serves targets whose write set cannot spill.
var txSpillPastBatch = true

// maybeSpill moves state's write set to disk once its estimated heap
// footprint, including the incoming bytes, passes txSpillThreshold. Only tables
// that commit through a staging file spill: every other target keeps its
// native single-publication bound, which already caps the heap set.
func (t *tx) maybeSpill(state *txTable, incoming int) error {
	w := &state.writes
	if w.spill != nil || !txSpillSupported || t.conn == nil || t.conn.db == nil ||
		state.readCut != nil || state.pointBacked || !stagedCommitEligible(state.incarnation) {
		return nil
	}
	// A set larger than one durable batch would commit through chunked
	// batch updates; spilled, it commits through sorted ingest.
	overBatch := txSpillPastBatch && state.batchDocuments > 0 &&
		(w.count() >= state.batchDocuments || state.stagedBytes > state.batchBytes-incoming)
	if !overBatch && state.stagedBytes+incoming+txSpillHeapBytesPerKey*(w.count()+1) <= txSpillThreshold {
		return nil
	}
	return t.spillWrites(state)
}

// spillWrites moves state's heap write set into the transaction's spill
// file. The caller has checked that the set can spill.
func (t *tx) spillWrites(state *txTable) error {
	w := &state.writes
	if t.spill == nil {
		spill, err := openTxSpill(t.conn.db.path)
		if err != nil {
			return err
		}
		t.spill = spill
	}
	set, err := newTxSpillSet(t.spill)
	if err != nil {
		return err
	}
	var delta int64
	for i := range w.count() {
		key, m := w.at(i)
		if _, _, err := set.put(key, m.bytes, m.remove, m.existed, m.conflictRevision); err != nil {
			return err
		}
		delta += rowDelta(m)
	}
	w.pending, w.order, w.spill, w.delta = nil, nil, set, delta
	state.reusable = mutationPool{}
	return nil
}

// setMutationDocument replaces entry's row image with a copy of document, or
// clears it for a delete. A replacement that fits the existing buffer reuses
// it in place.
func (s *txTable) setMutationDocument(entry *txMutation, document []byte, remove bool) {
	entry.remove = remove
	if remove {
		entry.bytes = nil
		return
	}
	entry.bytes = append(entry.bytes[:0], document...)
}

// ownMutationKey moves an ephemeral statement key into append-only
// transaction storage before it becomes a map key or an order entry. Chunks
// are never overwritten while the transaction is live, satisfying Go's map
// key immutability rule; geometric chunks amortize ownership to a bounded
// number of allocations rather than one allocation per inserted key.
func (s *txTable) ownMutationKey(key string) string {
	if len(key) == 0 {
		return ""
	}
	if cap(s.keyChunk)-len(s.keyChunk) < len(key) {
		if cap(s.keyChunk) != 0 {
			s.keyChunks = append(s.keyChunks, s.keyChunk)
		}
		next := cap(s.keyChunk) * 2
		if next < 4096 {
			next = 4096
		}
		if next < len(key) {
			next = len(key)
		}
		remaining := s.limits.MaxBatchBytes - s.stagedBytes
		if remaining > 0 && next > remaining {
			next = remaining
		}
		if next < len(key) {
			next = len(key)
		}
		s.keyChunk = make([]byte, 0, next)
	}
	start := len(s.keyChunk)
	s.keyChunk = append(s.keyChunk, key...)
	return byteview.String(s.keyChunk[start:len(s.keyChunk):len(s.keyChunk)])
}

type commitDirtyTable struct {
	before uint64
	name   string
	state  *txTable
	table  *table
	// unchanged records that nothing committed to the table since the
	// transaction began, so every key still has the existence it was
	// written against and needs no per-key validation.
	unchanged bool
}

func (t *tx) Commit() error {
	if t.done {
		return errors.New("vibedb: transaction is already finished")
	}
	defer t.finish()
	committed := false
	defer func() {
		if t.conn != nil && t.conn.temps != nil {
			if committed {
				t.conn.temps.commitTx()
			} else {
				t.conn.temps.rollbackTx()
			}
		}
	}()
	if t.primaryMutationGuard != nil {
		return ErrDistributedTransactionConflict
	}
	if err := t.spillFailure(); err != nil {
		return fmt.Errorf("%w: transaction rolled back", err)
	}
	if t.hasPendingDDL() {
		if err := t.commitWithDDL(); err != nil {
			return err
		}
		committed = true
		return nil
	}
	var names [8]string
	dirtyNames := t.dirtyTableNames(names[:0])
	if len(dirtyNames) == 0 && t.distributedTarget == nil {
		committed = true
		return nil
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return err
	}
	t.releaseSnapshots()

	t.conn.db.mu.Lock()
	defer t.conn.db.mu.Unlock()
	if err := t.conn.db.settleCatalogLocked(); err != nil {
		return err
	}
	if err := t.checkDistributedTargetLocked(); err != nil {
		return err
	}
	if t.isolation == IsolationSerializable {
		readNames := make([]string, 0, len(t.tables))
		for name, state := range t.tables {
			if state.serialReadCoarse || len(state.serialReadOrder) != 0 {
				readNames = append(readNames, name)
			}
		}
		slices.Sort(readNames)
		for _, name := range readNames {
			state := t.tables[name]
			table := t.conn.db.tables[name]
			if table == nil || table != state.incarnation {
				return fmt.Errorf(
					"%w: serializable read table %q was dropped or replaced after BEGIN",
					ErrTransactionConflict, name,
				)
			}
			if state.serialReadCoarse {
				if state.conflicts.changedSince(state.conflictRevision) {
					return fmt.Errorf(
						"%w: serializable read table %q changed after BEGIN",
						ErrTransactionConflict, name,
					)
				}
				continue
			}
			key, historyOverflow, conflict := state.conflicts.conflict(
				state.conflictRevision, state.serialReadOrder,
			)
			if !conflict {
				continue
			}
			if historyOverflow {
				return fmt.Errorf(
					"%w: serializable read table %q exceeded its bounded conflict history after BEGIN",
					ErrTransactionConflict, name,
				)
			}
			return fmt.Errorf(
				"%w: serializable read table %q key %q changed after BEGIN",
				ErrTransactionConflict, name, key,
			)
		}
	}

	var small [8]commitDirtyTable
	dirty := small[:0]
	for _, name := range dirtyNames {
		state := t.tables[name]
		table := t.conn.db.tables[name]
		if table == nil || table != state.incarnation {
			return fmt.Errorf(
				"%w: table %q was dropped or replaced after BEGIN",
				ErrTransactionConflict, name,
			)
		}
		// Every commit to the table advances its revision, so a table whose
		// revision has not moved since BEGIN cannot conflict: skip the
		// per-key checks, which cost one lookup per written row.
		unchanged := state.conflicts != nil && !state.conflicts.changedSince(state.conflictRevision)
		if !unchanged {
			key, historyOverflow, conflict := t.writeConflict(state)
			if conflict {
				if historyOverflow {
					return fmt.Errorf(
						"%w: table %q exceeded its bounded conflict history after BEGIN",
						ErrTransactionConflict, name,
					)
				}
				return fmt.Errorf(
					"%w: table %q key %q changed after BEGIN",
					ErrTransactionConflict, name, key,
				)
			}
		}
		dirty = append(dirty, commitDirtyTable{name: name, state: state, table: table, unchanged: unchanged})
	}

	// Materialize every absent dirty table as an EMPTY durable file first. The
	// staged seeds join the transaction as ordinary batch entries. An aborted
	// or crashed transaction can leave that empty table behind — documented
	// catalog residue.
	for i := range dirty {
		if dirty[i].table.collection != nil {
			continue
		}
		if _, err := t.conn.db.materializeLocked(dirty[i].name, nil); err != nil {
			return transactionBatchError(err)
		}
		dirty[i].table = t.conn.db.tables[dirty[i].name]
		if dirty[i].table == nil || dirty[i].table.collection == nil {
			return fmt.Errorf(
				"vibedb: materialize table %q left no durable table",
				dirty[i].name,
			)
		}
	}

	for i := range dirty {
		if dirty[i].unchanged {
			continue
		}
		if err := t.validateWriteSet(
			dirty[i].table.collection, dirty[i].name, dirty[i].state,
		); err != nil {
			return err
		}
	}
	// A transaction may have begun before a unique index was created, and two
	// concurrent transactions can claim the same secondary value through
	// different primary keys without tripping the primary-key conflict clock.
	// Recheck every final overlay against the current durable cut while db.mu
	// fences the subsequent single- or multi-table publication.
	for i := range dirty {
		if err := validateTransactionUniqueCommit(
			dirty[i].table, dirty[i].state,
		); err != nil {
			return err
		}
		if err := t.conn.db.validateTxExcludeLocked(dirty[i].name, dirty[i].state, nil); err != nil {
			return err
		}
	}
	if err := t.validateForeignKeysAtCommitLocked(dirty); err != nil {
		return err
	}

	var err error
	if !t.stagedFits(dirty) && t.stagedCommitAllowed(dirty) {
		err = t.commitStaged(dirty)
	} else if len(dirty) == 1 && t.distributedTarget == nil {
		err = t.commitOneTable(dirty[0].name, dirty[0].table, dirty[0].state)
	} else {
		err = t.commitManyTables(dirty)
	}
	if err == nil {
		committed = true
	}
	return err
}

func (t *tx) writeConflict(
	state *txTable,
) (key string, historyOverflow, conflict bool) {
	if t.isolation != IsolationReadCommitted {
		if state.writes.spill == nil {
			return state.conflicts.conflict(state.conflictRevision, state.writes.order)
		}
		// Every key shares one begin revision, so checking a spilled set
		// in bounded batches answers exactly what one call over all keys
		// would.
		var batch [64]string
		for start := 0; start < state.writes.count(); start += len(batch) {
			n := min(len(batch), state.writes.count()-start)
			for i := range n {
				batch[i], _ = state.writes.at(start + i)
			}
			key, historyOverflow, conflict = state.conflicts.conflict(state.conflictRevision, batch[:n])
			if conflict {
				return key, historyOverflow, true
			}
		}
		return "", historyOverflow, false
	}
	var keys [1]string
	for wi := range state.writes.count() {
		pendingKey, entry := state.writes.at(wi)
		keys[0] = pendingKey
		key, historyOverflow, conflict = state.conflicts.conflict(
			entry.conflictRevision, keys[:],
		)
		if conflict {
			return key, historyOverflow, true
		}
	}
	return "", false, false
}

func (t *tx) dirtyTableNames(names []string) []string {
	for name, state := range t.tables {
		if stateHasDirtyOverlay(state) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func stateHasDirtyOverlay(state *txTable) bool {
	if state == nil || state.writes.count() == 0 {
		return false
	}
	for wi := range state.writes.count() {
		_, entry := state.writes.at(wi)
		// INSERT+DELETE of a key absent at its first statement observation is a
		// net no-op and must not
		// force a durable participant.
		if !entry.existed && entry.remove {
			continue
		}
		return true
	}
	return false
}

func (t *tx) commitOneTable(name string, table *table, state *txTable) error {
	collection := table.collection
	beforeGeneration := collection.Generation()
	var err error
	if table.isColumnar() {
		err = commitColumnarTxTable(table, state)
	} else {
		err = state.applyWrites(collection)
	}
	if collectionMutationPublished(collection, beforeGeneration, err) {
		table.conflicts.recordTransaction(state)
		t.conn.db.hnswOnTxTableCommitLocked(name, table, state)
		t.conn.db.sidecarsOnTxTableCommitLocked(name, table, state)
	}
	return transactionBatchError(err)
}

func (t *tx) commitManyTables(dirty []commitDirtyTable) error {
	// Every dirty table, including columnar participants, must prepare
	// before the shared decision can make any row visible.
	if t.conn.db.txnLog == nil {
		return errors.New("vibedb: database transaction log is not open")
	}
	// Opening or adopting a table registers it for log-wide failure fencing
	// and marker recycling. Only writers need batches and participant locks.
	// Both callers supply dirty tables in name order. The reserved member
	// sorts first, and ApplyTableWrites finishes each member in input order.
	var local [8]durable.NamedTable
	n := len(dirty)
	if t.distributedTarget != nil {
		n++
	}
	members := slices.Grow(local[:0], n)
	if t.distributedTarget != nil {
		if t.conn.db.distributedTxnTable == nil {
			return errors.New("vibedb: distributed transaction state table is not open")
		}
		members = append(members, durable.NamedTable{Name: distributedTransactionMember, Table: t.conn.db.distributedTxnTable, BatchDocumentsHint: 1})
	}
	for i := range dirty {
		d := &dirty[i]
		c := d.table.collection
		d.before = c.Generation()
		members = append(members, durable.NamedTable{Name: d.name, Table: c, BatchDocumentsHint: min(d.state.writes.count(), c.MaxBatchDocuments())})
	}
	var di, wi int
	err := durable.ApplyTableWrites(
		t.conn.db.txnLog, members, t.conn.db.txnLimits,
		func(name string) ([]byte, []byte, bool, bool) {
			if target := t.distributedTarget; target != nil && name == distributedTransactionMember {
				if wi == 0 {
					wi++
					return target.id[:], target.document, false, true
				}
			} else {
				if key, value, remove, ok := dirty[di].state.writes.nextWrite(&wi); ok {
					return key, value, remove, true
				}
				di++
			}
			wi = 0
			return nil, nil, false, false
		},
	)
	for i := range dirty {
		name := dirty[i].name
		collection := dirty[i].table.collection
		if collectionMutationPublished(collection, dirty[i].before, err) {
			dirty[i].table.conflicts.recordTransaction(dirty[i].state)
			t.conn.db.hnswOnTxTableCommitLocked(name, dirty[i].table, dirty[i].state)
			t.conn.db.sidecarsOnTxTableCommitLocked(name, dirty[i].table, dirty[i].state)
		}
	}
	return transactionBatchError(err)
}

func (state *txTable) applyWrites(table *durable.Table) error {
	var pos int
	return table.ApplyWrites(func() ([]byte, []byte, bool, bool) {
		return state.writes.nextWrite(&pos)
	})
}

// An insert followed by a delete of a previously absent key has no
// published effect. Skip it consistently for single and multi-table commits.
func (w *txWriteSet) nextWrite(pos *int) (key, value []byte, remove, ok bool) {
	for *pos < w.count() {
		k, entry := w.at(*pos)
		*pos++
		if entry.remove {
			if !entry.existed {
				continue
			}
			return byteview.Bytes(k), nil, true, true
		}
		return byteview.Bytes(k), entry.document(), false, true
	}
	return nil, nil, false, false
}

// validateWriteSet enforces optimistic concurrency: every key the transaction
// touched must still have the existence it had at its first statement
// observation, otherwise a concurrent commit changed it and this transaction
// must abort. It reads a fresh snapshot of the currently committed state; the
// caller runs under db.mu, so that state is stable for the duration of the
// check and the subsequent apply.
func (t *tx) validateWriteSet(
	collection *durable.Table, tableName string, state *txTable,
) error {
	// Commit already closed the statement cut. Rebind the owned shell
	// to the current generation for conflict validation.
	live := state.snapshot
	if live == nil || t.borrowedSnapshots || !t.shellsKept {
		live = new(durable.Snapshot)
	}
	err := collection.SnapshotInto(live)
	if err != nil {
		return err
	}
	defer live.Close()
	scratch := state.existenceScratch[:0]
	defer func() { state.existenceScratch = scratch[:0] }()
	for wi := range state.writes.count() {
		key, entry := state.writes.at(wi)
		var found bool
		if state.incarnation.isColumnar() {
			found, err = hasColumnarKeyInSnapshot(live, byteview.Bytes(key))
		} else {
			var current []byte
			current, found, err = live.AppendRaw(scratch[:0], byteview.Bytes(key))
			scratch = current
		}
		if err != nil {
			return err
		}
		if found != entry.existed {
			return fmt.Errorf(
				"%w: table %q key %q changed after BEGIN",
				ErrTransactionConflict, tableName, key)
		}
	}
	return nil
}

func transactionBatchError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrUniqueIndexViolation) {
		return mapDurableUniqueConstraintError(err)
	}
	if errors.Is(err, durable.ErrBatchTooLarge) ||
		errors.Is(err, durable.ErrTxnTooLarge) ||
		errors.Is(err, durable.ErrTxnLimitsRequired) {
		return fmt.Errorf("%w: %w", ErrTransactionTooLarge, err)
	}
	if errors.Is(err, durable.ErrPrimaryBatchUnsupportedLane) ||
		errors.Is(err, durable.ErrDatabaseTransactionUnsupportedLane) {
		return fmt.Errorf("%w: %w", ErrTransactionUnsupportedLane, err)
	}
	return err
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
	t.releaseSnapshots()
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
			connection.db.mu.Lock()
			for _, state := range t.tables {
				if state.conflicts != nil {
					state.conflicts.finish(state.conflictRevision)
				}
			}
			connection.db.mu.Unlock()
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
				clear(spare.tables)
				clear(spare.marks[:])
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
	if spare.highWaterBytes > 64<<10 || spare.highWaterKeys > maxReusableMutations || cap(spare.keyChunk) > 64<<10 || cap(spare.existenceScratch) > 64<<10 || cap(spare.validationTape) > 4096 {
		return
	}
	c.tableSpare = append(c.tableSpare, spare)
}

func (t *tx) releaseSnapshots() {
	if t.shellsKept {
		return
	}
	t.shellsKept = true
	closedSnaps := make(map[*durable.Snapshot]struct{}, len(t.tables))
	for _, table := range t.tables {
		// Leases are closed but their objects stay attached to the shell:
		// the next transaction rebinds them with SnapshotInto. Shells from
		// borrowed-snapshot or DDL transactions are dropped instead.
		if table.snapshot != nil && !t.borrowedSnapshots {
			if _, done := closedSnaps[table.snapshot]; !done {
				closedSnaps[table.snapshot] = struct{}{}
				_ = table.snapshot.Close()
			}
		}
		if table.refreshSnapshot != nil {
			if _, done := closedSnaps[table.refreshSnapshot]; !done {
				closedSnaps[table.refreshSnapshot] = struct{}{}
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
			if _, done := closedSnaps[snap]; !done {
				closedSnaps[snap] = struct{}{}
				_ = snap.Close()
			}
		}
		t.ddl.retainedSnapshots = nil
	}
	clear(t.refreshStates)
	t.refreshStates = t.refreshStates[:0]
	clear(t.refreshStaged)
}

// Keep implements visibility filtering for the RF3 read cut. Ordinary local
// transactions have no cut and preserve their existing source fast paths.
func (s *txTable) Keep(key []byte) bool {
	return s.readCut == nil || s.readCut.OwnsKey(s.readRelation, key)
}

func materializeFilteredOverlayInto(seg *store.Segment, state *txTable) error {
	seg.Reset()
	if state.snapshot != nil && state.snapshot.Len() > 0 {
		err := state.snapshot.RangeRaw(func(key, doc []byte) error {
			if !state.Keep(key) {
				return nil
			}
			val, present, shadowed := state.Lookup(key)
			if shadowed {
				if !present {
					return nil
				}
				_, err := seg.Append(val)
				return err
			}
			_, err := seg.Append(doc)
			return err
		})
		if err != nil {
			return err
		}
	}
	return state.RangeInserts(func(doc []byte) error {
		_, err := seg.Append(doc)
		return err
	})
}

// triggerOld resolves the transaction's current row, including earlier
// uncommitted statements. The caller must consume it before reusing pointRaw.
func (c *conn) triggerOld(state *txTable, key string) ([]byte, error) {
	raw, ok, err := state.appendRaw(c.pointRaw[:0], key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrTransactionConflict
	}
	c.pointRaw = raw
	return raw, nil
}
