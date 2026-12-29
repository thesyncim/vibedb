package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/cores"
)

func init() {
	stdsql.Register("vibedb", Driver{})
}

// Driver is the database/sql driver registered as "vibedb".
type Driver struct{}

// SQL tables currently freeze the durable default as their maximum document
// size. No string-shaped scalar larger than one document can match a row or be
// stored in one, so reject it before the query compiler interns a copy.
const maxSQLParameterBytes = 4 << 20

// maxSQLArgumentsBytes bounds one execution's aggregate borrowed payload.
// Parameter count bounds cap interface/header storage, while this prevents a
// legal wide VALUES or IN list from retaining thousands of individually legal
// multi-megabyte values on an otherwise idle pooled connection.
const maxSQLArgumentsBytes = 16 << 20

// driverQueryWorkers keeps one database/sql connection to one executor worker
// by default for small/point queries and idle pooled connections. Large
// non-point scans, aggregations, and joins scale dynamically via
// driverDynamicWorkers up to min(GOMAXPROCS, driverMaxAutoWorkers).
const driverQueryWorkers = 1

const (
	driverParallelMinRows     = 4096
	driverParallelFullMinRows = 16384
	driverMaxAutoWorkers      = 8
)

// driverDynamicWorkers selects a bounded worker count for one query execution.
// Small and point queries stay at baseWorkers (1) to avoid goroutine/channel
// scheduling overhead; large non-point scans/aggregations/joins scale up to
// min(runtime.GOMAXPROCS(0), driverMaxAutoWorkers). Any explicit non-default
// worker configuration is honored unchanged.
func driverDynamicWorkers(baseWorkers int, estimatedRows uint64, pointRead bool) int {
	if baseWorkers != driverQueryWorkers || pointRead || estimatedRows < driverParallelMinRows {
		return baseWorkers
	}
	w := cores.Count()
	if w > driverMaxAutoWorkers {
		w = driverMaxAutoWorkers
	}
	if estimatedRows < driverParallelFullMinRows && w > 4 {
		w = 4
	}
	if w < 1 {
		return 1
	}
	return w
}

var (
	_ sqldriver.Driver        = Driver{}
	_ sqldriver.DriverContext = Driver{}
)

// Open opens one connection. database/sql normally uses OpenConnector so all
// pooled connections share the one writer-locked durable handle.
func (d Driver) Open(dsn string) (sqldriver.Conn, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	c, err := connector.Connect(context.Background())
	if err != nil {
		_ = connector.(io.Closer).Close()
		return nil, err
	}
	// Driver.Open hands out exactly one connection. Retire its private
	// connector now; the connector's live-connection reference keeps the
	// database open until that connection closes.
	if err := connector.(io.Closer).Close(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// OpenConnector opens the catalog once and returns a connector that shares it
// across database/sql's connection pool.
func (Driver) OpenConnector(dsn string) (sqldriver.Connector, error) {
	if dsn == ":memory:" {
		return &memoryConnector{catalog: newTempCatalog()}, nil
	}
	return openConnector(dsn)
}

// openConnector is the one catalog-ownership constructor shared by
// database/sql and the typed runtime. Keeping the writer lease behind one
// reference-counted owner means neither adapter can accidentally invent a
// second close policy.
func openConnector(dsn string) (*dbConnector, error) {
	return openConnectorContext(context.Background(), dsn)
}

func openConnectorContext(ctx context.Context, dsn string) (*dbConnector, error) {
	if dsn == ":memory:" {
		return nil, errors.New("vibedb: use NewMemorySession for in-memory sessions")
	}
	db, err := openDatabaseWithShardStorePolicy(dsn, nil, shardStoreOpenPolicy{mode: shardStoreOpenGeneric, localOpenContext: ctx})
	if err != nil {
		return nil, err
	}
	return &dbConnector{db: db}, nil
}

type dbConnector struct {
	mu     sync.Mutex
	db     *database
	closed bool
	refs   int
	// exclusive is held only by a non-serving replicated child stage and the
	// apply claim produced directly from it. It prevents SQL readers from racing
	// in-place image construction or the immediate Raft ownership handoff.
	exclusive bool
}

const (
	terminalRetirementInitialBackoff = 10 * time.Millisecond
	terminalRetirementMaximumBackoff = time.Second
)

// terminalRetirements is the process ownership boundary for a database whose
// final Table.Close stopped at a retryable phase. database/sql does not
// promise another Connector.Close call, and a failed open has no caller at all;
// keeping only the connector or stack frame would therefore strand writer
// locks when that object becomes unreachable. One bounded worker owns every
// such database and retries their monotonic close state machines with backoff.
// It exits when the registry empties, so the ordinary successful-close path
// retains no goroutine or timer.
var terminalRetirements struct {
	sync.Mutex
	pending []*database
	running bool
}

func (d *database) retainTerminal() {
	if d == nil || d.closeCompleted() {
		return
	}
	terminalRetirements.Lock()
	found := false
	for _, existing := range terminalRetirements.pending {
		if existing == d {
			found = true
			break
		}
	}
	if !found {
		terminalRetirements.pending = append(terminalRetirements.pending, d)
	}
	if !terminalRetirements.running {
		terminalRetirements.running = true
		go drainTerminalDatabases()
	}
	terminalRetirements.Unlock()
}

func drainTerminalDatabases() {
	backoff := terminalRetirementInitialBackoff
	var databases []*database
	for {
		terminalRetirements.Lock()
		if len(terminalRetirements.pending) == 0 {
			terminalRetirements.running = false
			terminalRetirements.Unlock()
			return
		}
		clear(databases)
		databases = append(databases[:0], terminalRetirements.pending...)
		terminalRetirements.Unlock()

		completedAny := false
		for _, d := range databases {
			_ = d.closeTerminal()
			if !d.closeCompleted() {
				continue
			}
			terminalRetirements.Lock()
			for i, existing := range terminalRetirements.pending {
				if existing == d {
					last := len(terminalRetirements.pending) - 1
					terminalRetirements.pending[i] = terminalRetirements.pending[last]
					terminalRetirements.pending[last] = nil
					terminalRetirements.pending = terminalRetirements.pending[:last]
					break
				}
			}
			terminalRetirements.Unlock()
			completedAny = true
		}
		if completedAny {
			backoff = terminalRetirementInitialBackoff
		} else if backoff < terminalRetirementMaximumBackoff {
			backoff *= 2
			if backoff > terminalRetirementMaximumBackoff {
				backoff = terminalRetirementMaximumBackoff
			}
		}
		time.Sleep(backoff)
	}
}

var (
	_ sqldriver.Connector = (*dbConnector)(nil)
	_ io.Closer           = (*dbConnector)(nil)
)

func (c *dbConnector) Connect(ctx context.Context) (sqldriver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := mutexLockContext(ctx, &c.mu); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if c.closed || c.db == nil {
		return nil, sqldriver.ErrBadConn
	}
	if c.isExclusive() || c.db.isReplicatedSeedPending() {
		return nil, ErrReplicatedChildStageBusy
	}
	c.refs++
	cn := &conn{
		db: c.db, owner: c,
		directWritesFenced: c.db.catalog.getReplicatedShardStore() != nil,
		exec: query.Exec{Options: query.ExecOptions{
			Workers: driverQueryWorkers,
		}},
	}
	cn.sequences.Source = connSequences{cn}
	cn.exec.Options.Sequences = &cn.sequences
	cn.exec.Options.Extensions = c.db.extensions
	cn.exec.Options.CustomFuncs = c.db.wasmFuncs
	cn.applySettingDefaults()
	return cn, nil
}

func (c *dbConnector) Driver() sqldriver.Driver { return Driver{} }

func (c *dbConnector) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.refs != 0 || c.db == nil {
		return nil
	}
	// database/sql does not retry Connector.Close. Once there are no live
	// connections, this connector is the database's sole owner. Completed
	// teardown is detached even when it carries a terminal persistence error;
	// retryable engine teardown remains owned here rather than invalidating its
	// descriptors or writer locks.
	return c.closeDatabaseLocked()
}

func (c *dbConnector) release() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.releaseLocked()
}

// releaseLocked drops one lifetime reference while c.mu is held. Keeping the
// terminal transition in one helper lets owners that must atomically retire a
// connector before releasing their reference preserve the connector ->
// database lock order used by Connect and OpenReplicatedApply.
func (c *dbConnector) releaseLocked() error {
	if c.refs == 0 {
		return errors.New("vibedb: connector connection reference underflow")
	}
	c.refs--
	if c.refs != 0 || !c.closed || c.db == nil {
		return nil
	}
	// A connector can be retired while database/sql is still draining its last
	// connection. release is then its terminal-close attempt; incomplete engine
	// teardown remains owned by the retired connector.
	return c.closeDatabaseLocked()
}

func (c *dbConnector) closeDatabaseLocked() error {
	err := c.db.closeTerminal()
	if c.db.closeCompleted() {
		c.db = nil
	} else {
		c.db.retainTerminal()
	}
	return err
}

type conn struct {
	constantFunction      func(name string) bool // made once, see bindComputedOperands
	clock                 statementClock
	portals               PortalRegistry
	triggerScratch        []byte
	triggerFrame          *triggerVMFrame
	triggerDepth          int
	hasTrackedTriggerRefs bool
	requestCancel         contextCancelScope
	memory                *memoryConnector
	turn                  writeTurn
	warmKey               []byte
	db                    *database
	exec                  query.Exec
	args                  []any
	runtimeArgs           []any
	pointDocs             store.Segment
	pointSource           query.ValidatedRawSource
	pointRead             *replicatedPointExecution
	pointRaw              []byte
	pointKeyRaw           []byte
	pointKeyEnds          []int
	pointKeys             []string
	fileRange             query.FileRangeSource
	// columns, set for one execution, takes the rows of a plain projection of
	// stored rows as columns instead of result cells; streamed reports it did.
	columns      query.ColumnSink
	matchKeys    []string
	insertSeeds  []seedDocument
	fileUpsert   *fileUpsert
	fileInsert   *fileInsert
	fileChange   *fileChange
	memoryInsert *memoryInsert
	memoryChange *memoryChange
	insertKeyRaw []byte
	insertSeen   *bytemap.Table[struct{}]
	insertStream insertSelectStream
	ingestSort   ingestSorter
	// returningStream is a streamed statement's RETURNING remainder, handed
	// to the rows that the statement's caller builds next.
	returningStream *insertReturning
	insertPages     *localCursorPages
	implicitTx      *tx
	insertTape      []vibejson.IndexEntry
	flatInsertBuf   []byte
	simpleInserts   simpleInsertCache
	joinCatalog     []durable.NamedTable
	joinSnapshot    durable.DatabaseSnapshot
	joinIndexSource *driverJoinIndexSource
	insertSnapshot  durable.Snapshot
	// tableSpare retains transaction table shells across transactions on
	// this connection, each carrying its closed snapshot objects. Each
	// begin resets and rebinds them instead of allocating; the list is
	// bounded so one wide transaction cannot pin unbounded
	// per-connection memory. Use is strictly sequential: a connection
	// holds one open transaction at a time.
	tableSpare []*txTable
	// pinnedNames is scratch space for one statement's executable closure
	// during a scoped begin. It is consumed synchronously before the next
	// begin and never retained, so scope resolution allocates nothing.
	pinnedNames []string
	rowset      rows
	tx          *tx
	owner       *dbConnector
	// routing is the per-connection Router used by the cluster facade's write
	// preflight. It is created on first placed write and stays nil for the
	// default single-store path.
	routing          *distribution.Router
	sequences        sequence.Session
	temps            *tempCatalog
	activeRole       string
	jobOwner         string
	columnarSnap     durable.Snapshot
	querySnap        durable.Snapshot
	colKeys          [][]byte
	colDocs          [][]byte
	hnswEfSearch     int
	hnswQueryVec     []float32
	hnswResults      hnswSearchResults
	hnswSnap         durable.Snapshot
	hnswFilter       *hnswFilterEval
	sidecars         *connSidecarState
	virtualStats     func(canonical string, col *store.Table) error
	virtualStatsMode bool

	streamed         bool
	argsRawValidated bool
	open             bool
	closed           bool
	// directWritesFenced is immutable for this connection. Bind holds the
	// connector lock and requires refs==0, so Connect either precedes bind and
	// makes it return Busy, or observes the durable replicated binding here.
	directWritesFenced bool
	// retainReadPreparation is enabled only during private cache preparation.
	retainReadPreparation bool
	querySnapInUse        bool
}

var (
	_ sqldriver.Conn               = (*conn)(nil)
	_ sqldriver.ConnPrepareContext = (*conn)(nil)
	_ sqldriver.ConnBeginTx        = (*conn)(nil)
	_ sqldriver.ExecerContext      = (*conn)(nil)
	_ sqldriver.NamedValueChecker  = (*conn)(nil)
	_ sqldriver.Pinger             = (*conn)(nil)
	_ sqldriver.Validator          = (*conn)(nil)
	_ sqldriver.SessionResetter    = (*conn)(nil)
)

// CheckNamedValue preserves exact query.Number decimal parameters. Returning
// the native exact-number type before database/sql's default converter sees it
// keeps it numeric. The remaining ordinary Go numeric/Valuer forms run through
// the standard converter here, avoiding an ErrSkip round trip per parameter.
func (c *conn) CheckNamedValue(value *sqldriver.NamedValue) error {
	if value.Name != "" {
		return errors.New("vibedb: named parameters are not supported; use '?'")
	}
	switch number := value.Value.(type) {
	case query.Number:
		return checkSQLParameterBytes(len(number))
	case vibejson.RawValue:
		raw, ok := flatInsertRawValueBytes(number)
		if !ok {
			return errors.New("vibedb: raw scalar parameters must be JSON numbers, objects, or arrays")
		}
		return checkSQLParameterBytes(len(raw))
	case float64:
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return nil
	case string:
		return checkSQLParameterBytes(len(number))
	case []byte:
		return checkSQLParameterBytes(len(number))
	case time.Time:
		value.Value = formatCanonicalTimestampUTC(number)
		return nil
	case nil, bool, int64:
		return nil
	default:
		return convertAndCheckNamedValue(value)
	}
}

func convertAndCheckNamedValue(value *sqldriver.NamedValue) error {
	converted, err := sqldriver.DefaultParameterConverter.ConvertValue(value.Value)
	if err != nil {
		return err
	}
	switch v := converted.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
	case string:
		if err := checkSQLParameterBytes(len(v)); err != nil {
			return err
		}
	case []byte:
		if err := checkSQLParameterBytes(len(v)); err != nil {
			return err
		}
	case time.Time:
		converted = formatCanonicalTimestampUTC(v)
	}
	value.Value = converted
	return nil
}

func checkSQLParameterBytes(size int) error {
	if size <= maxSQLParameterBytes {
		return nil
	}
	return fmt.Errorf(
		"vibedb: SQL parameter is %d bytes, maximum is %d: %w",
		size, maxSQLParameterBytes, durable.ErrDocumentTooLarge,
	)
}

func sqlArgumentBytes(value any) int {
	switch value := value.(type) {
	case string:
		return len(value)
	case []byte:
		return len(value)
	case query.Number:
		return len(value)
	case time.Time:
		return len(time.RFC3339Nano)
	case vibejson.RawValue:
		return len(value.Bytes())
	case nil:
		return 4
	default:
		return 8
	}
}

func addSQLArgumentBytes(total *int, size int) error {
	if err := checkSQLParameterBytes(size); err != nil {
		return err
	}
	if size > maxSQLArgumentsBytes-*total {
		return fmt.Errorf(
			"%w: payload exceeds %d bytes",
			ErrArgumentsTooLarge, maxSQLArgumentsBytes,
		)
	}
	*total += size
	return nil
}

func checkSQLValues(values []sqldriver.Value) error {
	total := 0
	for _, value := range values {
		if err := addSQLArgumentBytes(&total, sqlArgumentBytes(value)); err != nil {
			return err
		}
	}
	return nil
}

func checkSQLNamedValues(values []sqldriver.NamedValue) error {
	total := 0
	for i := range values {
		if err := addSQLArgumentBytes(&total, sqlArgumentBytes(values[i].Value)); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) ExecContext(ctx context.Context, src string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	if len(args) == 0 && c.tx == nil && c.memory == nil {
		if res, ok, err := c.tryExecSimpleInsertLiteral(ctx, src); ok {
			return res, err
		}
	}
	s, err := c.PrepareContext(ctx, src)
	if err != nil {
		return nil, err
	}
	prepared := s.(*stmt)
	defer prepared.Close()
	return prepared.ExecContext(ctx, args)
}

func (c *conn) tryExecSimpleInsertLiteral(ctx context.Context, src string) (sqldriver.Result, bool, error) {
	var spec simpleInsertSpec
	if !parseSimpleInsertLiteral(src, &spec) {
		return nil, false, nil
	}
	if err := c.usable(ctx); err != nil {
		return nil, true, err
	}
	// A temporary table shadows the permanent table of the same name.
	if c.open || c.isTempName(spec.table) {
		return nil, false, nil
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, false, nil
	}
	d := c.db
	if d == nil {
		return nil, false, nil
	}
	for {
		if err := rlockContext(ctx, &d.mu); err != nil {
			return nil, true, err
		}
		if d.closed {
			d.mu.RUnlock()
			return nil, false, nil
		}
		if d.catalogNeedsSettleLocked() {
			d.mu.RUnlock()
			break
		}
		t := d.tables.get(spec.table)
		if t == nil || t.meta == nil {
			d.mu.RUnlock()
			return nil, false, nil
		}
		if c.activeRole != "" ||
			t.collection == nil ||
			!t.meta.tableCaps().Has(TableCapSimpleInsertEligible) ||
			d.stageHasDerivedIndexesLocked(spec.table) ||
			t.meta.Schema == nil ||
			spec.nCols != len(t.meta.Schema.Fields) {
			if res, handled, retry, derr := c.tryExecSimpleInsertWithGenRLock(ctx, d, t, &spec); retry {
				continue
			} else if handled {
				return res, true, derr
			}
			d.mu.RUnlock()
			break
		}
		if !matchSimpleInsertFields(t.meta.Schema.Fields, &spec) {
			d.mu.RUnlock()
			return nil, false, nil
		}
		// Encode canonical JSON object directly into reusable connection buffer.
		buf := appendSimpleInsertJSON(c.flatInsertBuf[:0], &spec)
		c.flatInsertBuf = buf
		limits, err := t.mutationLimits()
		if err != nil {
			d.mu.RUnlock()
			return nil, true, err
		}
		if len(buf) > limits.MaxDocumentBytes {
			d.mu.RUnlock()
			return nil, true, durable.ErrDocumentTooLarge
		}
		key, _, err := appendDocumentKey(c.insertKeyRaw[:0], buf, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
		if err != nil {
			d.mu.RUnlock()
			return nil, false, nil
		}
		c.insertKeyRaw = key
		d.claimTable(t)
		col := t.collection
		drainNow := false
		found, err := col.LatestContainsKey(key)
		if err == nil && found {
			err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
		}
		if err == nil {
			_, err = col.Put(key, buf)
			if (err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown)) &&
				(len(t.conflicts.clock.Active) != 0 || t.conflicts.driverArmed) {
				drainNow = d.enqueuePendingConflict(t, key, nil, 0)
			}
		}
		ack := t.releaseTable()
		d.mu.RUnlock()
		if drainNow {
			d.mu.Lock()
			d.drainPendingConflictsLocked()
			d.mu.Unlock()
		}
		if ackErr := ack.Wait(); err == nil {
			err = ackErr
		}
		if err != nil {
			return nil, true, mapDurableUniqueConstraintError(err)
		}
		return affectedResult(1), true, nil
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, true, err
	}
	locked := true
	defer func() {
		if locked {
			d.mu.Unlock()
		}
	}()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, false, nil
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, true, err
	}
	t := d.tables.get(spec.table)
	if t == nil || t.meta == nil {
		return nil, false, nil
	}
	if res, handled, derr := c.tryExecSimpleInsertWithGenLocked(ctx, d, t, &spec); handled {
		return res, true, derr
	}
	meta := t.meta
	epoch := d.layoutEpoch.Load()
	locked = false
	d.mu.Unlock()
	return c.execSimpleInsertTemplate(ctx, &spec, meta, epoch)
}

func (c *conn) Begin() (sqldriver.Tx, error) {
	return c.BeginTx(context.Background(), sqldriver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, options sqldriver.TxOptions) (sqldriver.Tx, error) {
	return c.beginDriverTx(ctx, options, nil)
}

func (c *conn) beginDriverTx(ctx context.Context, options sqldriver.TxOptions, spare *tx) (sqldriver.Tx, error) {
	if err := c.usable(ctx); err != nil {
		return nil, err
	}
	if c.tx != nil {
		return nil, errors.New("vibedb: this connection already has an open transaction")
	}
	if !options.ReadOnly {
		if err := c.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
	}
	if c.memory != nil {
		if _, err := runtimeIsolationLevel(options.Isolation); err != nil {
			return nil, err
		}
		if c.temps.inTx {
			return nil, ErrTransactionActive
		}
		c.temps.beginMemoryTx(options.ReadOnly)
		c.beginTransactionClock()
		return &memoryTx{catalog: c.temps}, nil
	}
	transaction, err := c.beginTxInto(ctx, options, nil, spare)
	if err != nil {
		return nil, err
	}
	c.tx = transaction
	c.beginTransactionClock()
	return transaction, nil
}

// beginPinnedReadTx opens the read-only Repeatable Read transaction behind
// Session.BeginPinnedRead: snapshot leases cover only the prepared
// statement's executable closure instead of every table in the database.
func (c *conn) beginPinnedReadTx(ctx context.Context, scope *stmt, reuse *tx) error {
	if err := c.usable(ctx); err != nil {
		return err
	}
	if c.tx != nil {
		return errors.New("vibedb: this connection already has an open transaction")
	}
	transaction, err := c.beginTxInto(ctx, sqldriver.TxOptions{
		ReadOnly: true, Isolation: sqldriver.IsolationLevel(stdsql.LevelRepeatableRead),
	}, scope, reuse)
	if err != nil {
		return err
	}
	c.tx = transaction
	return nil
}

func (c *conn) Close() error {
	if c.closed {
		return nil
	}
	if c.open {
		return errors.New("vibedb: close the current rows before closing the connection")
	}
	c.closed = true
	c.simpleInserts.release()
	if c.tx != nil {
		_ = c.tx.Rollback()
	}
	c.clearTriggerFuncRefs()
	c.releaseSessionGraphs()
	c.exec.Release()
	c.releaseJoinIndexSource()
	snapshotErr := c.joinSnapshot.Close()
	snapshotErr = errors.Join(snapshotErr, c.insertSnapshot.Close(), c.querySnap.Close(), c.columnarSnap.Close())
	owner := c.owner
	err := snapshotErr
	if owner != nil {
		// release may perform the database's terminal close, so it must run
		// while c still holds the ownership graph needed by that operation.
		err = errors.Join(err, owner.release())
	}
	// A closed direct driver.Conn is never reusable. Sever every retained
	// ownership and high-water edge after release so a caller holding the
	// invalid value cannot pin the catalog, tables, point materialization
	// arenas, argument boxes, or rows metadata indefinitely.
	c.db = nil
	c.owner = nil
	c.exec = query.Exec{}
	c.args = nil
	c.runtimeArgs = nil
	c.pointDocs = store.Segment{}
	c.pointRaw = nil
	c.pointKeyRaw = nil
	c.pointKeyEnds = nil
	c.pointKeys = nil
	c.matchKeys = nil
	c.insertSeeds = nil
	c.fileInsert, c.fileChange, c.fileUpsert, c.memoryInsert, c.memoryChange = nil, nil, nil, nil, nil
	c.insertKeyRaw = nil
	c.triggerScratch = nil
	c.insertSeen = nil
	c.insertTape = nil
	c.joinCatalog = nil
	c.joinSnapshot = durable.DatabaseSnapshot{}
	c.insertSnapshot = durable.Snapshot{}
	c.querySnap = durable.Snapshot{}
	c.querySnapInUse = false
	c.columnarSnap = durable.Snapshot{}
	c.colKeys = nil
	c.colDocs = nil
	c.rowset = rows{closed: true}
	c.tx = nil
	if c.memory != nil {
		if c.temps.inTx {
			c.temps.rollbackTx()
		}
		c.memory.release()
		c.memory = nil
	}
	c.portals.release()
	c.temps = nil
	c.routing = nil
	c.activeRole = ""
	return err
}

func (c *conn) Ping(ctx context.Context) error { return c.usable(ctx) }
func (c *conn) IsValid() bool                  { return !c.closed }
func (c *conn) ResetSession(ctx context.Context) error {
	c.releaseSessionGraphs()
	c.exec.Options.Graph = nil
	return c.usable(ctx)
}

func (c *conn) usable(ctx context.Context) error {
	if c.closed {
		return sqldriver.ErrBadConn
	}
	if c.db != nil {
		if err := c.db.stagedFailureError(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *conn) requireDirectWriteAllowed() error {
	if c != nil && c.isDirectWritesFenced() {
		return ErrDirectWriteFenced
	}
	return nil
}

func (c *conn) resetArgs(n int) []any {
	if cap(c.args) < n {
		c.args = make([]any, n)
	} else if len(c.args) > n {
		clear(c.args[n:])
	}
	c.args = c.args[:n]
	return c.args
}

func (c *conn) values(args []sqldriver.NamedValue) ([]any, error) {
	out := c.resetArgs(len(args))
	for i, arg := range args {
		if arg.Name != "" {
			clear(out)
			return nil, errors.New("vibedb: named parameters are not supported; use '?'")
		}
		if arg.Ordinal != i+1 {
			clear(out)
			return nil, errors.New(
				"vibedb: argument ordinals must be contiguous and ordered from one")
		}
		out[arg.Ordinal-1] = normalizeDriverParamValue(arg.Value)
	}
	return out, nil
}

func (c *conn) positionalValues(args []sqldriver.Value) []any {
	out := c.resetArgs(len(args))
	for i := range args {
		out[i] = normalizeDriverParamValue(args[i])
	}
	return out
}

func matchSimpleInsertFields(fields []schemaFieldMeta, spec *simpleInsertSpec) bool {
	var seen [simpleInsertMaxCols]bool
	for fi := range fields {
		f := &fields[fi]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			return false
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return false
		}
		matched := -1
		for si := range spec.nCols {
			if spec.cols[si] == colName {
				matched = si
				break
			}
		}
		if matched < 0 || seen[matched] {
			return false
		}
		seen[matched] = true
		lit := &spec.values[matched]
		switch lit.kind {
		case simpleInsertLitInt:
			kind, _ := classifyTypedSQLType(f.SQLType)
			if f.SQLType != "" && kind != typedFloat8 && !strings.EqualFold(f.SQLType, "int") &&
				!strings.EqualFold(f.SQLType, "integer") &&
				!strings.EqualFold(f.SQLType, "bigint") &&
				!strings.EqualFold(f.SQLType, "smallint") {
				return false
			}
			if kind == typedFloat8 && !isPlainFloatInt(lit.i64) {
				return false
			}
		case simpleInsertLitText:
			if f.SQLType != "" && !strings.EqualFold(f.SQLType, "text") &&
				!strings.EqualFold(f.SQLType, "varchar") {
				return false
			}
			// Bail out if JSON escaping is required or text is invalid UTF-8.
			for k := 0; k < len(lit.text); k++ {
				b := lit.text[k]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

func appendSimpleInsertJSON(dst []byte, spec *simpleInsertSpec) []byte {
	dst = append(dst, '{')
	for si := range spec.nCols {
		if si > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, spec.cols[si]...)
		dst = append(dst, '"', ':')
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			dst = strconv.AppendInt(dst, lit.i64, 10)
		} else {
			dst = append(dst, '"')
			dst = append(dst, lit.text...)
			dst = append(dst, '"')
		}
	}
	return append(dst, '}')
}
