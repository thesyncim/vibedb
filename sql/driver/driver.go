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
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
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
	pending map[*database]struct{}
	running bool
}

func retainTerminalDatabase(d *database) {
	if d == nil || d.closeCompleted() {
		return
	}
	terminalRetirements.Lock()
	if terminalRetirements.pending == nil {
		terminalRetirements.pending = make(map[*database]struct{})
	}
	terminalRetirements.pending[d] = struct{}{}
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
		databases = databases[:0]
		for d := range terminalRetirements.pending {
			databases = append(databases, d)
		}
		terminalRetirements.Unlock()

		completedAny := false
		for _, d := range databases {
			_ = d.closeTerminal()
			if !d.closeCompleted() {
				continue
			}
			terminalRetirements.Lock()
			delete(terminalRetirements.pending, d)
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
	if c.exclusive || c.db.replicatedSeedPending {
		return nil, ErrReplicatedChildStageBusy
	}
	c.refs++
	cn := &conn{
		db: c.db, owner: c,
		directWritesFenced: c.db.catalog.ReplicatedShardStore != nil,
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
	err := c.db.closeTerminal()
	if c.db.closeCompleted() {
		c.db = nil
	} else {
		retainTerminalDatabase(c.db)
	}
	return err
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
	err := c.db.closeTerminal()
	if c.db.closeCompleted() {
		c.db = nil
	} else {
		retainTerminalDatabase(c.db)
	}
	return err
}

type conn struct {
	constantFunction func(name string) bool // made once, see bindComputedOperands
	clock            statementClock
	portals          PortalRegistry
	triggerScratch   []byte
	triggerFrame     *triggerVMFrame
	triggerDepth     int
	requestCancel    contextCancelScope
	memory           *memoryConnector
	turn             writeTurn
	warmKey          []byte
	db               *database
	exec             query.Exec
	args             []any
	runtimeArgs      []any
	pointDocs        store.Segment
	pointSource      query.ValidatedRawSource
	pointRead        *replicatedPointExecution
	pointRaw         []byte
	pointKeyRaw      []byte
	pointKeyEnds     []int
	pointKeys        []string
	fileRange        query.FileRangeSource
	// columns, set for one execution, takes the rows of a plain projection of
	// stored rows as columns instead of result cells; streamed reports it did.
	columns      query.ColumnSink
	streamed     bool
	matchKeys    []string
	insertSeeds  []seedDocument
	fileUpsert   *fileUpsert
	fileInsert   *fileInsert
	fileChange   *fileChange
	memoryInsert *memoryInsert
	memoryChange *memoryChange
	insertKeyRaw []byte
	insertSeen   map[string]struct{}
	insertStream insertSelectStream
	ingestSort   ingestSorter
	// returningStream is a streamed statement's RETURNING remainder, handed
	// to the rows that the statement's caller builds next.
	returningStream  *insertReturning
	insertPages      *localCursorPages
	implicitTx       *tx
	insertTape       []vibejson.IndexEntry
	flatInsertBuf    []byte
	simpleInserts    simpleInsertCache
	argsRawValidated bool
	joinCatalog      []durable.NamedTable
	joinSnapshot     durable.DatabaseSnapshot
	joinIndexSource  *driverJoinIndexSource
	insertSnapshot   durable.Snapshot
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
	open        bool
	tx          *tx
	closed      bool
	owner       *dbConnector
	// directWritesFenced is immutable for this connection. Bind holds the
	// connector lock and requires refs==0, so Connect either precedes bind and
	// makes it return Busy, or observes the durable replicated binding here.
	directWritesFenced bool
	// retainReadPreparation is enabled only during private cache preparation.
	retainReadPreparation bool
	// routing is the per-connection Router used by the cluster facade's write
	// preflight. It is created on first placed write and stays nil for the
	// default single-store path.
	routing        *distribution.Router
	sequences      sequence.Session
	temps          *tempCatalog
	activeRole     string
	jobOwner       string
	columnarSnap   durable.Snapshot
	querySnap      durable.Snapshot
	querySnapInUse bool
	colKeys        [][]byte
	colDocs        [][]byte
	hnswEfSearch   int
	hnswQueryVec   []float32
	hnswResults    hnswSearchResults
	hnswSnap       durable.Snapshot
	hnswFilter     hnswFilterEval
	hnswFilterFn   func(uint64) bool
	sidecars       *connSidecarState
	// spareParsers retains up to two bounded parsers across sequential
	// statements on this connection (ping-ponging when a protocol layer holds
	// the previous unnamed statement open while preparing its replacement).
	spareParsers [2]connSpareParser
}

type connSpareParser struct {
	parser *sqlast.Parser
	stmt   *stmt
}

// maxConnParserRetainedBytes caps the arena storage a connection retains per
// spare parser so an unusually large query never pins unbounded memory.
const maxConnParserRetainedBytes = 512 << 10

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
		converted, err := sqldriver.DefaultParameterConverter.ConvertValue(value.Value)
		if err != nil {
			return err
		}
		if number, ok := converted.(float64); ok &&
			(math.IsNaN(number) || math.IsInf(number, 0)) {
			return errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		switch convertedVal := converted.(type) {
		case string:
			if err := checkSQLParameterBytes(len(convertedVal)); err != nil {
				return err
			}
		case []byte:
			if err := checkSQLParameterBytes(len(convertedVal)); err != nil {
				return err
			}
		case time.Time:
			converted = formatCanonicalTimestampUTC(convertedVal)
		}
		value.Value = converted
		return nil
	}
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

func addSQLArgumentBytes(total *int, value any) error {
	size := sqlArgumentBytes(value)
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
		if err := addSQLArgumentBytes(&total, value); err != nil {
			return err
		}
	}
	return nil
}

func checkSQLNamedValues(values []sqldriver.NamedValue) error {
	total := 0
	for i := range values {
		if err := addSQLArgumentBytes(&total, values[i].Value); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) Prepare(src string) (sqldriver.Stmt, error) {
	return c.PrepareContext(context.Background(), src)
}

func (c *conn) PrepareContext(ctx context.Context, src string) (sqldriver.Stmt, error) {
	statement, err := c.prepareContext(ctx, src)
	if err != nil {
		return nil, err
	}
	return statement, nil
}

// prepareContext is the parse-once preparation primitive shared by
// database/sql and the typed runtime. The returned statement owns the parsed
// tree and both possible lowerings; adapters must not parse src independently.
func (c *conn) prepareContext(ctx context.Context, src string) (*stmt, error) {
	return c.prepareContextMode(ctx, src, false, nil)
}

func queryParameterTypes(
	parameterTypes []ParamType,
	paramKinds []ParamKind,
) ([]query.ParameterType, error) {
	if len(parameterTypes) == 0 {
		return nil, nil
	}
	if len(parameterTypes) > len(paramKinds) {
		return nil, fmt.Errorf(
			"vibedb: %d parameter type hints exceed %d placeholders",
			len(parameterTypes), len(paramKinds),
		)
	}
	hasType := false
	for index, parameterType := range parameterTypes {
		if parameterType >= ParamTypeInvalid {
			return nil, fmt.Errorf(
				"vibedb: invalid parameter type hint %d", parameterType,
			)
		}
		// A document parameter's declared wire type belongs to the document
		// decoder, not SQL scalar analysis. In particular json/jsonb/bytea are
		// represented as ParamTypeOther; forwarding that marker into a mutation's
		// synthetic filter would make an unrelated document assignment look like
		// a scalar use. Skipping every document occurrence also preserves the
		// established text-declared whole-document path.
		if paramKinds[index] != ParamDocument &&
			parameterType != ParamTypeUnspecified {
			hasType = true
		}
	}
	if !hasType {
		return nil, nil
	}
	resolved := make([]query.ParameterType, len(parameterTypes))
	for index, parameterType := range parameterTypes {
		if paramKinds[index] == ParamDocument {
			continue
		}
		switch parameterType {
		case ParamTypeBool:
			resolved[index] = query.ParameterTypeBool
		case ParamTypeText:
			resolved[index] = query.ParameterTypeText
		case ParamTypeVarchar:
			resolved[index] = query.ParameterTypeVarchar
		case ParamTypeName:
			resolved[index] = query.ParameterTypeName
		case ParamTypeBPChar:
			resolved[index] = query.ParameterTypeBPChar
		case ParamTypeOther:
			resolved[index] = query.ParameterTypeOther
		}
	}
	return resolved, nil
}

func (c *conn) prepareContextMode(
	ctx context.Context,
	origSrc string,
	partialAggregate bool,
	parameterTypes []ParamType,
) (*stmt, error) {
	return c.prepareWithParser(ctx, origSrc, partialAggregate, parameterTypes, nil)
}

func (c *conn) prepareWithParser(ctx context.Context, origSrc string, partialAggregate bool, parameterTypes []ParamType, reusable *readScratch) (retStmt *stmt, retErr error) {
	if err := c.usable(ctx); err != nil {
		return nil, err
	}
	if parsed, ok, err := ParsePortalCommand(origSrc); ok {
		cmd := parsed
		if err != nil {
			return nil, err
		}
		kind := sqlast.KindFetch
		if cmd.IsClose {
			kind = sqlast.KindCloseCursor
		} else if _, err := cmd.Columns(&c.portals); err != nil {
			return nil, err
		}
		return &stmt{conn: c, text: strings.Clone(origSrc), tree: &sqlast.Statement{Kind: kind}, portal: &cmd}, nil
	}
	src, paramOrder, paramInputs, rewriteErr := rewriteDriverNumberedParameters(origSrc)
	if rewriteErr != nil {
		return nil, rewriteErr
	}
	if len(paramOrder) > 0 && len(parameterTypes) > 0 {
		mapped := make([]ParamType, len(paramOrder))
		for i, paramNum := range paramOrder {
			if paramNum >= 1 && paramNum <= len(parameterTypes) {
				mapped[i] = parameterTypes[paramNum-1]
			}
		}
		parameterTypes = mapped
	}
	var tree *sqlast.Statement
	var parser *sqlast.Parser
	var spareParser *sqlast.Parser
	var ownedText string
	var origText string
	if len(paramOrder) > 0 {
		origText = strings.Clone(origSrc)
	}
	var err error
	cancel := c.exec.Options.Cancel
	hasCustomFuncs := c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() > 0
	if reusable != nil {
		parser = reusable.parser
		ownedText = src
		if hook := reusable.hook; hook != nil {
			hook.ctx, hook.flag = ctx, cancel
			parser.SetCancellationCheck(hook.check)
		}
		tree = reusable.tree
		err = parser.ParseStatementWithCatalog(ctx, tree, src, c)
		if hook := reusable.hook; hook != nil {
			parser.SetCancellationCheck(nil)
			hook.ctx, hook.flag = nil, nil
		}
	} else if c.retainReadPreparation {
		// Parser tokens and query metadata borrow src. Own it before parsing.
		src = strings.Clone(src)
		ownedText = src
		parser = new(sqlast.Parser)
		if hasCustomFuncs {
			parser.SetFuncResolver(c.db.wasmFuncs.HasFunc)
		}
		setReadPreparationCancellation(parser, ctx, cancel)
		tree = new(sqlast.Statement)
		err = parser.ParseStatementWithCatalog(ctx, tree, src, c)
		parser.SetCancellationCheck(nil)
	} else if slot := c.takeSpareParser(); slot >= 0 {
		spareParser = c.spareParsers[slot].parser
		c.spareParsers[slot] = connSpareParser{}
		if spareParser == nil {
			spareParser = new(sqlast.Parser)
		}
		if hasCustomFuncs {
			spareParser.SetFuncResolver(c.db.wasmFuncs.HasFunc)
		} else {
			spareParser.SetFuncResolver(nil)
		}
		setReadPreparationCancellation(spareParser, ctx, cancel)
		tree = new(sqlast.Statement)
		err = spareParser.ParseStatementWithCatalog(ctx, tree, src, c)
		spareParser.SetCancellationCheck(nil)
		defer func() {
			if n, ok := spareParser.SessionReadRetainedBytes(); ok && n <= maxConnParserRetainedBytes {
				c.spareParsers[slot].parser = spareParser
				if retErr == nil && retStmt != nil {
					c.spareParsers[slot].stmt = retStmt
				}
			}
		}()
	} else {
		var transient sqlast.Parser
		if hasCustomFuncs {
			transient.SetFuncResolver(c.db.wasmFuncs.HasFunc)
		}
		setReadPreparationCancellation(&transient, ctx, cancel)
		tree = new(sqlast.Statement)
		err = transient.ParseStatementWithCatalog(ctx, tree, src, c)
	}
	if err != nil {
		var parseErr *sqlast.ParseError
		if errors.As(err, &parseErr) &&
			parseErr.Msg == "statement is not valid UTF-8" {
			return nil, errors.New("vibedb: SQL text must be valid UTF-8")
		}
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if tree.Kind == sqlast.KindCreatePropertyGraph {
		if _, err := DescribePropertyGraph(tree.CreatePropertyGraph, src); err != nil {
			return nil, err
		}
	}
	if c.memory != nil {
		if err := prepareMemoryStatement(src, tree); err != nil {
			return nil, err
		}
	}
	if partialAggregate {
		if tree.Kind != sqlast.KindSelect || tree.Select == nil ||
			len(tree.Select.GroupBy) == 0 ||
			tree.Select.Having != nil || len(tree.Select.Windows) != 0 {
			return nil, errors.New("vibedb: partial aggregate fragment requires a grouped SELECT without HAVING or windows")
		}
		// The parser owns this tree and the prepared statement owns the parser's
		// arena. Mutating these final-only fields is therefore isolated to this
		// preparation and preserves placeholder ordinals and source diagnostics.
		tree.Select.OrderBy = nil
		tree.Select.Limit = nil
		tree.Select.Offset = nil
	}
	isMutationCTE := tree.Kind == sqlast.KindSelect && hasMutationCTE(tree.Select)
	totalParams := tree.Params()
	var mutCTESubTrees []*sqlast.Statement
	if isMutationCTE && tree.Select != nil && tree.Select.With != nil {
		mutCTESubTrees = make([]*sqlast.Statement, len(tree.Select.With.CTEs))
		for i := range tree.Select.With.CTEs {
			cte := &tree.Select.With.CTEs[i]
			if cte.MutationSQL == "" {
				continue
			}
			var subParser sqlast.Parser
			if hasCustomFuncs {
				subParser.SetFuncResolver(c.db.wasmFuncs.HasFunc)
			}
			setReadPreparationCancellation(&subParser, ctx, cancel)
			subTree := new(sqlast.Statement)
			if subErr := subParser.ParseStatement(subTree, cte.MutationSQL); subErr != nil {
				return nil, subErr
			}
			mutCTESubTrees[i] = subTree
			totalParams += subTree.Params()
		}
	}
	if len(paramOrder) > 0 && len(paramOrder) != totalParams {
		return nil, fmt.Errorf(
			"vibedb: numbered parameter count %d does not match parsed placeholder count %d",
			len(paramOrder), totalParams,
		)
	}
	var paramKinds []ParamKind
	var paramPositions []int
	if isMutationCTE {
		paramKinds, paramPositions = mutationCTEParamKindsAndPositions(tree, mutCTESubTrees, totalParams)
	} else {
		if reusable != nil {
			paramKinds = reusable.kinds
		}
		paramKinds = statementParamKindsInto(paramKinds, tree)
		paramPositions = statementDocumentParamPositions(tree, paramKinds)
	}
	var s *stmt
	if reusable != nil {
		s = reusable.stmt
	}
	if s == nil {
		s = new(stmt)
	}
	*s = stmt{
		conn:           c,
		text:           ownedText,
		origText:       origText,
		parser:         parser,
		tree:           tree,
		params:         totalParams,
		paramOrder:     paramOrder,
		paramInputs:    paramInputs,
		paramKinds:     paramKinds,
		paramPositions: paramPositions,
	}
	if reusable != nil {
		s.rbacChecks, s.paramColumnTypes = reusable.checks, reusable.types[:0]
	}
	populateStatementRBAC(s, tree)
	queryParameterTypes, err := queryParameterTypes(parameterTypes, s.paramKinds)
	if err != nil {
		return nil, err
	}
	if isRBACStatementKind(tree.Kind) || tree.Kind == sqlast.KindCreatePropertyGraph || tree.Kind == sqlast.KindDropPropertyGraph {
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateView || tree.Kind == sqlast.KindDropView ||
		tree.Kind == sqlast.KindRefreshMaterializedView || tree.Kind == sqlast.KindAnalyze {
		if c.memory != nil {
			s.tempOp = true
			s.views = &preparedViewState{ddl: &preparedViewDDL{create: tree.CreateView, drop: tree.DropView, refresh: tree.RefreshMaterializedView, analyze: tree.AnalyzeStmt}}
			return s, nil
		}
		var ddl *preparedViewDDL
		ddl, err = c.prepareViewDDL(ctx, src, tree)
		if err != nil {
			return nil, err
		}
		s.views = &preparedViewState{ddl: ddl}
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateSequence || tree.Kind == sqlast.KindAlterSequence || tree.Kind == sqlast.KindDropSequence {
		var ddl *preparedSequenceDDL
		ddl, err = prepareSequenceDDL(tree)
		if err != nil {
			return nil, err
		}
		s.tempOp = c.memory != nil
		s.seqDDL = ddl
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateExtension || tree.Kind == sqlast.KindDropExtension {
		var ddl *preparedExtensionDDL
		ddl, err = c.prepareExtensionDDL(src, tree)
		if err != nil {
			return nil, err
		}
		s.tempOp = c.memory != nil
		s.extDDL = ddl
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateTrigger || tree.Kind == sqlast.KindDropTrigger {
		s.funcDDL = &preparedWASMFuncDDL{}
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return s, nil
	}
	if tree.Kind == sqlast.KindDo {
		block, err := c.prepareDo(src, tree.Do)
		if err != nil {
			return nil, err
		}
		s.funcDDL = &preparedWASMFuncDDL{doBlock: block}
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateProcedure || tree.Kind == sqlast.KindDropProcedure || tree.Kind == sqlast.KindCall {
		s.funcDDL = &preparedWASMFuncDDL{}
		if tree.Kind == sqlast.KindCall {
			if err := s.prepareCall(ctx); err != nil {
				_ = s.Close()
				return nil, err
			}
		} else {
			s.rbacSuperuser = true
			s.rbacAction = tree.Kind.String()
		}
		return s, nil
	}
	if tree.Kind == sqlast.KindCreateFunction || tree.Kind == sqlast.KindDropFunction {
		var ddl *preparedWASMFuncDDL
		ddl, err = c.prepareWASMFuncDDL(src, tree)
		if err != nil {
			return nil, err
		}
		s.funcDDL = ddl
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return s, nil
	}
	if tree.Kind == sqlast.KindSetConfig || tree.Kind == sqlast.KindComment || tree.Kind == sqlast.KindAlterOwner {
		return s, nil
	}
	if c.memory == nil && tree.Kind == sqlast.KindCreateIndex && tree.CreateIndex != nil {
		if scKind, isSidecar := c.classifySidecarCreateIndex(ctx, tree.CreateIndex); isSidecar {
			var ddl *preparedSidecarIndexDDL
			ddl, err = c.prepareSidecarIndexDDL(scKind, tree)
			if err != nil {
				return nil, err
			}
			s.sidecar = &stmtSidecarState{ddl: ddl}
			return s, nil
		}
		if tree.CreateIndex.Method == "hnsw" {
			var ddl *preparedHNSWIndexDDL
			ddl, err = c.prepareHNSWIndexDDL(tree)
			if err != nil {
				return nil, err
			}
			s.hnswDDL = ddl
			return s, nil
		}
	}
	if isSavepointKind(tree.Kind) {
		return s, nil
	}
	if tree.Kind == sqlast.KindSelect && hasMutationCTE(tree.Select) {
		if err := s.buildInputParamMetadata(); err != nil {
			_ = s.Close()
			return nil, err
		}
		s.text = strings.Clone(src)
		s.mutationCTE = true
		if err := c.populateMutationCTEPreparedSchema(ctx, s); err != nil {
			_ = s.Close()
			return nil, err
		}
		return s, nil
	}
	if c.memory != nil {
		s.tempOp = tree.Kind != sqlast.KindSelect
		s.hasTempDep = true
		if len(c.temps.propertyGraphs) != 0 {
			if err := wrongMemoryPropertyGraphTableTarget(tree, c.temps.propertyGraphs); err != nil {
				return nil, err
			}
		}
		if len(c.temps.views) != 0 {
			if err := s.expandMemoryViews(ctx, src); err != nil {
				return nil, err
			}
		}
	} else {
		s.tempOp, s.hasTempDep = c.classifyTempStatement(tree)
	}
	if c.db != nil && !s.tempOp {
		if err := c.validateViewStatementContext(ctx, src, tree); err != nil {
			return nil, err
		}
		viewQuery := tree.Select
		if tree.Kind == sqlast.KindInsert && tree.Insert.Source != nil {
			viewQuery = tree.Insert.Source
		}
		if viewQuery != nil && !s.hasTempDep {
			var dependencies []viewDependency
			dependencies, err = c.expandPreparedViews(ctx, src, viewQuery)
			if err != nil {
				return nil, err
			}
			if len(dependencies) != 0 {
				s.views = &preparedViewState{dependencies: dependencies}
			}
		}
	}
	if err := c.validateSurfaceContext(ctx, src, tree); err != nil {
		return nil, err
	}
	if tree.Kind.IsQuery() {
		if tree.Kind == sqlast.KindSelect && tree.Select != nil {
			if expandedRoles, ok := ExpandVirtualPGRolesStar(src, tree.Select); ok {
				relName := tree.Select.From[0].Name
				isShadowed := false
				if !hasPrefixFoldASCII(relName, "pg_catalog.") {
					if c.db == nil {
						tbl, _, _ := c.temps.lookup(relName)
						isShadowed = tbl != nil
					} else if lockErr := rlockContext(ctx, &c.db.mu); lockErr == nil {
						_, isShadowed = c.db.tables[relName]
						c.db.mu.RUnlock()
					}
				}
				if !isShadowed {
					if roleParsed, parseErr := sqlast.ParseStatement(expandedRoles); parseErr == nil && roleParsed != nil && roleParsed.Kind == sqlast.KindSelect && roleParsed.Select != nil {
						src = expandedRoles
						*tree = *roleParsed
					}
				}
			} else if expandedExt, ok := ExpandVirtualPGExtensionStar(src, tree.Select); ok {
				relName := tree.Select.From[0].Name
				isShadowed := false
				if !hasPrefixFoldASCII(relName, "pg_catalog.") {
					if c.db == nil {
						tbl, _, _ := c.temps.lookup(relName)
						isShadowed = tbl != nil
					} else if lockErr := rlockContext(ctx, &c.db.mu); lockErr == nil {
						_, isShadowed = c.db.tables[relName]
						c.db.mu.RUnlock()
					}
				}
				if !isShadowed {
					if extParsed, parseErr := sqlast.ParseStatement(expandedExt); parseErr == nil && extParsed != nil && extParsed.Kind == sqlast.KindSelect && extParsed.Select != nil {
						src = expandedExt
						*tree = *extParsed
					}
				}
			}
		}
		if err := c.bindStatementColumnTypes(ctx, tree, s, queryParameterTypes); err != nil {
			_ = s.Close()
			return nil, err
		}
		if err := s.bindComputedOperands(src, tree, queryParameterTypes); err != nil {
			_ = s.Close()
			return nil, err
		}
		if reusable != nil && len(queryParameterTypes) == 0 {
			s.query, err = reusable.compiler.Prepare(src, tree.Select)
		} else {
			s.query, err = query.PrepareParsedStatementWithParameterTypes(src, tree.Select, queryParameterTypes)
		}
		if err == nil {
			s.referencesGraph = s.query.ReferencesGraph(anyGraphName)
			err = c.proveSQLPathComparisonDomains(ctx, src, tree.Select, s.query)
		}
		if err == nil && s.query.RequiresCatalog() {
			if c.db != nil && !s.hasTempDep {
				err = c.optimizePreparedJoins(ctx, s.query)
			} else if len(tree.Select.From) > 1 {
				err = s.query.OptimizeJoins(c.tempJoinStats)
			}
		}
		if err == nil {
			s.explain = tree.Explain
			s.analyze = tree.Explain && tree.Analyze
			// Source requirements are properties of the prepared SELECT, not
			// of the wrapper that will consume it. EXPLAIN ANALYZE re-enters the
			// ordinary execution path, so it must retain the same join catalog or
			// primary-point fact as SELECT.
			if s.query.RequiresCatalog() || tree.Select.With != nil || s.hasTempDep {
				if reusable != nil && plainTableRead(tree.Select) {
					ref := tree.Select.From[0]
					s.dependencies = append(reusable.deps, physicalDependency{name: ref.Name, pos: ref.Pos})
				} else {
					s.dependencies = selectExecutablePhysicalDependencies(tree.Select)
				}
				s.catalogJoin = selectContainsJoin(tree.Select)
			}
			// A full-text residual needs the table postings even on a primary-key lookup.
			if c.memory != nil && !s.explain && !strings.Contains(src, "==>") && !s.query.RequiresCatalog() && serializableDirectRelationSelect(tree.Select, s.query.Table()) {
				if tbl, _, _ := c.temps.lookup(s.query.Table()); tbl != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 {
					s.pointPredicate = compilePrimaryPointPredicate(s.query.DrivingPredicate(), tbl.meta.PrimaryKey)
					if s.pointPredicate != nil {
						s.pointPath, s.pointCandidate = tbl.meta.PrimaryKey, true
					}
				}
			}
			// Detect references to virtual pg_catalog introspection tables
			// (qualified pg_catalog.* or unqualified when not shadowed by a user table).
			if c.db != nil {
				if lockErr := rlockContext(ctx, &c.db.mu); lockErr != nil {
					s.query.Release()
					return nil, lockErr
				}
				hasVirtual := false
				checkVirtual := func(name string) bool {
					if c.isTempName(name) {
						return false
					}
					if !isVirtualCatalogTable(name) {
						return false
					}
					if strings.HasPrefix(name, "pg_catalog.") || strings.HasPrefix(name, "information_schema.") {
						return true
					}
					if c.tx != nil && c.tx.ddl != nil {
						_, shadowed := c.tx.shadowTableLocked(name)
						return !shadowed
					}
					_, shadowed := c.db.tables[name]
					return !shadowed
				}
				if checkVirtual(s.query.Table()) {
					hasVirtual = true
				}
				for _, dep := range s.dependencies {
					if checkVirtual(dep.name) {
						hasVirtual = true
						break
					}
				}
				c.db.mu.RUnlock()
				if hasVirtual && !s.hasTempDep {
					s.virtualCatalog = true
					if len(s.dependencies) == 0 {
						s.dependencies = selectExecutablePhysicalDependencies(tree.Select)
					}
				}
				if s.catalogJoin && !s.virtualCatalog && !s.hasTempDep && !s.explain && s.views == nil && len(s.dependencies) == 1 &&
					len(tree.Select.From) == 2 && s.query.Table() == tree.Select.From[0].Name && s.dependencies[0].name == s.query.Table() {
					s.joinScan = compilePrimarySelfScan(src, tree.Select, queryParameterTypes)
				}
				if !s.query.RequiresCatalog() && !s.virtualCatalog && !s.hasTempDep {
					if lockErr := rlockContext(ctx, &c.db.mu); lockErr != nil {
						s.query.Release()
						return nil, lockErr
					}
					var t *table
					if c.tx != nil {
						if c.tx.ddl != nil {
							t, _ = c.tx.shadowTableLocked(s.query.Table())
						} else if layout, exists := c.tx.tableLayoutAtBegin(
							s.query.Table(),
						); exists {
							t = layout.incarnation
						} else {
							t = c.db.tables[s.query.Table()]
						}
					} else {
						t = c.db.tables[s.query.Table()]
					}
					if t != nil {
						drivingPredicate := s.query.DrivingPredicate()
						s.rowQuery = !aggregates(tree.Select) && !s.query.UsesFullText() &&
							serializableDirectRelationSelect(tree.Select, s.query.Table())
						s.indexLookup = s.rowQuery && readsIndexKey(drivingPredicate, t.meta)
						if len(t.primaries) <= 1 {
							s.primaryRange = compilePrimaryRangeProgram(
								drivingPredicate, t.meta.PrimaryKey,
							)
							s.pointPredicate = compilePrimaryPointPredicate(
								drivingPredicate, t.meta.PrimaryKey,
							)
							if s.pointPredicate != nil {
								s.pointPath, s.pointCandidate = t.meta.PrimaryKey, true
							}
							s.serialPointSafe = s.pointCandidate &&
								serializableDirectRelationSelect(
									tree.Select, s.query.Table(),
								)
							s.primaryPoint = s.pointCandidate &&
								s.pointPath == t.meta.PrimaryKey
						} else {
							s.primaryRange = compileCompositePrimaryRangeProgram(
								drivingPredicate, tableMetaPrimaryKeys(t.meta),
							)
						}
					}
					if tree.Kind == sqlast.KindSelect && tree.Select != nil {
						s.hnswPlan = compileHNSWQueryPlan(src, tree.Select)
						s.sidecar = compileSidecarQueryPlans(src, tree.Select)
					}
					c.db.mu.RUnlock()
				}
			}
		}
	} else {
		var domainTree *sqlast.SelectStmt
		switch tree.Kind {
		case sqlast.KindInsert:
			domainTree = tree.Insert.Source
		case sqlast.KindUpdate:
			domainTree = tree.Update.Filter
		case sqlast.KindDelete:
			domainTree = tree.Delete.Filter
		}
		if domainTree != nil {
			err = c.validateSQLPathComparisonDomains(ctx, src, domainTree)
		}
		if err == nil {
			err = c.bindStatementColumnTypes(ctx, tree, s, queryParameterTypes)
		}
		if err == nil {
			err = s.bindComputedOperands(src, tree, queryParameterTypes)
		}
		if err == nil {
			var scratch *query.DMLScratch
			if reusable != nil {
				scratch = reusable.dml
			}
			s.mutation, err = scratch.Prepare(src, tree, queryParameterTypes)
		}
		if err == nil {
			s.dependencies = dmlExecutablePhysicalDependencies(tree)
			err = c.optimizeMutationJoins(ctx, s.mutation)
		}
		if err == nil && tree.Kind == sqlast.KindInsert &&
			tree.Insert.Source != nil {
			s.applyInsertSourceDocumentParams()
		}
		if err == nil && tree.Kind == sqlast.KindInsert &&
			tree.Insert.Source != nil {
			s.insertSource = &insertSelectPlan{
				statement:    s.mutation.InsertSource(),
				tree:         tree.Insert.Source,
				dependencies: selectExecutablePhysicalDependencies(tree.Insert.Source),
				catalogJoin:  selectContainsJoin(tree.Insert.Source),
			}
			if len(tree.Insert.Columns) != 0 {
				err = c.prepareInsertSelectFields(ctx, s.insertSource, tree.Insert.Table, tree.Insert.Columns)
			}
		}
		if err == nil && tree.Kind == sqlast.KindInsert &&
			tree.Insert.Returning != nil {
			s.query, err = query.PrepareParsedStatement(
				src, tree.Insert.Returning,
			)
		} else if err == nil && tree.Kind == sqlast.KindUpdate &&
			tree.Update.Returning != nil {
			s.query, err = query.PrepareParsedStatement(
				src, tree.Update.Returning,
			)
		} else if err == nil && tree.Kind == sqlast.KindDelete &&
			tree.Delete.Returning != nil {
			s.query, err = query.PrepareParsedStatement(
				src, tree.Delete.Returning,
			)
		} else if err == nil && tree.Kind == sqlast.KindMerge && tree.Merge != nil {
			s.explain = tree.Explain
			s.analyze = tree.Explain && tree.Analyze
			if !tree.Explain && tree.Merge.Returning != nil {
				s.query, err = prepareMergeReturningQuery(tree.Merge)
			}
		}
		if err == nil {
			s.serialMutationSafe = serializableDirectMutationShape(tree) &&
				(s.query == nil || !s.query.RequiresCatalog())
			if s.serialMutationSafe {
				var where *sqlast.Expr
				switch tree.Kind {
				case sqlast.KindUpdate:
					where = tree.Update.Filter.Where
				case sqlast.KindDelete:
					where = tree.Delete.Filter.Where
				}
				if where != nil {
					s.pointPath, s.pointCandidate =
						primaryPredicateIdentity(where)
				}
			}
		}
	}
	if err == nil && tree.Kind.IsQuery() {
		err = s.applyPreparedParamTypes(s.query, 0)
	}
	if err == nil && !tree.Kind.IsQuery() {
		err = s.applyPreparedParamTypes(s.mutation, 0)
	}
	if err == nil {
		err = s.buildInputParamMetadata()
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	if err := s.validatePreparedViewDependencies(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	if s.query != nil && !s.explain {
		tsCols, tsErr := c.resolveStatementTimestampCols(ctx, s.query, tree.Select)
		if tsErr != nil {
			_ = s.Close()
			return nil, tsErr
		}
		s.timestampCols = tsCols
	}
	return s, nil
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
		t := d.tables[spec.table]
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
		fields := t.meta.Schema.Fields
		// Map spec column order onto schema field order with zero allocations.
		var fieldToSpec [simpleInsertMaxCols]int
		for i := range spec.nCols {
			fieldToSpec[i] = -1
		}
		for fi := range fields {
			f := &fields[fi]
			if len(f.Path) < 2 || f.Path[0] != '/' {
				d.mu.RUnlock()
				return nil, false, nil
			}
			colName := f.Path[1:]
			if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
				d.mu.RUnlock()
				return nil, false, nil
			}
			matched := -1
			for si := range spec.nCols {
				if spec.cols[si] == colName {
					matched = si
					break
				}
			}
			if matched < 0 || fieldToSpec[matched] >= 0 {
				d.mu.RUnlock()
				return nil, false, nil
			}
			fieldToSpec[matched] = fi
			lit := &spec.values[matched]
			switch lit.kind {
			case simpleInsertLitInt:
				kind, _ := classifyTypedSQLType(f.SQLType)
				if f.SQLType != "" && kind != typedFloat8 && !strings.EqualFold(f.SQLType, "int") &&
					!strings.EqualFold(f.SQLType, "integer") &&
					!strings.EqualFold(f.SQLType, "bigint") &&
					!strings.EqualFold(f.SQLType, "smallint") {
					d.mu.RUnlock()
					return nil, false, nil
				}
				if kind == typedFloat8 && !isPlainFloatInt(lit.i64) {
					d.mu.RUnlock()
					return nil, false, nil
				}
			case simpleInsertLitText:
				if f.SQLType != "" && !strings.EqualFold(f.SQLType, "text") &&
					!strings.EqualFold(f.SQLType, "varchar") {
					d.mu.RUnlock()
					return nil, false, nil
				}
				// Bail out if JSON escaping is required or text is invalid UTF-8.
				for k := 0; k < len(lit.text); k++ {
					b := lit.text[k]
					if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
						d.mu.RUnlock()
						return nil, false, nil
					}
				}
			default:
				d.mu.RUnlock()
				return nil, false, nil
			}
		}
		// Encode canonical JSON object directly into reusable connection buffer.
		buf := c.flatInsertBuf[:0]
		buf = append(buf, '{')
		for si := range spec.nCols {
			if si > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			buf = append(buf, spec.cols[si]...)
			buf = append(buf, '"', ':')
			lit := &spec.values[si]
			if lit.kind == simpleInsertLitInt {
				buf = strconv.AppendInt(buf, lit.i64, 10)
			} else {
				buf = append(buf, '"')
				buf = append(buf, lit.text...)
				buf = append(buf, '"')
			}
		}
		buf = append(buf, '}')
		c.flatInsertBuf = buf
		limits, err := tableMutationLimits(t)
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
				drainNow = enqueuePendingConflict(d, t, string(key), nil, 0)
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
	t := d.tables[spec.table]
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
	clear(c.spareParsers[:])
	return err
}

// takeSpareParser returns the index of a reusable parser slot (preferring one
// that already owns an allocated parser), or -1 if every slot is pinned by an
// open statement.
func (c *conn) takeSpareParser() int {
	empty := -1
	for i := range c.spareParsers {
		sp := &c.spareParsers[i]
		if sp.stmt != nil && !sp.stmt.closed {
			continue
		}
		if sp.parser != nil {
			return i
		}
		if empty < 0 {
			empty = i
		}
	}
	return empty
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
	if c != nil && c.directWritesFenced {
		return ErrDirectWriteFenced
	}
	return nil
}

func (c *conn) values(args []sqldriver.NamedValue) ([]any, error) {
	if cap(c.args) < len(args) {
		c.args = make([]any, len(args))
	} else if len(c.args) > len(args) {
		clear(c.args[len(args):])
	}
	c.args = c.args[:len(args)]
	clear(c.args)
	for i, arg := range args {
		if arg.Name != "" {
			clear(c.args)
			return nil, errors.New("vibedb: named parameters are not supported; use '?'")
		}
		if arg.Ordinal != i+1 {
			clear(c.args)
			return nil, errors.New(
				"vibedb: argument ordinals must be contiguous and ordered from one")
		}
		c.args[arg.Ordinal-1] = normalizeDriverParamValue(arg.Value)
	}
	return c.args, nil
}

func (c *conn) positionalValues(args []sqldriver.Value) []any {
	if cap(c.args) < len(args) {
		c.args = make([]any, len(args))
	} else if len(c.args) > len(args) {
		clear(c.args[len(args):])
	}
	c.args = c.args[:len(args)]
	for i := range args {
		c.args[i] = normalizeDriverParamValue(args[i])
	}
	return c.args
}
