package pgwire

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// directPipelineDepth bounds concurrent in-flight direct writes per
// connection. It matches gatewayruntime's postgresDirectPool lane count so
// this pipeline can never present more concurrent direct writes than the
// backend already provisions capacity for.
const directPipelineDepth = 16

// pendingDirectExec is one deferred single-shard autocommit write: submitted
// without blocking the read loop, and answered in submission order once its
// durable commit resolves.
// pendingDirectKind distinguishes the queue items directPending can hold.
// The three handshake kinds carry no data and are never waited on — they
// exist so a deferred statement's ParseComplete/BindComplete/NoData are
// answered in the same submission-ordered queue as its eventual
// CommandComplete, instead of being written immediately and landing ahead of
// an earlier statement's still-pending result.
type pendingDirectKind uint8

const (
	pendingDirectParseComplete pendingDirectKind = iota
	pendingDirectBindComplete
	pendingDirectNoData
	pendingDirectExecResult
	// pendingDirectReadyForQuery is a Sync's own ReadyForQuery, queued
	// instead of written immediately when finishExtendedBatch finds more
	// already buffered to read — see its comment for why.
	pendingDirectReadyForQuery
)

// directPreparedCacheMaxEntries bounds the per-pooled-session prepared
// statement cache for pipelined async DML writes.
const directPreparedCacheMaxEntries = 32

// directPooledSession pairs one borrowed BackendSession with a small FIFO
// cache of prepared statements validated by BackendStatementParseReuser
// (layoutEpoch). Each pooled session is owned by at most one goroutine at a
// time, so its cache needs no lock.
type directExecWork struct {
	ctx      context.Context
	clock    query.Clock
	timeout  time.Duration
	text     string
	rawSQL   string
	kind     sqlast.Kind
	args     []any
	srv      *Server
	dbName   string
	userName string
}

type directCachedStmt struct {
	key  string
	stmt BackendStatement
}

type directPooledSession struct {
	sess    BackendSession
	cache   bytemap.Table[uint32]
	entries []directCachedStmt

	// Long-lived worker state for pipelined autocommit writes. At most one
	// job is in flight per pooled session at any time (guarded by directPool).
	workCh        chan directExecWork
	doneCh        chan struct{}
	workerDone    chan struct{}
	detachedArgs  []any
	detachedSlots []boundValueSlot
	detachedBuf   []byte
	clockCtx      query.ClockContext
	resKind       sqlast.Kind
	resRows       int64
	resErr        error
}

func (p *directPooledSession) startWorker() {
	if p.workCh != nil {
		return
	}
	p.workCh = make(chan directExecWork, 1)
	p.doneCh = make(chan struct{}, 1)
	p.workerDone = make(chan struct{})
	go p.workerLoop()
}

func (p *directPooledSession) workerLoop() {
	defer close(p.workerDone)
	const maxSerializationRetries = 8
	for job := range p.workCh {
		var execStart time.Time
		if job.srv != nil && job.srv.stmtStats != nil {
			execStart = time.Now()
		}
		p.resKind = 0
		p.resRows = 0
		p.resErr = nil
		var execCtx context.Context = &p.clockCtx
		p.clockCtx.Context, p.clockCtx.Clock = job.ctx, job.clock
		if job.ctx == nil {
			p.clockCtx.Context = context.Background()
		}
		var cancelTimeout context.CancelFunc
		if job.timeout > 0 {
			execCtx, cancelTimeout = context.WithTimeout(execCtx, job.timeout)
		}
		for attempt := 0; ; attempt++ {
			if err := execCtx.Err(); err != nil {
				p.resErr = err
				break
			}
			var (
				prepared BackendStatement
				cached   bool
				prepErr  error
			)
			if attempt == 0 {
				prepared, cached, prepErr = p.getOrPrepare(execCtx, job.text)
			} else {
				p.evict(job.text)
				prepared, prepErr = p.sess.Prepare(execCtx, job.text)
			}
			if prepErr != nil {
				p.resErr = prepErr
				break
			}
			result, execErr := prepared.Exec(execCtx, job.args)
			if execErr == nil {
				if !cached {
					if reuser, ok := prepared.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
						p.store(job.text, prepared)
					} else {
						_ = prepared.Close()
					}
				}
				if job.srv != nil && job.srv.stmtStats != nil {
					job.srv.recordStatementStat(job.dbName, job.userName, job.rawSQL, time.Since(execStart), result.RowsAffected)
				}
				p.resKind = job.kind
				p.resRows = result.RowsAffected
				break
			}
			if cached {
				p.evict(job.text)
			} else {
				_ = prepared.Close()
			}
			if execCtx.Err() != nil {
				p.resErr = execCtx.Err()
				break
			}
			if pg, ok := classifiedProtocolError(asPGErrorIn(execErr, job.text)); ok &&
				pg.code == sqlstateSerializationFailure && attempt < maxSerializationRetries {
				continue
			}
			p.resErr = execErr
			break
		}
		if cancelTimeout != nil {
			cancelTimeout()
		}
		p.doneCh <- struct{}{}
	}
}

func (p *directPooledSession) getOrPrepare(ctx context.Context, text string) (st BackendStatement, cached bool, err error) {
	if idx, ok := p.cache.GetString(text); ok {
		existing := p.entries[idx].stmt
		if reuser, ok := existing.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
			return existing, true, nil
		}
		p.evict(text)
	}
	st, err = p.sess.Prepare(ctx, text)
	if err != nil {
		return nil, false, err
	}
	if reuser, ok := st.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
		p.store(text, st)
		return st, true, nil
	}
	return st, false, nil
}

func (p *directPooledSession) reindexEntriesFrom(start int) {
	for i := start; i < len(p.entries); i++ {
		p.cache.PutString(p.entries[i].key, uint32(i))
	}
}

func (p *directPooledSession) removeEntryAt(idx int) {
	old := p.entries[idx]
	if old.stmt != nil {
		_ = old.stmt.Close()
	}
	p.cache.DeleteString(old.key)
	copy(p.entries[idx:], p.entries[idx+1:])
	p.entries[len(p.entries)-1] = directCachedStmt{}
	p.entries = p.entries[:len(p.entries)-1]
	p.reindexEntriesFrom(idx)
}

func (p *directPooledSession) store(text string, st BackendStatement) {
	if idx, exists := p.cache.GetString(text); exists {
		p.removeEntryAt(int(idx))
	}
	for len(p.entries) >= directPreparedCacheMaxEntries {
		p.removeEntryAt(0)
	}
	p.cache.PutString(text, uint32(len(p.entries)))
	p.entries = append(p.entries, directCachedStmt{key: text, stmt: st})
}

func (p *directPooledSession) evict(text string) {
	if idx, ok := p.cache.GetString(text); ok {
		p.removeEntryAt(int(idx))
	}
}

func (p *directPooledSession) clearCache() {
	if p == nil {
		return
	}
	for i := range p.entries {
		if p.entries[i].stmt != nil {
			_ = p.entries[i].stmt.Close()
		}
	}
	p.cache.Reset()
	clear(p.entries)
	p.entries = p.entries[:0]
}

func (p *directPooledSession) close() error {
	if p == nil {
		return nil
	}
	if p.workCh != nil {
		close(p.workCh)
		<-p.workerDone
		p.workCh = nil
		p.doneCh = nil
		p.workerDone = nil
	}
	p.clearCache()
	_ = p.cache.Close()
	p.entries = nil
	p.detachedArgs = nil
	p.detachedSlots = nil
	p.detachedBuf = nil
	if p.sess != nil {
		return p.sess.Close()
	}
	return nil
}

// pendingDirectExec is one queued, not-yet-written response for a
// direct-pipeline-deferred statement, answered in submission order by
// drainDirectPending.
type pendingDirectExec struct {
	kind pendingDirectKind
	// pooled and text apply only to pendingDirectExecResult.
	pooled *directPooledSession
	text   string
	// conflict metadata prevents out-of-order execution of dependent writes
	// across pooled backend sessions while preserving parallelism for
	// provably disjoint single-key operations.
	conflictTable  string
	conflictKind   sqlast.Kind
	conflictKeyCol string
	conflictKey    directPipelineKey
	conflictHasKey bool
	// txStatus applies only to pendingDirectReadyForQuery.
	txStatus byte
}

const (
	directPipelineKeyKindNone uint8 = iota
	directPipelineKeyKindNull
	directPipelineKeyKindBool
	directPipelineKeyKindInt64
	directPipelineKeyKindUint64
	directPipelineKeyKindFloat64
	directPipelineKeyKindNumber
	directPipelineKeyKindString
	directPipelineKeyKindBytes
)

// directPipelineKey is a comparable, allocation-free key value extracted from
// a pipelined write's literal or bound parameter. Any string/bytes field views
// an owned immutable buffer (lowered SQL for literals, or pooled.detachedBuf
// for in-flight parameterized writes) and never allocates.
type directPipelineKey struct {
	kind uint8
	i64  int64
	u64  uint64
	str  string
}

type directPipelineKeySource uint8

const (
	directPipelineKeyUnknown directPipelineKeySource = iota
	directPipelineKeyParam
	directPipelineKeyLiteral
)

type directPipelineSpec struct {
	table      string
	kind       sqlast.Kind
	keyCol     string
	keySource  directPipelineKeySource
	keyParam   int
	keyLiteral directPipelineKey
}

// A prepared is one prepared statement.
//
// It is a small discriminated union rather than an interface: a shared-runtime
// SQL statement, a fixed protocol result, a session parameter command, or
// transaction control. All variants have explicit ownership in release.
type prepared struct {
	// showTransaction names a SHOW answered at execution: transaction_isolation,
	// transaction_read_only, transaction_deferrable, or a custom placeholder.
	showTransaction string
	name            string
	sql             string
	// lowered is sql after numbered-parameter and schema-qualification
	// rewriting — the exact text this statement's runtime was compiled
	// against. Empty unless kind reached that rewrite (see prepare).
	lowered string
	kind    statementKind
	// pipelineDeferred marks a statement whose Parse/Bind/Describe/Execute
	// responses all go through s.directPending instead of being written
	// immediately (see executeRuntimeExecAsync). It is decided once, from
	// stmt.kind alone, right after Parse succeeds — Bind and Describe cannot
	// change eligibility, only fail it, and a failure drains the queue before
	// reporting the error, so the deferred and immediate paths always answer
	// every message in the order it arrived.
	pipelineDeferred bool
	pipelineSpec     directPipelineSpec
	// retainedBytes is this statement's charge against the session-wide
	// prepared-input bound: its statement name, SQL text, parameter OIDs,
	// PostgreSQL placeholder mappings/roles/types, and conservative retained
	// parser/compiler shape.
	retainedBytes int
	// bindBytes is the largest bound-literal expansion admitted for this
	// statement. The compiler retains high-water arenas between executions, so
	// this charge remains until the statement closes.
	bindBytes int

	// runtime is the shared typed SQL runtime statement for a writable catalog.
	runtime BackendStatement
	// catalogEpoch pins the session's BackendCatalogEpoch (which includes any
	// session-local temporary table generation) at Prepare time so cached
	// preparations never serve stale permanent plans after shadowing DDL.
	catalogEpoch uint64
	// paramKinds consolidates the scalar/document role of every wire parameter,
	// including repeated $n occurrences.
	paramKinds []sqldriver.ParamKind
	// paramTypes consolidates analysis-time SQL input types for wire
	// parameters. It remains nil when every scalar is schemaless.
	paramTypes []sqldriver.ParamType
	// paramTypePositions stores the first authored typed occurrence's byte
	// position plus one for each wire parameter. It remains nil for the
	// schemaless path and is consulted only while reporting Parse errors.
	paramTypePositions []int
	// paramPositions stores the first authored document occurrence's byte
	// position plus one for each wire parameter. It stays nil for scalar-only
	// statements and is converted to PostgreSQL character coordinates only on
	// the bind-error path.
	paramPositions []int
	// fixed is the result of a statement this package answers itself.
	fixed *fixedResult
	// set is the decoded SET or RESET.
	set setCommand
	// copy is the decoded COPY FROM STDIN / TO STDOUT command.
	copy *copyCommand
	// notify is the decoded LISTEN, UNLISTEN, or NOTIFY command.
	notify *notifyCommand
	// pgNotify is the decoded SELECT pg_notify(...) command.
	pgNotify *pgNotifyCommand
	// settingCalls is the decoded set_config / current_setting list.
	settingCalls []settingCall
	// cols is the RowDescription, empty for a statement that returns no rows.
	cols []column
	// tag is the CommandComplete tag for a statement with no row count.
	tag string
	// txMode carries every parsed BEGIN mode.
	txMode transactionMode
	// savepointName is the mark named by SAVEPOINT, RELEASE, or ROLLBACK TO.
	savepointName string
	// deallocateName / deallocateAll capture SQL-level DEALLOCATE targets.
	deallocateName string
	deallocateAll  bool
	// typedResults records the session's vibedb.typed_results setting when
	// cols were constructed so unnamed Parse reuse never serves stale OIDs.
	typedResults bool
	// colParamOIDs holds column-inferred PostgreSQL parameter OIDs for
	// specialized column types (JSONB, JSON, UUID, BYTEA, DATE, TIME,
	// TIMESTAMP, TIMESTAMPTZ, NUMERIC, BOOL).
	colParamOIDs []int32
	// dmlValueParams marks wire parameters used directly as INSERT/UPDATE/ON
	// CONFLICT column values, where JSONB/JSON parameters may carry objects or
	// arrays rather than only scalar JSON values.
	dmlValueParams []bool
	// paramOIDs are the parameter types the client declared in Parse. They
	// disambiguate schemaless values and must be compatible with any type SQL
	// analysis inferred for the same wire parameter.
	paramOIDs []int32
	// paramOrder maps each '?' in the statement the engine compiled to the
	// 1-based numbered parameter it was rewritten from, and is nil when the
	// client wrote '?' directly. wireParams is how many values a Bind must
	// supply, which is the highest number used rather than the number of
	// placeholders: "$1 = a AND $1 = b" has two placeholders and one parameter.
	paramOrder []int
	wireParams int

	// Pre-encoded wire frames built lazily on first Describe/Execute.
	paramDescFrame []byte
	rowDescText    []byte
	rowDescBin     []byte
	rowDescCustom  []byte
	rowDescFormats []int16
	directColOIDs  []int32

	// Per-prepared pg_stat_statements direct entry cache; invalidated
	// whenever stmtStatsRegistry publishes a new table pointer (reset,
	// eviction, or insertion), on reuseUnnamedParse, or on release.
	statTable *stmtStatsTable
	statEntry *stmtStatsEntry
}

func (p *prepared) release() {
	if p.runtime != nil {
		_ = p.runtime.Close()
		p.runtime = nil
	}
	p.paramKinds = nil
	p.paramTypes = nil
	p.paramTypePositions = nil
	p.paramPositions = nil
	p.colParamOIDs = nil
	p.dmlValueParams = nil
	p.paramDescFrame = nil
	p.rowDescText = nil
	p.rowDescBin = nil
	p.rowDescCustom = nil
	p.rowDescFormats = nil
	p.directColOIDs = nil
	p.statTable = nil
	p.statEntry = nil
}

// A portal is one bound, executable instance of a prepared statement.
//
// A suspended portal borrows the session's one executor. The next execution
// invalidates it rather than allocating one executor per portal. Resumption
// after invalidation returns 55000; silently reading overwritten result storage
// is never an option.
type portalState uint8

const (
	portalBound portalState = iota
	portalActiveRuntime
	portalInvalidated
	portalExhausted
)

type portal struct {
	session *session
	name    string
	stmt    *prepared
	// args are the bound parameters, copied out of the Bind message because the
	// message's buffer is reused by the next one.
	args []any
	// wireArgs holds each wire parameter exactly once. args is then a cheap
	// permutation of these values for $n placeholders, including repeated
	// references. Without this intermediate vector a statement containing $1
	// many times copied the same value many times and defeated the message-size
	// bound.
	wireArgs []any
	// valueSlots own pointer-shaped scalar boxes for wireArgs. Returning a
	// string or Number directly as any makes Go allocate an interface payload
	// on every Bind; pointing at a stable slot keeps the hot unnamed-portal path
	// allocation-free while retaining the same typed value.
	valueSlots []boundValueSlot
	// argStore backs the string and []byte arguments for the same reason.
	argStore []byte
	// decodeStore owns decoded JSON string contents. The wire spelling remains
	// in argStore for exact accounting and portal lifetime; escaped JSON strings
	// need a distinct destination because their comparison value is the decoded
	// string, not the quoted wire representation.
	decodeStore []byte
	formats     []int16
	// literalCharges holds one compiler-retention upper bound per wire
	// parameter. Keeping it beside wireArgs means a repeated $1 scans and
	// classifies the value once, then sums a machine word per occurrence.
	literalCharges []int
	// retainedBytes is this portal's conservative charge against the
	// session-wide portal bound.
	retainedBytes int

	// state tracks the portal's explicit execution lifecycle; row is the next
	// row ordinal sent.
	state         portalState
	rowsVerified  bool
	row           int
	execStart     time.Time
	runtime       BackendRows
	discoveryRows *fixedResult
}

// boundValueSlot has one stable address for every scalar representation the
// PostgreSQL decoder can produce. Only one field is live for a given Bind.
// query.Statement accepts the corresponding pointer-shaped literals and copies
// their bytes into its own reusable compiler arena before execution.
type boundValueSlot struct {
	text     string
	number   query.Number
	integer  int64
	floating float64
	boolean  bool
}

func (p *portal) release() {
	p.discoveryRows = nil
	if p.state == portalActiveRuntime {
		_ = p.runtime.Close()
		p.state = portalBound
	}
}

// resetForBind returns an existing portal object to its just-created state
// while preserving the reusable argument buffers. The unnamed portal is
// replaced on nearly every prepared execution; reusing the object as well as
// its buffers is what makes that steady-state path allocation-free.
func (s *session) recyclePortal(p *portal) {
	p.release()
	if s.sparePortal != nil || cap(p.argStore) > 16<<10 || cap(p.decodeStore) > 16<<10 {
		return
	}
	clear(p.args[:cap(p.args)])
	clear(p.wireArgs[:cap(p.wireArgs)])
	clear(p.valueSlots[:cap(p.valueSlots)])
	p.args = p.args[:0]
	p.wireArgs = p.wireArgs[:0]
	p.valueSlots = p.valueSlots[:0]
	p.formats = p.formats[:0]
	p.literalCharges = p.literalCharges[:0]
	p.argStore = p.argStore[:0]
	p.decodeStore = p.decodeStore[:0]
	p.name = ""
	p.stmt = nil
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
	p.runtime = BackendRows{}
	p.discoveryRows = nil
	s.sparePortal = p
}

func (p *portal) resetForBind(name string, stmt *prepared) {
	p.release()
	p.name = name
	p.stmt = stmt
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
}

func (p *portal) operationContext() context.Context {
	if p != nil && p.session != nil {
		return p.session.operationContext()
	}
	return context.Background()
}

// prepare turns statement text into a prepared statement, classifying it first
// so that a refusal carries the right SQLSTATE.
func (s *session) prepare(
	name string,
	text string,
	declaredOIDs []int32,
) (*prepared, error) {
	valid, err := validUTF8Cancelable(text, s.cancelCheck)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	if !valid {
		return nil, newError(sqlstateCharacterNotInRepertoire,
			"SQL text is not valid UTF-8")
	}
	kind, reason, err := classifyCancelable(text, s.cancelCheck)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	p := &prepared{name: name, sql: text, kind: kind}
	switch kind {
	case kindEmpty:
		return p, nil

	case kindCatalogSQL:

	case kindBegin, kindCommit, kindRollback:
		mode, err := parseTransactionCommandCancelable(
			text, kind, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.txMode = mode
		switch kind {
		case kindBegin:
			p.tag = "BEGIN"
		case kindCommit:
			p.tag = "COMMIT"
		case kindRollback:
			p.tag = "ROLLBACK"
		}
		return p, nil

	case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
		name, err := parseSavepointCommandCancelable(
			text, kind, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.savepointName = name
		switch kind {
		case kindSavepoint:
			p.tag = "SAVEPOINT"
		case kindReleaseSavepoint:
			p.tag = "RELEASE"
		case kindRollbackToSavepoint:
			// PostgreSQL reports ROLLBACK for ROLLBACK TO SAVEPOINT.
			p.tag = "ROLLBACK"
		}
		return p, nil

	case kindUnknown:
		if reason != "" {
			return nil, newError(sqlstateSyntaxError, reason)
		}
		return nil, newError(sqlstateSyntaxError,
			"this statement does not begin with a keyword this server recognizes").
			withHint("the SQL surface is SELECT, INSERT, UPDATE, DELETE, CREATE TABLE, " +
				"CREATE INDEX, transactions, savepoints, SET, RESET, SHOW, and DISCARD")

	case kindSet, kindReset:
		var cmd setCommand
		var err error
		if kind == kindSet {
			cmd, err = parseSetCancelable(text, s.cancelCheck)
		} else {
			cmd, err = parseResetCancelable(text, s.cancelCheck)
		}
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if converted, ok, err := transactionParameterSet(cmd); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			cmd = converted
		}
		if !cmd.all && cmd.transaction == nil {
			if _, err := resolveSettable(cmd.name); err != nil {
				return nil, err
			}
		}
		p.set, p.tag = cmd, "SET"
		if kind == kindReset {
			p.tag = "RESET"
		}
		return p, nil

	case kindShow:
		name, err := parseShowCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if setting, err := resolveSetting(name); err == nil && setting.class == settingCustom {
			// A placeholder's value, and whether it exists at all, is read
			// when the statement executes: a SET earlier in the same batch
			// or before Execute may define it.
			p.showTransaction = setting.name
			p.fixed = &fixedResult{cols: textCols(setting.name), tag: "SHOW"}
			p.cols, p.tag = p.fixed.cols, p.fixed.tag
			return p, nil
		}
		fixed, err := s.showResult(name)
		if err != nil {
			return nil, err
		}
		p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
		if isTransactionShowParameter(name) {
			p.showTransaction = asciiLowerIfUpper(name)
		}
		return p, nil

	case kindDiscard:
		if err := parseDiscardCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		}
		p.tag = "DISCARD"
		return p, nil

	case kindDeallocate:
		name, all, err := parseDeallocateCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.deallocateName = name
		p.deallocateAll = all
		if all {
			p.tag = "DEALLOCATE ALL"
		} else {
			p.tag = "DEALLOCATE"
		}
		return p, nil

	case kindCopy:
		cmd, err := parseCopyCommand(text)
		if err != nil {
			return nil, err
		}
		p.copy = cmd
		return p, nil

	case kindListen:
		cmd, err := parseListenCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "LISTEN"
		return p, nil

	case kindUnlisten:
		cmd, err := parseUnlistenCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "UNLISTEN"
		return p, nil

	case kindNotify:
		cmd, err := parseNotifyCancelable(text, s.cancelCheck)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		p.notify = cmd
		p.tag = "NOTIFY"
		return p, nil
	}

	// A SELECT tries pg_notify() and the compatibility shim before the stored-row front end.
	if kind == kindSelect {
		if pgCmd, wireParams, ok, err := parsePGNotifySelectCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			p.kind = kindPGNotify
			p.pgNotify = pgCmd
			p.wireParams = wireParams
			if wireParams > 0 {
				p.paramTypes = make([]sqldriver.ParamType, wireParams)
				for i := range p.paramTypes {
					p.paramTypes[i] = sqldriver.ParamTypeText
				}
			}
			p.cols = []column{{name: pgCmd.alias, typ: typeVoid}}
			p.tag = "SELECT 1"
			return p, nil
		}
		if calls, wireParams, ok, err := parseSettingSelectCancelable(text, s.cancelCheck); err != nil {
			return nil, s.backendError(err, text)
		} else if ok {
			p.kind = kindSettingSelect
			p.settingCalls = calls
			p.wireParams = wireParams
			if wireParams > 0 {
				p.paramTypes = make([]sqldriver.ParamType, wireParams)
				for i := range p.paramTypes {
					p.paramTypes[i] = sqldriver.ParamTypeText
				}
			}
			p.cols = make([]column, len(calls))
			for i, call := range calls {
				p.cols[i] = column{name: call.alias, typ: typeText}
			}
			p.tag = "SELECT 1"
			return p, nil
		}
		shim := shimFunctions{
			session:     s,
			database:    s.database,
			user:        s.user,
			currentUser: s.currentUser,
			pid:         s.pid,
			server:      s.server,
		}
		fixed, ok, err := shim.parseFixedSelectCancelable(
			text, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
		if ok {
			p.fixed, p.cols, p.tag = &fixed, fixed.cols, fixed.tag
			return p, nil
		}
	}
	// Numbered parameters are rewritten to this dialect's '?' before the parser
	// ever sees them; see command.go for why that happens here rather than in
	// the parser. The rewrite preserves byte offsets, so the error reported
	// below still points at the byte the client wrote.
	lowered, order, highest, err := rewriteNumberedParameters(
		text, s.cancelCheck,
	)
	if err != nil {
		return nil, s.backendError(err, text)
	}
	// Resolve the one wire namespace before Prepare: a failed Prepare can
	// poison an embedded transaction and must never be retried in that state.
	if strings.Contains(lowered, ".") {
		publicSQL, changed, lowerErr := lowerPublicRelations(lowered, s.cancelCheck)
		if lowerErr != nil {
			return nil, asPGErrorIn(lowerErr, text)
		}
		if changed {
			lowered = publicSQL
		}
	}
	p.lowered = lowered
	parameterTypes := declaredOccurrenceTypes(declaredOIDs, order)
	var runtime BackendStatement
	if typed, ok := s.sql.(BackendSessionParameterPreparer); ok &&
		len(parameterTypes) != 0 {
		runtime, err = typed.PrepareWithParameterTypes(
			s.operationContext(), lowered, parameterTypes,
		)
	} else {
		runtime, err = s.sql.Prepare(s.operationContext(), lowered)
	}
	if err != nil {
		// The catalog shim engages only here, behind the front end's own
		// refusal: a statement the runtime accepted never reaches it, so
		// the successful path's behavior and allocation profile are
		// untouched, and a refused statement pays one recognition attempt
		// on an already-failed cold path. An unrecognized statement keeps
		// the runtime's original error unchanged. See catalog_shim.go.
		fixed, ok, shimErr := s.catalogShim(text, s.cancelCheck)
		if shimErr != nil {
			return nil, asPGErrorIn(shimErr, text)
		}
		if ok {
			p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
			if fixed.discovery != nil {
				p.wireParams = highest
			}
			return p, nil
		}
		return nil, s.backendError(err, text)
	}
	p.runtime = runtime
	p.paramOrder = order
	p.wireParams = runtime.NumParams()
	if order != nil {
		p.wireParams = highest
	}
	if order != nil && len(order) != runtime.NumParams() {
		p.release()
		return nil, newError(sqlstateInternalError,
			"the numbered-parameter rewrite and the SQL runtime disagree about the placeholder count")
	}
	if p.wireParams > maxParameters {
		p.release()
		return nil, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"a PostgreSQL prepared statement may hold at most %d parameters",
			maxParameters))
	}
	if err := configureRuntimeParams(p); err != nil {
		p.release()
		return nil, err
	}
	if p.wireParams > 0 {
		s.inferColumnParamOIDs(p, lowered)
	}
	p.typedResults = s.typedResults
	if runtime.ReturnsRows() {
		p.cols = columnsFor(nil, runtime.Columns(), runtime.AppendSchema(nil))
		s.enrichResultColumns(p.cols, lowered, s.typedResults)
		p.directColOIDs = make([]int32, len(p.cols))
		for i, col := range p.cols {
			p.directColOIDs[i] = col.typ.oid
		}
	}
	if ep, ok := s.sql.(BackendCatalogEpoch); ok {
		p.catalogEpoch = ep.CatalogEpoch()
	}
	return p, nil
}

func (s *session) catalogEpochCurrent(p *prepared) bool {
	if p == nil || p.catalogEpoch == 0 {
		return true
	}
	ep, ok := s.sql.(BackendCatalogEpoch)
	return !ok || ep.CatalogEpoch() == p.catalogEpoch
}

func configureRuntimeParams(p *prepared) error {
	if p == nil || p.runtime == nil || p.wireParams == 0 {
		return nil
	}
	p.paramKinds = make([]sqldriver.ParamKind, p.wireParams)
	for occurrence := 0; occurrence < p.runtime.NumParams(); occurrence++ {
		wire := occurrence
		if p.paramOrder != nil {
			wire = p.paramOrder[occurrence] - 1
		}
		role := p.runtime.ParamKind(occurrence)
		if wire < 0 || wire >= len(p.paramKinds) ||
			role == sqldriver.ParamInvalid {
			return newError(sqlstateInternalError,
				"the SQL runtime returned invalid parameter metadata")
		}
		if existing := p.paramKinds[wire]; existing != sqldriver.ParamInvalid &&
			existing != role {
			return newError(sqlstateDatatypeMismatch, fmt.Sprintf(
				"parameter $%d is used as both a JSON document and a scalar", wire+1)).
				withHint("use separate parameters for whole-document writes and scalar predicates")
		}
		p.paramKinds[wire] = role
		if role == sqldriver.ParamDocument {
			position := p.runtime.ParamPosition(occurrence)
			if position >= 0 {
				if p.paramPositions == nil {
					p.paramPositions = make([]int, p.wireParams)
				}
				encoded := position + 1
				if p.paramPositions[wire] == 0 ||
					encoded < p.paramPositions[wire] {
					p.paramPositions[wire] = encoded
				}
			}
		}
	}

	// PostgreSQL transforms contextual expressions before it applies the final
	// unknown-target-to-text rule. A numbered parameter may have been rewritten
	// into several runtime occurrences, so preserve that semantic ordering rather
	// than letting authored source order make a target-list default win.
	typer, hasTypes := p.runtime.(BackendStatementParamTyper)
	positioner, hasTypePositions := p.runtime.(BackendStatementParamTypePositioner)
	defaulter, hasTargetDefaults := p.runtime.(BackendStatementParamTypeTargetDefaulter)
	if hasTypes {
		passes := 1
		if hasTargetDefaults {
			passes = 2
		}
		for pass := 0; pass < passes; pass++ {
			wantTargetDefault := pass == 1
			for occurrence := 0; occurrence < p.runtime.NumParams(); occurrence++ {
				if hasTargetDefaults &&
					defaulter.ParamTypeTargetDefault(occurrence) != wantTargetDefault {
					continue
				}
				wire := occurrence
				if p.paramOrder != nil {
					wire = p.paramOrder[occurrence] - 1
				}
				if err := configureRuntimeParamType(
					p, typer, positioner, hasTypePositions, occurrence, wire,
				); err != nil {
					return err
				}
			}
		}
	}
	for i := range p.paramKinds {
		if p.paramKinds[i] == sqldriver.ParamInvalid {
			// Numbered placeholders may leave gaps (for example, a statement
			// using only $2). PostgreSQL still requires Bind to send $1, but its
			// unused bytes need no document-specific decoding.
			p.paramKinds[i] = sqldriver.ParamScalar
		}
	}
	return nil
}

func configureRuntimeParamType(
	p *prepared,
	typer BackendStatementParamTyper,
	positioner BackendStatementParamTypePositioner,
	hasTypePositions bool,
	occurrence int,
	wire int,
) error {
	inferred := typer.ParamType(occurrence)
	switch inferred {
	case sqldriver.ParamTypeUnspecified:
		return nil
	case sqldriver.ParamTypeBool,
		sqldriver.ParamTypeText,
		sqldriver.ParamTypeVarchar,
		sqldriver.ParamTypeName,
		sqldriver.ParamTypeBPChar,
		sqldriver.ParamTypeInt2,
		sqldriver.ParamTypeInt4,
		sqldriver.ParamTypeInt8,
		sqldriver.ParamTypeOther:
		// Exact analyzed domains supported by the shared runtime.
	default:
		return newError(sqlstateInternalError,
			"the SQL runtime returned invalid parameter type metadata")
	}
	if wire < 0 || wire >= len(p.paramKinds) ||
		p.paramKinds[wire] != sqldriver.ParamScalar {
		return newError(sqlstateDatatypeMismatch, fmt.Sprintf(
			"parameter $%d is used as both a JSON document and %s", wire+1, inferred))
	}
	if p.paramTypes == nil {
		p.paramTypes = make([]sqldriver.ParamType, p.wireParams)
	}
	position := -1
	if hasTypePositions {
		position = positioner.ParamTypePosition(occurrence)
	}
	if existing := p.paramTypes[wire]; existing != sqldriver.ParamTypeUnspecified &&
		existing != inferred {
		err := newError(sqlstateAmbiguousParameter, fmt.Sprintf(
			"inconsistent types deduced for parameter $%d", wire+1)).
			withDetail(existing.String() + " versus " + inferred.String())
		if position >= 0 {
			err.position = charPosition(p.sql, position)
		}
		return err
	}
	p.paramTypes[wire] = inferred
	if position >= 0 {
		if p.paramTypePositions == nil {
			p.paramTypePositions = make([]int, p.wireParams)
		}
		encoded := position + 1
		if p.paramTypePositions[wire] == 0 || encoded < p.paramTypePositions[wire] {
			p.paramTypePositions[wire] = encoded
		}
	}
	return nil
}

// declaredOccurrenceTypes expands Parse's wire-parameter declarations onto
// the positional placeholders the shared SQL runtime sees after $n rewriting.
// It allocates only when at least one declaration belongs to the BOOL or
// string categories the query analyzer models. A nil result preserves the
// legacy backend Prepare call and its allocation profile.
func declaredOccurrenceTypes(
	declaredOIDs []int32,
	order []int,
) []sqldriver.ParamType {
	if len(declaredOIDs) == 0 || len(order) == 0 {
		return nil
	}
	hasType := false
	for _, wire := range order {
		if wire <= 0 || wire > len(declaredOIDs) {
			continue
		}
		if declaredParamType(declaredOIDs[wire-1]) != sqldriver.ParamTypeUnspecified {
			hasType = true
			break
		}
	}
	if !hasType {
		return nil
	}
	parameterTypes := make([]sqldriver.ParamType, len(order))
	for occurrence, wire := range order {
		if wire > 0 && wire <= len(declaredOIDs) {
			parameterTypes[occurrence] = declaredParamType(declaredOIDs[wire-1])
		}
	}
	return parameterTypes
}

func declaredParamType(oid int32) sqldriver.ParamType {
	switch oid {
	case oidBool:
		return sqldriver.ParamTypeBool
	case oidText:
		return sqldriver.ParamTypeText
	case oidVarchar:
		return sqldriver.ParamTypeVarchar
	case oidName:
		return sqldriver.ParamTypeName
	case oidBPChar:
		return sqldriver.ParamTypeBPChar
	case oidInt2:
		return sqldriver.ParamTypeInt2
	case oidInt4:
		return sqldriver.ParamTypeInt4
	case oidInt8:
		return sqldriver.ParamTypeInt8
	case 0, oidUnknown:
		return sqldriver.ParamTypeUnspecified
	default:
		// A concrete declaration outside the bounded BOOL/string model must
		// remain concrete during analysis. Otherwise a BOOL/TEXT operator can
		// infer through it and fail later with a generic compatibility error.
		return sqldriver.ParamTypeOther
	}
}

// execute runs a portal for up to limit rows, writing DataRows and finishing
// with either CommandComplete or PortalSuspended.
//
// limit is Execute's row maximum; zero means every remaining row.
func (s *session) execute(p *portal, limit int32) error {
	stmt := p.stmt
	if s.sql != nil && s.sql.State() == sqldriver.SessionFailedTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback &&
		stmt.kind != kindRollbackToSavepoint {
		return asPGError(sqldriver.ErrTransactionFailed)
	}
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback {
		if checker, ok := s.sql.(BackendSessionTransactionChecker); ok {
			if err := checker.CheckTransaction(s.operationContext()); err != nil {
				return s.backendError(err, stmt.sql)
			}
		}
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if stmt.kind.takesSnapshot() && s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		s.transactionUsed = true
	}
	switch {
	case stmt.kind == kindSet || stmt.kind == kindReset:
		if err := s.applySet(stmt.set); err != nil {
			return err
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDiscard:
		if s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
			return newError(sqlstateActiveSQLTransaction,
				"DISCARD ALL cannot run inside a transaction block")
		}
		// DISCARD is honoured rather than ignored, because everything it names
		// that exists here really is discardable: the prepared statements and
		// the portals. A client pooling connections uses it to be sure it got a
		// clean one, and a server that answered "DISCARD" without discarding
		// would be answering a question about state with a lie. The read policy
		// and staleness are reset with them: a pooled connection must not hand
		// the next borrower follower or stale reads it never asked for.
		if err := s.resetReadSettings(); err != nil {
			return err
		}
		// DISCARD ALL includes RESET ALL, which also empties custom
		// placeholders, so a pooled connection carries no setting from its
		// previous borrower.
		if err := s.applySet(setCommand{all: true, reset: true}); err != nil {
			return err
		}
		s.discardAll()
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDeallocate:
		if stmt.deallocateAll {
			s.deallocateAllStatements(stmt)
		} else {
			target, ok := s.getStmt(stmt.deallocateName)
			if !ok {
				return newError(sqlstateInvalidStatementName,
					fmt.Sprintf("prepared statement %q does not exist", stmt.deallocateName))
			}
			if target != stmt {
				s.closePortalsOf(target)
			}
			target.release()
			s.deleteStmt(stmt.deallocateName)
			s.statementBytes -= target.retainedBytes
			s.statementBindBytes -= target.bindBytes
			_ = s.syncConnMem()
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindCopy:
		return s.executeCopy(stmt.copy)

	case stmt.kind == kindListen:
		return s.executeListen(stmt.notify)

	case stmt.kind == kindUnlisten:
		return s.executeUnlisten(stmt.notify)

	case stmt.kind == kindNotify:
		return s.executeNotify(stmt.notify)

	case stmt.kind == kindPGNotify:
		return s.executePGNotify(p, limit)

	case stmt.kind == kindSettingSelect:
		return s.executeSettingSelect(p)

	case stmt.fixed != nil:
		return s.executeFixed(p, limit)

	case stmt.kind == kindBegin || stmt.kind == kindCommit || stmt.kind == kindRollback:
		return s.executeTransaction(stmt)

	case isSavepointCommandKind(stmt.kind):
		return s.executeSavepoint(stmt)

	case stmt.runtime != nil && stmt.runtime.ReturnsRows():
		return s.executeRuntimeQuery(p, limit)

	case stmt.runtime != nil:
		return s.executeRuntimeExec(p)
	}

	_ = s.takeCancel()
	s.w.emptyQueryResponse()
	return nil
}

func (s *session) executeTransaction(stmt *prepared) error {
	defer s.syncTransactionReadPolicy()
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	var err error
	tag := stmt.tag
	switch stmt.kind {
	case kindBegin:
		mode, defaults := stmt.txMode, s.defaultTransactionMode()
		txOpts := sqldriver.TxOptions{ReadOnly: mode.readOnly, Isolation: mode.isolation}
		uncommitted := mode.uncommitted
		if txOpts.Isolation == sqldriver.IsolationDefault {
			txOpts.Isolation, uncommitted = defaults.isolation, defaults.uncommitted
		}
		if !mode.accessSet {
			txOpts.ReadOnly = defaults.readOnly
		}
		deferrable := mode.deferrable
		if !mode.deferrableSet {
			deferrable = defaults.deferrable
		}
		err = s.sql.Begin(s.operationContext(), txOpts)
		if err == nil {
			s.transactionIsolation = txOpts.Isolation
			s.transactionUncommitted = uncommitted
			s.transactionReadOnly = txOpts.ReadOnly
			s.transactionDeferrable = deferrable
			s.transactionUsed = false
			s.beginBlockClock()
		}
	case kindCommit:
		s.closeRuntimePortals()
		err = s.sql.Commit(s.operationContext())
		if errors.Is(err, sqldriver.ErrTransactionFailed) {
			// PostgreSQL treats COMMIT in an aborted transaction as a rollback
			// and reports ROLLBACK rather than returning another transaction
			// error. The runtime has already discarded every staged write.
			err = nil
			tag = "ROLLBACK"
			s.restoreTxParams(true)
			s.discardTxNotifications()
		} else if err == nil {
			s.restoreTxParams(false)
			s.commitTxNotifications()
		} else {
			if s.sql.State() == sqldriver.SessionIdle {
				s.restoreTxParams(true)
			}
			s.discardTxNotifications()
		}
		s.implicitExtended = false
		s.endBlockClock()
	case kindRollback:
		s.closeRuntimePortals()
		err = s.sql.Rollback(s.operationContext())
		s.restoreTxParams(true)
		s.discardTxNotifications()
		s.implicitExtended = false
		s.endBlockClock()
	}
	pendingCancel := s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	if pendingCancel && stmt.kind == kindBegin {
		return s.cancelSuccessfulBegin(stmt)
	}
	s.w.commandComplete(tag)
	return nil
}

func (s *session) cancelSuccessfulBegin(stmt *prepared) error {
	rollbackErr := s.sql.Rollback(s.operationContext())
	if rollbackErr == nil {
		return s.queryCanceledError()
	}
	return asPGErrorIn(errors.Join(s.queryCanceledError(), rollbackErr), stmt.sql)
}

func (s *session) executeSavepoint(stmt *prepared) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	// Clone the mark name before it escapes into the typed session: simple
	// Query text is a view into the reader's reused body buffer, and the
	// savepoint stack must outlive that message.
	name := strings.Clone(stmt.savepointName)
	var err error
	switch stmt.kind {
	case kindSavepoint:
		err = s.sql.Savepoint(s.operationContext(), name)
		if err == nil {
			s.recordNotifySavepoint(name)
		}
	case kindReleaseSavepoint:
		err = s.sql.ReleaseSavepoint(s.operationContext(), name)
		if err == nil {
			if readOnly, ok := s.releaseNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	case kindRollbackToSavepoint:
		// ROLLBACK TO recovers SessionFailedTransaction to SessionInTransaction
		// at the runtime; ReadyForQuery then reports T rather than E.
		err = s.sql.RollbackTo(s.operationContext(), name)
		if err == nil {
			if readOnly, ok := s.rollbackNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	default:
		return newError(sqlstateInternalError, "invalid savepoint command kind")
	}
	_ = s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	s.w.commandComplete(stmt.tag)
	return nil
}

func (s *session) executeRuntimeExec(p *portal) error {
	kind := p.stmt.runtime.Kind()
	if p.state == portalExhausted {
		s.w.commandCompleteRuntime(kind, 0, p.stmt.sql)
		return nil
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	s.invalidateRuntimePortals(p)
	var execStart time.Time
	if s.server != nil && s.server.stmtStats != nil {
		execStart = time.Now()
	}
	result, err := p.stmt.runtime.Exec(p.operationContext(), p.args)
	if err != nil {
		_ = s.takeCancel()
		return s.backendError(err, p.stmt.sql)
	}
	sessionLocal := isSessionLocalStatement(p.stmt.runtime)
	if s.takeCancel() {
		if (!runtimeKindIsDDL(kind) || sessionLocal) && !autocommitWrites(s.sql) &&
			!((directAutocommit(s.sql) || s.extendedStandalone) && s.sql.State() == sqldriver.SessionIdle) {
			return s.queryCanceledError()
		}
		// DDL's atomic catalog publication is the commit point and cannot
		// participate in the transaction overlay. Once it succeeds, a cancel
		// racing with the acknowledgement is consumed but cannot truthfully
		// turn that durable success into a 57014 failure.
	}
	p.state = portalExhausted
	if kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		if provider, ok := s.sql.(BackendActiveRoleProvider); ok {
			s.activeRoleSet = provider.ActiveRole() != ""
		} else if kind == sqlast.KindSetRole {
			s.activeRoleSet = !isSetRoleNoneSQL(p.stmt.sql)
		} else {
			s.activeRoleSet = false
		}
		s.clearSimpleCache()
	} else if kind == sqlast.KindCreateRole || kind == sqlast.KindAlterRole ||
		kind == sqlast.KindDropRole || kind == sqlast.KindGrant || kind == sqlast.KindRevoke {
		s.clearSimpleCache()
	}
	if runtimeKindIsDDL(kind) && !sessionLocal {
		s.server.recordCatalogDDLWithProbe(p.stmt.sql, s.probeSequenceCurrval)
	}
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(execStart), result.RowsAffected)
	}
	s.w.commandCompleteRuntime(kind, result.RowsAffected, p.stmt.sql)
	return nil
}

// directPipelineEligible reports whether stmt is a plain autocommit mutation
// this backend can run on a borrowed, independent BackendSession instead of
// s.sql. It must return no rows (the caller already restricts to that case)
// and must not be schema DDL or session-role control, which must execute
// directly on s.sql.
func directPipelineEligible(sqlSession BackendSession, stmt *prepared) bool {
	if stmt == nil || stmt.runtime == nil || stmt.runtime.ReturnsRows() || isSessionLocalStatement(stmt.runtime) {
		return false
	}
	if !autocommitWrites(sqlSession) && !directAutocommit(sqlSession) {
		return false
	}
	kind := stmt.runtime.Kind()
	// A routine can depend on session state and touch more than one key.
	if runtimeKindIsDDL(kind) || kind == sqlast.KindCloseCursor || kind == sqlast.KindCall || kind == sqlast.KindDo || kind == sqlast.KindMerge || kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		return false
	}
	return true
}

func (s *session) canDeferPipeline(stmt *prepared) bool {
	return stmt != nil && stmt.pipelineDeferred && !s.activeRoleSet &&
		(s.sql == nil || s.sql.State() == sqldriver.SessionIdle)
}

// acquireDirectSession returns a spare backend session for a pipelined write,
// reusing one released by an earlier completed write when available and
// otherwise creating a new one up to directPipelineDepth. A nil, nil result
// means the pool is at capacity; the caller falls back to the ordinary
// synchronous path rather than wait, so a single connection never queues more
// concurrent direct writes than the backend provisioned lanes for.
func (s *session) acquireDirectSession() (*directPooledSession, error) {
	if s.directPool == nil {
		s.directPool = make(chan *directPooledSession, directPipelineDepth)
	}
	select {
	case pooled := <-s.directPool:
		return pooled, nil
	default:
	}
	if s.directCreated >= directPipelineDepth {
		return nil, nil
	}
	sess, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{User: s.user, Database: s.database})
	if err != nil {
		return nil, err
	}
	s.directCreated++
	return &directPooledSession{sess: sess}, nil
}

func analyzeDirectPipelineSpec(lowered string) directPipelineSpec {
	parsed, err := sqlast.ParseStatement(lowered)
	if err != nil || parsed == nil {
		return directPipelineSpec{}
	}
	extractOperand := func(op sqlast.Operand) (directPipelineKeySource, int, directPipelineKey) {
		switch op.Kind {
		case sqlast.OperandParam:
			return directPipelineKeyParam, op.Ordinal, directPipelineKey{}
		case sqlast.OperandString:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindString, str: op.Text}
		case sqlast.OperandNumber:
			return directPipelineKeyLiteral, 0, parseNumericPipelineKey(op.Text)
		case sqlast.OperandBool:
			var b uint64
			if op.Bool {
				b = 1
			}
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindBool, u64: b}
		case sqlast.OperandNull:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindNull}
		default:
			return directPipelineKeyUnknown, 0, directPipelineKey{}
		}
	}
	extractWhereEq := func(sel *sqlast.SelectStmt) (string, directPipelineKeySource, int, directPipelineKey) {
		if sel == nil || sel.Where == nil || len(sel.From) != 1 || sel.Where.Kind != sqlast.ExprCompare || sel.Where.Op != sqlast.OpEq || sel.Where.RightPath != nil || sel.Where.Subquery != nil || sel.Where.Path == nil || len(sel.Where.Path.Segments) != 1 || sel.Where.Path.Segments[0].IsIndex {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		src, param, lit := extractOperand(sel.Where.Value)
		if src == directPipelineKeyUnknown {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		return asciiLowerIfUpper(sel.Where.Path.Segments[0].Key), src, param, lit
	}
	switch parsed.Kind {
	case sqlast.KindInsert:
		ins := parsed.Insert
		if ins == nil || ins.Source != nil || len(ins.Rows) != 1 || ins.HasConflictAction() || len(ins.Columns) == 0 || len(ins.Rows[0].Values) != len(ins.Columns) || len(ins.Rows[0].Exprs) != 0 {
			return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
		}
		if ins.Columns[0] == nil || len(ins.Columns[0].Segments) != 1 || ins.Columns[0].Segments[0].IsIndex {
			return directPipelineSpec{table: asciiLowerIfUpper(ins.Table), kind: parsed.Kind}
		}
		src, param, lit := extractOperand(ins.Rows[0].Values[0])
		return directPipelineSpec{
			table:      asciiLowerIfUpper(ins.Table),
			kind:       sqlast.KindInsert,
			keyCol:     asciiLowerIfUpper(ins.Columns[0].Segments[0].Key),
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindUpdate:
		upd := parsed.Update
		if upd == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(upd.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(upd.Table),
			kind:       sqlast.KindUpdate,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindDelete:
		del := parsed.Delete
		if del == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(del.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(del.Table),
			kind:       sqlast.KindDelete,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	default:
		return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
	}
}

func parseNumericPipelineKey(s string) directPipelineKey {
	start, end := 0, len(s)
	for start < end && isPGWhitespace(s[start]) {
		start++
	}
	for end > start && isPGWhitespace(s[end-1]) {
		end--
	}
	s = s[start:end]
	if len(s) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	neg := false
	num := s
	switch num[0] {
	case '-':
		neg = true
		num = num[1:]
	case '+':
		num = num[1:]
	}
	if len(num) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	dot := -1
	for i := 0; i < len(num); i++ {
		b := num[i]
		if b >= '0' && b <= '9' {
			continue
		}
		if b == '.' && dot < 0 {
			dot = i
			continue
		}
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	intPart := num
	if dot >= 0 {
		intPart = num[:dot]
		fracPart := num[dot+1:]
		for len(fracPart) > 0 && fracPart[len(fracPart)-1] == '0' {
			fracPart = fracPart[:len(fracPart)-1]
		}
		if len(fracPart) > 0 {
			trimmed := s
			if trimmed[0] == '+' {
				trimmed = trimmed[1:]
			}
			for len(trimmed) > 0 && trimmed[len(trimmed)-1] == '0' {
				trimmed = trimmed[:len(trimmed)-1]
			}
			if !neg {
				for len(trimmed) > 1 && trimmed[0] == '0' && trimmed[1] != '.' {
					trimmed = trimmed[1:]
				}
			}
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: trimmed}
		}
	}
	for len(intPart) > 0 && intPart[0] == '0' {
		intPart = intPart[1:]
	}
	if len(intPart) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
	}
	var mag uint64
	for i := 0; i < len(intPart); i++ {
		d := uint64(intPart[i] - '0')
		if mag > (math.MaxUint64-d)/10 {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		mag = mag*10 + d
	}
	if neg {
		const maxNegMag = uint64(1) << 63
		if mag > maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		if mag == maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: math.MinInt64}
		}
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: -int64(mag)}
	}
	if mag <= math.MaxInt64 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(mag)}
	}
	return directPipelineKey{kind: directPipelineKeyKindUint64, u64: mag}
}

func float64PipelineKey(v float64) directPipelineKey {
	if !math.IsNaN(v) && !math.IsInf(v, 0) {
		if v == 0 {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
		}
		if v >= -9223372036854775808.0 && v < 9223372036854775808.0 && math.Trunc(v) == v {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}
		}
	}
	return directPipelineKey{kind: directPipelineKeyKindFloat64, u64: math.Float64bits(v)}
}

func resolveDirectPipelineKey(spec directPipelineSpec, args []any) (directPipelineKey, bool) {
	if spec.table == "" || spec.keyCol == "" {
		return directPipelineKey{}, false
	}
	switch spec.keySource {
	case directPipelineKeyLiteral:
		return spec.keyLiteral, true
	case directPipelineKeyParam:
		if spec.keyParam < 0 || spec.keyParam >= len(args) {
			return directPipelineKey{}, false
		}
		switch v := args[spec.keyParam].(type) {
		case nil:
			return directPipelineKey{kind: directPipelineKeyKindNull}, true
		// Pointer-shaped scalar boxes from portal.valueSlots (bindArgs hot path):
		case *int64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: *v}, true
		case *query.Number:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return parseNumericPipelineKey(string(*v)), true
		case *string:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindString, str: *v}, true
		case *float64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(*v), true
		case *bool:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			var b uint64
			if *v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		case *[]byte:
			if v == nil || *v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(*v)}, true
		case *int32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int16:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int8:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *uint64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			if *v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: *v}, true
		case *uint32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *float32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(float64(*v)), true
		// Value scalar types:
		case int64:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: v}, true
		case int32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint64:
			if v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: v}, true
		case uint32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint:
			if uint64(v) <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: uint64(v)}, true
		case query.Number:
			return parseNumericPipelineKey(string(v)), true
		case string:
			return directPipelineKey{kind: directPipelineKeyKindString, str: v}, true
		case []byte:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(v)}, true
		case float64:
			return float64PipelineKey(v), true
		case float32:
			return float64PipelineKey(float64(v)), true
		case bool:
			var b uint64
			if v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		default:
			return directPipelineKey{}, false
		}
	default:
		return directPipelineKey{}, false
	}
}

func isNumericPipelineKeyKind(kind uint8) bool {
	return kind == directPipelineKeyKindInt64 ||
		kind == directPipelineKeyKindUint64 ||
		kind == directPipelineKeyKindFloat64 ||
		kind == directPipelineKeyKindNumber
}

func hasNumericExponent(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			return true
		}
	}
	return false
}

func hasNegLeadingZero(s string) bool {
	return len(s) > 2 && s[0] == '-' && s[1] == '0' && s[2] != '.'
}

func directPipelineKeysConflict(a, b directPipelineKey) bool {
	if a == b {
		return true
	}
	if a.kind == directPipelineKeyKindNumber || b.kind == directPipelineKeyKindNumber {
		if isNumericPipelineKeyKind(a.kind) && isNumericPipelineKeyKind(b.kind) {
			if a.kind != b.kind || hasNumericExponent(a.str) || hasNumericExponent(b.str) ||
				hasNegLeadingZero(a.str) || hasNegLeadingZero(b.str) {
				return true
			}
		}
	}
	return false
}

func (s *session) directPipelineConflicts(spec directPipelineSpec, keyVal directPipelineKey, hasKey bool) bool {
	hasInFlight := false
	for i := range s.directPending {
		item := &s.directPending[i]
		if item.kind != pendingDirectExecResult {
			continue
		}
		hasInFlight = true
		if !hasKey || !item.conflictHasKey {
			return true
		}
		if item.conflictTable == spec.table {
			if item.conflictKind != spec.kind || item.conflictKeyCol != spec.keyCol || directPipelineKeysConflict(item.conflictKey, keyVal) {
				return true
			}
		}
	}
	return !hasKey && hasInFlight
}

func (s *session) ensureDirectPipelineContext() context.Context {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if s.directCtx == nil {
		s.directCtx, s.directCancel = context.WithCancel(s.operationContext())
		if s.cancelShutdown || s.queryCancel.Canceled() {
			s.directCancel()
		}
	}
	return s.directCtx
}

func (s *session) resetDirectPipelineContext() {
	s.cancelMu.Lock()
	if s.directCancel != nil {
		s.directCancel()
		s.directCancel = nil
		s.directCtx = nil
	}
	s.cancelMu.Unlock()
}

// executeRuntimeExecAsync submits an eligible autocommit mutation on a
// borrowed session and returns immediately without waiting for its durable
// commit, so the read loop can go on to parse, bind, and submit the next
// pipelined statement. Responses are held until drainDirectPending or
// finishExtendedBatch answers them, strictly in submission order.
//
// It returns handled=false when the statement is ineligible or the pipeline
// is momentarily at capacity; the caller then runs the ordinary synchronous
// path, which itself provides backpressure.
func (s *session) executeRuntimeExecAsync(p *portal) (handled bool, err error) {
	stmt := p.stmt
	if !stmt.pipelineDeferred {
		return false, nil
	}
	// stmt.pipelineDeferred means Parse (and Bind, and Describe, via
	// answerOrDefer) already queued this statement's handshake instead of
	// answering it directly. A path below that returns an error is safe
	// unchanged: every error reaches rejectExtended, which drains first (see
	// its comment) before reporting it. A path that falls through to the
	// ordinary synchronous executeRuntimeExec, though, is about to write a
	// CommandComplete directly — exactly the write answerOrDefer would drain
	// for, so it must drain here for the same reason.
	if p.state == portalExhausted || s.activeRoleSet || (s.sql != nil && s.sql.State() != sqldriver.SessionIdle) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	if s.takeCancel() {
		return true, s.queryCanceledError()
	}
	keyVal, hasKey := resolveDirectPipelineKey(stmt.pipelineSpec, p.args)
	if s.directPipelineConflicts(stmt.pipelineSpec, keyVal, hasKey) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
	}
	pooled, err := s.acquireDirectSession()
	if err != nil {
		return true, err
	}
	if pooled == nil {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	s.invalidateRuntimePortals(p)
	pooled.startWorker()
	args := detachBoundArgsInto(p.args, &pooled.detachedArgs, &pooled.detachedSlots, &pooled.detachedBuf)
	storedKey := keyVal
	if hasKey && storedKey.str != "" && stmt.pipelineSpec.keySource == directPipelineKeyParam {
		// Re-resolve from detached args so conflictKey.str views pooled.detachedBuf
		// (immutable until drainDirectPending returns pooled) rather than p.argStore.
		storedKey, hasKey = resolveDirectPipelineKey(stmt.pipelineSpec, args)
	}
	// lowered is what stmt.runtime was itself compiled from (numbered
	// parameters and schema-qualification already rewritten, see prepare);
	// stmt.sql is the original client text, kept only for error messages.
	pooled.workCh <- directExecWork{
		ctx:      s.ensureDirectPipelineContext(),
		clock:    s.clockCtx.Clock,
		timeout:  s.statementTimeout,
		text:     stmt.lowered,
		rawSQL:   stmt.sql,
		kind:     stmt.runtime.Kind(),
		args:     args,
		srv:      s.server,
		dbName:   s.database,
		userName: s.user,
	}
	p.state = portalExhausted
	s.directPending = append(s.directPending, pendingDirectExec{
		kind:           pendingDirectExecResult,
		pooled:         pooled,
		text:           stmt.sql,
		conflictTable:  stmt.pipelineSpec.table,
		conflictKind:   stmt.pipelineSpec.kind,
		conflictKeyCol: stmt.pipelineSpec.keyCol,
		conflictKey:    storedKey,
		conflictHasKey: hasKey,
	})
	return true, nil
}

// detachBoundArgs returns an owned copy of portal-bound arguments safe to read
// concurrently after the portal is rebound by a subsequent pipelined Bind
// message. Portal-bound scalars point into portal.valueSlots and alias
// portal.argStore / portal.decodeStore via byteview.String, so a shallow
// slices.Clone(p.args) races with the next Bind on the unnamed portal.
//
// All scalar boxes and byte payloads are packed into at most two contiguous
// backing allocations (one []boundValueSlot and one []byte arena) so heap
// allocations remain O(1) regardless of parameter count while preserving the
// exact pointer-shaped scalar types expected by the SQL runtime.
func detachBoundArgs(args []any) []any {
	var out []any
	var slots []boundValueSlot
	var buf []byte
	return detachBoundArgsInto(args, &out, &slots, &buf)
}

func detachBoundArgsInto(args []any, outPtr *[]any, slotsPtr *[]boundValueSlot, bufPtr *[]byte) []any {
	if len(args) == 0 {
		return nil
	}
	var totalBytes int
	var needSlots bool
	for _, a := range args {
		switch v := a.(type) {
		case *string:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *query.Number:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *int64:
			if v != nil {
				needSlots = true
			}
		case *float64:
			if v != nil {
				needSlots = true
			}
		case *bool:
			if v != nil {
				needSlots = true
			}
		case *[]byte:
			if v != nil {
				totalBytes += len(*v)
			}
		case string:
			needSlots = true
			totalBytes += len(v)
		case query.Number:
			needSlots = true
			totalBytes += len(v)
		case []byte:
			totalBytes += len(v)
		case vibejson.RawValue:
			totalBytes += len(v.Src)
		}
	}
	out := *outPtr
	if cap(out) < len(args) {
		out = make([]any, len(args))
	} else {
		out = out[:len(args)]
		clear(out)
	}
	*outPtr = out
	var slots []boundValueSlot
	if needSlots {
		slots = *slotsPtr
		if cap(slots) < len(args) {
			slots = make([]boundValueSlot, len(args))
		} else {
			slots = slots[:len(args)]
			clear(slots)
		}
		*slotsPtr = slots
	}
	var buf []byte
	if totalBytes > 0 {
		buf = *bufPtr
		if cap(buf) < totalBytes {
			buf = make([]byte, 0, totalBytes)
		} else {
			buf = buf[:0]
		}
	}
	copyString := func(s string) string {
		if len(s) == 0 {
			return ""
		}
		start := len(buf)
		buf = append(buf, s...)
		return byteview.String(buf[start:len(buf):len(buf)])
	}
	copyBytes := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		if len(b) == 0 {
			return []byte{}
		}
		start := len(buf)
		buf = append(buf, b...)
		return buf[start:len(buf):len(buf)]
	}
	for i, a := range args {
		switch v := a.(type) {
		case nil:
			out[i] = nil
		case *string:
			if v != nil {
				slots[i].text = copyString(*v)
				out[i] = &slots[i].text
			}
		case *query.Number:
			if v != nil {
				slots[i].number = query.Number(copyString(string(*v)))
				out[i] = &slots[i].number
			}
		case *int64:
			if v != nil {
				slots[i].integer = *v
				out[i] = &slots[i].integer
			}
		case *float64:
			if v != nil {
				slots[i].floating = *v
				out[i] = &slots[i].floating
			}
		case *bool:
			if v != nil {
				slots[i].boolean = *v
				out[i] = &slots[i].boolean
			}
		case *[]byte:
			if v != nil {
				b := copyBytes(*v)
				out[i] = &b
			}
		case string:
			slots[i].text = copyString(v)
			out[i] = &slots[i].text
		case query.Number:
			slots[i].number = query.Number(copyString(string(v)))
			out[i] = &slots[i].number
		case []byte:
			out[i] = copyBytes(v)
		case vibejson.RawValue:
			out[i] = vibejson.RawValue{Src: copyBytes(v.Src)}
		default:
			out[i] = a
		}
	}
	if cap(buf) <= 16<<10 {
		*bufPtr = buf[:0]
	} else {
		*bufPtr = nil
	}
	return out
}

// drainDirectPendingIfAny is drainDirectPending guarded by a length check,
// for call sites on a path that doesn't already know the queue is non-empty.
func (s *session) drainDirectPendingIfAny() error {
	if len(s.directPending) == 0 {
		return nil
	}
	return s.drainDirectPending()
}

// drainDirectPending waits for every currently queued direct write, in
// submission order, and writes its deferred response. Because a single raft
// group commits log entries strictly in submission order, entries already
// resolve in the order they must be answered in — this never reorders.
func (s *session) drainDirectPending() error {
	for i := range s.directPending {
		item := s.directPending[i]
		switch item.kind {
		case pendingDirectParseComplete:
			s.w.parseComplete()
		case pendingDirectBindComplete:
			s.w.bindComplete()
		case pendingDirectNoData:
			s.w.noData()
		case pendingDirectExecResult:
			<-item.pooled.doneCh
			resKind := item.pooled.resKind
			resRows := item.pooled.resRows
			resErr := item.pooled.resErr
			s.directPool <- item.pooled
			if resErr != nil {
				if !isUnknownOutcomeError(resErr) {
					if errors.Is(resErr, context.DeadlineExceeded) {
						resErr = statementTimeoutCanceled()
					} else if errors.Is(resErr, context.Canceled) {
						resErr = s.queryCanceledError()
					}
				}
				pg, ok := classifiedProtocolError(asPGErrorIn(resErr, item.text))
				if !ok {
					// Drain remaining in-flight pooled workers back to directPool
					// so closeDirectPool can stop every goroutine cleanly.
					for j := i + 1; j < len(s.directPending); j++ {
						if rem := s.directPending[j]; rem.kind == pendingDirectExecResult && rem.pooled != nil {
							<-rem.pooled.doneCh
							s.directPool <- rem.pooled
						}
					}
					clear(s.directPending)
					s.directPending = s.directPending[:0]
					s.resetDirectPipelineContext()
					return resErr
				}
				s.w.errorResponse(pg)
			} else {
				s.w.commandCompleteRuntime(resKind, resRows, "")
			}
		case pendingDirectReadyForQuery:
			if item.txStatus == statusIdle {
				s.writePendingNotifications()
			}
			s.w.readyForQuery(item.txStatus)
		}
	}
	clear(s.directPending)
	s.directPending = s.directPending[:0]
	s.resetDirectPipelineContext()
	return s.flush()
}

func (s *session) executeRuntimeQuery(p *portal, limit int32) error {
	kind := p.stmt.runtime.Kind()
	switch p.state {
	case portalExhausted:
		if kind == sqlast.KindSelect {
			s.w.commandCompleteSelect(0)
		} else {
			s.w.commandCompleteRuntime(kind, 0, "")
		}
		return nil
	case portalInvalidated:
		return invalidatedPortalError()
	case portalBound:
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if s.server != nil && s.server.stmtStats != nil {
			p.execStart = time.Now()
		}
		if handled, err := s.tryExecuteDirectPGv3(p, kind, limit); handled {
			return err
		}
		p.runtime.AllowStreaming(limit == 0)
		p.runtime.AllowWireDirect(true)
		if err := s.startRuntime(p); err != nil {
			_ = s.takeCancel()
			return s.backendError(err, p.stmt.sql)
		}
		if s.takeCancel() {
			cancelPortal(p)
			return s.queryCanceledError()
		}
	case portalActiveRuntime:
		// Resuming a suspended runtime portal.
	}

	s.rows.reset(p.stmt.cols, p.formats)
	err := s.sendRuntimeRows(p, kind, limit)
	s.rows.release()
	return err
}

// sendRuntimeRows sends up to limit rows of p, or all of them. Rows are encoded
// directly into w.out and leave once the buffer reaches flushAt (or on final
// flush). Until the first ones leave, an error or a cancel discards them back
// to base, and before they do the rows after them are checked. So a result
// fails before its first row or not at all, except on the later pages of a
// streamed one.
func (s *session) sendRuntimeRows(p *portal, kind sqlast.Kind, limit int32) error {
	w, e := s.w, &s.rows
	if len(w.out) >= retainedBuffer {
		_ = w.flush()
	}
	base := len(w.out)
	send := func(force bool) {
		p.rowsVerified = true
		if len(w.out) > base {
			w.sent += int64(len(w.out) - base)
			if force || len(w.out) >= w.flushAt {
				_ = w.flush()
			}
			base = len(w.out)
		}
	}
	fail := func(err error) error {
		if p.rowsVerified {
			send(true)
		} else {
			w.out = w.out[:base]
		}
		cancelPortal(p)
		return err
	}
	want := math.MaxInt
	if limit > 0 {
		want = int(limit)
	}
	for want != 0 && !e.last {
		n, err := p.runtime.nextRun(want, e)
		if err != nil {
			return fail(err)
		}
		if n == 0 {
			break
		}
		want -= n
		for at := 0; at < n; {
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			from := at
			w.out, at, err = e.appendRows(w.out, from, n, retainedBuffer)
			p.row += at - from
			if err != nil {
				return fail(err)
			}
			if at == from && base > 0 {
				_ = w.flush()
				base = len(w.out)
				if w.err != nil {
					cancelPortal(p)
					return w.err
				}
				continue
			}
			if at == n && want != 0 {
				break
			}
			// The buffer is full, or the portal has sent the rows asked for.
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			if !p.rowsVerified {
				if err := e.verify(at, n, p.runtime.Snapshot(), w.out); err != nil {
					return fail(err)
				}
			}
			send(at < n)
			if w.err != nil {
				cancelPortal(p)
				return w.err
			}
		}
	}
	if want == 0 {
		w.portalSuspended()
		return nil
	}
	if s.takeCancel() {
		return fail(s.queryCanceledError())
	}
	p.state = portalExhausted
	if err := p.runtime.Close(); err != nil {
		if p.rowsVerified {
			send(true)
		} else {
			w.out = w.out[:base]
		}
		return asPGErrorIn(err, p.stmt.sql)
	}
	send(false)
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(p.execStart), int64(p.row))
	}
	if kind == sqlast.KindSelect {
		s.w.commandCompleteSelect(p.row)
	} else {
		s.w.commandCompleteRuntime(kind, int64(p.row), "")
	}
	return nil
}

func (s *session) startRuntime(p *portal) error {
	s.invalidateRuntimePortals(p)
	if len(p.stmt.cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}
	if 2+4*len(p.stmt.cols) > maxDataRowBytes {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL message bound")
	}
	if err := p.stmt.runtime.QueryInto(p.operationContext(), p.args, &p.runtime); err != nil {
		return err
	}
	p.rowsVerified = false
	p.state = portalActiveRuntime
	return nil
}

func (s *session) invalidateRuntimePortals(current *portal) {
	if p := s.unnamedPortal; p != nil && p != current && p.state == portalActiveRuntime {
		_ = p.runtime.Close()
		p.state = portalInvalidated
	}
	if len(s.portals) == 0 {
		return
	}
	for _, candidate := range s.portals {
		if candidate == current || candidate.state != portalActiveRuntime {
			continue
		}
		_ = candidate.runtime.Close()
		candidate.state = portalInvalidated
	}
}

// closeRuntimePortals applies PostgreSQL's non-holdable portal lifetime at a
// transaction boundary. Prepared statements survive; every bound runtime
// portal and its copied arguments, result formats, snapshot, and cursor do not.
func (s *session) closeRuntimePortals() {
	changed := false
	if p := s.unnamedPortal; p != nil && p.stmt != nil && p.stmt.runtime != nil {
		s.unnamedPortal = nil
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
		changed = true
	}
	if len(s.portals) != 0 {
		for name, candidate := range s.portals {
			if candidate.stmt == nil || candidate.stmt.runtime == nil {
				continue
			}
			delete(s.portals, name)
			s.portalBytes -= candidate.retainedBytes
			s.recyclePortal(candidate)
			changed = true
		}
	}
	if changed {
		_ = s.syncConnMem()
	}
}

func invalidatedPortalError() *pgError {
	return newError(sqlstateObjectNotInPrereqState,
		"this suspended portal can no longer be resumed because another statement has "+
			"executed on the same connection").
		withHint("this server holds one result set per connection; read a portal to " +
			"completion before executing anything else on the same connection, or run " +
			"the statement without a row limit")
}

func (s *session) deallocateAllStatements(running *prepared) {
	if p := s.unnamedPortal; p != nil && p.stmt != running {
		s.unnamedPortal = nil
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
	}
	if len(s.portals) != 0 {
		for name, p := range s.portals {
			if p.stmt == running {
				continue
			}
			delete(s.portals, name)
			s.portalBytes -= p.retainedBytes
			s.recyclePortal(p)
		}
	}
	if st := s.unnamedStmt; st != nil {
		st.release()
		s.unnamedStmt = nil
	}
	if len(s.statements) != 0 {
		for name, st := range s.statements {
			st.release()
			delete(s.statements, name)
		}
	}
	s.dropParked()
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
}

func (s *session) discardAll() {
	if p := s.unnamedPortal; p != nil {
		s.unnamedPortal = nil
		s.recyclePortal(p)
	}
	if len(s.portals) != 0 {
		for name, p := range s.portals {
			delete(s.portals, name)
			s.recyclePortal(p)
		}
	}
	s.portalBytes = 0
	if st := s.unnamedStmt; st != nil {
		st.release()
		s.unnamedStmt = nil
	}
	if len(s.statements) != 0 {
		for name, st := range s.statements {
			st.release()
			delete(s.statements, name)
		}
	}
	s.dropParked()
	s.clearSimpleCache()
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
	s.rowDescCat = nil
	s.rowDescEpoch = 0
	s.clearDirectPoolCaches()
	s.unlistenAll()
	if discarder, ok := s.sql.(BackendSessionTempDiscarder); ok {
		discarder.DiscardTemp()
	}
}

func (s *session) clearDirectPoolCaches() {
	if s.directPool == nil {
		return
	}
	n := len(s.directPool)
	for i := 0; i < n; i++ {
		select {
		case pooled := <-s.directPool:
			pooled.clearCache()
			s.directPool <- pooled
		default:
			return
		}
	}
}

func cancelPortal(p *portal) {
	p.release()
	p.state = portalExhausted
}
