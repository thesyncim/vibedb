package pgwire

import (
	"fmt"
	"github.com/thesyncim/vibekit/pgscan"
	"strings"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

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
	lowered      string
	kind         statementKind
	pipelineSpec directPipelineSpec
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
	// cursor is the decoded DECLARE, FETCH, MOVE, or CLOSE command.
	cursor *cursorCommand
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
	// savepointName is the mark named by SAVEPOINT, RELEASE, or ROLLBACK TO.
	savepointName string
	// deallocateName captures SQL-level DEALLOCATE targets.
	deallocateName string
	// sqlPrepare / sqlExecute carry decoded SQL-level PREPARE / EXECUTE commands.
	sqlPrepare  *sqlPrepareCommand
	sqlExecute  *sqlExecuteCommand
	prepareSQL  string
	prepareTime time.Time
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
	// Resolve direct operations once. All capabilities borrow the same
	// runtime statement and are invalidated together at release.
	directWriter BackendDirectPGv3Int64Writer
	paramsWriter BackendDirectPGv3ParamsWriter
	portalWriter BackendDirectPGv3Writer
	sharedPoint  *sqldriver.SharedPointPlan
	sharedMeta   *sharedWireMeta
	// Direct interfaces borrow runtime until release, like directWriter.
	insertBatch BackendDirectPGv3InsertBatch
	execBatch   BackendDirectPGv3ExecInt64Batch

	// Per-prepared pg_stat_statements direct entry cache; invalidated
	// whenever stmtStatsRegistry publishes a new table pointer (reset,
	// eviction, or insertion), on reuseUnnamedParse, or on release.
	statTable *stmtStatsTable
	statEntry *stmtStatsEntry
	statDB    string
	statUser  string

	// Packed small fields at the tail to eliminate alignment padding.
	// txMode carries every parsed BEGIN mode.
	txMode transactionMode
	// pipelineDeferred marks a statement whose Parse/Bind/Describe/Execute
	// responses all go through s.directPending instead of being written
	// immediately (see executeRuntimeExecAsync). It is decided once, from
	// stmt.kind alone, right after Parse succeeds — Bind and Describe cannot
	// change eligibility, only fail it, and a failure drains the queue before
	// reporting the error, so the deferred and immediate paths always answer
	// every message in the order it arrived.
	pipelineDeferred bool
	deallocateAll    bool
	fromSQL          bool
	// typedResults records the session's vibedb.typed_results setting when
	// cols were constructed so unnamed Parse reuse never serves stale OIDs.
	typedResults        bool
	directSeqParamCount int8 // -1: paramOrder==nil; 1: [1]; 2: [1,2]; 0: other
}

func (p *prepared) configureDirectReads() {
	p.directWriter, _ = p.runtime.(BackendDirectPGv3Int64Writer)
	p.paramsWriter, _ = p.runtime.(BackendDirectPGv3ParamsWriter)
	p.portalWriter, _ = p.runtime.(BackendDirectPGv3Writer)
}

func (p *prepared) release() {
	if p.runtime != nil {
		_ = p.runtime.Close()
		p.runtime = nil
	}
	if p.cursor != nil && p.cursor.inner != nil {
		p.cursor.inner.release()
		p.cursor.inner = nil
	}
	p.cursor = nil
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
	p.directWriter, p.paramsWriter, p.portalWriter = nil, nil, nil
	p.sharedPoint = nil
	p.sharedMeta = nil
	p.insertBatch, p.execBatch = nil, nil
	p.directSeqParamCount = 0
	p.statTable = nil
	p.statEntry = nil
	p.statDB = ""
	p.statUser = ""
	p.sqlPrepare = nil
	p.sqlExecute = nil
	p.prepareSQL = ""
}

// statementCommandTag maps transaction and savepoint statement kinds to their
// PostgreSQL CommandComplete tags (ROLLBACK TO SAVEPOINT reports ROLLBACK).
var statementCommandTag = [...]string{
	kindBegin:               "BEGIN",
	kindCommit:              "COMMIT",
	kindRollback:            "ROLLBACK",
	kindSavepoint:           "SAVEPOINT",
	kindReleaseSavepoint:    "RELEASE",
	kindRollbackToSavepoint: "ROLLBACK",
}

// prepare turns statement text into a prepared statement, classifying it first
// so that a refusal carries the right SQLSTATE.
func (s *session) prepare(
	name string,
	text string,
	declaredOIDs []int32,
) (*prepared, error) {
	valid, err := pgscan.ValidUTF8Cancelable(text, s.cancelCheck)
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
	if done, err := s.prepareProtocolCommand(p, kind, reason, text, declaredOIDs); err != nil {
		return nil, err
	} else if done {
		return p, nil
	}
	// A SELECT tries pg_notify() and the compatibility shim before the stored-row front end.
	if kind == kindSelect {
		if done, err := s.prepareSelectShim(p, text); err != nil {
			return nil, err
		} else if done {
			return p, nil
		}
	}
	return s.prepareRuntimeStmt(p, text, declaredOIDs)
}

func (s *session) prepareProtocolCommand(
	p *prepared,
	kind statementKind,
	reason string,
	text string,
	declaredOIDs []int32,
) (bool, error) {
	switch kind {
	case kindEmpty:
		return true, nil

	case kindCatalogSQL:
		return false, nil

	case kindBegin, kindCommit, kindRollback:
		mode, err := parseTransactionCommandCancelable(text, kind, s.cancelCheck)
		if err != nil {
			return false, s.backendError(err, text)
		}
		p.txMode = mode
		p.tag = statementCommandTag[kind]
		return true, nil

	case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
		name, err := parseSavepointCommandCancelable(text, kind, s.cancelCheck)
		if err != nil {
			return false, s.backendError(err, text)
		}
		p.savepointName = name
		p.tag = statementCommandTag[kind]
		return true, nil

	case kindUnknown:
		if reason != "" {
			return false, newError(sqlstateSyntaxError, reason)
		}
		return false, newError(sqlstateSyntaxError,
			"this statement does not begin with a keyword this server recognizes").
			withHint("the SQL surface is SELECT, INSERT, UPDATE, DELETE, CREATE TABLE, " +
				"CREATE INDEX, transactions, savepoints, SET, RESET, SHOW, and DISCARD")

	case kindSet, kindReset:
		if err := s.prepareSetResetCommand(p, kind, text); err != nil {
			return false, err
		}
		return true, nil

	case kindShow:
		if err := s.prepareShowCommand(p, text); err != nil {
			return false, err
		}
		return true, nil

	case kindDiscard:
		if err := parseDiscardCancelable(text, s.cancelCheck); err != nil {
			return false, s.backendError(err, text)
		}
		p.tag = "DISCARD"
		return true, nil

	case kindPrepare:
		cmd, err := parseSQLPrepareCancelable(text, s.cancelCheck)
		if err != nil {
			return false, s.backendError(err, text)
		}
		p.sqlPrepare = cmd
		p.tag = "PREPARE"
		return true, nil

	case kindExecute:
		cmd, err := parseSQLExecuteCancelable(text, s.cancelCheck)
		if err != nil {
			return false, s.backendError(err, text)
		}
		p.sqlExecute = cmd
		return true, nil

	case kindDeallocate:
		name, all, err := parseDeallocateCancelable(text, s.cancelCheck)
		if err != nil {
			return false, s.backendError(err, text)
		}
		p.deallocateName, p.deallocateAll = name, all
		p.tag = "DEALLOCATE"
		if all {
			p.tag = "DEALLOCATE ALL"
		}
		return true, nil

	case kindDeclare, kindFetch, kindMove, kindClose:
		if err := s.prepareCursorCommand(p, kind, text, declaredOIDs); err != nil {
			return false, err
		}
		return true, nil

	case kindCopy:
		cmd, err := parseCopyCommand(text)
		if err != nil {
			return false, err
		}
		p.copy = cmd
		return true, nil

	case kindListen, kindUnlisten, kindNotify:
		if err := s.prepareNotifyCommand(p, kind, text); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (s *session) prepareSetResetCommand(p *prepared, kind statementKind, text string) error {
	var (
		cmd setCommand
		err error
	)
	if kind == kindSet {
		cmd, err = parseSetCancelable(text, s.cancelCheck)
	} else {
		cmd, err = parseResetCancelable(text, s.cancelCheck)
	}
	if err != nil {
		return s.backendError(err, text)
	}
	if converted, ok, err := transactionParameterSet(cmd); err != nil {
		return s.backendError(err, text)
	} else if ok {
		cmd = converted
	}
	if !cmd.all && cmd.transaction == nil {
		if _, err := resolveSettable(cmd.name); err != nil {
			return err
		}
	}
	p.set, p.tag = cmd, "SET"
	if kind == kindReset {
		p.tag = "RESET"
	}
	return nil
}

func (s *session) prepareShowCommand(p *prepared, text string) error {
	name, err := parseShowCancelable(text, s.cancelCheck)
	if err != nil {
		return s.backendError(err, text)
	}
	if setting, err := resolveSetting(name); err == nil && setting.class == settingCustom {
		// A placeholder's value, and whether it exists at all, is read
		// when the statement executes: a SET earlier in the same batch
		// or before Execute may define it.
		p.showTransaction = setting.name
		p.fixed = &fixedResult{cols: textCols(setting.name), tag: "SHOW"}
		p.cols, p.tag = p.fixed.cols, p.fixed.tag
		return nil
	}
	fixed, err := s.showResult(name)
	if err != nil {
		return err
	}
	p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
	if isTransactionShowParameter(name) {
		p.showTransaction = asciiLowerIfUpper(name)
	}
	return nil
}

func (s *session) prepareCursorCommand(p *prepared, kind statementKind, text string, declaredOIDs []int32) error {
	switch kind {
	case kindDeclare:
		return s.prepareDeclareCommand(p, text, declaredOIDs)
	case kindFetch:
		return s.prepareFetchCommand(p, text)
	case kindMove:
		cmd, err := parseFetchOrMoveCancelable(text, true, s.cancelCheck)
		if err != nil {
			return s.backendError(err, text)
		}
		p.cursor = cmd
		return nil
	default:
		cmd, err := parseCloseCancelable(text, s.cancelCheck)
		if err != nil {
			return s.backendError(err, text)
		}
		p.cursor, p.tag = cmd, "CLOSE CURSOR"
		return nil
	}
}

func (s *session) prepareDeclareCommand(p *prepared, text string, declaredOIDs []int32) error {
	cmd, err := parseDeclareCancelable(text, s.cancelCheck)
	if err != nil {
		return s.backendError(err, text)
	}
	inner, err := s.prepare("", cmd.query, declaredOIDs)
	if err != nil {
		return err
	}
	if inner.fixed == nil && (inner.runtime == nil || !inner.runtime.ReturnsRows()) {
		inner.release()
		return newError(sqlstateSyntaxError, "DECLARE CURSOR query must return rows")
	}
	cmd.inner = inner
	p.cursor = cmd
	p.tag = "DECLARE CURSOR"
	p.paramOrder = inner.paramOrder
	p.wireParams = inner.wireParams
	p.paramKinds = inner.paramKinds
	p.paramTypes = inner.paramTypes
	p.paramTypePositions = inner.paramTypePositions
	p.paramPositions = inner.paramPositions
	p.colParamOIDs = inner.colParamOIDs
	p.dmlValueParams = inner.dmlValueParams
	return nil
}

func (s *session) prepareFetchCommand(p *prepared, text string) error {
	cmd, err := parseFetchOrMoveCancelable(text, false, s.cancelCheck)
	if err != nil {
		return s.backendError(err, text)
	}
	if cur := s.getHoldCursor(cmd.name); cur != nil {
		cmd.binary = cur.binary
		p.cursor = cmd
		p.cols = cur.cols
		return nil
	}
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		if rt, rtErr := s.sql.Prepare(s.operationContext(), text); rtErr == nil {
			p.runtime = rt
			if rt.ReturnsRows() {
				p.cols = columnsFor(nil, rt.Columns(), rt.AppendSchema(nil))
			}
			return nil
		} else if pg := s.backendError(rtErr, text); pg != nil {
			if pg.code == sqlstateInvalidCursorName {
				return newError(sqlstateInvalidCursorName,
					fmt.Sprintf("cursor %q does not exist", cmd.name))
			}
			return pg
		}
	}
	p.cursor = cmd
	return nil
}

func (s *session) prepareNotifyCommand(p *prepared, kind statementKind, text string) error {
	var (
		cmd *notifyCommand
		err error
	)
	switch kind {
	case kindListen:
		cmd, err = parseListenCancelable(text, s.cancelCheck)
		p.tag = "LISTEN"
	case kindUnlisten:
		cmd, err = parseUnlistenCancelable(text, s.cancelCheck)
		p.tag = "UNLISTEN"
	default:
		cmd, err = parseNotifyCancelable(text, s.cancelCheck)
		p.tag = "NOTIFY"
	}
	if err != nil {
		return s.backendError(err, text)
	}
	p.notify = cmd
	return nil
}

func (s *session) prepareSelectShim(p *prepared, text string) (bool, error) {
	setTextParams := func(n int) {
		p.wireParams = n
		if n > 0 {
			p.paramTypes = make([]sqldriver.ParamType, n)
			for i := range p.paramTypes {
				p.paramTypes[i] = sqldriver.ParamTypeText
			}
		}
	}
	if pgCmd, wireParams, ok, err := parsePGNotifySelectCancelable(text, s.cancelCheck); err != nil {
		return false, s.backendError(err, text)
	} else if ok {
		p.kind, p.pgNotify, p.tag = kindPGNotify, pgCmd, "SELECT 1"
		setTextParams(wireParams)
		p.cols = []column{{name: pgCmd.alias, typ: typeVoid}}
		return true, nil
	}
	if calls, wireParams, ok, err := parseSettingSelectMode(text, s.cancelCheck, s.hasSettingHook()); err != nil {
		return false, s.backendError(err, text)
	} else if ok {
		p.kind, p.settingCalls, p.tag = kindSettingSelect, calls, "SELECT 1"
		setTextParams(wireParams)
		p.cols = make([]column, len(calls))
		for i, call := range calls {
			p.cols[i] = column{name: call.alias, typ: typeText}
		}
		return true, nil
	}
	if fixed, ok, err := parsePGInputErrorInfoCancelable(text, s.cancelCheck); err != nil {
		return false, s.backendError(err, text)
	} else if ok {
		p.fixed, p.cols, p.tag = &fixed, fixed.cols, fixed.tag
		return true, nil
	}
	if fixed, ok, err := parseFloatSendCancelable(text, s.cancelCheck); err != nil {
		return false, s.backendError(err, text)
	} else if ok {
		p.fixed, p.cols, p.tag = &fixed, fixed.cols, fixed.tag
		return true, nil
	}
	if fixed, ok, err := s.preparedStatementsInTxShim(text, s.cancelCheck); err != nil {
		return false, asPGErrorIn(err, text)
	} else if ok {
		p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
		return true, nil
	}
	shim := shimFunctions{
		session:     s,
		database:    s.database,
		user:        s.user,
		currentUser: s.currentUser,
		pid:         s.pid,
		server:      s.server,
	}
	fixed, ok, err := shim.parseFixedSelectCancelable(text, s.cancelCheck)
	if err != nil {
		return false, s.backendError(err, text)
	}
	if ok {
		p.fixed, p.cols, p.tag = &fixed, fixed.cols, fixed.tag
		return true, nil
	}
	return false, nil
}

func (s *session) publishedCatalogEpoch() uint64 {
	if s == nil || s.server == nil || s.server.wireMeta == nil || s.sql == nil {
		return 0
	}
	ep, ok := s.sql.(BackendPublishedCatalogEpoch)
	if !ok {
		return 0
	}
	return ep.PublishedCatalogEpoch()
}

func (s *session) prepareRuntimeStmt(p *prepared, text string, declaredOIDs []int32) (*prepared, error) {
	pubEpoch := s.publishedCatalogEpoch()
	if pubEpoch != 0 && s.sql.State() == sqldriver.SessionIdle {
		if meta := s.server.wireMeta.get(s.database, pubEpoch, s.typedResults, false, text, declaredOIDs); meta != nil {
			parameterTypes := declaredOccurrenceTypes(declaredOIDs, meta.paramOrder)
			var runtime BackendStatement
			var err error
			if typed, ok := s.sql.(BackendSessionParameterPreparer); ok && len(parameterTypes) != 0 {
				runtime, err = typed.PrepareWithParameterTypes(s.operationContext(), meta.lowered, parameterTypes)
			} else {
				runtime, err = s.sql.Prepare(s.operationContext(), meta.lowered)
			}
			if err == nil {
				p.runtime = runtime
				p.configureDirectWrites()
				meta.applyTo(p)
				if meta.sharedPoint == nil {
					if prov, ok := runtime.(BackendSharedPointProvider); ok {
						p.sharedPoint = prov.SharedPointPlan()
					}
				}
				if len(p.directColOIDs) != 0 {
					p.configureDirectReads()
				}
				return p, nil
			}
		}
	}
	// Numbered parameters are rewritten to this dialect's '?' before the parser
	// ever sees them; see command_scanner.go for why that happens here rather
	// than in the parser. The rewrite preserves byte offsets, so the error
	// reported below still points at the byte the client wrote.
	var (
		lowered string
		order   []int
		highest int
		err     error
	)
	sc := newScanner(text, s.cancelCheck)
	if eqFoldASCIIUpper(sc.word(), "PREPARE") {
		// Keep $1..$n intact for the inner statement compiled by sql/driver.
		lowered = text
	} else {
		lowered, order, highest, err = rewriteNumberedParameters(
			text, s.cancelCheck,
		)
		if err != nil {
			return nil, s.backendError(err, text)
		}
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
	if fixed, ok := s.tryDoNotice(text); ok {
		p.fixed, p.cols, p.tag = fixed, fixed.cols, fixed.tag
		return p, nil
	}
	var runtime BackendStatement
	if s.sql.State() == sqldriver.SessionInTransaction && s.hasVirtualStatsHook() && hasVirtualStatRef(lowered) {
		runtime, err = s.prepareVirtualStats(s.operationContext(), lowered, parameterTypes)
		if err != nil {
			return nil, s.backendError(err, text)
		}
	} else if typed, ok := s.sql.(BackendSessionParameterPreparer); ok &&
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
		if s.sql.State() == sqldriver.SessionIdle && s.hasVirtualStatsHook() && hasVirtualStatRef(lowered) {
			if vsRuntime, vsErr := s.prepareVirtualStats(s.operationContext(), lowered, parameterTypes); vsErr == nil {
				runtime = vsRuntime
				err = nil
			} else {
				return nil, s.backendError(vsErr, text)
			}
		} else {
			return nil, s.backendError(err, text)
		}
	}
	p.runtime = runtime
	p.configureDirectWrites()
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
	if err := p.configureRuntimeParams(); err != nil {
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
		if len(p.directColOIDs) != 0 {
			p.configureDirectReads()
			switch {
			case order == nil:
				p.directSeqParamCount = -1
			case len(order) == 1 && order[0] == 1:
				p.directSeqParamCount = 1
			case len(order) == 2 && order[0] == 1 && order[1] == 2:
				p.directSeqParamCount = 2
			}
		}
	}
	if ep, ok := s.sql.(BackendCatalogEpoch); ok {
		p.catalogEpoch = ep.CatalogEpoch()
	}
	if pubEpoch != 0 && p.runtime != nil && s.publishedCatalogEpoch() == pubEpoch &&
		len(declaredOIDs) <= p.wireParams {
		if reuser, ok := p.runtime.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
			prevOIDs := p.paramOIDs
			p.paramOIDs = declaredOIDs
			if p.validateDeclaredParamOIDs() == nil {
				meta := newSharedWireMeta(p, pubEpoch, false, nil)
				p.sharedMeta = meta
				p.sharedPoint = meta.sharedPoint
				s.server.wireMeta.put(s.database, pubEpoch, s.typedResults, false, text, declaredOIDs, meta)
			}
			p.paramOIDs = prevOIDs
		}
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

func (p *prepared) configureRuntimeParams() error {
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
				if err := p.configureRuntimeParamType(typer, positioner, hasTypePositions, occurrence, wire); err != nil {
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

func (p *prepared) configureRuntimeParamType(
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
