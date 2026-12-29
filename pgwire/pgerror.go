package pgwire

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unicode/utf8"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// Errors, and the SQLSTATE codes clients branch on.
//
// A client does not read our prose. Every real driver exposes the five-character
// SQLSTATE and applications switch on it, so an ErrorResponse carrying a
// plausible-looking message and a wrong code is worse than one carrying no
// message at all: the application takes the wrong branch and never sees the
// text. The codes below are therefore chosen to mean what the PostgreSQL
// appendix says they mean, and each is used in exactly one situation.
//
// The important one is the boundary between 42601 and 0A000. A statement this
// dialect refuses is not the same kind of event as admitted SQL it cannot
// parse, and the difference a client cares about is retryability: 0A000 says
// "this server will never run this feature", while 42601 says "this admitted
// statement text is wrong". SELECT, stored-row mutations, bounded catalog DDL,
// and unsupported leading SQL kinds all reach the shared front end. Its typed
// FeatureNotSupportedError maps to 0A000 with the same reason database/sql
// returns; ordinary ParseError remains 42601 with a source
// position. SQLSTATEs never depend on matching another package's prose.

// SQLSTATE codes this server emits. The names are the PostgreSQL condition
// names so a reader can find each one in the protocol appendix.
const (
	sqlstateSyntaxError                    = "42601"
	sqlstateInsufficientPrivilege          = "42501"
	sqlstateUndefinedTable                 = "42P01"
	sqlstateDuplicateTable                 = "42P07"
	sqlstateDuplicateObject                = "42710"
	sqlstateUndefinedObject                = "42704"
	sqlstateUndefinedColumn                = "42703"
	sqlstateAmbiguousColumn                = "42702"
	sqlstateAmbiguousAlias                 = "42P09"
	sqlstateAmbiguousParameter             = "42P08"
	sqlstateDuplicateAlias                 = "42712"
	sqlstateDuplicateColumn                = "42701"
	sqlstateNameTooLong                    = "42622"
	sqlstateDependentObjectsStillExist     = "2BP01"
	sqlstateInvalidColumnReference         = "42P10"
	sqlstateInvalidTableDefinition         = "42P16"
	sqlstateWrongObjectType                = "42809"
	sqlstateDatatypeMismatch               = "42804"
	sqlstateCannotCoerce                   = "42846"
	sqlstateUndefinedFunction              = "42883"
	sqlstateInvalidObjectDefinition        = "42P17"
	sqlstateFeatureNotSupported            = "0A000"
	sqlstateProtocolViolation              = "08P01"
	sqlstateInvalidPassword                = "28P01"
	sqlstateInvalidAuthorization           = "28000"
	sqlstateInvalidStatementName           = "26000"
	sqlstateInvalidCursorName              = "34000"
	sqlstateDuplicateStatement             = "42P05"
	sqlstateDuplicateCursor                = "42P03"
	sqlstateCharacterNotInRepertoire       = "22021"
	sqlstateDivisionByZero                 = "22012"
	sqlstateNumericValueOutOfRange         = "22003"
	sqlstateSequenceGeneratorLimitExceeded = "2200H"
	sqlstateGeneratedAlways                = "428C9"
	sqlstateInvalidTextRepresentation      = "22P02"
	sqlstateInvalidBinaryRepresentation    = "22P03"
	sqlstateInvalidParameterValue          = "22023"
	sqlstateCardinalityViolation           = "21000"
	sqlstateProgramLimitExceeded           = "54000"
	sqlstateStatementTooComplex            = "54001"
	sqlstateObjectNotInPrereqState         = "55000"
	sqlstateInternalError                  = "XX000"
	sqlstateTooManyConnections             = "53300"
	sqlstateDiskFull                       = "53100"
	sqlstateOutOfMemory                    = "53200"
	sqlstateQueryCanceled                  = "57014"
	sqlstateUniqueViolation                = "23505"
	sqlstateForeignKeyViolation            = "23503"
	sqlstateInvalidForeignKey              = "42830"
	sqlstateCheckViolation                 = "23514"
	sqlstateExclusionViolation             = "23P01"
	sqlstateNotNullViolation               = "23502"
	sqlstateSerializationFailure           = "40001"
	sqlstateStatementCompletionUnknown     = "40003"
	sqlstateNoActiveTransaction            = "25P01"
	sqlstateFailedTransaction              = "25P02"
	sqlstateIdleInTransactionTimeout       = "25P03"
	sqlstateTransactionTimeout             = "25P04"
	sqlstateIdleSessionTimeout             = "57P05"
	sqlstateCannotConnectNow               = "57P03"
	sqlstateInvalidSavepointSpecification  = "3B001"
	sqlstateActiveSQLTransaction           = "25001"
	sqlstateReadOnlyTransaction            = "25006"
	sqlstateInvalidName                    = "42602"
	sqlstateCantChangeRuntimeParam         = "55P02"
	sqlstateNullValueNotAllowed            = "22004"
)

// A pgError is one ErrorResponse: a SQLSTATE, a message, and the optional
// fields that make it actionable.
type pgError struct {
	// severity is "ERROR" for a failure the session survives and "FATAL" for
	// one that ends it. The distinction is not cosmetic: a client that reads
	// FATAL stops waiting for ReadyForQuery, and a client that reads ERROR
	// waits for it. Sending the wrong one hangs the client.
	severity   string
	code       string
	message    string
	detail     string
	hint       string
	where      string
	schema     string
	table      string
	column     string
	constraint string
	// cause retains the typed runtime error behind a protocol classification.
	// ErrorResponse serialization deliberately exposes only the fields above,
	// while in-process adapters and tests can still use errors.Is/errors.As to
	// distinguish an unknown commit outcome and its underlying device failure.
	// It is populated only on the error path and is never retained by a session.
	cause error
	// position is a 1-based character index into the statement text, or zero
	// for none. Characters, not bytes: the protocol counts characters and a
	// JSON key is arbitrary UTF-8, so a byte offset would point at the wrong
	// place in exactly the statements where pointing accurately matters most.
	position int
}

func (e *pgError) Error() string { return "pgwire: " + e.code + ": " + e.message }

// Unwrap preserves the typed SQL/storage error after SQLSTATE classification.
// In particular, a post-append durability failure continues to match both
// durable.ErrCommitOutcomeUnknown and its root cause.
func (e *pgError) Unwrap() error { return e.cause }

// errorf builds an ERROR-severity failure.
func newError(code, message string) *pgError {
	return &pgError{severity: "ERROR", code: code, message: message}
}

// fatal builds a FATAL-severity failure, which ends the session.
func fatal(code, message string) *pgError {
	return &pgError{severity: "FATAL", code: code, message: message}
}

func (e *pgError) withHint(hint string) *pgError     { e.hint = hint; return e }
func (e *pgError) withDetail(detail string) *pgError { e.detail = detail; return e }
func (e *pgError) withWhere(where string) *pgError   { e.where = where; return e }

func (e *pgError) withCause(cause error) *pgError {
	if e != nil && e.cause == nil && cause != nil {
		e.cause = cause
		// Keep every pgError safe for the standard errors.Is/errors.As walkers.
		// Those walkers intentionally do not detect cycles; retaining a cause
		// graph which reaches e again would make later classification hang.
		if !errorTreeAcyclic(e) {
			e.cause = nil
		}
	}
	return e
}

const maxProtocolErrorTreeNodes = 1024

// errorTreeAcyclic validates the Unwrap graph before this package calls the
// standard errors.Is/errors.As helpers or retains it behind a pgError. The Go
// helpers deliberately trust error implementations and do not detect cycles.
// Runtime/storage errors are small trees, so the bound also fails closed on a
// hostile or accidentally unbounded custom wrapper without constraining any
// legitimate chain.
type errorHeader struct {
	typ  uintptr
	data uintptr
}

func errorNodeID(e error) errorHeader {
	return *(*errorHeader)(unsafe.Pointer(&e))
}

func errorTreeAcyclic(root error) bool {
	if root == nil {
		return true
	}
	defer runtime.KeepAlive(root)
	// Fast path: walk linear single-unwrap chains up to 16 nodes with zero
	// heap allocations. Fall back to the full DFS on any errors.Join fan-out
	// or deeper chain. Comparing the 2-word interface header identifies cycles
	// without reflect and never panics on uncomparable error types.
	const inlineCap = 16
	var seen [inlineCap]errorHeader
	seenN := 0
	cur := root
	linear := true
	for cur != nil {
		id := errorNodeID(cur)
		for i := 0; i < seenN; i++ {
			if seen[i] == id {
				return false
			}
		}
		if seenN >= inlineCap {
			linear = false
			break
		}
		seen[seenN] = id
		seenN++
		if _, isMulti := cur.(interface{ Unwrap() []error }); isMulti {
			linear = false
			break
		}
		u, ok := cur.(interface{ Unwrap() error })
		if !ok {
			return true
		}
		next := u.Unwrap()
		if next == nil {
			return true
		}
		cur = next
	}
	if linear {
		return true
	}

	type frame struct {
		err  error
		exit bool
	}
	type errorStateEntry struct {
		id errorHeader
		st uint8
	}
	const hashInitCap = inlineCap * 4
	var stackBuf [inlineCap]frame
	stack := append(stackBuf[:0], frame{err: root})
	// State 1 is on the active DFS path; state 2 is fully visited. Keeping the
	// two states distinguishes a real cycle from a shared errors.Join subtree.
	var inlineState [inlineCap]errorStateEntry
	inlineN := 0
	var state []errorStateEntry
	stateUsed := 0
	probe := func(table []errorStateEntry, id errorHeader) int {
		mask := len(table) - 1
		idx := int(pgMix64(uint64(id.typ)^pgMix64(uint64(id.data)))) & mask
		for table[idx].st != 0 && table[idx].id != id {
			idx = (idx + 1) & mask
		}
		return idx
	}
	putSlot := func(table []errorStateEntry, id errorHeader, st uint8) bool {
		idx := probe(table, id)
		isNew := table[idx].st == 0
		table[idx] = errorStateEntry{id: id, st: st}
		return isNew
	}
	getState := func(id errorHeader) uint8 {
		if state != nil {
			return state[probe(state, id)].st
		}
		for i := range inlineN {
			if inlineState[i].id == id {
				return inlineState[i].st
			}
		}
		return 0
	}
	setState := func(id errorHeader, st uint8) {
		if state == nil {
			for i := range inlineN {
				if inlineState[i].id == id {
					inlineState[i].st = st
					return
				}
			}
			if inlineN < inlineCap {
				inlineState[inlineN] = errorStateEntry{id: id, st: st}
				inlineN++
				return
			}
			state = make([]errorStateEntry, hashInitCap)
			for i := range inlineN {
				if putSlot(state, inlineState[i].id, inlineState[i].st) {
					stateUsed++
				}
			}
		} else if (stateUsed+1)*4 >= len(state)*3 {
			grown := make([]errorStateEntry, len(state)*2)
			for _, e := range state {
				if e.st != 0 {
					putSlot(grown, e.id, e.st)
				}
			}
			state = grown
		}
		if putSlot(state, id, st) {
			stateUsed++
		}
	}
	visited := 0
	for len(stack) != 0 {
		last := len(stack) - 1
		current := stack[last]
		stack = stack[:last]
		if current.err == nil {
			continue
		}

		id := errorNodeID(current.err)
		if current.exit {
			setState(id, 2)
			continue
		}
		switch getState(id) {
		case 1:
			return false
		case 2:
			continue
		}
		setState(id, 1)
		visited++
		if visited > maxProtocolErrorTreeNodes {
			return false
		}
		stack = append(stack, frame{err: current.err, exit: true})

		switch unwrapped := current.err.(type) {
		case interface{ Unwrap() []error }:
			children := unwrapped.Unwrap()
			if len(children) > maxProtocolErrorTreeNodes-visited ||
				len(stack) > maxProtocolErrorTreeNodes-len(children) {
				return false
			}
			for i := len(children) - 1; i >= 0; i-- {
				stack = append(stack, frame{err: children[i]})
			}
		case interface{ Unwrap() error }:
			if next := unwrapped.Unwrap(); next != nil {
				if len(stack) >= maxProtocolErrorTreeNodes {
					return false
				}
				stack = append(stack, frame{err: next})
			}
		}
	}
	return true
}

func invalidErrorTree() *pgError {
	return newError(sqlstateInternalError,
		"the runtime returned a cyclic or excessively deep error cause chain")
}

// classifiedProtocolError recognizes an error already classified by the
// protocol while still applying cycle safety and authoritative outer
// classifications such as statement_completion_unknown. The boolean is false
// for transport/runtime errors that have not crossed a SQLSTATE mapping
// boundary.
func classifiedProtocolError(err error) (*pgError, bool) {
	if err == nil {
		return nil, false
	}
	if !errorTreeAcyclic(err) {
		return invalidErrorTree(), true
	}
	var classified *pgError
	if !errors.As(err, &classified) {
		return nil, false
	}
	return asPGErrorAcyclic(err), true
}

// errorResponse writes e as an ErrorResponse.
//
// The 'V' field repeats the severity unlocalized. It was added in protocol 3.0
// precisely so a client would not have to parse a translated 'S', and a server
// that omits it forces every client to do the thing the field exists to
// prevent.
func (w *writer) errorResponse(e *pgError) {
	if e.severity == "FATAL" {
		w.fatalSent = true
	}
	w.begin(msgErrorResponse)
	field := func(code byte, val string) {
		if val != "" {
			w.byte(code)
			w.str(val)
		}
	}
	optField := func(code byte, val string) {
		if val != "" {
			w.byte(code)
			w.str(truncateErrorField(val))
		}
	}
	field('S', e.severity)
	field('V', e.severity)
	field('C', e.code)
	optField('M', e.message)
	optField('D', e.detail)
	optField('H', e.hint)
	optField('W', e.where)
	if e.position > 0 {
		field('P', strconv.Itoa(e.position))
	}
	optField('s', e.schema)
	optField('t', e.table)
	optField('c', e.column)
	optField('n', e.constraint)
	w.byte(0)
	w.end()
}

// truncateErrorField bounds diagnostic output while preserving valid UTF-8.
// The caller's message may contain a quoted token derived from a maximal SQL
// input; a client needs the reason and position, not megabytes of echoed text.
func truncateErrorField(text string) string {
	if len(text) <= maxErrorFieldBytes {
		return text
	}
	const suffix = "..."
	end := maxErrorFieldBytes - len(suffix)
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end] + suffix
}

// asPGError maps an error from the SQL front end or the executor onto a
// SQLSTATE.
//
// A *sqlast.ParseError is the interesting case and the only one with a
// position. Its Pos is a byte offset, and the protocol's P field is a 1-based
// character index, so the conversion counts runes rather than adding one — the
// two agree for ASCII and disagree for exactly the statements that name a
// non-ASCII JSON key.
func asPGError(err error) *pgError {
	if err == nil {
		return nil
	}
	if !errorTreeAcyclic(err) {
		return invalidErrorTree()
	}
	return asPGErrorAcyclic(err)
}

// ErrorMapper maps a domain-specific error into a PostgreSQL SQLSTATE code and
// message. Returning ok == false leaves classification to the remaining rules.
type ErrorMapper func(error) (sqlstate, message string, ok bool)

// UnknownOutcomeCheck reports whether err represents an indeterminate commit
// or mutation outcome that must map to SQLSTATE 40003.
type UnknownOutcomeCheck func(error) bool

var (
	pgErrorHookMu        sync.Mutex
	errorMappers         atomic.Pointer[[]ErrorMapper]
	unknownOutcomeChecks atomic.Pointer[[]UnknownOutcomeCheck]
)

// RegisterErrorMapper installs a thread-safe error classification hook used
// by pgwire to map domain-package errors to SQLSTATE codes without importing
// those packages.
func RegisterErrorMapper(fn func(error) (sqlstate, message string, ok bool)) {
	if fn == nil {
		return
	}
	pgErrorHookMu.Lock()
	defer pgErrorHookMu.Unlock()
	var next []ErrorMapper
	if cur := errorMappers.Load(); cur != nil {
		next = make([]ErrorMapper, len(*cur)+1)
		copy(next, *cur)
		next[len(*cur)] = fn
	} else {
		next = []ErrorMapper{fn}
	}
	errorMappers.Store(&next)
}

// RegisterUnknownOutcomeCheck installs a thread-safe predicate identifying
// indeterminate outcome errors that must map to SQLSTATE 40003
// (statement_completion_unknown).
func RegisterUnknownOutcomeCheck(fn func(error) bool) {
	if fn == nil {
		return
	}
	pgErrorHookMu.Lock()
	defer pgErrorHookMu.Unlock()
	var next []UnknownOutcomeCheck
	if cur := unknownOutcomeChecks.Load(); cur != nil {
		next = make([]UnknownOutcomeCheck, len(*cur)+1)
		copy(next, *cur)
		next[len(*cur)] = fn
	} else {
		next = []UnknownOutcomeCheck{fn}
	}
	unknownOutcomeChecks.Store(&next)
}

func isUnknownOutcomeError(err error) bool {
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return true
	}
	if checks := unknownOutcomeChecks.Load(); checks != nil {
		for _, fn := range *checks {
			if fn(err) {
				return true
			}
		}
	}
	return false
}

func mapRegisteredError(err error) *pgError {
	mappers := errorMappers.Load()
	if mappers == nil {
		return nil
	}
	for _, fn := range *mappers {
		if code, msg, ok := fn(err); ok {
			if !validSQLState(code) {
				continue
			}
			if msg == "" {
				msg = err.Error()
			}
			return newError(code, msg)
		}
	}
	return nil
}

func asPGErrorAcyclic(err error) (mapped *pgError) {
	// A direct pgError is already the protocol's authoritative classification.
	// Preserve pointer identity: callers may have added position/hint fields and
	// no outer runtime wrapper exists from which to infer a competing outcome.
	if direct, ok := err.(*pgError); ok {
		return direct
	}
	// Unknown completion changes the client's safe retry decision and therefore
	// dominates cancellation and every ordinary runtime or protocol
	// classification in the same error tree. Checking it before an existing
	// nested *pgError is essential: errors.Join(queryCanceled(), unknownOutcome)
	// must never invite the client to assume that no publication occurred.
	if isUnknownOutcomeError(err) {
		return newError(sqlstateStatementCompletionUnknown, err.Error()).
			withCause(err)
	}
	var already *pgError
	if errors.As(err, &already) {
		// Preserve an existing, more-specific SQLSTATE while retaining an outer
		// wrapper or errors.Join sibling. Pointing already.cause back at err
		// would create an unwrap cycle because err itself contains already, so
		// classify with a shallow copy whose cause is the complete outer chain.
		clone := *already
		clone.cause = nil
		clone.withCause(err)
		return &clone
	}
	var intRangeAST *sqlast.IntegerRangeError
	if errors.As(err, &intRangeAST) {
		return newError(sqlstateNumericValueOutOfRange, intRangeAST.Msg).withCause(err)
	}
	var diagnostic interface{ SQLState() string }
	if errors.As(err, &diagnostic) && validSQLState(diagnostic.SQLState()) {
		result := newError(diagnostic.SQLState(), err.Error())
		var hinted interface{ SQLHint() string }
		if errors.As(err, &hinted) && hinted.SQLHint() != "" {
			result.withHint(hinted.SQLHint())
		}
		var detailed interface{ SQLDetail() string }
		if errors.As(err, &detailed) && detailed.SQLDetail() != "" {
			result.withDetail(detailed.SQLDetail())
		}
		return result.withCause(err)
	}
	// SQLSTATE is an additional protocol classification, not a replacement for
	// the typed runtime failure. Keeping the complete original chain also means
	// a joined, more-specific error selected below does not discard sibling
	// causes. This defer runs only on the cold error path.
	defer func() { mapped.withCause(err) }()
	if spill := (*query.SpillBudgetError)(nil); errors.As(err, &spill) {
		// The live spill quota is temp_file_limit: PostgreSQL's code and text.
		def, _ := settings.Lookup(settings.TempFileLimit)
		return asPGError(&settings.LimitError{What: "temporary file size", Setting: def.Name,
			Limit: def.FormatInt(spill.Limit / 1024)})
	}
	if code, ok := matchSQLState(err, sqlstateExactMappings); ok {
		return newError(code, err.Error())
	}
	if pe := matchSQLASTError(err, true); pe != nil {
		return pe
	}
	var integerRange *query.ScalarIntegerRangeError
	switch {
	case errors.Is(err, resourceguard.ErrMemoryWatermarkExceeded):
		return newError(sqlstateOutOfMemory, err.Error())
	case errors.Is(err, resourceguard.ErrDiskWatermarkExceeded),
		errors.Is(err, syscall.ENOSPC):
		return newError(sqlstateDiskFull, err.Error())
	case errors.Is(err, query.ErrCanceled):
		return queryCanceled()
	case errors.Is(err, sqlfunc.ErrMaxRecursionDepth):
		return newError(sqlstateStatementTooComplex, "stack depth limit exceeded")
	case errors.Is(err, query.ErrScalarDivisionByZero):
		return newError(sqlstateDivisionByZero, "division by zero")
	case errors.As(err, &integerRange):
		return newError(sqlstateNumericValueOutOfRange, integerRange.Type.String()+" out of range")
	case errors.Is(err, sqldriver.ErrIdentityAlwaysViolation):
		return newError(sqlstateGeneratedAlways, err.Error()).
			withHint("Use OVERRIDING SYSTEM VALUE to override.")
	case errors.Is(err, sqldriver.ErrViewChanged):
		return newError(sqlstateFeatureNotSupported, err.Error()).
			withHint("prepare the statement again so it binds the current view definition")
	case errors.Is(err, sqldriver.ErrWrongObjectType):
		result := newError(sqlstateWrongObjectType, err.Error())
		var hinted interface{ SQLHint() string }
		if errors.As(err, &hinted) && hinted.SQLHint() != "" {
			result.withHint(hinted.SQLHint())
		}
		return result
	case store.IsNotNullViolation(err):
		return newError(sqlstateNotNullViolation, err.Error())
	}
	if code, ok := matchSQLState(err, sqlstateRuntimeMappings); ok {
		return newError(code, err.Error())
	}
	if pe := mapRegisteredError(err); pe != nil {
		return pe
	}
	if code, ok := matchSQLState(err, sqlstatePostDistributedMappings); ok {
		return newError(code, err.Error())
	}
	if pe := matchSQLASTError(err, false); pe != nil {
		return pe
	}
	var parse *sqlast.ParseError
	if errors.As(err, &parse) {
		e := newError(sqlstateSyntaxError, parse.Msg)
		e.position = 0
		return e
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return statementTimeoutCanceled()
	}
	if errors.Is(err, context.Canceled) {
		return queryCanceled()
	}
	return newError(sqlstateInternalError, err.Error())
}

func matchSQLASTError(err error, preRuntime bool) *pgError {
	if preRuntime {
		var undefCol *sqlast.UndefinedColumnError
		if errors.As(err, &undefCol) {
			return newError(sqlstateUndefinedColumn, undefCol.Msg)
		}
		var missFrom *sqlast.MissingFromEntryError
		if errors.As(err, &missFrom) {
			return newError(sqlstateUndefinedTable, missFrom.Msg)
		}
		var ambigCol *sqlast.AmbiguousColumnError
		if errors.As(err, &ambigCol) {
			return newError(sqlstateAmbiguousColumn, ambigCol.Msg)
		}
		return nil
	}
	if errors.Is(err, sqldriver.ErrConflictTarget) {
		return newError(sqlstateInvalidColumnReference, sqldriver.ErrConflictTarget.Error())
	}
	var (
		feat     *sqlast.FeatureNotSupportedError
		invText  *sqlast.InvalidTextRepresentationError
		invParam *sqlast.InvalidParameterError
		undefTyp *sqlast.UndefinedTypeError
		coerce   *sqlast.CannotCoerceError
		undefOp  *sqlast.UndefinedOperatorError
		dupCTE   *sqlast.DuplicateCTEError
		qualAsgn *sqlast.QualifiedAssignmentTargetError
		invTbl   *sqlast.InvalidTableReferenceError
		ambAlias *sqlast.AmbiguousAliasError
		ambOut   *sqlast.AmbiguousOutputError
		invOrd   *sqlast.InvalidOrderPositionError
		cteArity *sqlast.CTEColumnAliasArityError
		qArity   *query.CTEColumnAliasArityError
	)
	switch {
	case errors.As(err, &feat):
		return newError(sqlstateFeatureNotSupported, feat.Msg)
	case errors.As(err, &invText):
		return newError(sqlstateInvalidTextRepresentation, invText.Msg)
	case errors.As(err, &invParam):
		return newError(sqlstateInvalidParameterValue, invParam.Msg)
	case errors.As(err, &undefTyp):
		return newError(sqlstateUndefinedObject, undefTyp.Msg).withHint(undefTyp.SQLHint())
	case errors.As(err, &coerce):
		return newError(sqlstateCannotCoerce, coerce.Msg)
	case errors.As(err, &undefOp):
		return newError(sqlstateUndefinedFunction, undefOp.Msg).withHint(undefOp.SQLHint())
	case errors.As(err, &dupCTE):
		return newError(sqlstateDuplicateAlias, dupCTE.Msg)
	case errors.As(err, &qualAsgn):
		return newError(sqlstateUndefinedColumn, qualAsgn.Msg).withHint(qualAsgn.SQLHint())
	case errors.As(err, &invTbl):
		return newError(sqlstateUndefinedTable, invTbl.Msg).withHint(invTbl.SQLHint())
	case errors.As(err, &ambAlias):
		return newError(sqlstateAmbiguousAlias, ambAlias.Msg)
	case errors.As(err, &ambOut):
		return newError(sqlstateAmbiguousColumn, ambOut.Msg)
	case errors.As(err, &invOrd):
		return newError(sqlstateInvalidColumnReference, invOrd.Msg)
	case errors.As(err, &cteArity):
		return newError(sqlstateInvalidColumnReference, cteArity.Msg)
	case errors.As(err, &qArity):
		return newError(sqlstateInvalidColumnReference, qArity.Error())
	}
	return nil
}

// asPGErrorIn is asPGError with the statement text available, which is what
// lets a parse error carry a position. The text is needed because the position
// is a character index and the error records a byte offset.
func extractCastBoolLiteral(src string, pos int) (string, bool) {
	if pos <= 0 || pos > len(src) {
		return "", false
	}
	// Walk backwards from ::boolean (or ::text::boolean) to find the quoted literal.
	i := pos - 1
	for i >= 0 && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
		i--
	}
	if i < 0 || src[i] != '\'' {
		// Might be '<lit>'::text::boolean — skip ::text.
		prefix := src[:i+1]
		lower := strings.ToLower(prefix)
		if strings.HasSuffix(lower, "::text") {
			i = len(prefix) - len("::text") - 1
			for i >= 0 && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
				i--
			}
		}
	}
	if i < 0 || src[i] != '\'' {
		return "", false
	}
	end := i
	i--
	for i >= 0 {
		if src[i] == '\'' {
			if i > 0 && src[i-1] == '\'' {
				i -= 2
				continue
			}
			return strings.ReplaceAll(src[i+1:end], "''", "'"), true
		}
		i--
	}
	return "", false
}

func asPGErrorIn(err error, src string) *pgError {
	if err == nil {
		return nil
	}
	if !errorTreeAcyclic(err) {
		return invalidErrorTree()
	}
	var invText *query.ScalarInvalidTextError
	if errors.As(err, &invText) && invText.Target == "BOOLEAN" {
		if lit, ok := extractCastBoolLiteral(src, invText.Pos); ok {
			return newError(sqlstateInvalidTextRepresentation,
				`invalid input syntax for type boolean: "`+lit+`"`)
		}
	}
	e := asPGErrorAcyclic(err)
	if e.code == sqlstateDivisionByZero {
		return e
	}
	if e.code == sqlstateNumericValueOutOfRange {
		var integerRange *query.ScalarIntegerRangeError
		if errors.As(err, &integerRange) {
			return e
		}
	}
	var diagnosticPosition interface{ SQLPosition() (int, bool) }
	if e.position == 0 && errors.As(err, &diagnosticPosition) {
		if position, ok := diagnosticPosition.SQLPosition(); ok {
			e.position = charPosition(src, position)
		}
	}
	var positioned interface{ Position() int }
	if e.position == 0 && errors.As(err, &positioned) {
		e.position = charPosition(src, positioned.Position())
	}
	var parse *sqlast.ParseError
	if e.position == 0 && errors.As(err, &parse) {
		e.position = charPosition(src, parse.Pos)
	}
	if e.position == 0 && (e.code == sqlstateInvalidTextRepresentation || e.code == sqlstateNumericValueOutOfRange) {
		if strings.Contains(e.message, "for type oid") {
			if pos := findSingleInsertLiteralPos(src); pos > 0 {
				e.position = pos
			}
		} else if typ, ok := singleInsertIntegerErrorType(e.message); ok {
			if lit, pos, found := extractSingleInsertLiteral(src); found {
				if e.code == sqlstateInvalidTextRepresentation {
					e.message = `invalid input syntax for type ` + typ + `: "` + lit + `"`
				} else {
					e.message = `value "` + lit + `" is out of range for type ` + typ
				}
				e.position = pos
			}
		}
	}
	return e
}

func singleInsertIntegerErrorType(msg string) (string, bool) {
	for _, typ := range [...]string{"smallint", "integer", "bigint"} {
		if strings.HasPrefix(msg, "invalid input syntax for type "+typ+" on column ") ||
			msg == typ+" out of range" {
			return typ, true
		}
	}
	return "", false
}

func extractSingleInsertLiteral(src string) (lit string, pos int, ok bool) {
	upper := strings.ToUpper(src)
	idx := strings.Index(upper, "VALUES")
	if idx < 0 {
		return "", 0, false
	}
	i := idx + len("VALUES")
	for i < len(src) && src[i] != '(' {
		i++
	}
	if i >= len(src) {
		return "", 0, false
	}
	i++
	for i < len(src) && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
		i++
	}
	if i >= len(src) || src[i] != '\'' {
		return "", 0, false
	}
	start := i
	i++
	var buf strings.Builder
	closed := false
	for i < len(src) {
		if src[i] == '\'' {
			if i+1 < len(src) && src[i+1] == '\'' {
				buf.WriteByte('\'')
				i += 2
				continue
			}
			closed = true
			i++
			break
		}
		buf.WriteByte(src[i])
		i++
	}
	if !closed {
		return "", 0, false
	}
	for i < len(src) && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
		i++
	}
	if i >= len(src) || src[i] != ')' {
		return "", 0, false
	}
	return buf.String(), charPosition(src, start), true
}

func findSingleInsertLiteralPos(src string) int {
	upper := strings.ToUpper(src)
	idx := strings.Index(upper, "VALUES")
	if idx < 0 {
		return 0
	}
	i := idx + len("VALUES")
	for i < len(src) && src[i] != '(' {
		i++
	}
	if i >= len(src) {
		return 0
	}
	i++
	for i < len(src) && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
		i++
	}
	if i >= len(src) || src[i] != '\'' {
		return 0
	}
	return charPosition(src, i)
}

type sqlstateMapping struct {
	target error
	code   string
}

func matchSQLState(err error, table []sqlstateMapping) (string, bool) {
	for _, m := range table {
		if errors.Is(err, m.target) {
			return m.code, true
		}
	}
	return "", false
}

var sqlstateExactMappings = []sqlstateMapping{
	{query.ErrResultBudget, sqlstateProgramLimitExceeded}, {query.ErrIntermediateBudget, sqlstateProgramLimitExceeded},
	{query.ErrAggregateBudget, sqlstateProgramLimitExceeded}, {query.ErrJoinPairBudget, sqlstateProgramLimitExceeded},
	{query.ErrWorkBudget, sqlstateProgramLimitExceeded}, {query.ErrSpillBudget, sqlstateProgramLimitExceeded},
	{query.ErrSQLViewExpansionLimit, sqlstateProgramLimitExceeded}, {sqldriver.ErrCatalogTooLarge, sqlstateProgramLimitExceeded},
	{sqldriver.ErrTooManyTables, sqlstateProgramLimitExceeded}, {sqldriver.ErrTooManyViews, sqlstateProgramLimitExceeded},
	{sqldriver.ErrTooManyRetiredTables, sqlstateProgramLimitExceeded}, {sqldriver.ErrTooManyStorageFiles, sqlstateProgramLimitExceeded},
	{sqldriver.ErrArgumentsTooLarge, sqlstateProgramLimitExceeded}, {sqldriver.ErrTransactionTooLarge, sqlstateProgramLimitExceeded},
	{sqldriver.ErrJoinMaterializationTooLarge, sqlstateProgramLimitExceeded}, {store.ErrTooLarge, sqlstateProgramLimitExceeded},
	{store.ErrCheckpointTooLarge, sqlstateProgramLimitExceeded}, {durable.ErrBatchTooLarge, sqlstateProgramLimitExceeded},
	{durable.ErrDocumentTooLarge, sqlstateProgramLimitExceeded}, {durable.ErrKeyTooLarge, sqlstateProgramLimitExceeded},
}

var sqlstateRuntimeMappings = []sqlstateMapping{
	{query.ErrCardinalityViolation, sqlstateCardinalityViolation}, {sqldriver.ErrMergeCardinality, sqlstateCardinalityViolation},
	{query.ErrParameterType, sqlstateDatatypeMismatch}, {query.ErrScalarType, sqlstateDatatypeMismatch},
	{query.ErrScalarNumericRange, sqlstateNumericValueOutOfRange}, {query.ErrScalarInvalidText, sqlstateInvalidTextRepresentation},
	{query.ErrUndefinedColumn, sqlstateUndefinedColumn}, {query.ErrAmbiguousColumn, sqlstateAmbiguousColumn},
	{query.ErrInvalidPattern, sqlstateInvalidParameterValue}, {query.ErrWindowArgument, sqlstateInvalidParameterValue},
	{query.ErrSetTreeArity, sqlstateSyntaxError}, {query.ErrSQLViewCycle, sqlstateInvalidObjectDefinition},
	{sqldriver.ErrNotImmutable, sqlstateInvalidObjectDefinition}, {query.ErrSQLViewColumnArity, sqlstateInvalidTableDefinition},
	{sqldriver.ErrInvalidTableDefinition, sqlstateInvalidTableDefinition}, {sqldriver.ErrTableNotFound, sqlstateUndefinedTable},
	{sqldriver.ErrViewNotFound, sqlstateUndefinedTable}, {sqldriver.ErrSequenceNotFound, sqlstateUndefinedTable},
	{sqldriver.ErrSequenceExists, sqlstateDuplicateTable}, {sqldriver.ErrSequenceExhausted, sqlstateSequenceGeneratorLimitExceeded},
	{sqldriver.ErrSequenceStateNotInitialized, sqlstateObjectNotInPrereqState}, {sqldriver.ErrSequenceValueOutOfRange, sqlstateNumericValueOutOfRange},
	{sqldriver.ErrInvalidSequenceDefinition, sqlstateInvalidParameterValue}, {sqldriver.ErrGeneratedColumnWrite, sqlstateGeneratedAlways},
	{sqldriver.ErrTooManySequences, sqlstateProgramLimitExceeded}, {sqldriver.ErrPermissionDenied, sqlstateInsufficientPrivilege},
	{sqldriver.ErrMaterializedViewNotPopulated, sqlstateObjectNotInPrereqState}, {sqldriver.ErrMaterializedViewNotFound, sqlstateUndefinedTable},
	{sqldriver.ErrMaterializedViewExists, sqlstateDuplicateTable}, {sqldriver.ErrRoleNotFound, sqlstateUndefinedObject},
	{sqldriver.ErrRoleExists, sqlstateDuplicateObject}, {sqldriver.ErrRoleCycle, sqlstateInvalidParameterValue},
	{sqldriver.ErrTooManyRoles, sqlstateProgramLimitExceeded}, {sqldriver.ErrTableExists, sqlstateDuplicateTable},
	{sqldriver.ErrViewExists, sqlstateDuplicateTable}, {sqldriver.ErrPropertyGraphExists, sqlstateDuplicateTable},
	{sqldriver.ErrPropertyGraphNotFound, sqlstateUndefinedObject}, {sqldriver.ErrTooManyPropertyGraphs, sqlstateProgramLimitExceeded},
	{sqldriver.ErrDependentObjects, sqlstateDependentObjectsStillExist}, {sqldriver.ErrColumnExists, sqlstateDuplicateColumn},
	{sqldriver.ErrDuplicateViewColumn, sqlstateDuplicateColumn}, {sqldriver.ErrIndexExists, sqlstateDuplicateObject},
	{sqldriver.ErrConstraintExists, sqlstateDuplicateObject}, {sqldriver.ErrIndexNotFound, sqlstateUndefinedObject},
	{sqldriver.ErrConstraintNotFound, sqlstateUndefinedObject}, {sqldriver.ErrIndexAmbiguous, sqlstateAmbiguousAlias},
	{sqldriver.ErrDuplicatePrimaryKey, sqlstateUniqueViolation}, {sqldriver.ErrUniqueConstraint, sqlstateUniqueViolation},
	{sqldriver.ErrForeignKeyViolation, sqlstateForeignKeyViolation}, {sqldriver.ErrInvalidForeignKey, sqlstateInvalidForeignKey},
	{store.ErrSchemaViolation, sqlstateCheckViolation}, {sqldriver.ErrCheckViolation, sqlstateCheckViolation},
	{sqldriver.ErrExclusionViolation, sqlstateExclusionViolation}, {store.ErrSchemaDefinition, sqlstateInvalidObjectDefinition},
	{store.ErrIndexDefinition, sqlstateInvalidObjectDefinition}, {sqldriver.ErrTransactionConflict, sqlstateSerializationFailure},
	{sqldriver.ErrSequenceBusy, sqlstateSerializationFailure}, {sqldriver.ErrTransactionFailed, sqlstateFailedTransaction},
	{sqldriver.ErrSavepointNotFound, sqlstateInvalidSavepointSpecification}, {sqldriver.ErrTooManySavepoints, sqlstateProgramLimitExceeded},
	{sqldriver.ErrNoTransaction, sqlstateNoActiveTransaction}, {sqldriver.ErrTransactionActive, sqlstateActiveSQLTransaction},
}

var sqlstatePostDistributedMappings = []sqlstateMapping{
	{sqldriver.ErrCursorOpen, sqlstateObjectNotInPrereqState}, {sqldriver.ErrIndexBuildInProgress, sqlstateObjectNotInPrereqState},
	{sqldriver.ErrReadOnlyTransaction, sqlstateReadOnlyTransaction}, {sqldriver.ErrDDLInTransaction, sqlstateActiveSQLTransaction},
	{sqldriver.ErrUnsupportedIsolation, sqlstateFeatureNotSupported}, {sqldriver.ErrUpdatePrimaryKey, sqlstateFeatureNotSupported},
	{sqldriver.ErrTransactionUnsupportedLane, sqlstateFeatureNotSupported},
}

// validSQLState reports whether code is a five-character ASCII SQLSTATE.
func validSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for i := range code {
		if code[i] < '0' || code[i] > '9' {
			if code[i] < 'A' || code[i] > 'Z' {
				return false
			}
		}
	}
	return true
}

// charPosition converts a byte offset into the 1-based character index the
// protocol's P field wants.
func charPosition(src string, byteOffset int) int {
	if byteOffset < 0 {
		byteOffset = 0
	}
	if byteOffset > len(src) {
		byteOffset = len(src)
	}
	return utf8.RuneCountInString(src[:byteOffset]) + 1
}
