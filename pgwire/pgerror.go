package pgwire

import (
	"context"
	"errors"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/sqlfunc"
	"github.com/thesyncim/vibekit/resourceguard"
	"github.com/thesyncim/vibekit/serviceerrors"
	"github.com/thesyncim/vibekit/settings"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"unicode/utf8"
)

// Errors and PostgreSQL SQLSTATE codes. FeatureNotSupportedError maps to 0A000
// (non-retryable dialect refusal); ParseError remains 42601 with a 1-based char position.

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
	sqlstateInvalidSavepointSpecification  = "3B001"
	sqlstateActiveSQLTransaction           = "25001"
	sqlstateReadOnlyTransaction            = "25006"
	sqlstateInvalidName                    = "42602"
	sqlstateCantChangeRuntimeParam         = "55P02"
	sqlstateNullValueNotAllowed            = "22004"
)

// pgError is one ErrorResponse: SQLSTATE, message, optional detail fields,
// and the original cause for in-process errors.Is/errors.As matching.
type pgError struct {
	severity   string // "ERROR" (session survives) or "FATAL" (ends session)
	code       string
	message    string
	detail     string
	hint       string
	where      string
	schema     string
	table      string
	column     string
	constraint string
	cause      error // retained only on error path; not serialized
	position   int   // 1-based UTF-8 character index, or 0 for none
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

func attachSQLHint(result *pgError, err error) *pgError {
	var hinted interface{ SQLHint() string }
	if errors.As(err, &hinted) && hinted.SQLHint() != "" {
		result.withHint(hinted.SQLHint())
	}
	return result
}

func (e *pgError) withHint(hint string) *pgError     { e.hint = hint; return e }
func (e *pgError) withDetail(detail string) *pgError { e.detail = detail; return e }
func (e *pgError) withWhere(where string) *pgError   { e.where = where; return e }

func (e *pgError) withCause(cause error) *pgError {
	if e != nil && e.cause == nil && cause != nil {
		e.cause = cause
		if !serviceerrors.ErrorTreeAcyclic(e) {
			e.cause = nil
		}
	}
	return e
}

const maxProtocolErrorTreeNodes = 1024

func invalidErrorTree() *pgError {
	return newError(sqlstateInternalError,
		"the runtime returned a cyclic or excessively deep error cause chain")
}

// classifiedProtocolError recognizes an error already classified by the protocol.
func classifiedProtocolError(err error) (*pgError, bool) {
	if err == nil {
		return nil, false
	}
	if !serviceerrors.ErrorTreeAcyclic(err) {
		return invalidErrorTree(), true
	}
	var classified *pgError
	if !errors.As(err, &classified) {
		return nil, false
	}
	return asPGErrorAcyclic(err), true
}

// errorResponse writes e as an ErrorResponse (including unlocalized 'V' severity).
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
			field(code, truncateErrorField(val))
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

// asPGError maps a SQL/executor error onto a PostgreSQL SQLSTATE.
func asPGError(err error) *pgError {
	if err == nil {
		return nil
	}
	if !serviceerrors.ErrorTreeAcyclic(err) {
		return invalidErrorTree()
	}
	return asPGErrorAcyclic(err)
}

// ErrorMapper maps a domain error to a SQLSTATE code and message.
type ErrorMapper func(error) (sqlstate, message string, ok bool)

// UnknownOutcomeCheck reports whether err is an indeterminate outcome (40003).
type UnknownOutcomeCheck func(error) bool

var (
	pgErrorHookMu        sync.Mutex
	errorMappers         atomic.Pointer[[]ErrorMapper]
	unknownOutcomeChecks atomic.Pointer[[]UnknownOutcomeCheck]
)

func registerErrorHook[T any](ptr *atomic.Pointer[[]T], fn T) {
	pgErrorHookMu.Lock()
	defer pgErrorHookMu.Unlock()
	var next []T
	if cur := ptr.Load(); cur != nil {
		next = make([]T, len(*cur)+1)
		copy(next, *cur)
		next[len(*cur)] = fn
	} else {
		next = []T{fn}
	}
	ptr.Store(&next)
}

// RegisterErrorMapper installs a thread-safe SQLSTATE classification hook.
func RegisterErrorMapper(fn func(error) (sqlstate, message string, ok bool)) {
	if fn != nil {
		registerErrorHook(&errorMappers, ErrorMapper(fn))
	}
}

// RegisterUnknownOutcomeCheck installs a thread-safe predicate for 40003 errors.
func RegisterUnknownOutcomeCheck(fn func(error) bool) {
	if fn != nil {
		registerErrorHook(&unknownOutcomeChecks, UnknownOutcomeCheck(fn))
	}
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
	// Preserve pointer identity for already-classified pgErrors.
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
		result := attachSQLHint(newError(diagnostic.SQLState(), err.Error()), err)
		var detailed interface{ SQLDetail() string }
		if errors.As(err, &detailed) && detailed.SQLDetail() != "" {
			result.withDetail(detailed.SQLDetail())
		}
		return result.withCause(err)
	}
	// Keep the complete original chain on the cold error path so sibling causes stay reachable.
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
		return attachSQLHint(newError(sqlstateWrongObjectType, err.Error()), err)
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
