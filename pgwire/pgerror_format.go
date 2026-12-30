package pgwire

import (
	"errors"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/serviceerrors"
	"strings"
	"unicode/utf8"
)

func matchSQLASTError(err error, preRuntime bool) *pgError {
	if pg := matchSQLASTErrorTree(err, preRuntime); pg != nil {
		return pg
	}
	if !preRuntime && errors.Is(err, sqldriver.ErrConflictTarget) {
		return newError(sqlstateInvalidColumnReference, sqldriver.ErrConflictTarget.Error())
	}
	return nil
}

func matchSQLASTErrorTree(err error, preRuntime bool) *pgError {
	for err != nil {
		if pg := matchSQLASTErrorDirect(err, preRuntime); pg != nil {
			return pg
		}
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			for _, sub := range multi.Unwrap() {
				if pg := matchSQLASTErrorTree(sub, preRuntime); pg != nil {
					return pg
				}
			}
			return nil
		}
		err = errors.Unwrap(err)
	}
	return nil
}

func matchSQLASTErrorDirect(err error, preRuntime bool) *pgError {
	if preRuntime {
		switch e := err.(type) {
		case *sqlast.UndefinedColumnError:
			return newError(sqlstateUndefinedColumn, e.Msg)
		case *sqlast.MissingFromEntryError:
			return newError(sqlstateUndefinedTable, e.Msg)
		case *sqlast.AmbiguousColumnError:
			return newError(sqlstateAmbiguousColumn, e.Msg)
		}
		return nil
	}
	switch e := err.(type) {
	case *sqlast.FeatureNotSupportedError:
		return newError(sqlstateFeatureNotSupported, e.Msg)
	case *sqlast.InvalidTextRepresentationError:
		return newError(sqlstateInvalidTextRepresentation, e.Msg)
	case *sqlast.InvalidParameterError:
		return newError(sqlstateInvalidParameterValue, e.Msg)
	case *sqlast.UndefinedTypeError:
		return newError(sqlstateUndefinedObject, e.Msg).withHint(e.SQLHint())
	case *sqlast.CannotCoerceError:
		return newError(sqlstateCannotCoerce, e.Msg)
	case *sqlast.UndefinedOperatorError:
		return newError(sqlstateUndefinedFunction, e.Msg).withHint(e.SQLHint())
	case *sqlast.DuplicateCTEError:
		return newError(sqlstateDuplicateAlias, e.Msg)
	case *sqlast.QualifiedAssignmentTargetError:
		return newError(sqlstateUndefinedColumn, e.Msg).withHint(e.SQLHint())
	case *sqlast.InvalidTableReferenceError:
		return newError(sqlstateUndefinedTable, e.Msg).withHint(e.SQLHint())
	case *sqlast.AmbiguousAliasError:
		return newError(sqlstateAmbiguousAlias, e.Msg)
	case *sqlast.AmbiguousOutputError:
		return newError(sqlstateAmbiguousColumn, e.Msg)
	case *sqlast.InvalidOrderPositionError:
		return newError(sqlstateInvalidColumnReference, e.Msg)
	case *sqlast.CTEColumnAliasArityError:
		return newError(sqlstateInvalidColumnReference, e.Msg)
	case *query.CTEColumnAliasArityError:
		return newError(sqlstateInvalidColumnReference, e.Error())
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
	if !serviceerrors.ErrorTreeAcyclic(err) {
		return invalidErrorTree()
	}
	var invText *query.ScalarInvalidTextError
	if errors.As(err, &invText) {
		if invText.Target == "BOOLEAN" {
			if lit, ok := extractCastBoolLiteral(src, invText.Pos); ok {
				return newError(sqlstateInvalidTextRepresentation,
					`invalid input syntax for type boolean: "`+lit+`"`)
			}
		}
		if invText.Target == "REAL" || invText.Target == "DOUBLE PRECISION" {
			typ := strings.ToLower(invText.Target)
			bits := 64
			if typ == "real" {
				bits = 32
			}
			if lit, pos, ok := extractLeadingLiteralCast(src, typ); ok {
				if query.FloatTextOutOfRange(lit, bits) {
					e := newError(sqlstateNumericValueOutOfRange,
						`"`+lit+`" is out of range for type `+typ)
					e.position = pos
					return e
				}
				e := newError(sqlstateInvalidTextRepresentation,
					`invalid input syntax for type `+typ+`: "`+lit+`"`)
				e.position = pos
				return e
			}
		}
	}
	var floatRange *query.ScalarFloatRangeError
	if errors.As(err, &floatRange) {
		typ := floatRange.Type.String()
		if lit, pos, ok := extractLeadingLiteralCast(src, typ); ok {
			e := newError(sqlstateNumericValueOutOfRange,
				`"`+lit+`" is out of range for type `+typ)
			e.position = pos
			return e
		}
		e := newError(sqlstateNumericValueOutOfRange, typ+" out of range").withCause(err)
		formatSingleInsertError(e, src)
		return e
	}
	e := asPGErrorAcyclic(err)
	if e.code == sqlstateDivisionByZero {
		return e
	}
	if e.code == sqlstateNumericValueOutOfRange {
		var integerRange *query.ScalarIntegerRangeError
		if errors.As(err, &integerRange) {
			if lit, pos, ok := extractLeadingLiteralCast(src, integerRange.Type.String()); ok {
				e.message = `value "` + lit + `" is out of range for type ` + integerRange.Type.String()
				e.position = pos
			}
			return e
		}
		if typ := strings.TrimSuffix(e.message, " out of range"); typ != e.message {
			if lit, pos, ok := extractLeadingLiteralCast(src, typ); ok {
				e.message = `value "` + lit + `" is out of range for type ` + typ
				e.position = pos
				return e
			}
		}
	}
	if e.message == "step size cannot equal zero" {
		e.position = 0
		return e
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
	if e.position == 0 {
		formatSingleInsertError(e, src)
	}
	return e
}

func formatSingleInsertError(e *pgError, src string) bool {
	if e.code != sqlstateInvalidTextRepresentation && e.code != sqlstateNumericValueOutOfRange && e.code != "22007" {
		return false
	}
	if strings.Contains(e.message, "for type oid") {
		if _, pos, ok := scanSingleInsertLiteral(src, false); ok && pos > 0 {
			e.position = pos
			return true
		}
		return false
	}
	typ, ok := singleInsertValueErrorType(e.message)
	if !ok {
		return false
	}
	lit, pos, found := scanSingleInsertLiteral(src, true)
	if !found {
		return false
	}
	if e.code == sqlstateInvalidTextRepresentation || e.code == "22007" {
		e.message = `invalid input syntax for type ` + typ + `: "` + lit + `"`
	} else if typ == "real" || typ == "double precision" {
		e.message = `"` + lit + `" is out of range for type ` + typ
	} else {
		e.message = `value "` + lit + `" is out of range for type ` + typ
	}
	e.position = pos
	return true
}

func singleInsertValueErrorType(msg string) (string, bool) {
	for _, typ := range [...]string{"smallint", "integer", "bigint", "real", "double precision", "uuid", "time with time zone", "time", "date"} {
		if strings.HasPrefix(msg, "invalid input syntax for type "+typ+" on column ") || msg == typ+" out of range" {
			return typ, true
		}
	}
	return "", false
}

func parseTypeCast(s *scanner) (string, bool) {
	if !s.symbol(':') || s.Pos >= len(s.Src) || s.Src[s.Pos] != ':' {
		return "", false
	}
	s.Pos++
	cast := s.word()
	if eqUpperASCII(cast, "PG_CATALOG") && s.symbol('.') {
		cast = s.word()
	}
	if eqUpperASCII(cast, "DOUBLE") {
		if !eqUpperASCII(s.word(), "PRECISION") {
			return "", false
		}
		cast = "DOUBLE PRECISION"
	}
	return cast, cast != ""
}

// extractLeadingLiteralCast recognizes `SELECT '<lit>'::<type>` so
// out-of-range/invalid literal casts report PG's value-bearing message and
// caret position without exposing arbitrary runtime CAST inputs from query.
func extractLeadingLiteralCast(src, typ string) (lit string, pos int, ok bool) {
	s := newScanner(src, nil)
	if !eqUpperASCII(s.word(), "SELECT") {
		return "", 0, false
	}
	s.skip()
	quotePos := s.Pos
	lit, ok = s.quoted()
	if !ok {
		return "", 0, false
	}
	cast, ok := parseTypeCast(&s)
	if !ok || !s.atEnd() {
		return "", 0, false
	}
	switch typ {
	case "smallint":
		ok = eqUpperASCII(cast, "INT2") || eqUpperASCII(cast, "SMALLINT")
	case "integer":
		ok = eqUpperASCII(cast, "INT4") || eqUpperASCII(cast, "INT") || eqUpperASCII(cast, "INTEGER")
	case "bigint":
		ok = eqUpperASCII(cast, "INT8") || eqUpperASCII(cast, "BIGINT")
	case "real":
		ok = eqUpperASCII(cast, "FLOAT4") || eqUpperASCII(cast, "REAL")
	case "double precision":
		ok = eqUpperASCII(cast, "FLOAT8") || eqUpperASCII(cast, "FLOAT") || eqUpperASCII(cast, "DOUBLE PRECISION")
	default:
		ok = false
	}
	if !ok {
		return "", 0, false
	}
	return lit, charPosition(src, quotePos), true
}

// reformatShapedLiteralCastError re-formats a literal cast/range or single-row
// INSERT value error from a shaped statement whose parameterized stmt.sql ($1)
// failed literal extraction, using the original simple query text while
// preserving parameter redaction for non-literal values.
func reformatShapedLiteralCastError(pg *pgError, text string) *pgError {
	if text == "" || pg == nil {
		return nil
	}
	if pg.code != sqlstateInvalidTextRepresentation && pg.code != sqlstateNumericValueOutOfRange && pg.code != "22007" {
		return nil
	}
	if pg.position == 0 && formatSingleInsertError(pg, text) {
		return pg
	}
	if pg.cause == nil {
		return nil
	}
	var invText *query.ScalarInvalidTextError
	var floatRange *query.ScalarFloatRangeError
	var intRange *query.ScalarIntegerRangeError
	if (errors.As(pg.cause, &invText) && (invText.Target == "REAL" || invText.Target == "DOUBLE PRECISION")) ||
		errors.As(pg.cause, &floatRange) ||
		errors.As(pg.cause, &intRange) {
		if reformatted := asPGErrorIn(pg.cause, text); reformatted != nil &&
			reformatted.message != pg.message {
			if reformatted.cause == nil {
				reformatted.withCause(pg.cause)
			}
			return reformatted
		}
	}
	return nil
}

func scanSingleInsertLiteral(src string, wantLit bool) (lit string, pos int, ok bool) {
	idx := strings.Index(strings.ToUpper(src), "VALUES")
	if idx < 0 {
		return "", 0, false
	}
	s := newScanner(src, nil)
	s.Pos = idx + len("VALUES")
	if !s.symbol('(') {
		return "", 0, false
	}
	s.skip()
	start := s.Pos
	if start >= len(src) || src[start] != '\'' {
		return "", 0, false
	}
	if !wantLit {
		return "", charPosition(src, start), true
	}
	lit, ok = s.quoted()
	if !ok || !s.symbol(')') {
		return "", 0, false
	}
	return lit, charPosition(src, start), true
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
		if (code[i] < '0' || code[i] > '9') && (code[i] < 'A' || code[i] > 'Z') {
			return false
		}
	}
	return true
}

// charPosition converts a byte offset into a 1-based UTF-8 character index.
func charPosition(src string, byteOffset int) int {
	return utf8.RuneCountInString(src[:min(max(byteOffset, 0), len(src))]) + 1
}
