package sql

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ParseError reports one rejected SQL statement. Every parser error is a
// *ParseError or unwraps to one, carrying byte offset Pos plus 1-based Line/Col.
type ParseError struct {
	Pos  int
	Line int
	Col  int
	Msg  string
}

func (e *ParseError) Error() string {
	return "sql: " + strconv.Itoa(e.Line) + ":" + strconv.Itoa(e.Col) +
		" (offset " + strconv.Itoa(e.Pos) + "): " + e.Msg
}

func newParseError(src string, pos int, msg string) *ParseError {
	err := parseErrorAt(src, pos, msg)
	return &err
}

func parseErrorAt(src string, pos int, msg string) ParseError {
	if pos < 0 {
		pos = 0
	} else if pos > len(src) {
		pos = len(src)
	}
	line := 1 + strings.Count(src[:pos], "\n")
	col := pos + 1
	if nl := strings.LastIndexByte(src[:pos], '\n'); nl >= 0 {
		col = pos - nl
	}
	return ParseError{Pos: pos, Line: line, Col: col, Msg: msg}
}

func (p *Parser) errAt(pos int, msg string) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	return newParseError(p.lx.src, pos, msg)
}

func (p *Parser) errfAt(pos int, format string, args ...any) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	return newParseError(p.lx.src, pos, fmt.Sprintf(format, args...))
}

func (p *Parser) errHere(msg string) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	if p.tok.kind == tokError {
		return newParseError(p.lx.src, p.tok.pos, p.tok.text)
	}
	return newParseError(p.lx.src, p.tok.pos, msg)
}

func (p *Parser) errfHere(format string, args ...any) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	if p.tok.kind == tokError {
		return newParseError(p.lx.src, p.tok.pos, p.tok.text)
	}
	return newParseError(p.lx.src, p.tok.pos, fmt.Sprintf(format, args...))
}

func quoteSQLIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quoteIdentifierIfNeeded follows PostgreSQL's quote_identifier rule.
func quoteIdentifierIfNeeded(name string) string {
	if name == "" {
		return `""`
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return quoteSQLIdentifier(name)
		}
	}
	if kw := keywordOf(name); kw != kwNone && reserved(kw) {
		return quoteSQLIdentifier(name)
	}
	return name
}

// AmbiguousAliasError reports a qualifier matching both target and EXCLUDED (42P09).
type AmbiguousAliasError struct {
	ParseError
	Name string
}

func (e *AmbiguousAliasError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newAmbiguousAliasError(src string, pos int, name string) *AmbiguousAliasError {
	return &AmbiguousAliasError{
		ParseError: parseErrorAt(src, pos, "table reference "+quoteSQLIdentifier(name)+" is ambiguous"),
		Name:       strings.Clone(name),
	}
}

// ErrAmbiguousColumn classifies an ambiguous column reference (42702).
var ErrAmbiguousColumn = errors.New("query: ambiguous column")

// AmbiguousColumnError reports a column owned by multiple relations in scope.
type AmbiguousColumnError struct {
	ParseError
	Name string
}

func (e *AmbiguousColumnError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{&e.ParseError, ErrAmbiguousColumn}
}

func newAmbiguousColumnReferenceError(src string, pos int, name string) *AmbiguousColumnError {
	return &AmbiguousColumnError{
		ParseError: parseErrorAt(src, pos, "column reference "+quoteSQLIdentifier(name)+" is ambiguous"),
		Name:       strings.Clone(name),
	}
}

// AmbiguousOutputError reports an ORDER BY name matching multiple SELECT aliases.
type AmbiguousOutputError struct {
	ParseError
	Name string
}

func (e *AmbiguousOutputError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newAmbiguousOutputError(src string, pos int, name string) *AmbiguousOutputError {
	return &AmbiguousOutputError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("ORDER BY output name %q is ambiguous; give SELECT outputs unique aliases", name)),
		Name:       strings.Clone(name),
	}
}

// CannotCoerceError reports a cast with no explicit conversion path (42846).
type CannotCoerceError struct {
	ParseError
	Source string
	Target string
}

func (e *CannotCoerceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newCannotCoerceError(src string, pos int, source, target string) *CannotCoerceError {
	return &CannotCoerceError{
		ParseError: parseErrorAt(src, pos, "cannot cast type "+source+" to "+target),
		Source:     source,
		Target:     target,
	}
}

// IntegerRangeError reports integer input out of range (22003).
type IntegerRangeError struct{ ParseError }

func (e *IntegerRangeError) Unwrap() error    { return &e.ParseError }
func (e *IntegerRangeError) SQLState() string { return "22003" }

// InvalidOrderPositionError reports an out-of-range ORDER BY ordinal.
type InvalidOrderPositionError struct {
	ParseError
	Position string
	Outputs  int
}

func (e *InvalidOrderPositionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newInvalidOrderPositionError(src string, pos int, position string, outputs int) *InvalidOrderPositionError {
	return &InvalidOrderPositionError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("ORDER BY position %s is not in the SELECT list, which has %d outputs", position, outputs)),
		Position:   strings.Clone(position),
		Outputs:    outputs,
	}
}

// InvalidParameterError reports a disallowed well-formed argument value (22023).
type InvalidParameterError struct{ ParseError }

func (e *InvalidParameterError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newInvalidParameterError(src string, pos int, message string) error {
	return &InvalidParameterError{ParseError: parseErrorAt(src, pos, message)}
}

// InvalidTableReferenceError reports a mutation referencing the hidden physical table name (42P01).
type InvalidTableReferenceError struct {
	ParseError
	Table string
	Alias string
}

func (e *InvalidTableReferenceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func (e *InvalidTableReferenceError) SQLHint() string {
	if e == nil || e.Alias == "" {
		return ""
	}
	return fmt.Sprintf("Perhaps you meant to reference the table alias %s.", quoteSQLIdentifier(e.Alias))
}

func newInvalidTableReferenceError(src string, pos int, table, alias string) *InvalidTableReferenceError {
	return &InvalidTableReferenceError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("invalid reference to FROM-clause entry for table %s", quoteSQLIdentifier(table))),
		Table:      strings.Clone(table),
		Alias:      strings.Clone(alias),
	}
}

// InvalidTextRepresentationError reports a positioned type-input failure (22P02).
type InvalidTextRepresentationError struct {
	ParseError
	Target string
}

func (e *InvalidTextRepresentationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newInvalidTextRepresentationError(src string, pos int, target, reason string) *InvalidTextRepresentationError {
	return &InvalidTextRepresentationError{
		ParseError: parseErrorAt(src, pos, reason),
		Target:     target,
	}
}

// QualifiedAssignmentTargetError reports a dotted SET left-hand side (42703).
type QualifiedAssignmentTargetError struct {
	ParseError
	Table     string
	Qualifier string
}

func (e *QualifiedAssignmentTargetError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func (e *QualifiedAssignmentTargetError) SQLHint() string {
	return "SET target columns cannot be qualified with the relation name."
}

func newQualifiedAssignmentTargetError(src string, pos int, table, qualifier string) *QualifiedAssignmentTargetError {
	return &QualifiedAssignmentTargetError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("column %s of relation %s does not exist", quoteSQLIdentifier(qualifier), quoteSQLIdentifier(table))),
		Table:      strings.Clone(table),
		Qualifier:  strings.Clone(qualifier),
	}
}

// ErrUndefinedColumn classifies a reference to a missing column (42703).
var ErrUndefinedColumn = errors.New("query: undefined column")

// UndefinedColumnError reports a column absent from its relation.
type UndefinedColumnError struct {
	ParseError
	Relation  string
	Qualifier string
	Column    string
}

func (e *UndefinedColumnError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{&e.ParseError, ErrUndefinedColumn}
}

func newUndefinedColumnError(src string, pos int, qualifier, column string) *UndefinedColumnError {
	msg := "column " + quoteSQLIdentifier(column) + " does not exist"
	if qualifier != "" {
		msg = "column " + quoteIdentifierIfNeeded(qualifier) + "." + quoteIdentifierIfNeeded(column) + " does not exist"
	}
	return &UndefinedColumnError{
		ParseError: parseErrorAt(src, pos, msg),
		Qualifier:  strings.Clone(qualifier),
		Column:     strings.Clone(column),
	}
}

func newUndefinedTargetColumnError(src string, pos int, relation, column string) *UndefinedColumnError {
	return &UndefinedColumnError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("column %s of relation %s does not exist", quoteSQLIdentifier(column), quoteSQLIdentifier(relation))),
		Relation:   strings.Clone(relation),
		Column:     strings.Clone(column),
	}
}

// MissingFromEntryError reports a qualifier with no matching FROM entry (42P01).
type MissingFromEntryError struct {
	ParseError
	Table string
}

func (e *MissingFromEntryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newMissingFromEntryError(src string, pos int, table string) *MissingFromEntryError {
	return &MissingFromEntryError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("missing FROM-clause entry for table %s", quoteSQLIdentifier(table))),
		Table:      strings.Clone(table),
	}
}

// UndefinedOperatorError reports an operator with no catalog entry (42883).
type UndefinedOperatorError struct {
	ParseError
	Left         string
	Operator     string
	Right        string
	Unpositioned bool
}

const undefinedOperatorHint = "No operator matches the given name and argument types. " +
	"You might need to add explicit type casts."

func (e *UndefinedOperatorError) SQLHint() string {
	if e == nil {
		return ""
	}
	return undefinedOperatorHint
}

func (e *UndefinedOperatorError) Error() string {
	if e == nil {
		return ""
	}
	if e.Unpositioned {
		return e.Msg
	}
	return e.ParseError.Error()
}

func (e *UndefinedOperatorError) Unwrap() error {
	if e == nil || e.Unpositioned {
		return nil
	}
	return &e.ParseError
}

func newUndefinedOperatorError(src string, pos int, left, right string) *UndefinedOperatorError {
	return newUndefinedComparisonOperatorError(src, pos, left, "=", right)
}

func newUndefinedComparisonOperatorError(src string, pos int, left, operator, right string) *UndefinedOperatorError {
	return &UndefinedOperatorError{
		ParseError: parseErrorAt(src, pos, "operator does not exist: "+left+" "+operator+" "+right),
		Left:       left,
		Operator:   operator,
		Right:      right,
	}
}

func NewUndefinedOperatorError(src string, pos int, left, right string) *UndefinedOperatorError {
	return newUndefinedOperatorError(src, pos, left, right)
}

func NewUndefinedComparisonOperatorError(src string, pos int, left, operator, right string) *UndefinedOperatorError {
	return newUndefinedComparisonOperatorError(src, pos, left, operator, right)
}

func NewUnpositionedUndefinedComparisonOperatorError(left, operator, right string) *UndefinedOperatorError {
	return &UndefinedOperatorError{
		ParseError:   parseErrorAt("", 0, "operator does not exist: "+left+" "+operator+" "+right),
		Left:         left,
		Operator:     operator,
		Right:        right,
		Unpositioned: true,
	}
}

// UndefinedTypeError reports an unknown type name (42704).
type UndefinedTypeError struct {
	ParseError
	Name string
	Hint string
}

func (e *UndefinedTypeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func (e *UndefinedTypeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Hint == "" {
		return e.ParseError.Error()
	}
	return e.ParseError.Error() + " (" + e.Hint + ")"
}

func (e *UndefinedTypeError) SQLHint() string {
	if e == nil {
		return ""
	}
	return e.Hint
}

func (p *Parser) undefinedTypeError(pos int, name, hint string) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	return &UndefinedTypeError{
		ParseError: parseErrorAt(p.lx.src, pos, `type "`+name+`" does not exist`),
		Name:       name,
		Hint:       hint,
	}
}

// FeatureNotSupportedError reports a valid SQL construct not implemented here (0A000).
type FeatureNotSupportedError struct{ ParseError }

func (e *FeatureNotSupportedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

// WriteInWithReason refuses a data-modifying CTE where nothing would run its write.
const WriteInWithReason = "INSERT, UPDATE or DELETE inside WITH is not supported here"

func newFeatureNotSupportedError(src string, pos int, reason string) *FeatureNotSupportedError {
	return NewFeatureNotSupportedError(src, pos, reason)
}

func NewFeatureNotSupportedError(src string, pos int, reason string) *FeatureNotSupportedError {
	return &FeatureNotSupportedError{ParseError: parseErrorAt(src, pos, reason)}
}

func (p *Parser) featureNotSupportedHere(reason string) error {
	return newFeatureNotSupportedError(p.lx.src, p.tok.pos, reason)
}

var unsupportedStatementReasons = [...]struct {
	keyword string
	reason  string
}{
	{"COPY", "COPY is not a SQL statement here: database/sql has no copy channel; the PostgreSQL wire endpoint implements COPY FROM STDIN and COPY TO STDOUT"},
	{"MOVE", "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals"},
	{"FETCH", "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals"},
	{"DECLARE", "cursors are not supported: use the adapter's streaming rows or pgwire portals"},
	{"LOCK", "there is no SQL lock manager: immutable readers never block writers"},
	{"VACUUM", "storage maintenance is the owning application's, not a client's"},
	{"REINDEX", "storage maintenance is the owning application's, not a client's"},
	{"CLUSTER", "storage maintenance is the owning application's, not a client's"},
	{"LISTEN", "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel"},
	{"NOTIFY", "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel"},
	{"UNLISTEN", "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel"},
	{"REPLACE", "REPLACE is not supported; INSERT into an existing key is refused, and deliberate overwrites use UPDATE"},
	{"PREPARE", "SQL-level PREPARE is not supported: use the adapter's prepared-statement API"},
	{"EXECUTE", "SQL-level EXECUTE is not supported: use the adapter's prepared-statement API"},
	{"DEALLOCATE", "SQL-level DEALLOCATE is not supported: close the adapter's prepared statement"},
}

func unsupportedStatementReason(tok token) (string, bool) {
	if tok.kind != tokIdent {
		return "", false
	}
	switch tok.kw {
	case kwSelect, kwInsert, kwUpdate, kwDelete, kwCreate, kwDrop, kwTruncate,
		kwSavepoint, kwRelease, kwRollback, kwWith, kwExplain, kwAlter, kwSet,
		kwValues, kwMerge, kwAnalyze:
		return "", false
	}
	for _, entry := range unsupportedStatementReasons {
		if equalFoldASCII(tok.text, entry.keyword) {
			return entry.reason, true
		}
	}
	return "", false
}

// numberContinues reports whether the number at the current token is the
// first operand of an expression, so that ORDER BY 1 - a is not a position.
func (p *Parser) numberContinues() bool {
	peek := p.lx
	next := peek.next()
	switch next.kind {
	case tokEq, tokNe, tokLt, tokLe, tokGt, tokGe:
		return true
	}
	return scalarContinues(next)
}

func (e *ScalarExpr) orderConstant() (text string, constant bool) {
	sign := ""
	if e.Kind == ScalarUnary && e.Op == ScalarNegative && e.Left != nil &&
		e.Left.Kind == ScalarLiteral && e.Left.Value.Kind == OperandNumber {
		e, sign = e.Left, "-"
	}
	switch {
	case e.Kind == ScalarNull:
		return "", true
	case e.Kind != ScalarLiteral || e.Value.Kind == OperandParam || e.Value.Type != 0:
		return "", false
	case e.Value.Kind == OperandNumber:
		return sign + e.Value.Text, true
	}
	return "", true
}

func orderPosition(src string, pos int, text string, outputs int, deferred bool) (int, error) {
	n, err := strconv.ParseInt(text, 10, 32)
	if err != nil {
		e := parseErrorAt(src, pos, "non-integer constant in ORDER BY")
		return 0, &e
	}
	if n > 0 && deferred {
		return 0, newFeatureNotSupportedError(src, pos, "ORDER BY output positions cannot bind a wildcard whose expanded SELECT-list width is known only at prepare time")
	}
	if n <= 0 || n > int64(outputs) {
		return 0, newInvalidOrderPositionError(src, pos, text, outputs)
	}
	return int(n), nil
}

// DuplicateCTEError reports two CTEs with the same name in one WITH scope (42712).
type DuplicateCTEError struct {
	ParseError
	Name     string
	FirstPos int
}

func (e *DuplicateCTEError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newDuplicateCTEError(src string, pos int, name string, firstPos int) *DuplicateCTEError {
	return &DuplicateCTEError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("common table expression %q is declared more than once; its first declaration is at offset %d", name, firstPos)),
		Name:       strings.Clone(name),
		FirstPos:   firstPos,
	}
}

// CTEColumnAliasArityError reports more CTE aliases than query outputs (42P10).
type CTEColumnAliasArityError struct {
	ParseError
	Name    string
	Aliases int
	Outputs int
}

func (e *CTEColumnAliasArityError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newCTEColumnAliasArityError(src string, pos int, name string, aliases, outputs int) *CTEColumnAliasArityError {
	return &CTEColumnAliasArityError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf("common table expression %q has %d column aliases but its query has %d outputs", name, aliases, outputs)),
		Name:       strings.Clone(name),
		Aliases:    aliases,
		Outputs:    outputs,
	}
}
