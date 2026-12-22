package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

// ValidateReplicatedUserTableName validates that name is a valid, non-reserved
// replicated SQL user table identifier.
func ValidateReplicatedUserTableName(name string) error {
	if err := validateReplicatedUserTableName(name); err != nil {
		return err
	}
	if name == replicatedstate.SystemTableName || name == replicatedstate.TransitionCaptureTableName {
		return fmt.Errorf("%w: table name %q is reserved", ErrInvalidTableDefinition, name)
	}
	return nil
}

// CheckReferencesColumn reports whether checkSQL contains a standalone column
// reference matching colName, ignoring string literals, comments, function
// names, and dotted field paths.
func CheckReferencesColumn(checkSQL, colName string) bool {
	if checkSQL == "" || colName == "" {
		return false
	}
	n := len(checkSQL)
	var prevNonSpace byte
	for i := 0; i < n; {
		c := checkSQL[i]
		if c == '\'' {
			i++
			for i < n {
				if checkSQL[i] == '\'' {
					i++
					if i < n && checkSQL[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevNonSpace = '\''
			continue
		}
		if c == '-' && i+1 < n && checkSQL[i+1] == '-' {
			i += 2
			for i < n && checkSQL[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && checkSQL[i+1] == '*' {
			i += 2
			for i+1 < n && !(checkSQL[i] == '*' && checkSQL[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			continue
		}
		if c == '"' {
			i++
			var unquoted strings.Builder
			for i < n {
				if checkSQL[i] == '"' {
					i++
					if i < n && checkSQL[i] == '"' {
						unquoted.WriteByte('"')
						i++
						continue
					}
					break
				}
				unquoted.WriteByte(checkSQL[i])
				i++
			}
			if prevNonSpace != '.' && unquoted.String() == colName {
				return true
			}
			prevNonSpace = '"'
			continue
		}
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(checkSQL[i]) {
				i++
			}
			ident := checkSQL[start:i]
			nextIdx := i
			for nextIdx < n && (checkSQL[nextIdx] == ' ' || checkSQL[nextIdx] == '\t' || checkSQL[nextIdx] == '\n' || checkSQL[nextIdx] == '\r') {
				nextIdx++
			}
			isFuncCall := nextIdx < n && checkSQL[nextIdx] == '('
			if prevNonSpace != '.' && !isFuncCall && strings.EqualFold(ident, colName) {
				return true
			}
			prevNonSpace = 'a'
			continue
		}
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			prevNonSpace = c
		}
		i++
	}
	return false
}

// ClassifyCheckColumnDependencies reports whether checkSQL references dropCol,
// and whether it also references any other declared column in allCols.
func ClassifyCheckColumnDependencies(checkSQL, dropCol string, allCols []string) (refsDrop, refsOther bool) {
	if !CheckReferencesColumn(checkSQL, dropCol) {
		return false, false
	}
	for _, other := range allCols {
		if other == "" || other == dropCol {
			continue
		}
		if CheckReferencesColumn(checkSQL, other) {
			return true, true
		}
	}
	return true, false
}

// RewriteJSONDocumentDropColumn removes a top-level JSON object key dropKey
// from document while preserving exact scalar representations and member order.
// If dropKey is absent, a copy of document is returned unchanged.
func RewriteJSONDocumentDropColumn(document []byte, dropKey string, maxBytes int) ([]byte, error) {
	if dropKey == "" {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: DROP COLUMN requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: DROP COLUMN requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	found := false
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == dropKey {
			found = true
		}
	}
	if !found {
		return append([]byte(nil), document...), nil
	}
	out := make([]byte, 0, len(document))
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == dropKey {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, key.Bytes()...)
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

// evalClusterAddedColumnDefault evaluates the constant DEFAULT expression of an
// ALTER TABLE ... ADD COLUMN ... DEFAULT clause to canonical JSON bytes, none
// for SQL NULL in a JSON column.
func evalClusterAddedColumnDefault(column *sqlast.ColumnDef, maxBytes int) ([]byte, error) {
	if column == nil || !column.HasDefault {
		return nil, nil
	}
	defaultSQL := strings.TrimSpace(column.DefaultSQL)
	if defaultSQL == "" {
		return nil, fmt.Errorf("%w: empty column DEFAULT on ALTER TABLE ADD COLUMN", ErrInvalidTableDefinition)
	}
	if err := ValidateAlterTypeDefaultCompatibility(defaultSQL, column.Type); err != nil {
		return nil, err
	}
	if staticVal, ok := parseStaticDefaultLiteralJSON(defaultSQL); ok {
		return columnDefaultLiteral(declaredJSONColumn(column), staticVal)
	}
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	value, null, err := evalDefaultExpression(defaultSQL, maxBytes, ExprEnv{})
	if null && declaredJSONColumn(column) != nil {
		return nil, err
	}
	return value, err
}

// RewriteJSONDocumentAddDefaultColumn injects top-level key colKey with raw
// JSON value defaultJSON into document if colKey is absent. Existing members
// and exact scalar representations are preserved verbatim.
func RewriteJSONDocumentAddDefaultColumn(document []byte, colKey string, defaultJSON []byte, maxBytes int) ([]byte, error) {
	if colKey == "" || len(defaultJSON) == 0 {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: ADD COLUMN DEFAULT requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: ADD COLUMN DEFAULT requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == colKey {
			return append([]byte(nil), document...), nil
		}
	}
	encodedKey := appendJSONString(make([]byte, 0, len(colKey)+2), colKey)
	out := make([]byte, 0, len(document)+len(encodedKey)+len(defaultJSON)+2)
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, key.Bytes()...)
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	if wrote != 0 {
		out = append(out, ',')
	}
	out = append(out, encodedKey...)
	out = append(out, ':')
	out = append(out, defaultJSON...)
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func validateAlterTypeUsingExpr(text string, pos int, expr *sqlast.ScalarExpr, usingSQL string) error {
	trimmed := strings.TrimSpace(usingSQL)
	if trimmed == "" {
		return sqlast.NewFeatureNotSupportedError(text, pos, "empty USING expression in ALTER COLUMN TYPE is not supported")
	}
	if local := sqlast.LocalValue(trimmed); local != "" {
		return alterTypeLocalValueError(text, pos, local)
	}
	if expr != nil {
		if err := validateAlterTypeUsingAST(text, pos, expr); err != nil {
			return err
		}
	}
	stmt, err := query.PrepareStatement("SELECT (" + trimmed + ") FROM _alter_type")
	if err != nil {
		return err
	}
	stmt.Release()
	return nil
}

func alterTypeLocalValueError(text string, pos int, what string) error {
	return sqlast.NewFeatureNotSupportedError(text, pos,
		"ALTER COLUMN TYPE ... USING with "+what+" is not supported on the cluster endpoint: each replica converts the rows itself, and the value differs between them. "+
			"Add a column of the new type, UPDATE it, then drop the old column")
}

func validateAlterTypeUsingAST(text string, pos int, expr *sqlast.ScalarExpr) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case sqlast.ScalarAggregate:
		return sqlast.NewFeatureNotSupportedError(text, pos, "aggregate functions are not allowed in ALTER COLUMN TYPE USING")
	case sqlast.ScalarScore:
		return sqlast.NewFeatureNotSupportedError(text, pos, "SCORE() is not allowed in ALTER COLUMN TYPE USING")
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Left); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Right); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Else); err != nil {
		return err
	}
	for i := range expr.Whens {
		w := &expr.Whens[i]
		if err := validateAlterTypeUsingPredAST(text, pos, w.Predicate); err != nil {
			return err
		}
		if err := validateAlterTypeUsingAST(text, pos, w.Match); err != nil {
			return err
		}
		if err := validateAlterTypeUsingAST(text, pos, w.Result); err != nil {
			return err
		}
	}
	return nil
}

func validateAlterTypeUsingPredAST(text string, pos int, expr *sqlast.Expr) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		return sqlast.NewFeatureNotSupportedError(text, pos, "subqueries are not allowed in ALTER COLUMN TYPE USING")
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.ScalarLeft); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.ScalarRight); err != nil {
		return err
	}
	for i := range expr.Kids {
		if err := validateAlterTypeUsingPredAST(text, pos, expr.Kids[i]); err != nil {
			return err
		}
	}
	return nil
}

// ValidateAlterTypeCompatibility checks whether converting a column from
// oldType to newType without a USING clause is structurally valid. Incompatible
// static pairs (e.g. BOOLEAN -> INTEGER, OBJECT -> INTEGER) fail with
// query.ErrScalarType (SQLSTATE 42804).
func ValidateAlterTypeCompatibility(oldType, newType sqlast.JSONType, hasUsing bool) error {
	if hasUsing {
		return nil
	}
	oldKind := oldType &^ sqlast.TypeNull
	newKind := newType &^ sqlast.TypeNull
	anyNonNull := sqlast.TypeAny &^ sqlast.TypeNull
	if newKind == anyNonNull || oldKind == anyNonNull || oldKind == newKind {
		return nil
	}
	if newKind == sqlast.TypeString {
		return nil
	}
	if oldKind == sqlast.TypeInteger && newKind == sqlast.TypeNumber {
		return nil
	}
	if oldKind == sqlast.TypeNumber && newKind == sqlast.TypeInteger {
		return nil
	}
	if oldKind == sqlast.TypeString && (newKind == sqlast.TypeInteger || newKind == sqlast.TypeNumber || newKind == sqlast.TypeBool || newKind == sqlast.TypeArray || newKind == sqlast.TypeObject) {
		return nil
	}
	return fmt.Errorf("%w: column of type %s cannot be cast automatically to type %s without a USING expression",
		query.ErrScalarType, oldKind.String(), newKind.String())
}

// ValidateAlterTypeDefaultCompatibility verifies that an existing column
// DEFAULT expression produces a value compatible with newType.
func ValidateAlterTypeDefaultCompatibility(defaultSQL string, newType sqlast.JSONType) error {
	trimmed := strings.TrimSpace(defaultSQL)
	if trimmed == "" {
		return nil
	}
	newKind := newType &^ sqlast.TypeNull
	if newKind == (sqlast.TypeAny &^ sqlast.TypeNull) {
		return nil
	}
	var raw []byte
	if staticVal, ok := parseStaticDefaultLiteralJSON(trimmed); ok {
		raw = staticVal
	} else {
		var env ExprEnv
		if containsSQLFuncCall(strings.ToLower(trimmed), "nextval") {
			env.Sequences = dryRunSequenceProvider{}
		}
		var err error
		raw, err = evalDefaultExpressionJSON(trimmed, 64*1024, env)
		if err != nil {
			return fmt.Errorf("%w: default expression %s cannot be evaluated for column type %s: %v",
				query.ErrScalarType, trimmed, newKind.String(), err)
		}
	}
	if bytes.Equal(raw, []byte("null")) {
		return nil
	}
	if !jsonValueMatchesSQLType(raw, newKind) {
		return fmt.Errorf("%w: default expression %s cannot be cast automatically to type %s",
			query.ErrScalarType, trimmed, newKind.String())
	}
	return nil
}

// declaredJSONColumn is column as a JSON or JSONB column, nil for any other.
func declaredJSONColumn(column *sqlast.ColumnDef) *jsonColumnKey {
	if column.SQLType != "JSON" && column.SQLType != "JSONB" {
		return nil
	}
	key := ""
	if column.Path != nil {
		key = column.Path.Segments[0].Key
	}
	return &jsonColumnKey{key: key, binary: column.SQLType == "JSONB"}
}

// AlterTypeNeedsRowRewrite reports whether changing a column of oldType,
// declared as oldSQL, to target's type (with optional usingSQL) may mutate
// stored JSON document values.
func AlterTypeNeedsRowRewrite(oldType sqlast.JSONType, oldSQL string, target *sqlast.ColumnDef, usingSQL string) bool {
	if strings.TrimSpace(usingSQL) != "" {
		return true
	}
	if declaredJSONColumn(target) != nil && oldSQL != "JSON" && oldSQL != "JSONB" {
		return true // a stored null becomes an absent member
	}
	newType := target.Type
	oldKind := oldType &^ sqlast.TypeNull
	newKind := newType &^ sqlast.TypeNull
	anyNonNull := sqlast.TypeAny &^ sqlast.TypeNull
	if newKind == anyNonNull || oldKind == newKind {
		return false
	}
	if oldKind == sqlast.TypeInteger && newKind == sqlast.TypeNumber {
		return false
	}
	return true
}

// newJSONColumnConverter converts the rows of a table whose column alt turns
// into JSON or JSONB, where a stored null would become a value. It is nil when
// the column already had such a type.
func newJSONColumnConverter(before *tableMeta, alt *sqlast.AlterTableStmt) (*AlterTypeConverter, error) {
	if alt == nil || alt.Column.Path == nil || declaredJSONColumn(&alt.Column) == nil {
		return nil, nil
	}
	name := alt.Column.Path.Segments[0].Key
	if isJSONColumn(before, name) {
		return nil, nil
	}
	required := false
	pointer := string(alt.Column.Path.AppendPointer(nil))
	for i := range before.Schema.Fields {
		if before.Schema.Fields[i].Path == pointer {
			required = before.Schema.Fields[i].Required
		}
	}
	return NewAlterTypeConverter(name, &alt.Column, required, alt.UsingSQL, before)
}

// AlterTypeConverter converts one top-level column in JSON documents for
// ALTER TABLE ... ALTER COLUMN ... [SET DATA] TYPE ... [USING ...].
type AlterTypeConverter struct {
	colName    string
	targetType sqlast.JSONType
	required   bool
	usingSQL   string
	json       bool // SQL NULL leaves the member out
	stmt       *query.Statement
}

// NewAlterTypeConverter compiles a reusable converter for one ALTER COLUMN TYPE
// statement. columns types the row the USING expression reads. Callers must
// call Close when done.
func NewAlterTypeConverter(colName string, target *sqlast.ColumnDef, required bool, usingSQL string, columns sqlast.ColumnTypeResolver) (*AlterTypeConverter, error) {
	if colName == "" {
		return nil, ErrInvalidTableDefinition
	}
	c := &AlterTypeConverter{
		colName:    colName,
		targetType: target.Type &^ sqlast.TypeNull,
		json:       declaredJSONColumn(target) != nil,
		required:   required,
		usingSQL:   strings.TrimSpace(usingSQL),
	}
	if c.usingSQL != "" {
		stmt, err := prepareTypedSelect("SELECT ("+c.usingSQL+") FROM _alter_type", columns)
		if err != nil {
			return nil, err
		}
		c.stmt = stmt
	}
	return c, nil
}

// Close releases compiled query resources owned by the converter.
func (c *AlterTypeConverter) Close() {
	if c == nil {
		return
	}
	if c.stmt != nil {
		c.stmt.Release()
		c.stmt = nil
	}
}

// ConvertDocument rewrites document's target column value according to the
// target type (and optional USING expression), returning SQLSTATE-classified
// errors (22P02, 42804, 23502, 22012, 22003) on any invalid row.
func (c *AlterTypeConverter) ConvertDocument(document []byte, maxBytes int) ([]byte, error) {
	if c == nil {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: ALTER COLUMN TYPE requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: ALTER COLUMN TYPE requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	var origRaw []byte
	found := false
	memberCount := 0
	for {
		key, val, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == c.colName {
			found = true
			origRaw = val.Bytes()
		}
	}

	var convertedRaw []byte
	var isNull bool
	if c.stmt != nil {
		var rawSrc query.ValidatedRawSource
		rawSrc.Bind(document)
		src := query.FromValidatedRaw(&rawSrc)
		var exec query.Exec
		defer exec.Release()
		cur, runErr := c.stmt.RunInto(&exec, src, nil)
		if runErr != nil {
			return nil, runErr
		}
		if !cur.Next() {
			isNull = true
		} else {
			cell := cur.Cell(0)
			if cell.IsNull() {
				isNull = true
			} else {
				evalRaw := append([]byte(nil), cell.JSON()...)
				convertedRaw, err = coerceJSONValueToType(evalRaw, c.targetType, c.colName)
				if err != nil {
					return nil, err
				}
			}
		}
		if isNull {
			if c.required {
				return nil, &store.SchemaViolationError{
					Path:   "/" + c.colName,
					Actual: jsondoc.Null,
				}
			}
			if !found {
				return append([]byte(nil), document...), nil
			}
			convertedRaw = sqlNullJSON(c.json)
		}
	} else {
		if !found || bytes.Equal(origRaw, []byte("null")) {
			if c.required {
				return nil, &store.SchemaViolationError{
					Path:    "/" + c.colName,
					Missing: !found,
					Actual:  jsondoc.Null,
				}
			}
			if !found || !c.json {
				return append([]byte(nil), document...), nil
			}
		} else if convertedRaw, err = coerceJSONValueToType(origRaw, c.targetType, c.colName); err != nil {
			return nil, err
		}
	}

	if found && bytes.Equal(convertedRaw, origRaw) {
		return append([]byte(nil), document...), nil
	}

	encodedKey := appendJSONString(make([]byte, 0, len(c.colName)+2), c.colName)
	out := make([]byte, 0, len(document)+len(encodedKey)+len(convertedRaw)+2)
	out = append(out, '{')
	wrote := 0
	replaced := false
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == c.colName && convertedRaw == nil {
			replaced = true
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		if string(keyBytes) == c.colName {
			out = append(out, key.Bytes()...)
			out = append(out, ':')
			out = append(out, convertedRaw...)
			replaced = true
		} else {
			out = append(out, key.Bytes()...)
			out = append(out, ':')
			out = append(out, value.Bytes()...)
		}
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	if !replaced {
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, encodedKey...)
		out = append(out, ':')
		out = append(out, convertedRaw...)
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func jsonValueMatchesSQLType(raw []byte, target sqlast.JSONType) bool {
	if len(raw) == 0 {
		return false
	}
	if target == (sqlast.TypeAny &^ sqlast.TypeNull) {
		return true
	}
	switch raw[0] {
	case '"':
		return target&sqlast.TypeString != 0
	case 't', 'f':
		return target&sqlast.TypeBool != 0
	case '[':
		return target&sqlast.TypeArray != 0
	case '{':
		return target&sqlast.TypeObject != 0
	case 'n':
		return false
	default:
		if target&sqlast.TypeNumber != 0 {
			return true
		}
		if target&sqlast.TypeInteger != 0 {
			return isCanonicalJSONInteger(raw)
		}
		return false
	}
}

func isCanonicalJSONInteger(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	i := 0
	if raw[i] == '-' {
		i++
		if i == len(raw) {
			return false
		}
	}
	for ; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

func coerceJSONValueToType(raw []byte, target sqlast.JSONType, colName string) ([]byte, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty value for column %q", query.ErrScalarInvalidText, colName)
	}
	anyNonNull := sqlast.TypeAny &^ sqlast.TypeNull
	if target == anyNonNull {
		return append([]byte(nil), raw...), nil
	}
	if jsonValueMatchesSQLType(raw, target) {
		return append([]byte(nil), raw...), nil
	}

	switch target {
	case sqlast.TypeString:
		if raw[0] == '"' {
			return append([]byte(nil), raw...), nil
		}
		return appendJSONString(make([]byte, 0, len(raw)+2), string(raw)), nil

	case sqlast.TypeInteger:
		switch raw[0] {
		case '"':
			str, err := decodeJSONStringValue(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid input syntax for type integer on column %q", query.ErrScalarInvalidText, colName)
			}
			parsed, ok := parseStrictIntegerText(str)
			if !ok {
				return nil, fmt.Errorf("%w: invalid input syntax for type integer on column %q", query.ErrScalarInvalidText, colName)
			}
			return parsed, nil
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			rounded, ok := roundJSONNumberToInteger(raw)
			if !ok {
				return nil, fmt.Errorf("%w: invalid numeric value for type integer on column %q", query.ErrScalarInvalidText, colName)
			}
			return rounded, nil
		default:
			return nil, fmt.Errorf("%w: cannot cast value of column %q to INTEGER", query.ErrScalarType, colName)
		}

	case sqlast.TypeNumber:
		switch raw[0] {
		case '"':
			str, err := decodeJSONStringValue(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid input syntax for type numeric on column %q", query.ErrScalarInvalidText, colName)
			}
			parsed, ok := parseStrictNumericText(str)
			if !ok {
				return nil, fmt.Errorf("%w: invalid input syntax for type numeric on column %q", query.ErrScalarInvalidText, colName)
			}
			return parsed, nil
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			return append([]byte(nil), raw...), nil
		default:
			return nil, fmt.Errorf("%w: cannot cast value of column %q to NUMBER", query.ErrScalarType, colName)
		}

	case sqlast.TypeBool:
		if raw[0] == '"' {
			str, err := decodeJSONStringValue(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid input syntax for type boolean on column %q", query.ErrScalarInvalidText, colName)
			}
			val, ok := pginput.Boolean(str)
			if !ok {
				return nil, fmt.Errorf("%w: invalid input syntax for type boolean on column %q", query.ErrScalarInvalidText, colName)
			}
			if val {
				return []byte("true"), nil
			}
			return []byte("false"), nil
		}
		return nil, fmt.Errorf("%w: cannot cast value of column %q to BOOLEAN", query.ErrScalarType, colName)

	case sqlast.TypeArray:
		if raw[0] == '"' {
			str, err := decodeJSONStringValue(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid input syntax for type array on column %q", query.ErrScalarInvalidText, colName)
			}
			trimmed := strings.TrimSpace(str)
			if len(trimmed) == 0 || vibejson.Validate([]byte(trimmed)) != nil {
				return nil, fmt.Errorf("%w: invalid JSON array syntax on column %q", query.ErrScalarInvalidText, colName)
			}
			if trimmed[0] != '[' {
				return nil, fmt.Errorf("%w: JSON value on column %q is not an ARRAY", query.ErrScalarType, colName)
			}
			return []byte(trimmed), nil
		}
		return nil, fmt.Errorf("%w: cannot cast value of column %q to ARRAY", query.ErrScalarType, colName)

	case sqlast.TypeObject:
		if raw[0] == '"' {
			str, err := decodeJSONStringValue(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid input syntax for type object on column %q", query.ErrScalarInvalidText, colName)
			}
			trimmed := strings.TrimSpace(str)
			if len(trimmed) == 0 || vibejson.Validate([]byte(trimmed)) != nil {
				return nil, fmt.Errorf("%w: invalid JSON object syntax on column %q", query.ErrScalarInvalidText, colName)
			}
			if trimmed[0] != '{' {
				return nil, fmt.Errorf("%w: JSON value on column %q is not an OBJECT", query.ErrScalarType, colName)
			}
			return []byte(trimmed), nil
		}
		return nil, fmt.Errorf("%w: cannot cast value of column %q to OBJECT", query.ErrScalarType, colName)

	default:
		return nil, fmt.Errorf("%w: cannot cast value of column %q to %s", query.ErrScalarType, colName, target.String())
	}
}

func decodeJSONStringValue(raw []byte) (string, error) {
	var s string
	if err := vibejson.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

func parseStrictIntegerText(s string) ([]byte, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil, false
	}
	neg := false
	i := 0
	if trimmed[0] == '+' {
		i = 1
	} else if trimmed[0] == '-' {
		neg = true
		i = 1
	}
	digits := trimmed[i:]
	if len(digits) == 0 {
		return nil, false
	}
	for j := 0; j < len(digits); j++ {
		if digits[j] < '0' || digits[j] > '9' {
			return nil, false
		}
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return []byte("0"), true
	}
	if neg {
		out := make([]byte, 0, len(digits)+1)
		out = append(out, '-')
		out = append(out, digits...)
		return out, true
	}
	return []byte(digits), true
}

func parseStrictNumericText(s string) ([]byte, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil, false
	}
	neg := false
	i := 0
	if trimmed[0] == '+' {
		i = 1
	} else if trimmed[0] == '-' {
		neg = true
		i = 1
	}
	body := trimmed[i:]
	if len(body) == 0 {
		return nil, false
	}
	// Validate strict decimal / scientific notation grammar (no fractions like "1/2").
	pos := 0
	intStart := pos
	for pos < len(body) && body[pos] >= '0' && body[pos] <= '9' {
		pos++
	}
	intPart := body[intStart:pos]
	var fracPart string
	hasDot := false
	if pos < len(body) && body[pos] == '.' {
		hasDot = true
		pos++
		fracStart := pos
		for pos < len(body) && body[pos] >= '0' && body[pos] <= '9' {
			pos++
		}
		fracPart = body[fracStart:pos]
	}
	if len(intPart) == 0 && len(fracPart) == 0 {
		return nil, false
	}
	var expPart string
	if pos < len(body) && (body[pos] == 'e' || body[pos] == 'E') {
		expStart := pos
		pos++
		if pos < len(body) && (body[pos] == '+' || body[pos] == '-') {
			pos++
		}
		expDigitsStart := pos
		for pos < len(body) && body[pos] >= '0' && body[pos] <= '9' {
			pos++
		}
		if pos == expDigitsStart {
			return nil, false
		}
		expPart = body[expStart:pos]
	}
	if pos != len(body) {
		return nil, false
	}
	// Canonicalize into valid JSON number syntax.
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	var out strings.Builder
	out.Grow(len(trimmed) + 2)
	if neg {
		out.WriteByte('-')
	}
	out.WriteString(intPart)
	if hasDot && len(fracPart) > 0 {
		out.WriteByte('.')
		out.WriteString(fracPart)
	}
	if expPart != "" {
		out.WriteString(expPart)
	}
	res := []byte(out.String())
	if vibejson.Validate(res) != nil {
		return nil, false
	}
	// Normalize "-0" without fraction/exponent to "0".
	if bytes.Equal(res, []byte("-0")) {
		return []byte("0"), true
	}
	return res, true
}

func roundJSONNumberToInteger(raw []byte) ([]byte, bool) {
	if isCanonicalJSONInteger(raw) {
		if bytes.Equal(raw, []byte("-0")) {
			return []byte("0"), true
		}
		return append([]byte(nil), raw...), true
	}
	r, ok := new(big.Rat).SetString(string(raw))
	if !ok {
		return nil, false
	}
	num := new(big.Int).Set(r.Num())
	den := r.Denom()
	neg := num.Sign() < 0
	if neg {
		num.Neg(num)
	}
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	twoRem := new(big.Int).Lsh(rem, 1)
	if twoRem.Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if neg && q.Sign() != 0 {
		q.Neg(q)
	}
	return []byte(q.String()), true
}
