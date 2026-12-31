package driver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
)

// ParamKind identifies how one placeholder is decoded before binding.
//
// Scalar parameters take JSON scalar/SQL literal values. Document parameters
// are the right side of whole-document INSERT or UPDATE and take string,
// []byte, *string, or *[]byte containing complete JSON, including arrays and
// objects. Pointer forms let protocol adapters bind stable slots without
// boxing variable-width values.
type ParamKind uint8

const (
	// ParamInvalid reports an out-of-range parameter index.
	ParamInvalid ParamKind = iota
	// ParamScalar is a predicate, flat INSERT field, LIMIT, or OFFSET value.
	ParamScalar
	// ParamDocument is a complete stored JSON document.
	ParamDocument
)

func (k ParamKind) String() string {
	switch k {
	case ParamScalar:
		return "scalar"
	case ParamDocument:
		return "document"
	default:
		return "invalid"
	}
}

// ParamType is a placeholder's SQL type after statement analysis.
//
// Most placeholders remain ParamTypeUnspecified because the document store is
// schemaless. A SQL construct that chooses an exact input type, such as a
// typed VALUES column, records it here so protocol adapters can advertise and
// decode the parameter without guessing from its bytes.
type ParamType uint8

const (
	// ParamTypeUnspecified means statement analysis did not constrain the
	// placeholder to one SQL input type.
	ParamTypeUnspecified ParamType = iota
	// ParamTypeBool is PostgreSQL's boolean input domain.
	ParamTypeBool
	// ParamTypeText is PostgreSQL's text input domain.
	ParamTypeText
	// ParamTypeVarchar is PostgreSQL's character varying input domain.
	ParamTypeVarchar
	// ParamTypeName is PostgreSQL's fixed 64-byte name input domain.
	ParamTypeName
	// ParamTypeBPChar is PostgreSQL's blank-padded character input domain.
	ParamTypeBPChar
	// ParamTypeInt2, ParamTypeInt4 and ParamTypeInt8 are PostgreSQL's smallint,
	// integer and bigint input domains.
	ParamTypeInt2
	ParamTypeInt4
	ParamTypeInt8
	// ParamTypeOther is a concrete client-declared PostgreSQL input domain the
	// bounded analyzer does not otherwise model. It is distinct from unknown so
	// incompatible typed operations fail during analysis instead of Bind.
	ParamTypeOther
	// ParamTypeInvalid reports an out-of-range parameter index.
	ParamTypeInvalid
)

// A ParamType is the [query.ParameterType] of the same value.
var _ = [1]struct{}{}[ParamType(query.ParameterTypeInvalid)-ParamTypeInvalid]

// Text reports whether t is one of the character types.
func (t ParamType) Text() bool {
	return t >= ParamTypeText && t <= ParamTypeBPChar
}

// Unlike reports whether t is a declared type that is neither boolean nor a
// character type.
func (t ParamType) Unlike() bool {
	return t >= ParamTypeInt2 && t <= ParamTypeOther
}

func (t ParamType) String() string {
	switch t {
	case ParamTypeUnspecified:
		return "unspecified"
	case ParamTypeBool:
		return "boolean"
	case ParamTypeText:
		return "text"
	case ParamTypeVarchar:
		return "character varying"
	case ParamTypeName:
		return "name"
	case ParamTypeBPChar:
		return "character"
	case ParamTypeInt2, ParamTypeInt4, ParamTypeInt8:
		return query.ParameterType(t).String()
	case ParamTypeOther:
		return "other"
	default:
		return "invalid"
	}
}

func statementParamKinds(statement *sqlast.Statement) []ParamKind {
	return statementParamKindsInto(nil, statement)
}

func statementParamKindsInto(kinds []ParamKind, statement *sqlast.Statement) []ParamKind {
	if statement == nil || statement.Params() == 0 {
		return nil
	}
	if cap(kinds) < statement.Params() {
		kinds = make([]ParamKind, statement.Params())
	} else {
		kinds = kinds[:statement.Params()]
	}
	for i := range kinds {
		kinds[i] = ParamScalar
	}
	visitDocumentParams(statement, func(op sqlast.Operand) {
		markDocumentParam(kinds, op)
	})
	return kinds
}

func statementDocumentParamPositions(
	statement *sqlast.Statement,
	kinds []ParamKind,
) []int {
	if statement == nil || len(kinds) == 0 {
		return nil
	}
	var positions []int
	visitDocumentParams(statement, func(operand sqlast.Operand) {
		if operand.Kind != sqlast.OperandParam || operand.Ordinal < 0 ||
			operand.Ordinal >= len(kinds) || kinds[operand.Ordinal] != ParamDocument {
			return
		}
		if positions == nil {
			positions = make([]int, len(kinds))
		}
		positions[operand.Ordinal] = operand.Pos + 1
	})
	return positions
}

// visitDocumentParams visits only VALUES leaves that directly feed a
// one-column INSERT query result, whole-row INSERT values, or whole-row UPDATE
// docs. VALUES is scalar everywhere else.
func visitDocumentParams(statement *sqlast.Statement, visit func(sqlast.Operand)) {
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert.Source != nil {
			if statement.Insert.Source.Set != nil &&
				statement.Insert.Source.Set.Root != nil &&
				statement.Insert.Source.Set.Root.Columns == 1 {
				visitInsertSourceDocumentParams(statement.Insert.Source.Set.Root, visit)
			}
		} else if len(statement.Insert.Columns) == 0 {
			for i := range statement.Insert.Rows {
				if len(statement.Insert.Rows[i].Values) != 0 {
					visit(statement.Insert.Rows[i].Values[0])
				}
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) == 0 {
			visit(statement.Update.Doc)
		}
	}
}

func visitInsertSourceDocumentParams(expression *sqlast.SetExpr, visit func(sqlast.Operand)) {
	if expression == nil {
		return
	}
	switch expression.Kind {
	case sqlast.SetValuesExpr:
		if expression.Columns != 1 || expression.Values == nil {
			return
		}
		for row := range expression.Values.Rows {
			values := expression.Values.Rows[row].Values
			if len(values) == 1 && !values[0].Null {
				visit(values[0].Operand)
			}
		}
	case sqlast.SetBinaryExpr:
		visitInsertSourceDocumentParams(expression.Left, visit)
		visitInsertSourceDocumentParams(expression.Right, visit)
	case sqlast.SetGroupExpr:
		visitInsertSourceDocumentParams(expression.Child, visit)
	}
}

func (s *stmt) applyInsertSourceDocumentParams() {
	if s == nil || s.mutation == nil {
		return
	}
	for ordinal := range s.paramKinds {
		position, ok := s.mutation.InsertDocumentParameterPosition(ordinal)
		if !ok {
			continue
		}
		s.paramKinds[ordinal] = ParamDocument
		if s.paramPositions == nil {
			s.paramPositions = make([]int, len(s.paramKinds))
		}
		s.paramPositions[ordinal] = position + 1
	}
}

func markDocumentParam(kinds []ParamKind, operand sqlast.Operand) {
	if operand.Kind == sqlast.OperandParam &&
		operand.Ordinal >= 0 && operand.Ordinal < len(kinds) {
		kinds[operand.Ordinal] = ParamDocument
	}
}

// runtimeValuesOrdered gathers numbered arguments directly into the
// connection's binding storage. The consumer clears the interface headers on
// return or, for a paged producer, on Close. Caller slots are never modified.
func (c *conn) runtimeValuesOrdered(kinds []ParamKind, order []int, expectedInputs int, values []any) ([]any, error) {
	if len(values) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(values))
	}
	n := len(values)
	if len(order) != 0 {
		n = len(order)
	}
	c.resetArgs(n)
	c.timeArgs = c.timeArgs[:0]
	total := 0
	for i := range n {
		source := i
		if len(order) != 0 {
			if order[i] < 1 || order[i] > len(values) {
				clear(c.args)
				return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", order[i], len(values))
			}
			source = order[i] - 1
		}
		normalized, err := c.normalizeRuntimeValue(values[source])
		if err != nil {
			clear(c.args)
			return nil, err
		}
		kind := ParamScalar
		if i < len(kinds) {
			kind = kinds[i]
		}
		if raw, ok := normalized.(vibejson.RawValue); ok {
			if kind == ParamDocument {
				// Documents stay byte-native all the way into the mutation path.
				if err := vibejson.Validate(raw.Bytes()); err != nil {
					clear(c.args)
					return nil, fmt.Errorf("vibedb: invalid raw JSON document parameter %d: %w", i+1, err)
				}
				normalized = raw.Bytes()
			} else {
				if _, ok := flatInsertRawValueBytes(raw); !ok {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: scalar parameter %d is not an exact JSON number, object, or array", i+1)
				}
				// Keep the exact JSON spelling byte-native. Query compilation and
				// mutation planning consume RawValue directly without materializing
				// a string header or copying its borrowed bytes.
			}
		}
		if err := addSQLArgumentBytes(&total, runtimeArgumentBytes(normalized)); err != nil {
			clear(c.args)
			return nil, err
		}
		if kind == ParamDocument {
			switch value := normalized.(type) {
			case string, []byte:
			case *string:
				if value == nil {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: document parameter %d cannot be a nil *string",
						i+1,
					)
				}
			case *[]byte:
				if value == nil {
					clear(c.args)
					return nil, fmt.Errorf(
						"vibedb: document parameter %d cannot be a nil *[]byte",
						i+1,
					)
				}
			default:
				clear(c.args)
				return nil, fmt.Errorf(
					"vibedb: document parameter %d must be string, []byte, *string, or *[]byte containing JSON, got %T",
					i+1, normalized,
				)
			}
		}
		c.args[i] = normalized
	}
	return c.args, nil
}

// timestampArg writes a canonical text parameter into a connection-owned byte
// slot. Its boxed slice header can be passed through []any without allocation.
// A bind holds exclusive access through execution and result consumption. The
// next bind can overwrite the bytes. Close drops every slot.
func (c *conn) timestampArg(ts time.Time) any {
	// Keep at most 1,024 small byte buffers per connection. A larger bind
	// owns its excess values through the normal argument lifetime.
	const maxRetained = 1024
	n := len(c.timeArgs)
	if n == maxRetained {
		return sqlast.AppendCanonicalTimestamptzUTC(nil, ts)
	}
	if n == cap(c.timeArgs) {
		c.timeArgs = append(c.timeArgs, nil)
	} else {
		c.timeArgs = c.timeArgs[:n+1]
	}
	prev, _ := c.timeArgs[n].([]byte)
	raw := sqlast.AppendCanonicalTimestamptzUTC(prev[:0], ts)
	// Years outside 0000..9999 have a variable-width spelling.
	if len(raw) != len(prev) {
		c.timeArgs[n] = raw[:len(raw):len(raw)]
	}
	return c.timeArgs[n]
}

func (c *conn) normalizeRuntimeValue(argument any) (any, error) {
	switch value := argument.(type) {
	case nil, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return argument, nil
	case float32:
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case float64:
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case string:
		if !utf8.ValidString(value) {
			return nil, errors.New("vibedb: string parameters must be valid UTF-8")
		}
		return argument, nil
	case []byte:
		if !utf8.Valid(value) {
			return nil, errors.New("vibedb: []byte parameters must be valid UTF-8")
		}
		return argument, nil
	case vibejson.RawValue:
		return argument, nil
	case query.Number:
		return argument, nil
	case *bool, *int64:
		return argument, nil
	case *float64:
		if value != nil && (math.IsNaN(*value) || math.IsInf(*value, 0)) {
			return nil, errors.New("vibedb: numeric parameters must be finite JSON numbers")
		}
		return argument, nil
	case *string:
		if value != nil && !utf8.ValidString(*value) {
			return nil, errors.New("vibedb: string parameters must be valid UTF-8")
		}
		return argument, nil
	case *[]byte:
		if value != nil && !utf8.Valid(*value) {
			return nil, errors.New("vibedb: []byte parameters must be valid UTF-8")
		}
		return argument, nil
	case *query.Number:
		return argument, nil
	case time.Time:
		return c.timestampArg(value), nil
	case *time.Time:
		if value == nil {
			return nil, nil
		}
		return c.timestampArg(*value), nil
	case stdsql.NullTime:
		if !value.Valid {
			return nil, nil
		}
		return c.timestampArg(value.Time), nil
	case *stdsql.NullTime:
		if value == nil || !value.Valid {
			return nil, nil
		}
		return c.timestampArg(value.Time), nil
	default:
		return nil, fmt.Errorf(
			"vibedb: cannot bind %T as a SQL parameter", argument)
	}
}

func runtimeArgumentBytes(value any) int {
	switch value := value.(type) {
	case *string:
		if value == nil {
			return 4
		}
		return len(*value)
	case *query.Number:
		if value == nil {
			return 4
		}
		return len(*value)
	case *[]byte:
		if value == nil {
			return 4
		}
		return len(*value)
	default:
		return sqlArgumentBytes(value)
	}
}
