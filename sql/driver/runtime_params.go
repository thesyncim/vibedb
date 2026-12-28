package driver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert.Source != nil {
			markInsertSourceDocumentParams(kinds, statement.Insert.Source)
		} else if len(statement.Insert.Columns) == 0 {
			for i := range statement.Insert.Rows {
				if len(statement.Insert.Rows[i].Values) != 0 {
					markDocumentParam(kinds, statement.Insert.Rows[i].Values[0])
				}
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) == 0 {
			markDocumentParam(kinds, statement.Update.Doc)
		}
	}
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
	record := func(operand sqlast.Operand) {
		if operand.Kind != sqlast.OperandParam || operand.Ordinal < 0 ||
			operand.Ordinal >= len(kinds) || kinds[operand.Ordinal] != ParamDocument {
			return
		}
		if positions == nil {
			positions = make([]int, len(kinds))
		}
		positions[operand.Ordinal] = operand.Pos + 1
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert.Source != nil {
			if statement.Insert.Source.Set != nil {
				recordInsertSourceDocumentPositions(
					statement.Insert.Source.Set.Root, record,
				)
			}
		} else if len(statement.Insert.Columns) == 0 {
			for i := range statement.Insert.Rows {
				if len(statement.Insert.Rows[i].Values) != 0 {
					record(statement.Insert.Rows[i].Values[0])
				}
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) == 0 {
			record(statement.Update.Doc)
		}
	}
	return positions
}

func recordInsertSourceDocumentPositions(
	expression *sqlast.SetExpr,
	record func(sqlast.Operand),
) {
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
				record(values[0].Operand)
			}
		}
	case sqlast.SetBinaryExpr:
		recordInsertSourceDocumentPositions(expression.Left, record)
		recordInsertSourceDocumentPositions(expression.Right, record)
	case sqlast.SetGroupExpr:
		recordInsertSourceDocumentPositions(expression.Child, record)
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

// markInsertSourceDocumentParams marks only VALUES leaves that directly feed
// the one-column INSERT query result. VALUES is scalar everywhere else: a
// standalone VALUES statement, a SELECT predicate, and a set tail retain
// ordinary SQL parameter inference. Binary and grouped set nodes preserve the
// one-column ordinal contract, so all of their VALUES leaves are document
// producers while SELECT-leaf predicate parameters remain scalar.
func markInsertSourceDocumentParams(kinds []ParamKind, source *sqlast.SelectStmt) {
	if source == nil || source.Set == nil || source.Set.Root == nil ||
		source.Set.Root.Columns != 1 {
		return
	}
	markInsertSourceSetDocumentParams(kinds, source.Set.Root)
}

func markInsertSourceSetDocumentParams(kinds []ParamKind, expression *sqlast.SetExpr) {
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
				markDocumentParam(kinds, values[0].Operand)
			}
		}
	case sqlast.SetBinaryExpr:
		markInsertSourceSetDocumentParams(kinds, expression.Left)
		markInsertSourceSetDocumentParams(kinds, expression.Right)
	case sqlast.SetGroupExpr:
		markInsertSourceSetDocumentParams(kinds, expression.Child)
	}
}

func markDocumentParam(kinds []ParamKind, operand sqlast.Operand) {
	if operand.Kind == sqlast.OperandParam &&
		operand.Ordinal >= 0 && operand.Ordinal < len(kinds) {
		kinds[operand.Ordinal] = ParamDocument
	}
}

// runtimeValues validates and copies caller-owned interface headers into the
// connection arena. queryRows and stmt.exec may clear the returned slice; they
// can therefore never mutate the caller's args slice.
func (c *conn) runtimeValuesOrdered(kinds []ParamKind, order []int, expectedInputs int, values []any) ([]any, error) {
	if len(values) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(values))
	}
	if len(order) == 0 {
		return c.runtimeValues(kinds, values)
	}
	if cap(c.runtimeArgs) < len(order) {
		c.runtimeArgs = make([]any, len(order))
	} else if len(c.runtimeArgs) > len(order) {
		clear(c.runtimeArgs[len(order):])
	}
	expanded := c.runtimeArgs[:len(order)]
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(values) {
			clear(expanded)
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(values))
		}
		expanded[i] = values[paramNum-1]
	}
	res, err := c.runtimeValues(kinds, expanded)
	clear(expanded)
	return res, err
}

func (c *conn) runtimeValues(kinds []ParamKind, values []any) ([]any, error) {
	if cap(c.args) < len(values) {
		c.args = make([]any, len(values))
	} else if len(c.args) > len(values) {
		clear(c.args[len(values):])
	}
	c.args = c.args[:len(values)]
	clear(c.args)

	total := 0
	for i, value := range values {
		normalized, err := normalizeRuntimeValue(value)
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

func normalizeRuntimeValue(argument any) (any, error) {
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
		return formatCanonicalTimestampUTC(value), nil
	case *time.Time:
		if value == nil {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(*value), nil
	case stdsql.NullTime:
		if !value.Valid {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(value.Time), nil
	case *stdsql.NullTime:
		if value == nil || !value.Valid {
			return nil, nil
		}
		return formatCanonicalTimestampUTC(value.Time), nil
	default:
		return nil, fmt.Errorf(
			"vibedb: cannot bind %T as a SQL parameter", argument)
	}
}

func runtimeArgumentBytes(value any) int {
	switch value := value.(type) {
	case string:
		return len(value)
	case []byte:
		return len(value)
	case query.Number:
		return len(value)
	case vibejson.RawValue:
		return len(value.Bytes())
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
	case nil:
		return 4
	default:
		return 8
	}
}
