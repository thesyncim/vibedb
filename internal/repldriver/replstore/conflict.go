package replstore

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// IsConflictProgramError reports whether err indicates that an ON CONFLICT DO UPDATE
// action uses expressions beyond the compact VUC3 replicated shard template codec.
func IsConflictProgramError(err error) bool {
	return errors.Is(err, ErrConflictProgram)
}

// ConflictProgram identifies actions requiring atomic branch evaluation.
// An unconditional whole-document replacement retains the ordinary put path.
func ConflictProgram(action *sqlast.InsertConflictUpdate) bool {
	if action == nil || len(action.Assignments) > ConflictAssignmentLimit {
		return false
	}
	if len(action.Assignments) == 0 {
		return action.WholeDocument() && action.Where != nil
	}
	for _, assignment := range action.Assignments {
		if assignment.Expr != nil {
			if assignment.Value.Kind != sqlast.OperandExpression {
				return false
			}
			continue
		}
		switch assignment.Value.Kind {
		case sqlast.OperandNull, sqlast.OperandString, sqlast.OperandNumber, sqlast.OperandBool, sqlast.OperandParam, sqlast.OperandExcluded, sqlast.OperandDefault:
		default:
			return false
		}
	}
	return true
}

// ValidateConflictAction resolves both row namespaces against the authenticated
// declaration and compiles the same projection as local SQL.
func ValidateConflictAction(h ConflictHost, info ConflictTableInfo, action *sqlast.InsertConflictUpdate) error {
	if !ConflictProgram(action) {
		return ErrConflictProgram
	}
	if err := h.ValidateUpsertAction(info.Name, info.Name, info.PrimaryKey, info.PrimaryKeys, info.Columns, action); err != nil {
		return err
	}
	action, err := h.BindConflictDefaults(action)
	if err != nil {
		return err
	}
	template, _, err := EncodeConflictTemplate(action, nil, h.ValidJSONNumber)
	if err != nil {
		return err
	}
	action, params, err := DecodeConflictTemplate(template, h.ValidJSONNumber)
	if err != nil {
		return err
	}
	statement, err := PrepareConflict(action, params)
	if statement != nil {
		statement.Release()
	}
	return err
}

// EncodeConflictValue replicates a template and only the parameters it references.
func EncodeConflictValue(h ConflictHost, candidate []byte, action *sqlast.InsertConflictUpdate, args []any, parameterTypes []query.ParameterType) ([]byte, error) {
	program, err := EncodeConflictProgram(h, action, args, parameterTypes)
	if err != nil {
		return nil, err
	}
	return replication.AppendConflictValue(nil, candidate, program)
}

// EncodeConflictProgram encodes the immutable action and bound values shared by
// every candidate of one INSERT.
func EncodeConflictProgram(h ConflictHost, action *sqlast.InsertConflictUpdate, args []any, parameterTypes []query.ParameterType) ([]byte, error) {
	if !ConflictProgram(action) {
		return nil, ErrConflictProgram
	}
	template, ordinals, err := EncodeConflictTemplate(action, parameterTypes, h.ValidJSONNumber)
	if err != nil {
		return nil, err
	}
	program := binary.LittleEndian.AppendUint32(nil, uint32(len(template)))
	program = append(program, template...)
	var bindingsBuf [8][]byte
	var bindings [][]byte
	if len(ordinals) <= len(bindingsBuf) {
		bindings = bindingsBuf[:len(ordinals)]
	} else {
		bindings = make([][]byte, len(ordinals))
	}
	var arena []byte
	for dense, ordinal := range ordinals {
		value, err := h.EncodeAssignmentScalar(sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: ordinal}, args)
		if err != nil {
			return nil, err
		}
		start := len(arena)
		arena, err = vibejson.AppendCanonicalize(arena, value)
		if err != nil {
			return nil, err
		}
		end := len(arena)
		value = arena[start:end:end]
		if _, err = decodeConflictConstant(value); err != nil {
			return nil, err
		}
		bindings[dense] = value
	}
	for _, value := range bindings {
		if len(program) > replication.MaxMutationValueBytes-4-len(value) {
			return nil, ErrConflictProgram
		}
		program = binary.LittleEndian.AppendUint32(program, uint32(len(value)))
		program = append(program, value...)
	}
	return program, nil
}

func decodeConflictConstant(value []byte) (sqlast.Operand, error) {
	if len(value) == 0 {
		return sqlast.Operand{}, ErrConflictProgram
	}
	switch {
	case bytes.Equal(value, []byte("null")):
		return sqlast.Operand{Kind: sqlast.OperandNull}, nil
	case bytes.Equal(value, []byte("true")):
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}, nil
	case bytes.Equal(value, []byte("false")):
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: false}, nil
	case value[0] == '"':
		var text string
		if err := vibejson.Unmarshal(value, &text); err != nil {
			return sqlast.Operand{}, ErrConflictProgram
		}
		return sqlast.Operand{Kind: sqlast.OperandString, Text: text}, nil
	case value[0] == '-' || (value[0] >= '0' && value[0] <= '9'):
		return sqlast.Operand{Kind: sqlast.OperandNumber, Text: string(value)}, nil
	default:
		return sqlast.Operand{}, ErrConflictProgram
	}
}

// OpenConflictProgram splits an encoded conflict program into template and bindings slices.
func OpenConflictProgram(program []byte) (template, bindings []byte, err error) {
	if len(program) < 8 || len(program) > replication.MaxMutationValueBytes {
		return nil, nil, ErrConflictProgram
	}
	n := uint64(binary.LittleEndian.Uint32(program[:4]))
	if n < 4 || n > uint64(len(program)-4) {
		return nil, nil, ErrConflictProgram
	}
	return program[4 : 4+int(n) : 4+int(n)], program[4+int(n):], nil
}

// DecodeConflictBindings decodes length-prefixed canonical JSON parameter bindings into args.
func DecodeConflictBindings(bindings []byte, args []any) error {
	for i := range args {
		if len(bindings) < 4 {
			return ErrConflictProgram
		}
		n := uint64(binary.LittleEndian.Uint32(bindings[:4]))
		bindings = bindings[4:]
		if n == 0 || n > uint64(len(bindings)) {
			return ErrConflictProgram
		}
		value, err := decodeConflictConstant(bindings[:int(n)])
		if err != nil {
			return err
		}
		bindings = bindings[int(n):]
		switch value.Kind {
		case sqlast.OperandNull:
			args[i] = nil
		case sqlast.OperandString:
			args[i] = value.Text
		case sqlast.OperandNumber:
			args[i] = query.Number(value.Text)
		case sqlast.OperandBool:
			args[i] = value.Bool
		default:
			return ErrConflictProgram
		}
	}
	if len(bindings) != 0 {
		return ErrConflictProgram
	}
	return nil
}

// DecodeConflictAction validates and decodes a full encoded conflict program against schema.
func DecodeConflictAction(h ConflictHost, program []byte, schema *store.Schema) (*sqlast.InsertConflictUpdate, error) {
	template, bindings, err := OpenConflictProgram(program)
	if err != nil {
		return nil, err
	}
	action, params, err := DecodeConflictTemplate(template, h.ValidJSONNumber)
	if err != nil {
		return nil, err
	}
	if err = h.ValidateTemplateSchema(action, schema); err != nil {
		return nil, err
	}
	if err = DecodeConflictBindings(bindings, make([]any, len(params))); err != nil {
		return nil, err
	}
	return action, nil
}

// PrepareConflict compiles a decoded InsertConflictUpdate AST into a reusable DML statement.
func PrepareConflict(action *sqlast.InsertConflictUpdate, params []query.ParameterType) (*query.DMLStatement, error) {
	return query.PrepareParsedDMLWithParameterTypes("", &sqlast.Statement{Kind: sqlast.KindInsert, Insert: &sqlast.InsertStmt{
		Table: "__vibedb_conflict_input", Params: len(params), OnConflictUpdate: action,
	}}, params)
}

// ConflictPlan holds one cached most-recent compiled conflict template per relation.
type ConflictPlan struct {
	template  []byte
	statement *query.DMLStatement
	args      []any
	exec      query.Exec
}

// Statement returns the cached compiled DML statement.
func (p *ConflictPlan) Statement() *query.DMLStatement {
	if p == nil {
		return nil
	}
	return p.statement
}

// Args returns the reusable parameter binding slice.
func (p *ConflictPlan) Args() []any {
	if p == nil {
		return nil
	}
	return p.args
}

// Release releases retained query resources owned by the cached plan.
func (p *ConflictPlan) Release() {
	if p == nil {
		return
	}
	if p.statement != nil {
		p.statement.Release()
	}
	p.exec.Release()
}

// EnsureConflictPlan reuses cached if template matches, or compiles and replaces it.
func EnsureConflictPlan(h ConflictHost, cached *ConflictPlan, template []byte, schema *store.Schema) (*ConflictPlan, error) {
	if cached != nil && bytes.Equal(cached.template, template) {
		return cached, nil
	}
	action, params, err := DecodeConflictTemplate(template, h.ValidJSONNumber)
	if err != nil {
		return cached, err
	}
	if err = h.ValidateTemplateSchema(action, schema); err != nil {
		return cached, err
	}
	statement, err := PrepareConflict(action, params)
	if err != nil {
		return cached, err
	}
	cached.Release()
	return &ConflictPlan{
		template: bytes.Clone(template), statement: statement, args: make([]any, len(params)),
		exec: query.Exec{Options: query.ExecOptions{Workers: 1, ResultRows: 1,
			MemoryBytes: ConflictWorkBytes, ResultBytes: ConflictWorkBytes,
			IntermediateBytes: ConflictWorkBytes, AggregateBytes: ConflictWorkBytes}},
	}, nil
}

// MaterializeConflict evaluates a conflict program against the participant's atomic snapshot.
// lock and unlock guard cached plan lookup/update after ValidatePutAt returns.
func MaterializeConflict(
	h ConflictHost,
	lock, unlock func(),
	cached **ConflictPlan,
	schema *store.Schema,
	maxDocumentBytes int,
	key, candidate, program, current []byte,
	found bool,
	times *hlc.StatementTimes,
) ([]byte, bool, replicatedstate.MutationValidation) {
	if validation := h.ValidatePutAt(key, candidate, times); validation != replicatedstate.MutationValidationAccept {
		return nil, false, validation
	}
	template, bindings, err := OpenConflictProgram(program)
	if err != nil {
		return nil, false, replicatedstate.MutationValidationInvalid
	}
	if lock != nil {
		lock()
		defer unlock()
	}
	plan, err := EnsureConflictPlan(h, *cached, template, schema)
	if err != nil {
		return nil, false, replicatedstate.MutationValidationInvalid
	}
	*cached = plan
	defer clear(plan.args)
	if err = DecodeConflictBindings(bindings, plan.args); err != nil {
		return nil, false, replicatedstate.MutationValidationInvalid
	}
	if !found {
		if err = plan.statement.ValidateConflictUpdateExpressionBindings(plan.args); err != nil {
			return nil, false, replicatedstate.MutationValidationInvalid
		}
		return candidate, true, replicatedstate.MutationValidationAccept
	}
	value, matched, err := h.MaterializeUpdate(plan.statement, &plan.exec, current, candidate, plan.args, maxDocumentBytes, times)
	if err == nil && matched && h.TypedInputReadsClock() {
		if times == nil {
			return nil, false, replicatedstate.MutationValidationInvalid
		}
		value, err = h.CoerceTypedColumnsAt(value, maxDocumentBytes, times)
	}
	if err == nil && matched {
		value, err = h.ApplyGeneratedColumns(value, maxDocumentBytes)
	}
	if err == nil && matched {
		value, err = h.CanonicalCapturePostimage(value, maxDocumentBytes)
	}
	if h.IsTargetBoundError(err) {
		return nil, false, replicatedstate.MutationValidationTargetBound
	}
	if err != nil {
		return nil, false, replicatedstate.MutationValidationInvalid
	}
	return value, matched, replicatedstate.MutationValidationAccept
}
