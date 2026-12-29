package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

const replicatedConflictAssignmentLimit = replstore.ConflictAssignmentLimit
const replicatedConflictWorkBytes = replstore.ConflictWorkBytes

var errReplicatedConflictProgram = replstore.ErrConflictProgram

// IsReplicatedConflictProgramError reports whether err indicates that an
// ON CONFLICT DO UPDATE action uses expressions beyond the compact VUC3
// replicated shard template codec.
func IsReplicatedConflictProgramError(err error) bool {
	return replstore.IsConflictProgramError(err)
}

// ReplicatedConflictProgram identifies actions requiring atomic branch evaluation.
func ReplicatedConflictProgram(action *sqlast.InsertConflictUpdate) bool {
	return replstore.ConflictProgram(action)
}

// ValidateReplicatedConflictAction resolves both row namespaces against the
// authenticated declaration and compiles the same projection as local SQL.
func ValidateReplicatedConflictAction(info sqldriver.TableInfo, action *sqlast.InsertConflictUpdate) error {
	cols := make([]replstore.ConflictColumnInfo, len(info.Columns))
	for i, c := range info.Columns {
		cols[i] = replstore.ConflictColumnInfo{
			Path:          c.Path,
			Types:         uint16(c.Types),
			Required:      c.Required,
			DefaultSQL:    c.DefaultSQL,
			GeneratedExpr: c.GeneratedExpr,
		}
	}
	var v *replicatedSQLMutationValidator
	return replstore.ValidateConflictAction(v.conflictHost(), replstore.ConflictTableInfo{
		Name:        info.Name,
		PrimaryKey:  info.PrimaryKey,
		PrimaryKeys: info.PrimaryKeys,
		Columns:     cols,
	}, action)
}

// EncodeReplicatedConflictValue replicates a template and only the parameters it references.
func EncodeReplicatedConflictValue(candidate []byte, action *sqlast.InsertConflictUpdate, args []any, parameterTypes []query.ParameterType) ([]byte, error) {
	var v *replicatedSQLMutationValidator
	return replstore.EncodeConflictValue(v.conflictHost(), candidate, action, args, parameterTypes)
}

// EncodeReplicatedConflictProgram encodes the immutable action and bound values
// shared by every candidate of one INSERT.
func EncodeReplicatedConflictProgram(action *sqlast.InsertConflictUpdate, args []any, parameterTypes []query.ParameterType) ([]byte, error) {
	var v *replicatedSQLMutationValidator
	return replstore.EncodeConflictProgram(v.conflictHost(), action, args, parameterTypes)
}

func openConflictProgram(program []byte) (template, bindings []byte, err error) {
	return replstore.OpenConflictProgram(program)
}

func validateConflictTemplateSchema(action *sqlast.InsertConflictUpdate, schema *store.Schema) error {
	if schema == nil {
		return errReplicatedConflictProgram
	}
	// TODO(seam): ValidateUpsertConflictAction takes unexported *tableMeta; expose a *store.Schema variant (e.g. ValidateUpsertConflictActionForSchema).
	meta := &tableMeta{Schema: &schemaMeta{}}
	for _, field := range schema.Definition().Fields {
		meta.Schema.Fields = append(meta.Schema.Fields, schemaFieldMeta{Path: field.Path, Types: uint16(field.Types), Required: field.Required})
	}
	return sqldriver.ValidateUpsertConflictAction("", "", meta, action)
}

func decodeConflictBindings(bindings []byte, args []any) error {
	return replstore.DecodeConflictBindings(bindings, args)
}

func decodeReplicatedConflictAction(program []byte, schema *store.Schema) (*sqlast.InsertConflictUpdate, error) {
	var v *replicatedSQLMutationValidator
	return replstore.DecodeConflictAction(v.conflictHost(), program, schema)
}

func prepareReplicatedConflict(action *sqlast.InsertConflictUpdate, params []query.ParameterType) (*query.DMLStatement, error) {
	return replstore.PrepareConflict(action, params)
}

type replicatedConflictPlan = replstore.ConflictPlan

func (v *replicatedSQLMutationValidator) conflictPlan(template []byte) (*replicatedConflictPlan, error) {
	plan, err := replstore.EnsureConflictPlan(v.conflictHost(), v.conflict, template, v.schema)
	if err != nil {
		return nil, err
	}
	v.conflict = plan
	return plan, nil
}

// MaterializeConflict evaluates against the participant's atomic snapshot.
func (v *replicatedSQLMutationValidator) MaterializeConflict(key, candidate, program, current []byte, found bool, times *hlc.StatementTimes) ([]byte, bool, replstore.MutationValidation) {
	return replstore.MaterializeConflict(v.conflictHost(), v.mu.Lock, v.mu.Unlock, &v.conflict, v.schema, v.maxDocumentBytes, key, candidate, program, current, found, times)
}
