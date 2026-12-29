package driver

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"

	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

// ErrNotImmutable refuses a generation expression whose result the row alone
// does not determine (PostgreSQL 42P17).
var ErrNotImmutable = errors.New("vibedb: generation expression is not immutable")

// exprDependence is what a function's result depends on besides its arguments.
type exprDependence uint8

const (
	// dependsClock results are fixed by the statement's times, which a
	// replicated entry carries.
	dependsClock exprDependence = 1 << iota
	// dependsSession results differ between sessions.
	dependsSession
	// dependsLocal results are new at every call and node: randomness and
	// sequences.
	dependsLocal
)

func functionDependence(name string) exprDependence {
	switch name {
	case "now", "transaction_timestamp", "statement_timestamp", "clock_timestamp",
		"current_timestamp", "localtimestamp", "current_time", "localtime", "current_date":
		return dependsClock
	case "current_user", "session_user", "current_role", "current_catalog", "current_database":
		return dependsSession
	case "gen_random_uuid", "gen_random_bytes", "gen_salt",
		"uuid_generate_v1", "uuid_generate_v1mc", "uuid_generate_v4",
		"nextval", "currval", "lastval", "setval",
		"current_setting", "set_config":
		return dependsLocal
	}
	return 0
}

// selectDependence returns what the functions of one SELECT depend on, and
// the first function with a dependence in want.
func selectDependence(sqlText string, want exprDependence) (all exprDependence, name string, err error) {
	stmt, err := sqlast.ParseStatement(sqlText)
	if err != nil {
		return 0, "", err
	}
	err = sqlast.WalkScalars(stmt.Select, func(e *sqlast.ScalarExpr) error {
		if e.Kind != sqlast.ScalarFunc {
			return nil
		}
		d := functionDependence(e.Value.Text)
		if name == "" && d&want != 0 {
			name = e.Value.Text
		}
		all |= d
		return nil
	})
	return all, name, err
}

// replayEnv is the environment in which a replica evaluates a row's rules.
func replayEnv(times *hlc.StatementTimes) ExprEnv {
	env := ExprEnv{Replay: true}
	if times != nil {
		env.Clock = query.Clock{Transaction: times.Transaction(), Statement: times.Statement(), Submitted: times.Submitted()}
	}
	return env
}

// ReadsClock reports whether a CHECK or predicate trigger of the table reads
// the clock, so that every row written to it must carry its statement's times.
func (c *ClusterTableConstraints) ReadsClock() bool {
	return c != nil && c.meta.readsClock()
}

// ConflictReadsClock is ReadsClock for a row that carries a conflict program.
// Its SET result also passes the input functions of date and time columns,
// which accept 'now' and 'today'.
func (c *ClusterTableConstraints) ConflictReadsClock() bool {
	return c != nil && (c.meta.readsClock() || c.meta.typedInputReadsClock())
}

func (m *tableMeta) readsClock() bool {
	cc := m.compiledConstraintsFor()
	return cc != nil && cc.readsClock
}

func (m *tableMeta) typedInputReadsClock() bool {
	for _, col := range m.typedColumns() {
		if col.kind == typedDate || col.kind == typedTime || col.kind == typedTimeTZ {
			return true
		}
	}
	return false
}

// BindConflictDefaults replaces every SET column = DEFAULT of an ON CONFLICT
// action with the value the default has for this statement, so that replicas
// store it instead of evaluating it. A default that is new for each row, and a
// generated column, have no single value: the action then needs the
// interactive transaction, which [IsReplicatedConflictProgramError] reports.
func BindConflictDefaults(action *sqlast.InsertConflictUpdate, constraints *ClusterTableConstraints, maxBytes int, env ExprEnv) (*sqlast.InsertConflictUpdate, error) {
	bound := action
	for i := range action.Assignments {
		if action.Assignments[i].Expr != nil || action.Assignments[i].Value.Kind != sqlast.OperandDefault {
			continue
		}
		if bound == action {
			owned := *action
			owned.Assignments = append([]sqlast.UpdateAssignment(nil), action.Assignments...)
			bound = &owned
		}
		value := sqlast.Operand{Kind: sqlast.OperandNull}
		if constraints != nil {
			column := action.Assignments[i].Column
			if constraints.meta.isGeneratedColumn(column) || constraints.meta.defaultPerRow(column) {
				return nil, errReplicatedConflictProgram
			}
			raw, err := constraints.meta.resolveUpdateAssignmentDefault(column, maxBytes, env)
			if err != nil {
				return nil, err
			}
			if value, err = decodeConflictConstant(raw); err != nil {
				return nil, err
			}
		}
		value.Pos = action.Assignments[i].Value.Pos
		bound.Assignments[i].Value = value
	}
	return bound, nil
}

// DefaultsPerRow reports a table with a column whose DEFAULT is new for
// every row, such as a sequence.
func (c *ClusterTableConstraints) DefaultsPerRow() bool {
	return c != nil && c.meta != nil && c.meta.compiledConstraintsFor().perRow
}

// defaultPerRow reports a column whose DEFAULT is new for every row.
func (m *tableMeta) defaultPerRow(column string) bool {
	if m == nil || m.Schema == nil {
		return false
	}
	pointer := string(appendUpdateColumnPointer(nil, column))
	return slices.ContainsFunc(m.Schema.Fields, func(f schemaFieldMeta) bool { return f.Path == pointer && f.defaultPerRow() })
}

func (f *schemaFieldMeta) defaultPerRow() bool {
	if f.Identity != "" {
		return true
	}
	if f.DefaultSQL == "" {
		return false
	}
	if _, static := parseStaticDefaultLiteralJSON(f.DefaultSQL); static {
		return false
	}
	all, _, err := selectDependence("SELECT "+f.DefaultSQL, 0)
	return err != nil || all&dependsLocal != 0
}

// refuseLocalPredicate refuses a cluster rule that replicas cannot evaluate
// alike, before it can refuse a write.
func refuseLocalPredicate(text string, pos int, rule, predicate, selectSQL string) error {
	_, name, err := selectDependence(selectSQL, dependsLocal)
	if err != nil || name == "" {
		return err
	}
	return sqlast.NewFeatureNotSupportedError(text, pos, fmt.Sprintf(
		"%s (%s) calls %s(), which returns a different value on every replica, and is not supported on the cluster endpoint",
		rule, predicate, name))
}

func decodeConflictConstant(value []byte) (sqlast.Operand, error) {
	if err := vibejson.Validate(value); err != nil {
		return sqlast.Operand{}, errReplicatedConflictProgram
	}
	raw := vibejson.RawValue{Src: value}
	switch raw.Kind() {
	case jsondoc.Null:
		return sqlast.Operand{Kind: sqlast.OperandNull}, nil
	case jsondoc.Bool:
		b, ok := raw.Bool()
		if !ok {
			return sqlast.Operand{}, errReplicatedConflictProgram
		}
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: b}, nil
	case jsondoc.Number:
		text, ok := raw.NumberText()
		if !ok {
			return sqlast.Operand{}, errReplicatedConflictProgram
		}
		return sqlast.Operand{Kind: sqlast.OperandNumber, Text: text}, nil
	case jsondoc.String:
		text, ok, err := raw.Text()
		if err != nil || !ok {
			return sqlast.Operand{}, errReplicatedConflictProgram
		}
		return sqlast.Operand{Kind: sqlast.OperandString, Text: text}, nil
	default:
		return sqlast.Operand{}, errReplicatedConflictProgram
	}
}
