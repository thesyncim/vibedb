package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

// ChangeTriggerFunction decides one CREATE or DROP of a trigger function whose
// body is old, empty when there is none. used asks whether a trigger runs it.
// The new body is empty when the function is dropped; changed is false when
// DROP IF EXISTS matched nothing.
func ChangeTriggerFunction(
	create *ast.CreateFunctionStmt, drop *ast.DropFunctionStmt, old string, used func(name string) (bool, error),
) (body string, changed bool, err error) {
	var name string
	if create != nil {
		name = create.Name
		if old != "" && !create.OrReplace {
			return "", false, &wasmFuncError{"42723", "trigger function already exists: " + name}
		}
		if _, err := sqlfunc.CompileTrigger(create.Source); err != nil {
			return "", false, &wasmFuncError{"0A000", err.Error()}
		}
		body = strings.Clone(create.Source)
	} else {
		name = drop.Name
		if old == "" || drop.HasArity && drop.Arity != 0 {
			if drop.IfExists {
				return old, false, nil
			}
			return "", false, missingTriggerFunction(name)
		}
	}
	if old != "" {
		if bound, err := used(name); err != nil {
			return "", false, err
		} else if bound {
			return "", false, &wasmFuncError{"2BP01", "drop dependent triggers before changing function " + name}
		}
	}
	return body, true, nil
}

func missingTriggerFunction(name string) error {
	return &wasmFuncError{"42883", "trigger function does not exist: " + name}
}

// TriggerTable is what CREATE TRIGGER and DROP TRIGGER read of their table.
type TriggerTable struct {
	Triggers    []TriggerInfo
	PrimaryKey  string
	PrimaryKeys []string
	// Declared reports a row table with declared columns.
	Declared  bool
	Generated bool // the table has a generated column
	// Column finds a top-level column.
	Column func(name string) (generated, found bool)
}

// Change decides one CREATE or DROP TRIGGER. old is the trigger it replaces or
// drops, next the one it creates; both are nil when DROP IF EXISTS matched
// nothing. function resolves the trigger's function.
func (t *TriggerTable) Change(
	s *ast.Statement, function func(name string) (*sqlfunc.Trigger, error),
) (old, next *TriggerInfo, err error) {
	find := func(name string) *TriggerInfo {
		if i := slices.IndexFunc(t.Triggers, func(tr TriggerInfo) bool { return tr.Name == name }); i >= 0 {
			return &t.Triggers[i]
		}
		return nil
	}
	if drop := s.DropTrigger; drop != nil {
		if old = find(drop.Name); old == nil && !drop.IfExists {
			return nil, nil, &wasmFuncError{"42704", "trigger does not exist: " + drop.Name}
		}
		return old, nil, nil
	}
	create := s.CreateTrigger
	if create == nil || !t.Declared {
		return nil, nil, &wasmFuncError{"0A000", "trigger requires a declared row table"}
	}
	old = find(create.Name)
	if old != nil && !create.Replace {
		return nil, nil, &wasmFuncError{"42710", "trigger already exists: " + create.Name}
	}
	if old == nil && len(t.Triggers) >= maxTableTriggers {
		return nil, nil, &wasmFuncError{"54000", "too many triggers on table"}
	}
	fn, err := function(create.Function)
	if err != nil {
		return nil, nil, err
	}
	for _, name := range fn.Columns {
		if generated, found := t.Column(name); !found {
			return nil, nil, &wasmFuncError{"42703", "NEW has no column " + name}
		} else if generated {
			return nil, nil, &wasmFuncError{"0A000", "BEFORE trigger cannot read a generated column"}
		}
	}
	tr, err := BindRowTrigger(create, fn, t.PrimaryKey, t.PrimaryKeys, t.Generated)
	if err != nil {
		return nil, nil, err
	}
	return old, &tr, nil
}
