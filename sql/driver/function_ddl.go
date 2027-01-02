package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/plan"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	jit "github.com/thesyncim/vibeexpr"
)

func (c *conn) prepareFunctionDDL(source string, tree *sqlast.Statement) (*preparedFunctionDDL, error) {
	out := &preparedFunctionDDL{source: source}
	switch tree.Kind {
	case sqlast.KindCreateFunction:
		if tree.CreateFunction == nil {
			return nil, fmt.Errorf("vibedb: invalid CREATE FUNCTION descriptor")
		}
		cp := *tree.CreateFunction
		cp.Params = slices.Clone(tree.CreateFunction.Params)
		out.create = &cp
	case sqlast.KindDropFunction:
		if tree.DropFunction == nil {
			return nil, fmt.Errorf("vibedb: invalid DROP FUNCTION descriptor")
		}
		cp := *tree.DropFunction
		cp.Types = slices.Clone(cp.Types)
		out.drop = &cp
	default:
		return nil, fmt.Errorf("vibedb: statement is not function DDL")
	}
	return out, nil
}

func (c *conn) execFunctionDDL(ctx context.Context, prepared *preparedFunctionDDL) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared function DDL")
	}
	if c.inActiveTx() {
		return nil, ErrDDLInTransaction
	}
	if c.memory == nil {
		if err := lockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		defer c.db.mu.Unlock()
		if c.db.closed {
			return nil, sqldriver.ErrBadConn
		}
		if err := c.db.settleCatalogLocked(); err != nil {
			return nil, err
		}
	}
	if handled, err := c.changeTriggerFunctionLocked(prepared); handled || err != nil {
		return result{}, err
	}
	if c.memory != nil && c.memory.routines == nil {
		c.memory.routines = newFunctionRegistry()
		c.exec.Options.CustomFuncs = c.memory.routines
	}
	reg := c.functionRegistry()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	cur := reg.snap.Load()
	var next []compiledPlan
	switch {
	case prepared.create != nil:
		stmt := prepared.create
		name := lowerASCIIOwned(strings.TrimSpace(stmt.Name))
		idx, old := cur.findPlan(name)
		if stmt.Language != "plan" {
			if old != nil {
				return nil, duplicateRoutine(name)
			}
			if c.memory != nil {
				return nil, &routineError{"0A000", "stored SQL functions require a persistent database"}
			}
			return result{}, c.db.execCreateSQLFuncLocked(reg, cur, stmt, prepared.source)
		}
		if stmt.Schema != "" && !eqPublicASCII(stmt.Schema) {
			return nil, &routineError{"3F000", "plan functions require the public schema"}
		}
		if !stmt.Strict {
			return nil, &routineError{"0A000", "plan functions require STRICT"}
		}
		if reg.HasFunc(name) && (old == nil || !stmt.OrReplace) {
			return nil, duplicateRoutine(name)
		}
		if old == nil && len(cur.plans) >= maxPlans {
			return nil, &routineError{"54000", "too many plan functions"}
		}
		fn, err := parsePlan(name, stmt.Source, c.exec.Options.Extensions)
		if err != nil {
			return nil, err
		}
		if len(stmt.Params) != fn.Arity() || stmt.ReturnType != planType(fn.ReturnKind()) {
			return nil, &routineError{"42P13", "plan signature does not match declaration"}
		}
		for i, arg := range stmt.Params {
			if arg.Type != planType(fn.InputKind(i)) {
				return nil, &routineError{"42P13", fmt.Sprintf("plan argument %d requires %s", i+1, planType(fn.InputKind(i)))}
			}
		}
		if old != nil && !sameSignature(old.fn, fn) {
			return nil, &routineError{"42P13", "cannot change function signature with OR REPLACE"}
		}
		fn, err = reg.bindPlan(fn)
		if err != nil {
			return nil, err
		}
		next = slices.Clone(cur.plans)
		entry := compiledPlan{name, fn}
		if old != nil {
			next[idx] = entry
		} else {
			idx, _ = slices.BinarySearchFunc(next, name, comparePlanName)
			next = slices.Insert(next, idx, entry)
		}
	case prepared.drop != nil:
		stmt := prepared.drop
		if c.db != nil {
			if dropped, err := c.db.tryDropSQLFuncLocked(reg, cur, stmt); dropped || err != nil {
				return result{}, err
			}
		}
		name := lowerASCIIOwned(strings.TrimSpace(stmt.Name))
		idx, old := cur.findPlan(name)
		if old == nil || stmt.Schema != "" && !eqPublicASCII(stmt.Schema) || stmt.HasArity && !matchesParams(old.fn, stmt.Types) {
			if stmt.IfExists {
				return result{}, nil
			}
			return nil, &routineError{"42883", fmt.Sprintf("function %q does not exist", name)}
		}
		next = slices.Delete(slices.Clone(cur.plans), idx, idx+1)
	default:
		return nil, fmt.Errorf("vibedb: missing function operation")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var persistErr error
	if c.db != nil {
		if err := c.db.persistPlansLocked(next); errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			// Readers must see the renamed catalog even when its durability is uncertain.
			persistErr = err
		} else if err != nil {
			return nil, err
		}
		c.db.advanceLayoutEpochLocked()
	} else {
		c.temps.epoch++
	}
	reg.snap.Store(buildFunctionSnapshot(next, cur.sql))
	return result{}, persistErr
}

func duplicateRoutine(name string) error {
	return &routineError{"42723", fmt.Sprintf("function %q already exists", name)}
}

func planType(k ext.Kind) string {
	switch k {
	case ext.KindInt64:
		return "BIGINT"
	case ext.KindFloat64:
		return "DOUBLE"
	case ext.KindBool:
		return "BOOLEAN"
	}
	return ""
}

func matchesParams(fn *plan.Program, types []string) bool {
	if len(types) != fn.Arity() {
		return false
	}
	for i, t := range types {
		if t != planType(fn.InputKind(i)) {
			return false
		}
	}
	return true
}

func sameSignature(a, b *plan.Program) bool {
	if a.Arity() != b.Arity() || a.ReturnKind() != b.ReturnKind() {
		return false
	}
	for i := range a.Arity() {
		if a.InputKind(i) != b.InputKind(i) {
			return false
		}
	}
	return true
}

func comparePlanName(p compiledPlan, name string) int { return strings.Compare(p.name, name) }

func parsePlan(name, source string, m *ext.Manager) (*plan.Program, error) {
	if !plan.ValidName(name) {
		return nil, &routineError{"42602", "invalid plan function name"}
	}
	if m.Registry().DeclaresScalar(name) || sqlast.IsBuiltinScalar(name) {
		return nil, duplicateRoutine(name)
	}
	p, err := plan.Parse(source)
	if err != nil {
		return nil, &routineError{"42P13", fmt.Sprintf("invalid plan for %q: %v", name, err)}
	}
	return p, nil
}

func (r *functionRegistry) bindPlan(p *plan.Program) (*plan.Program, error) {
	if p.GraphName() != "" {
		return p, nil
	}
	if r.cache == nil {
		r.cache = jit.NewCodeCache(4 << 20)
	}
	return p.Bind(r.cache)
}
