package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type explainSQLSetDocument struct {
	Version uint8             `json:"version"`
	Plan    explainSQLSetPlan `json:"plan"`
}

type explainSQLSetPlan struct {
	Node       string             `json:"node"`
	AccessPath string             `json:"access_path"`
	Engine     string             `json:"engine,omitempty"`
	Scope      string             `json:"scope"`
	Output     []string           `json:"output"`
	Expression *explainSQLSetNode `json:"expression"`
	Tail       *explainSQLSetTail `json:"tail,omitempty"`
	CTEs       []explainCTE       `json:"ctes,omitempty"`
	Analyze    *explainAnalyze    `json:"analyze,omitempty"`
}

type explainSQLSetNode struct {
	Kind       string             `json:"kind"`
	Operation  string             `json:"operation,omitempty"`
	Table      string             `json:"table,omitempty"`
	AccessPath string             `json:"access_path,omitempty"`
	Output     []string           `json:"output,omitempty"`
	Rows       int                `json:"rows,omitempty"`
	Left       *explainSQLSetNode `json:"left,omitempty"`
	Right      *explainSQLSetNode `json:"right,omitempty"`
	Child      *explainSQLSetNode `json:"child,omitempty"`
	Tail       *explainSQLSetTail `json:"tail,omitempty"`
}

type explainSQLSetTail struct {
	OrderBy []string `json:"order_by,omitempty"`
	Limit   *int     `json:"limit,omitempty"`
	Offset  *int     `json:"offset,omitempty"`
}

func (r *statementSetSQL) explain(
	options ExplainOptions,
	analysis *ExplainAnalysis,
) (string, error) {
	if r == nil || r.descriptor == nil {
		return "", queryExplainError("query: cannot explain a released set statement")
	}
	expression, err := r.explainExpr(r.expression, options)
	if err != nil {
		return "", err
	}
	scope := "logical"
	if options.IndexCatalogKnown {
		scope = "source-aware"
	}
	analyze := analysis.explainAnalyze()
	engine := ""
	if analyze != nil {
		engine = analyze.Engine
	}
	document := explainSQLSetDocument{Version: 1, Plan: explainSQLSetPlan{
		Node: "set", AccessPath: "bounded-set-tree", Engine: engine, Scope: scope,
		Output: r.Columns(), Expression: expression, Tail: r.explainTail(),
		CTEs: r.explainCTEs(), Analyze: analyze,
	}}
	encoded, err := vibejson.Marshal(&document)
	if err != nil {
		return "", err
	}
	return byteview.String(encoded), nil
}

func (r *statementSetSQL) explainExpr(
	expr *sqlast.SetExpr,
	options ExplainOptions,
) (*explainSQLSetNode, error) {
	if expr == nil {
		return nil, fmt.Errorf("query: cannot explain a nil set node: %w", ErrSetTreePlan)
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		kind, label := "scan", "leaf"
		if expr.Kind == sqlast.SetTableExpr {
			kind, label = "table", "TABLE leaf"
		}
		leaf := r.findLeaf(expr.Select)
		if leaf == nil {
			return nil, fmt.Errorf("query: set explain lost a prepared %s: %w", label, ErrSetTreePlan)
		}
		plan, err := leaf.explainSourcePlan()
		if err != nil {
			return nil, err
		}
		return &explainSQLSetNode{
			Kind: kind, Table: leaf.Table(), Output: leaf.Columns(),
			AccessPath: plan.where.explainAccessPath(plan.valuePaths, len(plan.joins), options),
		}, nil

	case sqlast.SetValuesExpr:
		value := r.findValues(expr)
		if value == nil {
			return nil, fmt.Errorf("query: set explain lost a prepared VALUES leaf: %w", ErrSetTreePlan)
		}
		return &explainSQLSetNode{
			Kind: "values", AccessPath: "constructed-rows",
			Output: value.Columns(), Rows: value.rows,
		}, nil

	case sqlast.SetBinaryExpr:
		left, err := r.explainExpr(expr.Left, options)
		if err != nil {
			return nil, err
		}
		right, err := r.explainExpr(expr.Right, options)
		if err != nil {
			return nil, err
		}
		operation, err := explainSetSQLOperation(expr.Operation)
		if err != nil {
			return nil, err
		}
		return &explainSQLSetNode{
			Kind: "operation", Operation: operation, Left: left, Right: right,
		}, nil

	case sqlast.SetGroupExpr:
		if expr.Tail == nil {
			child, err := r.explainExpr(expr.Child, options)
			if err != nil {
				return nil, err
			}
			return &explainSQLSetNode{Kind: "group", Child: child}, nil
		}
		if group := r.findGroup(expr); group != nil {
			child, err := group.explainExpr(group.expression, options)
			if err != nil {
				return nil, err
			}
			return &explainSQLSetNode{
				Kind: "group", Child: child, Tail: group.explainTail(),
			}, nil
		}
		if expr.Child != nil && expr.Child.Kind == sqlast.SetSelectExpr {
			if leaf := r.findLeaf(expr.Child.Select); leaf != nil {
				plan, err := leaf.explainSourcePlan()
				if err != nil {
					return nil, err
				}
				child := &explainSQLSetNode{
					Kind: "scan", Table: leaf.Table(), Output: leaf.Columns(),
					AccessPath: plan.where.explainAccessPath(plan.valuePaths, len(plan.joins), options),
				}
				return &explainSQLSetNode{
					Kind: "group", Child: child, Tail: explainSetTailAST(expr.Tail, nil, nil),
				}, nil
			}
		}
		return nil, fmt.Errorf("query: set explain lost a prepared group: %w", ErrSetTreePlan)

	default:
		return nil, fmt.Errorf("query: cannot explain set node kind %d: %w", expr.Kind, ErrSetTreePlan)
	}
}

func explainSetSQLOperation(operation sqlast.SetOperation) (string, error) {
	if meta, ok := lookupSetSQLOp(operation); ok {
		return meta.explain, nil
	}
	return "", fmt.Errorf("query: cannot explain set operation %d: %w", operation, ErrSetTreePlan)
}

func (r *statementSetSQL) explainTail() *explainSQLSetTail {
	if r == nil || r.tail == nil {
		return nil
	}
	var limit, offset *int
	if r.hasLimit {
		l := r.limit
		limit = &l
	}
	if r.offset != 0 || r.tail.Offset != nil {
		o := r.offset
		offset = &o
	}
	return explainSetTailAST(r.tail, limit, offset)
}

func explainSetTailLimit(v *int, op *sqlast.Operand, label string) *int {
	if v == nil && op != nil && op.Kind == sqlast.OperandNumber {
		if n, err := rowCount(op, nil, label); err == nil {
			return &n
		}
	}
	return v
}

func explainSetTailAST(t *sqlast.SetTail, limit, offset *int) *explainSQLSetTail {
	if t == nil {
		return nil
	}
	tail := &explainSQLSetTail{Limit: explainSetTailLimit(limit, t.Limit, "LIMIT"), Offset: explainSetTailLimit(offset, t.Offset, "OFFSET")}
	for i := range t.OrderBy {
		term := &t.OrderBy[i]
		dir := " ASC"
		if term.Desc {
			dir = " DESC"
		}
		if term.Nulls == sqlast.WindowNullsFirst {
			dir += " NULLS FIRST"
		} else if term.Nulls == sqlast.WindowNullsLast {
			dir += " NULLS LAST"
		}
		tail.OrderBy = append(tail.OrderBy, term.Name+dir)
	}
	return tail
}

func (r *statementSetSQL) findLeaf(tree *sqlast.SelectStmt) *Statement {
	for i := range r.leaves {
		if r.leaves[i].tree == tree {
			return r.leaves[i].stmt
		}
	}
	return nil
}

func (r *statementSetSQL) findGroup(expr *sqlast.SetExpr) *statementSetSQL {
	for i := range r.groups {
		if r.groups[i].expr == expr {
			return r.groups[i].runner
		}
	}
	return nil
}

func (r *statementSetSQL) findValues(expr *sqlast.SetExpr) *setSQLValuesRunner {
	for i := range r.values {
		if r.values[i].expr == expr {
			return &r.values[i].runner
		}
	}
	return nil
}

func (r *statementSetSQL) explainCTEs() []explainCTE {
	for i := range r.leaves {
		if ctes := r.leaves[i].stmt.explainCTEs(); len(ctes) != 0 {
			return ctes
		}
	}
	for i := range r.groups {
		if ctes := r.groups[i].runner.explainCTEs(); len(ctes) != 0 {
			return ctes
		}
	}
	return nil
}
