package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func colPath(src int, key string) *sqlast.PathExpr {
	return &sqlast.PathExpr{Source: src, Segments: []sqlast.Segment{{Key: key}}}
}

func cmpEqInt(src int, key string, val string) *sqlast.Expr {
	return &sqlast.Expr{
		Kind:  sqlast.ExprCompare,
		Op:    sqlast.OpEq,
		Path:  colPath(src, key),
		Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: val},
	}
}

func cmpEqStr(src int, key string, val string) *sqlast.Expr {
	return &sqlast.Expr{
		Kind:  sqlast.ExprCompare,
		Op:    sqlast.OpEq,
		Path:  colPath(src, key),
		Value: sqlast.Operand{Kind: sqlast.OperandString, Text: val},
	}
}

func boolExpr(v bool) *sqlast.Expr {
	return &sqlast.Expr{Kind: sqlast.ExprConstant, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: v}}
}

func TestComplexRewriteCommonFactorOrExtraction(t *testing.T) {
	// (tenant_id = 7 AND attrs = 'a') OR (tenant_id = 7 AND attrs = 'b')
	// -> tenant_id = 7 AND (attrs = 'a' OR attrs = 'b')
	tenant := cmpEqInt(0, "tenant_id", "7")
	a := cmpEqStr(0, "attrs", "a")
	b := cmpEqStr(0, "attrs", "b")
	stmt := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Name: "entities", Alias: "e"}},
		Where: &sqlast.Expr{
			Kind: sqlast.ExprOr,
			Kids: []*sqlast.Expr{
				{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{tenant, a}},
				{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{cmpEqInt(0, "tenant_id", "7"), b}},
			},
		},
	}
	var sc ComplexRewriteScratch
	res := RewriteComplexQueryAST(stmt, ComplexRewriteOptions{}, &sc)
	if res.Stats.CommonFactorExtractions != 1 {
		t.Fatalf("CommonFactorExtractions=%d, want 1", res.Stats.CommonFactorExtractions)
	}
	if res.Stmt.Where.Kind != sqlast.ExprAnd || len(res.Stmt.Where.Kids) != 2 {
		t.Fatalf("expected AND(tenant, OR(a, b)), got kind=%v len=%d", res.Stmt.Where.Kind, len(res.Stmt.Where.Kids))
	}
	if !exprStructEqual(res.Stmt.Where.Kids[0], tenant) {
		t.Fatalf("expected extracted tenant_id=7 first")
	}
	if res.Stmt.Where.Kids[1].Kind != sqlast.ExprOr || len(res.Stmt.Where.Kids[1].Kids) != 2 {
		t.Fatalf("expected inner OR(a, b), got kind=%v len=%d", res.Stmt.Where.Kids[1].Kind, len(res.Stmt.Where.Kids[1].Kids))
	}
}

// sql3VL models SQL three-valued logic: -1 = UNKNOWN/NULL, 0 = FALSE, 1 = TRUE.
func eval3VL(e *sqlast.Expr, env map[string]int) int {
	switch e.Kind {
	case sqlast.ExprConstant:
		if e.Value.Bool {
			return 1
		}
		return 0
	case sqlast.ExprCompare:
		return env[e.Path.Segments[0].Key]
	case sqlast.ExprIsNull:
		v := env[e.Path.Segments[0].Key]
		isNull := v == -1
		if e.Negated {
			isNull = !isNull
		}
		if isNull {
			return 1
		}
		return 0
	case sqlast.ExprNot:
		v := eval3VL(e.Kids[0], env)
		if v == -1 {
			return -1
		}
		return 1 - v
	case sqlast.ExprAnd:
		hasNull := false
		for _, k := range e.Kids {
			v := eval3VL(k, env)
			if v == 0 {
				return 0
			}
			if v == -1 {
				hasNull = true
			}
		}
		if hasNull {
			return -1
		}
		return 1
	case sqlast.ExprOr:
		hasNull := false
		for _, k := range e.Kids {
			v := eval3VL(k, env)
			if v == 1 {
				return 1
			}
			if v == -1 {
				hasNull = true
			}
		}
		if hasNull {
			return -1
		}
		return 0
	default:
		panic("unexpected expr kind in 3VL test")
	}
}

func TestComplexRewriteBoolean3VLNullSafetyExhaustive(t *testing.T) {
	var sc ComplexRewriteScratch
	x := cmpEqInt(0, "account_id", "1")
	y := cmpEqInt(0, "entity_id", "2")
	z := cmpEqInt(0, "tenant_id", "3")

	// 1. x OR NOT x MUST NOT fold to TRUE when x can be NULL/UNKNOWN!
	stmtOrNot := &sqlast.SelectStmt{
		Where: &sqlast.Expr{
			Kind: sqlast.ExprOr,
			Kids: []*sqlast.Expr{x, {Kind: sqlast.ExprNot, Kids: []*sqlast.Expr{x}}},
		},
	}
	res := RewriteComplexQueryAST(stmtOrNot, ComplexRewriteOptions{}, &sc)
	if _, isConst := isBoolConst(res.Stmt.Where); isConst {
		t.Fatalf("unsafe 3VL fold: nullable (x OR NOT x) folded to constant!")
	}
	// When wrapped in NOT(...), UNKNOWN must still stay UNKNOWN.
	for _, xv := range []int{-1, 0, 1} {
		env := map[string]int{"account_id": xv}
		if got, want := eval3VL(res.Stmt.Where, env), eval3VL(stmtOrNot.Where, env); got != want {
			t.Fatalf("x=%d: got=%d want=%d", xv, got, want)
		}
	}

	// 2. IS NULL OR IS NOT NULL IS 2-valued -> safely folds to TRUE!
	p := colPath(0, "account_id")
	twoVal := &sqlast.SelectStmt{
		Where: &sqlast.Expr{
			Kind: sqlast.ExprOr,
			Kids: []*sqlast.Expr{
				{Kind: sqlast.ExprIsNull, Path: p, Negated: false},
				{Kind: sqlast.ExprIsNull, Path: p, Negated: true},
			},
		},
	}
	res2 := RewriteComplexQueryAST(twoVal, ComplexRewriteOptions{}, &sc)
	if cv, ok := isBoolConst(res2.Stmt.Where); !ok || !cv {
		t.Fatalf("expected 2-valued (IS NULL OR IS NOT NULL) -> TRUE, got %+v", res2.Stmt.Where)
	}

	// 3. Exhaustive 27-triple 3VL parity on distributive common-factor OR extraction.
	distStmt := &sqlast.SelectStmt{
		Where: &sqlast.Expr{
			Kind: sqlast.ExprOr,
			Kids: []*sqlast.Expr{
				{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{x, y}},
				{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{x, z}},
			},
		},
	}
	resDist := RewriteComplexQueryAST(distStmt, ComplexRewriteOptions{}, &sc)
	for _, xv := range []int{-1, 0, 1} {
		for _, yv := range []int{-1, 0, 1} {
			for _, zv := range []int{-1, 0, 1} {
				env := map[string]int{"account_id": xv, "entity_id": yv, "tenant_id": zv}
				if got, want := eval3VL(resDist.Stmt.Where, env), eval3VL(distStmt.Where, env); got != want {
					t.Fatalf("3VL mismatch (%d,%d,%d): got=%d want=%d", xv, yv, zv, got, want)
				}
			}
		}
	}

	// 4. TRUE/FALSE/NOT-NOT identity folding preserves 3VL for all x.
	idStmt := &sqlast.SelectStmt{
		Where: &sqlast.Expr{
			Kind: sqlast.ExprAnd,
			Kids: []*sqlast.Expr{
				boolExpr(true),
				{Kind: sqlast.ExprOr, Kids: []*sqlast.Expr{
					boolExpr(false),
					{Kind: sqlast.ExprNot, Kids: []*sqlast.Expr{{Kind: sqlast.ExprNot, Kids: []*sqlast.Expr{x}}}},
				}},
			},
		},
	}
	resID := RewriteComplexQueryAST(idStmt, ComplexRewriteOptions{}, &sc)
	if !exprStructEqual(resID.Stmt.Where, x) {
		t.Fatalf("expected identity collapse to x, got %+v", resID.Stmt.Where)
	}
	// FALSE AND x -> FALSE even when x is NULL.
	falseStmt := &sqlast.SelectStmt{
		Where: &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{boolExpr(false), x}},
	}
	resF := RewriteComplexQueryAST(falseStmt, ComplexRewriteOptions{}, &sc)
	if cv, ok := isBoolConst(resF.Stmt.Where); !ok || cv {
		t.Fatalf("expected FALSE AND x -> FALSE, got %+v", resF.Stmt.Where)
	}
}

func TestComplexRewriteGreatestLeastAndCoalesceCollapse(t *testing.T) {
	var sc ComplexRewriteScratch
	ts := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: colPath(0, "last_event_at")}
	tsDup := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: colPath(0, "last_event_at")}
	created := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: colPath(0, "created_at")}
	nullLit := &sqlast.ScalarExpr{Kind: sqlast.ScalarNull}
	lit10 := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "10"}}
	lit25 := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "25"}}

	stmt := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Name: "entities", Alias: "e"}},
		Columns: []sqlast.ResultColumn{
			{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarBinary, Op: sqlast.ScalarGreatest, Left: ts, Right: tsDup}},
			{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarBinary, Op: sqlast.ScalarGreatest, Left: nullLit, Right: created}},
			{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarBinary, Op: sqlast.ScalarGreatest, Left: lit10, Right: lit25}},
			{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarBinary, Op: sqlast.ScalarLeast, Left: lit10, Right: lit25}},
			{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarBinary, Op: sqlast.ScalarCoalesce, Left: nullLit, Right: ts}},
		},
	}
	res := RewriteComplexQueryAST(stmt, ComplexRewriteOptions{}, &sc)
	if res.Stats.RedundantScalarFolds != 5 {
		t.Fatalf("RedundantScalarFolds=%d, want 5", res.Stats.RedundantScalarFolds)
	}
	if !scalarStructEqual(res.Stmt.Columns[0].Scalar, ts) {
		t.Fatalf("GREATEST(last_event_at, last_event_at) did not collapse")
	}
	if !scalarStructEqual(res.Stmt.Columns[1].Scalar, created) {
		t.Fatalf("GREATEST(NULL, created_at) did not collapse")
	}
	if res.Stmt.Columns[2].Scalar.Value.Text != "25" || res.Stmt.Columns[3].Scalar.Value.Text != "10" {
		t.Fatalf("GREATEST/LEAST literal collapse mismatch: %q %q",
			res.Stmt.Columns[2].Scalar.Value.Text, res.Stmt.Columns[3].Scalar.Value.Text)
	}
	if !scalarStructEqual(res.Stmt.Columns[4].Scalar, ts) {
		t.Fatalf("COALESCE(NULL, last_event_at) did not collapse")
	}
}

func TestComplexRewriteOrExistsUnionTopKAndAntiJoin(t *testing.T) {
	// SELECT e.entity_id, e.last_event_at
	// FROM entities e
	// LEFT JOIN profiles p ON e.account_id = p.account_id
	// WHERE e.tenant_id = 9
	//   AND p.account_id IS NULL
	//   AND (e.tags = 'vip' OR EXISTS (SELECT 1 FROM memberships m WHERE m.entity_id = e.entity_id))
	//   AND NOT EXISTS (SELECT 1 FROM accounts a WHERE a.account_id = e.account_id)
	// ORDER BY e.last_event_at DESC LIMIT 20
	subMem := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Name: "memberships", Alias: "m"}},
		Where: &sqlast.Expr{
			Kind:      sqlast.ExprCompare,
			Op:        sqlast.OpEq,
			Path:      colPath(0, "entity_id"),
			RightPath: colPath(1, "entity_id"),
		},
	}
	subAcc := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Name: "accounts", Alias: "a"}},
		Where: &sqlast.Expr{
			Kind:      sqlast.ExprCompare,
			Op:        sqlast.OpEq,
			Path:      colPath(0, "account_id"),
			RightPath: colPath(1, "account_id"),
		},
	}
	limit20 := sqlast.Operand{Kind: sqlast.OperandNumber, Text: "20"}
	stmt := &sqlast.SelectStmt{
		From: []sqlast.TableRef{
			{Name: "entities", Alias: "e"},
			{
				Name:  "profiles",
				Alias: "p",
				Join:  sqlast.JoinLeft,
				On: &sqlast.JoinCond{
					Left:  colPath(0, "account_id"),
					Right: colPath(1, "account_id"),
					Keys:  []sqlast.JoinKeyCond{{Left: colPath(0, "account_id"), Right: colPath(1, "account_id")}},
				},
			},
		},
		Columns: []sqlast.ResultColumn{
			{Path: colPath(0, "entity_id")},
			{Path: colPath(0, "last_event_at")},
		},
		Where: &sqlast.Expr{
			Kind: sqlast.ExprAnd,
			Kids: []*sqlast.Expr{
				cmpEqInt(0, "tenant_id", "9"),
				{Kind: sqlast.ExprIsNull, Path: colPath(1, "account_id")},
				{
					Kind: sqlast.ExprOr,
					Kids: []*sqlast.Expr{
						cmpEqStr(0, "tags", "vip"),
						{Kind: sqlast.ExprExists, Subquery: subMem},
					},
				},
				{
					Kind: sqlast.ExprNot,
					Kids: []*sqlast.Expr{{Kind: sqlast.ExprExists, Subquery: subAcc}},
				},
			},
		},
		OrderBy: []sqlast.OrderTerm{{Path: colPath(0, "last_event_at"), Desc: true}},
		Limit:   &limit20,
	}

	var sc ComplexRewriteScratch
	res := RewriteComplexQueryAST(stmt, ComplexRewriteOptions{}, &sc)
	if res.Stats.AntiJoinNormalizations != 2 {
		t.Fatalf("AntiJoinNormalizations=%d, want 2", res.Stats.AntiJoinNormalizations)
	}
	if res.AntiJoins[0].Origin != AntiJoinFromNotExists || res.AntiJoins[0].RightTable != "accounts" {
		t.Fatalf("unexpected anti-join 0: %+v", res.AntiJoins[0])
	}
	if res.AntiJoins[1].Origin != AntiJoinFromLeftJoinIsNull || res.AntiJoins[1].RightTable != "profiles" {
		t.Fatalf("unexpected anti-join 1: %+v", res.AntiJoins[1])
	}
	if res.Stats.OrExistsUnionRewrites != 1 || res.Stmt.Set == nil || res.Stmt.Set.Root == nil {
		t.Fatalf("expected OR+EXISTS -> UNION Top-K rewrite, stats=%+v", res.Stats)
	}
	if res.Stmt.Set.Root.Operation != sqlast.SetUnionDistinct || res.Stmt.Set.Tail == nil || res.Stmt.Set.Tail.Limit == nil || res.Stmt.Set.Tail.Limit.Text != "20" {
		t.Fatalf("unexpected UNION root/tail: op=%v tail=%+v", res.Stmt.Set.Root.Operation, res.Stmt.Set.Tail)
	}
	if res.Stmt.Set.Tail.OrderBy[0].Output != 2 || !res.Stmt.Set.Tail.OrderBy[0].Desc {
		t.Fatalf("unexpected UNION tail ORDER BY: %+v", res.Stmt.Set.Tail.OrderBy[0])
	}

	// Zero-alloc warm gate.
	if a := alloctest.PerRun(200, func() {
		r := RewriteComplexQueryAST(stmt, ComplexRewriteOptions{}, &sc)
		if r.Stats.OrExistsUnionRewrites != 1 || r.Stats.AntiJoinNormalizations != 2 {
			t.Fatalf("unexpected stats: %+v", r.Stats)
		}
	}); a != 0 {
		t.Fatalf("warm RewriteComplexQueryAST allocated %.2f times, want 0", a)
	}
}
