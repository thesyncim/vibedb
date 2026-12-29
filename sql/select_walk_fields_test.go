package sql

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// walkProbe puts a marked SELECT behind every field of the syntax tree that
// can hold a query or an expression.
type walkProbe struct {
	marks map[*SelectStmt]string
	open  []reflect.Type
}

func (p *walkProbe) mark(path string) *SelectStmt {
	s := &SelectStmt{}
	p.marks[s] = path
	return s
}

func (p *walkProbe) fill(v reflect.Value, path string) {
	switch v.Kind() {
	case reflect.Pointer:
		nested := slices.Contains(p.open, v.Type())
		switch v.Type() {
		case reflect.TypeFor[*SelectStmt]():
			if nested {
				v.Set(reflect.ValueOf(p.mark(path)))
				return
			}
		case reflect.TypeFor[*Expr]():
			if nested {
				v.Set(reflect.ValueOf(&Expr{Subquery: p.mark(path)}))
				return
			}
		case reflect.TypeFor[*ScalarExpr]():
			if nested {
				v.Set(reflect.ValueOf(&ScalarExpr{Whens: []ScalarWhen{{Predicate: &Expr{Subquery: p.mark(path)}}}}))
				return
			}
		case reflect.TypeFor[*SetExpr]():
			if nested {
				v.Set(reflect.ValueOf(&SetExpr{Select: p.mark(path)}))
				return
			}
		case reflect.TypeFor[*SetTableOperand]():
			return // the leaf's Select reads the same relation
		default:
			if nested {
				return
			}
		}
		p.open = append(p.open, v.Type())
		v.Set(reflect.New(v.Type().Elem()))
		p.fill(v.Elem(), path)
		if s, ok := v.Interface().(*SelectStmt); ok {
			p.marks[s] = path
		}
		p.open = p.open[:len(p.open)-1]
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		p.fill(v.Index(0), path+"[]")
	case reflect.Array:
		for i := range v.Len() {
			p.fill(v.Index(i), path+"[]")
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			switch {
			case !field.IsExported():
			case v.Type() == reflect.TypeFor[SelectStmt]() && field.Name == "Set":
				// A set operation replaces the other clauses: see below.
			case v.Type() == reflect.TypeFor[SetExpression]() && field.Name == "First":
				// It is also a leaf of Root.
			default:
				p.fill(v.Field(i), path+"."+field.Name)
			}
		}
	}
}

// A field that can hold a query and that the walk does not enter would let a
// statement read a table without a privilege check.
func TestWalkStatementSelectsEntersEveryField(t *testing.T) {
	p := walkProbe{marks: map[*SelectStmt]string{}}
	var tree Statement
	p.fill(reflect.ValueOf(&tree).Elem(), "Statement")
	set := &SelectStmt{Set: &SetExpression{}}
	p.fill(reflect.ValueOf(set.Set).Elem(), "Set")
	var clauses SelectStmt
	p.fill(reflect.ValueOf(&clauses).Elem(), "SELECT")
	if len(p.marks) < 60 {
		t.Fatalf("the probe set only %d marks", len(p.marks))
	}
	for _, root := range []*Statement{&tree, {Select: set}, {Select: &clauses}} {
		if err := WalkStatementSelects(root, func(s *SelectStmt) error {
			delete(p.marks, s)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range p.marks {
		t.Errorf("the walk misses %s", path)
	}
}

// pathProbe plants a path or a query in every field of an expression or a
// clause that can hold one.
type pathProbe struct {
	paths map[*PathExpr]string
	marks map[*SelectStmt]string
	open  []reflect.Type
}

func (p *pathProbe) fill(v reflect.Value, path string) {
	switch v.Kind() {
	case reflect.Pointer:
		switch v.Type() {
		case reflect.TypeFor[*PathExpr]():
			leaf := &PathExpr{Segments: []Segment{{Key: "c"}}}
			p.paths[leaf] = path
			v.Set(reflect.ValueOf(leaf))
			return
		case reflect.TypeFor[*SelectStmt]():
			if len(p.open) != 0 {
				leaf := &SelectStmt{}
				p.marks[leaf] = path
				v.Set(reflect.ValueOf(leaf))
				return
			}
		}
		if slices.Contains(p.open, v.Type()) {
			leaf := &PathExpr{Segments: []Segment{{Key: "c"}}}
			switch v.Type() {
			case reflect.TypeFor[*Expr]():
				v.Set(reflect.ValueOf(&Expr{Path: leaf}))
			case reflect.TypeFor[*ScalarExpr]():
				v.Set(reflect.ValueOf(&ScalarExpr{Path: leaf}))
			default:
				return
			}
			p.paths[leaf] = path
			return
		}
		p.open = append(p.open, v.Type())
		v.Set(reflect.New(v.Type().Elem()))
		p.fill(v.Elem(), path)
		p.open = p.open[:len(p.open)-1]
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		p.fill(v.Index(0), path+"[]")
	case reflect.Array:
		for i := range v.Len() {
			p.fill(v.Index(i), path+"[]")
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			name := v.Type().Name() + "." + field.Name
			switch name {
			case "SelectStmt.With", "SelectStmt.Set", "SelectStmt.Correlation":
				// A clause of a write has none of them.
			case "TableRef.Query":
				// Only a LATERAL query can refer to the target.
			case "TableRef.Lateral":
				// See TestReadsTargetFindsCorrelatedQueries.
			case "JoinCond.Left", "JoinCond.Right", "JoinCond.Keys":
				// They repeat parts of Expr.
			case "UpdateStmt.ReturningSources", "DeleteStmt.ReturningSources", "InsertStmt.Columns":
				// Columns of the joined sources, and columns that are written.
			default:
				if field.IsExported() {
					p.fill(v.Field(i), path+"."+field.Name)
				}
			}
		}
	}
}

// A path the walk does not see would let a role without SELECT learn what the
// rows it writes hold.
func TestReadsTargetEntersEveryField(t *testing.T) {
	p := pathProbe{paths: map[*PathExpr]string{}, marks: map[*SelectStmt]string{}}
	var update UpdateStmt
	var del DeleteStmt
	var insert InsertStmt
	var merge MergeStmt
	for _, clause := range []struct {
		v    reflect.Value
		name string
	}{
		{reflect.ValueOf(&update).Elem(), "UPDATE"},
		{reflect.ValueOf(&del).Elem(), "DELETE"},
		{reflect.ValueOf(&insert.Returning).Elem(), "INSERT RETURNING"},
		{reflect.ValueOf(&merge.OnCond).Elem(), "MERGE ON"},
		{reflect.ValueOf(&merge.Clauses).Elem(), "MERGE WHEN"},
		{reflect.ValueOf(&merge.Returning).Elem(), "MERGE RETURNING"},
	} {
		p.fill(clause.v, clause.name)
	}
	for _, s := range []*SelectStmt{update.Filter, update.Returning, del.Filter, del.Returning, insert.Returning, merge.Returning} {
		s.DistinctGrouped = false
	}
	merge.Clauses[0].Matched = true
	merge.Clauses[0].ValueExprs = nil // WHEN NOT MATCHED only
	for path, name := range p.paths {
		if strings.HasPrefix(name, "MERGE WHEN[].ValueExprs") {
			delete(p.paths, path)
		}
	}
	for q, name := range p.marks {
		if strings.HasPrefix(name, "MERGE WHEN[].ValueExprs") {
			delete(p.marks, q)
		}
	}
	if len(p.paths) < 100 || len(p.marks) < 50 {
		t.Fatalf("the probe set only %d paths and %d queries", len(p.paths), len(p.marks))
	}
	for _, tree := range []*Statement{{Update: &update}, {Delete: &del}, {Insert: &insert}} {
		w := blockWalk{column: -1, path: func(_ int, path *PathExpr) bool {
			delete(p.paths, path)
			return false
		}, nested: func(q *SelectStmt) bool {
			delete(p.marks, q)
			return false
		}}
		if w.statement(tree) {
			t.Fatal("the walk stopped early")
		}
	}
	// MERGE replaces both callbacks, so walk its parts.
	w := blockWalk{column: -1, path: func(_ int, path *PathExpr) bool {
		delete(p.paths, path)
		return false
	}, nested: func(q *SelectStmt) bool {
		delete(p.marks, q)
		return false
	}}
	if w.merge(&merge) {
		t.Fatal("the walk of MERGE stopped early")
	}
	for _, name := range p.paths {
		t.Errorf("the walk misses the path %s", name)
	}
	for _, name := range p.marks {
		t.Errorf("the walk misses the query %s", name)
	}
}

func TestReadsTargetFindsCorrelatedQueries(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{`UPDATE t SET a = 1`, false},
		{`UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM s)`, false},
		{`UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.y = t.b))`, true},
		{`UPDATE t SET a = 1 RETURNING (SELECT MAX(x) FROM s)`, false},
		{`UPDATE t SET a = 1 RETURNING (SELECT MAX(x) FROM s WHERE s.y = t.b)`, true},
		{`UPDATE t SET a = s.x FROM s AS s RETURNING s.x`, false},
		{`UPDATE t SET a = s.x FROM s AS s RETURNING s.x + 1, s.y`, false},
		{`UPDATE t SET a = s.x FROM s AS s RETURNING s.x, t.a`, true},
		{`UPDATE t SET a = s.x FROM s AS s RETURNING s.x, a + 1`, true},
		{`UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM s WHERE s.y = t.b)`, true},
		{`UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM s WHERE s.y = 1 UNION ALL SELECT 1 FROM s WHERE s.y = t.b)`, true},
		{`DELETE FROM t WHERE EXISTS (SELECT x FROM s WHERE s.y = t.b)`, true},
		{`DELETE FROM t USING s, LATERAL (SELECT MAX(u.y) AS m FROM u WHERE u.x = t.b) l WHERE s.x = l.m`, true},
		{`DELETE FROM t USING s, LATERAL (SELECT MAX(u.y) AS m FROM u) l WHERE s.x = l.m`, false},
		{`DELETE FROM t USING unnest(t.list) AS e(v) WHERE e.v = 1`, true},
		{`INSERT INTO t (a) VALUES (1) RETURNING (SELECT MAX(x) FROM s WHERE s.y = t.b)`, true},
		{`INSERT INTO t (a) VALUES (1) RETURNING (SELECT MAX(x) FROM s)`, false},
		{`MERGE INTO t USING s ON s.x = 1 WHEN MATCHED THEN UPDATE SET a = (SELECT MAX(u.y) FROM u WHERE u.x = t.b)`, true},
		{`MERGE INTO t USING s ON s.x = 1 WHEN NOT MATCHED THEN INSERT (a) VALUES (s.x)`, false},
		{`SELECT a FROM t`, false},
		// Stricter than PostgreSQL, which sees that none of these reads t.
		{`UPDATE t SET a = 1 WHERE EXISTS (SELECT 1 FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.y = s.x))`, true},
		{`MERGE INTO t USING s ON s.x = 1 WHEN MATCHED THEN UPDATE SET a = (SELECT MAX(u.y) FROM u)`, true},
		{`MERGE INTO t USING s ON x = 1 WHEN MATCHED THEN DELETE`, true},
	} {
		tree, err := ParseStatement(tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if got := ReadsTarget(tree); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.sql, got, tc.want)
		}
	}
}

// An expression of a kind added later must not pass a privilege check before
// the walks know it.
func TestUnknownKindsAreRefused(t *testing.T) {
	scalar := &ScalarExpr{Kind: lastWalkedScalar + 1}
	predicate := &Expr{Kind: lastWalkedExpr + 1}
	for name, s := range map[string]*SelectStmt{
		"scalar":    {Columns: []ResultColumn{{Scalar: scalar}}},
		"predicate": {Where: predicate},
		"nested":    {Where: &Expr{Kind: ExprNot, Kids: []*Expr{predicate}}},
		"relation":  {From: []TableRef{{Kind: lastWalkedRelation + 1}}},
	} {
		if WalkStatementSelects(&Statement{Select: s}, func(*SelectStmt) error { return nil }) == nil {
			t.Errorf("%s: the walk accepts an unknown kind", name)
		}
		if !ReadsTarget(&Statement{Update: &UpdateStmt{Filter: s}}) {
			t.Errorf("%s: an UPDATE that may read its target needs no SELECT", name)
		}
	}
}

func TestReadsTargetAllocatesNothing(t *testing.T) {
	tree, err := ParseStatement(`UPDATE t SET a = s.x + 1 FROM s WHERE s.y > 1 RETURNING s.x`)
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() { ReadsTarget(tree) }); n != 0 {
		t.Errorf("%v allocations", n)
	}
}
