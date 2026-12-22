package sql

import (
	"reflect"
	"slices"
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
