package sql

import (
	"reflect"
	"testing"
)

// treeContents finds by reflection what the walkers must find by field.
type treeContents struct {
	seen   map[any]bool
	tables map[*TableRef]bool
	paths  map[*PathExpr]bool
	nested bool
	// inside follows queries inside the first one.
	inside bool
}

func (c *treeContents) find(v reflect.Value) {
	switch v.Kind() {
	case reflect.Interface:
		c.find(v.Elem())
	case reflect.Pointer:
		if v.IsNil() || c.seen[v.UnsafePointer()] && v.Type() != reflect.TypeFor[*PathExpr]() {
			return
		}
		c.seen[v.UnsafePointer()] = true
		if v.Type() == reflect.TypeFor[*PathExpr]() {
			c.paths[(*PathExpr)(v.UnsafePointer())] = true
			return
		}
		if v.Type() == reflect.TypeFor[*SelectStmt]() && !c.inside {
			c.nested = true
			return
		}
		c.find(v.Elem())
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			c.find(v.Index(i))
		}
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[CorrelationSpec]() || v.Type() == reflect.TypeFor[SetTableOperand]() {
			return // repeats what stands elsewhere in the tree
		}
		if v.Type() == reflect.TypeFor[TableRef]() && v.CanAddr() {
			ref := (*TableRef)(v.Addr().UnsafePointer())
			if ref.Kind == RelationTable {
				c.tables[ref] = true
			}
			if ref.Kind == RelationCTE {
				return // its query stands in the WITH clause
			}
		}
		for i := range v.NumField() {
			c.find(v.Field(i))
		}
	}
}

func contentsOf(inside bool) *treeContents {
	return &treeContents{seen: map[any]bool{}, tables: map[*TableRef]bool{}, paths: map[*PathExpr]bool{}, inside: inside}
}

func TestWalksMissNothing(t *testing.T) {
	for _, src := range queryCorpus(t) {
		var p Parser
		var stmt Statement
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatal(err)
		}
		all := contentsOf(true)
		all.find(reflect.ValueOf(stmt.Select))
		AnyTable(stmt.Select, func(ref *TableRef) bool {
			delete(all.tables, ref)
			return false
		})
		for ref := range all.tables {
			t.Errorf("AnyTable misses %s: %s", ref.Name, src)
		}

		_ = WalkSelectStatements(stmt.Select, func(s *SelectStmt) error {
			own := contentsOf(false)
			block := *s
			block.From, block.With, block.Set, block.Correlation = nil, nil, nil, nil
			if s.DistinctGrouped {
				block.GroupBy = nil
			}
			own.find(reflect.ValueOf(&block).Elem())
			nested := AnyPath(s, func(_ int, path *PathExpr) bool {
				delete(own.paths, path)
				return false
			})
			if nested != own.nested {
				t.Errorf("AnyPath reports a nested query %v, want %v: %s", nested, own.nested, src)
			}
			for path := range own.paths {
				if !nested {
					t.Errorf("AnyPath misses %s: %s", path.Spec(), src)
				}
			}
			return nil
		})
	}
}

func TestAnyTableAllocatesNothing(t *testing.T) {
	stmt, err := Parse(`WITH c AS (SELECT a FROM t) SELECT c.a, (SELECT MAX(b) FROM u) FROM c JOIN v ON c.a = v.a WHERE c.a IN (SELECT a FROM w)`)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if AnyTable(stmt, func(ref *TableRef) bool { return ref.Name == "missing" }) {
			t.Fatal("found a table that is not there")
		}
	}); allocs != 0 {
		t.Fatalf("AnyTable allocates %v times", allocs)
	}
}
