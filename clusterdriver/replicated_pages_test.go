package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func cursorStrings(c *query.Cursor, columns int, dst []string) []string {
	for c.Next() {
		var b strings.Builder
		for i := range columns {
			cell := c.Cell(i)
			b.WriteString(string(cell.AppendJSON(nil)))
			b.WriteByte('|')
		}
		dst = append(dst, b.String())
	}
	return dst
}

// Every resumable shape returns, page by page over a partially owned cut,
// exactly the rows of the ordinary materialized execution.
func TestReplicatedPagesMatchMaterialized(t *testing.T) {
	shapes := []struct {
		sql     string
		ordered bool
	}{
		{"SELECT id, source_id FROM docs", false},
		{"SELECT DISTINCT source_id FROM docs", false},
		{"SELECT DISTINCT source_id + 1 FROM docs", false},
		{"SELECT DISTINCT id % 17 AS v FROM docs ORDER BY v DESC LIMIT 8 OFFSET 4", true},
		{"SELECT DISTINCT source_id FROM docs ORDER BY source_id OFFSET 1", true},
		{"SELECT DISTINCT source_id FROM docs LIMIT 1", true},
		{"SELECT DISTINCT source_id FROM docs ORDER BY source_id", true},
		{"SELECT DISTINCT source_id, target_id FROM docs ORDER BY target_id DESC, source_id", true},
		{"SELECT DISTINCT source_id,target_id FROM docs", false},
		{"SELECT id FROM docs WHERE source_id % 3 = 1", false},
		{"SELECT source_id+2 AS v FROM docs WHERE source_id % 3 = 1", false},
		{"SELECT id FROM docs LIMIT 40 OFFSET 9", false},
		{"SELECT id, target_id FROM docs ORDER BY target_id DESC, id", true},
		{"SELECT id FROM docs ORDER BY id DESC LIMIT 65 OFFSET 7", true},
		{"SELECT count(*), sum(source_id) FROM docs", true},
		{"SELECT source_id, count(*), max(target_id) FROM docs GROUP BY source_id", false},
		{"SELECT id * 2, target_id - source_id FROM docs WHERE source_id % 3 = 1", false},
		{"SELECT id FROM docs WHERE id < 0", true},
	}
	for _, shape := range shapes {
		t.Run(shape.sql, func(t *testing.T) {
			ctx := t.Context()
			p, _ := partialCursorInput(t, shape.sql)
			var ordinary sqldriver.Cursor
			if err := p.QueryInto(ctx, nil, &ordinary); err != nil {
				t.Fatal(err)
			}
			columns := len(ordinary.Columns())
			snapshot := ordinary.Snapshot()
			want := cursorStrings(&snapshot, columns, nil)
			if err := ordinary.Close(); err != nil {
				t.Fatal(err)
			}
			for _, input := range []int{1, 7, 1024} {
				var pages sqldriver.ReplicatedPages
				if err := p.OpenPages(ctx, nil, &pages); err != nil {
					t.Fatal(err)
				}
				var got []string
				for calls := 0; ; calls++ {
					if calls > 100000 {
						t.Fatal("pages never end")
					}
					c, ok, err := pages.Next(ctx, input)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					got = cursorStrings(&c, columns, got)
				}
				if err := pages.Close(); err != nil {
					t.Fatal(err)
				}
				if !shape.ordered {
					slices.Sort(got)
					w := slices.Clone(want)
					slices.Sort(w)
					if !slices.Equal(got, w) {
						t.Fatalf("input %d: got %d rows, want %d", input, len(got), len(w))
					}
					continue
				}
				if !slices.Equal(got, want) {
					t.Fatalf("input %d: got %v, want %v", input, got, want)
				}
			}
		})
	}
}

// The caller reuses the bytes of the arguments once OpenPages returns.
func TestReplicatedPagesOwnTheirArguments(t *testing.T) {
	ctx := t.Context()
	p, _ := partialCursorInput(t, "SELECT id FROM docs WHERE source_id < $1 AND id < $2")
	low, high := []byte("3"), []byte("400")
	var pages sqldriver.ReplicatedPages
	values := []any{vibejson.RawValue{Src: low}, vibejson.RawValue{Src: high}}
	var ordinary sqldriver.Cursor
	if err := p.QueryInto(ctx, values, &ordinary); err != nil {
		t.Fatal(err)
	}
	snapshot := ordinary.Snapshot()
	want := cursorStrings(&snapshot, 1, nil)
	if err := ordinary.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenPages(ctx, values, &pages); err != nil {
		t.Fatal(err)
	}
	defer pages.Close()
	copy(low, "0")
	copy(high, "000")
	var got []string
	for {
		c, ok, err := pages.Next(ctx, 7)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		got = cursorStrings(&c, 1, got)
	}
	slices.Sort(got)
	slices.Sort(want)
	if len(want) == 0 || !slices.Equal(got, want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
}

func TestReplicatedPagesRefusesUnresumableShapes(t *testing.T) {
	for _, stmt := range []string{
		"SELECT DISTINCT source_id + 1 FROM docs GROUP BY source_id",
	} {
		p, _ := partialCursorInput(t, stmt)
		var pages sqldriver.ReplicatedPages
		if err := p.OpenPages(t.Context(), nil, &pages); err != sqldriver.ErrPagesUnsupported {
			t.Fatalf("%s: got %v", stmt, err)
		}
	}
}

func BenchmarkSingleTablePages(b *testing.B) {
	p, _ := partialCursorInput(b, "SELECT source_id+2 AS v FROM docs WHERE source_id % 3 = 1")
	b.ReportAllocs()
	for b.Loop() {
		if mode, ok := p.statement.singleTablePages(); !ok || mode != pagesScan {
			b.Fatal(mode, ok)
		}
	}
}

func TestPagePlanNestedAggregate(t *testing.T) {
	p, _ := partialCursorInput(t, "SELECT source_id FROM docs")
	s := p.statement
	st := s.tree.Select
	expr := &ast.ScalarExpr{Whens: []ast.ScalarWhen{{Predicate: &ast.Expr{Kids: []*ast.Expr{{ScalarRight: &ast.ScalarExpr{Kind: ast.ScalarAggregate}}}}}}}
	st.OrderBy = []ast.OrderTerm{{Scalar: expr}}
	if _, ok := s.singleTablePages(); ok {
		t.Fatal("aggregate sort key accepted")
	}
	st.OrderBy = nil
	st.Columns[0].Scalar = expr
	if _, ok := s.singleTablePages(); ok {
		t.Fatal("aggregate CASE predicate accepted")
	}
}
