package query

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func BenchmarkSQLViewExpansionNested(b *testing.B) {
	views := sqlViewMap{
		"leaf": {Name: "leaf", Query: `SELECT id, n FROM docs WHERE n >= 1`},
		"top":  {Name: "top", Query: `SELECT id, n FROM leaf WHERE n <= 9`},
	}
	const source = `SELECT id FROM top ORDER BY id`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree, err := sqlast.Parse(source)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := ExpandSQLViews(
			source, tree, views, SQLViewExpansionOptions{},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLViewExpansionDAG(b *testing.B) {
	views := sqlViewMap{
		"v0": {Name: "v0", Query: `SELECT id, n FROM docs WHERE n >= 0`},
	}
	for i := 1; i < 16; i++ {
		name := fmt.Sprintf("v%d", i)
		prev := fmt.Sprintf("v%d", i-1)
		if i%3 == 0 && i >= 2 {
			prev2 := fmt.Sprintf("v%d", i-2)
			views[name] = SQLViewDefinition{
				Name:  name,
				Query: fmt.Sprintf(`SELECT a.id, a.n FROM %s a JOIN %s b ON a.id = b.id`, prev, prev2),
			}
		} else {
			views[name] = SQLViewDefinition{
				Name:  name,
				Query: fmt.Sprintf(`SELECT id, n FROM %s WHERE n >= %d`, prev, i),
			}
		}
	}
	const source = `SELECT id FROM v15 ORDER BY id`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree, err := sqlast.Parse(source)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := ExpandSQLViews(
			source, tree, views, SQLViewExpansionOptions{},
		); err != nil {
			b.Fatal(err)
		}
	}
}
