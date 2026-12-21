package gateway

import (
	"context"
	"reflect"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// declaredParityTables is the catalog a gateway holds for the parity
// tables once their DDL has gone through it.
func declaredParityTables() []replicatedTableDeclaration {
	text := sqlast.TypeString | sqlast.TypeNull
	numeric := driver.ColumnInfo{SQLType: "NUMERIC", Types: sqlast.TypeNumber | sqlast.TypeInteger | sqlast.TypeNull}
	column := func(path string, c driver.ColumnInfo) driver.ColumnInfo { c.Path = path; return c }
	table := func(name string, columns ...driver.ColumnInfo) replicatedTableDeclaration {
		return replicatedTableDeclaration{
			declaration: ReplicatedTableDeclaration{Table: name},
			info:        driver.TableInfo{Name: name, Columns: columns},
		}
	}
	return []replicatedTableDeclaration{
		table("empty_items",
			column("/tenant_id", driver.ColumnInfo{Types: text}), column("/grp", driver.ColumnInfo{Types: text}),
			column("/score", numeric)),
		table("items",
			column("/tenant_id", driver.ColumnInfo{Types: text}), column("/grp", driver.ColumnInfo{Types: text}),
			column("/score", numeric), column("/weight", numeric), column("/null_col", numeric)),
	}
}

// TestDistributedTypedMinMaxParity merges shard-local MIN and MAX over text
// columns at the gateway, ungrouped and grouped, and matches a single-node
// ground truth.
func TestDistributedTypedMinMaxParity(t *testing.T) {
	rows, _ := buildRichParityDataset(t)
	env := newThreeShardParityEnv(t, rows, nil)
	env.snap.replicatedTableDeclarations = declaredParityTables()
	executor := NewExecutor(env.recorder, NewCatalogHolder(env.snap), Options{})
	for _, sqlText := range []string{
		`SELECT MIN(grp), MAX(grp), MIN(tenant_id), MAX(tenant_id) FROM items`,
		`SELECT grp, MIN(tenant_id), MAX(tenant_id), MIN(score) FROM items GROUP BY grp ORDER BY grp ASC NULLS LAST`,
		`SELECT MIN(grp), MAX(grp) FROM empty_items`,
	} {
		wantCols, wantRows := groundQueryRows(t, env.groundDB, sqlText, nil)
		exp, err := executor.Explain(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("Explain(%q): %v", sqlText, err)
		}
		if strings.Contains(exp.PhysicalPlan, "CoordinatorQuery") {
			t.Fatalf("%q fell back to the coordinator:\n%s", sqlText, exp.PhysicalPlan)
		}
		res, err := executor.Query(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("Query(%q): %v", sqlText, err)
		}
		gotCols, gotRows := distResultStrings(res)
		if !reflect.DeepEqual(gotCols, wantCols) || !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("%q:\ngot  %v %v\nwant %v %v", sqlText, gotCols, gotRows, wantCols, wantRows)
		}
	}
}
