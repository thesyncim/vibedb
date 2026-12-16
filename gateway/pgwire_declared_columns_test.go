package gateway

import (
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

func TestGatewayDeclaredStarUsesDDLOrder(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{
		{"products", "id", `CREATE TABLE products (z INTEGER, id TEXT PRIMARY KEY, "item/name" INTEGER, note TEXT)`},
		{"prices", "id", `CREATE TABLE prices (id TEXT PRIMARY KEY, amount INTEGER)`},
	}, nil)
	id := c.keysForShard(t, 0, 1)[0]
	c.seedShard(t, 0, `INSERT INTO products (id, z, "item/name") VALUES (?, ?, ?)`, []shardservice.Param{
		shardservice.StringParam(id), shardservice.NumberParam("9"), shardservice.NumberParam("21"),
	})
	c.seedShard(t, 0, `INSERT INTO prices (id, amount) VALUES (?, ?)`, []shardservice.Param{
		shardservice.StringParam(id), shardservice.NumberParam("15"),
	})
	ws := openSQLDiagnosticWireSession(t, c.pgServer)
	wireRequireOK(t, ws.query(t, `CREATE VIEW visible_products AS SELECT * FROM products`), 'I')
	want := []string{"z", "id", "item/name", "note"}
	for _, text := range []string{
		`SELECT * FROM products`,
		`SELECT * FROM products ORDER BY -z`,
		`SELECT * FROM visible_products`,
		`SELECT p.* FROM products AS p WHERE p.id = '` + id + `'`,
		`SELECT * FROM products WHERE id = 'missing'`,
	} {
		messages := ws.query(t, text)
		if got := wireColumnNames(t, messages); !slices.Equal(got, want) {
			t.Fatalf("%s columns=%q want %q", text, got, want)
		}
		if got := decodeWireRowDescOIDs(t, messages); !slices.Equal(got, []int32{114, 114, 114, 114}) {
			t.Fatalf("%s PostgreSQL types=%v", text, got)
		}
		rows := wireRows(t, messages)
		if strings.Contains(text, "missing") {
			if len(rows) != 0 {
				t.Fatalf("unexpected rows %q", rows)
			}
			continue
		}
		if len(rows) != 1 || !slices.Equal(rows[0], []string{"9", `"` + id + `"`, "21", "<NULL>"}) {
			t.Fatalf("%s rows=%q", text, rows)
		}
	}
	const join = ` FROM products p JOIN prices r ON p.id = r.id`
	if rows := wireRows(t, ws.query(t, "SELECT z, amount"+join)); len(rows) != 1 || !slices.Equal(rows[0], []string{"9", "15"}) {
		t.Fatalf("declared join rows=%q", rows)
	}
	if _, err := c.holder.Current().Prepare(t.Context(), "SELECT id"+join); err == nil {
		t.Fatal("accepted ambiguous id")
	}
	messages := ws.query(t, `SELECT p."$doc" FROM products AS p`)
	if rows := wireRows(t, messages); len(rows) != 1 || len(rows[0]) != 1 || !strings.Contains(rows[0][0], `"item/name":21`) {
		t.Fatalf("document rows=%q", rows)
	}
}
