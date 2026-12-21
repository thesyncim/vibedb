package pgwire

import "testing"

// TestLiteralOutputTypesMatchPostgreSQL pins the RowDescription types of
// constants in a computed SELECT list to PostgreSQL 16's: a numeric
// constant is int4 when it fits, then int8, else numeric, and a boolean
// constant is bool printed as t/f.
func TestLiteralOutputTypesMatchPostgreSQL(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE lit (id INTEGER PRIMARY KEY)`))
	requireWireOK(t, c.query(`INSERT INTO lit VALUES (1)`))
	for _, q := range []string{
		`SELECT 7, 3000000000, 2.50, 1e3, false, 'a' FROM lit`,
		`SELECT -1, 1.5, true`,
	} {
		msgs := c.query(q)
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		row := decodeDataRow(t, find(t, msgs, msgDataRow).body)
		want := map[string][]int32{
			`SELECT 7, 3000000000, 2.50, 1e3, false, 'a' FROM lit`: {oidInt4, oidInt8, oidNumeric, oidNumeric, oidBool, oidText},
			`SELECT -1, 1.5, true`:                                 {oidInt4, oidNumeric, oidBool},
		}[q]
		for i, oid := range want {
			if desc[i].oid != oid {
				t.Fatalf("%s: col[%d] OID = %d, want %d", q, i, desc[i].oid, oid)
			}
		}
		last := string(row[len(want)-1])
		if q == `SELECT -1, 1.5, true` && last != "t" {
			t.Fatalf("%s: true printed %q, want t", q, last)
		}
	}
}
