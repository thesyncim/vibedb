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

// TestFixedSelectIntegerLiteralTypes pins the FROM-less literal SELECT the
// wire shim answers itself: an integer constant is int4 when it fits, then
// int8, else numeric, printed without leading zeros, with binary encodings
// for each.
func TestFixedSelectIntegerLiteralTypes(t *testing.T) {
	c := connectSQLCatalog(t)
	const q = `SELECT 007, 2147483648, 99999999999999999999, 1, 2`
	msgs := c.query(q)
	requireWireOK(t, msgs)
	desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	row := decodeDataRow(t, find(t, msgs, msgDataRow).body)
	wantOID := []int32{oidInt4, oidInt8, oidNumeric, oidInt4, oidInt4}
	wantText := []string{"7", "2147483648", "99999999999999999999", "1", "2"}
	for i := range wantOID {
		if desc[i].oid != wantOID[i] || string(row[i]) != wantText[i] {
			t.Fatalf("col[%d] = %d %q, want %d %q", i, desc[i].oid, row[i], wantOID[i], wantText[i])
		}
	}

	c.send(msgParse, parseMsg("", `SELECT 7, 99999999999999999999`))
	c.send(msgBind, bindMsg("", "", nil, nil, []int16{formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs = c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	row = decodeDataRow(t, find(t, msgs, msgDataRow).body)
	if got := string(row[0]); got != "\x00\x00\x00\x07" {
		t.Fatalf("binary int4 = %x", row[0])
	}
	// numeric 99999999999999999999: five base-10000 digits of 9999, weight 4, dscale 0.
	want := []byte{0, 5, 0, 4, 0, 0, 0, 0, 0x27, 0x0f, 0x27, 0x0f, 0x27, 0x0f, 0x27, 0x0f, 0x27, 0x0f}
	if string(row[1]) != string(want) {
		t.Fatalf("binary numeric = %x, want %x", row[1], want)
	}
}
