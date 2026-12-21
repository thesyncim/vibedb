package pgwire

import (
	"testing"
)

// An undeclared parameter takes the type its context gives it. For string
// columns, string functions, and patterns that type is text, so a value that
// happens to spell a number is still the string the client sent.
func TestUndeclaredParameterIsTextInStringContexts(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE TABLE terms (stem TEXT PRIMARY KEY, proc TEXT, n INTEGER)`))
	requireWireOK(t, c.query(`INSERT INTO terms (stem, proc, n) VALUES ('61', '9810772', 7), ('abc', '12/09.1TBLSB', 8), ('9.76', 'x', 9)`))

	for _, test := range []struct {
		name  string
		sql   string
		param string
		oid   int32
		want  []string
	}{
		{"primary key equality", `SELECT proc FROM terms WHERE stem = $1`, "61", oidText, []string{"9810772"}},
		{"decimal spelling", `SELECT n FROM terms WHERE stem = $1`, "9.76", oidText, []string{"9"}},
		{"reversed operands", `SELECT n FROM terms WHERE $1 = stem`, "61", oidText, []string{"7"}},
		{"in list", `SELECT n FROM terms WHERE stem IN ($1, 'abc') ORDER BY n`, "61", oidText, []string{"7", "8"}},
		{"function argument", `SELECT n FROM terms WHERE upper(proc) = upper($1)`, "9810772", oidText, []string{"7"}},
		{"function result", `SELECT n FROM terms WHERE upper(proc) = $1`, "9810772", oidText, []string{"7"}},
		{"projected function", `SELECT upper($1)`, "123", oidText, []string{"123"}},
		{"like pattern", `SELECT n FROM terms WHERE proc LIKE $1`, "9810772", oidText, []string{"7"}},
		// An integer column gives the parameter its declared width.
		{"integer column", `SELECT stem FROM terms WHERE n = $1`, "8", oidInt4, []string{"abc"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c.send(msgParse, parseMsg("", test.sql))
			c.send(msgDescribe, describeMsg(targetStatement, ""))
			c.send(msgBind, bindMsg("", "", []int16{formatText}, [][]byte{[]byte(test.param)}, nil))
			c.send(msgExecute, executeMsg("", 0))
			c.send(msgSync, nil)
			messages := c.until(msgReadyForQuery)
			requireWireOK(t, messages)
			got := decodeParameterDescription(t, find(t, messages, msgParameterDesc).body)
			if len(got) != 1 || got[0] != test.oid {
				t.Fatalf("ParameterDescription = %v, want [%d]", got, test.oid)
			}
			rows := rowsOf(t, messages)
			if len(rows) != len(test.want) {
				t.Fatalf("rows = %q, want %q", rows, test.want)
			}
			for i, want := range test.want {
				if len(rows[i]) != 1 || string(rows[i][0]) != want {
					t.Fatalf("row %d = %q, want %q", i, rows[i], want)
				}
			}
		})
	}

	// An assigned string column stores the spelled digits as a string.
	c.send(msgParse, parseMsg("", `INSERT INTO terms (stem, proc, n) VALUES ($1, $2, 1)`))
	c.send(msgBind, bindMsg("", "", []int16{formatText}, [][]byte{[]byte("2024"), []byte("true")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))
	rows := rowsOf(t, c.query(`SELECT stem, proc FROM terms WHERE stem = '2024'`))
	if len(rows) != 1 || string(rows[0][0]) != "2024" || string(rows[0][1]) != "true" {
		t.Fatalf("inserted row = %q, want [2024 true]", rows)
	}
}
