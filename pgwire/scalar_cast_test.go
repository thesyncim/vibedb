package pgwire

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestScalarCastSQLStatesMetadataFormatsAndRecovery(t *testing.T) {
	c := connect(t)
	messages := c.query(`SELECT CAST('1.25' AS NUMERIC) AS n, 'yes'::BOOLEAN AS b,
		CAST('{"x":1}' AS JSON) AS j, 12::TEXT AS t FROM users WHERE id = 1`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	if len(description) != 4 || description[0].oid != oidNumeric || description[1].oid != oidBool ||
		description[2].oid != oidJSON || description[3].oid != oidText {
		t.Fatalf("CAST RowDescription = %+v", description)
	}
	rows := rowsOf(t, messages)
	if len(rows) != 1 || string(rows[0][0]) != "1.25" || string(rows[0][1]) != "t" ||
		string(rows[0][2]) != `{"x":1}` || string(rows[0][3]) != "12" {
		t.Fatalf("CAST rows = %q", rows)
	}

	for _, test := range []struct {
		sql  string
		code string
	}{
		{`SELECT CAST('wat' AS BOOLEAN) FROM users`, sqlstateInvalidTextRepresentation},
		{`SELECT CAST('1x' AS NUMERIC) FROM users`, sqlstateInvalidTextRepresentation},
		{`SELECT CAST('wat' AS JSON) FROM users`, sqlstateInvalidTextRepresentation},
		{`SELECT CAST('1e999999999999999999999' AS NUMERIC) FROM users`, sqlstateNumericValueOutOfRange},
		{`SELECT CAST(true AS NUMERIC) FROM users`, sqlstateDatatypeMismatch},
		{`SELECT CAST(id AS bytea) FROM users`, sqlstateFeatureNotSupported},
		{`SELECT id::bytea FROM users`, sqlstateFeatureNotSupported},
	} {
		fields := expectError(t, c.query(test.sql), test.code)
		if fields['P'] == "" {
			t.Fatalf("%q omitted error position", test.sql)
		}
		if strings.Contains(fields['M'], "wat") {
			t.Fatalf("%q leaked CAST input in error message %q", test.sql, fields['M'])
		}
	}

	messages = c.extendedSQL(`SELECT $1::BOOLEAN FROM users WHERE id = 1`, [][]byte{[]byte("Tr")})
	description = decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	if len(description) != 1 || description[0].oid != oidBool {
		t.Fatalf("extended CAST RowDescription = %+v", description)
	}
	rows = rowsOf(t, messages)
	if len(rows) != 1 || string(rows[0][0]) != "t" {
		t.Fatalf("extended CAST rows = %q", rows)
	}

	c.send(msgParse, parseMsg("cast_bool", `SELECT 'off'::BOOLEAN FROM users WHERE id = 1`))
	c.send(msgBind, bindMsg("cast_bool_portal", "cast_bool", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, describeMsg(targetPortal, "cast_bool_portal"))
	c.send(msgExecute, executeMsg("cast_bool_portal", 0))
	c.send(msgSync, nil)
	binary := c.until(msgReadyForQuery)
	binaryDescription := decodeRowDescription(t, find(t, binary, msgRowDescription).body)
	if len(binaryDescription) != 1 || binaryDescription[0].oid != oidBool ||
		binaryDescription[0].format != formatBinary {
		t.Fatalf("binary CAST RowDescription = %+v", binaryDescription)
	}
	if binaryRows := rowsOf(t, binary); len(binaryRows) != 1 ||
		len(binaryRows[0]) != 1 || !bytes.Equal(binaryRows[0][0], []byte{0}) {
		t.Fatalf("binary CAST rows = %v", binaryRows)
	}

	for _, source := range []string{
		`SELECT CAST('not-numeric' AS NUMERIC), 1 / 0 FROM users WHERE 1 = 0`,
		`SELECT CAST('not-numeric' AS NUMERIC), 1 / 0 FROM users OFFSET 7`,
	} {
		lazy := c.query(source)
		if has(lazy, msgErrorResponse) || len(rowsOf(t, lazy)) != 0 {
			t.Fatalf("lazy projection %q failed or returned rows: %s", source, tags(lazy))
		}
	}

	if pg := asPGErrorIn(&query.ScalarInvalidTextError{Pos: 3, Target: "NUMERIC"}, "ééCAST"); pg.code != sqlstateInvalidTextRepresentation || pg.position != 3 {
		t.Fatalf("invalid-text mapping = %s/%d", pg.code, pg.position)
	}
}

func TestPostgreSQLTypedStringConstantsWireMetadataValuesAndErrors(t *testing.T) {
	c := connect(t)
	messages := c.query(`SELECT BOOL 'tr', BOOLEAN 'off', TEXT 'x',
		TEXT 't'::BOOL::TEXT FROM users WHERE id = 1`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	wantNames := []string{"bool", "bool", "text", "text"}
	wantOIDs := []int32{oidBool, oidBool, oidText, oidText}
	if len(description) != len(wantNames) {
		t.Fatalf("typed-constant RowDescription = %+v", description)
	}
	for i := range description {
		if description[i].name != wantNames[i] || description[i].oid != wantOIDs[i] {
			t.Fatalf("typed-constant column[%d] = %+v, want %q/OID %d",
				i, description[i], wantNames[i], wantOIDs[i])
		}
	}
	rows := rowsOf(t, messages)
	if len(rows) != 1 || len(rows[0]) != 4 ||
		string(rows[0][0]) != "t" || string(rows[0][1]) != "f" ||
		string(rows[0][2]) != "x" || string(rows[0][3]) != "true" {
		t.Fatalf("typed-constant rows = %q", rows)
	}

	ordered := c.query(`SELECT BOOL 't' FROM users WHERE id = 1 ORDER BY bool`)
	if has(ordered, msgErrorResponse) || len(rowsOf(t, ordered)) != 1 {
		t.Fatalf("generated BOOL label did not resolve in ORDER BY: %s", tags(ordered))
	}

	valuesMessages := c.query(`VALUES (BOOL 't', TEXT 'x')`)
	valuesDescription := decodeRowDescription(t, find(t, valuesMessages, msgRowDescription).body)
	if len(valuesDescription) != 2 || valuesDescription[0].name != "column1" ||
		valuesDescription[0].oid != oidBool || valuesDescription[1].name != "column2" ||
		valuesDescription[1].oid != oidText {
		t.Fatalf("typed VALUES RowDescription = %+v", valuesDescription)
	}
	valuesRows := rowsOf(t, valuesMessages)
	if len(valuesRows) != 1 || string(valuesRows[0][0]) != "t" || string(valuesRows[0][1]) != "x" {
		t.Fatalf("typed VALUES rows = %q", valuesRows)
	}

	boundValues := c.extendedSQL(
		`VALUES (BOOL 't', TEXT 'x'), ($1, $2)`,
		[][]byte{[]byte("off"), []byte("bound")},
	)
	boundDescription := decodeRowDescription(t, find(t, boundValues, msgRowDescription).body)
	if len(boundDescription) != 2 || boundDescription[0].oid != oidBool ||
		boundDescription[1].oid != oidText {
		t.Fatalf("bound typed VALUES RowDescription = %+v", boundDescription)
	}
	boundRows := rowsOf(t, boundValues)
	if len(boundRows) != 2 || string(boundRows[0][0]) != "t" ||
		string(boundRows[0][1]) != "x" || string(boundRows[1][0]) != "f" ||
		string(boundRows[1][1]) != "bound" {
		t.Fatalf("bound typed VALUES rows = %q", boundRows)
	}
	expectError(t, c.extendedSQL(
		`VALUES (BOOL 't'), ($1)`, [][]byte{[]byte("o")},
	), sqlstateInvalidTextRepresentation)

	for _, tc := range []struct {
		source, wantMsg string
	}{
		{`SELECT BOOL 'o' FROM users WHERE 1 = 0`, `invalid input syntax for type boolean: "o"`},
		{`SELECT BOOLEAN 'not-bool' FROM users OFFSET 999`, `invalid input syntax for type boolean: "not-bool"`},
	} {
		fields := expectError(t, c.query(tc.source), sqlstateInvalidTextRepresentation)
		if fields['P'] == "" {
			t.Fatalf("%q omitted typed-input position", tc.source)
		}
		if fields['M'] != tc.wantMsg {
			t.Fatalf("%q message = %q, want %q", tc.source, fields['M'], tc.wantMsg)
		}
	}

	for _, source := range []string{
		`SELECT BOOL 't'::NUMERIC`,
		`SELECT BOOL 't'::JSON`,
		`SELECT CASE WHEN false THEN BOOL 't'::NUMERIC ELSE 1 END`,
	} {
		fields := expectError(t, c.query(source), sqlstateCannotCoerce)
		if fields['P'] == "" {
			t.Fatalf("%q omitted cannot-coerce position", source)
		}
	}

	for _, source := range []string{
		`SELECT pg_catalog.bool 't'`,
		`SELECT bool(1) 't'`,
		`SELECT bool[] 't'`,
		`SELECT BOOL U&'t'`,
		`SELECT VARCHAR 'x'`,
		`SELECT CHAR 'x'`,
		`SELECT CHARACTER 'x'`,
	} {
		fields := expectError(t, c.query(source), sqlstateFeatureNotSupported)
		if fields['P'] == "" {
			t.Fatalf("%q omitted unsupported typed-constant position", source)
		}
	}

	for _, test := range []struct {
		source string
		code   string
		at     string
	}{
		{
			source: `SELECT id FROM users WHERE EXISTS (SELECT BOOL 'o')`,
			code:   sqlstateInvalidTextRepresentation,
			at:     "'o'",
		},
		{
			source: `SELECT id FROM users WHERE id = (SELECT BOOL 't'::NUMERIC)`,
			code:   sqlstateCannotCoerce,
			at:     "NUMERIC",
		},
	} {
		fields := expectError(t, c.query(test.source), test.code)
		wantPosition := strconv.Itoa(strings.LastIndex(test.source, test.at) + 1)
		if fields['P'] != wantPosition {
			t.Fatalf("nested typed error %q position = %q, want %s",
				test.source, fields['P'], wantPosition)
		}
	}
}

func TestPostgreSQLIntegerConstantsWire(t *testing.T) {
	c := connect(t)
	msg := c.query(`SELECT int2 '-0x8000', int4 '0b_10_0101', int8 '9223372036854775807' FROM users WHERE id=int4 '01'`)
	desc := decodeRowDescription(t, find(t, msg, msgRowDescription).body)
	rows := rowsOf(t, msg)
	if len(desc) != 3 || len(rows) != 1 {
		t.Fatalf("columns=%v rows=%q", desc, rows)
	}
	for i, want := range []string{"-32768", "37", "9223372036854775807"} {
		if string(rows[0][i]) != want || desc[i].name != []string{"int2", "int4", "int8"}[i] {
			t.Fatalf("columns=%v rows=%q", desc, rows)
		}
	}
	for _, tc := range []struct{ source, state string }{
		{"SELECT int2 '32768'", sqlstateNumericValueOutOfRange},
		{"SELECT int4 '1__2'", sqlstateInvalidTextRepresentation},
		{"SELECT int8 '-9223372036854775809' WHERE FALSE", sqlstateNumericValueOutOfRange},
	} {
		fields := expectError(t, c.query(tc.source), tc.state)
		if fields['P'] != "13" {
			t.Fatalf("%s: %v", tc.source, fields)
		}
	}
	rows = rowsOf(t, c.query("SELECT int4 '012' + int2 '-2', int8 '0xff' * 2"))
	if len(rows) != 1 || len(rows[0]) != 2 {
		t.Fatalf("arithmetic rows=%q", rows)
	}
	// Computed NUMERIC values can use scientific notation on the wire.
	for i, want := range []float64{10, 510} {
		got, err := strconv.ParseFloat(string(rows[0][i]), 64)
		if err != nil || got != want {
			t.Fatalf("arithmetic rows=%q", rows)
		}
	}
	rows = rowsOf(t, c.query("VALUES (int2 '0o273'), (int8 '-12')"))
	if len(rows) != 2 || string(rows[0][0]) != "187" || string(rows[1][0]) != "-12" {
		t.Fatalf("VALUES rows=%q", rows)
	}
}

func TestPGInputIsValidWire(t *testing.T) {
	c := connect(t)
	msg := c.query(`SELECT pg_input_is_valid('50000','int2'), pg_catalog.pg_input_is_valid('0X_FFFF','bigint'), pg_input_is_valid(NULL,'bool'), pg_input_is_valid('foo',NULL)`)
	if has(msg, msgErrorResponse) {
		t.Fatalf("validation failed: %s", tags(msg))
	}
	desc := decodeRowDescription(t, find(t, msg, msgRowDescription).body)
	for _, column := range desc {
		if column.name != "pg_input_is_valid" || column.oid != oidBool {
			t.Fatalf("metadata %+v", desc)
		}
	}
	rows := rowsOf(t, msg)
	if len(rows) != 1 || len(rows[0]) != 4 || string(rows[0][0]) != "f" || string(rows[0][1]) != "t" || rows[0][2] != nil || rows[0][3] != nil {
		t.Fatalf("rows %q", rows)
	}
	bound := c.extendedSQL(`SELECT pg_input_is_valid($1,$2)`, [][]byte{[]byte("-32768"), []byte("SMALLINT")})
	rows = rowsOf(t, bound)
	if len(rows) != 1 || string(rows[0][0]) != "t" {
		t.Fatalf("bound rows %q", rows)
	}
	expectError(t, c.query("SELECT pg_input_is_valid('1','my_domain')"), sqlstateFeatureNotSupported)
	rows = rowsOf(t, c.query("SELECT id FROM users WHERE pg_input_is_valid('true', 'bool') AND id = 1"))
	if len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("predicate rows %q", rows)
	}
}

func TestPGNumericInputWire(t *testing.T) {
	c := connect(t)
	msgs := c.query(`SELECT pg_input_is_valid('1234.567','numeric(8,4)'),
  pg_catalog.pg_input_is_valid('1234.567','numeric(7,4)'),
  pg_input_is_valid('1e400000','numeric'),pg_input_is_valid('34xyz','decimal'),
  pg_input_is_valid('34.5','numeric'),pg_input_is_valid('1e400','float4'),
  pg_input_is_valid('1e4000','float8')`)
	rows := rowsOf(t, msgs)
	if len(rows) != 1 || len(rows[0]) != 7 {
		t.Fatalf("rows %q", rows)
	}
	for i, want := range []string{"t", "f", "f", "f", "t", "f", "f"} {
		if string(rows[0][i]) != want {
			t.Fatalf("rows %q", rows)
		}
	}
	bound := c.extendedSQL("SELECT pg_input_is_valid($1,$2)", [][]byte{[]byte("-99500"), []byte("numeric(2,-3)")})
	rows = rowsOf(t, bound)
	if len(rows) != 1 || string(rows[0][0]) != "f" {
		t.Fatalf("bound rows %q", rows)
	}
}

func TestPGBinaryInputWire(t *testing.T) {
	c := connect(t)
	msg := c.query(`SELECT pg_input_is_valid('xF','bit(4)'), pg_input_is_valid('01','bit'),
 pg_catalog.pg_input_is_valid('01','pg_catalog.bit'), pg_input_is_valid('Xff','varbit(7)'),
 pg_input_is_valid('{"x":1e131072}', 'jsonb'), pg_input_is_valid('{"x":1e131072}', 'json')`)
	rows := rowsOf(t, msg)
	if len(rows) != 1 || len(rows[0]) != 6 {
		t.Fatalf("rows %q", rows)
	}
	for i, want := range []string{"t", "f", "t", "f", "f", "t"} {
		if string(rows[0][i]) != want {
			t.Fatalf("rows %q", rows)
		}
	}
	for _, tc := range []struct{ value, target, want string }{
		{`\x00 FF`, "bytea", "t"}, {`\x0`, "bytea", "f"}, {`"\u0000"`, "jsonb", "f"}, {`"\ud800\udfff"`, "jsonb", "t"},
	} {
		rows := rowsOf(t, c.extendedSQL("SELECT pg_input_is_valid($1,$2)", [][]byte{[]byte(tc.value), []byte(tc.target)}))
		if len(rows) != 1 || len(rows[0]) != 1 || string(rows[0][0]) != tc.want {
			t.Fatalf("%+v rows %q", tc, rows)
		}
	}
}

func TestPGIdentifierInputWire(t *testing.T) {
	c := connect(t)
	for _, tc := range []struct{ value, target, want string }{
		{"0xffffffff", "pg_catalog.oid", "t"}, {"4294967296", "oid", "f"},
		{"20 23 25", "oidvector", "t"}, {"1,2", "pg_catalog.oidvector", "f"},
		{"(24,1)", "pg_catalog.tid", "t"}, {"(24,65536)", "tid", "f"},
		{"16/B374D848", "pg_catalog.pg_lsn", "t"}, {"16/zz", "pg_lsn", "f"},
	} {
		rows := rowsOf(t, c.extendedSQL("SELECT pg_catalog.pg_input_is_valid($1,$2)", [][]byte{[]byte(tc.value), []byte(tc.target)}))
		if len(rows) != 1 || len(rows[0]) != 1 || string(rows[0][0]) != tc.want {
			t.Fatalf("%+v rows %q", tc, rows)
		}
	}
}

func TestPGNetworkInputWire(t *testing.T) {
	c := connect(t)
	for _, tc := range []struct{ value, target, want string }{
		{"0800.2b01.0203", "pg_catalog.macaddr", "t"}, {"08:00:2b:ff:fe:01:02:03", "macaddr", "f"},
		{"0800.2bff.fe01.0203", "pg_catalog.macaddr8", "t"}, {"08:00-2b:01:02:03", "macaddr8", "f"},
		{"192.0.2.5/24", "inet", "t"}, {"192.0.2.5/24", "cidr", "f"},
		{"0xc00002/24", "pg_catalog.cidr", "t"}, {"2001:db8::/32", "cidr", "t"},
		{"2001:db8::1/32", "pg_catalog.cidr", "f"}, {"::ffff:192.0.2.1", "pg_catalog.inet", "t"},
	} {
		rows := rowsOf(t, c.extendedSQL("SELECT pg_catalog.pg_input_is_valid($1,$2)", [][]byte{[]byte(tc.value), []byte(tc.target)}))
		if len(rows) != 1 || len(rows[0]) != 1 || string(rows[0][0]) != tc.want {
			t.Fatalf("%+v rows %q", tc, rows)
		}
	}
}

// TestIntegerArithmeticPublishesPostgreSQLTypes pins PostgreSQL's
// RowDescription types for integer arithmetic: int4 / int4 is int4 and
// truncates, int2 / int2 is int2, and numeric / int is numeric.
func TestIntegerArithmeticPublishesPostgreSQLTypes(t *testing.T) {
	c := connect(t)
	messages := c.query(`SELECT 10/4 AS q, 7::int2 / 2::int2 AS s, 10::numeric / 4 AS n FROM users WHERE id = 1`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	if len(description) != 3 || description[0].oid != oidInt4 || description[1].oid != oidInt2 ||
		description[2].oid != oidNumeric {
		t.Fatalf("RowDescription = %+v", description)
	}
	rows := rowsOf(t, messages)
	if len(rows) != 1 || string(rows[0][0]) != "2" || string(rows[0][1]) != "3" ||
		!strings.HasPrefix(string(rows[0][2]), "2.5") {
		t.Fatalf("rows = %q", rows)
	}
}

// TestAggregatesPublishPostgreSQLTypes pins SUM and AVG result types: over
// an untyped document path both are numeric, as PostgreSQL resolves them,
// and AVG prints numeric division's scale.
func TestAggregatesPublishPostgreSQLTypes(t *testing.T) {
	c := connect(t)
	messages := c.query(`SELECT AVG(age), SUM(age), COUNT(*) FROM users`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	if len(description) != 3 || description[0].oid != oidNumeric || description[1].oid != oidNumeric ||
		description[2].oid != oidInt8 {
		t.Fatalf("RowDescription = %+v", description)
	}
	rows := rowsOf(t, messages)
	if len(rows) != 1 || !strings.Contains(string(rows[0][0]), ".") {
		t.Fatalf("rows = %q", rows)
	}
}

// TestAggregatesOverDeclaredColumnsPublishPostgreSQLTypes pins SUM and AVG
// result types by declared argument type, as PostgreSQL 16 resolves them:
// sum(int4) is int8, avg of an integer is numeric, and both are float8 over
// float8. Every integer DDL spelling stores one integer domain, so a BIGINT
// column sums as int8 too rather than PostgreSQL's numeric.
func TestAggregatesOverDeclaredColumnsPublishPostgreSQLTypes(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE agg_types (id INT4 PRIMARY KEY, i INT4, f DOUBLE PRECISION, d NUMERIC)`))
	requireWireOK(t, c.query(`INSERT INTO agg_types VALUES (1, 1, 0.5, 1.50), (2, 2, 1.5, 2.250)`))
	messages := c.query(`SELECT SUM(i), AVG(i), SUM(f), AVG(f), SUM(d), AVG(d) FROM agg_types`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	want := []uint32{oidInt8, oidNumeric, oidFloat8, oidFloat8, oidNumeric, oidNumeric}
	if len(description) != len(want) {
		t.Fatalf("RowDescription = %+v", description)
	}
	for i := range want {
		if uint32(description[i].oid) != want[i] {
			t.Fatalf("column %d oid = %d, want %d (%+v)", i, description[i].oid, want[i], description)
		}
	}
	rows := rowsOf(t, messages)
	got := make([]string, len(rows[0]))
	for i := range rows[0] {
		got[i] = string(rows[0][i])
	}
	wantRow := []string{"3", "1.5000000000000000", "2", "1", "3.750", "1.8750000000000000"}
	if strings.Join(got, "|") != strings.Join(wantRow, "|") {
		t.Fatalf("row = %q, want %q", got, wantRow)
	}
}

// TestWindowAggregatesPublishNumeric pins window SUM and AVG over an untyped
// path as numeric, with numeric division's scale.
func TestWindowAggregatesPublishNumeric(t *testing.T) {
	c := connect(t)
	messages := c.query(`SELECT AVG(age) OVER () AS a, SUM(age) OVER () AS s FROM users`)
	description := decodeRowDescription(t, find(t, messages, msgRowDescription).body)
	if len(description) != 2 || description[0].oid != oidNumeric || description[1].oid != oidNumeric {
		t.Fatalf("RowDescription = %+v", description)
	}
}
