package pgwire

import (
	"encoding/hex"
	"fmt"
	"testing"
)

// postgresValues are PostgreSQL 16.16's own results at TimeZone UTC for
// SELECT 'input'::type: the type's output text and the bytes of its send
// function.
var postgresValues = []struct{ typ, input, text, binary string }{
	{`float8`, `0`, `0`, "0000000000000000"},
	{`float8`, `1`, `1`, "3ff0000000000000"},
	{`float8`, `-1`, `-1`, "bff0000000000000"},
	{`float8`, `1e6`, `1000000`, "412e848000000000"},
	{`float8`, `1234567`, `1234567`, "4132d68700000000"},
	{`float8`, `123456789012345`, `123456789012345`, "42dc12218377de40"},
	{`float8`, `999999999999999`, `999999999999999`, "430c6bf52633fff8"},
	{`float8`, `1e15`, `1e+15`, "430c6bf526340000"},
	{`float8`, `1e-4`, `0.0001`, "3f1a36e2eb1c432d"},
	{`float8`, `1e-5`, `1e-05`, "3ee4f8b588e368f1"},
	{`float8`, `1.5e-7`, `1.5e-07`, "3e8421f5f40d8376"},
	{`float8`, `0.1`, `0.1`, "3fb999999999999a"},
	{`float8`, `3.141592653589793`, `3.141592653589793`, "400921fb54442d18"},
	{`float8`, `1e100`, `1e+100`, "54b249ad2594c37d"},
	{`float8`, `-1.7976931348623157e308`, `-1.7976931348623157e+308`, "ffefffffffffffff"},
	{`float8`, `5e-324`, `5e-324`, "0000000000000001"},
	{`float8`, `'1.5'`, `1.5`, "3ff8000000000000"},
	{`float8`, `12345678901234.5`, `12345678901234.5`, "42a674e79c5fe500"},
	{`numeric`, `0`, `0`, "0000000000000000"},
	{`numeric`, `0.00`, `0.00`, "0000000000000002"},
	{`numeric`, `-0`, `0`, "0000000000000000"},
	{`numeric`, `1`, `1`, "00010000000000000001"},
	{`numeric`, `-1`, `-1`, "00010000400000000001"},
	{`numeric`, `10000`, `10000`, "00010001000000000001"},
	{`numeric`, `9999.9999`, `9999.9999`, "0002000000000004270f270f"},
	{`numeric`, `0.0001`, `0.0001`, "0001ffff000000040001"},
	{`numeric`, `0.00010`, `0.00010`, "0001ffff000000050001"},
	{`numeric`, `123456789012345678901234567890.123456789`, `123456789012345678901234567890.123456789`, "000b000700000009000c0d801ed204d2162e23340d801ed204d2162e2328"},
	{`numeric`, `-99999999999999999999.12345`, `-99999999999999999999.12345`, "0007000440000005270f270f270f270f270f04d21388"},
	{`numeric`, `1e20`, `100000000000000000000`, "00010005000000000001"},
	{`numeric`, `1e-20`, `0.00000000000000000001`, "0001fffb000000140001"},
	{`numeric`, `1234567890123456`, `1234567890123456`, "000400030000000004d2162e23340d80"},
	{`numeric`, `0.1234567890123456`, `0.1234567890123456`, "0004ffff0000001004d2162e23340d80"},
	{`numeric`, `100000000`, `100000000`, "00010002000000000001"},
	{`numeric`, `-0.5`, `-0.5`, "0001ffff400000011388"},
	{`numeric`, `'1.5'`, `1.5`, "000200000000000100011388"},
	{`numeric`, `12345678.00`, `12345678.00`, "000200010000000204d2162e"},
	{`timestamp`, `2000-01-01 00:00:00`, `2000-01-01 00:00:00`, "0000000000000000"},
	{`timestamp`, `2024-02-29 23:59:59.999999`, `2024-02-29 23:59:59.999999`, "0002b58cd363bfff"},
	{`timestamp`, `1999-12-31 23:59:59.5`, `1999-12-31 23:59:59.5`, "fffffffffff85ee0"},
	{`timestamp`, `0001-01-01 00:00:00`, `0001-01-01 00:00:00`, "ff1fe2ffc59c6000"},
	{`timestamp`, `9999-12-31 23:59:59`, `9999-12-31 23:59:59`, "0380e70b912c3dc0"},
	{`timestamp`, `2026-05-31 10:00:00.120`, `2026-05-31 10:00:00.12`, "0002f618e8e0dcc0"},
	{`timestamptz`, `2000-01-01 00:00:00+00`, `2000-01-01 00:00:00+00`, "0000000000000000"},
	{`timestamptz`, `2024-02-29 23:59:59.999999+00`, `2024-02-29 23:59:59.999999+00`, "0002b58cd363bfff"},
	{`timestamptz`, `2026-05-01 14:30:15.5-07`, `2026-05-01 21:30:15.5+00`, "0002f3c70e3028e0"},
	{`timestamptz`, `2026-01-01 00:30:00+05:30`, `2025-12-31 19:00:00+00`, "0002ea42da062c00"},
	{`date`, `2000-01-01`, `2000-01-01`, "00000000"},
	{`date`, `1970-01-01`, `1970-01-01`, "ffffd533"},
	{`date`, `0001-01-01`, `0001-01-01`, "fff4dbf9"},
	{`date`, `9999-12-31`, `9999-12-31`, "002c95d3"},
	{`date`, `2024-02-29`, `2024-02-29`, "00002279"},
	{`date`, `infinity`, `infinity`, "7fffffff"},
	{`time`, `00:00:00`, `00:00:00`, "0000000000000000"},
	{`time`, `23:59:59.999999`, `23:59:59.999999`, "000000141dd75fff"},
	{`time`, `24:00:00`, `24:00:00`, "000000141dd76000"},
	{`time`, `14:30:15.5`, `14:30:15.5`, "0000000c28494ce0"},
	{`timetz`, `00:00:00+00`, `00:00:00+00`, "000000000000000000000000"},
	{`timetz`, `23:59:59.999999-07`, `23:59:59.999999-07`, "000000141dd75fff00006270"},
	{`timetz`, `14:30:15.5+05:30`, `14:30:15.5+05:30`, "0000000c28494ce0ffffb2a8"},
	{`interval`, `0`, `00:00:00`, "00000000000000000000000000000000"},
	{`interval`, `1 day`, `1 day`, "00000000000000000000000100000000"},
	{`interval`, `2 years 3 mons -4 days 05:06:07.89`, `2 years 3 mons -4 days +05:06:07.89`, "0000000446cfc250fffffffc0000001b"},
	{`interval`, `-00:00:01`, `-00:00:01`, "fffffffffff0bdc00000000000000000"},
	{`bytea`, ``, `\x`, ""},
	{`bytea`, `\xdeadbeef`, `\xdeadbeef`, "deadbeef"},
	{`bytea`, `\xDEADBEEF`, `\xdeadbeef`, "deadbeef"},
	{`bytea`, `raw`, `\x726177`, "726177"},
	{`uuid`, `550E8400-E29B-41D4-A716-446655440000`, `550e8400-e29b-41d4-a716-446655440000`, "550e8400e29b41d4a716446655440000"},
	{`int2`, `0`, `0`, "0000"},
	{`int2`, `-32768`, `-32768`, "8000"},
	{`int2`, `32767`, `32767`, "7fff"},
	{`int4`, `0`, `0`, "00000000"},
	{`int4`, `-2147483648`, `-2147483648`, "80000000"},
	{`int4`, `2147483647`, `2147483647`, "7fffffff"},
	{`int4`, `10`, `10`, "0000000a"},
	{`int4`, `99`, `99`, "00000063"},
	{`int4`, `100`, `100`, "00000064"},
	{`int8`, `0`, `0`, "0000000000000000"},
	{`int8`, `-1`, `-1`, "ffffffffffffffff"},
	{`int8`, `9223372036854775807`, `9223372036854775807`, "7fffffffffffffff"},
	{`int8`, `-9223372036854775808`, `-9223372036854775808`, "8000000000000000"},
	{`int8`, `99`, `99`, "0000000000000063"},
	{`int8`, `100`, `100`, "0000000000000064"},
	{`int8`, `1000000`, `1000000`, "00000000000f4240"},
	{`text`, ``, ``, ""},
	{`text`, `plain`, `plain`, "706c61696e"},
	{`text`, `café "quoted"`, `café "quoted"`, "636166c3a9202271756f74656422"},
	{`bool`, `true`, `t`, "01"},
	{`bool`, `false`, `f`, "00"},
	{`timestamp`, `infinity`, `infinity`, "7fffffffffffffff"},
	{`timestamp`, `-infinity`, `-infinity`, "8000000000000000"},
	{`timestamptz`, `infinity`, `infinity`, "7fffffffffffffff"},
	{`timestamptz`, `-infinity`, `-infinity`, "8000000000000000"},
}

// postgresDifferences are values, written as SQL expressions, that a table
// refuses or returns differently from PostgreSQL 16.16. One that comes to match
// moves to postgresValues.
var postgresDifferences = []struct{ typ, input, text, binary string }{
	{`float8`, `CAST('-0' AS float8)`, `-0`, "8000000000000000"},
	{`float8`, `'NaN'`, `NaN`, "7ff8000000000000"},
	{`float8`, `'Infinity'`, `Infinity`, "7ff0000000000000"},
	{`float8`, `'-Infinity'`, `-Infinity`, "fff0000000000000"},
	{`numeric`, `'NaN'`, `NaN`, "00000000c0000000"},
	{`numeric`, `'Infinity'`, `Infinity`, "00000000d0000020"},
	{`numeric`, `'-Infinity'`, `-Infinity`, "00000000f0000020"},
	{`json`, `'null'`, `null`, "6e756c6c"},
	{`json`, `'"é"'`, `"é"`, "22c3a922"},
	{`json`, `'{"b":1, "a":[1.50,null]}'`, `{"b":1, "a":[1.50,null]}`, "7b2262223a312c202261223a5b312e35302c6e756c6c5d7d"},
	{`jsonb`, `'null'`, `null`, "016e756c6c"},
	{`jsonb`, `'"aé"'`, `"aé"`, "012261c3a922"},
	{`jsonb`, `'{"b":1,"a":[1.50,null]}'`, `{"a": [1.50, null], "b": 1}`, "017b2261223a205b312e35302c206e756c6c5d2c202262223a20317d"},
	{`jsonb`, `'1e5'`, `100000`, "01313030303030"},
	{`jsonb`, `'""'`, `""`, "012222"},
	{`jsonb`, `'1.0'`, `1.0`, "01312e30"},
	{`int4[]`, `'{}'`, `{}`, "000000000000000000000017"},
	{`int4[]`, `'{1,NULL,3}'`, `{1,NULL,3}`, "00000001000000010000001700000003000000010000000400000001ffffffff0000000400000003"},
	{`int4[]`, `'{{1,2},{3,4}}'`, `{{1,2},{3,4}}`, "000000020000000000000017000000020000000100000002000000010000000400000001000000040000000200000004000000030000000400000004"},
	{`text[]`, `'{}'`, `{}`, "000000000000000000000019"},
	{`text[]`, `'{a,"b c",NULL,"NULL"}'`, `{a,"b c",NULL,"NULL"}`, "0000000100000001000000190000000400000001000000016100000003622063ffffffff000000044e554c4c"},
}

// storedValue writes the SQL expression input to a new column of type typ and
// reads it back in both formats; ok is false if the table refuses it.
func storedValue(t *testing.T, c *testClient, table int, typ, input string) (text, bin string, ok bool) {
	t.Helper()
	c.query(fmt.Sprintf("DROP TABLE IF EXISTS pg%d", table))
	if msgs := c.query(fmt.Sprintf("CREATE TABLE pg%d (id INTEGER PRIMARY KEY, v %s)", table, typ)); has(msgs, msgErrorResponse) {
		return "", "", false
	}
	if msgs := c.query(fmt.Sprintf("INSERT INTO pg%d VALUES (1, %s)", table, input)); has(msgs, msgErrorResponse) {
		return "", "", false
	}
	var got [2]string
	for _, format := range []int16{formatText, formatBinary} {
		c.send(msgParse, parseMsg("", fmt.Sprintf("SELECT v FROM pg%d", table)))
		c.send(msgBind, bindMsg("", "", nil, nil, []int16{format}))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		rows := rowsOf(t, c.until(msgReadyForQuery))
		if len(rows) != 1 || len(rows[0]) != 1 {
			return "", "", false
		}
		if got[format] = string(rows[0][0]); format == formatBinary {
			got[format] = hex.EncodeToString(rows[0][0])
		}
	}
	return got[formatText], got[formatBinary], true
}

func TestValuesMatchPostgreSQL(t *testing.T) {
	c := connect(t)
	c.query("SET vibedb.typed_results = on")
	for i, v := range postgresValues {
		input := "'" + v.input + "'"
		switch v.typ {
		case "float8", "numeric", "bool":
			input = v.input
		}
		text, bin, ok := storedValue(t, c, i, v.typ, input)
		if !ok {
			t.Errorf("%s %s is refused", v.typ, input)
		} else if text != v.text || bin != v.binary {
			t.Errorf("%s %s is sent as %q and %s, PostgreSQL sends %q and %s", v.typ, input, text, bin, v.text, v.binary)
		}
	}
	for i, v := range postgresDifferences {
		if text, bin, ok := storedValue(t, c, len(postgresValues)+i, v.typ, v.input); ok && text == v.text && bin == v.binary {
			t.Errorf("%s %s now matches PostgreSQL: move it to postgresValues", v.typ, v.input)
		}
	}
}
