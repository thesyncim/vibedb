package sql

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

// The SQLSTATE and value of each input are PostgreSQL 16's, from
// pg_input_error_info and a cast.
func TestCoerceUnknownMatchesPostgreSQLInput(t *testing.T) {
	for _, tc := range []struct {
		typ               SQLType
		text, code, value string
	}{
		{SQLTypeInt4, `5`, ``, `5`},
		{SQLTypeInt4, ` +5 `, ``, `5`},
		{SQLTypeInt4, `0x10`, ``, `16`},
		{SQLTypeInt4, `0b11`, ``, `3`},
		{SQLTypeInt4, `1_000`, ``, `1000`},
		{SQLTypeInt4, `abc`, `22P02`, ``},
		{SQLTypeInt4, ``, `22P02`, ``},
		{SQLTypeInt4, `5.0`, `22P02`, ``},
		{SQLTypeInt4, `1e2`, `22P02`, ``},
		{SQLTypeInt4, `2147483647`, ``, `2147483647`},
		{SQLTypeInt4, `2147483648`, `22003`, ``},
		{SQLTypeInt4, `-2147483648`, ``, `-2147483648`},
		{SQLTypeInt2, `32768`, `22003`, ``},
		{SQLTypeInt8, `9223372036854775807`, ``, `9223372036854775807`},
		{SQLTypeInt8, `9223372036854775808`, `22003`, ``},
		{SQLTypeInt8, `x`, `22P02`, ``},
		{SQLTypeNumeric, `1.50`, ``, `1.50`},
		{SQLTypeNumeric, `1e3`, ``, `1000`},
		{SQLTypeNumeric, `NaN`, ``, `NaN`},
		{SQLTypeNumeric, `Infinity`, ``, `Infinity`},
		{SQLTypeNumeric, `0x1F`, ``, `31`},
		{SQLTypeNumeric, `.5`, ``, `0.5`},
		{SQLTypeNumeric, `1.2.3`, `22P02`, ``},
		{SQLTypeNumeric, ``, `22P02`, ``},
		{SQLTypeFloat8, `1e3`, ``, `1000`},
		{SQLTypeFloat8, `NaN`, ``, `NaN`},
		{SQLTypeFloat8, `inf`, ``, `Infinity`},
		{SQLTypeFloat8, `1e400`, `22003`, ``},
		{SQLTypeFloat8, `abc`, `22P02`, ``},
		{SQLTypeFloat4, `1e39`, `22003`, ``},
		{SQLTypeBool, `t`, ``, `true`},
		{SQLTypeBool, ` YES `, ``, `true`},
		{SQLTypeBool, `on`, ``, `true`},
		{SQLTypeBool, `of`, ``, `false`},
		{SQLTypeBool, `o`, `22P02`, ``},
		{SQLTypeBool, `0`, ``, `false`},
		{SQLTypeBool, `maybe`, `22P02`, ``},
		{SQLTypeDate, `2024-1-5`, ``, `2024-01-05`},
		{SQLTypeDate, `2024-02-30`, `22008`, ``},
		{SQLTypeDate, `January 5, 2024`, ``, `2024-01-05`},
		{SQLTypeDate, `epoch`, ``, `1970-01-01`},
		{SQLTypeDate, `nope`, `22007`, ``},
		{SQLTypeDate, `5/1/2024`, ``, `2024-05-01`},
		{SQLTypeDate, `20240105`, ``, `2024-01-05`},
		{SQLTypeTimestamp, `2024-1-5 3:04`, ``, `2024-01-05T03:04:00.000000Z`},
		{SQLTypeTimestamp, `2024-01-05T03:04:05.5`, ``, `2024-01-05T03:04:05.500000Z`},
		{SQLTypeTimestamp, `x`, `22007`, ``},
		{SQLTypeTimestampTZ, `2024-01-05 03:04:05+02`, ``, `2024-01-05T01:04:05.000000Z`},
		{SQLTypeTime, `3:4`, ``, `03:04:00`},
		{SQLTypeTime, `25:00`, `22008`, ``},
		{SQLTypeUUID, `A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11`, ``, `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11`},
		{SQLTypeUUID, `{a0eebc999c0b4ef8bb6d6bb9bd380a11}`, ``, `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11`},
		{SQLTypeUUID, `x`, `22P02`, ``},
		{SQLTypeInterval, `90 min`, ``, `01:30:00`},
		{SQLTypeInterval, `foo`, `22007`, ``},
		{SQLTypeBytea, `\x01`, ``, `\x01`},
		{SQLTypeBytea, `\x0`, `22023`, ``},
	} {
		got, err := CoerceUnknown(tc.typ, tc.text, time.Now())
		var input *InputError
		if errors.As(err, &input) {
			if input.Code != tc.code || input.Type != tc.typ {
				t.Errorf("%v %q: SQLSTATE %s, PostgreSQL %q", tc.typ, tc.text, input.Code, tc.code)
			}
			continue
		}
		if err != nil || tc.code != "" {
			t.Errorf("%v %q = %+v, %v; PostgreSQL %q", tc.typ, tc.text, got, err, tc.code)
			continue
		}
		value := got.Text
		switch got.Kind {
		case OperandBool:
			value = strconv.FormatBool(got.Bool)
		case OperandNumber:
			g, gErr := strconv.ParseFloat(value, 64)
			w, wErr := strconv.ParseFloat(tc.value, 64)
			if gErr == nil && wErr == nil && g == w {
				continue
			}
		}
		if value != tc.value {
			t.Errorf("%v %q = %q, PostgreSQL %q", tc.typ, tc.text, value, tc.value)
		}
	}
}

// literalColumns types columns by name in every table.
type literalColumns map[string]SQLType

func (c literalColumns) ResolveColumnType(_ string, segments []Segment) SQLType {
	if len(segments) != 1 {
		return SQLTypeUnknown
	}
	return c[string(segments[0].Key)]
}

// Wherever a statement compares a typed column with a quoted literal or an
// untyped parameter, bad input is the input function's error, and a typed
// operand of another type is an undefined operator.
func TestBindStatementTypesReadsUnknownOperands(t *testing.T) {
	columns := literalColumns{
		"id": SQLTypeInt4, "n": SQLTypeInt4, "m": SQLTypeInt4, "s": SQLTypeText, "b": SQLTypeBool,
		"d": SQLTypeDate, "u": SQLTypeUUID, "f": SQLTypeFloat8,
	}
	code := func(err error) string {
		var coded interface{ SQLState() string }
		var undefined *UndefinedOperatorError
		switch {
		case err == nil:
			return ""
		case errors.As(err, &undefined):
			return "42883"
		case errors.As(err, &coded):
			return coded.SQLState()
		}
		return err.Error()
	}
	for _, tc := range []struct{ sql, code string }{
		{`SELECT id FROM t WHERE n < '5'`, ""},
		{`SELECT id FROM t WHERE n < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE 'x' < n`, "22P02"},
		{`SELECT id FROM t WHERE n = '99999999999'`, "22003"},
		{`SELECT id FROM t WHERE n IN (1, 'x')`, "22P02"},
		{`SELECT id FROM t WHERE n NOT IN ('1', 'x')`, "22P02"},
		{`SELECT id FROM t WHERE n BETWEEN '1' AND 'x'`, "22P02"},
		{`SELECT id FROM t WHERE n + 1 > 'x'`, "22P02"},
		{`SELECT id FROM t WHERE n > '1' + n`, ""},
		{`SELECT id FROM t WHERE n > 'x' + n`, "22P02"},
		{`SELECT id FROM t WHERE COALESCE(n, 0) = 'x'`, "22P02"},
		{`SELECT id FROM t WHERE COALESCE(n, 'x') = 0`, "22P02"},
		{`SELECT CASE WHEN n > 'x' THEN 1 END FROM t`, "22P02"},
		{`SELECT n FROM t GROUP BY n HAVING n > 'x'`, "22P02"},
		{`SELECT n FROM t GROUP BY n HAVING max(n) > 'x'`, "22P02"},
		{`SELECT a.id FROM t a JOIN t b ON a.id = b.id AND b.n < 'x'`, "22P02"},
		{`SELECT x.n FROM (SELECT n FROM t) x WHERE x.n < 'x'`, "22P02"},
		{`WITH x AS (SELECT n FROM t) SELECT n FROM x WHERE n < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t i WHERE i.n < 'x')`, "22P02"},
		{`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t i WHERE t.n < 'x')`, "22P02"},
		{`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t i WHERE EXISTS (SELECT 1 FROM t j WHERE t.n < 'x'))`, "22P02"},
		{`SELECT id FROM t WHERE EXISTS (SELECT i.id FROM t i UNION SELECT i.id FROM t i WHERE t.n < 'x')`, "22P02"},
		{`DELETE FROM t WHERE EXISTS (SELECT 1 FROM t i WHERE t.n < 'x')`, "22P02"},
		{`UPDATE t SET m = 1 WHERE EXISTS (SELECT 1 FROM t i WHERE t.n < 'x')`, "22P02"},
		{`SELECT o.id FROM t o JOIN LATERAL (SELECT o.n AS k FROM t) l ON true WHERE l.k < 'x'`, "22P02"},
		{`SELECT id FROM (SELECT * FROM t) y WHERE n < 'x'`, "22P02"},
		{`SELECT id FROM (SELECT z.* FROM t z) y WHERE n < 'x'`, "22P02"},
		{`WITH y AS (SELECT * FROM t) SELECT id FROM y WHERE n < 'x'`, "22P02"},
		{`SELECT id FROM (SELECT * FROM t UNION ALL SELECT * FROM t) y WHERE n < 'x'`, "22P02"},
		{`SELECT id FROM (SELECT id, row_number() OVER (ORDER BY n) AS r FROM t) y WHERE r < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE n < (SELECT '5')`, "42883"},
		{`SELECT id FROM t WHERE n IN (SELECT '5')`, "42883"},
		{`SELECT id FROM t WHERE n IN (SELECT '5' UNION ALL SELECT '42')`, "42883"},
		{`SELECT id FROM t WHERE n IN (SELECT 5 UNION SELECT 'x')`, "22P02"},
		{`SELECT x FROM generate_series(1, 10) AS g(x) WHERE x < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE length(s) < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE mod(n, 10) < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE coalesce(n, 0) < 'x'`, "22P02"},
		{`SELECT id FROM t WHERE s < 'x'`, ""},
		{`SELECT id FROM t WHERE b = 'x'`, "22P02"},
		{`SELECT id FROM t WHERE d < '2024-1-5'`, ""},
		{`SELECT id FROM t WHERE d < 'x'`, "22007"},
		{`SELECT id FROM t WHERE d < '2024-02-30'`, "22008"},
		{`SELECT id FROM t WHERE u = 'x'`, "22P02"},
		{`SELECT id FROM t WHERE f > 'x'`, "22P02"},
		{`SELECT id FROM t WHERE n < '5'::text`, "42883"},
		{`SELECT id FROM t WHERE n = '5'::varchar`, "42883"},
		{`SELECT id FROM t WHERE n = TEXT '5'`, "42883"},
		{`SELECT id FROM t WHERE '5'::text > n`, "42883"},
		{`SELECT id FROM t WHERE n + 1 = '5'::text`, "42883"},
		{`SELECT id FROM t WHERE s = '5'::text`, ""},
		{`SELECT id FROM t WHERE d < '2024-1-5'::date`, ""},
		{`SELECT id FROM t WHERE d < DATE '2024-1-5'`, ""},
		{`SELECT id FROM t WHERE d < s::date`, ""},
		{`SELECT id FROM t WHERE u = s::uuid`, ""},
		{`SELECT id FROM t WHERE d < s`, "42883"},
		{`SELECT id FROM t WHERE n = b`, ""},
		{`SELECT id FROM t WHERE s = 5`, "42883"},
		{`DELETE FROM t WHERE n < 'x'`, "22P02"},
		{`DELETE FROM t WHERE n < '5' RETURNING n > 'x'`, "22P02"},
		{`UPDATE t SET m = 1 WHERE n < 'x'`, "22P02"},
		{`UPDATE t SET m = CASE WHEN n < 'x' THEN 1 ELSE 2 END`, "22P02"},
		{`INSERT INTO t (id) SELECT id FROM t WHERE n < 'x'`, "22P02"},
		{`INSERT INTO t (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 1 WHERE t.n < 'x'`, "22P02"},
		{`INSERT INTO t (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 1 WHERE excluded.n < 'x'`, "22P02"},
	} {
		parsed, err := ParseStatement(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got := code(BindStatementTypes(parsed, columns, nil, time.Now())); got != tc.code {
			t.Errorf("%s: %q, PostgreSQL %q", tc.sql, got, tc.code)
		}
	}
	for _, tc := range []struct {
		sql  string
		want []SQLType
	}{
		{`SELECT id FROM t WHERE n < ? AND d = ? AND s = ?`, []SQLType{SQLTypeInt4, SQLTypeDate, SQLTypeUnknown}},
		{`UPDATE t SET m = m + ? WHERE u = ?`, []SQLType{SQLTypeInt4, SQLTypeUUID}},
		{`DELETE FROM t WHERE ? > f OR b = ?`, []SQLType{SQLTypeFloat8, SQLTypeBool}},
		{`DELETE FROM t WHERE n IN (?, ?) AND f BETWEEN ? AND ?`, []SQLType{SQLTypeInt4, SQLTypeInt4, SQLTypeFloat8, SQLTypeFloat8}},
	} {
		parsed, err := ParseStatement(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		got := make([]SQLType, parsed.Params())
		if err := BindStatementTypes(parsed, columns, got, time.Now()); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		for i := range tc.want {
			if got[i] != tc.want[i] {
				t.Errorf("%s: $%d is %v, want %v", tc.sql, i+1, got[i], tc.want[i])
			}
		}
	}
	declared := []SQLType{SQLTypeText}
	parsed, err := ParseStatement(`DELETE FROM t WHERE n < ?`)
	if err != nil {
		t.Fatal(err)
	}
	if got := code(BindStatementTypes(parsed, columns, declared, time.Now())); got != "42883" {
		t.Errorf("integer < text parameter: %q, PostgreSQL 42883", got)
	}

	declared = []SQLType{SQLTypeBool, SQLTypeUnknown}
	parsed, err = ParseStatement(`DELETE FROM t WHERE b IN (SELECT ? UNION ALL SELECT ?)`)
	if err != nil {
		t.Fatal(err)
	}
	if err := BindStatementTypes(parsed, columns, declared, time.Now()); err != nil || declared[1] != SQLTypeBool {
		t.Errorf("boolean IN a union with a boolean parameter: $2 is %v, %v", declared[1], err)
	}
}
