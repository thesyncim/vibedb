package pgwire

import (
	"testing"
)

func TestPG18Wave1Fixes(t *testing.T) {
	// pg_input_error_info: float4/float8 out-of-range omits "value " prefix; time/timetz supported.
	for _, tc := range []struct {
		val, typ string
		wantMsg  string
		wantCode string
		wantErr  bool
	}{
		{"1e400", "float4", `"1e400" is out of range for type real`, "22003", true},
		{"1e400", "float8", `"1e400" is out of range for type double precision`, "22003", true},
		{"12:00:00", "time", "", "", false},
		{"25:00:00", "time", `date/time field value out of range: "25:00:00"`, "22008", true},
		{"15:36:39 America/New_York", "time", `invalid input syntax for type time: "15:36:39 America/New_York"`, "22007", true},
		{"12:00:00-07", "timetz", "", "", false},
		{"25:00:00 PDT", "timetz", `date/time field value out of range: "25:00:00 PDT"`, "22008", true},
		{"15:36:39 America/New_York", "timetz", `invalid input syntax for type time with time zone: "15:36:39 America/New_York"`, "22007", true},
	} {
		msg, code, hasErr, supported := pgInputErrorInfo(tc.val, tc.typ)
		if !supported || hasErr != tc.wantErr || msg != tc.wantMsg || code != tc.wantCode {
			t.Errorf("pgInputErrorInfo(%q, %q) = (%q, %q, %v, %v), want (%q, %q, %v, true)",
				tc.val, tc.typ, msg, code, hasErr, supported, tc.wantMsg, tc.wantCode, tc.wantErr)
		}
	}

	// pgFormat: %s, %I, %L, %%.
	for _, tc := range []struct {
		spec string
		args []string
		want string
		ok   bool
	}{
		{"%I.%I", []string{"schemax", "tabley"}, "schemax.tabley", true},
		{"%I.%I", []string{"SchemaX", "TableY"}, `"SchemaX"."TableY"`, true},
		{"Hello %s %% %L", []string{"world", "it's"}, "Hello world % 'it''s'", true},
		{"%s %s", []string{"only_one"}, "", false},
		{"%x", []string{"1"}, "", false},
	} {
		got, ok := pgFormatSpec(tc.spec, tc.args, false)
		if ok != tc.ok || got != tc.want {
			t.Errorf("pgFormat(%q, %v) = (%q, %v), want (%q, %v)", tc.spec, tc.args, got, ok, tc.want, tc.ok)
		}
	}

	// Fixed GUCs and niladic shims.
	c := connectSQLCatalog(t)

	rows := rowsOf(t, c.query(`SHOW max_prepared_transactions`))
	if len(rows) != 1 || string(rows[0][0]) != "0" {
		t.Fatalf("SHOW max_prepared_transactions = %q, want 0", rows)
	}
	rows = rowsOf(t, c.query(`SELECT getdatabaseencoding()`))
	if len(rows) != 1 || string(rows[0][0]) != "UTF8" {
		t.Fatalf("getdatabaseencoding() = %q, want UTF8", rows)
	}
	rows = rowsOf(t, c.query(`SELECT NOT(pg_numa_available())`))
	if len(rows) != 1 || string(rows[0][0]) != "t" {
		t.Fatalf("NOT(pg_numa_available()) = %q, want t", rows)
	}

	// DO ... RAISE NOTICE emits NoticeResponse.
	msgs := c.query(`DO $$
DECLARE r text[];
BEGIN
  r := parse_ident('Schemax.Tabley');
  RAISE NOTICE '%', format('%I.%I', r[1], r[2]);
  r := parse_ident('"SchemaX"."TableY"');
  RAISE NOTICE '%', format('%I.%I', r[1], r[2]);
END;
$$;`)
	var notices []string
	for _, m := range msgs {
		if m.tag == msgNoticeResponse {
			notices = append(notices, errorFields(m.body)['M'])
		}
	}
	if len(notices) != 2 || notices[0] != "schemax.tabley" || notices[1] != `"SchemaX"."TableY"` {
		t.Fatalf("DO notices = %q, want [schemax.tabley \"SchemaX\".\"TableY\"] (msgs=%v)", notices, msgs)
	}

	// COPY (DML without RETURNING) TO STDOUT reports PG 18.6 error.
	requireWireOK(t, c.query(`CREATE TABLE copydml_unit (id int)`))
	expectError(t, c.query(`COPY (INSERT INTO copydml_unit (id) VALUES (1)) TO STDOUT`), sqlstateFeatureNotSupported)
}
