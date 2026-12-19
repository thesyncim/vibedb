package gateway

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// settingStep is one statement and PostgreSQL's answer: an error SQLSTATE and
// message, or success with an optional single value ("<null>" for SQL NULL).
type settingStep struct {
	sql     string
	code    string
	message string
	value   string
	// params, when non-nil, runs the statement through Parse/Bind/Execute
	// with these text parameters.
	params []string
}

const settingNull = "<null>"

func settingSingleValue(t *testing.T, sql string, messages map[byte][][]byte) string {
	t.Helper()
	rows := messages['D']
	if len(rows) != 1 || len(rows[0]) < 6 || binary.BigEndian.Uint16(rows[0][:2]) != 1 {
		t.Fatalf("%s: DataRow = %q, want one single-column row", sql, rows)
	}
	length := int(int32(binary.BigEndian.Uint32(rows[0][2:6])))
	if length < 0 {
		return settingNull
	}
	return string(rows[0][6 : 6+length])
}

// TestPostgreSQLCustomSettingsMatchPostgres pins PostgreSQL's run-time
// parameter registry on the embedded pgwire server and on the cluster
// gateway: custom (dotted) placeholder parameters with SET, SET LOCAL, RESET,
// SHOW, current_setting and set_config and their transactional semantics;
// 42704 for an unknown name, 42602 for an invalid custom name, 55P02 for a
// parameter that cannot be changed, and SHOW server_version agreeing with
// version().
func TestPostgreSQLCustomSettingsMatchPostgres(t *testing.T) {
	ok := func(sql string) settingStep { return settingStep{sql: sql} }
	val := func(sql, value string) settingStep { return settingStep{sql: sql, value: value} }
	fail := func(sql, code, message string) settingStep {
		return settingStep{sql: sql, code: code, message: message}
	}
	cases := []struct {
		name  string
		steps []settingStep
	}{
		{"set_show_current_setting", []settingStep{
			ok(`SET foo.bar = 1`), val(`SHOW foo.bar`, "1"),
			val(`SELECT current_setting('foo.bar')`, "1"),
			ok(`SET SESSION Foo.Bar TO 'hello world'`), val(`SHOW foo.bar`, "hello world"),
			ok(`SET "foo.bar.baz" = 2`), val(`SELECT current_setting('foo.bar.baz', false)`, "2"),
		}},
		{"unset_placeholder", []settingStep{
			fail(`SELECT current_setting('foo.baz')`, "42704", `unrecognized configuration parameter "foo.baz"`),
			val(`SELECT current_setting('foo.baz', true)`, settingNull),
			fail(`SHOW foo.nope`, "42704", `unrecognized configuration parameter "foo.nope"`),
		}},
		{"unknown_parameter", []settingStep{
			fail(`SET nosuch = 1`, "42704", `unrecognized configuration parameter "nosuch"`),
			fail(`SHOW nosuch`, "42704", `unrecognized configuration parameter "nosuch"`),
			fail(`RESET nosuch`, "42704", `unrecognized configuration parameter "nosuch"`),
			fail(`SELECT current_setting('nosuch')`, "42704", `unrecognized configuration parameter "nosuch"`),
			val(`SELECT current_setting('nosuch', true)`, settingNull),
		}},
		{"invalid_custom_name", []settingStep{
			fail(`SET "1foo.bar" = 1`, "42602", `invalid configuration parameter name "1foo.bar"`),
			fail(`SET "foo.b ar" = 1`, "42602", `invalid configuration parameter name "foo.b ar"`),
			fail(`SET vibedb.nosuch = 1`, "42602", `invalid configuration parameter name "vibedb.nosuch"`),
			fail(`SET .foo = 1`, "42601", "<any>"),
		}},
		{"transactional", []settingStep{
			ok(`SET foo.bar = 1`),
			ok(`BEGIN`), ok(`SET foo.bar = 2`), val(`SHOW foo.bar`, "2"), ok(`ROLLBACK`), val(`SHOW foo.bar`, "1"),
			ok(`BEGIN`), ok(`SET LOCAL foo.bar = 3`), val(`SHOW foo.bar`, "3"), ok(`COMMIT`), val(`SHOW foo.bar`, "1"),
			ok(`BEGIN`), ok(`SET foo.bar = 4`), ok(`COMMIT`), val(`SHOW foo.bar`, "4"),
			ok(`BEGIN`), ok(`SET foo.fresh = 5`), ok(`ROLLBACK`), val(`SHOW foo.fresh`, ""),
			ok(`RESET foo.bar`), val(`SHOW foo.bar`, ""),
			ok(`SET foo.bar = 6`), ok(`SET foo.bar TO DEFAULT`), val(`SHOW foo.bar`, ""),
		}},
		{"set_config", []settingStep{
			val(`SELECT set_config('foo.sc', 'v', false)`, "v"), val(`SHOW foo.sc`, "v"),
			ok(`BEGIN`), val(`SELECT set_config('foo.sc', 'w', true)`, "w"), val(`SHOW foo.sc`, "w"),
			val(`SELECT current_setting('foo.sc')`, "w"), ok(`COMMIT`), val(`SHOW foo.sc`, "v"),
			ok(`BEGIN`), val(`SELECT set_config('foo.sc', 'x', false)`, "x"), ok(`ROLLBACK`), val(`SHOW foo.sc`, "v"),
			fail(`SELECT set_config(NULL, 'x', false)`, "22004", "SET requires parameter name"),
			val(`SELECT pg_catalog.set_config('search_path', '', false)`, ""),
			fail(`SELECT set_config('nosuch', 'x', false)`, "42704", `unrecognized configuration parameter "nosuch"`),
		}},
		{"bound_parameters_and_lists", []settingStep{
			{sql: `SELECT set_config('foo.p', $1, false)`, params: []string{"bound"}, value: "bound"},
			val(`SHOW foo.p`, "bound"),
			{sql: `SELECT set_config($1, $2, false)`, params: []string{"foo.q", "q"}, value: "q"},
			{sql: `SELECT current_setting($1)`, params: []string{"foo.q"}, value: "q"},
			ok(`BEGIN`),
			{sql: `SELECT set_config('foo.a', $1, true) AS a, pg_catalog.set_config('foo.b', $2, true) AS b`, params: []string{"1", "2"}},
			val(`SELECT current_setting('foo.b')`, "2"),
			ok(`COMMIT`),
			val(`SHOW foo.b`, ""),
			fail(`SELECT set_config('foo.c', upper('x'), false)`, "0A000", "set_config arguments must be literals, NULL, TRUE, FALSE or bound parameters"),
		}},
		{"discard_all_resets_placeholders", []settingStep{
			ok(`SET app.tenant = 'acme'`), ok(`DISCARD ALL`), val(`SHOW app.tenant`, ""),
		}},
		{"special_set_forms", []settingStep{
			ok(`SET SCHEMA 'public'`), val(`SHOW search_path`, "public"),
			ok(`SET XML OPTION DOCUMENT`), val(`SHOW xmloption`, "document"),
			ok(`BEGIN`), ok(`SET LOCAL TRANSACTION ISOLATION LEVEL SERIALIZABLE`),
			val(`SHOW transaction_isolation`, "serializable"), ok(`ROLLBACK`),
			fail(`SET SESSION AUTHORIZATION someone`, "0A000", "SET SESSION AUTHORIZATION is not supported"),
			fail(`SET CONSTRAINTS ALL DEFERRED`, "0A000", "SET CONSTRAINTS is not supported: constraints are not deferrable"),
		}},
		{"server_version", []settingStep{
			val(`SHOW server_version`, "16.0"), val(`SHOW server_version_num`, "160000"),
			val(`SELECT current_setting('server_version')`, "16.0"),
			val(`SELECT version()`, "PostgreSQL 16.0 (vibedb pgwire)"),
			fail(`SET server_version = '1'`, "55P02", `parameter "server_version" cannot be changed`),
		}},
		{"known_unsupported", []settingStep{
			fail(`SET shared_buffers = '1MB'`, "55P02", `parameter "shared_buffers" cannot be changed without restarting the server`),
			fail(`SET enable_seqscan = off`, "0A000", `unrecognized or unsupported run-time parameter "enable_seqscan"`),
		}},
	}

	h := newDistributedPGWireTestHarness(t)
	database, err := sqldriver.Open(filepath.Join(t.TempDir(), "embedded.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	embedded, err := pgwire.NewServer(database, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = embedded.Close() })

	for _, route := range []struct {
		name   string
		server *pgwire.Server
	}{{"embedded", embedded}, {"cluster", h.server}} {
		t.Run(route.name, func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					session := openSQLDiagnosticWireSession(t, route.server)
					for _, step := range c.steps {
						var messages map[byte][][]byte
						if step.params != nil {
							messages = session.extendedQuery(t, step.sql, step.params...)
						} else {
							messages = session.query(t, step.sql)
						}
						errs := messages['E']
						if step.code != "" {
							if len(errs) != 1 {
								t.Fatalf("%s: ErrorResponse count = %d, want %s %q", step.sql, len(errs), step.code, step.message)
							}
							fields := setTransactionFields(errs[0])
							if fields['C'] != step.code || (step.message != "<any>" && fields['M'] != step.message) {
								t.Fatalf("%s: error = %s %q, want %s %q", step.sql, fields['C'], fields['M'], step.code, step.message)
							}
							continue
						}
						if len(errs) != 0 {
							fields := setTransactionFields(errs[0])
							t.Fatalf("%s: unexpected error %s %q", step.sql, fields['C'], fields['M'])
						}
						if step.value != "" || len(messages['D']) != 0 && len(messages['D'][0]) >= 2 &&
							binary.BigEndian.Uint16(messages['D'][0][:2]) == 1 {
							if got := settingSingleValue(t, step.sql, messages); got != step.value {
								t.Fatalf("%s = %q, want %q", step.sql, got, step.value)
							}
						}
					}
				})
			}
		})
	}
}
