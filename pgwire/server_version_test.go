package pgwire

import (
	"testing"
)

func TestServerVersionOption(t *testing.T) {
	t.Run("default stays 16.0 for psql catalog shim compatibility", func(t *testing.T) {
		c := dial(t, newTestServer(t, Options{}))
		c.startup(map[string]string{"user": "tester"})
		if got := c.params["server_version"]; got != "16.0" {
			t.Fatalf("ParameterStatus server_version = %q, want 16.0", got)
		}
		if got := c.params["server_version_num"]; got != "160000" {
			t.Fatalf("ParameterStatus server_version_num = %q, want 160000", got)
		}
	})

	t.Run("custom ServerVersion propagates everywhere", func(t *testing.T) {
		c := dial(t, newTestServer(t, Options{ServerVersion: "18.6"}))
		c.startup(map[string]string{"user": "tester"})
		if got := c.params["server_version"]; got != "18.6" {
			t.Fatalf("ParameterStatus server_version = %q, want 18.6", got)
		}
		if got := c.params["server_version_num"]; got != "180006" {
			t.Fatalf("ParameterStatus server_version_num = %q, want 180006", got)
		}
		for _, tc := range []struct {
			sql  string
			want string
		}{
			{`SHOW server_version`, "18.6"},
			{`SHOW server_version_num`, "180006"},
			{`SELECT current_setting('server_version')`, "18.6"},
			{`SELECT current_setting('server_version_num')`, "180006"},
			{`SELECT version()`, "PostgreSQL 18.6 (vibedb pgwire)"},
		} {
			rows := queryTextRows(t, c, tc.sql)
			if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != tc.want {
				t.Fatalf("%s = %v, want [[%q]]", tc.sql, rows, tc.want)
			}
		}
		var errBody []byte
		for _, m := range c.query(`SET server_version = '17.0'`) {
			if m.tag == msgErrorResponse {
				errBody = m.body
				break
			}
		}
		if fs := errorFields(errBody); fs['C'] != sqlstateCantChangeRuntimeParam {
			t.Fatalf("SET server_version SQLSTATE = %q, want %s", fs['C'], sqlstateCantChangeRuntimeParam)
		}
	})

	t.Run("invalid ServerVersion rejected", func(t *testing.T) {
		database := testDatabase(t, "users", corpus)
		for _, bad := range []string{"18", "18.6.1", "abc.0", "9.6", "0.0", "18.10000", "18.06", " 18.6"} {
			if _, err := NewServer(database, Options{Auth: Trust(), ServerVersion: bad}); err == nil {
				t.Errorf("NewServer accepted invalid ServerVersion %q", bad)
			}
		}
	})
}
