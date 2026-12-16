package pgwire

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// TestSQLCatalogRefusesPropertyGraphDDL proves the wire protocol reports
// property graph DDL as SQLSTATE 0A000, positioned at the graph name, over the
// simple and extended protocols and inside a transaction, and that the catalog
// file is byte-for-byte unchanged afterwards.
func TestSQLCatalogRefusesPropertyGraphDDL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	database, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("close SQL catalog: %v", err)
		}
	})
	server, err := NewServer(database, Options{Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	})
	c := dial(t, server)
	c.startup(map[string]string{"user": "tester", "database": "app"})
	for _, statement := range []string{
		`CREATE TABLE people (id TEXT PRIMARY KEY, name TEXT)`,
		`CREATE TABLE links (id TEXT PRIMARY KEY, src_id TEXT, dst_id TEXT, kind TEXT)`,
		`INSERT INTO people (id, name) VALUES ('p1', 'Ada')`,
	} {
		if msgs := c.query(statement); has(msgs, msgErrorResponse) {
			t.Fatalf("%s: %s", statement, formatError(find(t, msgs, msgErrorResponse).body))
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct{ sql, reason string }{
		{`CREATE PROPERTY GRAPH social VERTEX TABLES (people KEY (id)) EDGE TABLES (links AS knows ` +
			`SOURCE KEY (src_id) REFERENCES people (id) DESTINATION KEY (dst_id) REFERENCES people (id) LABEL COLUMN kind)`,
			"CREATE PROPERTY GRAPH is not supported"},
		{`DROP PROPERTY GRAPH IF EXISTS social`, "DROP PROPERTY GRAPH is not supported"},
	}
	for _, tc := range cases {
		check := func(route string, msgs []backendMessage) {
			t.Helper()
			fields := expectError(t, msgs, sqlstateFeatureNotSupported)
			if fields['M'] != tc.reason {
				t.Fatalf("%s %q reason = %q, want %q", route, tc.sql, fields['M'], tc.reason)
			}
			position, err := strconv.Atoi(fields['P'])
			if err != nil || !strings.HasPrefix(tc.sql[position-1:], "social") {
				t.Fatalf("%s %q position = %q, want the graph name", route, tc.sql, fields['P'])
			}
			if has(msgs, msgCommandComplete) {
				t.Fatalf("%s %q completed as a command", route, tc.sql)
			}
		}
		simple := c.query(tc.sql)
		check("simple", simple)
		assertReadyStatus(t, simple, statusIdle)
		extended := extendedSQL(c, tc.sql, nil)
		check("extended", extended)
		assertReadyStatus(t, extended, statusIdle)

		assertReadyStatus(t, c.query("BEGIN"), statusInTx)
		inTx := c.query(tc.sql)
		check("transaction", inTx)
		assertReadyStatus(t, inTx, statusFailedT)
		assertReadyStatus(t, c.query("ROLLBACK"), statusIdle)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("refused property graph DDL rewrote the catalog")
	}
	rows := rowsOf(t, c.query(`SELECT name FROM people WHERE id = 'p1'`))
	if len(rows) != 1 || string(rows[0][0]) != `"Ada"` {
		t.Fatalf("rows after refusals = %q", rows)
	}
}
