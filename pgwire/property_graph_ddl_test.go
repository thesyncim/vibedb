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

// TestSQLCatalogRefusesPropertyGraphDDL proves unsupported SQL/PGQ property
// graph clauses return SQLSTATE 0A000, positioned in src, without rewriting
// the catalog file, and that persistent CREATE/DROP PROPERTY GRAPH work across
// connections and restart with exact PostgreSQL command tags and pg_class.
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
		`CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE links (id INTEGER PRIMARY KEY, src_id INTEGER NOT NULL REFERENCES people(id), dst_id INTEGER NOT NULL REFERENCES people(id), kind TEXT)`,
		`CREATE INDEX links_src ON links(src_id)`,
		`INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Grace')`,
		`INSERT INTO links (id, src_id, dst_id, kind) VALUES (10, 1, 2, 'knows')`,
	} {
		if msgs := c.query(statement); has(msgs, msgErrorResponse) {
			t.Fatalf("%s: %s", statement, formatError(find(t, msgs, msgErrorResponse).body))
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	unsupportedSQL := `CREATE PROPERTY GRAPH social VERTEX TABLES (people KEY (id)) EDGE TABLES (links AS knows ` +
		`SOURCE KEY (src_id) REFERENCES people (id) DESTINATION KEY (dst_id) REFERENCES people (id) LABEL COLUMN kind)`
	const reason = "CREATE PROPERTY GRAPH LABEL and PROPERTIES clauses are not supported"
	check := func(route string, msgs []backendMessage) {
		t.Helper()
		fields := expectError(t, msgs, sqlstateFeatureNotSupported)
		if fields['M'] != reason {
			t.Fatalf("%s reason = %q, want %q", route, fields['M'], reason)
		}
		position, err := strconv.Atoi(fields['P'])
		if err != nil || !strings.HasPrefix(unsupportedSQL[position-1:], "LABEL COLUMN") {
			t.Fatalf("%s position = %q, want LABEL COLUMN", route, fields['P'])
		}
		if has(msgs, msgCommandComplete) {
			t.Fatalf("%s completed as a command", route)
		}
	}
	simple := c.query(unsupportedSQL)
	check("simple", simple)
	assertReadyStatus(t, simple, statusIdle)
	extended := extendedSQL(c, unsupportedSQL, nil)
	check("extended", extended)
	assertReadyStatus(t, extended, statusIdle)

	assertReadyStatus(t, c.query("BEGIN"), statusInTx)
	inTx := c.query(unsupportedSQL)
	check("transaction", inTx)
	assertReadyStatus(t, inTx, statusFailedT)
	assertReadyStatus(t, c.query("ROLLBACK"), statusIdle)

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("refused property graph DDL rewrote the catalog")
	}

	// Persistent CREATE PROPERTY GRAPH succeeds with command tag.
	createMsgs := c.query(`CREATE PROPERTY GRAPH social VERTEX TABLES (people) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people)`)
	if has(createMsgs, msgErrorResponse) {
		t.Fatalf("CREATE PROPERTY GRAPH failed: %s", formatError(find(t, createMsgs, msgErrorResponse).body))
	}
	if tag := string(bytes.TrimSuffix(find(t, createMsgs, msgCommandComplete).body, []byte{0})); tag != "CREATE PROPERTY GRAPH" {
		t.Fatalf("command tag = %q, want CREATE PROPERTY GRAPH", tag)
	}

	// Fresh connection sees persistent graph without CREATE TEMP.
	c2 := dial(t, server)
	c2.startup(map[string]string{"user": "tester", "database": "app"})
	rows := rowsOf(t, c2.query(`SELECT graph_distance('social', 1, 2)`))
	if len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("fresh conn graph_distance = %q, want 1", rows)
	}
	pgRows := rowsOf(t, c2.query(`SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'social'`))
	if len(pgRows) != 1 || string(pgRows[0][0]) != "g" {
		t.Fatalf("pg_class relkind = %q, want g", pgRows)
	}
	dropMsgs := c2.query(`DROP PROPERTY GRAPH social`)
	if has(dropMsgs, msgErrorResponse) {
		t.Fatalf("DROP PROPERTY GRAPH failed: %s", formatError(find(t, dropMsgs, msgErrorResponse).body))
	}
	if tag := string(bytes.TrimSuffix(find(t, dropMsgs, msgCommandComplete).body, []byte{0})); tag != "DROP PROPERTY GRAPH" {
		t.Fatalf("drop command tag = %q, want DROP PROPERTY GRAPH", tag)
	}
}
