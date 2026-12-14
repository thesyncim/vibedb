package driver

import (
	"bytes"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// propertyGraphRefusals are the property graph statements this driver parses
// and refuses, with the reason each refusal must carry.
var propertyGraphRefusals = []struct{ sql, reason string }{
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people KEY (id), accounts KEY (id)) ` +
		`EDGE TABLES (transfers KEY (id) SOURCE KEY (from_account) REFERENCES accounts (id) ` +
		`DESTINATION KEY (to_account) REFERENCES accounts (id) LABEL transfer PROPERTIES (amount), ` +
		`links AS follows WHERE src_kind = 'person' AND dst_kind = 'person' ` +
		`SOURCE KEY (src_id) REFERENCES people (id) DESTINATION KEY (dst_id) REFERENCES people (id) ` +
		`VALID FROM since LABEL COLUMN kind) WITH (directed)`,
		"CREATE PROPERTY GRAPH is not supported"},
	{`CREATE PROPERTY GRAPH IF NOT EXISTS social VERTEX TABLES (people)`, "CREATE PROPERTY GRAPH is not supported"},
	{`DROP PROPERTY GRAPH social`, "DROP PROPERTY GRAPH is not supported"},
	{`DROP PROPERTY GRAPH IF EXISTS social CASCADE`, "DROP PROPERTY GRAPH is not supported"},
}

func requirePropertyGraphRefusal(t *testing.T, what string, err error, reason string) {
	t.Helper()
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("%s: error = %T %v, want *sql.FeatureNotSupportedError", what, err, err)
	}
	if unsupported.Msg != reason {
		t.Fatalf("%s: reason = %q, want %q", what, unsupported.Msg, reason)
	}
}

// TestPropertyGraphDDLIsRefusedAndLeavesTheCatalogUnchanged proves every
// database/sql route refuses the statements as unsupported features, never as
// a no-op, and that the durable catalog is byte-for-byte what it was.
func TestPropertyGraphDDLIsRefusedAndLeavesTheCatalogUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, statement := range []string{
		`CREATE TABLE people (id TEXT PRIMARY KEY, name TEXT)`,
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, secret TEXT)`,
		`CREATE TABLE transfers (id TEXT PRIMARY KEY, from_account TEXT, to_account TEXT, amount INTEGER)`,
		`CREATE TABLE links (id TEXT PRIMARY KEY, src_kind TEXT, src_id TEXT, dst_kind TEXT, dst_id TEXT, kind TEXT, since DATE)`,
		`INSERT INTO people (id, name) VALUES ('p1', 'Ada')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	before, err := readCatalogFileBytes(path)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range propertyGraphRefusals {
		_, err := db.Exec(tc.sql)
		requirePropertyGraphRefusal(t, "Exec "+tc.sql, err, tc.reason)
		statement, err := db.Prepare(tc.sql)
		if statement != nil {
			_ = statement.Close()
			t.Fatalf("Prepare %s returned a statement", tc.sql)
		}
		requirePropertyGraphRefusal(t, "Prepare "+tc.sql, err, tc.reason)

		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(tc.sql)
		requirePropertyGraphRefusal(t, "transaction Exec "+tc.sql, err, tc.reason)
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}

	after, err := readCatalogFileBytes(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("a refused property graph statement rewrote the catalog")
	}
	var name string
	if err := db.QueryRow(`SELECT name FROM people WHERE id = 'p1'`).Scan(&name); err != nil || name != "Ada" {
		t.Fatalf("people after refusals = %q, %v", name, err)
	}
	if _, err := db.Exec(`CREATE TABLE property (graph TEXT PRIMARY KEY, vertex TEXT, edge TEXT)`); err != nil {
		t.Fatalf("DDL after refusals: %v", err)
	}
}

// TestPropertyGraphDDLClusterAndPrivilegeClassification pins the cluster
// schema refusal on both paths and the RBAC class the statements will run
// under once they execute: schema DDL reserved, like CREATE/DROP INDEX, to a
// superuser.
func TestPropertyGraphDDLClusterAndPrivilegeClassification(t *testing.T) {
	for _, tc := range propertyGraphRefusals {
		statement, err := sqlast.ParseStatement(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []ClusterSchemaPath{ClusterSchemaOnline, ClusterSchemaProvisioning} {
			err := ValidateClusterSchemaStatement(tc.sql, statement, path)
			requirePropertyGraphRefusal(t, "cluster "+tc.sql, err, tc.reason)
		}
		plan := ExtractStatementRBAC(statement)
		index, err := sqlast.ParseStatement(`CREATE INDEX people_name ON people (name)`)
		if err != nil {
			t.Fatal(err)
		}
		if !plan.Superuser || plan.IsRBACControl || len(plan.Checks) != 0 ||
			plan.Superuser != ExtractStatementRBAC(index).Superuser {
			t.Fatalf("%s: RBAC plan = %+v, want superuser schema DDL", tc.sql, plan)
		}
	}
}
