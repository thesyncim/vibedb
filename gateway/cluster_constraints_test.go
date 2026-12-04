package gateway

import (
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestRenderReplicatedCreateTablePreservesDefaultsAndChecks(t *testing.T) {
	ddl := `CREATE TABLE accounts (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', balance INTEGER NOT NULL DEFAULT 100 CHECK (balance >= 0), CHECK (balance <= 10000))`
	stmt, err := sqlast.ParseStatement(ddl)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	rendered := renderReplicatedCreateTable(stmt.CreateTable)
	for _, want := range []string{
		"DEFAULT 'active'",
		"DEFAULT 100",
		"CHECK (balance >= 0)",
		"CHECK (balance <= 10000)",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("renderReplicatedCreateTable = %q, missing %q", rendered, want)
		}
	}
	reparsed, err := sqlast.ParseStatement(rendered)
	if err != nil {
		t.Fatalf("re-parse rendered DDL %q: %v", rendered, err)
	}
	if err := ValidateClusterDDL(rendered, reparsed); err != nil {
		t.Fatalf("ValidateClusterDDL(rendered): %v", err)
	}
}
