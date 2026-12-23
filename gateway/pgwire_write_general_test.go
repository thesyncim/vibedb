package gateway

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestGeneralWriteRewriteHelpers(t *testing.T) {
	// INSERT ... SELECT extraction
	var parser sqlast.Parser
	var stmt sqlast.Statement
	src := `INSERT INTO archive SELECT "$doc" FROM messages WHERE n > 10 ON CONFLICT DO NOTHING RETURNING id`
	if err := parser.ParseStatement(&stmt, src); err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	gotSrc, err := extractInsertSelectSource(src, stmt.Insert)
	if err != nil {
		t.Fatalf("extractInsertSelectSource: %v", err)
	}
	if want := `SELECT "$doc" FROM messages WHERE n > 10`; gotSrc != want {
		t.Fatalf("extractInsertSelectSource = %q, want %q", gotSrc, want)
	}

	// Pointer to SQL path
	pkPath, err := pointerToSQLPath("/profile/user_id")
	if err != nil || pkPath != `"profile"."user_id"` {
		t.Fatalf("pointerToSQLPath = %q, %v", pkPath, err)
	}
}
