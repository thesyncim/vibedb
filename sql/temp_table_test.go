package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestCreateTempTableParsing(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		wantTable  string
		wantTemp   bool
		wantCommit TempTableOnCommit
		wantIfNE   bool
		wantAsQ    bool
	}{
		{
			name:       "CREATE TEMP TABLE default ON COMMIT",
			sql:        `CREATE TEMP TABLE scratch (id INT PRIMARY KEY, name TEXT)`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitPreserveRows,
		},
		{
			name:       "CREATE TEMPORARY TABLE IF NOT EXISTS",
			sql:        `CREATE TEMPORARY TABLE IF NOT EXISTS scratch (id INT PRIMARY KEY, v DOUBLE PRECISION)`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitPreserveRows,
			wantIfNE:   true,
		},
		{
			name:       "CREATE LOCAL TEMP TABLE ON COMMIT PRESERVE ROWS",
			sql:        `CREATE LOCAL TEMP TABLE scratch (a INT, b TEXT) ON COMMIT PRESERVE ROWS`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitPreserveRows,
		},
		{
			name:       "CREATE LOCAL TEMPORARY TABLE ON COMMIT DELETE ROWS",
			sql:        `CREATE LOCAL TEMPORARY TABLE scratch (id INT PRIMARY KEY) ON COMMIT DELETE ROWS`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitDeleteRows,
		},
		{
			name:       "CREATE GLOBAL TEMP TABLE ON COMMIT DROP",
			sql:        `CREATE GLOBAL TEMP TABLE scratch (id INT PRIMARY KEY) ON COMMIT DROP`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitDrop,
		},
		{
			name:       "CREATE GLOBAL TEMPORARY TABLE schemaless ON COMMIT DROP",
			sql:        `CREATE GLOBAL TEMPORARY TABLE scratch ON COMMIT DROP`,
			wantTable:  "scratch",
			wantTemp:   true,
			wantCommit: OnCommitDrop,
		},
		{
			name:       "CREATE TABLE pg_temp.name implicitly temporary",
			sql:        `CREATE TABLE pg_temp.stage (id INT PRIMARY KEY, payload TEXT) ON COMMIT DELETE ROWS`,
			wantTable:  "stage",
			wantTemp:   true,
			wantCommit: OnCommitDeleteRows,
		},
		{
			name:       "CREATE TEMP TABLE pg_temp.name",
			sql:        `CREATE TEMP TABLE pg_temp.stage (id INT) ON COMMIT DROP`,
			wantTable:  "stage",
			wantTemp:   true,
			wantCommit: OnCommitDrop,
		},
		{
			name:       "CREATE TEMP TABLE AS SELECT",
			sql:        `CREATE TEMP TABLE stage AS SELECT id, name FROM users WHERE active = true`,
			wantTable:  "stage",
			wantTemp:   true,
			wantCommit: OnCommitPreserveRows,
			wantAsQ:    true,
		},
		{
			name:       "CREATE TEMPORARY TABLE ON COMMIT DROP AS SELECT",
			sql:        `CREATE TEMPORARY TABLE IF NOT EXISTS stage ON COMMIT DROP AS SELECT id FROM users`,
			wantTable:  "stage",
			wantTemp:   true,
			wantCommit: OnCommitDrop,
			wantIfNE:   true,
			wantAsQ:    true,
		},
		{
			name:       "permanent table stays non-temporary",
			sql:        `CREATE TABLE permanent_tbl (id INT PRIMARY KEY)`,
			wantTable:  "permanent_tbl",
			wantTemp:   false,
			wantCommit: OnCommitPreserveRows,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("ParseStatement(%q) failed: %v", tc.sql, err)
			}
			if st.Kind != KindCreateTable || st.CreateTable == nil {
				t.Fatalf("Kind = %v, want KindCreateTable", st.Kind)
			}
			ct := st.CreateTable
			if ct.Table != tc.wantTable {
				t.Fatalf("Table = %q, want %q", ct.Table, tc.wantTable)
			}
			if ct.Temporary != tc.wantTemp {
				t.Fatalf("Temporary = %v, want %v", ct.Temporary, tc.wantTemp)
			}
			if ct.OnCommit != tc.wantCommit {
				t.Fatalf("OnCommit = %v, want %v", ct.OnCommit, tc.wantCommit)
			}
			if ct.IfNotExists != tc.wantIfNE {
				t.Fatalf("IfNotExists = %v, want %v", ct.IfNotExists, tc.wantIfNE)
			}
			if (ct.AsQuery != nil) != tc.wantAsQ {
				t.Fatalf("AsQuery present = %v, want %v", ct.AsQuery != nil, tc.wantAsQ)
			}
		})
	}
}

func TestCreateTempTableErrors(t *testing.T) {
	syntaxErrors := []struct {
		name    string
		sql     string
		wantSub string
	}{
		{
			name:    "ON COMMIT on permanent table rejected",
			sql:     `CREATE TABLE perm (id INT PRIMARY KEY) ON COMMIT DELETE ROWS`,
			wantSub: "ON COMMIT can only be used on temporary tables",
		},
		{
			name:    "ON COMMIT DROP on permanent table rejected",
			sql:     `CREATE TABLE perm (id INT PRIMARY KEY) ON COMMIT DROP`,
			wantSub: "ON COMMIT can only be used on temporary tables",
		},
		{
			name:    "ON COMMIT PRESERVE ROWS on permanent table rejected",
			sql:     `CREATE TABLE perm (id INT PRIMARY KEY) ON COMMIT PRESERVE ROWS`,
			wantSub: "ON COMMIT can only be used on temporary tables",
		},
		{
			name:    "ON COMMIT on permanent CTAS rejected",
			sql:     `CREATE TABLE perm ON COMMIT DROP AS SELECT 1 AS id`,
			wantSub: "ON COMMIT can only be used on temporary tables",
		},
		{
			name:    "bad ON COMMIT action",
			sql:     `CREATE TEMP TABLE t (id INT) ON COMMIT TRUNCATE`,
			wantSub: "expected PRESERVE ROWS, DELETE ROWS, or DROP",
		},
		{
			name:    "ON COMMIT PRESERVE missing ROWS",
			sql:     `CREATE TEMP TABLE t (id INT) ON COMMIT PRESERVE`,
			wantSub: "ROWS",
		},
		{
			name:    "ON COMMIT DELETE missing ROWS",
			sql:     `CREATE TEMP TABLE t (id INT) ON COMMIT DELETE`,
			wantSub: "ROWS",
		},
		{
			name:    "duplicate ON COMMIT",
			sql:     `CREATE TEMP TABLE t (id INT) ON COMMIT DROP ON COMMIT DELETE ROWS`,
			wantSub: "more than once",
		},
		{
			name:    "LOCAL without TEMP",
			sql:     `CREATE LOCAL TABLE t (id INT)`,
			wantSub: "expected TEMP or TEMPORARY",
		},
		{
			name:    "GLOBAL without TEMP",
			sql:     `CREATE GLOBAL TABLE t (id INT)`,
			wantSub: "expected TEMP or TEMPORARY",
		},
	}

	for _, tc := range syntaxErrors {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseStatement(tc.sql)
			if err == nil {
				t.Fatalf("ParseStatement(%q) unexpectedly succeeded", tc.sql)
			}
			var fns *FeatureNotSupportedError
			if errors.As(err, &fns) {
				t.Fatalf("ParseStatement(%q) returned FeatureNotSupportedError (0A000), want ParseError (42601): %v", tc.sql, err)
			}
			var parseErr *ParseError
			if !errors.As(err, &parseErr) {
				t.Fatalf("ParseStatement(%q) error type = %T (%v), want *ParseError", tc.sql, err, err)
			}
			if !strings.Contains(parseErr.Msg, tc.wantSub) {
				t.Fatalf("ParseError.Msg = %q, want substring %q", parseErr.Msg, tc.wantSub)
			}
		})
	}

	// Unsupported CREATE TEMP VIEW / SEQUENCE return FeatureNotSupportedError (0A000).
	for _, sqlText := range []string{
		`CREATE TEMP VIEW v AS SELECT 1`,
		`CREATE TEMPORARY SEQUENCE s`,
	} {
		_, err := ParseStatement(sqlText)
		var fns *FeatureNotSupportedError
		if !errors.As(err, &fns) {
			t.Fatalf("ParseStatement(%q) = %T (%v), want *FeatureNotSupportedError", sqlText, err, err)
		}
	}
}

func TestTempTablePGTempQualification(t *testing.T) {
	stmts := []struct {
		sql       string
		wantKind  Kind
		wantTable string
	}{
		{`SELECT id FROM pg_temp.scratch WHERE scratch.id = 1`, KindSelect, "pg_temp.scratch"},
		{`INSERT INTO pg_temp.scratch (id) VALUES (1)`, KindInsert, "pg_temp.scratch"},
		{`UPDATE pg_temp.scratch SET name = 'a' WHERE id = 1`, KindUpdate, "pg_temp.scratch"},
		{`DELETE FROM pg_temp.scratch WHERE id = 1`, KindDelete, "pg_temp.scratch"},
		{`DROP TABLE pg_temp.scratch`, KindDropTable, "pg_temp.scratch"},
		{`TRUNCATE TABLE pg_temp.scratch`, KindTruncate, "pg_temp.scratch"},
		{`ALTER TABLE pg_temp.scratch ADD COLUMN extra TEXT`, KindAlterTable, "pg_temp.scratch"},
		{`CREATE INDEX idx_s ON pg_temp.scratch (id)`, KindCreateIndex, "pg_temp.scratch"},
	}
	for _, tc := range stmts {
		st, err := ParseStatement(tc.sql)
		if err != nil {
			t.Fatalf("ParseStatement(%q) failed: %v", tc.sql, err)
		}
		if st.Kind != tc.wantKind {
			t.Fatalf("ParseStatement(%q).Kind = %v, want %v", tc.sql, st.Kind, tc.wantKind)
		}
		got := st.Table()
		if tc.wantKind == KindSelect {
			got = st.Select.From[0].Name
		}
		if got != tc.wantTable {
			t.Fatalf("ParseStatement(%q) table = %q, want %q", tc.sql, got, tc.wantTable)
		}
	}
}
