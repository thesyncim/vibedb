package sql

import (
	"errors"
	"testing"
)

func TestCreateExtensionDDL(t *testing.T) {
	tests := []struct {
		sql         string
		wantName    string
		ifNotExists bool
		schema      string
		version     string
		cascade     bool
	}{
		{
			sql:      `CREATE EXTENSION pgcrypto`,
			wantName: "pgcrypto",
		},
		{
			sql:         `CREATE EXTENSION IF NOT EXISTS "uuid-ossp"`,
			wantName:    "uuid-ossp",
			ifNotExists: true,
		},
		{
			sql:      `CREATE EXTENSION vector WITH SCHEMA public VERSION '0.8.0' CASCADE`,
			wantName: "vector",
			schema:   "public",
			version:  "0.8.0",
			cascade:  true,
		},
		{
			sql:         `CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA analytics VERSION "1.6"`,
			wantName:    "pg_trgm",
			ifNotExists: true,
			schema:      "analytics",
			version:     "1.6",
		},
		{
			sql:      `CREATE EXTENSION citext CASCADE VERSION v1 SCHEMA ext_ns;`,
			wantName: "citext",
			schema:   "ext_ns",
			version:  "v1",
			cascade:  true,
		},
		{
			sql:      `CREATE EXTENSION pg_stat_statements WITH CASCADE`,
			wantName: "pg_stat_statements",
			cascade:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.sql, func(t *testing.T) {
			if got := KindOf(tc.sql); got != KindCreateExtension {
				t.Fatalf("KindOf(%q) = %v, want KindCreateExtension", tc.sql, got)
			}
			stmt, err := ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("ParseStatement(%q): %v", tc.sql, err)
			}
			if stmt.Kind != KindCreateExtension || stmt.CreateExtension == nil {
				t.Fatalf("stmt = %#v, want KindCreateExtension", stmt)
			}
			if stmt.Kind.String() != "CREATE EXTENSION" {
				t.Fatalf("Kind.String() = %q", stmt.Kind.String())
			}
			if stmt.Params() != 0 || stmt.ReturnsRows() {
				t.Fatalf("Params=%d ReturnsRows=%v", stmt.Params(), stmt.ReturnsRows())
			}
			got := stmt.CreateExtension
			if got.Name != tc.wantName ||
				got.IfNotExists != tc.ifNotExists ||
				got.Schema != tc.schema ||
				got.Version != tc.version ||
				got.Cascade != tc.cascade {
				t.Fatalf("got %+v, want name=%q ifNotExists=%v schema=%q version=%q cascade=%v",
					*got, tc.wantName, tc.ifNotExists, tc.schema, tc.version, tc.cascade)
			}
		})
	}
}

func TestDropExtensionDDL(t *testing.T) {
	tests := []struct {
		sql      string
		wantName string
		ifExists bool
		cascade  bool
		restrict bool
	}{
		{
			sql:      `DROP EXTENSION pgcrypto`,
			wantName: "pgcrypto",
		},
		{
			sql:      `DROP EXTENSION IF EXISTS "uuid-ossp"`,
			wantName: "uuid-ossp",
			ifExists: true,
		},
		{
			sql:      `DROP EXTENSION vector CASCADE`,
			wantName: "vector",
			cascade:  true,
		},
		{
			sql:      `DROP EXTENSION IF EXISTS pg_trgm RESTRICT;`,
			wantName: "pg_trgm",
			ifExists: true,
			restrict: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.sql, func(t *testing.T) {
			if got := KindOf(tc.sql); got != KindDropExtension {
				t.Fatalf("KindOf(%q) = %v, want KindDropExtension", tc.sql, got)
			}
			stmt, err := ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("ParseStatement(%q): %v", tc.sql, err)
			}
			if stmt.Kind != KindDropExtension || stmt.DropExtension == nil {
				t.Fatalf("stmt = %#v, want KindDropExtension", stmt)
			}
			if stmt.Kind.String() != "DROP EXTENSION" {
				t.Fatalf("Kind.String() = %q", stmt.Kind.String())
			}
			got := stmt.DropExtension
			if got.Name != tc.wantName ||
				got.IfExists != tc.ifExists ||
				got.Cascade != tc.cascade ||
				got.Restrict != tc.restrict {
				t.Fatalf("got %+v, want name=%q ifExists=%v cascade=%v restrict=%v",
					*got, tc.wantName, tc.ifExists, tc.cascade, tc.restrict)
			}
		})
	}
}

func TestExtensionDDLSyntaxErrorsAndReuse(t *testing.T) {
	invalid := []string{
		`CREATE EXTENSION`,
		`CREATE EXTENSION IF EXISTS foo`,
		`CREATE EXTENSION foo WITH`,
		`CREATE EXTENSION foo SCHEMA`,
		`CREATE EXTENSION foo SCHEMA a SCHEMA b`,
		`CREATE EXTENSION foo VERSION`,
		`CREATE EXTENSION foo VERSION '1.0' VERSION '2.0'`,
		`CREATE EXTENSION foo CASCADE CASCADE`,
		`CREATE EXTENSION foo UNKNOWN_OPT`,
		`DROP EXTENSION`,
		`DROP EXTENSION IF NOT EXISTS foo`,
		`DROP EXTENSION foo EXTRA`,
	}
	for _, src := range invalid {
		if _, err := ParseStatement(src); err == nil {
			t.Errorf("expected error for %q, got nil", src)
		}
	}

	// Multiple DROP EXTENSION returns FeatureNotSupportedError (0A000).
	_, err := ParseStatement(`DROP EXTENSION a, b`)
	var unsupported *FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("DROP EXTENSION a, b err = %T %v, want *FeatureNotSupportedError", err, err)
	}

	// Parser reuse resets fields cleanly across calls.
	var p Parser
	var stmt Statement
	if err := p.ParseStatement(&stmt, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA s1 VERSION '1.1' CASCADE`); err != nil {
		t.Fatal(err)
	}
	if err := p.ParseStatement(&stmt, `CREATE EXTENSION vector`); err != nil {
		t.Fatal(err)
	}
	if stmt.CreateExtension.IfNotExists || stmt.CreateExtension.Schema != "" || stmt.CreateExtension.Version != "" || stmt.CreateExtension.Cascade {
		t.Fatalf("reused CreateExtension retained stale options: %+v", *stmt.CreateExtension)
	}
	if err := p.ParseStatement(&stmt, `DROP EXTENSION IF EXISTS vector CASCADE`); err != nil {
		t.Fatal(err)
	}
	if err := p.ParseStatement(&stmt, `DROP EXTENSION pgcrypto`); err != nil {
		t.Fatal(err)
	}
	if stmt.DropExtension.IfExists || stmt.DropExtension.Cascade || stmt.DropExtension.Restrict {
		t.Fatalf("reused DropExtension retained stale options: %+v", *stmt.DropExtension)
	}
}
