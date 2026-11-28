package sql

import (
	"errors"
	"slices"
	"testing"
)

func TestParseCreateRole(t *testing.T) {
	tests := []struct {
		src         string
		name        string
		ifNotExists bool
		superuser   bool
		login       bool
		createdb    bool
		inRoles     []string
	}{
		{
			src:  `CREATE ROLE reader`,
			name: "reader",
		},
		{
			src:   `CREATE USER alice`,
			name:  "alice",
			login: true,
		},
		{
			src:   `CREATE USER alice NOLOGIN`,
			name:  "alice",
			login: false,
		},
		{
			src:         `CREATE ROLE IF NOT EXISTS admin WITH SUPERUSER LOGIN CREATEDB IN ROLE r1, r2`,
			name:        "admin",
			ifNotExists: true,
			superuser:   true,
			login:       true,
			createdb:    true,
			inRoles:     []string{"r1", "r2"},
		},
		{
			src:     `CREATE ROLE bob IN ROLE reader, writer LOGIN`,
			name:    "bob",
			login:   true,
			inRoles: []string{"reader", "writer"},
		},
		{
			src:  `CREATE ROLE "MixedRole" NOSUPERUSER NOLOGIN NOCREATEDB`,
			name: "MixedRole",
		},
	}
	for _, tc := range tests {
		t.Run(tc.src, func(t *testing.T) {
			stmt, err := ParseStatement(tc.src)
			if err != nil {
				t.Fatalf("ParseStatement(%q): %v", tc.src, err)
			}
			if stmt.Kind != KindCreateRole || KindOf(tc.src) != KindCreateRole {
				t.Fatalf("kind = (%v, %v), want KindCreateRole", stmt.Kind, KindOf(tc.src))
			}
			if stmt.Params() != 0 || stmt.ReturnsRows() {
				t.Fatalf("Params/ReturnsRows = %d/%v, want 0/false", stmt.Params(), stmt.ReturnsRows())
			}
			r := stmt.CreateRole
			if r == nil {
				t.Fatal("CreateRole is nil")
			}
			if r.Name != tc.name || r.IfNotExists != tc.ifNotExists ||
				r.Superuser != tc.superuser || r.Login != tc.login ||
				r.CreateDB != tc.createdb || !slices.Equal(r.InRoles, tc.inRoles) {
				t.Fatalf("CreateRole = %+v, want name=%q ine=%v su=%v login=%v cdb=%v in=%v",
					*r, tc.name, tc.ifNotExists, tc.superuser, tc.login, tc.createdb, tc.inRoles)
			}
		})
	}

	for _, bad := range []string{
		`CREATE ROLE public`,
		`CREATE ROLE "PUBLIC"`,
		`CREATE ROLE a WITH`,
		`CREATE ROLE a SUPERUSER NOSUPERUSER`,
		`CREATE ROLE a LOGIN NOLOGIN`,
		`CREATE ROLE a CREATEDB NOCREATEDB`,
		`CREATE ROLE a IN ROLE`,
		`CREATE ROLE a IN TABLE foo`,
		`CREATE ROLE a BOGUSOPTION`,
		`CREATE ROLE`,
	} {
		if _, err := ParseStatement(bad); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}

func TestParseAlterRole(t *testing.T) {
	stmt, err := ParseStatement(`ALTER ROLE alice WITH SUPERUSER NOLOGIN CREATEDB`)
	if err != nil {
		t.Fatalf("ALTER ROLE: %v", err)
	}
	if stmt.Kind != KindAlterRole || KindOf(`ALTER ROLE alice SUPERUSER`) != KindAlterRole {
		t.Fatalf("kind = %v, want KindAlterRole", stmt.Kind)
	}
	a := stmt.AlterRole
	if a == nil || a.Name != "alice" || !a.HasSuperuser || !a.Superuser ||
		!a.HasLogin || a.Login || !a.HasCreateDB || !a.CreateDB {
		t.Fatalf("AlterRole = %+v", a)
	}

	stmt2, err := ParseStatement(`ALTER USER bob NOSUPERUSER NOCREATEDB`)
	if err != nil {
		t.Fatalf("ALTER USER: %v", err)
	}
	a2 := stmt2.AlterRole
	if a2 == nil || a2.Name != "bob" || !a2.HasSuperuser || a2.Superuser ||
		a2.HasLogin || !a2.HasCreateDB || a2.CreateDB {
		t.Fatalf("AlterUser = %+v", a2)
	}

	for _, bad := range []string{
		`ALTER ROLE public SUPERUSER`,
		`ALTER ROLE a WITH`,
		`ALTER ROLE a SUPERUSER NOSUPERUSER`,
		`ALTER ROLE a UNKNOWN`,
	} {
		if _, err := ParseStatement(bad); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}

func TestParseDropRole(t *testing.T) {
	for _, tc := range []struct {
		src      string
		name     string
		ifExists bool
	}{
		{`DROP ROLE alice`, "alice", false},
		{`DROP ROLE IF EXISTS alice`, "alice", true},
		{`DROP USER bob`, "bob", false},
		{`DROP USER IF EXISTS bob`, "bob", true},
	} {
		stmt, err := ParseStatement(tc.src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if stmt.Kind != KindDropRole || KindOf(tc.src) != KindDropRole {
			t.Fatalf("kind = %v, want KindDropRole", stmt.Kind)
		}
		if stmt.DropRole == nil || stmt.DropRole.Name != tc.name || stmt.DropRole.IfExists != tc.ifExists {
			t.Fatalf("DropRole = %+v", stmt.DropRole)
		}
	}

	for _, bad := range []string{`DROP ROLE public`, `DROP ROLE`, `DROP USER`} {
		if _, err := ParseStatement(bad); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}

func TestParseGrantRevoke(t *testing.T) {
	g1, err := ParseStatement(`GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLE docs, items TO alice, PUBLIC`)
	if err != nil {
		t.Fatalf("GRANT privs: %v", err)
	}
	if g1.Kind != KindGrant || KindOf(`GRANT SELECT ON docs TO alice`) != KindGrant {
		t.Fatalf("kind = %v, want KindGrant", g1.Kind)
	}
	if g1.Grant.IsRoleGrant || g1.Grant.Privileges != PrivAll ||
		!slices.Equal(g1.Grant.Objects, []string{"docs", "items"}) ||
		!slices.Equal(g1.Grant.Grantees, []string{"alice", PublicRole}) {
		t.Fatalf("Grant = %+v", *g1.Grant)
	}

	g2, err := ParseStatement(`GRANT ALL PRIVILEGES ON docs TO reader`)
	if err != nil {
		t.Fatalf("GRANT ALL PRIVILEGES: %v", err)
	}
	if g2.Grant.Privileges != PrivAll || !slices.Equal(g2.Grant.Objects, []string{"docs"}) {
		t.Fatalf("Grant ALL = %+v", *g2.Grant)
	}

	g3, err := ParseStatement(`GRANT reader, writer TO alice, bob`)
	if err != nil {
		t.Fatalf("GRANT roles: %v", err)
	}
	if !g3.Grant.IsRoleGrant ||
		!slices.Equal(g3.Grant.Roles, []string{"reader", "writer"}) ||
		!slices.Equal(g3.Grant.Grantees, []string{"alice", "bob"}) {
		t.Fatalf("Grant roles = %+v", *g3.Grant)
	}

	// Quoted role name matching a privilege keyword must parse as a role grant.
	g4, err := ParseStatement(`GRANT "SELECT" TO alice`)
	if err != nil {
		t.Fatalf("GRANT quoted role: %v", err)
	}
	if !g4.Grant.IsRoleGrant || !slices.Equal(g4.Grant.Roles, []string{"SELECT"}) {
		t.Fatalf("Grant quoted role = %+v", *g4.Grant)
	}

	r1, err := ParseStatement(`REVOKE SELECT, DELETE ON TABLE docs FROM alice, public`)
	if err != nil {
		t.Fatalf("REVOKE privs: %v", err)
	}
	if r1.Kind != KindRevoke || KindOf(`REVOKE SELECT ON docs FROM alice`) != KindRevoke {
		t.Fatalf("kind = %v, want KindRevoke", r1.Kind)
	}
	if r1.Revoke.IsRoleRevoke || r1.Revoke.Privileges != (PrivSelect|PrivDelete) ||
		!slices.Equal(r1.Revoke.Objects, []string{"docs"}) ||
		!slices.Equal(r1.Revoke.Grantees, []string{"alice", PublicRole}) {
		t.Fatalf("Revoke = %+v", *r1.Revoke)
	}

	r2, err := ParseStatement(`REVOKE reader FROM alice`)
	if err != nil {
		t.Fatalf("REVOKE role: %v", err)
	}
	if !r2.Revoke.IsRoleRevoke ||
		!slices.Equal(r2.Revoke.Roles, []string{"reader"}) ||
		!slices.Equal(r2.Revoke.Grantees, []string{"alice"}) {
		t.Fatalf("Revoke role = %+v", *r2.Revoke)
	}

	for _, bad := range []string{
		`GRANT reader TO PUBLIC`,
		`GRANT PUBLIC TO alice`,
		`REVOKE reader FROM PUBLIC`,
		`GRANT SELECT ON docs FROM alice`,
		`REVOKE SELECT ON docs TO alice`,
	} {
		if _, err := ParseStatement(bad); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}

func TestParseSetResetRole(t *testing.T) {
	for _, tc := range []struct {
		src  string
		role string
		none bool
	}{
		{`SET ROLE alice`, "alice", false},
		{`SET ROLE 'alice'`, "alice", false},
		{`SET ROLE "Mixed"`, "Mixed", false},
		{`SET ROLE NONE`, "", true},
		{`SET ROLE DEFAULT`, "", true},
	} {
		stmt, err := ParseStatement(tc.src)
		if err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if stmt.Kind != KindSetRole || KindOf(tc.src) != KindSetRole {
			t.Fatalf("kind = %v, want KindSetRole", stmt.Kind)
		}
		if stmt.SetRole == nil || stmt.SetRole.Role != tc.role || stmt.SetRole.None != tc.none {
			t.Fatalf("SetRole = %+v", stmt.SetRole)
		}
	}

	reset, err := ParseStatement(`RESET ROLE`)
	if err != nil {
		t.Fatalf("RESET ROLE: %v", err)
	}
	if reset.Kind != KindResetRole || KindOf(`RESET ROLE`) != KindResetRole || reset.ResetRole == nil {
		t.Fatalf("ResetRole = %+v", reset)
	}

	var unsupported *FeatureNotSupportedError
	if _, err := ParseStatement(`SET work_mem = '4MB'`); !errors.As(err, &unsupported) {
		t.Fatalf("SET work_mem err = %v, want *FeatureNotSupportedError", err)
	}
	if _, err := ParseStatement(`RESET work_mem`); !errors.As(err, &unsupported) {
		t.Fatalf("RESET work_mem err = %v, want *FeatureNotSupportedError", err)
	}
	if _, err := ParseStatement(`SET ROLE PUBLIC`); err == nil {
		t.Fatal("SET ROLE PUBLIC unexpectedly succeeded")
	}
}

func TestRBACParserReuse(t *testing.T) {
	var p Parser
	var s Statement
	stmts := []struct {
		src  string
		kind Kind
	}{
		{`CREATE ROLE r1 WITH SUPERUSER LOGIN`, KindCreateRole},
		{`ALTER ROLE r1 NOSUPERUSER`, KindAlterRole},
		{`GRANT SELECT, INSERT ON docs TO r1`, KindGrant},
		{`REVOKE INSERT ON docs FROM r1`, KindRevoke},
		{`SET ROLE r1`, KindSetRole},
		{`RESET ROLE`, KindResetRole},
		{`DROP ROLE IF EXISTS r1`, KindDropRole},
	}
	for _, tc := range stmts {
		if err := p.ParseStatement(&s, tc.src); err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if s.Kind != tc.kind {
			t.Fatalf("ParseStatement(%q).Kind = %v, want %v", tc.src, s.Kind, tc.kind)
		}
	}
}
