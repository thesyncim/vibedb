package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestPGRolesAndAuthMembersEmbedded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pg_roles.db")
	ctx := context.Background()

	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	db.SetMaxOpenConns(1)

	for _, ddl := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)`,
		`INSERT INTO docs (id, body) VALUES (1, 'secret')`,
		`CREATE ROLE team_read`,
		`GRANT SELECT ON docs TO team_read`,
		`CREATE ROLE alice WITH LOGIN CREATEROLE CREATEDB BYPASSRLS REPLICATION CONNECTION LIMIT 12 PASSWORD 'alice-pass' VALID UNTIL '2035-06-15T12:00:00Z' IN ROLE team_read`,
		`CREATE ROLE bob WITH LOGIN NOINHERIT PASSWORD 'bob-pass' IN ROLE team_read`,
		`CREATE ROLE admin_role WITH SUPERUSER LOGIN`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	// Verify NOINHERIT prevents automatic privilege inheritance, while SET ROLE to
	// parent role succeeds and grants access.
	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := cn.ExecContext(ctx, `SET ROLE bob`); err != nil {
		_ = cn.Close()
		t.Fatalf("SET ROLE bob: %v", err)
	}
	var body string
	assertPermissionDenied(t, "NOINHERIT bob direct SELECT", cn.QueryRowContext(ctx, `SELECT body FROM docs WHERE id = 1`).Scan(&body))
	if _, err := cn.ExecContext(ctx, `SET ROLE team_read`); err != nil {
		_ = cn.Close()
		t.Fatalf("bob SET ROLE team_read: %v", err)
	}
	if err := cn.QueryRowContext(ctx, `SELECT body FROM docs WHERE id = 1`).Scan(&body); err != nil || body != "secret" {
		_ = cn.Close()
		t.Fatalf("SELECT as team_read = (%q, %v), want (secret, nil)", body, err)
	}
	if _, err := cn.ExecContext(ctx, `RESET ROLE`); err != nil {
		_ = cn.Close()
		t.Fatalf("RESET ROLE: %v", err)
	}
	_ = cn.Close()

	// Query SELECT * FROM pg_catalog.pg_roles and verify all 12 PostgreSQL columns + masked password.
	rows, err := db.QueryContext(ctx, `SELECT * FROM pg_catalog.pg_roles ORDER BY rolname`)
	if err != nil {
		t.Fatalf("SELECT * FROM pg_catalog.pg_roles: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	wantCols := []string{
		"oid", "rolname", "rolsuper", "rolinherit", "rolcreaterole", "rolcreatedb",
		"rolcanlogin", "rolreplication", "rolbypassrls", "rolconnlimit", "rolpassword", "rolvaliduntil",
	}
	if len(cols) != len(wantCols) {
		t.Fatalf("pg_roles columns = %v, want %v", cols, wantCols)
	}
	for i := range wantCols {
		if cols[i] != wantCols[i] {
			t.Fatalf("col[%d] = %q, want %q", i, cols[i], wantCols[i])
		}
	}

	type pgRoleRow struct {
		oid         int64
		name        string
		super       bool
		inherit     bool
		createRole  bool
		createDB    bool
		canLogin    bool
		replication bool
		bypassRLS   bool
		connLimit   int64
		password    string
		validUntil  stdsql.NullString
	}
	gotByName := make(map[string]pgRoleRow)
	for rows.Next() {
		var r pgRoleRow
		if err := rows.Scan(
			&r.oid, &r.name, &r.super, &r.inherit, &r.createRole, &r.createDB,
			&r.canLogin, &r.replication, &r.bypassRLS, &r.connLimit, &r.password, &r.validUntil,
		); err != nil {
			t.Fatalf("scan pg_roles: %v", err)
		}
		if r.password != "********" {
			t.Fatalf("role %q rolpassword = %q, want masked ********", r.name, r.password)
		}
		if r.oid < 16384 {
			t.Fatalf("role %q oid = %d, want >= 16384", r.name, r.oid)
		}
		gotByName[r.name] = r
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close: %v", err)
	}
	if len(gotByName) != 4 {
		t.Fatalf("pg_roles count = %d, want 4", len(gotByName))
	}

	alice := gotByName["alice"]
	if alice.super || !alice.inherit || !alice.createRole || !alice.createDB ||
		!alice.canLogin || !alice.replication || !alice.bypassRLS || alice.connLimit != 12 ||
		!alice.validUntil.Valid || alice.validUntil.String != "2035-06-15T12:00:00Z" {
		t.Fatalf("alice pg_roles = %+v", alice)
	}
	bob := gotByName["bob"]
	if bob.inherit || !bob.canLogin || bob.connLimit != -1 || bob.validUntil.Valid {
		t.Fatalf("bob pg_roles = %+v", bob)
	}
	admin := gotByName["admin_role"]
	if !admin.super || !admin.canLogin || !admin.inherit {
		t.Fatalf("admin_role pg_roles = %+v", admin)
	}

	// Verify pg_catalog.pg_auth_members joins cleanly with pg_catalog.pg_roles.
	mRows, err := db.QueryContext(ctx, `
		SELECT p.rolname AS parent, m.rolname AS member, am.inherit_option
		FROM pg_catalog.pg_auth_members am
		JOIN pg_catalog.pg_roles p ON p.oid = am.roleid
		JOIN pg_catalog.pg_roles m ON m.oid = am.member
		ORDER BY m.rolname
	`)
	if err != nil {
		t.Fatalf("pg_auth_members join: %v", err)
	}
	type memberPair struct {
		parent  string
		member  string
		inherit bool
	}
	var pairs []memberPair
	for mRows.Next() {
		var p memberPair
		if err := mRows.Scan(&p.parent, &p.member, &p.inherit); err != nil {
			t.Fatalf("scan pg_auth_members: %v", err)
		}
		pairs = append(pairs, p)
	}
	_ = mRows.Close()
	wantPairs := []memberPair{
		{parent: "team_read", member: "alice", inherit: true},
		{parent: "team_read", member: "bob", inherit: false},
	}
	if len(pairs) != len(wantPairs) {
		t.Fatalf("pg_auth_members pairs = %+v, want %+v", pairs, wantPairs)
	}
	for i := range wantPairs {
		if pairs[i] != wantPairs[i] {
			t.Fatalf("pair[%d] = %+v, want %+v", i, pairs[i], wantPairs[i])
		}
	}

	// Reopen database and verify extended role attributes survive durably.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	db2.SetMaxOpenConns(1)

	var connLim int64
	var validStr string
	var createrole, bypassrls bool
	if err := db2.QueryRowContext(ctx,
		`SELECT rolcreaterole, rolbypassrls, rolconnlimit, rolvaliduntil FROM pg_catalog.pg_roles WHERE rolname = 'alice'`,
	).Scan(&createrole, &bypassrls, &connLim, &validStr); err != nil {
		t.Fatalf("query alice after reopen: %v", err)
	}
	if !createrole || !bypassrls || connLim != 12 || validStr != "2035-06-15T12:00:00Z" {
		t.Fatalf("after reopen alice = (%v, %v, %d, %q)", createrole, bypassrls, connLim, validStr)
	}
}

func TestRBACStoreMemoryAndFileDurabilityAndCAS(t *testing.T) {
	ctx := context.Background()
	hash, err := HashSCRAMSHA256("super-secret-password")
	if err != nil {
		t.Fatalf("HashSCRAMSHA256: %v", err)
	}
	expiry := time.Date(2035, 1, 2, 3, 4, 5, 0, time.UTC)

	snap1 := RBACCatalogSnapshot{
		Generation: 1,
		Roles: []RBACRole{
			{
				Name:         "alice",
				CanLogin:     true,
				Inherit:      true,
				CreateRole:   true,
				ConnLimit:    5,
				PasswordHash: hash,
				ValidUntil:   &expiry,
			},
		},
		Grants: []RBACGrant{
			{Grantee: "alice", ObjectKind: RBACObjectTable, ObjectName: "docs", Privileges: uint8(sqlast.PrivSelect | sqlast.PrivInsert)},
			{Grantee: "alice", ObjectKind: RBACObjectSchema, ObjectName: "public", Privileges: uint8(sqlast.PrivUsage | sqlast.PrivCreate)},
			{Grantee: "alice", ObjectKind: RBACObjectSequence, ObjectName: "seq1", Privileges: uint8(sqlast.PrivUsage)},
			{Grantee: "alice", ObjectKind: RBACObjectDatabase, ObjectName: "vibedb", Privileges: uint8(sqlast.PrivUsage)},
		},
		DefaultPrivileges: []RBACDefaultPrivilege{
			{OwnerRole: "alice", Schema: "public", ObjectKind: RBACObjectTable, Grantee: sqlast.PublicRole, Privileges: uint8(sqlast.PrivSelect)},
		},
	}

	runContract := func(t *testing.T, store RBACStore) {
		t.Helper()
		empty, err := store.Load(ctx)
		if err != nil || empty.Generation != 0 || len(empty.Roles) != 0 {
			t.Fatalf("initial Load = (%+v, %v), want gen=0", empty, err)
		}
		if gen, err := store.Generation(ctx); err != nil || gen != 0 {
			t.Fatalf("initial Generation = (%d, %v), want (0, nil)", gen, err)
		}
		saved1, err := store.SaveCAS(ctx, 0, snap1)
		if err != nil || saved1.Generation != 1 {
			t.Fatalf("SaveCAS 0->1 = (%+v, %v)", saved1, err)
		}
		// Stale CAS expectedGen=0 must fail with ErrRBACCASConflict and return observed gen=1.
		obs, err := store.SaveCAS(ctx, 0, snap1)
		if !errors.Is(err, ErrRBACCASConflict) || obs.Generation != 1 {
			t.Fatalf("stale SaveCAS(0) = (%+v, %v), want ErrRBACCASConflict with gen=1", obs, err)
		}
		// Valid gen 1->2 update.
		snap2 := saved1.Clone()
		snap2.Generation = 2
		snap2.Roles = append(snap2.Roles, RBACRole{
			Name:      "bob",
			CanLogin:  true,
			Inherit:   true,
			ConnLimit: -1,
			MemberOf:  []string{"alice"},
		})
		saved2, err := store.SaveCAS(ctx, 1, snap2)
		if err != nil || saved2.Generation != 2 || len(saved2.Roles) != 2 {
			t.Fatalf("SaveCAS 1->2 = (%+v, %v)", saved2, err)
		}
		if gen, err := store.Generation(ctx); err != nil || gen != 2 {
			t.Fatalf("Generation after 1->2 = (%d, %v), want 2", gen, err)
		}
	}

	t.Run("MemoryRBACStore", func(t *testing.T) {
		runContract(t, NewMemoryRBACStore())
	})

	t.Run("FileRBACStoreRestartAndCorruption", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "cluster.rbac")
		fs1, err := NewFileRBACStore(filePath)
		if err != nil {
			t.Fatalf("NewFileRBACStore: %v", err)
		}
		runContract(t, fs1)

		// Restart: open a brand-new FileRBACStore over the same path and verify
		// roles, password hash, valid_until, grants, and default privileges survive.
		fs2, err := NewFileRBACStore(filePath)
		if err != nil {
			t.Fatalf("NewFileRBACStore reopen: %v", err)
		}
		loaded, err := fs2.Load(ctx)
		if err != nil {
			t.Fatalf("Load after restart: %v", err)
		}
		if loaded.Generation != 2 || len(loaded.Roles) != 2 || len(loaded.Grants) != 4 || len(loaded.DefaultPrivileges) != 1 {
			t.Fatalf("loaded after restart = %+v", loaded)
		}
		alice, ok := loaded.RoleByName("alice")
		if !ok || alice.PasswordHash != hash || alice.ValidUntil == nil || !alice.ValidUntil.Equal(expiry) {
			t.Fatalf("alice after restart = (%+v, %v)", alice, ok)
		}

		// Corrupt one byte in the persisted file -> Load must fail closed with ErrCorruptRBACState.
		raw, err := os.ReadFile(filePath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		raw[0] ^= 0xff
		if err := os.WriteFile(filePath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile corrupt: %v", err)
		}
		if _, err := fs2.Load(ctx); !errors.Is(err, ErrCorruptRBACState) {
			t.Fatalf("corrupted Load err = %v, want ErrCorruptRBACState", err)
		}
	})

	t.Run("ConcurrentCASRetryRace", func(t *testing.T) {
		store := NewMemoryRBACStore()
		const workers = 8
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			name := fmt.Sprintf("worker_%02d", i)
			go func() {
				defer wg.Done()
				for {
					cur, err := store.Load(ctx)
					if err != nil {
						t.Errorf("Load: %v", err)
						return
					}
					next, changed, err := ApplyCreateRole(cur, &sqlast.CreateRoleStmt{
						Name:      name,
						Login:     true,
						Inherit:   true,
						ConnLimit: -1,
					})
					if err != nil || !changed {
						t.Errorf("ApplyCreateRole(%s): changed=%v err=%v", name, changed, err)
						return
					}
					_, casErr := store.SaveCAS(ctx, cur.Generation, next)
					if errors.Is(casErr, ErrRBACCASConflict) {
						continue
					}
					if casErr != nil {
						t.Errorf("SaveCAS(%s): %v", name, casErr)
					}
					return
				}
			}()
		}
		wg.Wait()
		final, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("final Load: %v", err)
		}
		if final.Generation != workers || len(final.Roles) != workers {
			t.Fatalf("final = (gen=%d, roles=%d), want (%d, %d)", final.Generation, len(final.Roles), workers, workers)
		}
	})
}
