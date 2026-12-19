package gateway

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func newSettingsTestGateway(t *testing.T, store driver.RBACStore) *pgwire.Server {
	t.Helper()
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	adminVerifier, err := pgwire.NewVerifier("admin-pw")
	if err != nil {
		t.Fatal(err)
	}
	staticLookup := func(user string) (pgwire.Verifier, bool) {
		if user == "admin" {
			return adminVerifier, true
		}
		return pgwire.Verifier{}, false
	}
	executor, _ := newSQLRF3TestExecutor(t)
	var backend *PostgreSQLBackend
	backend = &PostgreSQLBackend{
		Executor: executor,
		AuthorizeCapabilities: func(id pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			if id.User == "admin" || backend.HasLoginRole(context.Background(), id.User) {
				return authority, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
			}
			return serviceauthz.Authority{}, 0, ErrReplicatedUnauthorized
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		DDL:       func(context.Context, serviceauthz.Authority, string) error { return nil },
		RBACStore: store,
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.SCRAM(backend.SCRAMVerifierLookupWithFallback(staticLookup)),
		Database: "app",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

// TestPGWireSettingDefaultsAcrossGateways covers ALTER SYSTEM / DATABASE /
// ROLE ... SET persisted in the shared catalog: every gateway and every
// restart resolves the same defaults with PostgreSQL's precedence.
func TestPGWireSettingDefaultsAcrossGateways(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.rbac")
	open := func() *pgwire.Server {
		store, err := driver.NewFileRBACStore(path)
		if err != nil {
			t.Fatal(err)
		}
		return newSettingsTestGateway(t, store)
	}
	srvA, srvB := open(), open()

	show := func(s sqlDiagnosticWireSession, name string) string {
		t.Helper()
		rows := wireRows(t, s.query(t, "SHOW "+name))
		if len(rows) != 1 || len(rows[0]) != 1 {
			t.Fatalf("SHOW %s = %v", name, rows)
		}
		return rows[0][0]
	}

	admin := requireSCRAMSession(t, srvA, "admin", "admin-pw", "app")
	for _, stmt := range []string{
		`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`,
		`ALTER SYSTEM SET statement_timeout = '7s'`,
		`ALTER SYSTEM SET idle_session_timeout = '1h'`,
		`ALTER DATABASE app SET idle_session_timeout = '2h'`,
		`ALTER ROLE bob SET lock_timeout TO 3000`,
		`ALTER ROLE bob IN DATABASE app SET statement_timeout = '9s'`,
		`ALTER ROLE bob SET myapp.tenant = 'acme'`,
	} {
		wireRequireOK(t, admin.query(t, stmt), 'I')
	}
	tags := admin.query(t, `ALTER SYSTEM SET lock_timeout = '1s'`)['C']
	if len(tags) != 1 || string(tags[0][:len(tags[0])-1]) != "ALTER SYSTEM" {
		t.Fatalf("command tag = %q", tags)
	}
	assertWireSQLState(t, "unknown parameter", admin.query(t, `ALTER SYSTEM SET no_such_parameter = 1`), "42704")
	assertWireSQLState(t, "bad value", admin.query(t, `ALTER ROLE bob SET statement_timeout = 'soon'`), "22023")
	assertWireSQLState(t, "internal parameter", admin.query(t, `ALTER ROLE bob SET server_encoding = 'UTF8'`), "55P02")
	assertWireSQLState(t, "reserved prefix", admin.query(t, `ALTER ROLE bob SET vibedb.nope = 1`), "42602")
	assertWireSQLState(t, "unknown role", admin.query(t, `ALTER ROLE nobody SET lock_timeout = 1`), "42704")
	assertWireSQLState(t, "unknown database", admin.query(t, `ALTER DATABASE other SET lock_timeout = 1`), "42704")

	// A new session on the other gateway resolves role-in-database over
	// role over database over system.
	bob := requireSCRAMSession(t, srvB, "bob", "bob-pw", "app")
	for name, want := range map[string]string{
		"statement_timeout":    "9s",
		"lock_timeout":         "3s",
		"idle_session_timeout": "2h",
	} {
		if got := show(bob, name); got != want {
			t.Errorf("bob SHOW %s = %q, want %q", name, got, want)
		}
	}
	// pg_settings reports the base-unit value, its unit and where it came from.
	for _, tc := range []struct{ name, want string }{
		{"statement_timeout", "[statement_timeout 9000 ms database user user]"},
		{"idle_session_timeout", "[idle_session_timeout 7200000 ms database user]"},
		{"work_mem", "[work_mem 65536 kB default user]"},
	} {
		rows := wireRows(t, bob.query(t, `SELECT name, setting, unit, source, context FROM pg_settings WHERE name = '`+tc.name+`'`))
		if len(rows) != 1 || fmt.Sprint(rows[0]) != tc.want {
			t.Errorf("pg_settings %s = %v, want %s", tc.name, rows, tc.want)
		}
	}
	drs := wireRows(t, bob.query(t, `SELECT setdatabase, setrole, setconfig FROM pg_db_role_setting`))
	if fmt.Sprint(drs) != "[[ bob {lock_timeout=3s,myapp.tenant=acme}] [app  {idle_session_timeout=2h}] [app bob {statement_timeout=9s}]]" {
		t.Errorf("pg_db_role_setting = %v", drs)
	}
	// SET overrides for the session; RESET returns to the catalog default.
	wireRequireOK(t, bob.query(t, `SET statement_timeout = '1min'`), 'I')
	if got := show(bob, "statement_timeout"); got != "1min" {
		t.Fatalf("after SET = %q", got)
	}
	wireRequireOK(t, bob.query(t, `RESET statement_timeout`), 'I')
	if got := show(bob, "statement_timeout"); got != "9s" {
		t.Fatalf("after RESET = %q, want the role default 9s", got)
	}
	// A non-superuser cannot set cluster or other roles' defaults.
	assertWireSQLState(t, "bob ALTER SYSTEM", bob.query(t, `ALTER SYSTEM SET lock_timeout = 1`), "42501")
	assertWireSQLState(t, "bob ALTER ROLE ALL", bob.query(t, `ALTER ROLE ALL SET lock_timeout = 1`), "42501")
	// Operator limits are superuser settings: a role cannot lift its own.
	assertWireSQLState(t, "bob SET write limit", bob.query(t, `SET vibedb.max_transaction_write_keys = 0`), "42501")
	assertWireSQLState(t, "bob ALTER ROLE write limit", bob.query(t, `ALTER ROLE bob SET vibedb.max_transaction_write_keys = 0`), "42501")
	wireRequireOK(t, admin.query(t, `ALTER ROLE bob SET vibedb.max_transaction_write_bytes = '64MB'`), 'I')
	if got := show(requireSCRAMSession(t, srvB, "bob", "bob-pw", "app"), "vibedb.max_transaction_write_bytes"); got != "64MB" {
		t.Fatalf("bob write byte limit = %q, want the role default 64MB", got)
	}
	// A role may set its own user-settable defaults.
	wireRequireOK(t, bob.query(t, `ALTER ROLE bob SET extra_float_digits = 2`), 'I')

	adminB := requireSCRAMSession(t, srvB, "admin", "admin-pw", "app")
	if got := show(adminB, "statement_timeout"); got != "7s" {
		t.Fatalf("admin SHOW statement_timeout = %q, want the system default 7s", got)
	}

	// A restarted gateway resolves the same defaults from the catalog.
	srvC := open()
	bobC := requireSCRAMSession(t, srvC, "bob", "bob-pw", "app")
	if got := show(bobC, "extra_float_digits"); got != "2" {
		t.Fatalf("restarted bob extra_float_digits = %q", got)
	}
	if got := show(bobC, "statement_timeout"); got != "9s" {
		t.Fatalf("restarted bob statement_timeout = %q", got)
	}

	// RESET ALL at a scope and DROP ROLE remove defaults.
	wireRequireOK(t, admin.query(t, `ALTER ROLE bob IN DATABASE app RESET ALL`), 'I')
	wireRequireOK(t, admin.query(t, `ALTER SYSTEM RESET statement_timeout`), 'I')
	bob2 := requireSCRAMSession(t, srvB, "bob", "bob-pw", "app")
	if got := show(bob2, "statement_timeout"); got != "0" {
		t.Fatalf("after resets statement_timeout = %q, want 0", got)
	}
	wireRequireOK(t, admin.query(t, `DROP ROLE bob`), 'I')
	store, err := driver.NewFileRBACStore(path)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range snap.Settings.DBRole {
		if row.Role == "bob" {
			t.Fatalf("DROP ROLE left defaults behind: %+v", row)
		}
	}
}

// TestPGWireRoleConnectionLimit enforces CREATE/ALTER ROLE ... CONNECTION
// LIMIT with PostgreSQL's 53300; superusers are exempt.
func TestPGWireRoleConnectionLimit(t *testing.T) {
	store, err := driver.NewFileRBACStore(filepath.Join(t.TempDir(), "cluster.rbac"))
	if err != nil {
		t.Fatal(err)
	}
	srv := newSettingsTestGateway(t, store)
	admin := requireSCRAMSession(t, srv, "admin", "admin-pw", "app")
	for _, stmt := range []string{
		`CREATE ROLE carol WITH LOGIN PASSWORD 'carol-pw' CONNECTION LIMIT 1`,
		`CREATE ROLE root WITH SUPERUSER LOGIN PASSWORD 'root-pw' CONNECTION LIMIT 0`,
	} {
		wireRequireOK(t, admin.query(t, stmt), 'I')
	}
	first := requireSCRAMSession(t, srv, "carol", "carol-pw", "app")
	if _, code, msg, ok := dialSCRAMWireSession(t, srv, "carol", "carol-pw", "app"); ok || code != "53300" ||
		msg != `too many connections for role "carol"` {
		t.Fatalf("second carol session = ok %v %s %q, want 53300", ok, code, msg)
	}
	// A superuser ignores its own CONNECTION LIMIT.
	requireSCRAMSession(t, srv, "root", "root-pw", "app")
	requireSCRAMSession(t, srv, "root", "root-pw", "app")

	// Closing the session frees its slot.
	_ = first.conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, _, _, ok := dialSCRAMWireSession(t, srv, "carol", "carol-pw", "app"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the closed session's slot was never freed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Lifting the limit admits any number.
	wireRequireOK(t, admin.query(t, `ALTER ROLE carol CONNECTION LIMIT -1`), 'I')
	for i := 0; i < 3; i++ {
		requireSCRAMSession(t, srv, "carol", "carol-pw", "app")
	}
}

// A role's statement rate set with ALTER ROLE ... SET throttles its sessions
// on the gateway with 53400; the role cannot lift it.
func TestPGWireRoleStatementRate(t *testing.T) {
	store, err := driver.NewFileRBACStore(filepath.Join(t.TempDir(), "cluster.rbac"))
	if err != nil {
		t.Fatal(err)
	}
	srv := newSettingsTestGateway(t, store)
	admin := requireSCRAMSession(t, srv, "admin", "admin-pw", "app")
	wireRequireOK(t, admin.query(t, `CREATE ROLE dave WITH LOGIN PASSWORD 'dave-pw'`), 'I')
	wireRequireOK(t, admin.query(t, `ALTER ROLE dave SET vibedb.max_statements_per_second = 1`), 'I')
	dave := requireSCRAMSession(t, srv, "dave", "dave-pw", "app")
	wireRequireOK(t, dave.query(t, `SELECT 1`), 'I')
	msgs := dave.query(t, `SELECT 1`)
	assertWireSQLState(t, "dave over rate", msgs, "53400")
	time.Sleep(1100 * time.Millisecond)
	assertWireSQLState(t, "dave lifts own rate", dave.query(t, `SET vibedb.max_statements_per_second = 0`), "42501")
	// The admin role has no rate.
	for i := 0; i < 5; i++ {
		wireRequireOK(t, admin.query(t, `SELECT 1`), 'I')
	}
}
