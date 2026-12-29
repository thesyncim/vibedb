package gateway

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func newClusterExtensionTestServer(
	t *testing.T,
	extStore DistributedExtensionStore,
	extMgr *ext.Manager,
) (*pgwire.Server, *PostgreSQLBackend) {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x22}, Generation: 1}
	backend := &PostgreSQLBackend{
		Executor:       executor,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		ExtensionStore: extStore,
		Extensions:     extMgr,
	}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, backend
}

func TestExtensionGatewayPGWireAndSQLSTATEs(t *testing.T) {
	reg := ext.DefaultRegistry().Clone()
	if err := reg.Register(&ext.Extension{
		Name:        "parent_ext",
		Version:     "1.0",
		Relocatable: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(&ext.Extension{
		Name:        "child_ext",
		Version:     "1.0",
		Requires:    []string{"parent_ext"},
		Relocatable: true,
	}); err != nil {
		t.Fatal(err)
	}

	server, backend := newClusterExtensionTestServer(t, nil, ext.NewManagerFromRegistry(reg))
	c := openSQLDiagnosticWireSession(t, server)

	// Unknown extension -> 0A000, as in PostgreSQL 15 and later.
	requireWireSQLState(t, "unknown extension", c.query(t, `CREATE EXTENSION nonexistent_ext`), ext.SQLStateFeatureNotSupported)

	// CREATE EXTENSION command tag + quoted name + IF NOT EXISTS + duplicate 42710.
	if tag := wireCommandTag(t, c.query(t, `CREATE EXTENSION "uuid-ossp"`)); tag != "CREATE EXTENSION" {
		t.Fatalf("CREATE EXTENSION tag = %q, want CREATE EXTENSION", tag)
	}
	wireRequireOK(t, c.query(t, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp"`), 'I')
	requireWireSQLState(t, "duplicate extension", c.query(t, `CREATE EXTENSION "uuid-ossp"`), ext.SQLStateDuplicateObject)

	// Built-in extensions with options.
	wireRequireOK(t, c.query(t, `CREATE EXTENSION pgcrypto WITH SCHEMA public VERSION '1.3'`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION citext`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION pg_trgm`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION vector`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION pg_stat_statements`), 'I')

	// Wrong version -> 22023.
	requireWireSQLState(t, "wrong version", c.query(t, `CREATE EXTENSION vector VERSION '9.9.9'`), ext.SQLStateInvalidParamValue)

	// Dependency enforcement: missing parent without CASCADE -> 42704; with CASCADE -> OK.
	requireWireSQLState(t, "missing required extension", c.query(t, `CREATE EXTENSION child_ext`), ext.SQLStateUndefinedObject)
	wireRequireOK(t, c.query(t, `CREATE EXTENSION child_ext CASCADE`), 'I')
	if !backend.ExtensionManager().IsEnabled("parent_ext") || !backend.ExtensionManager().IsEnabled("child_ext") {
		t.Fatal("CASCADE did not enable parent_ext and child_ext")
	}

	// DROP EXTENSION dependency violation without CASCADE -> 2BP01; with CASCADE -> OK.
	requireWireSQLState(t, "drop dependency violation", c.query(t, `DROP EXTENSION parent_ext`), ext.SQLStateDependentObjects)
	if tag := wireCommandTag(t, c.query(t, `DROP EXTENSION parent_ext CASCADE`)); tag != "DROP EXTENSION" {
		t.Fatalf("DROP EXTENSION tag = %q, want DROP EXTENSION", tag)
	}
	if backend.ExtensionManager().IsEnabled("parent_ext") || backend.ExtensionManager().IsEnabled("child_ext") {
		t.Fatal("CASCADE drop left parent_ext or child_ext enabled")
	}

	// DROP missing without IF EXISTS -> 42704; with IF EXISTS -> OK.
	requireWireSQLState(t, "drop missing extension", c.query(t, `DROP EXTENSION no_such_ext`), ext.SQLStateUndefinedObject)
	wireRequireOK(t, c.query(t, `DROP EXTENSION IF EXISTS no_such_ext`), 'I')

	// Verify PGExtensionRows and PGAvailableExtensionRows helpers.
	if got := len(backend.PGExtensionRows()); got != 6 {
		t.Fatalf("PGExtensionRows = %d, want 6", got)
	}
	if got := len(backend.PGAvailableExtensionRows()); got < 8 {
		t.Fatalf("PGAvailableExtensionRows = %d, want >= 8", got)
	}
}

func TestExtensionGatewayDurabilityAuthzAndRace(t *testing.T) {
	ctx := context.Background()
	storePath := filepath.Join(t.TempDir(), "cluster.extensions")

	store1, err := NewFileExtensionStore(storePath)
	if err != nil {
		t.Fatalf("NewFileExtensionStore: %v", err)
	}
	server1, _ := newClusterExtensionTestServer(t, store1, nil)
	c1 := openSQLDiagnosticWireSession(t, server1)
	wireRequireOK(t, c1.query(t, `CREATE EXTENSION "uuid-ossp"`), 'I')
	wireRequireOK(t, c1.query(t, `CREATE EXTENSION vector SCHEMA embeddings`), 'I')
	wireRequireOK(t, c1.query(t, `CREATE EXTENSION pgcrypto`), 'I')
	wireRequireOK(t, c1.query(t, `DROP EXTENSION pgcrypto`), 'I')

	// Reopen a fresh gateway backend backed by the same FileExtensionStore.
	store2, err := NewFileExtensionStore(storePath)
	if err != nil {
		t.Fatalf("reopen FileExtensionStore: %v", err)
	}
	_, backend2 := newClusterExtensionTestServer(t, store2, nil)
	mgr2 := backend2.ExtensionManager()
	if !mgr2.IsEnabled("uuid-ossp") || !mgr2.IsEnabled("vector") || mgr2.IsEnabled("pgcrypto") {
		t.Fatalf("restored extensions mismatch: %+v", mgr2.Installed())
	}

	// Verify checksum tampering detection on FileExtensionStore.
	raw, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	badPath := filepath.Join(t.TempDir(), "corrupt.extensions")
	if err := os.WriteFile(badPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	badStore, _ := NewFileExtensionStore(badPath)
	if _, err := badStore.Load(ctx); err == nil {
		t.Fatal("expected checksum error for corrupted extension store")
	}

	// Authorization: read-only capability cannot CREATE EXTENSION.
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{0x33}, Generation: 1}
	authBackend := &PostgreSQLBackend{
		Executor: executor,
		AuthorizeCapabilities: func(id pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			if id.User == "reader" {
				return authority, serviceauthz.CapabilityDataRead, nil
			}
			return authority, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
		},
	}
	readerSess, err := authBackend.NewSession(ctx, pgwire.SessionIdentity{User: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer readerSess.Close()
	if _, err := readerSess.Prepare(ctx, `CREATE EXTENSION vector`); !errors.Is(err, ErrReplicatedUnauthorized) {
		t.Fatalf("reader CREATE EXTENSION err = %v, want ErrReplicatedUnauthorized", err)
	}

	adminSess, err := authBackend.NewSession(ctx, pgwire.SessionIdentity{User: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	defer adminSess.Close()
	st, err := adminSess.Prepare(ctx, `CREATE EXTENSION vector`)
	if err != nil {
		t.Fatalf("admin Prepare CREATE EXTENSION: %v", err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		t.Fatalf("admin Exec CREATE EXTENSION: %v", err)
	}
	_ = st.Close()

	// Concurrent sessions under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s, err := authBackend.NewSession(ctx, pgwire.SessionIdentity{User: "admin"})
			if err != nil {
				return
			}
			defer s.Close()
			name := "citext"
			if id%2 == 1 {
				name = "pg_trgm"
			}
			for i := 0; i < 15; i++ {
				if p, err := s.Prepare(ctx, `CREATE EXTENSION IF NOT EXISTS `+name); err == nil {
					_, _ = p.Exec(ctx, nil)
					_ = p.Close()
				}
				_ = authBackend.ExtensionManager().IsEnabled(name)
				_, _ = authBackend.ExtensionManager().LookupScalar("cosine_distance")
				if p, err := s.Prepare(ctx, `DROP EXTENSION IF EXISTS `+name); err == nil {
					_, _ = p.Exec(ctx, nil)
					_ = p.Close()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestPGExtensionCatalogCluster(t *testing.T) {
	ctx := context.Background()
	server, backend := newClusterExtensionTestServer(t, nil, nil)
	c := openSQLDiagnosticWireSession(t, server)

	// Before CREATE EXTENSION, pg_extension is empty and calling ext funcs fails with 42883.
	res, err := backend.QueryExtensionSQL(ctx, `SELECT extname FROM pg_catalog.pg_extension`)
	if err != nil {
		t.Fatalf("QueryExtensionSQL empty pg_extension: %v", err)
	}
	if res.RowCount != 0 {
		t.Fatalf("initial pg_extension rows = %d, want 0", res.RowCount)
	}
	if _, err := backend.QueryExtensionSQL(ctx, `SELECT digest('abc', 'sha256')`); err == nil {
		t.Fatal("expected error calling digest() before CREATE EXTENSION pgcrypto")
	}

	wireRequireOK(t, c.query(t, `CREATE EXTENSION pgcrypto`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION vector`), 'I')
	wireRequireOK(t, c.query(t, `CREATE EXTENSION "uuid-ossp"`), 'I')

	// Query pg_catalog.pg_extension.
	res, err = backend.QueryExtensionSQL(ctx, `SELECT extname, extversion FROM pg_catalog.pg_extension ORDER BY extname`)
	if err != nil {
		t.Fatalf("QueryExtensionSQL pg_extension: %v", err)
	}
	if res.RowCount != 3 {
		t.Fatalf("pg_extension rows = %d, want 3", res.RowCount)
	}
	n0, _ := res.Columns[0].Cells[0].Text()
	n1, _ := res.Columns[0].Cells[1].Text()
	n2, _ := res.Columns[0].Cells[2].Text()
	if n0 != "pgcrypto" || n1 != "uuid-ossp" || n2 != "vector" {
		t.Fatalf("pg_extension names = [%q %q %q], want [pgcrypto uuid-ossp vector]", n0, n1, n2)
	}

	// Query pg_catalog.pg_available_extensions.
	availRes, err := backend.QueryExtensionSQL(ctx, `SELECT name, installed_version FROM pg_catalog.pg_available_extensions WHERE name = 'vector'`)
	if err != nil {
		t.Fatalf("QueryExtensionSQL pg_available_extensions: %v", err)
	}
	instVer, ok := availRes.Columns[1].Cells[0].Text()
	if availRes.RowCount != 1 || !ok || instVer == "" {
		t.Fatalf("pg_available_extensions vector row mismatch: rows=%d installed_version=%q", availRes.RowCount, instVer)
	}

	// Execute live built-in extension scalar functions through cluster backend.
	fnRes, err := backend.QueryExtensionSQL(ctx, `SELECT uuid_generate_v4(), digest('hello', 'sha256'), cosine_distance('[1,0]', '[0,1]')`)
	if err != nil {
		t.Fatalf("QueryExtensionSQL ext funcs: %v", err)
	}
	if fnRes.RowCount != 1 {
		t.Fatalf("ext funcs rows = %d, want 1", fnRes.RowCount)
	}
	if gotUUID, _ := fnRes.Columns[0].Cells[0].Text(); len(gotUUID) != 36 {
		t.Fatalf("uuid_generate_v4() = %q, want 36-char UUID", gotUUID)
	}
	if gotDigest, _ := fnRes.Columns[1].Cells[0].Text(); gotDigest != `\x2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824` {
		t.Fatalf("digest('hello', 'sha256') = %q", gotDigest)
	}
	if gotDist, ok := fnRes.Columns[2].Cells[0].Float64(); !ok || gotDist < 0.99 || gotDist > 1.01 {
		t.Fatalf("cosine_distance('[1,0]','[0,1]') = %v (ok=%v), want 1.0", gotDist, ok)
	}
}
