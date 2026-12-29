package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// propertyGraphRefusals are the unsupported SQL/PGQ property graph statements
// this driver parses and refuses with SQLSTATE 0A000.
var propertyGraphRefusals = []struct{ sql, reason string }{
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people KEY (id), accounts KEY (id)) ` +
		`EDGE TABLES (transfers KEY (id) SOURCE KEY (from_account) REFERENCES accounts (id) ` +
		`DESTINATION KEY (to_account) REFERENCES accounts (id) LABEL transfer PROPERTIES (amount), ` +
		`links AS follows WHERE src_kind = 'person' AND dst_kind = 'person' ` +
		`SOURCE KEY (src_id) REFERENCES people (id) DESTINATION KEY (dst_id) REFERENCES people (id) ` +
		`VALID FROM since LABEL COLUMN kind) WITH (directed)`,
		"CREATE PROPERTY GRAPH requires one vertex table and one edge table"},
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people LABEL COLUMN kind)`,
		"CREATE PROPERTY GRAPH LABEL and PROPERTIES clauses are not supported"},
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people WHERE id > 0) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people)`,
		"CREATE PROPERTY GRAPH vertex table WHERE filters are not supported"},
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people VALID FROM since)`,
		"CREATE PROPERTY GRAPH VALID FROM is not supported"},
	{`CREATE PROPERTY GRAPH social VERTEX TABLES (people) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people) WITH (directed)`,
		"CREATE PROPERTY GRAPH WITH options are not supported"},
	{`CREATE PROPERTY GRAPH IF NOT EXISTS social VERTEX TABLES (people)`,
		"CREATE PROPERTY GRAPH requires one vertex table and one edge table"},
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

// TestPropertyGraphDDLIsRefusedAndLeavesTheCatalogUnchanged proves unsupported
// SQL/PGQ clauses fail as 0A000 without rewriting the durable catalog.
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

// TestPropertyGraphDDLClusterAndPrivilegeClassification pins cluster validation
// for unsupported SQL/PGQ clauses and superuser RBAC classification.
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

	validSQL := `CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`
	validStmt, err := sqlast.ParseStatement(validSQL)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []ClusterSchemaPath{ClusterSchemaOnline, ClusterSchemaProvisioning} {
		if err := ValidateClusterSchemaStatement(validSQL, validStmt, path); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(%q) = %v, want nil", validSQL, err)
		}
	}
	dropStmt, err := sqlast.ParseStatement(`DROP PROPERTY GRAPH IF EXISTS rail`)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []ClusterSchemaPath{ClusterSchemaOnline, ClusterSchemaProvisioning} {
		if err := ValidateClusterSchemaStatement(`DROP PROPERTY GRAPH IF EXISTS rail`, dropStmt, path); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(DROP) = %v, want nil", err)
		}
	}
}

func TestPersistentPropertyGraphLifecycleAndDependencies(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "graphs.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	setup := []string{
		`CREATE TABLE cities (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`,
		`CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id), mode TEXT NOT NULL, minutes INTEGER NOT NULL)`,
		`CREATE INDEX outgoing ON services(origin)`,
		`INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon')`,
		`INSERT INTO services (id, origin, destination, mode, minutes) VALUES (1, 10, 20, 'rail', 60), (2, 20, 30, 'rail', 55), (3, 10, 30, 'ferry', 200)`,
		`CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services WHERE mode = 'rail' SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`,
	}
	for _, s := range setup {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// Namespace collisions and wrong-object-type refusals.
	if _, err := db.ExecContext(ctx, `CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); !errors.Is(err, ErrPropertyGraphExists) {
		t.Fatalf("duplicate graph err = %v, want ErrPropertyGraphExists", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE PROPERTY GRAPH IF NOT EXISTS rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		t.Fatalf("IF NOT EXISTS err = %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE rail (id INTEGER PRIMARY KEY)`); !errors.Is(err, ErrTableExists) {
		t.Fatalf("CREATE TABLE colliding with graph err = %v, want ErrTableExists", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE rail`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("DROP TABLE graph err = %v, want ErrWrongObjectType", err)
	}
	if _, err := db.ExecContext(ctx, `DROP PROPERTY GRAPH cities`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("DROP PROPERTY GRAPH table err = %v, want ErrWrongObjectType", err)
	}
	if _, err := db.ExecContext(ctx, `DROP PROPERTY GRAPH missing`); !errors.Is(err, ErrPropertyGraphNotFound) {
		t.Fatalf("DROP missing graph err = %v, want ErrPropertyGraphNotFound", err)
	}
	if _, err := db.ExecContext(ctx, `DROP PROPERTY GRAPH IF EXISTS missing`); err != nil {
		t.Fatalf("DROP IF EXISTS missing graph err = %v", err)
	}
	// Dependency checks.
	if _, err := db.ExecContext(ctx, `DROP TABLE cities`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP TABLE cities err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `DROP INDEX outgoing`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP INDEX outgoing err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE services RENAME TO trips`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("ALTER RENAME services err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE services DROP COLUMN mode`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("ALTER DROP COLUMN mode (used in predicate) err = %v, want ErrDependentObjects", err)
	}

	// pg_class introspection (relkind = 'g').
	var relkind string
	if err := db.QueryRowContext(ctx, `SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'rail'`).Scan(&relkind); err != nil || relkind != "g" {
		t.Fatalf("pg_class relkind for rail = %q, %v; want g", relkind, err)
	}

	// Query persistent graph across concurrent connections with filtered predicate.
	db.SetMaxOpenConns(4)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				var hops int64
				if err := db.QueryRowContext(ctx, `SELECT graph_distance('rail', 10, 30)`).Scan(&hops); err != nil {
					errs <- err
					return
				}
				if hops != 2 {
					errs <- errors.New("expected 2 hops via rail predicate")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent persistent graph query failed: %v", err)
	}

	// Reopen database and verify persistence without CREATE TEMP.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	files, found, err := CatalogTableFiles(path)
	if err != nil || !found || files["cities"] == "" || files["services"] == "" {
		t.Fatalf("CatalogTableFiles = %v, %v, %v", files, found, err)
	}
	db2, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	var hops int64
	if err := db2.QueryRowContext(ctx, `SELECT graph_distance('rail', 10, 30)`).Scan(&hops); err != nil || hops != 2 {
		t.Fatalf("after reopen graph_distance = %d, %v; want 2", hops, err)
	}

	// Transaction + savepoint rollback and commit.
	tx, err := db2.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE PROPERTY GRAPH fast_rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT graph_distance('fast_rail', 10, 30)`).Scan(&hops); err != nil || hops != 1 {
		t.Fatalf("in-tx graph_distance = %d, %v; want 1", hops, err)
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DROP PROPERTY GRAPH fast_rail`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT graph_distance('fast_rail', 10, 30)`).Scan(&hops); err != nil || hops != 1 {
		t.Fatalf("after tx commit graph_distance = %d, %v; want 1", hops, err)
	}

	// DROP TABLE ... CASCADE removes dependent persistent property graphs.
	if _, err := db2.ExecContext(ctx, `DROP TABLE services CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.ExecContext(ctx, `DROP PROPERTY GRAPH rail`); !errors.Is(err, ErrPropertyGraphNotFound) {
		t.Fatalf("rail survived DROP TABLE CASCADE: err = %v", err)
	}
	if _, err := db2.ExecContext(ctx, `DROP PROPERTY GRAPH fast_rail`); !errors.Is(err, ErrPropertyGraphNotFound) {
		t.Fatalf("fast_rail survived DROP TABLE CASCADE: err = %v", err)
	}
}

func TestPersistentPropertyGraphShadowingMemoryAndTxConflict(t *testing.T) {
	ctx := context.Background()

	// 1. TEMP graph shadows persistent graph; DROP removes temp first, then persistent.
	path := filepath.Join(t.TempDir(), "shadow.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, s := range []string{
		`CREATE TABLE cities (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`,
		`CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id), mode TEXT NOT NULL)`,
		`CREATE INDEX outgoing ON services(origin)`,
		`INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon')`,
		`INSERT INTO services (id, origin, destination, mode) VALUES (1, 10, 20, 'rail'), (2, 20, 30, 'rail'), (3, 10, 30, 'ferry')`,
		`CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services WHERE mode = 'rail' SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	var hops int64
	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.QueryRowContext(ctx, `SELECT graph_distance('rail', 10, 30)`).Scan(&hops); err != nil || hops != 2 {
		_ = sc.Close()
		t.Fatalf("persistent rail distance = %d, %v; want 2", hops, err)
	}
	if _, err := sc.ExecContext(ctx, `CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services WHERE mode = 'ferry' SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		_ = sc.Close()
		t.Fatalf("CREATE TEMP shadow: %v", err)
	}
	if err := sc.QueryRowContext(ctx, `SELECT graph_distance('rail', 10, 30)`).Scan(&hops); err != nil || hops != 1 {
		_ = sc.Close()
		t.Fatalf("shadowing temp rail distance = %d, %v; want 1", hops, err)
	}
	if _, err := sc.ExecContext(ctx, `DROP PROPERTY GRAPH rail`); err != nil {
		_ = sc.Close()
		t.Fatalf("first DROP (temp): %v", err)
	}
	if err := sc.QueryRowContext(ctx, `SELECT graph_distance('rail', 10, 30)`).Scan(&hops); err != nil || hops != 2 {
		_ = sc.Close()
		t.Fatalf("uncovered persistent rail distance = %d, %v; want 2", hops, err)
	}
	if _, err := sc.ExecContext(ctx, `DROP PROPERTY GRAPH rail`); err != nil {
		_ = sc.Close()
		t.Fatalf("second DROP (persistent): %v", err)
	}
	if _, err := sc.ExecContext(ctx, `DROP PROPERTY GRAPH rail`); !errors.Is(err, ErrPropertyGraphNotFound) {
		_ = sc.Close()
		t.Fatalf("third DROP err = %v, want ErrPropertyGraphNotFound", err)
	}
	if err := sc.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Concurrent tx DDL conflict: tx1 creates graph over cities/services while
	//    tx2 drops outgoing index; tx1 COMMIT must report ErrTransactionConflict.
	db.SetMaxOpenConns(2)
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.ExecContext(ctx, `CREATE PROPERTY GRAPH rail_tx VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 CREATE PROPERTY GRAPH: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP INDEX outgoing`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("concurrent DROP INDEX outgoing: %v", err)
	}
	if err := tx1.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("tx1 COMMIT after concurrent DROP INDEX = %v, want ErrTransactionConflict", err)
	}

	// 3. :memory: persistent property graph lifecycle, tx rollback as first write,
	//    savepoints, read-only refusal, wrong-object-type, and CASCADE.
	mem, err := stdsql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	mem.SetMaxOpenConns(1)
	for _, s := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id))`,
		`CREATE INDEX edges_src ON edges(src)`,
		`INSERT INTO nodes (id) VALUES (1), (2), (3)`,
		`INSERT INTO edges (id, src, dst) VALUES (1, 1, 2), (2, 2, 3)`,
	} {
		if _, err := mem.ExecContext(ctx, s); err != nil {
			t.Fatalf("memory setup %s: %v", s, err)
		}
	}
	// First write in a memory tx is CREATE PROPERTY GRAPH, then ROLLBACK.
	mtx, err := mem.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mtx.ExecContext(ctx, `CREATE PROPERTY GRAPH net VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`); err != nil {
		t.Fatal(err)
	}
	if err := mtx.QueryRowContext(ctx, `SELECT graph_distance('net', 1, 3)`).Scan(&hops); err != nil || hops != 2 {
		t.Fatalf("memory in-tx graph_distance = %d, %v; want 2", hops, err)
	}
	if err := mtx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.ExecContext(ctx, `DROP PROPERTY GRAPH net`); !errors.Is(err, ErrPropertyGraphNotFound) {
		t.Fatalf("rolled-back memory graph still exists: %v", err)
	}
	// Read-only tx refuses CREATE PROPERTY GRAPH.
	rotx, err := mem.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rotx.ExecContext(ctx, `CREATE PROPERTY GRAPH net VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`); !errors.Is(err, ErrReadOnlyTransaction) {
		_ = rotx.Rollback()
		t.Fatalf("read-only memory CREATE PROPERTY GRAPH = %v, want ErrReadOnlyTransaction", err)
	}
	_ = rotx.Rollback()

	// Persistent create + wrong-object-type + pg_class + DROP TABLE RESTRICT/CASCADE.
	if _, err := mem.ExecContext(ctx, `CREATE PROPERTY GRAPH net VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`); err != nil {
		t.Fatal(err)
	}
	var relkind string
	if err := mem.QueryRowContext(ctx, `SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'net'`).Scan(&relkind); err != nil || relkind != "g" {
		t.Fatalf("memory pg_class relkind = %q, %v; want g", relkind, err)
	}
	for _, bad := range []string{`DROP TABLE net`, `ALTER TABLE net RENAME TO net2`, `TRUNCATE net`, `DROP VIEW net`} {
		if _, err := mem.ExecContext(ctx, bad); !errors.Is(err, ErrWrongObjectType) {
			t.Fatalf("memory %s = %v, want ErrWrongObjectType", bad, err)
		}
	}
	if _, err := mem.ExecContext(ctx, `DROP TABLE nodes`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("memory DROP TABLE nodes = %v, want ErrDependentObjects", err)
	}
	if _, err := mem.ExecContext(ctx, `DROP TABLE edges CASCADE`); err != nil {
		t.Fatalf("memory DROP TABLE edges CASCADE: %v", err)
	}
	if _, err := mem.ExecContext(ctx, `DROP PROPERTY GRAPH net`); !errors.Is(err, ErrPropertyGraphNotFound) {
		t.Fatalf("memory net survived DROP TABLE CASCADE: %v", err)
	}
}
