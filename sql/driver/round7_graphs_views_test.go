package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibegraph/graphwalk"
)

func openRound7FileDB(t *testing.T, name string) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustExecRound7(t *testing.T, db interface {
	ExecContext(context.Context, string, ...any) (stdsql.Result, error)
}, q string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func requireSQLState55000(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE 55000 error, got nil", what)
	}
	var coded interface{ SQLState() string }
	if !errors.As(err, &coded) || coded.SQLState() != "55000" {
		t.Fatalf("%s: error = %T (%v), want SQLSTATE 55000", what, err, err)
	}
}

// Fix 1: unrelated DDL does not trigger ErrTransactionConflict on a graph read.
func TestRound7PropertyGraphUnrelatedDDLNoConflict(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "pg_unrelated_ddl.vdb")
	db.SetMaxOpenConns(2)

	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id))`,
		`CREATE INDEX edges_src ON edges(src)`,
		`INSERT INTO nodes (id) VALUES (1), (2), (3)`,
		`INSERT INTO edges (id, src, dst) VALUES (1, 1, 2), (2, 2, 3)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	// Commit unrelated DDL on another connection, advancing db.layoutEpoch.
	mustExecRound7(t, db, `CREATE TABLE unrelated (id INTEGER PRIMARY KEY)`)

	var hops int
	if err := tx.QueryRowContext(ctx, `SELECT graph_distance('g', 1, 3)`).Scan(&hops); err != nil {
		t.Fatalf("graph_distance after unrelated DDL failed: %v", err)
	}
	if hops != 2 {
		t.Fatalf("graph_distance = %d, want 2", hops)
	}
}

// Fix 2: non-RC tx with tx.ddl != nil never snapshots live table collections.
func TestRound7PropertyGraphTxDDLNoLiveSnapshot(t *testing.T) {
	var own durable.Snapshot
	txTbl, snap, err := bindGraphDDLSnapshot(nil, nil, &table{}, &own, false)
	if !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("bindGraphDDLSnapshot(allowLive=false) err = %v, want ErrTransactionConflict", err)
	}
	if txTbl != nil || snap != nil {
		t.Fatalf("bindGraphDDLSnapshot(allowLive=false) returned (%v, %v), want (nil, nil)", txTbl, snap)
	}

	ctx := t.Context()
	db := openRound7FileDB(t, "pg_rr_ddl_iso.vdb")
	db.SetMaxOpenConns(2)

	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id))`,
		`CREATE INDEX edges_src ON edges(src)`,
		`INSERT INTO nodes (id) VALUES (1), (2), (3)`,
		`INSERT INTO edges (id, src, dst) VALUES (1, 1, 2)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	// Flip tx.ddl != nil with unrelated DDL.
	mustExecRound7(t, tx, `CREATE TABLE side_tbl (id INTEGER PRIMARY KEY)`)

	// Concurrent commit adds edge 2->3.
	mustExecRound7(t, db, `INSERT INTO edges (id, src, dst) VALUES (2, 2, 3)`)

	var hops stdsql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT graph_distance('g', 1, 3)`).Scan(&hops); err != nil {
		t.Fatalf("graph_distance in RR tx with DDL: %v", err)
	}
	if hops.Valid {
		t.Fatalf("RR tx with DDL saw concurrent edge: graph_distance = %d, want NULL", hops.Int64)
	}
}

// Fix 3: bulk-streamed uncommitted rows are visible during graph traversal.
func TestRound7PropertyGraphBulkStreamVisible(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "pg_bulkstream.vdb")
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id))`,
		`CREATE INDEX edges_src ON edges(src)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	const n = bulkStreamStartThreshold + 40
	mustExecRound7(t, tx, fmt.Sprintf(`INSERT INTO nodes (id) SELECT g FROM generate_series(1, %d) g`, n))
	mustExecRound7(t, tx, fmt.Sprintf(`INSERT INTO edges (id, src, dst) SELECT g, g, g + 1 FROM generate_series(1, %d) g`, n-1))

	var hops int
	if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT graph_distance('g', 1, %d)`, n)).Scan(&hops); err != nil {
		t.Fatalf("graph_distance over bulk-streamed uncommitted rows: %v", err)
	}
	if hops != n-1 {
		t.Fatalf("graph_distance = %d, want %d", hops, n-1)
	}
}

// Fix 4: JSON Pointer unescaping for column names containing '/' or '~'.
func TestRound7PropertyGraphPointerUnescape(t *testing.T) {
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{Path: "/id", Types: store.SchemaInteger, Required: true},
			{Path: "/a~1b", Types: store.SchemaInteger, Required: true},
			{Path: "/c~0d", Types: store.SchemaInteger, Required: true},
			{Path: "/w~1~0", Types: store.SchemaInteger, Required: true},
			{Path: "/f~0~1", Types: store.SchemaString, Required: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := GraphProjection(schema, graphwalk.Route{Weight: "w/~", Filter: "f~/", Value: "ok"}, "/id")
	if err != nil {
		t.Fatalf("GraphProjection with escaped pointers: %v", err)
	}
	if proj.Weight == 0 || proj.Filter == 0 {
		t.Fatalf("GraphProjection returned zero ordinal: %+v", proj)
	}

	ctx := t.Context()
	db := openRound7FileDB(t, "pg_escape.vdb")
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, "a/b" INTEGER NOT NULL REFERENCES nodes(id), "c~d" INTEGER NOT NULL REFERENCES nodes(id), "w/~" INTEGER NOT NULL, "f~/" TEXT NOT NULL)`,
		`CREATE INDEX edges_src ON edges("a/b")`,
		`INSERT INTO nodes (id) VALUES (1), (2), (3)`,
		`INSERT INTO edges (id, "a/b", "c~d", "w/~", "f~/") VALUES (1, 1, 2, 5, 'ok'), (2, 2, 3, 7, 'ok')`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY ("a/b") REFERENCES nodes DESTINATION KEY ("c~d") REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}
	var hops int
	if err := db.QueryRowContext(ctx, `SELECT graph_distance('g', 1, 3)`).Scan(&hops); err != nil || hops != 2 {
		t.Fatalf("graph_distance with escaped endpoint columns = %d, %v; want 2", hops, err)
	}
}

// Fix 5: validate edge WHERE columns and reject subqueries (autocommit, tx, memory).
func TestRound7PropertyGraphPredicateValidation(t *testing.T) {
	for _, mode := range []string{"file", "memory"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var db *stdsql.DB
			if mode == "memory" {
				var err error
				db, err = stdsql.Open("vibedb", ":memory:")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
			} else {
				db = openRound7FileDB(t, "pg_pred.vdb")
			}
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
				`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id), active INTEGER NOT NULL)`,
				`CREATE INDEX edges_src ON edges(src)`,
			} {
				mustExecRound7(t, db, q)
			}

			badPreds := []string{
				`CREATE PROPERTY GRAPH g_bad_col VERTEX TABLES (nodes) EDGE TABLES (edges AS e WHERE e.no_such_col = 1 SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
				`CREATE PROPERTY GRAPH g_bad_bare VERTEX TABLES (nodes) EDGE TABLES (edges AS e WHERE missing = 1 SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
				`CREATE PROPERTY GRAPH g_subq VERTEX TABLES (nodes) EDGE TABLES (edges AS e WHERE EXISTS (SELECT 1 FROM nodes) SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
				`CREATE PROPERTY GRAPH g_in_subq VERTEX TABLES (nodes) EDGE TABLES (edges AS e WHERE e.src IN (SELECT id FROM nodes) SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
			}
			for _, q := range badPreds {
				if _, err := db.ExecContext(ctx, q); err == nil {
					t.Fatalf("%s autocommit unexpectedly succeeded: %s", mode, q)
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, q); err == nil {
					_ = tx.Rollback()
					t.Fatalf("%s tx unexpectedly succeeded: %s", mode, q)
				}
				_ = tx.Rollback()
			}

			// Valid column predicate succeeds.
			mustExecRound7(t, db, `CREATE PROPERTY GRAPH g_ok VERTEX TABLES (nodes) EDGE TABLES (edges AS e WHERE e.active = 1 SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`)
		})
	}
}

// Fix 6: per-walk tx adjacency index obeys budget and preserves order/results.
func TestRound7PropertyGraphTxAdjacencyBudget(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "pg_txadj.vdb")
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id))`,
		`CREATE INDEX edges_src ON edges(src)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}

	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()

	tx, err := sc.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	const n = 200
	mustExecRound7(t, tx, fmt.Sprintf(`INSERT INTO nodes (id) SELECT g FROM generate_series(1, %d) g`, n))
	mustExecRound7(t, tx, fmt.Sprintf(`INSERT INTO edges (id, src, dst) SELECT g, g, g + 1 FROM generate_series(1, %d) g`, n-1))

	var hops int
	if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT graph_distance('g', 1, %d)`, n)).Scan(&hops); err != nil || hops != n-1 {
		t.Fatalf("graph_distance = %d, %v; want %d", hops, err, n-1)
	}

	// Verify budget enforcement in ensureTxAdj directly.
	err = sc.Raw(func(raw any) error {
		c := raw.(*conn)
		g := c.sessionGraphs()
		if g == nil || c.tx == nil {
			return errors.New("expected active session graph and tx")
		}
		p, _, _, err := c.lookupPersistentPropertyGraphFast(ctx, "g")
		if err != nil || p == nil {
			return fmt.Errorf("lookup graph g: %v", err)
		}
		var w graphWalk
		w.graph = p
		w.etx = c.tx.tables.get("edges")
		w.ctx = ctx
		w.Limit = 10 // far below 199 * 48 bytes
		if err := w.ensureTxAdj(&p.from); !errors.Is(err, ErrGraphLimit) {
			return fmt.Errorf("ensureTxAdj with tiny Limit = %v, want ErrGraphLimit", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Fix 7: memory property graph tables allow unrelated ALTER TABLE actions.
func TestRound7MemoryPropertyGraphUnrelatedAlter(t *testing.T) {
	ctx := t.Context()
	db, err := stdsql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE nodes (id INTEGER PRIMARY KEY, note TEXT NOT NULL, CONSTRAINT note_ok CHECK (note <> ''))`,
		`CREATE TABLE edges (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES nodes(id), dst INTEGER NOT NULL REFERENCES nodes(id), tag TEXT NOT NULL)`,
		`CREATE INDEX edges_src ON edges(src)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (nodes) EDGE TABLES (edges SOURCE KEY (src) REFERENCES nodes DESTINATION KEY (dst) REFERENCES nodes)`,
	} {
		mustExecRound7(t, db, q)
	}

	// Unrelated ALTER TABLE actions succeed.
	mustExecRound7(t, db, `ALTER TABLE nodes ALTER COLUMN note DROP NOT NULL`)
	mustExecRound7(t, db, `ALTER TABLE nodes DROP CONSTRAINT note_ok`)
	mustExecRound7(t, db, `ALTER TABLE edges ALTER COLUMN tag DROP NOT NULL`)

	// Graph-breaking ALTER TABLE actions are still refused.
	if _, err := db.ExecContext(ctx, `ALTER TABLE edges ALTER COLUMN src DROP NOT NULL`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP NOT NULL on graph endpoint = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE nodes RENAME TO nodes2`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("RENAME graph table = %v, want ErrDependentObjects", err)
	}
}

// Fix 8: transactional DROP TABLE enforces partition parent/child rules.
func TestRound7TxDropPartitionedTable(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "tx_drop_part.vdb")
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE events (id INTEGER PRIMARY KEY, part INTEGER NOT NULL) PARTITION BY RANGE (part)`,
		`CREATE TABLE events_p1 (id INTEGER PRIMARY KEY, part INTEGER NOT NULL)`,
		`CREATE TABLE events_def (id INTEGER PRIMARY KEY, part INTEGER NOT NULL)`,
		`ALTER TABLE events ATTACH PARTITION events_p1 FOR VALUES FROM (1) TO (10)`,
		`ALTER TABLE events ATTACH PARTITION events_def FOR VALUES DEFAULT`,
	} {
		mustExecRound7(t, db, q)
	}

	// Refuses dropping parent without CASCADE.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE events`); !errors.Is(err, ErrDependentObjects) {
		_ = tx.Rollback()
		t.Fatalf("tx DROP TABLE parent without CASCADE = %v, want ErrDependentObjects", err)
	}
	// Refuses dropping attached child directly (both range and default).
	for _, child := range []string{"events_p1", "events_def"} {
		if _, err := tx.ExecContext(ctx, `DROP TABLE `+child); !errors.Is(err, ErrDependentObjects) {
			_ = tx.Rollback()
			t.Fatalf("tx DROP TABLE %s = %v, want ErrDependentObjects", child, err)
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE `+child+` CASCADE`); !errors.Is(err, ErrDependentObjects) {
			_ = tx.Rollback()
			t.Fatalf("tx DROP TABLE %s CASCADE = %v, want ErrDependentObjects", child, err)
		}
	}
	// CASCADE on parent drops parent and all children atomically.
	mustExecRound7(t, tx, `DROP TABLE events CASCADE`)
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx DROP TABLE parent CASCADE: %v", err)
	}

	for _, tbl := range []string{"events", "events_p1", "events_def"} {
		if _, err := db.ExecContext(ctx, `SELECT * FROM `+tbl); err == nil {
			t.Fatalf("table %s still exists after tx DROP TABLE events CASCADE", tbl)
		}
	}
}

// Fix 9: durable matviews persist dependencies and block DROP TABLE/VIEW/MV.
func TestRound7MatViewDependenciesPersisted(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "mv_deps.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE base (id INTEGER PRIMARY KEY, val INTEGER)`,
		`INSERT INTO base VALUES (1, 10)`,
		`CREATE VIEW v1 AS SELECT id, val FROM base`,
		`CREATE MATERIALIZED VIEW mv1 AS SELECT id, val FROM v1`,
	} {
		mustExecRound7(t, db, q)
	}

	// Reopen to confirm dependencies survive catalog persistence.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	// Autocommit refusals.
	if _, err := db.ExecContext(ctx, `DROP TABLE base`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP TABLE base = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE base CASCADE`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP TABLE base CASCADE = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `DROP VIEW v1`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP VIEW v1 = %v, want ErrDependentObjects", err)
	}

	// Transactional refusals.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE base`); !errors.Is(err, ErrDependentObjects) {
		_ = tx.Rollback()
		t.Fatalf("tx DROP TABLE base = %v, want ErrDependentObjects", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP VIEW v1`); !errors.Is(err, ErrDependentObjects) {
		_ = tx.Rollback()
		t.Fatalf("tx DROP VIEW v1 = %v, want ErrDependentObjects", err)
	}
	_ = tx.Rollback()

	// Dropping in dependency order succeeds.
	mustExecRound7(t, db, `DROP MATERIALIZED VIEW mv1`)
	mustExecRound7(t, db, `DROP VIEW v1`)
	mustExecRound7(t, db, `DROP TABLE base`)
}

// Fix 10: ALTER TABLE DROP/RENAME COLUMN and RENAME TABLE check views & matviews.
func TestRound7AlterTableViewAndMatViewDependencies(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "alter_view_deps.vdb")
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE items (id INTEGER PRIMARY KEY, used_col INTEGER, mv_col INTEGER, where_col INTEGER, unused_col INTEGER)`,
		`CREATE VIEW v_items AS SELECT id, used_col FROM items`,
		`CREATE MATERIALIZED VIEW mv_items AS SELECT id, mv_col FROM items`,
		`CREATE VIEW v_where AS SELECT id FROM items WHERE where_col = 1`,
	} {
		mustExecRound7(t, db, q)
	}

	if !viewQueryReferencesColumn(`SELECT * FROM items`, "items", "unused_col") {
		t.Fatal("expected wildcard query to report dependency on any table column")
	}

	// Autocommit refusals.
	for _, q := range []string{
		`ALTER TABLE items DROP COLUMN used_col`,
		`ALTER TABLE items RENAME COLUMN used_col TO used2`,
		`ALTER TABLE items DROP COLUMN mv_col`,
		`ALTER TABLE items RENAME COLUMN mv_col TO mv2`,
		`ALTER TABLE items DROP COLUMN where_col`,
		`ALTER TABLE items RENAME COLUMN where_col TO where2`,
		`ALTER TABLE items RENAME TO items2`,
	} {
		if _, err := db.ExecContext(ctx, q); !errors.Is(err, ErrDependentObjects) {
			t.Fatalf("autocommit %s = %v, want ErrDependentObjects", q, err)
		}
	}

	// Transactional refusals.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`ALTER TABLE items DROP COLUMN used_col`,
		`ALTER TABLE items RENAME COLUMN mv_col TO mv2`,
		`ALTER TABLE items RENAME TO items2`,
	} {
		if _, err := tx.ExecContext(ctx, q); !errors.Is(err, ErrDependentObjects) {
			_ = tx.Rollback()
			t.Fatalf("tx %s = %v, want ErrDependentObjects", q, err)
		}
	}
	_ = tx.Rollback()

	// Unreferenced column can still be renamed and dropped cleanly.
	mustExecRound7(t, db, `ALTER TABLE items RENAME COLUMN unused_col TO unused2`)
	mustExecRound7(t, db, `ALTER TABLE items DROP COLUMN unused2`)
}

// Fix 11: REFRESH MATERIALIZED VIEW CONCURRENTLY requires a unique index (55000).
func TestRound7RefreshMatViewConcurrentlyRequiresUniqueIndex(t *testing.T) {
	ctx := t.Context()
	db := openRound7FileDB(t, "mv_refresh_conc.vdb")
	db.SetMaxOpenConns(1)

	for _, q := range []string{
		`CREATE TABLE src (id INTEGER PRIMARY KEY, n INTEGER)`,
		`INSERT INTO src VALUES (1, 10), (2, 20)`,
		`CREATE MATERIALIZED VIEW mv AS SELECT id, n FROM src`,
		`CREATE INDEX mv_n_nonuniq ON mv (n)`,
	} {
		mustExecRound7(t, db, q)
	}

	// Without unique index -> 55000 (autocommit and tx).
	_, err := db.ExecContext(ctx, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv`)
	requireSQLState55000(t, "autocommit REFRESH CONCURRENTLY without unique index", err)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(ctx, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv`)
	_ = tx.Rollback()
	requireSQLState55000(t, "tx REFRESH CONCURRENTLY without unique index", err)

	// Once a non-partial unique index exists, CONCURRENTLY succeeds.
	mustExecRound7(t, db, `CREATE UNIQUE INDEX mv_id_uniq ON mv (id)`)
	mustExecRound7(t, db, `REFRESH MATERIALIZED VIEW CONCURRENTLY mv`)
}
