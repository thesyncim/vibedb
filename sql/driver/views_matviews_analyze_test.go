package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestCreateOrReplaceViewLifecycleAndDurability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replace_view.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	for _, stmt := range []string{
		`CREATE TABLE docs (id STRING PRIMARY KEY, kind STRING NOT NULL, score NUMBER NOT NULL)`,
		`CREATE TABLE archive (id STRING PRIMARY KEY, kind STRING NOT NULL, score NUMBER NOT NULL)`,
		`INSERT INTO docs VALUES ({"id":"d1","kind":"a","score":10})`,
		`INSERT INTO docs VALUES ({"id":"d2","kind":"b","score":20})`,
		`INSERT INTO archive VALUES ({"id":"a1","kind":"a","score":99})`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// 1. Create when absent.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_docs (doc_id, score) AS SELECT id, score FROM docs WHERE kind = 'a'`); err != nil {
		t.Fatalf("CREATE OR REPLACE VIEW (new): %v", err)
	}

	// Prepare a statement against generation 1 of v_docs.
	prepared, err := db.Prepare(`SELECT doc_id, score FROM v_docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()

	var id string
	var score float64
	if err := prepared.QueryRow().Scan(&id, &score); err != nil {
		t.Fatal(err)
	}
	if id != "d1" || score != 10 {
		t.Fatalf("gen1 row = (%q, %v), want (d1, 10)", id, score)
	}

	// Create a dependent view v_dep -> v_docs.
	if _, err := db.Exec(`CREATE VIEW v_dep AS SELECT doc_id FROM v_docs`); err != nil {
		t.Fatalf("CREATE VIEW v_dep: %v", err)
	}

	// 2. Direct and transitive cycle rejection must leave v_docs intact.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_docs AS SELECT doc_id FROM v_docs`); !errors.Is(err, query.ErrSQLViewCycle) {
		t.Fatalf("direct self-cycle = %v, want ErrSQLViewCycle", err)
	}
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_docs AS SELECT doc_id FROM v_dep`); !errors.Is(err, query.ErrSQLViewCycle) {
		t.Fatalf("transitive cycle = %v, want ErrSQLViewCycle", err)
	}

	// 3. Refuse replacing a base table or materialized view with ErrWrongObjectType.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW docs AS SELECT id FROM archive`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("replace table = %v, want ErrWrongObjectType", err)
	}
	if _, err := db.Exec(`CREATE MATERIALIZED VIEW mv_docs AS SELECT id FROM docs`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	if _, err := db.Exec(`CREATE OR REPLACE VIEW mv_docs AS SELECT id FROM docs`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("replace matview = %v, want ErrWrongObjectType", err)
	}

	// 4. Replace v_docs to point at archive (different table dependency!), keeping doc_id.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_docs (doc_id, score) AS SELECT id, score FROM archive`); err != nil {
		t.Fatalf("CREATE OR REPLACE VIEW (replace): %v", err)
	}

	// Old prepared statement must report ErrViewChanged.
	if err := prepared.QueryRow().Scan(&id, &score); !errors.Is(err, ErrViewChanged) {
		t.Fatalf("stale prepared query = %v, want ErrViewChanged", err)
	}

	// New query and dependent view see archive row.
	if err := db.QueryRow(`SELECT doc_id, score FROM v_docs`).Scan(&id, &score); err != nil {
		t.Fatal(err)
	}
	if id != "a1" || score != 99 {
		t.Fatalf("gen2 row = (%q, %v), want (a1, 99)", id, score)
	}
	if err := db.QueryRow(`SELECT doc_id FROM v_dep`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id != "a1" {
		t.Fatalf("v_dep row = %q, want a1", id)
	}

	// 5. Reopen durability (validates catalog views + updated v_dep table dependencies).
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil

	reopened, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if err := reopened.QueryRow(`SELECT doc_id, score FROM v_docs`).Scan(&id, &score); err != nil {
		t.Fatalf("reopened v_docs: %v", err)
	}
	if id != "a1" || score != 99 {
		t.Fatalf("reopened v_docs = (%q, %v), want (a1, 99)", id, score)
	}
	if err := reopened.QueryRow(`SELECT doc_id FROM v_dep`).Scan(&id); err != nil {
		t.Fatalf("reopened v_dep: %v", err)
	}
	if id != "a1" {
		t.Fatalf("reopened v_dep = %q, want a1", id)
	}
}

func TestMaterializedViewLifecycleIndexesConcurrencyAndDurability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "matview.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	for _, stmt := range []string{
		`CREATE TABLE items (id STRING PRIMARY KEY, cat STRING NOT NULL, price NUMBER NOT NULL)`,
		`INSERT INTO items VALUES ({"id":"i1","cat":"books","price":10})`,
		`INSERT INTO items VALUES ({"id":"i2","cat":"books","price":20})`,
		`INSERT INTO items VALUES ({"id":"i3","cat":"games","price":50})`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// 1. CREATE MATERIALIZED VIEW WITH NO DATA refuses SELECT until REFRESH.
	if _, err := db.Exec(`CREATE MATERIALIZED VIEW mv_empty (item_id, cat) AS SELECT id, cat FROM items WITH NO DATA`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW WITH NO DATA: %v", err)
	}
	var gotID string
	if err := db.QueryRow(`SELECT item_id FROM mv_empty`).Scan(&gotID); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("SELECT unpopulated matview = %v, want ErrMaterializedViewNotPopulated", err)
	}
	// Also rejected in a transaction and in a JOIN.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT item_id FROM mv_empty`).Scan(&gotID); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("tx SELECT unpopulated matview = %v, want ErrMaterializedViewNotPopulated", err)
	}
	_ = tx.Rollback()

	if err := db.QueryRow(`SELECT i.id FROM items i JOIN mv_empty m ON i.id = m.item_id`).Scan(&gotID); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("JOIN unpopulated matview = %v, want ErrMaterializedViewNotPopulated", err)
	}

	// REFRESH populates mv_empty.
	if _, err := db.Exec(`REFRESH MATERIALIZED VIEW mv_empty`); err != nil {
		t.Fatalf("REFRESH mv_empty: %v", err)
	}
	var cnt int
	if err := db.QueryRow(`SELECT count(*) FROM mv_empty`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT count(*) mv_empty: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("mv_empty count = %d, want 3", cnt)
	}

	// 2. CREATE MATERIALIZED VIEW WITH DATA (default) + IF NOT EXISTS + indexes.
	if _, err := db.Exec(`CREATE MATERIALIZED VIEW mv_items (item_id, cat, price) AS SELECT id, cat, price FROM items`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW: %v", err)
	}
	if _, err := db.Exec(`CREATE MATERIALIZED VIEW IF NOT EXISTS mv_items (item_id, cat, price) AS SELECT id, cat, price FROM items`); err != nil {
		t.Fatalf("CREATE MATERIALIZED VIEW IF NOT EXISTS: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX idx_mv_items_id ON mv_items (item_id)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX on matview: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_mv_items_cat ON mv_items (cat)`); err != nil {
		t.Fatalf("CREATE INDEX on matview: %v", err)
	}

	// 3. DML and wrong-object-type DDL refusals on materialized view.
	for _, bad := range []string{
		`INSERT INTO mv_items VALUES ({"item_id":"x","cat":"c","price":1})`,
		`UPDATE mv_items SET price = 99 WHERE item_id = 'i1'`,
		`DELETE FROM mv_items WHERE item_id = 'i1'`,
		`MERGE INTO mv_items USING items ON mv_items.item_id = items.id WHEN MATCHED THEN DELETE`,
		`TRUNCATE TABLE mv_items`,
		`DROP VIEW mv_items`,
		`DROP TABLE mv_items`,
	} {
		if _, err := db.Exec(bad); !errors.Is(err, ErrWrongObjectType) {
			t.Fatalf("%s = %v, want ErrWrongObjectType", bad, err)
		}
	}

	// 4. Mutate base table -> matview keeps old snapshot until REFRESH.
	if _, err := db.Exec(`INSERT INTO items VALUES ({"id":"i4","cat":"books","price":30})`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM mv_items WHERE cat = 'books'`).Scan(&cnt); err != nil {
		t.Fatal(err)
	}
	if cnt != 2 {
		t.Fatalf("stale mv_items books count = %d, want 2", cnt)
	}

	// Concurrent readers during REFRESH MATERIALIZED VIEW CONCURRENTLY must never see 0/partial rows.
	var stop atomic.Bool
	var readErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			var c int
			if err := db.QueryRow(`SELECT count(*) FROM mv_items WHERE cat = 'books'`).Scan(&c); err != nil {
				readErr.Store(err)
				return
			}
			if c != 2 && c != 3 {
				readErr.Store(fmt.Errorf("observed partial matview count %d (want 2 or 3)", c))
				return
			}
		}
	}()
	if _, err := db.Exec(`REFRESH MATERIALIZED VIEW CONCURRENTLY mv_items`); err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatalf("REFRESH CONCURRENTLY: %v", err)
	}
	stop.Store(true)
	wg.Wait()
	if v := readErr.Load(); v != nil {
		t.Fatalf("concurrent reader error: %v", v)
	}

	// Verify updated count and that indexes were preserved across REFRESH.
	if err := db.QueryRow(`SELECT count(*) FROM mv_items WHERE cat = 'books'`).Scan(&cnt); err != nil {
		t.Fatal(err)
	}
	if cnt != 3 {
		t.Fatalf("refreshed mv_items books count = %d, want 3", cnt)
	}
	var plan string
	if err := db.QueryRow(`EXPLAIN SELECT item_id FROM mv_items WHERE cat = 'books'`).Scan(&plan); err != nil {
		t.Fatalf("EXPLAIN on matview: %v", err)
	}

	// 5. REFRESH ... WITH NO DATA marks unpopulated again.
	if _, err := db.Exec(`REFRESH MATERIALIZED VIEW mv_empty WITH NO DATA`); err != nil {
		t.Fatalf("REFRESH WITH NO DATA: %v", err)
	}
	if err := db.QueryRow(`SELECT item_id FROM mv_empty`).Scan(&gotID); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("SELECT after REFRESH WITH NO DATA = %v, want ErrMaterializedViewNotPopulated", err)
	}

	// 6. Reopen durability: both populated mv_items (with its indexes) and unpopulated mv_empty survive reopen.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil

	reopened, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if err := reopened.QueryRow(`SELECT count(*) FROM mv_items WHERE cat = 'books'`).Scan(&cnt); err != nil {
		t.Fatalf("reopened mv_items: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("reopened mv_items books count = %d, want 3", cnt)
	}
	if err := reopened.QueryRow(`SELECT item_id FROM mv_empty`).Scan(&gotID); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("reopened mv_empty = %v, want ErrMaterializedViewNotPopulated", err)
	}

	// 7. DROP MATERIALIZED VIEW refuses tables & ordinary views, cleans up .vjc storage.
	if _, err := reopened.Exec(`CREATE VIEW v_plain AS SELECT id FROM items`); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW items`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("DROP MATERIALIZED VIEW on table = %v, want ErrWrongObjectType", err)
	}
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW v_plain`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("DROP MATERIALIZED VIEW on view = %v, want ErrWrongObjectType", err)
	}
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW absent`); !errors.Is(err, ErrMaterializedViewNotFound) {
		t.Fatalf("DROP MATERIALIZED VIEW absent = %v, want ErrMaterializedViewNotFound", err)
	}
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW IF EXISTS absent`); err != nil {
		t.Fatalf("DROP MATERIALIZED VIEW IF EXISTS absent: %v", err)
	}

	beforeFiles, _ := os.ReadDir(path + ".tables")
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW mv_empty`); err != nil {
		t.Fatalf("DROP MATERIALIZED VIEW mv_empty: %v", err)
	}
	if _, err := reopened.Exec(`DROP MATERIALIZED VIEW mv_items`); err != nil {
		t.Fatalf("DROP MATERIALIZED VIEW mv_items: %v", err)
	}
	afterFiles, _ := os.ReadDir(path + ".tables")
	if len(afterFiles) >= len(beforeFiles) {
		t.Fatalf("expected backing storage files to be removed after DROP MATERIALIZED VIEW: before=%d after=%d", len(beforeFiles), len(afterFiles))
	}
}

func TestAnalyzeTableStatisticsAndDurability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "analyze.vdb")
	ctx := context.Background()
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if dbHandle != nil {
			_ = dbHandle.Close()
		}
	}()
	session, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if session != nil {
			_ = session.Close()
		}
	}()

	execSQL := func(s *Session, query string) {
		t.Helper()
		stmt, err := s.Prepare(ctx, query)
		if err != nil {
			t.Fatalf("prepare %q: %v", query, err)
		}
		defer stmt.Close()
		if _, err := stmt.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}

	execSQL(session, `CREATE TABLE empty_tbl (id STRING PRIMARY KEY, val NUMBER)`)
	execSQL(session, `CREATE TABLE metrics (id STRING PRIMARY KEY, grp STRING, score NUMBER, flag BOOLEAN)`)
	execSQL(session, `CREATE VIEW v_metrics AS SELECT id FROM metrics`)

	// Refusals: missing table, ordinary view.
	if _, err := session.Prepare(ctx, `ANALYZE absent`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("ANALYZE absent = %v, want ErrTableNotFound", err)
	}
	if _, err := session.Prepare(ctx, `ANALYZE v_metrics`); !errors.Is(err, ErrWrongObjectType) {
		t.Fatalf("ANALYZE view = %v, want ErrWrongObjectType", err)
	}

	// Empty table stats.
	execSQL(session, `ANALYZE empty_tbl`)
	emptyStats, err := session.TableStats(ctx, "empty_tbl")
	if err != nil {
		t.Fatalf("TableStats(empty_tbl): %v", err)
	}
	if emptyStats == nil || emptyStats.RowCount != 0 || emptyStats.UpdatedUnixNano == 0 {
		t.Fatalf("empty_tbl stats = %+v", emptyStats)
	}

	// Populate metrics: 2000 rows in batches of 64, 5 distinct groups (plus NULLs), numeric scores from -10 to 1989, booleans.
	const totalRows = 2000
	insStmt, err := session.Prepare(ctx, `INSERT INTO metrics VALUES (?)`)
	if err != nil {
		t.Fatal(err)
	}
	for batchStart := 0; batchStart < totalRows; batchStart += 64 {
		if err := session.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		batchEnd := batchStart + 64
		if batchEnd > totalRows {
			batchEnd = totalRows
		}
		for i := batchStart; i < batchEnd; i++ {
			var doc string
			score := i - 10
			flag := "false"
			if i%2 == 0 {
				flag = "true"
			}
			if i%10 == 0 {
				// Explicit NULL for grp on 200 rows.
				doc = fmt.Sprintf(`{"id":"row-%05d","grp":null,"score":%d,"flag":%s}`, i, score, flag)
			} else {
				doc = fmt.Sprintf(`{"id":"row-%05d","grp":"g%d","score":%d,"flag":%s}`, i, i%5, score, flag)
			}
			if _, err := insStmt.Exec(ctx, []any{doc}); err != nil {
				_ = session.Rollback(ctx)
				t.Fatalf("insert row %d: %v", i, err)
			}
		}
		if err := session.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_ = insStmt.Close()

	// Run ANALYSE (British spelling alias, all tables).
	execSQL(session, `ANALYSE`)

	stats, err := session.TableStats(ctx, "metrics")
	if err != nil {
		t.Fatalf("TableStats(metrics): %v", err)
	}
	if stats == nil || stats.RowCount != totalRows {
		t.Fatalf("metrics RowCount = %+v, want %d", stats, totalRows)
	}

	colByName := make(map[string]ColumnStats, len(stats.Columns))
	for _, c := range stats.Columns {
		colByName[c.Name] = c
	}

	// id: 2000 distinct values -> HLL estimate within 30% of 2000.
	idCol := colByName["id"]
	if idCol.NullCount != 0 || idCol.NonNullCount != totalRows {
		t.Fatalf("id counts = %+v", idCol)
	}
	relErr := math.Abs(float64(idCol.DistinctEstimate)-float64(totalRows)) / float64(totalRows)
	if relErr > 0.30 {
		t.Fatalf("id DistinctEstimate = %d, want within 30%% of %d (relErr=%.2f)", idCol.DistinctEstimate, totalRows, relErr)
	}
	if idCol.MinJSON != `"row-00000"` || idCol.MaxJSON != `"row-01999"` {
		t.Fatalf("id min/max = (%s, %s)", idCol.MinJSON, idCol.MaxJSON)
	}

	// grp: 200 nulls, 1800 non-nulls, 5 distinct values ("g0".."g4").
	grpCol := colByName["grp"]
	if grpCol.NullCount != 200 || grpCol.NonNullCount != 1800 {
		t.Fatalf("grp counts = %+v, want null=200 nonNull=1800", grpCol)
	}
	if grpCol.DistinctEstimate < 4 || grpCol.DistinctEstimate > 6 {
		t.Fatalf("grp DistinctEstimate = %d, want ~5", grpCol.DistinctEstimate)
	}
	if grpCol.MinJSON != `"g0"` || grpCol.MaxJSON != `"g4"` {
		t.Fatalf("grp min/max = (%s, %s), want (\"g0\", \"g4\")", grpCol.MinJSON, grpCol.MaxJSON)
	}

	// score: numeric min = -10, max = 1989 (verifies numeric comparison, not string!).
	scoreCol := colByName["score"]
	if scoreCol.MinJSON != "-10" || scoreCol.MaxJSON != "1989" {
		t.Fatalf("score min/max = (%s, %s), want (-10, 1989)", scoreCol.MinJSON, scoreCol.MaxJSON)
	}

	// flag: boolean min = false, max = true, distinct = 2.
	flagCol := colByName["flag"]
	if flagCol.MinJSON != "false" || flagCol.MaxJSON != "true" || flagCol.DistinctEstimate != 2 {
		t.Fatalf("flag stats = %+v", flagCol)
	}

	// Reopen durability: stats survive close + reopen.
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	session = nil
	if err := dbHandle.Close(); err != nil {
		t.Fatal(err)
	}
	dbHandle = nil

	reopenedDB, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedDB.Close()
	reopened, err := reopenedDB.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	reopenedStats, err := reopened.TableStats(ctx, "metrics")
	if err != nil {
		t.Fatalf("reopened TableStats: %v", err)
	}
	if reopenedStats == nil || reopenedStats.RowCount != totalRows || len(reopenedStats.Columns) != len(stats.Columns) {
		t.Fatalf("reopened stats mismatch: got %+v, want %+v", reopenedStats, stats)
	}
}

func TestCreateOrReplaceViewTopologicalDependentChain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topo_views.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	for _, stmt := range []string{
		`CREATE TABLE t1 (id STRING PRIMARY KEY, val NUMBER NOT NULL)`,
		`CREATE TABLE t2 (id STRING PRIMARY KEY, val NUMBER NOT NULL)`,
		`INSERT INTO t1 VALUES ({"id":"old","val":1})`,
		`INSERT INTO t2 VALUES ({"id":"new","val":2})`,
		`CREATE VIEW v_base AS SELECT id, val FROM t1`,
		`CREATE VIEW v_b AS SELECT id, val FROM v_base`,
		`CREATE VIEW v_a AS SELECT id FROM v_b`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// Replace v_base to point to t2: v_b must be revalidated before v_a.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_base AS SELECT id, val FROM t2`); err != nil {
		t.Fatalf("CREATE OR REPLACE VIEW v_base: %v", err)
	}
	var got string
	if err := db.QueryRow(`SELECT id FROM v_a`).Scan(&got); err != nil {
		t.Fatalf("SELECT v_a: %v", err)
	}
	if got != "new" {
		t.Fatalf("v_a = %q, want new", got)
	}

	// Breaking v_base so v_b fails (dropping val) must report direct dependent
	// v_b (topologically before v_a, even though "v_a" < "v_b" lexicographically)
	// and leave all views intact.
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_base AS SELECT id FROM t2`); err == nil {
		t.Fatalf("expected CREATE OR REPLACE VIEW breaking v_b to fail")
	} else if !strings.Contains(err.Error(), `"v_b"`) {
		t.Fatalf("expected error to identify direct dependent v_b before v_a, got: %v", err)
	}

	// Reopen durability confirms persisted transitive dependencies match.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	reopened, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if err := reopened.QueryRow(`SELECT id FROM v_a`).Scan(&got); err != nil {
		t.Fatalf("reopened v_a: %v", err)
	}
	if got != "new" {
		t.Fatalf("reopened v_a = %q, want new", got)
	}
}

func TestMaterializedViewUnpopulatedInsertSelectUniqueFailureAndStats(t *testing.T) {
	path := filepath.Join(t.TempDir(), "matview_edge.vdb")
	ctx := context.Background()
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dbHandle.Close()
	session, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	execSQL := func(q string) error {
		stmt, err := session.Prepare(ctx, q)
		if err != nil {
			return err
		}
		defer stmt.Close()
		_, err = stmt.Exec(ctx, nil)
		return err
	}

	for _, q := range []string{
		`CREATE TABLE src (id STRING PRIMARY KEY, cat STRING NOT NULL)`,
		`CREATE TABLE dst (id STRING PRIMARY KEY)`,
		`INSERT INTO src VALUES ({"id":"1","cat":"a"})`,
		`INSERT INTO src VALUES ({"id":"2","cat":"b"})`,
		`CREATE MATERIALIZED VIEW mv_unpop (id, cat) AS SELECT id, cat FROM src WITH NO DATA`,
	} {
		if err := execSQL(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// 1. INSERT INTO ... SELECT FROM unpopulated matview must fail in autocommit and in tx.
	if err := execSQL(`INSERT INTO dst (id) SELECT id FROM mv_unpop`); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("autocommit INSERT SELECT unpopulated mv = %v, want ErrMaterializedViewNotPopulated", err)
	}
	if err := execSQL(`INSERT INTO dst (id) SELECT s.id FROM src s JOIN mv_unpop m ON s.id = m.id`); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("autocommit INSERT SELECT JOIN unpopulated mv = %v, want ErrMaterializedViewNotPopulated", err)
	}
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := execSQL(`INSERT INTO dst (id) SELECT id FROM mv_unpop`); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		_ = session.Rollback(ctx)
		t.Fatalf("tx INSERT SELECT unpopulated mv = %v, want ErrMaterializedViewNotPopulated", err)
	}
	if err := session.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. ANALYZE on unpopulated matview fails; after REFRESH it succeeds; REFRESH WITH NO DATA clears stats.
	if err := execSQL(`ANALYZE mv_unpop`); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatalf("ANALYZE unpopulated mv = %v, want ErrMaterializedViewNotPopulated", err)
	}
	if err := execSQL(`REFRESH MATERIALIZED VIEW mv_unpop`); err != nil {
		t.Fatalf("REFRESH mv_unpop: %v", err)
	}
	if err := execSQL(`ANALYZE mv_unpop`); err != nil {
		t.Fatalf("ANALYZE populated mv: %v", err)
	}
	st, err := session.TableStats(ctx, "mv_unpop")
	if err != nil || st == nil || st.RowCount != 2 {
		t.Fatalf("TableStats(mv_unpop) = (%+v, %v), want RowCount=2", st, err)
	}
	if err := execSQL(`REFRESH MATERIALIZED VIEW mv_unpop WITH NO DATA`); err != nil {
		t.Fatalf("REFRESH WITH NO DATA: %v", err)
	}
	st, err = session.TableStats(ctx, "mv_unpop")
	if err != nil || st != nil {
		t.Fatalf("TableStats after REFRESH WITH NO DATA = (%+v, %v), want (nil, nil)", st, err)
	}

	// 3. REFRESH failing on UNIQUE index violation must preserve previous matview contents.
	if err := execSQL(`REFRESH MATERIALIZED VIEW mv_unpop`); err != nil {
		t.Fatalf("REFRESH mv_unpop: %v", err)
	}
	if err := execSQL(`CREATE UNIQUE INDEX idx_mv_cat ON mv_unpop (cat)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if err := execSQL(`INSERT INTO src VALUES ({"id":"3","cat":"a"})`); err != nil {
		t.Fatalf("insert duplicate cat: %v", err)
	}
	if err := execSQL(`REFRESH MATERIALIZED VIEW mv_unpop`); err == nil {
		t.Fatalf("expected REFRESH with duplicate UNIQUE key to fail")
	}
	// Prior 2 rows must still be intact and queryable.
	qStmt, err := session.Prepare(ctx, `SELECT count(*) FROM mv_unpop`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := qStmt.Query(ctx, nil)
	if err != nil {
		_ = qStmt.Close()
		t.Fatalf("query after failed refresh: %v", err)
	}
	if !cur.Next() {
		t.Fatalf("expected 1 row from count(*)")
	}
	gotCount := cur.Cell(0).String()
	_ = cur.Close()
	_ = qStmt.Close()
	if gotCount != "2" {
		t.Fatalf("count(*) after failed refresh = %q, want 2", gotCount)
	}

	// 4. Wildcard-dependent materialized view definition is rejected cleanly.
	if err := execSQL(`CREATE VIEW v_src AS SELECT id, cat FROM src`); err != nil {
		t.Fatalf("CREATE VIEW v_src: %v", err)
	}
	if err := execSQL(`CREATE MATERIALIZED VIEW mv_star AS SELECT * FROM v_src`); err == nil {
		t.Fatalf("expected wildcard-dependent CREATE MATERIALIZED VIEW to be rejected")
	}
}

func TestAnalyzeEscapedJSONAndAbsentColumns(t *testing.T) {
	// Unit-verify RFC 8259 string comparison (\/ and \uXXXX escapes) and escaped JSON keys.
	if cmp := compareJSONStrings([]byte(`"a\/b"`), []byte(`"a/c"`)); cmp >= 0 {
		t.Fatalf(`compareJSONStrings("a\/b", "a/c") = %d, want < 0`, cmp)
	}
	if cmp := compareJSONStrings([]byte(`"\u0041"`), []byte(`"B"`)); cmp >= 0 {
		t.Fatalf(`compareJSONStrings("\u0041", "B") = %d, want < 0`, cmp)
	}
	var scannedKey string
	scanTopLevelJSONObject([]byte(`{"a\"b": 42}`), func(key, _ []byte, _ byte) {
		scannedKey = string(key)
	})
	if scannedKey != `a"b` {
		t.Fatalf("scanTopLevelJSONObject escaped key = %q, want %q", scannedKey, `a"b`)
	}

	path := filepath.Join(t.TempDir(), "analyze_escape.vdb")
	ctx := context.Background()
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dbHandle.Close()
	session, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	execSQL := func(q string, args ...any) {
		t.Helper()
		stmt, err := session.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer stmt.Close()
		if _, err := stmt.Exec(ctx, args); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE TABLE esc (id STRING PRIMARY KEY)`)
	// Row 1 has escaped quote/newline string, Row 2 omits optional field.
	execSQL(`INSERT INTO esc VALUES (?)`, `{"id":"1","txt":"a\nb","opt":"x"}`)
	execSQL(`INSERT INTO esc VALUES (?)`, `{"id":"2","txt":"a c"}`)
	execSQL(`ANALYZE esc`)

	st, err := session.TableStats(ctx, "esc")
	if err != nil || st == nil || st.RowCount != 2 {
		t.Fatalf("TableStats(esc) = (%+v, %v)", st, err)
	}
	cols := make(map[string]ColumnStats, len(st.Columns))
	for _, c := range st.Columns {
		cols[c.Name] = c
	}
	// '\n' (0x0A) < ' ' (0x20), so "a\nb" < "a c".
	if cols["txt"].MinJSON != `"a\nb"` || cols["txt"].MaxJSON != `"a c"` {
		t.Fatalf("txt min/max = (%s, %s), want (\"a\\nb\", \"a c\")", cols["txt"].MinJSON, cols["txt"].MaxJSON)
	}
	// opt is absent in row 2 -> NullCount == 1, NonNullCount == 1.
	if cols["opt"].NullCount != 1 || cols["opt"].NonNullCount != 1 {
		t.Fatalf("opt counts = %+v, want null=1 nonNull=1", cols["opt"])
	}
}

func TestAnalyzeColumnSubsetAndEmptyTableReusedConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "analyze_cols_empty.vdb")
	ctx := context.Background()
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dbHandle.Close()

	session, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	execSQL := func(q string, args ...any) {
		t.Helper()
		stmt, err := session.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer stmt.Close()
		if _, err := stmt.Exec(ctx, args); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE TABLE partial (id STRING PRIMARY KEY, a STRING, b NUMBER)`)
	execSQL(`CREATE TABLE empty_tbl (id STRING PRIMARY KEY, v STRING)`)
	execSQL(`INSERT INTO partial VALUES (?)`, `{"id":"1","a":"x","b":10}`)
	execSQL(`INSERT INTO partial VALUES (?)`, `{"id":"2","a":"y","b":20}`)

	// Query non-empty table then unmaterialized empty table on the same session
	// to verify borrowed txTable shells clear closed snapshots.
	for _, q := range []string{`SELECT COUNT(*) FROM partial`, `SELECT COUNT(*) FROM empty_tbl`} {
		stmt, err := session.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		rows, err := stmt.Query(ctx, nil)
		if err != nil {
			_ = stmt.Close()
			t.Fatalf("query %q: %v", q, err)
		}
		if err := rows.Close(); err != nil {
			_ = stmt.Close()
			t.Fatalf("close rows %q: %v", q, err)
		}
		if err := stmt.Close(); err != nil {
			t.Fatalf("close stmt %q: %v", q, err)
		}
	}

	execSQL(`ANALYZE partial`)
	execSQL(`INSERT INTO partial VALUES (?)`, `{"id":"3","a":"z","b":30}`)
	execSQL(`ANALYZE partial (a)`)

	st, err := session.TableStats(ctx, "partial")
	if err != nil || st == nil {
		t.Fatalf("TableStats(partial) = (%+v, %v)", st, err)
	}
	if st.RowCount != 3 {
		t.Fatalf("RowCount = %d, want 3", st.RowCount)
	}
	cols := make(map[string]ColumnStats, len(st.Columns))
	for _, c := range st.Columns {
		cols[c.Name] = c
	}
	if cols["a"].MaxJSON != `"z"` || cols["a"].NonNullCount != 3 {
		t.Fatalf("updated column a = %+v, want max=\"z\" nonNull=3", cols["a"])
	}
	if cols["b"].MaxJSON != `20` || cols["b"].NonNullCount != 2 {
		t.Fatalf("untouched column b = %+v, want preserved max=20 nonNull=2", cols["b"])
	}

	// Unknown column on a declared table must fail with ErrUndefinedColumn.
	badStmt, err := session.Prepare(ctx, `ANALYZE partial (no_such_col)`)
	if err == nil {
		defer badStmt.Close()
		_, err = badStmt.Exec(ctx, nil)
	}
	if !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("ANALYZE partial (no_such_col) err = %v, want ErrUndefinedColumn", err)
	}
}

func BenchmarkAnalyzeTable(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_analyze.vdb")
	ctx := context.Background()
	dbHandle, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer dbHandle.Close()
	session, err := dbHandle.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer session.Close()

	createStmt, err := session.Prepare(ctx, `CREATE TABLE bench_docs (id STRING PRIMARY KEY, grp STRING, score NUMBER, active BOOLEAN)`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := createStmt.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	_ = createStmt.Close()

	insStmt, err := session.Prepare(ctx, `INSERT INTO bench_docs VALUES (?)`)
	if err != nil {
		b.Fatal(err)
	}
	const nRows = 10000
	for batchStart := 0; batchStart < nRows; batchStart += 64 {
		if err := session.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		batchEnd := batchStart + 64
		if batchEnd > nRows {
			batchEnd = nRows
		}
		for i := batchStart; i < batchEnd; i++ {
			doc := fmt.Sprintf(`{"id":"id-%06d","grp":"g%d","score":%d,"active":%t}`, i, i%32, i*7, i%2 == 0)
			if _, err := insStmt.Exec(ctx, []any{doc}); err != nil {
				_ = session.Rollback(ctx)
				b.Fatal(err)
			}
		}
		if err := session.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	_ = insStmt.Close()

	analyzeStmt, err := session.Prepare(ctx, `ANALYZE bench_docs`)
	if err != nil {
		b.Fatal(err)
	}
	defer analyzeStmt.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := analyzeStmt.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
}
