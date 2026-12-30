package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func bulkTestDatabase(t *testing.T, db *sql.DB) *database {
	t.Helper()
	sqlConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sqlConn.Close()
	var d *database
	if err := sqlConn.Raw(func(driverConn any) error {
		d = driverConn.(*conn).db
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return d
}

func bulkTableTable(t *testing.T, d *database, name string) *durable.Table {
	t.Helper()
	d.mu.RLock()
	defer d.mu.RUnlock()
	tbl := d.tables.get(name)
	if tbl == nil || tbl.collection == nil {
		t.Fatalf("table %q has no table", name)
	}
	return tbl.collection
}

func bulkBarriers(c *durable.Table) uint64 {
	s := c.Stats()
	return s.DeviceDataBarrierSyncs + s.DeviceRootSyncs + s.JournalRecordSyncs + s.JournalHeaderSyncs
}

func insertBulkRows(t *testing.T, db *sql.DB, table string, from, to int) {
	t.Helper()
	for start := from; start < to; start += 64 {
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, v) VALUES ", table)
		for i := start; i < min(start+64, to); i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, 'value %d')", i, i)
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatal(err)
		}
	}
}

// TestBulkLoadDefersBarriersUntilEnd checks the bulk-load state machine
// against the store's own sync counters: no device or journal barrier while a
// PK-less table is loaded and rekeyed, the marker present throughout, and on
// EndBulkLoad every table fenced and back on ordinary barriers before the
// marker is gone.
func TestBulkLoadDefersBarriersUntilEnd(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "bulk.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	d := bulkTestDatabase(t, db)
	if err := d.beginBulkLoad(ctx); err != nil {
		t.Fatalf("beginBulkLoad: %v", err)
	}
	if err := d.beginBulkLoad(ctx); !errors.Is(err, ErrBulkLoadState) {
		t.Fatalf("second beginBulkLoad = %v, want ErrBulkLoadState", err)
	}
	if _, err := os.Stat(path + bulkLoadMarkerSuffix); err != nil {
		t.Fatalf("marker after begin: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	insertBulkRows(t, db, "items", 0, 64)
	pkless := bulkTableTable(t, d, "items")
	if !pkless.SyncsDeferred() {
		t.Fatal("table published during bulk load is not deferred")
	}
	base := bulkBarriers(pkless)
	baseRecords := pkless.Stats().JournalStrictRecords
	insertBulkRows(t, db, "items", 64, 3000)
	if got := bulkBarriers(pkless) - base; got != 0 {
		t.Fatalf("bulk COPY-sized load issued %d barriers", got)
	}
	if got := pkless.Stats().JournalStrictRecords - baseRecords; got != 0 {
		t.Fatalf("bulk COPY-sized load appended %d recovery records", got)
	}
	// A checkpoint inside the load, as cache pressure forces in a large one,
	// writes the rows without a barrier.
	if err := pkless.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := bulkBarriers(pkless) - base; got != 0 {
		t.Fatalf("checkpoint inside the bulk load issued %d barriers", got)
	}
	if pkless.DeferredSyncsSkipped() == 0 {
		t.Fatal("no barrier was deferred")
	}
	if _, err := db.Exec(`ALTER TABLE ONLY items ADD CONSTRAINT items_pkey PRIMARY KEY (id)`); err != nil {
		t.Fatal(err)
	}
	rekeyed := bulkTableTable(t, d, "items")
	if !rekeyed.SyncsDeferred() {
		t.Fatal("rekeyed storage published during bulk load is not deferred")
	}
	if _, err := db.Exec(`CREATE INDEX items_v ON items (v)`); err != nil {
		t.Fatal(err)
	}
	// At every directory fence End issues, each live table must already be
	// fenced; the marker must still exist until the fence before its removal.
	var dirSyncs, markerPresentSyncs int
	d.mu.Lock()
	d.syncDir = func(dir string) error {
		dirSyncs++
		if c := d.tables.get("items").collection; c.SyncsDeferred() || c.ResumeFences() == 0 {
			t.Errorf("directory %s fenced before table items was fenced", dir)
		}
		if _, err := os.Stat(path + bulkLoadMarkerSuffix); err == nil {
			markerPresentSyncs++
		}
		return syncDirectory(dir)
	}
	d.mu.Unlock()
	if err := d.endBulkLoad(ctx); err != nil {
		t.Fatalf("endBulkLoad: %v", err)
	}
	if dirSyncs < 2 || markerPresentSyncs != dirSyncs-1 {
		t.Fatalf("directory fences=%d with marker present=%d, want marker present for all but the last", dirSyncs, markerPresentSyncs)
	}
	if rekeyed.SyncsDeferred() {
		t.Fatal("table still deferred after endBulkLoad")
	}
	if _, err := os.Stat(path + bulkLoadMarkerSuffix); !os.IsNotExist(err) {
		t.Fatalf("marker after end: %v", err)
	}
	if err := d.endBulkLoad(ctx); !errors.Is(err, ErrBulkLoadState) {
		t.Fatalf("second endBulkLoad = %v, want ErrBulkLoadState", err)
	}
	before := bulkBarriers(rekeyed)
	if _, err := db.Exec(`INSERT INTO items (id, v) VALUES (-1, 'after')`); err != nil {
		t.Fatal(err)
	}
	if bulkBarriers(rekeyed) == before {
		t.Fatal("insert after endBulkLoad issued no barrier")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var n int
	if err := reopened.QueryRow(`SELECT COUNT(*) FROM items WHERE v = 'value 2999'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("reopened indexed lookup = %d, %v", n, err)
	}
}

// TestAddPrimaryKeyRejectsDuplicatesWithoutKeySet covers the rekey's
// constant-memory duplicate check (replacement row count against rows copied)
// for row and columnar storage.
func TestAddPrimaryKeyRejectsDuplicatesWithoutKeySet(t *testing.T) {
	for _, using := range []string{"", " USING columnar"} {
		t.Run("storage"+strings.ReplaceAll(using, " ", "_"), func(t *testing.T) {
			db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "dup.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, table := range []string{"dups", "uniq"} {
				if _, err := db.Exec(`CREATE TABLE ` + table + ` (id BIGINT NOT NULL, v TEXT)` + using); err != nil {
					t.Fatal(err)
				}
				insertBulkRows(t, db, table, 0, 500)
			}
			if _, err := db.Exec(`INSERT INTO dups (id, v) VALUES (250, 'dup')`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`ALTER TABLE ONLY dups ADD CONSTRAINT dups_pkey PRIMARY KEY (id)`); !errors.Is(err, ErrDuplicatePrimaryKey) {
				t.Fatalf("ADD PRIMARY KEY over duplicates = %v, want ErrDuplicatePrimaryKey", err)
			}
			var n int
			if err := db.QueryRow(`SELECT COUNT(*) FROM dups`).Scan(&n); err != nil || n != 501 {
				t.Fatalf("rows after refused rekey = %d, %v", n, err)
			}
			if _, err := db.Exec(`ALTER TABLE ONLY uniq ADD CONSTRAINT uniq_pkey PRIMARY KEY (id)`); err != nil {
				t.Fatalf("ADD PRIMARY KEY: %v", err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM uniq`).Scan(&n); err != nil || n != 500 {
				t.Fatalf("rows after rekey = %d, %v", n, err)
			}
			if _, err := db.Exec(`INSERT INTO uniq (id, v) VALUES (7, 'again')`); !errors.Is(err, ErrDuplicatePrimaryKey) {
				t.Fatalf("insert over rekeyed PK = %v, want ErrDuplicatePrimaryKey", err)
			}
		})
	}
}

// TestBulkLoadSpilledTransaction verifies that a transaction spilling past 256
// rows inside BeginBulkLoad/EndBulkLoad skips .txstage sealing and makes every
// row durable on EndBulkLoad.
func TestBulkLoadSpilledTransaction(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "bulk_spill.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	type bulkLoader interface {
		BeginBulkLoad(context.Context) error
		EndBulkLoad(context.Context) error
	}
	if err := sqlConn.Raw(func(dc any) error { return dc.(bulkLoader).BeginBulkLoad(ctx) }); err != nil {
		t.Fatalf("BeginBulkLoad: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, `CREATE TABLE items (id BIGINT NOT NULL, v TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	tx, err := sqlConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO items (id, v) VALUES (?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	const rows = 2000
	for i := range rows {
		if _, err := stmt.ExecContext(ctx, i, fmt.Sprintf("bulk-value-%06d", i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit spilled tx in bulk load: %v", err)
	}
	if _, err := os.Stat(path + stagedCommitSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected no .txstage during bulk load, stat err=%v", err)
	}
	if err := sqlConn.Raw(func(dc any) error { return dc.(bulkLoader).EndBulkLoad(ctx) }); err != nil {
		t.Fatalf("EndBulkLoad: %v", err)
	}
	_ = sqlConn.Close()
	_ = db.Close()

	reopened, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var got int
	if err := reopened.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&got); err != nil || got != rows {
		t.Fatalf("reopened COUNT(*) = %d, err=%v, want %d", got, err, rows)
	}
}
