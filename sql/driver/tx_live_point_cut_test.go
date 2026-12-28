package driver

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
)

func TestLivePointCutSkipsEagerSnapshotFold(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "live_point.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	for _, ddl := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("ddl %q: %v", ddl, err)
		}
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO items (id, grp, val, body) VALUES (?, ?, ?, ?)",
			i, i%10, i*7, fmt.Sprintf("consensus raft doc %d", i%17),
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Unwrap the underlying *database handle to observe PrimaryOverlaySnapshotFolds.
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var folds func() uint64
	if err := sqlConn.Raw(func(dc any) error {
		c := dc.(*conn)
		tbl := c.db.tables.get("items")
		if tbl == nil || tbl.collection == nil {
			return fmt.Errorf("items table missing")
		}
		folds = func() uint64 { return tbl.collection.Stats().PrimaryOverlaySnapshotFolds }
		return nil
	}); err != nil {
		_ = sqlConn.Close()
		t.Fatal(err)
	}
	_ = sqlConn.Close()

	before := folds()
	// 50 single-row READ COMMITTED INSERTs (explicit tx wrapping 1 stmt, mirroring pgwire simpleQuery).
	for i := 201; i <= 250; i++ {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'distributed consensus raft')", i, i%10, i*7),
		); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	afterIns := folds()
	if got := afterIns - before; got != 0 {
		t.Fatalf("50 READ COMMITTED single-row INSERTs triggered %d snapshot folds, want 0", got)
	}

	// 50 single-PK READ COMMITTED prepared UPDATEs.
	for i := 1; i <= 50; i++ {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE items SET val = val + 1 WHERE id = ?", i); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	afterUpd := folds()
	if got := afterUpd - afterIns; got != 0 {
		t.Fatalf("50 READ COMMITTED single-PK UPDATEs triggered %d snapshot folds, want 0", got)
	}

	// Duplicate PK INSERT under livePointCut must still fail closed.
	dupTx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dupTx.ExecContext(ctx, "INSERT INTO items (id, grp, val, body) VALUES (201, 1, 1, 'dup')"); err == nil {
		_ = dupTx.Rollback()
		t.Fatal("expected duplicate PK error under livePointCut")
	}
	_ = dupTx.Rollback()

	// Multi-statement READ COMMITTED tx: INSERT (livePointCut) -> UPDATE same row -> SELECT (real snapshot).
	mixTx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mixTx.ExecContext(ctx, "INSERT INTO items (id, grp, val, body) VALUES (999, 5, 10, 'mix row')"); err != nil {
		_ = mixTx.Rollback()
		t.Fatal(err)
	}
	if _, err := mixTx.ExecContext(ctx, "UPDATE items SET val = val + 32 WHERE id = 999"); err != nil {
		_ = mixTx.Rollback()
		t.Fatal(err)
	}
	var gotVal int64
	if err := mixTx.QueryRowContext(ctx, "SELECT val FROM items WHERE id = 999").Scan(&gotVal); err != nil {
		_ = mixTx.Rollback()
		t.Fatal(err)
	}
	if gotVal != 42 {
		_ = mixTx.Rollback()
		t.Fatalf("got val=%d, want 42", gotVal)
	}
	var count int64
	if err := mixTx.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&count); err != nil {
		_ = mixTx.Rollback()
		t.Fatal(err)
	}
	if count != 251 {
		_ = mixTx.Rollback()
		t.Fatalf("got count=%d, want 251", count)
	}
	if err := mixTx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Single-PK DELETE under livePointCut must succeed and remove row 999 with 0 folds.
	beforeDel := folds()
	delTx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := delTx.ExecContext(ctx, "DELETE FROM items WHERE id = ?", 999); err != nil {
		_ = delTx.Rollback()
		t.Fatal(err)
	}
	afterDelExec := folds()
	if err := delTx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := folds() - beforeDel; got != 0 {
		t.Fatalf("single-PK DELETE triggered %d snapshot folds (exec=%d commit=%d), want 0",
			got, afterDelExec-beforeDel, folds()-afterDelExec)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 250 {
		t.Fatalf("got count=%d after delete, want 250", count)
	}

	// SERIALIZABLE must NEVER take livePointCut (must preserve exact snapshot behavior).
	serTx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := serTx.ExecContext(ctx, "INSERT INTO items (id, grp, val, body) VALUES (1000, 1, 1, 'ser')"); err != nil {
		_ = serTx.Rollback()
		t.Fatal(err)
	}
	if err := serTx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestLivePointCutCompositePKChurnZeroFolds(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "live_point_composite.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	for _, ddl := range []string{
		`CREATE TABLE events (
			tenant_id integer NOT NULL,
			event_id text NOT NULL,
			entity_id text NOT NULL,
			body text NOT NULL,
			body_tsv tsvector NOT NULL,
			reply_count integer NOT NULL DEFAULT 0,
			updated_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, event_id)
		)`,
		`CREATE INDEX idx_events_entity ON events (tenant_id, entity_id, updated_at, event_id)`,
		`CREATE INDEX idx_events_body_tsv ON events USING gin (body_tsv)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("ddl %q: %v", ddl, err)
		}
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf("INSERT INTO events (tenant_id, event_id, entity_id, body, body_tsv, reply_count, updated_at) VALUES (1,'evt-%08d','ent-000020','initial payload %d',to_tsvector('simple','initial payload'),0,%d)", i, i, 1000+i),
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var folds func() uint64
	if err := sqlConn.Raw(func(dc any) error {
		c := dc.(*conn)
		tbl := c.db.tables.get("events")
		if tbl == nil || tbl.collection == nil {
			return fmt.Errorf("events table missing")
		}
		folds = func() uint64 { return tbl.collection.Stats().PrimaryOverlaySnapshotFolds }
		return nil
	}); err != nil {
		_ = sqlConn.Close()
		t.Fatal(err)
	}
	_ = sqlConn.Close()

	before := folds()
	var insertedIDs []string
	nextChurn := 1
	for i := range 100 {
		r := i % 10
		ts := int64(2000 + i)
		rtx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		var execErr error
		switch {
		case r < 4:
			evIdx := 1 + (i % 20)
			execErr = func() error {
				_, e := rtx.ExecContext(ctx, fmt.Sprintf(
					"UPDATE events SET body='updated %d', body_tsv=to_tsvector('simple','updated %d'), reply_count=reply_count+1, updated_at=%d WHERE tenant_id=1 AND event_id='evt-%08d'",
					i, i, ts, evIdx))
				return e
			}()
		case r < 8 || len(insertedIDs) == 0:
			id := fmt.Sprintf("evt-c%07d", nextChurn)
			nextChurn++
			insertedIDs = append(insertedIDs, id)
			execErr = func() error {
				_, e := rtx.ExecContext(ctx, fmt.Sprintf(
					"INSERT INTO events (tenant_id, event_id, entity_id, body, body_tsv, reply_count, updated_at) VALUES (1,'%s','ent-000020','churn %d',to_tsvector('simple','churn %d'),0,%d)",
					id, i, i, ts))
				return e
			}()
		default:
			id := insertedIDs[len(insertedIDs)-1]
			insertedIDs = insertedIDs[:len(insertedIDs)-1]
			execErr = func() error {
				_, e := rtx.ExecContext(ctx, fmt.Sprintf(
					"DELETE FROM events WHERE tenant_id=1 AND event_id='%s'", id))
				return e
			}()
		}
		if execErr != nil {
			_ = rtx.Rollback()
			t.Fatalf("churn op %d: %v", i, execErr)
		}
		if err := rtx.Commit(); err != nil {
			t.Fatalf("commit op %d: %v", i, err)
		}
	}
	if got := folds() - before; got != 0 {
		t.Fatalf("100 composite-PK mixed churn ops triggered %d snapshot folds, want 0", got)
	}

	// Verify exact final row count and updated row visibility.
	wantCount := 200 + len(insertedIDs)
	var gotCount int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&gotCount); err != nil {
		t.Fatal(err)
	}
	if gotCount != int64(wantCount) {
		t.Fatalf("final count=%d, want %d", gotCount, wantCount)
	}
	var gotReplies int64
	if err := db.QueryRowContext(ctx, "SELECT reply_count FROM events WHERE tenant_id=1 AND event_id='evt-00000001'").Scan(&gotReplies); err != nil {
		t.Fatal(err)
	}
	if gotReplies != 5 {
		t.Fatalf("evt-00000001 reply_count=%d, want 5", gotReplies)
	}
}
