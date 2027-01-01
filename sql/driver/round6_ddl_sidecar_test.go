//go:build !noext

package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestRound6RenameTableSidecarsAndExcludeDropColumn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sidecars_rename.vdb")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	mustExec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	mustExec(`CREATE TABLE bookings (
		id INTEGER PRIMARY KEY,
		room INTEGER NOT NULL,
		period DATERANGE NOT NULL,
		note TEXT,
		EXCLUDE USING gist (room WITH =, period WITH &&)
	)`)
	mustExec(`CREATE INDEX idx_bookings_note_trgm ON bookings USING gin (note gin_trgm_ops)`)
	mustExec(`INSERT INTO bookings (id, room, period, note) VALUES (1, 101, '[2026-01-01,2026-01-10)', 'quiet corner')`)

	// Dropping a column referenced by EXCLUDE must fail with ErrDependentObjects.
	if _, err := db.Exec(`ALTER TABLE bookings DROP COLUMN period`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("drop EXCLUDE range col err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.Exec(`ALTER TABLE bookings DROP COLUMN room`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("drop EXCLUDE partition col err = %v, want ErrDependentObjects", err)
	}

	// Autocommit RENAME TO must preserve EXCLUDE and gin_trgm_ops sidecars.
	mustExec(`ALTER TABLE bookings RENAME TO reservations`)
	if _, err := db.Exec(`INSERT INTO reservations (id, room, period, note) VALUES (2, 101, '[2026-01-05,2026-01-15)', 'overlap')`); err == nil {
		t.Fatalf("expected EXCLUDE violation after autocommit RENAME TO")
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM reservations WHERE note ILIKE '%quiet%'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("trgm ILIKE after autocommit RENAME TO = (%d, %v), want 1", cnt, err)
	}

	// Close + reopen must retain sidecars under new table name.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	if _, err := db.Exec(`INSERT INTO reservations (id, room, period, note) VALUES (3, 101, '[2026-01-05,2026-01-15)', 'overlap2')`); err == nil {
		t.Fatalf("expected EXCLUDE violation after reopen")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM reservations WHERE note ILIKE '%corner%'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("trgm ILIKE after reopen = (%d, %v), want 1", cnt, err)
	}

	// ALTER COLUMN TYPE ... USING on a trgm-indexed column must rebuild the sidecar.
	mustExec(`ALTER TABLE reservations ALTER COLUMN note TYPE TEXT USING (note || '_updated')`)
	if err := db.QueryRow(`SELECT COUNT(*) FROM reservations WHERE note ILIKE '%updated%'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("trgm ILIKE after TYPE USING = (%d, %v), want 1", cnt, err)
	}

	// Transactional RENAME TO must preserve EXCLUDE and trgm sidecars.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`ALTER TABLE reservations RENAME TO bookings_final`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx RENAME TO: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx commit: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bookings_final (id, room, period, note) VALUES (4, 101, '[2026-01-05,2026-01-15)', 'overlap3')`); err == nil {
		t.Fatalf("expected EXCLUDE violation after tx RENAME TO")
	}

	// DROP COLUMN on trgm-indexed column must drop the sidecar so re-adding works cleanly across reopen.
	mustExec(`ALTER TABLE bookings_final DROP COLUMN note`)
	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var trgmStillThere bool
	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		trgmStillThere = c.db.trgmIdx != nil && c.db.trgmIdx.lookup("bookings_final", "/note") != nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = rawConn.Close()
	if trgmStillThere {
		t.Fatalf("expected trgm sidecar dropped when column note was dropped")
	}
	mustExec(`ALTER TABLE bookings_final ADD COLUMN note TEXT`)
	mustExec(`INSERT INTO bookings_final (id, room, period, note) VALUES (5, 102, '[2026-02-01,2026-02-05)', 'fresh')`)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	if _, err := db.Exec(`INSERT INTO bookings_final (id, room, period, note) VALUES (6, 101, '[2026-01-05,2026-01-15)', 'overlap4')`); err == nil {
		t.Fatalf("expected EXCLUDE violation after tx RENAME + reopen")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM bookings_final WHERE note = 'fresh'`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("SELECT re-added column after reopen = (%d, %v), want 1", cnt, err)
	}
}
