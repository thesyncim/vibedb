package driver_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestCompositePrimaryKeyAndConflictTarget(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE members (app_pk INT, channel_cid TEXT, user_id TEXT, role TEXT, PRIMARY KEY (app_pk, channel_cid, user_id))`); err != nil {
		t.Fatalf("CREATE TABLE composite PK: %v", err)
	}
	for _, stmt := range []string{
		`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u1', 'member')`,
		`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u2', 'member')`,
		`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch2', 'u1', 'admin')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("insert %s: %v", stmt, err)
		}
	}

	// Duplicate composite PK must fail.
	if _, err := db.Exec(`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u1', 'dup')`); err == nil {
		t.Fatal("expected duplicate composite PK error, got nil")
	}

	// ON CONFLICT (app_pk, channel_cid, user_id) DO NOTHING must succeed and skip.
	if _, err := db.Exec(`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u1', 'ignored') ON CONFLICT (app_pk, channel_cid, user_id) DO NOTHING`); err != nil {
		t.Fatalf("ON CONFLICT composite DO NOTHING: %v", err)
	}

	// ON CONFLICT (app_pk, channel_cid, user_id) DO UPDATE must update the matching row.
	if _, err := db.Exec(`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u1', 'owner') ON CONFLICT (app_pk, channel_cid, user_id) DO UPDATE SET role = EXCLUDED.role`); err != nil {
		t.Fatalf("ON CONFLICT composite DO UPDATE: %v", err)
	}

	var role string
	if err := db.QueryRow(`SELECT role FROM members WHERE app_pk = 1 AND channel_cid = 'ch1' AND user_id = 'u1'`).Scan(&role); err != nil {
		t.Fatalf("select after upsert: %v", err)
	}
	if role != "owner" {
		t.Fatalf("role = %q, want owner", role)
	}

	// Reopen database and verify composite PK catalog persistence + enforcement.
	db.Close()
	db2, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	var count int
	if err := db2.QueryRow(`SELECT COUNT(*) FROM members`).Scan(&count); err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if count != 3 {
		t.Fatalf("count after reopen = %d, want 3", count)
	}
	if _, err := db2.Exec(`INSERT INTO members (app_pk, channel_cid, user_id, role) VALUES (1, 'ch1', 'u1', 'dup2')`); err == nil {
		t.Fatal("expected duplicate composite PK error after reopen, got nil")
	}
}

func TestCompositePKUpdateDeleteWithSecondaryAndPGFTSIndexes(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "cpk_idx.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	ddls := []string{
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
		`CREATE INDEX idx_ev_entity ON events (tenant_id, entity_id, updated_at)`,
		`CREATE INDEX idx_ev_body_tsv ON events USING gin (body_tsv)`,
		`INSERT INTO events VALUES
			(1, 'e1', 'ent-1', 'hello world', to_tsvector('simple', 'hello world'), 1, 100),
			(1, 'e2', 'ent-1', 'other text', to_tsvector('simple', 'other text'), 2, 200)`,
	}
	for _, q := range ddls {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// Composite-PK UPDATE with arithmetic expression + to_tsvector must update
	// both primary storage and PGFTS / secondary B-tree indexes.
	if _, err := db.Exec(`UPDATE events SET body = 'updated alpha', body_tsv = to_tsvector('simple', 'updated alpha'), reply_count = reply_count + 5, updated_at = 300 WHERE tenant_id = 1 AND event_id = 'e1'`); err != nil {
		t.Fatalf("update e1: %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 1 AND body_tsv @@ to_tsquery('simple', 'alpha')`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("fts alpha count = %d, err = %v (want 1)", count, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 1 AND body_tsv @@ to_tsquery('simple', 'hello')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("fts hello count = %d, err = %v (want 0)", count, err)
	}
	var rc int
	if err := db.QueryRow(`SELECT reply_count FROM events WHERE tenant_id = 1 AND event_id = 'e1'`).Scan(&rc); err != nil || rc != 6 {
		t.Fatalf("reply_count = %d, err = %v (want 6)", rc, err)
	}

	// Composite-PK DELETE must remove row from primary storage and PGFTS index.
	if _, err := db.Exec(`DELETE FROM events WHERE tenant_id = 1 AND event_id = 'e1'`); err != nil {
		t.Fatalf("delete e1: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 1 AND body_tsv @@ to_tsquery('simple', 'alpha')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("post-delete fts alpha count = %d, err = %v (want 0)", count, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 1 AND entity_id = 'ent-1'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("post-delete entity count = %d, err = %v (want 1)", count, err)
	}
}
