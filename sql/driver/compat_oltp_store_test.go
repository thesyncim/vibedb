package driver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

var compatOLTPDDLStatements = []string{
	`CREATE TABLE IF NOT EXISTS workspaces (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE TABLE IF NOT EXISTS users (
		id TEXT PRIMARY KEY,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		email TEXT NOT NULL,
		role TEXT NOT NULL DEFAULT 'member' CHECK (role IN ('owner', 'admin', 'member')),
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_users_workspace ON users (workspace_id)`,
	`CREATE TABLE IF NOT EXISTS user_sessions (
		id TEXT PRIMARY KEY,
		user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_user_sessions_user ON user_sessions (user_id)`,
	`CREATE TABLE IF NOT EXISTS projects (
		id TEXT PRIMARY KEY,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		title TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'archived')),
		meta JSONB NOT NULL DEFAULT '{}'::jsonb,
		summary JSONB NOT NULL DEFAULT '{}'::jsonb,
		timeline JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_projects_workspace_created ON projects (workspace_id, created_at)`,
	`CREATE TABLE IF NOT EXISTS project_items (
		id TEXT PRIMARY KEY,
		project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
		kind TEXT NOT NULL,
		title TEXT NOT NULL,
		meta JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_project_items_project ON project_items (project_id)`,
	`CREATE TABLE IF NOT EXISTS project_documents (
		id BIGSERIAL PRIMARY KEY,
		project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
		filename TEXT NOT NULL,
		meta JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_project_documents_project ON project_documents (project_id)`,
	`CREATE TABLE IF NOT EXISTS shared_items (
		id TEXT PRIMARY KEY,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		payload JSONB NOT NULL DEFAULT '{}'::jsonb,
		config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
		refs_json JSONB NOT NULL DEFAULT '[]'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_shared_items_workspace_created ON shared_items (workspace_id, created_at)`,
	`CREATE TABLE IF NOT EXISTS subscriptions (
		id TEXT PRIMARY KEY,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		item_key TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'archived')),
		meta JSONB NOT NULL DEFAULT '{}'::jsonb,
		last_checked_at TIMESTAMPTZ NOT NULL DEFAULT TO_TIMESTAMP(0),
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_subscriptions_workspace ON subscriptions (workspace_id)`,
	`CREATE TABLE IF NOT EXISTS feedback_entries (
		id BIGSERIAL PRIMARY KEY,
		workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
		user_id TEXT NOT NULL,
		rating INTEGER NOT NULL CHECK (rating IN (-1, 0, 1)),
		category TEXT NOT NULL DEFAULT '',
		comment TEXT NOT NULL DEFAULT '',
		meta JSONB NOT NULL DEFAULT '{}'::jsonb,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS idx_feedback_workspace ON feedback_entries (workspace_id)`,
	`CREATE TABLE IF NOT EXISTS sync_leases (
		name TEXT PRIMARY KEY,
		owner_id TEXT NOT NULL DEFAULT '',
		fencing_token BIGINT NOT NULL DEFAULT 0,
		acquired_at TIMESTAMPTZ NOT NULL DEFAULT TO_TIMESTAMP(0),
		expires_at TIMESTAMPTZ NOT NULL DEFAULT TO_TIMESTAMP(0),
		last_state TEXT NOT NULL DEFAULT 'idle' CHECK (last_state IN ('idle', 'running', 'completed', 'failed')),
		last_error TEXT NOT NULL DEFAULT '',
		change_log JSONB NOT NULL DEFAULT '[]'::jsonb,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE TABLE IF NOT EXISTS sync_state (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL DEFAULT '',
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE TABLE IF NOT EXISTS sync_runs (
		id BIGSERIAL PRIMARY KEY,
		lease_name TEXT NOT NULL REFERENCES sync_leases(name) ON DELETE CASCADE,
		status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed')),
		summary JSONB NOT NULL DEFAULT '{}'::jsonb,
		started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		finished_at TIMESTAMPTZ
	)`,
	`CREATE INDEX IF NOT EXISTS idx_sync_runs_lease ON sync_runs (lease_name)`,
}

func openCompatOLTPDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "oltp_compat.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open(vibedb): %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	applyCompatOLTPSchema(t, db)
	return db, dbPath
}

func applyCompatOLTPSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	for i, stmt := range compatOLTPDDLStatements {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("DDL[%d] failed: %v\nSQL: %s", i, err, stmt)
		}
	}
}

func TestCompatOLTPSchemaBootstrapDefaultsAndConstraints(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	// Schema DDL must be idempotent when re-executed.
	applyCompatOLTPSchema(t, db)

	// Verify defaults: TIMESTAMPTZ DEFAULT NOW(), TO_TIMESTAMP(0), JSONB defaults, BIGSERIAL.
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-1", "Alpha Workspace"); err != nil {
		t.Fatalf("insert workspace: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title) VALUES ($1, $2, $3)`, "proj-1", "ws-1", "Core Initiative"); err != nil {
		t.Fatalf("insert project: %v", err)
	}
	var status, metaRaw, summaryRaw, timelineRaw string
	var createdAt time.Time
	if err := db.QueryRow(`SELECT status, meta, summary, timeline, created_at FROM projects WHERE id = $1`, "proj-1").
		Scan(&status, &metaRaw, &summaryRaw, &timelineRaw, &createdAt); err != nil {
		t.Fatalf("select project defaults: %v", err)
	}
	if status != "active" {
		t.Fatalf("default status = %q, want active", status)
	}
	if metaRaw != "{}" || summaryRaw != "{}" || timelineRaw != "[]" {
		t.Fatalf("jsonb defaults = (%q, %q, %q), want ({}, {}, [])", metaRaw, summaryRaw, timelineRaw)
	}
	if time.Since(createdAt).Abs() > time.Minute {
		t.Fatalf("default NOW() timestamp out of range: %v", createdAt)
	}
	// TIMESTAMPTZ must also scan cleanly into string for callers expecting RFC3339 text.
	var createdStr string
	if err := db.QueryRow(`SELECT created_at FROM projects WHERE id = $1`, "proj-1").Scan(&createdStr); err != nil {
		t.Fatalf("scan created_at as string: %v", err)
	}
	if _, err := time.Parse(time.RFC3339Nano, createdStr); err != nil {
		t.Fatalf("created_at string %q not RFC3339Nano: %v", createdStr, err)
	}

	// Verify TO_TIMESTAMP(0) default on subscriptions.last_checked_at and standalone TO_TIMESTAMP cases.
	if _, err := db.Exec(`INSERT INTO subscriptions (id, workspace_id, item_key) VALUES ($1, $2, $3)`, "sub-1", "ws-1", "acct-42"); err != nil {
		t.Fatalf("insert subscription: %v", err)
	}
	var checkedAt time.Time
	if err := db.QueryRow(`SELECT last_checked_at FROM subscriptions WHERE id = $1`, "sub-1").Scan(&checkedAt); err != nil {
		t.Fatalf("select subscription last_checked_at: %v", err)
	}
	if !checkedAt.Equal(time.Unix(0, 0).UTC()) {
		t.Fatalf("TO_TIMESTAMP(0) default = %v, want unix epoch 0", checkedAt)
	}
	for _, tc := range []struct {
		expr string
		want time.Time
	}{
		{`TO_TIMESTAMP(0)`, time.Unix(0, 0).UTC()},
		{`TO_TIMESTAMP(1700000000.25)`, time.Date(2023, 11, 14, 22, 13, 20, 250000000, time.UTC)},
		{`TO_TIMESTAMP(-0.5)`, time.Date(1969, 12, 31, 23, 59, 59, 500000000, time.UTC)},
	} {
		var got time.Time
		if err := db.QueryRow(`SELECT ` + tc.expr).Scan(&got); err != nil {
			t.Fatalf("SELECT %s into time.Time: %v", tc.expr, err)
		}
		if !got.Equal(tc.want) {
			t.Fatalf("SELECT %s = %v, want %v", tc.expr, got, tc.want)
		}
	}
	var nullTS sql.NullTime
	if err := db.QueryRow(`SELECT TO_TIMESTAMP(NULL)`).Scan(&nullTS); err != nil || nullTS.Valid {
		t.Fatalf("SELECT TO_TIMESTAMP(NULL) = (%+v, %v), want NULL", nullTS, err)
	}

	// Verify BIGSERIAL auto-increments across inserts with RETURNING id.
	var docID1, docID2 int64
	if err := db.QueryRow(`INSERT INTO project_documents (project_id, filename) VALUES ($1, $2) RETURNING id`, "proj-1", "spec.pdf").Scan(&docID1); err != nil {
		t.Fatalf("insert project_documents 1: %v", err)
	}
	if err := db.QueryRow(`INSERT INTO project_documents (project_id, filename) VALUES ($1, $2) RETURNING id`, "proj-1", "notes.md").Scan(&docID2); err != nil {
		t.Fatalf("insert project_documents 2: %v", err)
	}
	if docID1 < 1 || docID2 <= docID1 {
		t.Fatalf("BIGSERIAL ids = (%d, %d), want strictly increasing >= 1", docID1, docID2)
	}

	// Verify nullable TIMESTAMPTZ via sql.NullTime on sync_runs.
	if _, err := db.Exec(`INSERT INTO sync_leases (name) VALUES ($1)`, "run-lease"); err != nil {
		t.Fatalf("insert sync_lease: %v", err)
	}
	var runID int64
	if err := db.QueryRow(`INSERT INTO sync_runs (lease_name, status) VALUES ($1, 'running') RETURNING id`, "run-lease").Scan(&runID); err != nil {
		t.Fatalf("insert sync_run: %v", err)
	}
	var finishedAt sql.NullTime
	if err := db.QueryRow(`SELECT finished_at FROM sync_runs WHERE id = $1`, runID).Scan(&finishedAt); err != nil || finishedAt.Valid {
		t.Fatalf("running sync_run finished_at = (%+v, %v), want NULL", finishedAt, err)
	}
	doneAt := time.Date(2026, 6, 16, 8, 0, 0, 0, time.UTC)
	if _, err := db.Exec(`UPDATE sync_runs SET status = 'completed', finished_at = $2, summary = $3::jsonb WHERE id = $1`, runID, doneAt, `{"processed":42}`); err != nil {
		t.Fatalf("complete sync_run: %v", err)
	}
	if err := db.QueryRow(`SELECT finished_at FROM sync_runs WHERE id = $1`, runID).Scan(&finishedAt); err != nil || !finishedAt.Valid || !finishedAt.Time.Equal(doneAt) {
		t.Fatalf("completed sync_run finished_at = (%+v, %v), want %v", finishedAt, err, doneAt)
	}

	// Verify CHECK constraints reject invalid values.
	if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title, status) VALUES ($1, $2, $3, $4)`, "proj-bad", "ws-1", "Bad", "invalid_status"); err == nil {
		t.Fatalf("expected CHECK constraint error for invalid project status")
	}
	if _, err := db.Exec(`INSERT INTO feedback_entries (workspace_id, user_id, rating) VALUES ($1, $2, $3)`, "ws-1", "u-1", 5); err == nil {
		t.Fatalf("expected CHECK constraint error for invalid feedback rating")
	}
	if _, err := db.Exec(`INSERT INTO feedback_entries (workspace_id, user_id, rating, comment) VALUES ($1, $2, $3, $4)`, "ws-1", "u-1", 1, "helpful"); err != nil {
		t.Fatalf("valid feedback insert failed: %v", err)
	}
}

func TestCompatOLTPTenantScopedInsertSelectCrossTenantIsolation(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, []any{"ws-owner", "Owner WS"}},
		{`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, []any{"ws-other", "Other WS"}},
		{`INSERT INTO projects (id, workspace_id, title) VALUES ($1, $2, $3)`, []any{"proj-owner", "ws-owner", "Owner Project"}},
	} {
		if _, err := db.Exec(q.sql, q.args...); err != nil {
			t.Fatalf("seed %q: %v", q.sql, err)
		}
	}

	const scopedInsert = `
		INSERT INTO project_items (id, project_id, kind, title, meta, created_at)
		SELECT $1, p.id, $3, $4, $5::jsonb, $6
		FROM projects p
		WHERE p.id = $2 AND p.workspace_id = $7
	`

	ts := time.Date(2026, 6, 15, 12, 30, 0, 0, time.UTC)

	// Cross-tenant attempt MUST affect 0 rows (cross-tenant isolation enforced).
	resCross, err := db.Exec(scopedInsert, "item-cross", "proj-owner", "note", "Injected", `{"source":"external"}`, ts, "ws-other")
	if err != nil {
		t.Fatalf("cross-tenant INSERT..SELECT: %v", err)
	}
	if n, err := resCross.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("cross-tenant RowsAffected = %d (err=%v), want 0", n, err)
	}

	// Owner workspace attempt MUST affect 1 row.
	resOwner, err := db.Exec(scopedInsert, "item-1", "proj-owner", "note", "Valid Note", `{"priority":2,"tags":["urgent","q2"]}`, ts, "ws-owner")
	if err != nil {
		t.Fatalf("owner INSERT..SELECT: %v", err)
	}
	if n, err := resOwner.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("owner RowsAffected = %d (err=%v), want 1", n, err)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM project_items`).Scan(&count); err != nil {
		t.Fatalf("count project_items: %v", err)
	}
	if count != 1 {
		t.Fatalf("project_items count = %d, want 1", count)
	}

	var gotKind, gotTitle, gotMeta string
	var gotCreated time.Time
	if err := db.QueryRow(`SELECT kind, title, meta, created_at FROM project_items WHERE id = $1`, "item-1").
		Scan(&gotKind, &gotTitle, &gotMeta, &gotCreated); err != nil {
		t.Fatalf("read inserted project_item: %v", err)
	}
	if gotKind != "note" || gotTitle != "Valid Note" {
		t.Fatalf("item = (%q, %q), want (note, Valid Note)", gotKind, gotTitle)
	}
	var metaObj map[string]any
	if err := json.Unmarshal([]byte(gotMeta), &metaObj); err != nil {
		t.Fatalf("unmarshal item meta %q: %v", gotMeta, err)
	}
	if metaObj["priority"] != float64(2) {
		t.Fatalf("item meta priority = %v, want 2", metaObj["priority"])
	}
	if !gotCreated.Equal(ts) {
		t.Fatalf("item created_at = %v, want %v", gotCreated, ts)
	}
}

func TestCompatOLTPForeignKeyOnDeleteCascadeAndUpsertFKValidation(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// Seed two workspaces, each with users, sessions, projects, items, documents.
	for _, ws := range []string{"ws-a", "ws-b"} {
		if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, ws, "Name "+ws); err != nil {
			t.Fatalf("insert workspace %s: %v", ws, err)
		}
		userID := "user-" + ws
		if _, err := db.Exec(`INSERT INTO users (id, workspace_id, email, role) VALUES ($1, $2, $3, $4)`, userID, ws, userID+"@example.com", "owner"); err != nil {
			t.Fatalf("insert user %s: %v", userID, err)
		}
		sessID := "sess-" + ws
		if _, err := db.Exec(`INSERT INTO user_sessions (id, user_id, workspace_id, expires_at) VALUES ($1, $2, $3, NOW() + INTERVAL '1 hour')`, sessID, userID, ws); err != nil {
			t.Fatalf("insert session %s: %v", sessID, err)
		}
		for _, suffix := range []string{"p1", "p2"} {
			projID := ws + "-" + suffix
			if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title) VALUES ($1, $2, $3)`, projID, ws, "Title "+projID); err != nil {
				t.Fatalf("insert project %s: %v", projID, err)
			}
			if _, err := db.Exec(`INSERT INTO project_items (id, project_id, kind, title) VALUES ($1, $2, 'task', 'item')`, projID+"-item", projID); err != nil {
				t.Fatalf("insert project_item %s: %v", projID, err)
			}
			if _, err := db.Exec(`INSERT INTO project_documents (project_id, filename) VALUES ($1, $2)`, projID, projID+".txt"); err != nil {
				t.Fatalf("insert project_document %s: %v", projID, err)
			}
		}
	}

	// Regression (P0): INSERT ... SELECT ... ON CONFLICT DO UPDATE into a table
	// that BOTH references a parent (workspaces) AND is referenced by child tables
	// (project_items, project_documents) MUST still enforce outgoing foreign keys.
	_, err := db.Exec(`
		INSERT INTO projects (id, workspace_id, title)
		SELECT 'p-orphan', 'ws-missing', 'Should Fail'
		ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title
	`)
	if !errors.Is(err, vdbdriver.ErrForeignKeyViolation) {
		t.Fatalf("autocommit INSERT..SELECT..ON CONFLICT with missing parent err = %v, want ErrForeignKeyViolation", err)
	}

	// Mixed batch (existing valid conflict + brand-new row with missing parent) must fail atomically.
	_, err = db.Exec(`
		INSERT INTO projects (id, workspace_id, title)
		SELECT 'ws-a-p1', 'ws-a', 'Should Roll Back'
		UNION ALL
		SELECT 'p-orphan-2', 'ws-missing', 'Orphan'
		ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title
	`)
	if !errors.Is(err, vdbdriver.ErrForeignKeyViolation) {
		t.Fatalf("mixed batch INSERT..SELECT..ON CONFLICT missing parent err = %v, want ErrForeignKeyViolation", err)
	}
	var unchangedTitle string
	if err := db.QueryRow(`SELECT title FROM projects WHERE id = $1`, "ws-a-p1").Scan(&unchangedTitle); err != nil || unchangedTitle != "Title ws-a-p1" {
		t.Fatalf("ws-a-p1 title after failed FK upsert = %q (err=%v), want Title ws-a-p1", unchangedTitle, err)
	}

	// Same outgoing FK enforcement inside an explicit transaction.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx FK upsert: %v", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO projects (id, workspace_id, title)
		SELECT 'p-orphan-tx', 'ws-missing', 'Should Fail TX'
		ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title
	`)
	_ = tx.Rollback()
	if !errors.Is(err, vdbdriver.ErrForeignKeyViolation) {
		t.Fatalf("tx INSERT..SELECT..ON CONFLICT with missing parent err = %v, want ErrForeignKeyViolation", err)
	}

	countTable := func(table string) int {
		t.Helper()
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}

	// Deleting one project cascades to its project_items and project_documents only.
	if _, err := db.Exec(`DELETE FROM projects WHERE id = $1 AND workspace_id = $2`, "ws-a-p1", "ws-a"); err != nil {
		t.Fatalf("delete project ws-a-p1: %v", err)
	}
	if got := countTable("projects"); got != 3 {
		t.Fatalf("projects count after single project delete = %d, want 3", got)
	}
	if got := countTable("project_items"); got != 3 {
		t.Fatalf("project_items count after single project delete = %d, want 3", got)
	}
	if got := countTable("project_documents"); got != 3 {
		t.Fatalf("project_documents count after single project delete = %d, want 3", got)
	}

	// Deleting workspace ws-a cascades to users, user_sessions, remaining projects, items, documents.
	if _, err := db.Exec(`DELETE FROM workspaces WHERE id = $1`, "ws-a"); err != nil {
		t.Fatalf("delete workspace ws-a: %v", err)
	}
	for table, want := range map[string]int{
		"workspaces":        1,
		"users":             1,
		"user_sessions":     1,
		"projects":          2,
		"project_items":     2,
		"project_documents": 2,
	} {
		if got := countTable(table); got != want {
			t.Fatalf("after workspace cascade, %s count = %d, want %d", table, got, want)
		}
	}

	// Deleting sync_leases cascades to sync_runs.
	if _, err := db.Exec(`INSERT INTO sync_leases (name) VALUES ($1)`, "lease-cascade"); err != nil {
		t.Fatalf("insert sync_lease: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sync_runs (lease_name, status) VALUES ($1, 'completed')`, "lease-cascade"); err != nil {
		t.Fatalf("insert sync_run: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM sync_leases WHERE name = $1`, "lease-cascade"); err != nil {
		t.Fatalf("delete sync_lease: %v", err)
	}
	if got := countTable("sync_runs"); got != 0 {
		t.Fatalf("sync_runs count after lease cascade = %d, want 0", got)
	}
}

func TestCompatOLTPOnConflictUpsertsAndFencedSyncLeases(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	const acquireLeaseSQL = `
		INSERT INTO sync_leases (name, owner_id, fencing_token, acquired_at, expires_at, last_state, last_error, change_log, updated_at)
		VALUES ($1, $2, 1, NOW(), NOW() + ($3::bigint * INTERVAL '1 millisecond'), 'running', '', '[]'::jsonb, NOW())
		ON CONFLICT (name) DO UPDATE
		SET owner_id = EXCLUDED.owner_id,
		    fencing_token = sync_leases.fencing_token + 1,
		    acquired_at = NOW(),
		    expires_at = NOW() + ($3::bigint * INTERVAL '1 millisecond'),
		    last_state = 'running',
		    last_error = '',
		    change_log = '[]'::jsonb,
		    updated_at = NOW()
		WHERE sync_leases.owner_id = '' OR sync_leases.expires_at <= NOW()
		RETURNING name, owner_id, fencing_token, acquired_at, expires_at
	`

	// Prepare once and reuse across multiple acquisitions (exercises repeated $3 param mapping).
	acquireStmt, err := db.Prepare(acquireLeaseSQL)
	if err != nil {
		t.Fatalf("prepare acquireLeaseSQL: %v", err)
	}
	defer acquireStmt.Close()

	// 1. Initial acquire -> fencing_token = 1.
	var name, owner string
	var token int64
	var acqAt, expAt time.Time
	if err := acquireStmt.QueryRow("primary-sync", "worker-a", int64(60000)).
		Scan(&name, &owner, &token, &acqAt, &expAt); err != nil {
		t.Fatalf("initial lease acquire: %v", err)
	}
	if name != "primary-sync" || owner != "worker-a" || token != 1 {
		t.Fatalf("initial lease = (%q, %q, %d), want (primary-sync, worker-a, 1)", name, owner, token)
	}
	if !expAt.After(acqAt.Add(30 * time.Second)) {
		t.Fatalf("lease expires_at (%v) not ~60s after acquired_at (%v)", expAt, acqAt)
	}

	// 2. Contended acquire while active -> sql.ErrNoRows, token stays 1.
	err = acquireStmt.QueryRow("primary-sync", "worker-b", int64(60000)).
		Scan(&name, &owner, &token, &acqAt, &expAt)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("contended lease acquire err = %v, want sql.ErrNoRows", err)
	}

	// 3. Release lease (owner_id = '', expires_at = TO_TIMESTAMP(0)).
	res, err := db.Exec(`
		UPDATE sync_leases
		SET owner_id = '', expires_at = TO_TIMESTAMP(0), last_state = 'completed', updated_at = NOW()
		WHERE name = $1 AND owner_id = $2 AND fencing_token = $3
	`, "primary-sync", "worker-a", int64(1))
	if err != nil {
		t.Fatalf("release lease: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("release lease RowsAffected = %d, want 1", n)
	}

	// 4. Re-acquire after release -> fencing_token increments to 2.
	if err := acquireStmt.QueryRow("primary-sync", "worker-b", int64(60000)).
		Scan(&name, &owner, &token, &acqAt, &expAt); err != nil {
		t.Fatalf("re-acquire after release: %v", err)
	}
	if owner != "worker-b" || token != 2 {
		t.Fatalf("re-acquired lease = (%q, %d), want (worker-b, 2)", owner, token)
	}

	// 5. Force expiry while owner_id is non-empty -> takeover allowed via expires_at <= NOW().
	if _, err := db.Exec(`UPDATE sync_leases SET expires_at = TO_TIMESTAMP(0) WHERE name = $1`, "primary-sync"); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if err := acquireStmt.QueryRow("primary-sync", "worker-c", int64(60000)).
		Scan(&name, &owner, &token, &acqAt, &expAt); err != nil {
		t.Fatalf("takeover after expiry: %v", err)
	}
	if owner != "worker-c" || token != 3 {
		t.Fatalf("taken-over lease = (%q, %d), want (worker-c, 3)", owner, token)
	}

	// 6. Interval arithmetic precision, month-end clamping, static typing gate, and division by zero.
	var scaledTS time.Time
	if err := db.QueryRow(`SELECT INTERVAL '1500 milliseconds' * 2 + TIMESTAMP '2026-01-01T00:00:00Z'`).Scan(&scaledTS); err != nil {
		t.Fatalf("INTERVAL * n + TIMESTAMP: %v", err)
	}
	if !scaledTS.Equal(time.Date(2026, 1, 1, 0, 0, 3, 0, time.UTC)) {
		t.Fatalf("INTERVAL * n + TIMESTAMP = %v, want 2026-01-01T00:00:03Z", scaledTS)
	}
	if err := db.QueryRow(`SELECT TIMESTAMP '2026-01-01T00:00:10Z' + (INTERVAL '10 seconds' / 2)`).Scan(&scaledTS); err != nil {
		t.Fatalf("TIMESTAMP + INTERVAL / 2: %v", err)
	}
	if !scaledTS.Equal(time.Date(2026, 1, 1, 0, 0, 15, 0, time.UTC)) {
		t.Fatalf("TIMESTAMP + INTERVAL / 2 = %v, want 2026-01-01T00:00:15Z", scaledTS)
	}
	// Exact division: INTERVAL '49 days' / 49 MUST be exactly 1 day (no 1/49 drift).
	var exactInterval string
	if err := db.QueryRow(`SELECT INTERVAL '49 days' / 49`).Scan(&exactInterval); err != nil {
		t.Fatalf("INTERVAL '49 days' / 49: %v", err)
	}
	if exactInterval != "1 days" {
		t.Fatalf("INTERVAL '49 days' / 49 = %q, want %q", exactInterval, "1 days")
	}
	if err := db.QueryRow(`SELECT TIMESTAMP '2026-01-01T00:00:00Z' + (INTERVAL '49 days' / 49)`).Scan(&scaledTS); err != nil {
		t.Fatalf("TIMESTAMP + INTERVAL '49 days' / 49: %v", err)
	}
	if !scaledTS.Equal(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("TIMESTAMP + (49 days / 49) = %v, want 2026-01-02T00:00:00Z", scaledTS)
	}
	// Microsecond rounding (no fractional microseconds like 333333.333 microseconds).
	var thirdSec string
	if err := db.QueryRow(`SELECT INTERVAL '1 second' / 3`).Scan(&thirdSec); err != nil {
		t.Fatalf("INTERVAL '1 second' / 3: %v", err)
	}
	if thirdSec != "333333 microseconds" {
		t.Fatalf("INTERVAL '1 second' / 3 = %q, want %q", thirdSec, "333333 microseconds")
	}
	if err := db.QueryRow(`SELECT TIMESTAMP '2026-01-01T00:00:00Z' + (INTERVAL '1 second' / 3)`).Scan(&scaledTS); err != nil {
		t.Fatalf("TIMESTAMP + INTERVAL '1 second' / 3: %v", err)
	}
	if !scaledTS.Equal(time.Date(2026, 1, 1, 0, 0, 0, 333333000, time.UTC)) {
		t.Fatalf("TIMESTAMP + (1s / 3) = %v, want 2026-01-01T00:00:00.333333Z", scaledTS)
	}
	// PostgreSQL month-end clamping in both ts ± interval and interval + ts.
	for _, tc := range []struct {
		expr string
		want time.Time
	}{
		{`TIMESTAMP '2025-01-31T00:00:00Z' + INTERVAL '1 month'`, time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC)},
		{`INTERVAL '1 month' + TIMESTAMP '2025-01-31T00:00:00Z'`, time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC)},
		{`TIMESTAMP '2024-01-31T00:00:00Z' + INTERVAL '1 month'`, time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC)},
		{`TIMESTAMP '2025-03-31T00:00:00Z' - INTERVAL '1 month'`, time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC)},
		{`TIMESTAMP '2025-01-31T00:00:00Z' + INTERVAL '-1 month'`, time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC)},
	} {
		var got time.Time
		if err := db.QueryRow(`SELECT ` + tc.expr).Scan(&got); err != nil {
			t.Fatalf("SELECT %s: %v", tc.expr, err)
		}
		if !got.Equal(tc.want) {
			t.Fatalf("SELECT %s = %v, want %v", tc.expr, got, tc.want)
		}
	}
	// Interval scaling requires static INTERVAL evidence (arbitrary text * number MUST fail).
	for _, badExpr := range []string{`'1 day' * 2`, `2 * '1 day'`, `'1 day' / 2`} {
		var out string
		err := db.QueryRow(`SELECT ` + badExpr).Scan(&out)
		var typeErr *query.ScalarTypeError
		if !errors.As(err, &typeErr) {
			t.Fatalf("SELECT %s err = %v, want *query.ScalarTypeError", badExpr, err)
		}
	}
	// Division by zero MUST raise *query.ScalarDivisionByZeroError via QueryRow.
	var divOut string
	divErr := db.QueryRow(`SELECT INTERVAL '1 second' / 0`).Scan(&divOut)
	var divZeroErr *query.ScalarDivisionByZeroError
	if !errors.As(divErr, &divZeroErr) {
		t.Fatalf("SELECT INTERVAL '1 second' / 0 err = %v, want *query.ScalarDivisionByZeroError", divErr)
	}

	// 7. ON CONFLICT (id) DO NOTHING.
	res1, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, "ws-idem", "First Name")
	if err != nil {
		t.Fatalf("ON CONFLICT DO NOTHING first: %v", err)
	}
	if n, _ := res1.RowsAffected(); n != 1 {
		t.Fatalf("first DO NOTHING RowsAffected = %d, want 1", n)
	}
	res2, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, "ws-idem", "Second Name")
	if err != nil {
		t.Fatalf("ON CONFLICT DO NOTHING duplicate: %v", err)
	}
	if n, _ := res2.RowsAffected(); n != 0 {
		t.Fatalf("duplicate DO NOTHING RowsAffected = %d, want 0", n)
	}
	var wsName string
	if err := db.QueryRow(`SELECT name FROM workspaces WHERE id = $1`, "ws-idem").Scan(&wsName); err != nil || wsName != "First Name" {
		t.Fatalf("ws-idem name = %q (err=%v), want First Name", wsName, err)
	}

	// 8. ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW().
	const upsertStateSQL = `
		INSERT INTO sync_state (key, value, updated_at)
		VALUES ($1, $2, NOW())
		ON CONFLICT (key) DO UPDATE
		SET value = EXCLUDED.value, updated_at = NOW()
	`
	if _, err := db.Exec(upsertStateSQL, "cursor", "v1"); err != nil {
		t.Fatalf("upsert sync_state v1: %v", err)
	}
	if _, err := db.Exec(upsertStateSQL, "cursor", "v2"); err != nil {
		t.Fatalf("upsert sync_state v2: %v", err)
	}
	var stateVal string
	if err := db.QueryRow(`SELECT value FROM sync_state WHERE key = $1`, "cursor").Scan(&stateVal); err != nil || stateVal != "v2" {
		t.Fatalf("sync_state cursor = %q (err=%v), want v2", stateVal, err)
	}
}

func TestCompatOLTPTransactionalFencedWriteInsertSelectWhereExistsOnConflict(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// Acquire active lease with token = 1.
	if _, err := db.Exec(`
		INSERT INTO sync_leases (name, owner_id, fencing_token, acquired_at, expires_at, last_state, updated_at)
		VALUES ($1, $2, 1, NOW(), NOW() + ($3::bigint * INTERVAL '1 millisecond'), 'running', NOW())
	`, "cursor-sync", "worker-1", int64(60000)); err != nil {
		t.Fatalf("seed lease: %v", err)
	}

	const fencedWriteSQL = `
		INSERT INTO sync_state (key, value, updated_at)
		SELECT $1, $2, NOW()
		WHERE EXISTS (
			SELECT 1 FROM sync_leases
			WHERE name = $3 AND fencing_token = $4 AND owner_id <> '' AND expires_at > NOW()
		)
		ON CONFLICT (key) DO UPDATE
		SET value = EXCLUDED.value, updated_at = NOW()
	`

	// 1. Autocommit: active token inserts 1 row.
	res, err := db.Exec(fencedWriteSQL, "watermark", "seq-100", "cursor-sync", int64(1))
	if err != nil {
		t.Fatalf("fenced write insert: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("fenced write insert RowsAffected = %d (err=%v), want 1", n, err)
	}

	// 2. Autocommit: active token updates existing key via ON CONFLICT DO UPDATE (1 row).
	res, err = db.Exec(fencedWriteSQL, "watermark", "seq-200", "cursor-sync", int64(1))
	if err != nil {
		t.Fatalf("fenced write update: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("fenced write update RowsAffected = %d (err=%v), want 1", n, err)
	}

	// 3. Autocommit: stale token writes 0 rows and leaves value intact.
	res, err = db.Exec(fencedWriteSQL, "watermark", "seq-stale", "cursor-sync", int64(99))
	if err != nil {
		t.Fatalf("fenced write stale token: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("fenced write stale RowsAffected = %d (err=%v), want 0", n, err)
	}

	// 4. Autocommit: stale token on brand-new key writes 0 rows.
	res, err = db.Exec(fencedWriteSQL, "brand-new", "should-not-exist", "cursor-sync", int64(99))
	if err != nil {
		t.Fatalf("fenced write stale new key: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("fenced write stale new key RowsAffected = %d (err=%v), want 0", n, err)
	}

	// 5. Explicit transaction: fenced write + RETURNING + trailing ON CONFLICT parameter + Commit.
	const fencedWriteReturningSQL = `
		INSERT INTO sync_state (key, value, updated_at)
		SELECT $1, $2, NOW()
		WHERE EXISTS (
			SELECT 1 FROM sync_leases
			WHERE name = $3 AND fencing_token = $4 AND owner_id <> '' AND expires_at > NOW()
		)
		ON CONFLICT (key) DO UPDATE
		SET value = $5, updated_at = NOW()
		WHERE sync_state.value <> $5
		RETURNING key, value
	`
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx fenced write: %v", err)
	}
	var retKey, retVal string
	if err := tx.QueryRowContext(ctx, fencedWriteReturningSQL, "watermark", "ignored-on-conflict", "cursor-sync", int64(1), "seq-300").
		Scan(&retKey, &retVal); err != nil {
		t.Fatalf("tx fenced write RETURNING: %v", err)
	}
	if retKey != "watermark" || retVal != "seq-300" {
		t.Fatalf("tx fenced RETURNING = (%q, %q), want (watermark, seq-300)", retKey, retVal)
	}
	// Same value again -> ON CONFLICT WHERE sync_state.value <> $5 skips update -> ErrNoRows.
	if err := tx.QueryRowContext(ctx, fencedWriteReturningSQL, "watermark", "ignored", "cursor-sync", int64(1), "seq-300").
		Scan(&retKey, &retVal); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("tx fenced write skipped WHERE err = %v, want sql.ErrNoRows", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit fenced write: %v", err)
	}

	// 6. Explicit transaction Rollback leaves committed value untouched.
	txRoll, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback fenced write: %v", err)
	}
	if _, err := txRoll.ExecContext(ctx, fencedWriteSQL, "watermark", "seq-rolled-back", "cursor-sync", int64(1)); err != nil {
		t.Fatalf("txRoll fenced write: %v", err)
	}
	if err := txRoll.Rollback(); err != nil {
		t.Fatalf("txRoll.Rollback: %v", err)
	}

	var gotVal string
	if err := db.QueryRow(`SELECT value FROM sync_state WHERE key = $1`, "watermark").Scan(&gotVal); err != nil || gotVal != "seq-300" {
		t.Fatalf("watermark = %q (err=%v), want seq-300", gotVal, err)
	}

	// 7. Expired lease writes 0 rows even with matching token.
	if _, err := db.Exec(`UPDATE sync_leases SET expires_at = TO_TIMESTAMP(0) WHERE name = $1`, "cursor-sync"); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	res, err = db.Exec(fencedWriteSQL, "watermark", "seq-expired", "cursor-sync", int64(1))
	if err != nil {
		t.Fatalf("fenced write expired lease: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("fenced write expired RowsAffected = %d (err=%v), want 0", n, err)
	}
	if err := db.QueryRow(`SELECT value FROM sync_state WHERE key = $1`, "watermark").Scan(&gotVal); err != nil || gotVal != "seq-300" {
		t.Fatalf("watermark after expired attempt = %q (err=%v), want seq-300", gotVal, err)
	}
}

func TestCompatOLTPInsertSelectUpsertMultiRowParityUniqueArbiterAndCardinality(t *testing.T) {
	ctx := context.Background()

	// Exercise both autocommit and explicit transaction paths for:
	// (a) multi-row PK upsert (>= 3 conflicting rows + >= 2 brand-new rows) with distinct payloads + RETURNING,
	// (b) SET col = DEFAULT in ON CONFLICT DO UPDATE,
	// (c) duplicate-key batch cardinality violation (ErrUpsertCardinality),
	// (d) secondary UNIQUE arbiter (ON CONFLICT (code) DO UPDATE / DO NOTHING) + PK collision rejection.
	for _, inTx := range []bool{false, true} {
		mode := "autocommit"
		if inTx {
			mode = "tx"
		}
		t.Run(mode, func(t *testing.T) {
			db, _ := openCompatOLTPDB(t)

			if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ('ws-1', 'Main')`); err != nil {
				t.Fatalf("seed workspace: %v", err)
			}
			for _, seed := range []struct{ id, title, status, meta string }{
				{"p1", "old-1", "paused", `{"v":1}`},
				{"p2", "old-2", "archived", `{"v":2}`},
				{"p3", "old-3", "paused", `{"v":3}`},
			} {
				if _, err := db.Exec(
					`INSERT INTO projects (id, workspace_id, title, status, meta) VALUES ($1, 'ws-1', $2, $3, $4::jsonb)`,
					seed.id, seed.title, seed.status, seed.meta,
				); err != nil {
					t.Fatalf("seed project %s: %v", seed.id, err)
				}
			}

			// Multi-row staging table with 3 conflicting + 2 brand-new rows.
			if _, err := db.Exec(`
				CREATE TABLE staging_projects (
					id TEXT PRIMARY KEY,
					workspace_id TEXT NOT NULL,
					title TEXT NOT NULL,
					meta JSONB NOT NULL
				)
			`); err != nil {
				t.Fatalf("create staging_projects: %v", err)
			}
			for _, row := range []struct{ id, title, meta string }{
				{"p1", "updated-alpha-111111", `{"tag":"alpha","n":101}`},
				{"p2", "updated-beta-2222222", `{"tag":"beta","n":202}`},
				{"p3", "updated-gamma-333333", `{"tag":"gamma","n":303}`},
				{"p4", "fresh-delta-44444444", `{"tag":"delta","n":404}`},
				{"p5", "fresh-epsilon-555555", `{"tag":"epsilon","n":505}`},
			} {
				if _, err := db.Exec(
					`INSERT INTO staging_projects (id, workspace_id, title, meta) VALUES ($1, 'ws-1', $2, $3::jsonb)`,
					row.id, row.title, row.meta,
				); err != nil {
					t.Fatalf("seed staging %s: %v", row.id, err)
				}
			}

			// Secondary unique-index arbiter table.
			if _, err := db.Exec(`
				CREATE TABLE registry_entries (
					id TEXT PRIMARY KEY,
					code TEXT NOT NULL UNIQUE,
					label TEXT NOT NULL,
					version BIGINT NOT NULL DEFAULT 1
				)
			`); err != nil {
				t.Fatalf("create registry_entries: %v", err)
			}
			for _, row := range []struct{ id, code, label string }{
				{"r1", "code-a", "orig-a"},
				{"r2", "code-b", "orig-b"},
				{"r3", "code-c", "orig-c"},
			} {
				if _, err := db.Exec(
					`INSERT INTO registry_entries (id, code, label, version) VALUES ($1, $2, $3, 1)`,
					row.id, row.code, row.label,
				); err != nil {
					t.Fatalf("seed registry %s: %v", row.id, err)
				}
			}

			const batchUpsertSQL = `
				INSERT INTO projects (id, workspace_id, title, meta)
				SELECT id, workspace_id, title, meta
				FROM staging_projects
				ORDER BY id
				ON CONFLICT (id) DO UPDATE
				SET title = EXCLUDED.title,
				    status = DEFAULT,
				    meta = EXCLUDED.meta
				RETURNING id, title, status, meta
			`

			type projRow struct {
				title, status, meta string
			}
			gotReturned := make(map[string]projRow)

			execQuery := func(q string, args ...any) (*sql.Rows, func() error, error) {
				if !inTx {
					rows, err := db.QueryContext(ctx, q, args...)
					return rows, func() error { return nil }, err
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return nil, nil, err
				}
				rows, err := tx.QueryContext(ctx, q, args...)
				if err != nil {
					_ = tx.Rollback()
					return nil, nil, err
				}
				return rows, tx.Commit, nil
			}

			rows, finish, err := execQuery(batchUpsertSQL)
			if err != nil {
				t.Fatalf("batch upsert: %v", err)
			}
			for rows.Next() {
				var id, title, status, meta string
				if err := rows.Scan(&id, &title, &status, &meta); err != nil {
					rows.Close()
					t.Fatalf("scan batch returning: %v", err)
				}
				gotReturned[id] = projRow{title: title, status: status, meta: meta}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				t.Fatalf("batch returning rows.Err: %v", err)
			}
			rows.Close()
			if err := finish(); err != nil {
				t.Fatalf("commit batch upsert: %v", err)
			}

			want := map[string]projRow{
				"p1": {title: "updated-alpha-111111", status: "active", meta: `{"n":101,"tag":"alpha"}`},
				"p2": {title: "updated-beta-2222222", status: "active", meta: `{"n":202,"tag":"beta"}`},
				"p3": {title: "updated-gamma-333333", status: "active", meta: `{"n":303,"tag":"gamma"}`},
				"p4": {title: "fresh-delta-44444444", status: "active", meta: `{"n":404,"tag":"delta"}`},
				"p5": {title: "fresh-epsilon-555555", status: "active", meta: `{"n":505,"tag":"epsilon"}`},
			}
			if len(gotReturned) != len(want) {
				t.Fatalf("returned count = %d, want %d: %+v", len(gotReturned), len(want), gotReturned)
			}
			for id, w := range want {
				g := gotReturned[id]
				if g.title != w.title || g.status != w.status || g.meta != w.meta {
					t.Fatalf("RETURNING[%s] = %+v, want %+v", id, g, w)
				}
				var stored projRow
				if err := db.QueryRow(`SELECT title, status, meta FROM projects WHERE id = $1`, id).
					Scan(&stored.title, &stored.status, &stored.meta); err != nil {
					t.Fatalf("read persisted project %s: %v", id, err)
				}
				if stored.title != w.title || stored.status != w.status || stored.meta != w.meta {
					t.Fatalf("persisted[%s] = %+v, want %+v", id, stored, w)
				}
			}

			// Duplicate-key batch in SELECT source MUST fail with ErrUpsertCardinality.
			const dupBatchSQL = `
				INSERT INTO projects (id, workspace_id, title)
				SELECT 'p1', 'ws-1', 'first'
				UNION ALL
				SELECT 'p1', 'ws-1', 'second'
				ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title
			`
			var dupErr error
			if !inTx {
				_, dupErr = db.ExecContext(ctx, dupBatchSQL)
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx dupBatch: %v", err)
				}
				_, dupErr = tx.ExecContext(ctx, dupBatchSQL)
				_ = tx.Rollback()
			}
			if !errors.Is(dupErr, vdbdriver.ErrUpsertCardinality) {
				t.Fatalf("duplicate-key INSERT..SELECT..ON CONFLICT err = %v, want ErrUpsertCardinality", dupErr)
			}

			// Secondary UNIQUE arbiter (ON CONFLICT (code) DO UPDATE ... RETURNING):
			// updates existing r1/r2/r3 by matching code (keeping original PK r1/r2/r3) and inserts fresh r4/r5.
			const uniqueUpsertSQL = `
				INSERT INTO registry_entries (id, code, label, version)
				SELECT 'new-1', 'code-a', 'next-a', 1
				UNION ALL
				SELECT 'new-2', 'code-b', 'next-b', 1
				UNION ALL
				SELECT 'new-3', 'code-c', 'next-c', 1
				UNION ALL
				SELECT 'r4', 'code-d', 'fresh-d', 1
				UNION ALL
				SELECT 'r5', 'code-e', 'fresh-e', 1
				ON CONFLICT (code) DO UPDATE
				SET label = EXCLUDED.label,
				    version = registry_entries.version + 1
				WHERE registry_entries.label <> EXCLUDED.label
				RETURNING id, code, label, version
			`
			uRows, uFinish, err := execQuery(uniqueUpsertSQL)
			if err != nil {
				t.Fatalf("unique arbiter INSERT..SELECT..ON CONFLICT: %v", err)
			}
			type regRow struct {
				id, label string
				version   int64
			}
			gotReg := make(map[string]regRow)
			for uRows.Next() {
				var id, code, label string
				var ver int64
				if err := uRows.Scan(&id, &code, &label, &ver); err != nil {
					uRows.Close()
					t.Fatalf("scan unique arbiter returning: %v", err)
				}
				gotReg[code] = regRow{id: id, label: label, version: ver}
			}
			if err := uRows.Err(); err != nil {
				uRows.Close()
				t.Fatalf("unique arbiter rows.Err: %v", err)
			}
			uRows.Close()
			if err := uFinish(); err != nil {
				t.Fatalf("commit unique arbiter upsert: %v", err)
			}
			wantReg := map[string]regRow{
				"code-a": {id: "r1", label: "next-a", version: 2},
				"code-b": {id: "r2", label: "next-b", version: 2},
				"code-c": {id: "r3", label: "next-c", version: 2},
				"code-d": {id: "r4", label: "fresh-d", version: 1},
				"code-e": {id: "r5", label: "fresh-e", version: 1},
			}
			if len(gotReg) != len(wantReg) {
				t.Fatalf("unique arbiter returned count = %d, want %d: %+v", len(gotReg), len(wantReg), gotReg)
			}
			for code, w := range wantReg {
				if gotReg[code] != w {
					t.Fatalf("unique arbiter RETURNING[%s] = %+v, want %+v", code, gotReg[code], w)
				}
			}

			// Critical arbiter isolation check: when ON CONFLICT (code) targets a secondary UNIQUE index,
			// a non-conflicting code whose PK collides with an existing id MUST fail with ErrDuplicatePrimaryKey
			// (NEVER silently update the PK row!).
			const wrongArbiterPKCollisionSQL = `
				INSERT INTO registry_entries (id, code, label, version)
				SELECT 'r1', 'code-unseen', 'should-not-overwrite-r1', 99
				ON CONFLICT (code) DO UPDATE
				SET label = EXCLUDED.label
			`
			var pkErr error
			if !inTx {
				_, pkErr = db.ExecContext(ctx, wrongArbiterPKCollisionSQL)
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx wrongArbiter: %v", err)
				}
				_, pkErr = tx.ExecContext(ctx, wrongArbiterPKCollisionSQL)
				_ = tx.Rollback()
			}
			if !errors.Is(pkErr, vdbdriver.ErrDuplicatePrimaryKey) {
				t.Fatalf("ON CONFLICT (code) with PK collision err = %v, want ErrDuplicatePrimaryKey", pkErr)
			}
			var r1Label string
			if err := db.QueryRow(`SELECT label FROM registry_entries WHERE id = 'r1'`).Scan(&r1Label); err != nil || r1Label != "next-a" {
				t.Fatalf("r1 label after PK collision = %q (err=%v), want next-a", r1Label, err)
			}

			// ON CONFLICT (code) DO NOTHING via INSERT ... SELECT.
			const uniqueDoNothingSQL = `
				INSERT INTO registry_entries (id, code, label, version)
				SELECT 'r-dup', 'code-a', 'ignored', 1
				UNION ALL
				SELECT 'r6', 'code-f', 'fresh-f', 1
				ON CONFLICT (code) DO NOTHING
			`
			var affected int64
			if !inTx {
				res, err := db.ExecContext(ctx, uniqueDoNothingSQL)
				if err != nil {
					t.Fatalf("unique DO NOTHING: %v", err)
				}
				affected, _ = res.RowsAffected()
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx unique DO NOTHING: %v", err)
				}
				res, err := tx.ExecContext(ctx, uniqueDoNothingSQL)
				if err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx unique DO NOTHING: %v", err)
				}
				affected, _ = res.RowsAffected()
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit unique DO NOTHING: %v", err)
				}
			}
			if affected != 1 {
				t.Fatalf("unique DO NOTHING RowsAffected = %d, want 1", affected)
			}

			// Secondary index cleanup: update an indexed non-unique column via ON CONFLICT (code) DO UPDATE
			// and verify queries using that secondary index observe the new value and zero stale matches.
			if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_reg_label ON registry_entries (label)`); err != nil {
				t.Fatalf("create idx_reg_label: %v", err)
			}
			const idxUpdateSQL = `
				INSERT INTO registry_entries (id, code, label, version)
				SELECT 'r-idx-upd', 'code-a', 'reindexed-a', 1
				ON CONFLICT (code) DO UPDATE SET label = EXCLUDED.label, version = registry_entries.version + 1
			`
			if !inTx {
				if _, err := db.ExecContext(ctx, idxUpdateSQL); err != nil {
					t.Fatalf("secondary index upsert: %v", err)
				}
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx secondary index upsert: %v", err)
				}
				if _, err := tx.ExecContext(ctx, idxUpdateSQL); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx secondary index upsert: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit secondary index upsert: %v", err)
				}
			}
			var oldIdxCount, newIdxCount int
			if err := db.QueryRow(`SELECT COUNT(*) FROM registry_entries WHERE label = 'next-a'`).Scan(&oldIdxCount); err != nil || oldIdxCount != 0 {
				t.Fatalf("stale secondary index count = %d (err=%v), want 0", oldIdxCount, err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM registry_entries WHERE label = 'reindexed-a'`).Scan(&newIdxCount); err != nil || newIdxCount != 1 {
				t.Fatalf("updated secondary index count = %d (err=%v), want 1", newIdxCount, err)
			}

			// Synthetic-rowid table (no explicit PRIMARY KEY) + UNIQUE arbiter + GENERATED STORED column:
			// brand-new source rows compute generated columns and conflict updates preserve the synthetic rowid.
			if _, err := db.Exec(`
				CREATE TABLE no_pk_unique (
					code TEXT NOT NULL UNIQUE,
					label TEXT NOT NULL,
					upper_label TEXT GENERATED ALWAYS AS (UPPER(label)) STORED
				)
			`); err != nil {
				t.Fatalf("create no_pk_unique: %v", err)
			}
			const synthInsertSQL = `
				INSERT INTO no_pk_unique (code, label)
				SELECT $1, $2
				ON CONFLICT (code) DO UPDATE SET label = EXCLUDED.label
			`
			runSynth := func(code, label string) {
				t.Helper()
				if !inTx {
					if _, err := db.ExecContext(ctx, synthInsertSQL, code, label); err != nil {
						t.Fatalf("synthetic-rowid unique upsert(%s,%s): %v", code, label, err)
					}
					return
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx synth: %v", err)
				}
				if _, err := tx.ExecContext(ctx, synthInsertSQL, code, label); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx synthetic-rowid unique upsert(%s,%s): %v", code, label, err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit synth: %v", err)
				}
			}
			runSynth("k1", "alpha")
			runSynth("k1", "beta")
			var gotLabel, gotUpper string
			if err := db.QueryRow(`SELECT label, upper_label FROM no_pk_unique WHERE code = 'k1'`).Scan(&gotLabel, &gotUpper); err != nil {
				t.Fatalf("read no_pk_unique: %v", err)
			}
			if gotLabel != "beta" || gotUpper != "BETA" {
				t.Fatalf("no_pk_unique = (%q, %q), want (beta, BETA)", gotLabel, gotUpper)
			}

			// Synthetic-rowid table with >= 2 fresh non-conflicting source rows in one statement:
			// BOTH rows MUST persist with distinct synthetic rowids.
			const multiSynthSQL = `
				INSERT INTO no_pk_unique (code, label)
				SELECT 'k2', 'gamma'
				UNION ALL
				SELECT 'k3', 'delta'
				ON CONFLICT (code) DO UPDATE SET label = EXCLUDED.label
			`
			if !inTx {
				if _, err := db.ExecContext(ctx, multiSynthSQL); err != nil {
					t.Fatalf("multi-row synthetic-rowid insert: %v", err)
				}
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx multiSynth: %v", err)
				}
				if _, err := tx.ExecContext(ctx, multiSynthSQL); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx multi-row synthetic-rowid insert: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit multiSynth: %v", err)
				}
			}
			var synthCount int
			if err := db.QueryRow(`SELECT COUNT(*) FROM no_pk_unique`).Scan(&synthCount); err != nil || synthCount != 3 {
				t.Fatalf("no_pk_unique count after 2 fresh inserts = %d (err=%v), want 3", synthCount, err)
			}
			var k2Upper, k3Upper string
			if err := db.QueryRow(`SELECT upper_label FROM no_pk_unique WHERE code = 'k2'`).Scan(&k2Upper); err != nil || k2Upper != "GAMMA" {
				t.Fatalf("no_pk_unique k2 upper_label = %q (err=%v), want GAMMA", k2Upper, err)
			}
			if err := db.QueryRow(`SELECT upper_label FROM no_pk_unique WHERE code = 'k3'`).Scan(&k3Upper); err != nil || k3Upper != "DELTA" {
				t.Fatalf("no_pk_unique k3 upper_label = %q (err=%v), want DELTA", k3Upper, err)
			}

			// Parameterized non-empty INSERT ... SELECT ... WHERE col = $1 ON CONFLICT (id) DO UPDATE SET title = $2:
			// verify $1 binds to WHERE and $2 binds to conflict SET cleanly in both autocommit and tx.
			const whereAndConflictParamsSQL = `
				INSERT INTO projects (id, workspace_id, title)
				SELECT id, workspace_id, 'placeholder'
				FROM staging_projects
				WHERE id = $1
				ON CONFLICT (id) DO UPDATE SET title = $2
			`
			if !inTx {
				if _, err := db.ExecContext(ctx, whereAndConflictParamsSQL, "p1", "bound-conflict-title"); err != nil {
					t.Fatalf("WHERE+$1 / SET+$2 upsert: %v", err)
				}
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx whereAndConflictParams: %v", err)
				}
				if _, err := tx.ExecContext(ctx, whereAndConflictParamsSQL, "p1", "bound-conflict-title"); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx WHERE+$1 / SET+$2 upsert: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit whereAndConflictParams: %v", err)
				}
			}
			var boundTitle string
			if err := db.QueryRow(`SELECT title FROM projects WHERE id = 'p1'`).Scan(&boundTitle); err != nil || boundTitle != "bound-conflict-title" {
				t.Fatalf("projects[p1].title after WHERE+$1/SET+$2 = %q (err=%v), want bound-conflict-title", boundTitle, err)
			}

			// Empty SELECT source MUST still validate ON CONFLICT DO UPDATE bindings.
			const emptySourceBadBindSQL = `
				INSERT INTO registry_entries (id, code, label, version)
				SELECT 'unused', 'code-unused', 'lbl', 1
				WHERE FALSE
				ON CONFLICT (code) DO UPDATE SET version = $1
			`
			var emptyBindErr error
			if !inTx {
				_, emptyBindErr = db.ExecContext(ctx, emptySourceBadBindSQL, query.Number("not-a-number"))
			} else {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx emptySourceBadBind: %v", err)
				}
				_, emptyBindErr = tx.ExecContext(ctx, emptySourceBadBindSQL, query.Number("not-a-number"))
				_ = tx.Rollback()
			}
			if emptyBindErr == nil {
				t.Fatalf("expected binding validation error on empty SELECT source with invalid ON CONFLICT parameter")
			}

			// P0-A: Temp table INSERT ... SELECT ... ON CONFLICT DO UPDATE (both select->temp and temp->perm)
			// MUST explicitly fail closed with *sql.FeatureNotSupportedError, while plain temp<->perm inserts
			// continue to work and enforce CHECK constraints.
			if _, err := db.Exec(`CREATE TEMP TABLE IF NOT EXISTS temp_stage (id TEXT PRIMARY KEY, val INT NOT NULL CHECK (val > 0))`); err != nil {
				t.Fatalf("create temp_stage: %v", err)
			}
			if _, err := db.Exec(`DELETE FROM temp_stage`); err != nil {
				t.Fatalf("clear temp_stage: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO temp_stage (id, val) VALUES ('t1', 10)`); err != nil {
				t.Fatalf("seed temp_stage: %v", err)
			}
			execTempErr := func(q string) error {
				if !inTx {
					_, err := db.ExecContext(ctx, q)
					return err
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx temp check: %v", err)
				}
				_, err = tx.ExecContext(ctx, q)
				_ = tx.Rollback()
				return err
			}
			var tempUnsupported *sqlast.FeatureNotSupportedError
			if err := execTempErr(`INSERT INTO temp_stage (id, val) SELECT 't1', 20 ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`); !errors.As(err, &tempUnsupported) {
				t.Fatalf("INSERT INTO temp SELECT ... ON CONFLICT DO UPDATE err = %v, want *sql.FeatureNotSupportedError", err)
			}
			tempUnsupported = nil
			if err := execTempErr(`INSERT INTO projects (id, workspace_id, title) SELECT id, 'ws-1', 'from-temp' FROM temp_stage ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title`); !errors.As(err, &tempUnsupported) {
				t.Fatalf("INSERT INTO perm SELECT FROM temp ... ON CONFLICT DO UPDATE err = %v, want *sql.FeatureNotSupportedError", err)
			}
			// Secondary unique arbiter with temp source (in-tx and autocommit) MUST also hit temp fail-closed.
			tempUnsupported = nil
			if err := execTempErr(`INSERT INTO registry_entries (id, code, label, version) SELECT id, 'code-a', 'from-temp', 1 FROM temp_stage ON CONFLICT (code) DO UPDATE SET label = EXCLUDED.label`); !errors.As(err, &tempUnsupported) {
				t.Fatalf("INSERT INTO perm SELECT FROM temp ... ON CONFLICT (secondary_unique) DO UPDATE err = %v, want *sql.FeatureNotSupportedError", err)
			}
			// CHECK constraint enforcement on select->temp and plain temp->perm insert.
			if err := execTempErr(`INSERT INTO temp_stage (id, val) SELECT 't-bad', -5`); err == nil {
				t.Fatalf("expected CHECK constraint error on INSERT INTO temp_stage SELECT -5")
			}
			if err := execTempErr(`INSERT INTO projects (id, workspace_id, title, status) SELECT id, 'ws-1', 'bad', 'invalid_status' FROM temp_stage`); err == nil {
				t.Fatalf("expected CHECK constraint error on INSERT INTO projects SELECT FROM temp_stage")
			}
		})
	}

	// CaptureMutationImagesInto must explicitly fail closed with FeatureNotSupportedError
	// on INSERT ... SELECT ... ON CONFLICT DO UPDATE (never silently capture wrong images).
	dbPath := filepath.Join(t.TempDir(), "capture_guard.vdb")
	rawDB, err := vdbdriver.Open(dbPath)
	if err != nil {
		t.Fatalf("driver.Open: %v", err)
	}
	defer rawDB.Close()
	sess, err := rawDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	for _, ddl := range []string{
		`CREATE TABLE cap_items (id TEXT PRIMARY KEY, val TEXT NOT NULL)`,
		`INSERT INTO cap_items (id, val) VALUES ('a', 'v1')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}
	capStmt, err := sess.Prepare(ctx, `
		INSERT INTO cap_items (id, val)
		SELECT 'a', 'v2'
		ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val
	`)
	if err != nil {
		t.Fatalf("prepare capture INSERT..SELECT..ON CONFLICT: %v", err)
	}
	defer capStmt.Close()
	capErr := capStmt.CaptureMutationImagesInto(ctx, nil, func(_, _, _ []byte) error { return nil })
	var unsupportedErr *sqlast.FeatureNotSupportedError
	if !errors.As(capErr, &unsupportedErr) {
		t.Fatalf("CaptureMutationImagesInto(INSERT..SELECT..ON CONFLICT) err = %v, want *sql.FeatureNotSupportedError", capErr)
	}
}

func TestCompatOLTPJSONBRingBufferTextExtractAndNestedDocuments(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	// 1. Bounded 100-item JSONB ring buffer on sync_leases.change_log:
	//    jsonb_array_length(change_log), (change_log - 0) || $3::jsonb, change_log || $3::jsonb.
	if _, err := db.Exec(`INSERT INTO sync_leases (name, owner_id, fencing_token, change_log) VALUES ($1, $2, 1, '[]'::jsonb)`, "ring-sync", "worker-ring"); err != nil {
		t.Fatalf("seed ring lease: %v", err)
	}

	const appendRingSQL = `
		UPDATE sync_leases
		SET change_log = CASE
			WHEN jsonb_array_length(change_log) >= 100 THEN (change_log - 0) || $3::jsonb
			ELSE change_log || $3::jsonb
		END,
		updated_at = NOW()
		WHERE name = $1 AND fencing_token = $2
	`

	for i := 0; i < 105; i++ {
		entry := fmt.Sprintf(`[{"seq":%d,"reason":"event-%d"}]`, i, i)
		res, err := db.Exec(appendRingSQL, "ring-sync", int64(1), entry)
		if err != nil {
			t.Fatalf("append ring buffer i=%d: %v", i, err)
		}
		if n, _ := res.RowsAffected(); n != 1 {
			t.Fatalf("append ring buffer i=%d RowsAffected=%d, want 1", i, n)
		}
	}

	var arrLen int
	var logJSON string
	if err := db.QueryRow(`SELECT jsonb_array_length(change_log), change_log FROM sync_leases WHERE name = $1`, "ring-sync").
		Scan(&arrLen, &logJSON); err != nil {
		t.Fatalf("read ring buffer: %v", err)
	}
	if arrLen != 100 {
		t.Fatalf("jsonb_array_length(change_log) = %d, want 100", arrLen)
	}
	var entries []struct {
		Seq    int    `json:"seq"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(logJSON), &entries); err != nil {
		t.Fatalf("unmarshal change_log: %v", err)
	}
	if len(entries) != 100 || entries[0].Seq != 5 || entries[99].Seq != 104 {
		t.Fatalf("ring buffer bounds: len=%d first=%+v last=%+v, want len=100 first.Seq=5 last.Seq=104", len(entries), entries[0], entries[99])
	}

	// 2. Additional JSONB || and - operator parity checks (object merge, key delete, negative array index, text[] delete, NULL strictness).
	for _, tc := range []struct {
		expr string
		want string
	}{
		{`'{"a":1,"b":2}'::jsonb || '{"b":20,"c":3}'::jsonb`, `{"a":1,"b":20,"c":3}`},
		{`'{"a":1,"b":2,"c":3}'::jsonb - 'b'`, `{"a":1,"c":3}`},
		{`'{"a":1,"b":2,"c":3}'::jsonb - ARRAY['a','c']`, `{"b":2}`},
		{`'["x","y","z"]'::jsonb - -1`, `["x","y"]`},
		{`'["x","y","z"]'::jsonb - 99`, `["x","y","z"]`},
		{`'["x","y","x"]'::jsonb - 'x'`, `["y"]`},
		{`'[1,2]'::jsonb || '3'::jsonb`, `[1,2,3]`},
		{`'0'::jsonb || '[1,2]'::jsonb`, `[0,1,2]`},
		{`'"a"'::jsonb || '"b"'::jsonb`, `["a","b"]`},
		{`'5'::jsonb || '6'::jsonb`, `[5,6]`},
	} {
		var got string
		if err := db.QueryRow(`SELECT ` + tc.expr).Scan(&got); err != nil {
			t.Fatalf("SELECT %s: %v", tc.expr, err)
		}
		if got != tc.want {
			t.Fatalf("SELECT %s = %q, want %q", tc.expr, got, tc.want)
		}
	}
	for _, nullExpr := range []string{
		`'[]'::jsonb || NULL`,
		`NULL || '[]'::jsonb`,
		`'{"a":1}'::jsonb - NULL`,
		`'["x","y"]'::jsonb - NULL`,
		`NULL - 0`,
	} {
		var got sql.NullString
		if err := db.QueryRow(`SELECT ` + nullExpr).Scan(&got); err != nil || got.Valid {
			t.Fatalf("SELECT %s = (%+v, %v), want NULL", nullExpr, got, err)
		}
	}

	// Column-type container gate: UPDATE SET assigning a JSON container to a TEXT column MUST fail.
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-gate", "Gate WS"); err != nil {
		t.Fatalf("seed ws-gate: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title, meta) VALUES ($1, $2, $3, '{"k":1}'::jsonb)`, "proj-gate", "ws-gate", "Text Title"); err != nil {
		t.Fatalf("seed proj-gate: %v", err)
	}
	_, containerErr := db.Exec(`UPDATE projects SET title = (meta || '{"x":2}'::jsonb) WHERE id = $1`, "proj-gate")
	var scalarTypeErr *query.ScalarTypeError
	if !errors.As(containerErr, &scalarTypeErr) {
		t.Fatalf("UPDATE TEXT column with JSONB container err = %v, want *query.ScalarTypeError", containerErr)
	}
	// Case-insensitive jsonb column declaration allows JSON container updates.
	if _, err := db.Exec(`CREATE TABLE ci_json_docs (id TEXT PRIMARY KEY, doc jsonb NOT NULL)`); err != nil {
		t.Fatalf("create ci_json_docs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ci_json_docs (id, doc) VALUES ('d1', '{"a":1}'::jsonb)`); err != nil {
		t.Fatalf("seed ci_json_docs: %v", err)
	}
	if _, err := db.Exec(`UPDATE ci_json_docs SET doc = (doc || '{"b":2}'::jsonb) WHERE id = 'd1'`); err != nil {
		t.Fatalf("UPDATE lowercase jsonb column failed: %v", err)
	}

	// Static typing parity: dynamic path || path stays TEXT and dynamic path - 1 stays NUMERIC.
	if _, err := db.Exec(`CREATE TABLE sample_accounts (id TEXT PRIMARY KEY, first_name TEXT, last_name TEXT, balance BIGINT)`); err != nil {
		t.Fatalf("create sample_accounts: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sample_accounts (id, first_name, last_name, balance) VALUES ('a1', 'Ada', 'Lovelace', 42)`); err != nil {
		t.Fatalf("seed sample_accounts: %v", err)
	}
	typeRows, err := db.Query(`SELECT first_name || last_name, balance - 1 FROM sample_accounts WHERE id = 'a1'`)
	if err != nil {
		t.Fatalf("query static typing parity: %v", err)
	}
	colTypes, err := typeRows.ColumnTypes()
	if err != nil {
		typeRows.Close()
		t.Fatalf("ColumnTypes: %v", err)
	}
	if len(colTypes) != 2 || colTypes[0].DatabaseTypeName() != "TEXT" || colTypes[1].DatabaseTypeName() != "NUMERIC" {
		typeRows.Close()
		t.Fatalf("static column types = (%q, %q), want (TEXT, NUMERIC)", colTypes[0].DatabaseTypeName(), colTypes[1].DatabaseTypeName())
	}
	if colTypes[0].ScanType() != reflect.TypeFor[[]byte]() {
		typeRows.Close()
		t.Fatalf("dynamic concat ScanType = %v, want []byte", colTypes[0].ScanType())
	}
	typeRows.Close()

	// 3. Shared items JSONB text extraction (->>, COALESCE) and nested JSONB storage.
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-shared", "Shared WS"); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}

	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 2, 10, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 6, 3, 10, 0, 0, 0, time.UTC)

	items := []struct {
		id      string
		payload string
		config  string
		refs    string
		ts      time.Time
	}{
		{
			id:      "item-1",
			payload: `{"intent":"summarize","title":"First Note","engine":"engine-v1"}`,
			config:  `{"steps":[{"name":"fetch","ok":true},{"name":"rank","ok":true}]}`,
			refs:    `[{"id":"r1","score":0.95},{"id":"r2","score":0.82}]`,
			ts:      t1,
		},
		{
			id:      "item-2",
			payload: `{"intent":"compare","title":"Second Note"}`, // missing engine -> COALESCE -> ''
			config:  `{"steps":[{"name":"compare","ok":true}]}`,
			refs:    `[{"id":"r3","score":0.91}]`,
			ts:      t2,
		},
		{
			id:      "item-3",
			payload: `{"intent":"audit","title":"Third Note","engine":"engine-v2"}`,
			config:  `{"steps":[]}`,
			refs:    `[]`,
			ts:      t3,
		},
	}

	for _, it := range items {
		if _, err := db.Exec(`
			INSERT INTO shared_items (id, workspace_id, payload, config_json, refs_json, created_at)
			VALUES ($1, $2, $3::jsonb, $4::jsonb, $5::jsonb, $6)
		`, it.id, "ws-shared", it.payload, it.config, it.refs, it.ts); err != nil {
			t.Fatalf("insert shared_item %s: %v", it.id, err)
		}
	}

	rows, err := db.Query(`
		SELECT id,
		       payload->>'intent',
		       payload->>'title',
		       COALESCE(payload->>'engine', ''),
		       created_at
		FROM shared_items
		WHERE workspace_id = $1
		ORDER BY created_at DESC
		LIMIT $2
	`, "ws-shared", 2)
	if err != nil {
		t.Fatalf("list recent shared_items: %v", err)
	}
	defer rows.Close()

	type itemRow struct {
		id, intent, title, engine string
		created                   time.Time
	}
	var got []itemRow
	for rows.Next() {
		var r itemRow
		if err := rows.Scan(&r.id, &r.intent, &r.title, &r.engine, &r.created); err != nil {
			t.Fatalf("scan shared_item row: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("shared_item rows.Err: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("recent shared_items count = %d, want 2", len(got))
	}
	if got[0].id != "item-3" || got[0].intent != "audit" || got[0].title != "Third Note" || got[0].engine != "engine-v2" || !got[0].created.Equal(t3) {
		t.Fatalf("got[0] = %+v, want item-3/audit/Third Note/engine-v2/%v", got[0], t3)
	}
	if got[1].id != "item-2" || got[1].intent != "compare" || got[1].title != "Second Note" || got[1].engine != "" || !got[1].created.Equal(t2) {
		t.Fatalf("got[1] = %+v, want item-2/compare/Second Note/''/%v", got[1], t2)
	}

	// Verify full nested JSON round-trip on config_json & refs_json.
	var gotConfig, gotRefs string
	if err := db.QueryRow(`SELECT config_json, refs_json FROM shared_items WHERE id = $1`, "item-1").Scan(&gotConfig, &gotRefs); err != nil {
		t.Fatalf("read nested jsonb columns: %v", err)
	}
	var cfgMap map[string]any
	if err := json.Unmarshal([]byte(gotConfig), &cfgMap); err != nil {
		t.Fatalf("unmarshal config_json %q: %v", gotConfig, err)
	}
	var refSlice []map[string]any
	if err := json.Unmarshal([]byte(gotRefs), &refSlice); err != nil {
		t.Fatalf("unmarshal refs_json %q: %v", gotRefs, err)
	}
	if len(refSlice) != 2 || refSlice[0]["id"] != "r1" {
		t.Fatalf("refs_json round-trip = %+v, want 2 entries starting with r1", refSlice)
	}
}

func TestCompatOLTPTimestampsOrderingNonUTCAndSchemaScanning(t *testing.T) {
	db, _ := openCompatOLTPDB(t)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-ts", "Timestamp WS"); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}

	// Non-UTC timezone + whole-second vs fractional-microsecond ordering check:
	// Under fixed-width UTC microseconds, 12:00:00.000000Z MUST sort BEFORE 12:00:00.500000Z
	// (RFC3339Nano would invert them because 'Z' > '.').
	tzMinus3 := time.FixedZone("UTC-3", -3*3600)
	tWhole := time.Date(2026, 7, 1, 9, 0, 0, 0, tzMinus3)         // 12:00:00.000000Z
	tFrac := time.Date(2026, 7, 1, 12, 0, 0, 500000000, time.UTC) // 12:00:00.500000Z
	tEarly := time.Date(2026, 7, 1, 11, 59, 59, 900000000, time.UTC)

	for _, p := range []struct {
		id string
		ts time.Time
	}{
		{"ts-frac", tFrac},
		{"ts-whole", tWhole},
		{"ts-early", tEarly},
	} {
		var retID string
		var retCreated time.Time
		if err := db.QueryRow(
			`INSERT INTO projects (id, workspace_id, title, created_at) VALUES ($1, 'ws-ts', $1, $2) RETURNING id, created_at`,
			p.id, p.ts,
		).Scan(&retID, &retCreated); err != nil {
			t.Fatalf("insert+RETURNING %s: %v", p.id, err)
		}
		if retID != p.id || !retCreated.Equal(p.ts) || retCreated.Location() != time.UTC {
			t.Fatalf("RETURNING %s = (%q, %v loc=%v), want (%q, %v UTC)", p.id, retID, retCreated, retCreated.Location(), p.id, p.ts.UTC())
		}
	}

	rows, err := db.Query(`SELECT id, created_at FROM projects WHERE workspace_id = $1 ORDER BY created_at ASC`, "ws-ts")
	if err != nil {
		t.Fatalf("order by created_at ASC: %v", err)
	}
	defer rows.Close()
	var order []string
	var times []time.Time
	for rows.Next() {
		var id string
		var ts time.Time
		if err := rows.Scan(&id, &ts); err != nil {
			t.Fatalf("scan ordered timestamp: %v", err)
		}
		order = append(order, id)
		times = append(times, ts)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("ordered rows.Err: %v", err)
	}
	wantOrder := []string{"ts-early", "ts-whole", "ts-frac"}
	if strings.Join(order, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("ORDER BY created_at ASC = %v (%v), want %v", order, times, wantOrder)
	}

	// Planned-schema timestamp scanning across expressions, derived wildcards, and CTE shadowing.
	var nowVal time.Time
	if err := db.QueryRow(`SELECT NOW()`).Scan(&nowVal); err != nil {
		t.Fatalf("SELECT NOW() into time.Time: %v", err)
	}
	if time.Since(nowVal).Abs() > time.Minute {
		t.Fatalf("SELECT NOW() out of range: %v", nowVal)
	}

	var shifted time.Time
	if err := db.QueryRow(`SELECT created_at + INTERVAL '1 hour' FROM projects WHERE id = $1`, "ts-whole").Scan(&shifted); err != nil {
		t.Fatalf("SELECT created_at + INTERVAL into time.Time: %v", err)
	}
	if !shifted.Equal(tWhole.Add(time.Hour)) {
		t.Fatalf("created_at + 1h = %v, want %v", shifted, tWhole.Add(time.Hour))
	}

	if _, err := db.Exec(`INSERT INTO sync_leases (name) VALUES ('ts-lease')`); err != nil {
		t.Fatalf("seed ts-lease: %v", err)
	}
	var runID int64
	if err := db.QueryRow(`INSERT INTO sync_runs (lease_name, status) VALUES ('ts-lease', 'running') RETURNING id`).Scan(&runID); err != nil {
		t.Fatalf("seed sync_run: %v", err)
	}
	var coalesced time.Time
	if err := db.QueryRow(`SELECT COALESCE(finished_at, NOW()) FROM sync_runs WHERE id = $1`, runID).Scan(&coalesced); err != nil {
		t.Fatalf("SELECT COALESCE(finished_at, NOW()) into time.Time: %v", err)
	}
	if time.Since(coalesced).Abs() > time.Minute {
		t.Fatalf("COALESCE(finished_at, NOW()) out of range: %v", coalesced)
	}

	// Derived wildcard projection + trailing timestamp column (`SELECT d.*, d.created_at`).
	var dID string
	var dCreated1, dCreated2 time.Time
	if err := db.QueryRow(`
		SELECT d.*, d.created_at
		FROM (SELECT id, created_at FROM projects WHERE id = $1) d
	`, "ts-whole").Scan(&dID, &dCreated1, &dCreated2); err != nil {
		t.Fatalf("SELECT d.*, d.created_at: %v", err)
	}
	if dID != "ts-whole" || !dCreated1.Equal(tWhole) || !dCreated2.Equal(tWhole) {
		t.Fatalf("derived wildcard scan = (%q, %v, %v), want (ts-whole, %v, %v)", dID, dCreated1, dCreated2, tWhole, tWhole)
	}

	// CTE shadowing a catalog table name MUST NOT mis-tag a text column as TIMESTAMPTZ.
	var shadowed string
	if err := db.QueryRow(`
		WITH projects AS (SELECT 'not-a-timestamp' AS created_at)
		SELECT created_at FROM projects
	`).Scan(&shadowed); err != nil {
		t.Fatalf("CTE shadowing projects.created_at: %v", err)
	}
	if shadowed != "not-a-timestamp" {
		t.Fatalf("CTE shadowed value = %q, want not-a-timestamp", shadowed)
	}

	// Canonical timestamp ordering & >= comparisons mixing string literal, TIMESTAMP literal,
	// ::timestamptz cast, TO_TIMESTAMP(), date_trunc('day', NOW()), NOW(), and bound time.Time.
	if _, err := db.Exec(`CREATE TABLE ts_events (id TEXT PRIMARY KEY, occurred_at TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create ts_events: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_ts_events_at ON ts_events (occurred_at)`); err != nil {
		t.Fatalf("create idx_ts_events_at: %v", err)
	}
	// 2025-06-01T12:00:00Z = unix 1748779200.
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e1-lit', '2025-06-01 12:00:00+00')`); err != nil {
		t.Fatalf("insert e1-lit: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e2-cast', '2025-06-01 12:00:00.125+00'::timestamptz)`); err != nil {
		t.Fatalf("insert e2-cast: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e3-typed', TIMESTAMP '2025-06-01 12:00:00.250000+00')`); err != nil {
		t.Fatalf("insert e3-typed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e4-epoch', TO_TIMESTAMP(1748779200.5))`); err != nil {
		t.Fatalf("insert e4-epoch: %v", err)
	}
	boundTS := time.Date(2025, 6, 1, 9, 0, 0, 750000000, tzMinus3) // 12:00:00.750000Z
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e5-bound', $1)`, boundTS); err != nil {
		t.Fatalf("insert e5-bound: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e6-daystart-plus-half', date_trunc('day', NOW()) + INTERVAL '500 milliseconds')`); err != nil {
		t.Fatalf("insert e6-daystart-plus-half: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e7-now', NOW())`); err != nil {
		t.Fatalf("insert e7-now: %v", err)
	}

	evRows, err := db.Query(`SELECT id FROM ts_events ORDER BY occurred_at ASC`)
	if err != nil {
		t.Fatalf("order ts_events: %v", err)
	}
	var evOrder []string
	for evRows.Next() {
		var id string
		if err := evRows.Scan(&id); err != nil {
			evRows.Close()
			t.Fatalf("scan ts_events id: %v", err)
		}
		evOrder = append(evOrder, id)
	}
	evRows.Close()
	wantEvOrder := []string{"e1-lit", "e2-cast", "e3-typed", "e4-epoch", "e5-bound", "e6-daystart-plus-half", "e7-now"}
	if strings.Join(evOrder, ",") != strings.Join(wantEvOrder, ",") {
		t.Fatalf("ts_events ORDER BY occurred_at ASC = %v, want %v", evOrder, wantEvOrder)
	}

	// Range >= date_trunc('day', NOW()) MUST include first-second row e6-daystart-plus-half AND e7-now.
	var todayCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= date_trunc('day', NOW())`).Scan(&todayCount); err != nil || todayCount != 2 {
		t.Fatalf("COUNT(occurred_at >= date_trunc('day', NOW())) = %d (err=%v), want 2", todayCount, err)
	}
	// Range >= TIMESTAMP '2025-06-01 12:00:00+00' and ::timestamptz cast MUST match all 7 rows.
	var geTypedCount, geCastCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00'`).Scan(&geTypedCount); err != nil || geTypedCount != 7 {
		t.Fatalf("COUNT(occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00') = %d (err=%v), want 7", geTypedCount, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at >= '2025-06-01 12:00:00+00'::timestamptz`).Scan(&geCastCount); err != nil || geCastCount != 7 {
		t.Fatalf("COUNT(occurred_at >= '2025-06-01 12:00:00+00'::timestamptz) = %d (err=%v), want 7", geCastCount, err)
	}

	// Unified zoneless ISO-T layouts ('2024-01-01T10:00:00'::timestamp and TIMESTAMP '2024-01-01T10:00:00').
	wantISO := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	for _, expr := range []string{`'2024-01-01T10:00:00'::timestamp`, `TIMESTAMP '2024-01-01T10:00:00'`} {
		var got time.Time
		if err := db.QueryRow(`SELECT ` + expr).Scan(&got); err != nil || !got.Equal(wantISO) {
			t.Fatalf("SELECT %s = (%v, %v), want %v", expr, got, err, wantISO)
		}
	}

	// Folded TIMESTAMP literals preserve ExprCompare / ExprBetween / ExprIn index pushdown.
	var explainPlan string
	if err := db.QueryRow(`EXPLAIN SELECT id FROM ts_events WHERE occurred_at >= TIMESTAMP '2025-06-01 12:00:00+00'`).Scan(&explainPlan); err != nil {
		t.Fatalf("EXPLAIN range pushdown: %v", err)
	}
	if !strings.Contains(explainPlan, "idx_ts_events_at") && !strings.Contains(strings.ToLower(explainPlan), "index") {
		t.Fatalf("EXPLAIN lost index pushdown on TIMESTAMP literal predicate: %s", explainPlan)
	}
	var betweenCount, inCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at BETWEEN TIMESTAMP '2025-06-01 12:00:00+00' AND TIMESTAMP '2025-06-01 12:00:00.5+00'`).Scan(&betweenCount); err != nil || betweenCount != 4 {
		t.Fatalf("BETWEEN TIMESTAMP count = %d (err=%v), want 4", betweenCount, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_events WHERE occurred_at IN (TIMESTAMP '2025-06-01 12:00:00+00', '2025-06-01 12:00:00.5+00')`).Scan(&inCount); err != nil || inCount != 2 {
		t.Fatalf("IN TIMESTAMP count = %d (err=%v), want 2", inCount, err)
	}

	// Symmetric TIMESTAMPTZ insert-then-select parity (identical literal, bound string param, and TIMESTAMP literal).
	if _, err := db.Exec(`INSERT INTO ts_events (id, occurred_at) VALUES ('e-sym', '2024-01-01 10:00:00+00')`); err != nil {
		t.Fatalf("insert e-sym: %v", err)
	}
	var symID string
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = '2024-01-01 10:00:00+00'`).Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ literal equality got (%q, %v), want e-sym", symID, err)
	}
	symID = ""
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = $1`, "2024-01-01 10:00:00+00").Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ string param equality got (%q, %v), want e-sym", symID, err)
	}
	symID = ""
	if err := db.QueryRow(`SELECT id FROM ts_events WHERE occurred_at = TIMESTAMP '2024-01-01 10:00:00+00'`).Scan(&symID); err != nil || symID != "e-sym" {
		t.Fatalf("TIMESTAMPTZ typed literal equality got (%q, %v), want e-sym", symID, err)
	}

	// Symmetric TIMESTAMP WITHOUT TIME ZONE insert-then-select parity (plain string, TIMESTAMP literal, cast, and bound param).
	if _, err := db.Exec(`CREATE TABLE local_ts_events (id TEXT PRIMARY KEY, local_ts TIMESTAMP NOT NULL)`); err != nil {
		t.Fatalf("create local_ts_events: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_local_ts_events ON local_ts_events (local_ts)`); err != nil {
		t.Fatalf("create idx_local_ts_events: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_events (id, local_ts) VALUES ('l1', '2024-01-01 10:00:00')`); err != nil {
		t.Fatalf("insert local_ts_events: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"plain literal", `SELECT id FROM local_ts_events WHERE local_ts = '2024-01-01 10:00:00'`, nil},
		{"TIMESTAMP literal", `SELECT id FROM local_ts_events WHERE local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"ISO-T cast", `SELECT id FROM local_ts_events WHERE local_ts = '2024-01-01T10:00:00'::timestamp`, nil},
		{"string param", `SELECT id FROM local_ts_events WHERE local_ts = $1`, []any{"2024-01-01 10:00:00"}},
		{"time.Time param", `SELECT id FROM local_ts_events WHERE local_ts = $1`, []any{wantISO}},
	} {
		var gotID string
		if err := db.QueryRow(tc.sql, tc.args...).Scan(&gotID); err != nil || gotID != "l1" {
			t.Fatalf("TIMESTAMP WITHOUT TZ %s got (%q, %v), want l1", tc.name, gotID, err)
		}
	}
}

func TestCompatOLTPNumberedParametersEdgeCasesAndRuntimeSessionAPI(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-p", "Param WS"); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO projects (id, workspace_id, title, meta) VALUES ($1, $2, $3, $4::jsonb)`,
		"proj-p", "ws-p", "Dollar $1 Literal", `{"k1":"v1","k2":"v2"}`); err != nil {
		t.Fatalf("seed project: %v", err)
	}

	// 1. Out-of-order, repeated, string literal containing '$1', dollar-quoted string containing '$2',
	//    SQL comments containing '$9', and JSONB ?| operator alongside numbered parameters.
	var id, lit, dq string
	err := db.QueryRow(`
		SELECT id, '$1-literal', $$dollar-$2-quote$$ -- $9 comment
		/* $8 block comment */
		FROM projects
		WHERE workspace_id = $2 AND id = $1 AND meta ?| ARRAY['k1', 'missing'] AND id = $1
	`, "proj-p", "ws-p").Scan(&id, &lit, &dq)
	if err != nil {
		t.Fatalf("numbered params edge query: %v", err)
	}
	if id != "proj-p" || lit != "$1-literal" || dq != "dollar-$2-quote" {
		t.Fatalf("got (%q, %q, %q), want (proj-p, $1-literal, dollar-$2-quote)", id, lit, dq)
	}

	// 2. Multi-digit numbered parameters ($10, $11) out of order and repeated.
	var p11, p10, p1, p10Again string
	if err := db.QueryRow(
		`SELECT $11, $10, $1, $10 WHERE $2 = 'b' AND $3 = 'c' AND $4 = 'd' AND $5 = 'e' AND $6 = 'f' AND $7 = 'g' AND $8 = 'h' AND $9 = 'i'`,
		"a", "b", "c", "d", "e", "f", "g", "h", "i", "ten", "eleven",
	).Scan(&p11, &p10, &p1, &p10Again); err != nil {
		t.Fatalf("$10/$11 query: %v", err)
	}
	if p11 != "eleven" || p10 != "ten" || p1 != "a" || p10Again != "ten" {
		t.Fatalf("$10/$11 got (%q, %q, %q, %q)", p11, p10, p1, p10Again)
	}

	// 3. Mutation CTE with numbered parameters (including repeated $1 across CTE body and outer SELECT).
	var cteID, cteName string
	if err := db.QueryRow(`
		WITH inserted AS (
			INSERT INTO workspaces (id, name) VALUES ($1, $2) RETURNING id, name
		)
		SELECT id, name FROM inserted WHERE id = $1
	`, "ws-cte", "CTE Workspace").Scan(&cteID, &cteName); err != nil {
		t.Fatalf("mutation CTE with numbered params: %v", err)
	}
	if cteID != "ws-cte" || cteName != "CTE Workspace" {
		t.Fatalf("mutation CTE got (%q, %q), want (ws-cte, CTE Workspace)", cteID, cteName)
	}

	// 4. Reject $0, $1abc invalid suffix, mixed '?' / '$1', numbered gaps ($1, $3), and missing args.
	for _, badSQL := range []string{
		`SELECT id FROM projects WHERE id = $0`,
		`SELECT id FROM projects WHERE id = $1abc`,
		`SELECT id FROM projects WHERE id = $1 AND workspace_id = ?`,
		`SELECT $1, $3`,
	} {
		if _, err := db.Prepare(badSQL); err == nil {
			t.Fatalf("expected prepare error for %q", badSQL)
		}
	}
	if _, err := db.Query(`SELECT $1, $2`, "only-one"); err == nil {
		t.Fatalf("expected argument count error when $2 is referenced with 1 arg")
	}
	// Surplus arguments MUST be rejected on Query, Exec, and prepared statements (never silently dropped).
	if _, err := db.Query(`SELECT $1`, 1, 2); err == nil {
		t.Fatalf("expected argument count error for db.Query(SELECT $1, 1, 2)")
	}
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, 'x')`, "ws-surplus", "extra"); err == nil {
		t.Fatalf("expected argument count error for db.Exec with surplus argument")
	}
	surplusQueryStmt, err := db.Prepare(`SELECT $1`)
	if err != nil {
		t.Fatalf("prepare SELECT $1: %v", err)
	}
	defer surplusQueryStmt.Close()
	if _, err := surplusQueryStmt.Query(1, 2); err == nil {
		t.Fatalf("expected argument count error for stmt.Query(1, 2)")
	}
	surplusExecStmt, err := db.Prepare(`INSERT INTO workspaces (id, name) VALUES ($1, 'x')`)
	if err != nil {
		t.Fatalf("prepare INSERT $1: %v", err)
	}
	defer surplusExecStmt.Close()
	if _, err := surplusExecStmt.Exec("ws-surplus-2", "extra"); err == nil {
		t.Fatalf("expected argument count error for stmt.Exec with surplus argument")
	}
	// Quoted identifier containing embedded '$' (e.g. "a$b$") alongside numbered parameters.
	if _, err := db.Exec(`CREATE TABLE dollar_idents (id TEXT PRIMARY KEY, "a$b$" TEXT NOT NULL)`); err != nil {
		t.Fatalf("create dollar_idents: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dollar_idents (id, "a$b$") VALUES ($1, $2)`, "d1", "ok-dollar"); err != nil {
		t.Fatalf("insert dollar_idents: %v", err)
	}
	var gotDollarCol, gotParamVal string
	if err := db.QueryRow(`SELECT "a$b$", $1 FROM dollar_idents WHERE id = $2`, "p-ok", "d1").Scan(&gotDollarCol, &gotParamVal); err != nil {
		t.Fatalf("select \"a$b$\" with $1/$2: %v", err)
	}
	if gotDollarCol != "ok-dollar" || gotParamVal != "p-ok" {
		t.Fatalf("dollar_idents got (%q, %q), want (ok-dollar, p-ok)", gotDollarCol, gotParamVal)
	}

	// 4b. Same-connection consecutive numbered queries that rewrite to identical '?' text
	//     MUST never alias paramOrder or swap arguments.
	db.SetMaxOpenConns(1)
	var a1, a2, b1, b2 string
	if err := db.QueryRow(`SELECT $1, $2`, "first", "second").Scan(&a1, &a2); err != nil {
		t.Fatalf("SELECT $1, $2: %v", err)
	}
	if err := db.QueryRow(`SELECT $2, $1`, "first", "second").Scan(&b1, &b2); err != nil {
		t.Fatalf("SELECT $2, $1: %v", err)
	}
	if a1 != "first" || a2 != "second" || b1 != "second" || b2 != "first" {
		t.Fatalf("same-conn $1/$2 vs $2/$1 got (%q,%q) then (%q,%q)", a1, a2, b1, b2)
	}
	var eqSame, eqDiff bool
	if err := db.QueryRow(`SELECT $1 = $1`, "x").Scan(&eqSame); err != nil || !eqSame {
		t.Fatalf("SELECT $1 = $1 got (%v, %v), want (true, nil)", eqSame, err)
	}
	if err := db.QueryRow(`SELECT $1 = $2`, "x", "y").Scan(&eqDiff); err != nil || eqDiff {
		t.Fatalf("SELECT $1 = $2 got (%v, %v), want (false, nil)", eqDiff, err)
	}

	// 5. Direct runtime Session API: NumParams, ParamKind, ParamType, conflicting repeated kind rejection,
	//    and CaptureMutationInto with repeated numbered parameters.
	dbPath := filepath.Join(t.TempDir(), "runtime_params.vdb")
	rawDB, err := vdbdriver.Open(dbPath)
	if err != nil {
		t.Fatalf("driver.Open: %v", err)
	}
	defer rawDB.Close()
	sess, err := rawDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	for _, ddl := range []string{
		`CREATE TABLE kv (id TEXT PRIMARY KEY, val TEXT NOT NULL)`,
		`INSERT INTO kv (id, val) VALUES ('k1', 'v1')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	repPrep, err := sess.Prepare(ctx, `UPDATE kv SET val = $2 WHERE id = $1 OR val = $2`)
	if err != nil {
		t.Fatalf("Session.Prepare repeated numbered params: %v", err)
	}
	if got := repPrep.NumParams(); got != 2 {
		t.Fatalf("Prepared.NumParams() = %d, want 2", got)
	}
	if repPrep.ParamKind(0) != vdbdriver.ParamScalar || repPrep.ParamKind(1) != vdbdriver.ParamScalar {
		t.Fatalf("ParamKinds = (%v, %v), want (ParamScalar, ParamScalar)", repPrep.ParamKind(0), repPrep.ParamKind(1))
	}
	captured := 0
	if err := repPrep.CaptureMutationInto(ctx, []any{"k1", "v2"}, func(key, doc []byte) error {
		captured++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationInto repeated numbered params: %v", err)
	}
	if captured != 1 {
		t.Fatalf("CaptureMutationInto captured %d rows, want 1", captured)
	}
	// Surplus arguments MUST be rejected across Prepared.Exec, CaptureMutationInto, CaptureMutationImagesInto, and Prepared.Query.
	if _, err := repPrep.Exec(ctx, []any{"k1", "v2", "extra"}); err == nil {
		t.Fatalf("expected argument count error for Prepared.Exec with surplus arg")
	}
	if err := repPrep.CaptureMutationInto(ctx, []any{"k1", "v2", "extra"}, func(key, doc []byte) error {
		return nil
	}); err == nil {
		t.Fatalf("expected argument count error for Prepared.CaptureMutationInto with surplus arg")
	}
	if err := repPrep.CaptureMutationImagesInto(ctx, []any{"k1", "v2", "extra"}, func(key, before, after []byte) error {
		return nil
	}); err == nil {
		t.Fatalf("expected argument count error for Prepared.CaptureMutationImagesInto with surplus arg")
	}
	_ = repPrep.Close()

	selPrep, err := sess.Prepare(ctx, `SELECT $1`)
	if err != nil {
		t.Fatalf("Session.Prepare SELECT $1: %v", err)
	}
	if _, err := selPrep.Query(ctx, []any{1, 2}); err == nil {
		t.Fatalf("expected argument count error for Prepared.Query(SELECT $1, 1, 2)")
	}
	_ = selPrep.Close()

	// Conflicting document vs scalar kind on the same numbered parameter MUST be rejected at prepare.
	if _, err := sess.Prepare(ctx, `INSERT INTO kv VALUES ($1) ON CONFLICT (id) DO UPDATE SET val = $1`); err == nil {
		t.Fatalf("expected prepare error when $1 is used as both JSON document and scalar")
	}
}

func TestCompatOLTPDMLTimestampParamSlotsAndCanonicalParity(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// 1. DML param slot accuracy: UPDATE/DELETE/ON CONFLICT must canonicalize ONLY
	//    timestamp comparison parameters and NEVER rewrite date-shaped TEXT column values.
	if _, err := db.Exec(`CREATE TABLE ts_notes (id TEXT PRIMARY KEY, note TEXT NOT NULL, occurred_at TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create ts_notes: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_notes (id, note, occurred_at) VALUES ('n1', 'initial', '2024-06-01 10:00:00+00')`); err != nil {
		t.Fatalf("seed ts_notes n1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_notes (id, note, occurred_at) VALUES ('n2', 'early', '2024-05-01 10:00:00+00')`); err != nil {
		t.Fatalf("seed ts_notes n2: %v", err)
	}

	// 1a. Numbered $1/$2 UPDATE: $1 is date-shaped TEXT note, $2 is non-canonical TIMESTAMPTZ predicate.
	res, err := db.Exec(`UPDATE ts_notes SET note = $1 WHERE occurred_at >= $2`, "2024-01-01", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE $1/$2: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE $1/$2 RowsAffected = %d, want 1", n)
	}
	var gotNote string
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-01" {
		t.Fatalf("UPDATE $1/$2 note = (%q, %v), want literal '2024-01-01'", gotNote, err)
	}

	// 1b. Positional '?' UPDATE: ?#0 is date-shaped TEXT note, ?#1 is non-canonical TIMESTAMPTZ predicate.
	res, err = db.Exec(`UPDATE ts_notes SET note = ? WHERE occurred_at >= ?`, "2024-01-02", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE ?/?: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE ?/? RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-02" {
		t.Fatalf("UPDATE ?/? note = (%q, %v), want literal '2024-01-02'", gotNote, err)
	}

	// 1c. Reversed $2/$1 UPDATE.
	res, err = db.Exec(`UPDATE ts_notes SET note = $2 WHERE occurred_at >= $1`, "2024-06-01 10:00:00+00", "2024-01-03")
	if err != nil {
		t.Fatalf("UPDATE $2/$1: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE $2/$1 RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-03" {
		t.Fatalf("UPDATE $2/$1 note = (%q, %v), want literal '2024-01-03'", gotNote, err)
	}

	// 1d. Repeated $1 in BOTH TEXT SET and TIMESTAMPTZ WHERE: SET stays raw literal while WHERE canonicalizes!
	res, err = db.Exec(`UPDATE ts_notes SET note = $1 WHERE occurred_at >= $1`, "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("UPDATE repeated $1: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE repeated $1 RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-06-01 10:00:00+00" {
		t.Fatalf("UPDATE repeated $1 note = (%q, %v), want raw '2024-06-01 10:00:00+00'", gotNote, err)
	}

	// 1e. INSERT ... ON CONFLICT DO UPDATE SET note = $4 WHERE ts_notes.occurred_at >= $5.
	res, err = db.Exec(`
		INSERT INTO ts_notes (id, note, occurred_at) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET note = $4 WHERE ts_notes.occurred_at >= $5
	`, "n1", "ignored", "2024-06-01 10:00:00+00", "2024-01-04", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("ON CONFLICT WHERE timestamp param: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("ON CONFLICT WHERE RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-04" {
		t.Fatalf("ON CONFLICT note = (%q, %v), want literal '2024-01-04'", gotNote, err)
	}

	// 1e-2. INSERT ... SELECT ... WHERE occurred_at >= $2 ON CONFLICT (id) DO UPDATE SET note = $3 WHERE ts_notes.occurred_at >= $4.
	res, err = db.Exec(`
		INSERT INTO ts_notes (id, note, occurred_at)
		SELECT id, $1, occurred_at FROM ts_notes WHERE occurred_at >= $2
		ON CONFLICT (id) DO UPDATE SET note = $3 WHERE ts_notes.occurred_at >= $4
	`, "2024-01-09", "2024-06-01 10:00:00+00", "2024-01-05", "2024-06-01 10:00:00+00")
	if err != nil {
		t.Fatalf("INSERT SELECT ON CONFLICT WHERE timestamp params: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("INSERT SELECT ON CONFLICT RowsAffected = %d, want 1", n)
	}
	if err := db.QueryRow(`SELECT note FROM ts_notes WHERE id = 'n1'`).Scan(&gotNote); err != nil || gotNote != "2024-01-05" {
		t.Fatalf("INSERT SELECT ON CONFLICT note = (%q, %v), want literal '2024-01-05'", gotNote, err)
	}

	// 1f. 3-level nested subquery with params at every level (zero cumulative paramBase double-counting).
	var nestedID string
	if err := db.QueryRow(`
		SELECT id FROM ts_notes
		WHERE note = $1
		  AND id IN (
		    SELECT id FROM ts_notes
		    WHERE occurred_at >= $2
		      AND id IN (
		        SELECT id FROM ts_notes
		        WHERE note <> $3 AND occurred_at <= $4
		      )
		  )
	`, "2024-01-05", "2024-06-01 09:00:00+00", "2024-01-01", "2024-06-01 11:00:00+00").Scan(&nestedID); err != nil || nestedID != "n1" {
		t.Fatalf("3-level nested subquery got (%q, %v), want n1", nestedID, err)
	}

	// 1g. LIKE predicate on timestamp column is NOT rewritten as a comparison.
	var likeID string
	if err := db.QueryRow(`SELECT id FROM ts_notes WHERE occurred_at LIKE '2024-06-01%'`).Scan(&likeID); err != nil || likeID != "n1" {
		t.Fatalf("LIKE on timestamp column got (%q, %v), want n1", likeID, err)
	}

	// 1h. DELETE with text + timestamp params.
	res, err = db.Exec(`DELETE FROM ts_notes WHERE note = $1 AND occurred_at >= $2`, "early", "2024-05-01 10:00:00+00")
	if err != nil {
		t.Fatalf("DELETE with text+timestamp params: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE RowsAffected = %d, want 1", n)
	}

	// 2. Write coercion runs BEFORE PK extraction for both TIMESTAMPTZ and TIMESTAMP WITHOUT TIME ZONE.
	if _, err := db.Exec(`CREATE TABLE ts_pk (ts TIMESTAMPTZ PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create ts_pk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_pk (ts, v) VALUES ('2024-01-01 10:00:00+00', 'first')`); err != nil {
		t.Fatalf("insert ts_pk first: %v", err)
	}
	_, dupTZErr := db.Exec(`INSERT INTO ts_pk (ts, v) VALUES ('2024-01-01T10:00:00Z', 'dup')`)
	if !errors.Is(dupTZErr, vdbdriver.ErrDuplicatePrimaryKey) {
		t.Fatalf("TIMESTAMPTZ PK duplicate with alternate spelling err = %v, want ErrDuplicatePrimaryKey", dupTZErr)
	}

	if _, err := db.Exec(`CREATE TABLE local_ts_pk (ts TIMESTAMP PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create local_ts_pk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_pk (ts, v) VALUES ('2024-01-01 10:00:00', 'first')`); err != nil {
		t.Fatalf("insert local_ts_pk first: %v", err)
	}
	_, dupLocalErr := db.Exec(`INSERT INTO local_ts_pk (ts, v) VALUES ('2024-01-01T10:00:00Z', 'dup')`)
	if !errors.Is(dupLocalErr, vdbdriver.ErrDuplicatePrimaryKey) {
		t.Fatalf("TIMESTAMP PK duplicate with alternate spelling err = %v, want ErrDuplicatePrimaryKey", dupLocalErr)
	}

	// 3. Single-spelling TIMESTAMP WITHOUT TIME ZONE parity across derived tables, CTEs,
	//    explicit CTE column aliases, column::timestamp casts, and mutation CTEs.
	if _, err := db.Exec(`CREATE TABLE local_ts_ext (id TEXT PRIMARY KEY, local_ts TIMESTAMP NOT NULL, raw_ts TEXT NOT NULL)`); err != nil {
		t.Fatalf("create local_ts_ext: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO local_ts_ext (id, local_ts, raw_ts) VALUES ('l1', '2024-01-01 10:00:00', '2024-01-01 10:00:00')`); err != nil {
		t.Fatalf("seed local_ts_ext: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"derived TIMESTAMP literal", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"derived plain literal", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = '2024-01-01 10:00:00'`, nil},
		{"derived string param", `SELECT id FROM (SELECT * FROM local_ts_ext) s WHERE s.local_ts = $1`, []any{"2024-01-01 10:00:00"}},
		{"CTE TIMESTAMP literal", `WITH c AS (SELECT * FROM local_ts_ext) SELECT id FROM c WHERE local_ts = TIMESTAMP '2024-01-01 10:00:00'`, nil},
		{"CTE aliased col param", `WITH c(cid, cts) AS (SELECT id, local_ts FROM local_ts_ext) SELECT cid FROM c WHERE cts = $1`, []any{"2024-01-01 10:00:00"}},
		{"other_col::timestamp", `SELECT id FROM local_ts_ext WHERE local_ts >= raw_ts::timestamp`, nil},
		{"param::timestamp", `SELECT id FROM local_ts_ext WHERE local_ts = $1::timestamp`, []any{"2024-01-01 10:00:00"}},
	} {
		var id string
		if err := db.QueryRow(tc.sql, tc.args...).Scan(&id); err != nil || id != "l1" {
			t.Fatalf("%s got (%q, %v), want l1", tc.name, id, err)
		}
	}

	// Mutation CTE returning timestamp column + filtering outer SELECT on the same non-canonical timestamp param.
	var mutID string
	var mutTS time.Time
	if err := db.QueryRow(`
		WITH u AS (
			UPDATE local_ts_ext SET raw_ts = 'updated' WHERE local_ts = $1 RETURNING id, local_ts
		)
		SELECT id, local_ts FROM u WHERE local_ts = $1
	`, "2024-01-01 10:00:00").Scan(&mutID, &mutTS); err != nil {
		t.Fatalf("mutation CTE timestamp predicate: %v", err)
	}
	wantMutTS := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	if mutID != "l1" || !mutTS.Equal(wantMutTS) {
		t.Fatalf("mutation CTE got (%q, %v), want (l1, %v)", mutID, mutTS, wantMutTS)
	}

	// 4. Generated timestamp column receives post-generation canonicalization.
	if _, err := db.Exec(`CREATE TABLE gen_ts_events (id TEXT PRIMARY KEY, raw_ts TEXT NOT NULL, computed_ts TIMESTAMPTZ GENERATED ALWAYS AS (raw_ts) STORED)`); err != nil {
		t.Fatalf("create gen_ts_events: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gen_ts_events (id, raw_ts) VALUES ('g1', '2024-05-01 08:30:00+00')`); err != nil {
		t.Fatalf("insert gen_ts_events: %v", err)
	}
	var genID string
	var genTS time.Time
	if err := db.QueryRow(`SELECT id, computed_ts FROM gen_ts_events WHERE computed_ts = TIMESTAMP '2024-05-01 08:30:00+00'`).Scan(&genID, &genTS); err != nil {
		t.Fatalf("select generated timestamp column: %v", err)
	}
	wantGenTS := time.Date(2024, 5, 1, 8, 30, 0, 0, time.UTC)
	if genID != "g1" || !genTS.Equal(wantGenTS) {
		t.Fatalf("generated timestamp got (%q, %v), want (g1, %v)", genID, genTS, wantGenTS)
	}

	// 5. Temp table timestamp write coercion (no hasGeneratedColumns guard skipping coercion).
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_ts_events (id TEXT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create temp table: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO tmp_ts_events (id, ts) VALUES ('t1', '2024-05-01 08:30:00+00')`); err != nil {
		t.Fatalf("insert temp table: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE tmp_ts_events SET ts = '2024-05-02 09:45:00+00' WHERE ts = TIMESTAMP '2024-05-01 08:30:00+00'`); err != nil {
		t.Fatalf("update temp table: %v", err)
	}
	var tmpID string
	if err := conn.QueryRowContext(ctx, `SELECT id FROM tmp_ts_events WHERE ts = TIMESTAMP '2024-05-02 09:45:00+00'`).Scan(&tmpID); err != nil || tmpID != "t1" {
		t.Fatalf("select temp table coerced timestamp got (%q, %v), want t1", tmpID, err)
	}

	// 6. Direct runtime Session CaptureMutationInto & CaptureMutationImagesInto with DML timestamp params.
	capPath := filepath.Join(t.TempDir(), "ts_capture.vdb")
	capDB, err := vdbdriver.Open(capPath)
	if err != nil {
		t.Fatalf("driver.Open capDB: %v", err)
	}
	defer capDB.Close()
	capSess, err := capDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession capDB: %v", err)
	}
	defer capSess.Close()
	for _, stmtSQL := range []string{
		`CREATE TABLE ts_cap (id TEXT PRIMARY KEY, note TEXT NOT NULL, occurred_at TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO ts_cap (id, note, occurred_at) VALUES ('c1', 'init', '2024-06-01 10:00:00+00')`,
	} {
		p, err := capSess.Prepare(ctx, stmtSQL)
		if err != nil {
			t.Fatalf("prepare %q: %v", stmtSQL, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", stmtSQL, err)
		}
		_ = p.Close()
	}
	capUpd, err := capSess.Prepare(ctx, `UPDATE ts_cap SET note = $1 WHERE occurred_at >= $2`)
	if err != nil {
		t.Fatalf("prepare capUpd: %v", err)
	}
	defer capUpd.Close()
	capCount := 0
	if err := capUpd.CaptureMutationInto(ctx, []any{"2024-01-01", "2024-06-01 10:00:00+00"}, func(key, doc []byte) error {
		capCount++
		return nil
	}); err != nil {
		t.Fatalf("CaptureMutationInto ts_cap: %v", err)
	}
	if capCount != 1 {
		t.Fatalf("CaptureMutationInto captured %d rows, want 1", capCount)
	}
	imgCount := 0
	var afterDoc map[string]any
	if err := capUpd.CaptureMutationImagesInto(ctx, []any{"2024-01-01", "2024-06-01 10:00:00+00"}, func(key, before, after []byte) error {
		imgCount++
		return json.Unmarshal(after, &afterDoc)
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto ts_cap: %v", err)
	}
	if imgCount != 1 || afterDoc["note"] != "2024-01-01" {
		t.Fatalf("CaptureMutationImagesInto got count=%d after=%v, want count=1 note=2024-01-01", imgCount, afterDoc)
	}
}

func TestCompatOLTPTransactionsParameterizedCRUDAndReopenDurability(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "durable_oltp.vdb")

	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	applyCompatOLTPSchema(t, db)

	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-1", "Workspace One"); err != nil {
		t.Fatalf("insert ws-1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO workspaces (id, name) VALUES ($1, $2)`, "ws-2", "Workspace Two"); err != nil {
		t.Fatalf("insert ws-2: %v", err)
	}

	// 1. Rollback transaction must leave no trace.
	txRoll, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback: %v", err)
	}
	if _, err := txRoll.ExecContext(ctx, `INSERT INTO projects (id, workspace_id, title) VALUES ($1, $2, $3)`, "proj-rolled-back", "ws-1", "Transient"); err != nil {
		t.Fatalf("txRoll insert: %v", err)
	}
	if err := txRoll.Rollback(); err != nil {
		t.Fatalf("txRoll.Rollback: %v", err)
	}
	var rolledCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM projects WHERE id = $1`, "proj-rolled-back").Scan(&rolledCount); err != nil || rolledCount != 0 {
		t.Fatalf("rolled-back row count = %d (err=%v), want 0", rolledCount, err)
	}

	// 2. Committed transaction persists project + nested summary/timeline + feedback.
	txCommit, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx commit: %v", err)
	}
	if _, err := txCommit.ExecContext(ctx, `
		INSERT INTO projects (id, workspace_id, title, status, meta, summary, timeline)
		VALUES ($1, $2, $3, 'active', $4::jsonb, $5::jsonb, $6::jsonb)
	`, "proj-durable", "ws-1", "Initial Title", `{"tier":"pro"}`, `{"items":3}`, `[{"step":1,"label":"created"}]`); err != nil {
		t.Fatalf("txCommit insert project: %v", err)
	}
	var fbID1 int64
	if err := txCommit.QueryRowContext(ctx, `
		INSERT INTO feedback_entries (workspace_id, user_id, rating, category, comment, meta)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb)
		RETURNING id
	`, "ws-1", "user-1", 1, "speed", "fast embedded queries", `{"ms":4}`).Scan(&fbID1); err != nil {
		t.Fatalf("txCommit insert feedback: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("txCommit.Commit: %v", err)
	}

	// 3. Parameterized tenant-scoped UPDATE & DELETE (cross-tenant -> 0 rows, owner -> 1 row).
	res, err := db.Exec(`UPDATE projects SET title = $3, updated_at = NOW() WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-2", "Unauthorized")
	if err != nil {
		t.Fatalf("cross-tenant UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("cross-tenant UPDATE RowsAffected = %d, want 0", n)
	}
	res, err = db.Exec(`UPDATE projects SET title = $3, updated_at = NOW() WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-1", "Updated Title")
	if err != nil {
		t.Fatalf("owner UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("owner UPDATE RowsAffected = %d, want 1", n)
	}

	if _, err := db.Exec(`INSERT INTO subscriptions (id, workspace_id, item_key) VALUES ($1, $2, $3)`, "sub-del", "ws-1", "key-1"); err != nil {
		t.Fatalf("insert subscription: %v", err)
	}
	res, err = db.Exec(`DELETE FROM subscriptions WHERE id = $1 AND workspace_id = $2`, "sub-del", "ws-2")
	if err != nil {
		t.Fatalf("cross-tenant DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("cross-tenant DELETE RowsAffected = %d, want 0", n)
	}
	res, err = db.Exec(`DELETE FROM subscriptions WHERE id = $1 AND workspace_id = $2`, "sub-del", "ws-1")
	if err != nil {
		t.Fatalf("owner DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("owner DELETE RowsAffected = %d, want 1", n)
	}

	// 4. Close and reopen the on-disk VibeDB database, verify full durability and continued BIGSERIAL progression.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	reopened, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("reopen sql.Open: %v", err)
	}
	defer reopened.Close()

	// Re-applying IF NOT EXISTS DDL after reopen must remain clean.
	applyCompatOLTPSchema(t, reopened)

	var title, summaryJSON, timelineJSON string
	if err := reopened.QueryRow(`SELECT title, summary, timeline FROM projects WHERE id = $1 AND workspace_id = $2`, "proj-durable", "ws-1").
		Scan(&title, &summaryJSON, &timelineJSON); err != nil {
		t.Fatalf("reopen read project: %v", err)
	}
	if title != "Updated Title" {
		t.Fatalf("reopen title = %q, want Updated Title", title)
	}
	var timeline []map[string]any
	if err := json.Unmarshal([]byte(timelineJSON), &timeline); err != nil || len(timeline) != 1 {
		t.Fatalf("reopen timeline = %q (err=%v), want 1-element array", timelineJSON, err)
	}

	// Verify deleted subscription stays deleted.
	var subCount int
	if err := reopened.QueryRow(`SELECT COUNT(*) FROM subscriptions WHERE id = $1`, "sub-del").Scan(&subCount); err != nil || subCount != 0 {
		t.Fatalf("reopen deleted subscription count = %d (err=%v), want 0", subCount, err)
	}

	// Verify BIGSERIAL continues past persisted id without collision.
	var fbID2 int64
	if err := reopened.QueryRow(`
		INSERT INTO feedback_entries (workspace_id, user_id, rating, category, comment)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id
	`, "ws-1", "user-2", 0, "ux", "post-reopen").Scan(&fbID2); err != nil {
		t.Fatalf("post-reopen BIGSERIAL insert: %v", err)
	}
	if fbID2 <= fbID1 {
		t.Fatalf("post-reopen BIGSERIAL id = %d, want > %d", fbID2, fbID1)
	}
}

func TestCompatOLTPTimestampValidationPrecisionOffsetsQuotedSyntheticAndWalkerEdgeCases(t *testing.T) {
	ctx := context.Background()
	db, _ := openCompatOLTPDB(t)

	// 1. Unparseable values ('garbage', 'infinity', '-infinity', bare number 12345) MUST error
	//    on BOTH TIMESTAMP and TIMESTAMPTZ columns (and on generated TIMESTAMPTZ columns).
	if _, err := db.Exec(`
		CREATE TABLE ts_strict (
			id TEXT PRIMARY KEY,
			local_ts TIMESTAMP,
			aware_ts TIMESTAMPTZ
		)
	`); err != nil {
		t.Fatalf("create ts_strict: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"garbage TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b1', 'garbage')`},
		{"infinity TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b2', 'infinity')`},
		{"-infinity TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b3', '-infinity')`},
		{"bare number TIMESTAMPTZ", `INSERT INTO ts_strict (id, aware_ts) VALUES ('b4', 12345)`},
		{"garbage TIMESTAMP", `INSERT INTO ts_strict (id, local_ts) VALUES ('b5', 'garbage')`},
		{"infinity TIMESTAMP", `INSERT INTO ts_strict (id, local_ts) VALUES ('b6', 'infinity')`},
		{"bare number TIMESTAMP", `INSERT INTO ts_strict (id, local_ts) VALUES ('b7', 12345)`},
	} {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Fatalf("expected error for %s (%s)", tc.name, tc.sql)
		}
	}
	var strictCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ts_strict`).Scan(&strictCount); err != nil || strictCount != 0 {
		t.Fatalf("ts_strict count after invalid inserts = %d (err=%v), want 0", strictCount, err)
	}
	// Nullable timestamp columns still accept NULL.
	if _, err := db.Exec(`INSERT INTO ts_strict (id, local_ts, aware_ts) VALUES ('ok-null', NULL, NULL)`); err != nil {
		t.Fatalf("insert NULL into nullable timestamp columns: %v", err)
	}
	// Generated TIMESTAMPTZ column producing 'garbage' must also fail.
	if _, err := db.Exec(`CREATE TABLE ts_gen_strict (id TEXT PRIMARY KEY, raw TEXT NOT NULL, ts TIMESTAMPTZ GENERATED ALWAYS AS (raw) STORED)`); err != nil {
		t.Fatalf("create ts_gen_strict: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ts_gen_strict (id, raw) VALUES ('g-bad', 'garbage')`); err == nil {
		t.Fatalf("expected error for generated TIMESTAMPTZ column evaluating to 'garbage'")
	}

	// 2. Precision types: TIMESTAMP(3), TIMESTAMPTZ(6), TIMESTAMP(6) WITH TIME ZONE, TIMESTAMP(0) WITHOUT TIME ZONE.
	if _, err := db.Exec(`
		CREATE TABLE ts_precision (
			id TEXT PRIMARY KEY,
			t3 TIMESTAMP(3) NOT NULL,
			tz6 TIMESTAMPTZ(6) NOT NULL,
			twtz TIMESTAMP(6) WITH TIME ZONE NOT NULL,
			twotz TIMESTAMP(0) WITHOUT TIME ZONE NOT NULL
		)
	`); err != nil {
		t.Fatalf("create ts_precision: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO ts_precision (id, t3, tz6, twtz, twotz)
		VALUES ('p1', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00', '2024-06-01 14:30:00+02:00')
	`); err != nil {
		t.Fatalf("insert ts_precision: %v", err)
	}
	var gotT3, gotTZ6, gotTWTZ, gotTWOTZ time.Time
	if err := db.QueryRow(`SELECT t3, tz6, twtz, twotz FROM ts_precision WHERE id = 'p1'`).Scan(&gotT3, &gotTZ6, &gotTWTZ, &gotTWOTZ); err != nil {
		t.Fatalf("select ts_precision: %v", err)
	}
	// Offset semantics: TIMESTAMP WITHOUT TIME ZONE strips +02:00 (stays 14:30); TIMESTAMPTZ shifts +02:00 to UTC (12:30).
	wantStripped := time.Date(2024, 6, 1, 14, 30, 0, 0, time.UTC)
	wantShifted := time.Date(2024, 6, 1, 12, 30, 0, 0, time.UTC)
	if !gotT3.Equal(wantStripped) || !gotTWOTZ.Equal(wantStripped) {
		t.Fatalf("TIMESTAMP WITHOUT TZ precision cols = (%v, %v), want wall-clock %v", gotT3, gotTWOTZ, wantStripped)
	}
	if !gotTZ6.Equal(wantShifted) || !gotTWTZ.Equal(wantShifted) {
		t.Fatalf("TIMESTAMPTZ precision cols = (%v, %v), want UTC-shifted %v", gotTZ6, gotTWTZ, wantShifted)
	}
	var precID string
	if err := db.QueryRow(`
		SELECT id FROM ts_precision
		WHERE t3 = $1 AND tz6 = $2 AND twtz = $3 AND twotz = $4
	`, "2024-06-01 14:30:00+02:00", "2024-06-01 14:30:00+02:00", "2024-06-01T12:30:00Z", "2024-06-01 14:30:00").Scan(&precID); err != nil || precID != "p1" {
		t.Fatalf("ts_precision predicate parity got (%q, %v), want p1", precID, err)
	}

	// 3. Quoted column names containing '/' and '~' (RFC 6901 pointer unescaping/escaping).
	if _, err := db.Exec(`
		CREATE TABLE quoted_ts_cols (
			id TEXT PRIMARY KEY,
			"a/b" TIMESTAMPTZ NOT NULL,
			"a~b" TIMESTAMP NOT NULL DEFAULT '2024-06-01 10:00:00+02:00'
		)
	`); err != nil {
		t.Fatalf("create quoted_ts_cols: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO quoted_ts_cols (id, "a/b") VALUES ('q1', '2024-06-01 14:30:00+02:00')`); err != nil {
		t.Fatalf("insert quoted_ts_cols: %v", err)
	}
	var qID string
	var qSlash, qTilde time.Time
	if err := db.QueryRow(`
		SELECT id, "a/b", "a~b" FROM (SELECT * FROM quoted_ts_cols) d
		WHERE d."a/b" = $1 AND d."a~b" = $2
	`, "2024-06-01T12:30:00Z", "2024-06-01 10:00:00").Scan(&qID, &qSlash, &qTilde); err != nil {
		t.Fatalf("select quoted_ts_cols through derived *: %v", err)
	}
	if qID != "q1" || !qSlash.Equal(wantShifted) || !qTilde.Equal(time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("quoted_ts_cols got (%q, %v, %v)", qID, qSlash, qTilde)
	}

	// 4. Synthetic row-id table (no PRIMARY KEY, UNIQUE arbiter) with ON CONFLICT DO UPDATE:
	//    verifies generated column recomputation, CHECK enforcement, NOT NULL validation,
	//    timestamp coercion, and CaptureMutationImagesInto.
	if _, err := db.Exec(`
		CREATE TABLE synth_unique_tbl (
			code TEXT NOT NULL UNIQUE,
			score INTEGER NOT NULL CHECK (score >= 0),
			doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED,
			updated_at TIMESTAMPTZ NOT NULL
		)
	`); err != nil {
		t.Fatalf("create synth_unique_tbl: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 5, '2024-06-01 10:00:00+00')
	`); err != nil {
		t.Fatalf("seed synth_unique_tbl: %v", err)
	}
	// Valid conflict update recomputes generated column and canonicalizes updated_at.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 12, '2024-06-02 12:00:00+02:00')
		ON CONFLICT (code) DO UPDATE SET score = EXCLUDED.score, updated_at = EXCLUDED.updated_at
	`); err != nil {
		t.Fatalf("synth_unique_tbl valid ON CONFLICT DO UPDATE: %v", err)
	}
	var synthScore, synthDoubled int
	var synthUpdated time.Time
	if err := db.QueryRow(`SELECT score, doubled, updated_at FROM synth_unique_tbl WHERE code = 'u1'`).Scan(&synthScore, &synthDoubled, &synthUpdated); err != nil {
		t.Fatalf("read synth_unique_tbl: %v", err)
	}
	wantSynthTS := time.Date(2024, 6, 2, 10, 0, 0, 0, time.UTC)
	if synthScore != 12 || synthDoubled != 24 || !synthUpdated.Equal(wantSynthTS) {
		t.Fatalf("synth_unique_tbl got (%d, %d, %v), want (12, 24, %v)", synthScore, synthDoubled, synthUpdated, wantSynthTS)
	}
	// CHECK violation on conflict update MUST fail and preserve existing row.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 1, '2024-06-03 10:00:00+00')
		ON CONFLICT (code) DO UPDATE SET score = -5
	`); err == nil {
		t.Fatalf("expected CHECK constraint error on synthetic row-id ON CONFLICT DO UPDATE")
	}
	// NOT NULL / schema validation violation on conflict update MUST fail.
	if _, err := db.Exec(`
		INSERT INTO synth_unique_tbl (code, score, updated_at)
		VALUES ('u1', 1, '2024-06-03 10:00:00+00')
		ON CONFLICT (code) DO UPDATE SET score = NULL
	`); err == nil {
		t.Fatalf("expected NOT NULL validation error on synthetic row-id ON CONFLICT DO UPDATE")
	}
	if err := db.QueryRow(`SELECT score, doubled FROM synth_unique_tbl WHERE code = 'u1'`).Scan(&synthScore, &synthDoubled); err != nil || synthScore != 12 || synthDoubled != 24 {
		t.Fatalf("synth_unique_tbl corrupted after rejected updates: (%d, %d, err=%v)", synthScore, synthDoubled, err)
	}

	// CaptureMutationImagesInto on synthetic row-id table with ON CONFLICT (code) DO UPDATE.
	synthPath := filepath.Join(t.TempDir(), "synth_capture.vdb")
	synthDB, err := vdbdriver.Open(synthPath)
	if err != nil {
		t.Fatalf("driver.Open synthDB: %v", err)
	}
	defer synthDB.Close()
	synthSess, err := synthDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession synthDB: %v", err)
	}
	defer synthSess.Close()
	for _, ddl := range []string{
		`CREATE TABLE synth_cap (code TEXT NOT NULL UNIQUE, score INTEGER NOT NULL CHECK (score >= 0), doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED)`,
		`INSERT INTO synth_cap (code, score) VALUES ('c1', 7)`,
	} {
		p, err := synthSess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare synth_cap %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec synth_cap %q: %v", ddl, err)
		}
		_ = p.Close()
	}
	capUpsert, err := synthSess.Prepare(ctx, `INSERT INTO synth_cap (code, score) VALUES ($1, $2) ON CONFLICT (code) DO UPDATE SET score = EXCLUDED.score`)
	if err != nil {
		t.Fatalf("prepare capUpsert: %v", err)
	}
	defer capUpsert.Close()
	capSeen := 0
	var capAfter map[string]any
	if err := capUpsert.CaptureMutationImagesInto(ctx, []any{"c1", int64(9)}, func(key, before, after []byte) error {
		capSeen++
		return json.Unmarshal(after, &capAfter)
	}); err != nil {
		t.Fatalf("CaptureMutationImagesInto synthetic row-id upsert: %v", err)
	}
	if capSeen != 1 || capAfter["doubled"] != float64(18) {
		t.Fatalf("synth CaptureMutationImagesInto got count=%d after=%v, want count=1 doubled=18", capSeen, capAfter)
	}

	// 5. Missing canonicalization cases:
	//    (a) scalar subqueries in SELECT list, WHERE, and INSERT VALUES;
	//    (b) correlated subquery referencing outer timestamp;
	//    (c) BETWEEN and IN with timestamp column on scalar left side & param BETWEEN start_ts AND end_ts;
	//    (d) null-safe IS [NOT] DISTINCT FROM;
	//    (e) []byte and *[]byte parameter arguments;
	//    (f) CTE column alias list over UNION ALL;
	//    (g) derived table column alias list typed refusal;
	//    (h) strict 3-level nested subquery equality at every level.
	if _, err := db.Exec(`
		CREATE TABLE walker_events (
			id TEXT PRIMARY KEY,
			note TEXT NOT NULL,
			start_ts TIMESTAMPTZ NOT NULL,
			end_ts TIMESTAMPTZ NOT NULL,
			local_ts TIMESTAMP
		)
	`); err != nil {
		t.Fatalf("create walker_events: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO walker_events (id, note, start_ts, end_ts, local_ts) VALUES
		('w1', '2024-06-01', '2024-06-01 10:00:00+00', '2024-06-01 12:00:00+00', '2024-06-01 14:30:00'),
		('w2', '2024-06-02', '2024-06-02 10:00:00+00', '2024-06-02 12:00:00+00', NULL)
	`); err != nil {
		t.Fatalf("seed walker_events: %v", err)
	}

	// 5a. Subquery inside SELECT list + scalar subquery compared against param + INSERT/UPDATE scalar subqueries.
	// Use offset-bearing "+02:00" equality strings so uncanonicalized params would fail to match canonical UTC storage.
	var selSubID string
	var selSubCnt int
	if err := db.QueryRow(`
		SELECT id, (SELECT COUNT(*) FROM walker_events e WHERE e.start_ts = $1)
		FROM walker_events
		WHERE note = $2
	`, "2024-06-02 12:00:00+02:00", "2024-06-01").Scan(&selSubID, &selSubCnt); err != nil || selSubID != "w1" || selSubCnt != 1 {
		t.Fatalf("SELECT-list subquery got (%q, %d, err=%v), want (w1, 1)", selSubID, selSubCnt, err)
	}
	var maxCmpID string
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE id = 'w1' AND COALESCE((SELECT start_ts FROM walker_events ORDER BY start_ts DESC LIMIT 1), start_ts) = $1
	`, "2024-06-02 12:00:00+02:00").Scan(&maxCmpID); err != nil || maxCmpID != "w1" {
		t.Fatalf("scalar subquery comparison got (%q, %v), want w1", maxCmpID, err)
	}
	if _, err := db.Exec(`CREATE TABLE walker_counts (id TEXT PRIMARY KEY, cnt INTEGER NOT NULL)`); err != nil {
		t.Fatalf("create walker_counts: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO walker_counts (id, cnt)
		SELECT 'c1', (SELECT COUNT(*) FROM walker_events WHERE start_ts = $1)
	`, "2024-06-02 12:00:00+02:00"); err != nil {
		t.Fatalf("INSERT SELECT scalar subquery: %v", err)
	}
	var insertedCnt int
	if err := db.QueryRow(`SELECT cnt FROM walker_counts WHERE id = 'c1'`).Scan(&insertedCnt); err != nil || insertedCnt != 1 {
		t.Fatalf("INSERT SELECT scalar subquery cnt = %d (err=%v), want 1", insertedCnt, err)
	}
	// UPDATE SET CASE expression referencing timestamp column + UPDATE WHERE EXISTS subquery.
	if _, err := db.Exec(`
		UPDATE walker_counts
		SET cnt = CASE WHEN id = 'c1' THEN 2 ELSE cnt END
		WHERE id = 'c1' AND EXISTS (SELECT 1 FROM walker_events WHERE start_ts = $1)
	`, "2024-06-02 12:00:00+02:00"); err != nil {
		t.Fatalf("UPDATE WHERE subquery: %v", err)
	}
	var updatedCnt int
	if err := db.QueryRow(`SELECT cnt FROM walker_counts WHERE id = 'c1'`).Scan(&updatedCnt); err != nil || updatedCnt != 2 {
		t.Fatalf("UPDATE WHERE subquery cnt = %d (err=%v), want 2", updatedCnt, err)
	}
	if _, err := db.Exec(`
		UPDATE walker_events
		SET note = CASE WHEN start_ts = $1 THEN '2024-06-01' ELSE 'wrong' END
		WHERE id = 'w1'
	`, "2024-06-01 12:00:00+02:00"); err != nil {
		t.Fatalf("UPDATE SET CASE timestamp comparison: %v", err)
	}
	var updatedNote string
	if err := db.QueryRow(`SELECT note FROM walker_events WHERE id = 'w1'`).Scan(&updatedNote); err != nil || updatedNote != "2024-06-01" {
		t.Fatalf("UPDATE SET CASE timestamp comparison note = %q (err=%v), want 2024-06-01", updatedNote, err)
	}
	// Verify scalar subqueries in UPDATE SET remain explicitly refused (never silently uncanonicalized).
	if _, err := db.Exec(`
		UPDATE walker_counts
		SET cnt = (SELECT COUNT(*) FROM walker_events WHERE start_ts >= $1)
		WHERE id = 'c1'
	`, "2024-06-01 12:00:00+02:00"); err == nil {
		t.Fatalf("expected explicit refusal for scalar subquery in UPDATE SET")
	}

	// 5b. Correlated subquery referencing outer timestamp column.
	var corrID string
	if err := db.QueryRow(`
		SELECT o.id FROM walker_events o
		WHERE EXISTS (
			SELECT 1 FROM walker_counts c WHERE c.id = 'c1' AND o.start_ts = $1
		)
	`, "2024-06-02 12:00:00+02:00").Scan(&corrID); err != nil || corrID != "w2" {
		t.Fatalf("correlated outer timestamp subquery got (%q, %v), want w2", corrID, err)
	}

	// 5c. Scalar-left BETWEEN and IN + param BETWEEN start_ts AND end_ts.
	var scID string
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE (start_ts + INTERVAL '0 seconds') BETWEEN $1 AND $2
	`, "2024-06-01 09:00:00+00", "2024-06-01 11:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("scalar-left BETWEEN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE COALESCE(start_ts, NOW()) IN ($1, $2)
	`, "2024-06-01 10:00:00+00", "2024-06-09 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("scalar-left IN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE $1 BETWEEN start_ts AND end_ts
	`, "2024-06-01 11:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("$1 BETWEEN start_ts AND end_ts got (%q, %v), want w1", scID, err)
	}
	// P1-9 & P1-11: date_trunc preserves NoTZ on TIMESTAMP columns (strips +02:00 rather than shifting)
	// and canonicalizes scalar-left IN / BETWEEN operands.
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE date_trunc('day', local_ts) IN ('2024-06-01 00:00:00+02:00', $1)
	`, "2024-06-09 00:00:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("date_trunc(NoTZ) scalar-left IN got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE COALESCE(local_ts, TIMESTAMP '2024-01-01 00:00:00') BETWEEN $1 AND $2
	`, "2024-06-01 14:00:00+02:00", "2024-06-01 15:00:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("COALESCE(NoTZ) scalar-left BETWEEN got (%q, %v), want w1", scID, err)
	}
	dtRows, err := db.Query(`SELECT date_trunc('day', local_ts), date_trunc('day', start_ts) FROM walker_events WHERE id = 'w1'`)
	if err != nil {
		t.Fatalf("select date_trunc kinds: %v", err)
	}
	dtTypes, err := dtRows.ColumnTypes()
	if err != nil {
		_ = dtRows.Close()
		t.Fatalf("date_trunc ColumnTypes: %v", err)
	}
	if dtTypes[0].DatabaseTypeName() != "TIMESTAMP" || dtTypes[1].DatabaseTypeName() != "TIMESTAMPTZ" {
		_ = dtRows.Close()
		t.Fatalf("date_trunc DatabaseTypeName = (%q, %q), want (TIMESTAMP, TIMESTAMPTZ)",
			dtTypes[0].DatabaseTypeName(), dtTypes[1].DatabaseTypeName())
	}
	_ = dtRows.Close()

	// P1-8: ts - interval stays TIMESTAMPTZ, whereas ts - ts is an interval (NOT a timestamp).
	subIntRows, err := db.Query(`SELECT end_ts - INTERVAL '1 hour' FROM walker_events WHERE id = 'w1'`)
	if err != nil {
		t.Fatalf("select end_ts - INTERVAL: %v", err)
	}
	subIntTypes, err := subIntRows.ColumnTypes()
	if err != nil {
		_ = subIntRows.Close()
		t.Fatalf("end_ts - INTERVAL ColumnTypes: %v", err)
	}
	if gotType := subIntTypes[0].DatabaseTypeName(); gotType != "TIMESTAMPTZ" {
		_ = subIntRows.Close()
		t.Fatalf("end_ts - INTERVAL DatabaseTypeName = %q, want TIMESTAMPTZ", gotType)
	}
	_ = subIntRows.Close()

	tsSubRows, err := db.Query(`SELECT end_ts - start_ts FROM walker_events WHERE id = 'nonexistent'`)
	if err != nil {
		t.Fatalf("select end_ts - start_ts (0 rows): %v", err)
	}
	tsSubTypes, err := tsSubRows.ColumnTypes()
	if err != nil {
		_ = tsSubRows.Close()
		t.Fatalf("end_ts - start_ts ColumnTypes: %v", err)
	}
	if gotType := tsSubTypes[0].DatabaseTypeName(); gotType == "TIMESTAMP" || gotType == "TIMESTAMPTZ" {
		_ = tsSubRows.Close()
		t.Fatalf("end_ts - start_ts DatabaseTypeName = %q, must not be timestamp", gotType)
	}
	_ = tsSubRows.Close()

	// P1-2 & P1-3: invalid civil timestamp and year-overflowing UTC shifts must fail on INSERT.
	for _, badTS := range []string{
		"2024-13-45T25:61:61.000000Z",
		"2023-02-29T00:00:00.000000Z",
		"9999-12-31T23:59:59-01:00",
		"0000-01-01T00:00:00+01:00",
	} {
		if _, err := db.Exec(
			`INSERT INTO walker_events (id, note, start_ts, end_ts, local_ts) VALUES ($1, 'bad', $2, '2024-06-01 12:00:00+00', NULL)`,
			"bad-"+badTS, badTS,
		); err == nil {
			t.Fatalf("INSERT accepted invalid/overflowing TIMESTAMPTZ %q", badTS)
		}
	}

	// Verify #4: whole-document UPDATE (both autocommit and inside tx) coerces timestamps.
	if _, err := db.Exec(
		`UPDATE walker_events SET "$doc" = $1 WHERE id = 'w2'`,
		`{"id":"w2","note":"2024-06-02","start_ts":"2024-06-02 12:00:00+02:00","end_ts":"2024-06-02 14:00:00+02:00","local_ts":"2024-06-02 15:00:00+02:00"}`,
	); err != nil {
		t.Fatalf("whole-doc autocommit UPDATE timestamp coercion: %v", err)
	}
	if err := db.QueryRow(`SELECT id FROM walker_events WHERE start_ts = '2024-06-02T10:00:00.000000Z' AND local_ts = '2024-06-02T15:00:00.000000Z'`).Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("whole-doc autocommit UPDATE stored uncanonicalized timestamps: (%q, %v)", scID, err)
	}
	txWhole, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin whole-doc tx: %v", err)
	}
	if _, err := txWhole.Exec(
		`UPDATE walker_events SET "$doc" = $1 WHERE id = 'w2'`,
		`{"id":"w2","note":"2024-06-02","start_ts":"2024-06-02 13:00:00+03:00","end_ts":"2024-06-02 15:00:00+03:00","local_ts":null}`,
	); err != nil {
		_ = txWhole.Rollback()
		t.Fatalf("whole-doc tx UPDATE timestamp coercion: %v", err)
	}
	if err := txWhole.Commit(); err != nil {
		t.Fatalf("Commit whole-doc tx: %v", err)
	}
	if err := db.QueryRow(`SELECT id FROM walker_events WHERE start_ts = '2024-06-02T10:00:00.000000Z' AND local_ts IS NULL`).Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("whole-doc tx UPDATE stored uncanonicalized timestamps: (%q, %v)", scID, err)
	}

	// 5d. Null-safe IS NOT DISTINCT FROM and IS DISTINCT FROM.
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts IS NOT DISTINCT FROM $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("IS NOT DISTINCT FROM param got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE local_ts IS NOT DISTINCT FROM '2024-06-01 14:30:00+02:00'
	`).Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("IS NOT DISTINCT FROM literal got (%q, %v), want w1", scID, err)
	}
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts IS DISTINCT FROM $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w2" {
		t.Fatalf("IS DISTINCT FROM param got (%q, %v), want w2", scID, err)
	}

	// 5e. []byte parameter arguments bound to timestamp slots (both TIMESTAMPTZ and TIMESTAMP WITHOUT TZ).
	if err := db.QueryRow(`
		SELECT id FROM walker_events WHERE start_ts = $1 AND local_ts = $2
	`, []byte("2024-06-01 12:00:00+02:00"), []byte("2024-06-01 14:30:00+02:00")).Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("[]byte timestamp params got (%q, %v), want w1", scID, err)
	}

	// 5f. CTE column alias list over UNION ALL.
	if err := db.QueryRow(`
		WITH u(uid, uts) AS (
			SELECT id, start_ts FROM walker_events WHERE id = 'w1'
			UNION ALL
			SELECT id, start_ts FROM walker_events WHERE id = 'w2'
		)
		SELECT uid FROM u WHERE uts = $1
	`, "2024-06-01 10:00:00+00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("UNION ALL CTE with column aliases got (%q, %v), want w1", scID, err)
	}

	// 5g. Derived table column alias list remains explicitly rejected by parser with FeatureNotSupportedError.
	_, derivedAliasErr := db.Query(`SELECT d.a FROM (SELECT id, start_ts FROM walker_events) AS d(a, b) WHERE d.b = $1`, "2024-06-01 10:00:00+00")
	var unsupportedErr *sqlast.FeatureNotSupportedError
	if !errors.As(derivedAliasErr, &unsupportedErr) {
		t.Fatalf("derived table column alias list err = %v, want *sql.FeatureNotSupportedError", derivedAliasErr)
	}

	// 5h. Strict 3-level nested subquery equality at EVERY level (date-shaped TEXT must stay raw,
	//     timestamps at levels 2 and 3 must canonicalize).
	if err := db.QueryRow(`
		SELECT id FROM walker_events
		WHERE note = $1
		  AND id IN (
		    SELECT id FROM walker_events
		    WHERE note = $2 AND start_ts >= $3
		      AND id IN (
		        SELECT id FROM walker_events
		        WHERE note = $4 AND local_ts <= $5
		      )
		  )
	`, "2024-06-01", "2024-06-01", "2024-06-01 10:00:00+00", "2024-06-01", "2024-06-01 14:30:00+02:00").Scan(&scID); err != nil || scID != "w1" {
		t.Fatalf("strict 3-level nested subquery got (%q, %v), want w1", scID, err)
	}

	// 6. Stale analysis: Prepared invalidation on DDL + per-connection temp-table schema isolation.
	isoPath := filepath.Join(t.TempDir(), "ddl_and_temp_iso.vdb")
	isoDB, err := vdbdriver.Open(isoPath)
	if err != nil {
		t.Fatalf("driver.Open isoDB: %v", err)
	}
	defer isoDB.Close()
	s1, err := isoDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession s1: %v", err)
	}
	defer s1.Close()
	s2, err := isoDB.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession s2: %v", err)
	}
	defer s2.Close()

	// 6a. DDL invalidates Prepared.LayoutCurrent / ReusableForParse.
	pDDL, err := s1.Prepare(ctx, `CREATE TABLE ddl_inv (id TEXT PRIMARY KEY, val TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("prepare create ddl_inv: %v", err)
	}
	if _, err := pDDL.Exec(ctx, nil); err != nil {
		_ = pDDL.Close()
		t.Fatalf("exec create ddl_inv: %v", err)
	}
	_ = pDDL.Close()
	pSel, err := s1.Prepare(ctx, `SELECT id FROM ddl_inv WHERE val = $1`)
	if err != nil {
		t.Fatalf("prepare select ddl_inv: %v", err)
	}
	if !pSel.LayoutCurrent() || !pSel.ReusableForParse() {
		_ = pSel.Close()
		t.Fatalf("expected LayoutCurrent and ReusableForParse true before DDL")
	}
	pAlter, err := s2.Prepare(ctx, `ALTER TABLE ddl_inv ADD COLUMN extra TIMESTAMPTZ`)
	if err != nil {
		_ = pSel.Close()
		t.Fatalf("prepare alter ddl_inv: %v", err)
	}
	if _, err := pAlter.Exec(ctx, nil); err != nil {
		_ = pAlter.Close()
		_ = pSel.Close()
		t.Fatalf("exec alter ddl_inv: %v", err)
	}
	_ = pAlter.Close()
	if pSel.LayoutCurrent() || pSel.ReusableForParse() {
		_ = pSel.Close()
		t.Fatalf("expected LayoutCurrent and ReusableForParse false after DDL")
	}
	_ = pSel.Close()

	// 6b. Two sessions with DIFFERENT temp-table schemas sharing the exact same SQL text
	//     and temp table name MUST NOT share ASTs or paramTimestampSlots.
	for _, setup := range []struct {
		sess *vdbdriver.Session
		sqls []string
	}{
		{s1, []string{
			`CREATE TEMP TABLE shared_tmp (id TEXT PRIMARY KEY, x TIMESTAMPTZ NOT NULL)`,
			`INSERT INTO shared_tmp (id, x) VALUES ('ts-row', '2024-06-01T10:00:00.000000Z')`,
		}},
		{s2, []string{
			`CREATE TEMP TABLE shared_tmp (id TEXT PRIMARY KEY, x TEXT NOT NULL)`,
			`INSERT INTO shared_tmp (id, x) VALUES ('txt-row', '2024-06-01 10:00:00+00')`,
		}},
	} {
		for _, q := range setup.sqls {
			p, err := setup.sess.Prepare(ctx, q)
			if err != nil {
				t.Fatalf("temp setup prepare %q: %v", q, err)
			}
			if _, err := p.Exec(ctx, nil); err != nil {
				_ = p.Close()
				t.Fatalf("temp setup exec %q: %v", q, err)
			}
			_ = p.Close()
		}
	}
	const sharedTempQuery = `SELECT id FROM shared_tmp WHERE x = $1`
	p1, err := s1.Prepare(ctx, sharedTempQuery)
	if err != nil {
		t.Fatalf("s1 prepare shared temp query: %v", err)
	}
	defer p1.Close()
	p2, err := s2.Prepare(ctx, sharedTempQuery)
	if err != nil {
		t.Fatalf("s2 prepare shared temp query: %v", err)
	}
	defer p2.Close()

	// Pass *[]byte on s1 (TIMESTAMPTZ -> canonicalizes to 2024-06-01T10:00:00.000000Z)
	// and identical raw string on s2 (TEXT -> stays raw '2024-06-01 10:00:00+00').
	rawBytes := []byte("2024-06-01 10:00:00+00")
	c1, err := p1.Query(ctx, []any{&rawBytes})
	if err != nil {
		t.Fatalf("s1 query temp TIMESTAMPTZ with *[]byte: %v", err)
	}
	if !c1.Next() {
		_ = c1.Close()
		t.Fatalf("s1 temp TIMESTAMPTZ query returned 0 rows, want ts-row")
	}
	gotS1, _ := c1.Cell(0).Text()
	_ = c1.Close()
	if gotS1 != "ts-row" {
		t.Fatalf("s1 temp query = %q, want ts-row", gotS1)
	}

	c2, err := p2.Query(ctx, []any{"2024-06-01 10:00:00+00"})
	if err != nil {
		t.Fatalf("s2 query temp TEXT: %v", err)
	}
	if !c2.Next() {
		_ = c2.Close()
		t.Fatalf("s2 temp TEXT query returned 0 rows, want txt-row")
	}
	gotS2, _ := c2.Cell(0).Text()
	_ = c2.Close()
	if gotS2 != "txt-row" {
		t.Fatalf("s2 temp query = %q, want txt-row", gotS2)
	}
}
