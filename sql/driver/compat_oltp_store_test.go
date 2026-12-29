package driver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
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
	if exactInterval != "1 day" {
		t.Fatalf("INTERVAL '49 days' / 49 = %q, want %q", exactInterval, "1 day")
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
	if thirdSec != "00:00:00.333333" {
		t.Fatalf("INTERVAL '1 second' / 3 = %q, want %q", thirdSec, "00:00:00.333333")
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
	// Interval scaling requires static INTERVAL evidence: beside an integer a
	// bare literal is an integer (PostgreSQL 16 raises 22P02).
	for _, badExpr := range []string{`'1 day' * 2`, `2 * '1 day'`, `'1 day' / 2`} {
		var out string
		err := db.QueryRow(`SELECT ` + badExpr).Scan(&out)
		var input *sqlast.InputError
		if !errors.As(err, &input) || input.Code != "22P02" {
			t.Fatalf("SELECT %s err = %v, want 22P02", badExpr, err)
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
