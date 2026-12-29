package driver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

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

			// Temp table INSERT ... SELECT ... ON CONFLICT DO UPDATE (select->temp and temp->perm)
			// runs as it does on durable tables, while plain temp<->perm inserts enforce CHECK constraints.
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
			// upsertTemp runs q and reads check in one rolled-back transaction.
			upsertTemp := func(q, check, want string) {
				t.Helper()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx temp upsert: %v", err)
				}
				defer func() { _ = tx.Rollback() }()
				if _, err := tx.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				var got string
				if err := tx.QueryRowContext(ctx, check).Scan(&got); err != nil || got != want {
					t.Fatalf("%s after %s = %q, %v; want %q", check, q, got, err, want)
				}
			}
			upsertTemp(`INSERT INTO temp_stage (id, val) SELECT 't1', 20 ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`,
				`SELECT CAST(val AS TEXT) FROM temp_stage WHERE id = 't1'`, "20")
			upsertTemp(`INSERT INTO projects (id, workspace_id, title) SELECT id, 'ws-1', 'from-temp' FROM temp_stage ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title`,
				`SELECT title FROM projects WHERE id = 't1'`, "from-temp")
			upsertTemp(`INSERT INTO registry_entries (id, code, label, version) SELECT id, 'code-a', 'from-temp', 1 FROM temp_stage ON CONFLICT (code) DO UPDATE SET label = EXCLUDED.label`,
				`SELECT label FROM registry_entries WHERE code = 'code-a'`, "from-temp")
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

	// Static typing parity: text || text is TEXT and bigint - 1 is BIGINT, as in PostgreSQL.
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
	if len(colTypes) != 2 || colTypes[0].DatabaseTypeName() != "TEXT" || colTypes[1].DatabaseTypeName() != "BIGINT" {
		typeRows.Close()
		t.Fatalf("static column types = (%q, %q), want (TEXT, BIGINT)", colTypes[0].DatabaseTypeName(), colTypes[1].DatabaseTypeName())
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
