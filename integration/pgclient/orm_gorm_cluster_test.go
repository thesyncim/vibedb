package pgclient_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestORMGORM qualifies real GORM v2 SQL, extended-protocol, transaction,
// introspection, soft-delete, upsert, and preload/join patterns over live TCP
// pgwire (pgx/v5 and database/sql) against both embedded and RF3 cluster
// endpoints.
func TestORMGORM(t *testing.T) {
	runORMAgainstEndpoints(t, "gorm", runGORMQualification)
	t.Log(globalORMScorecard.formatReport("GORM"))
}

func runGORMQualification(t *testing.T, ep *ormEndpoint) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	const orm = "GORM"

	// 1. Wire typing: vibedb.typed_results = on on simple literal vs $1-parameterized queries.
	t.Run("WireTyping/TypedResultsLiteralAndParameterized", func(t *testing.T) {
		conn := ep.connectPGX(t, ctx)
		const createSQL = `CREATE TABLE gorm_wire_probe (id BIGINT PRIMARY KEY, label TEXT NOT NULL)`
		if _, err := conn.Exec(ctx, createSQL); err != nil {
			t.Fatalf("CREATE TABLE gorm_wire_probe: %v", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO gorm_wire_probe (id, label) VALUES ($1, $2)`, int64(1), "hello"); err != nil {
			t.Fatalf("INSERT gorm_wire_probe: %v", err)
		}
		if _, err := conn.Exec(ctx, `SET vibedb.typed_results = on`); err != nil {
			t.Fatalf("SET vibedb.typed_results = on: %v", err)
		}

		// Simple literal query (no $1) under typed_results = on.
		const litSQL = `SELECT label FROM gorm_wire_probe WHERE id = 1`
		var litVal string
		if err := conn.QueryRow(ctx, litSQL, pgx.QueryExecModeSimpleProtocol).Scan(&litVal); err != nil {
			t.Fatalf("simple typed_results SELECT label: %v", err)
		}
		if litVal != "hello" {
			t.Fatalf("simple typed_results SELECT label = %q, want %q", litVal, "hello")
		}
		globalORMScorecard.pass(orm, "Wire Protocol", "vibedb.typed_results=on simple literal TEXT scan", ep.kind,
			`SET vibedb.typed_results = on; `+litSQL)

		// Parameterized ($1) extended-protocol query under typed_results = on.
		const paramSQL = `SELECT label FROM gorm_wire_probe WHERE id = $1`
		var paramVal string
		if err := conn.QueryRow(ctx, paramSQL, int64(1)).Scan(&paramVal); err != nil {
			t.Fatalf("parameterized typed_results SELECT label: %v", err)
		}
		if paramVal != "hello" {
			globalORMScorecard.knownGap(t, orm, "Wire Protocol", "vibedb.typed_results=on on $1-parameterized queries", ep.kind,
				`SET vibedb.typed_results = on; `+paramSQL,
				`unquoted native TEXT "hello" (OID 25)`,
				fmt.Sprintf("returned JSON-quoted %q (OID 114): applyTypedResultColumns parses raw $1 SQL before ? rewrite", paramVal))
			return
		}
		globalORMScorecard.pass(orm, "Wire Protocol", "vibedb.typed_results=on on $1-parameterized queries", ep.kind, paramSQL)
	})

	conn := ep.connectPGXTyped(t, ctx)

	// 2. AutoMigrate DDL: BIGSERIAL, PRIMARY KEY, UNIQUE, FOREIGN KEY, DEFAULT, NOT NULL, CHECK.
	var ddlReady bool
	t.Run("AutoMigrate/CreateTablesWithConstraints", func(t *testing.T) {
		const usersDDL = `CREATE TABLE gorm_users (
			id BIGSERIAL PRIMARY KEY,
			email TEXT NOT NULL UNIQUE,
			name TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'member',
			active BOOLEAN NOT NULL DEFAULT true,
			deleted_at TEXT
		)`
		if _, err := conn.Exec(ctx, usersDDL); err != nil {
			t.Fatalf("CREATE TABLE gorm_users: %v", err)
		}

		const ordersDDL = `CREATE TABLE gorm_orders (
			id BIGSERIAL PRIMARY KEY,
			user_id BIGINT NOT NULL REFERENCES gorm_users(id) ON DELETE CASCADE,
			order_code TEXT NOT NULL UNIQUE,
			total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
			status TEXT NOT NULL DEFAULT 'pending'
		)`
		if _, err := conn.Exec(ctx, ordersDDL); err != nil {
			t.Fatalf("CREATE TABLE gorm_orders: %v", err)
		}

		const idxDDL = `CREATE INDEX idx_gorm_orders_user_id ON gorm_orders (user_id)`
		if _, err := conn.Exec(ctx, idxDDL); err != nil {
			t.Fatalf("CREATE INDEX idx_gorm_orders_user_id: %v", err)
		}

		// Secondary tables without global UNIQUE indexes so cluster CRUD/Upsert/Tx/JOIN
		// patterns can be qualified end-to-end independently of global-index planner gaps.
		const membersDDL = `CREATE TABLE gorm_members (
			id BIGSERIAL PRIMARY KEY,
			email TEXT NOT NULL,
			name TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'member',
			active BOOLEAN NOT NULL DEFAULT true,
			deleted_at TEXT
		)`
		if _, err := conn.Exec(ctx, membersDDL); err != nil {
			t.Fatalf("CREATE TABLE gorm_members: %v", err)
		}
		const lineItemsDDL = `CREATE TABLE gorm_line_items (
			id BIGSERIAL PRIMARY KEY,
			member_id BIGINT NOT NULL REFERENCES gorm_members(id) ON DELETE CASCADE,
			item_code TEXT NOT NULL,
			total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
			status TEXT NOT NULL DEFAULT 'pending'
		)`
		if _, err := conn.Exec(ctx, lineItemsDDL); err != nil {
			t.Fatalf("CREATE TABLE gorm_line_items: %v", err)
		}

		ddlReady = true
		globalORMScorecard.pass(orm, "AutoMigrate DDL", "CREATE TABLE BIGSERIAL/PK/UNIQUE/FK/DEFAULT/CHECK", ep.kind,
			usersDDL+"; "+ordersDDL+"; "+idxDDL)
	})
	if !ddlReady {
		t.Fatal("cannot continue GORM suite: base DDL failed")
	}

	// 3. AutoMigrate Introspection via information_schema & pg_catalog.
	t.Run("AutoMigrate/Introspection_HasTableExactGORM", func(t *testing.T) {
		const hasTableSQL = `SELECT count(*) FROM information_schema.tables WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1 AND table_type = $2`
		var cnt int64
		err := conn.QueryRow(ctx, hasTableSQL, "gorm_users", "BASE TABLE").Scan(&cnt)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "GORM HasTable (count(*) + CURRENT_SCHEMA() + params)", ep.kind,
				hasTableSQL,
				"returns count=1 for existing public.gorm_users table",
				formatPGError(err))
			return
		}
		if cnt != 1 {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "GORM HasTable (count(*) + CURRENT_SCHEMA() + params)", ep.kind,
				hasTableSQL, "count = 1", fmt.Sprintf("count = %d", cnt))
			return
		}
		globalORMScorecard.pass(orm, "AutoMigrate Introspection", "GORM HasTable (count(*) + CURRENT_SCHEMA() + params)", ep.kind, hasTableSQL)
	})

	t.Run("AutoMigrate/Introspection_InformationSchemaTablesAndColumns", func(t *testing.T) {
		const tablesSQL = `SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name`
		rows, err := conn.Query(ctx, tablesSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "information_schema.tables & columns", ep.kind,
				tablesSQL, "lists gorm_users and gorm_orders", formatPGError(err))
			return
		}
		foundTables := map[string]string{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var name, typ string
			if err := r.Scan(&name, &typ); err != nil {
				return err
			}
			foundTables[unquoteWireText(name)] = unquoteWireText(typ)
			return nil
		}); err != nil {
			t.Fatalf("information_schema.tables: %v", err)
		}
		if foundTables["gorm_users"] != "BASE TABLE" || foundTables["gorm_orders"] != "BASE TABLE" {
			t.Fatalf("information_schema.tables missing gorm tables: %v", foundTables)
		}

		const colsSQL = `SELECT column_name, is_nullable, data_type FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'gorm_users' ORDER BY ordinal_position`
		rows, err = conn.Query(ctx, colsSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "information_schema.tables & columns", ep.kind,
				colsSQL, "lists columns of gorm_users", formatPGError(err))
			return
		}
		foundCols := map[string]string{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var colName, isNullable, dataType string
			if err := r.Scan(&colName, &isNullable, &dataType); err != nil {
				return err
			}
			foundCols[unquoteWireText(colName)] = unquoteWireText(isNullable) + ":" + unquoteWireText(dataType)
			return nil
		}); err != nil {
			t.Fatalf("information_schema.columns: %v", err)
		}
		for _, wantCol := range []string{"id", "email", "name", "role", "active", "deleted_at"} {
			if _, ok := foundCols[wantCol]; !ok {
				t.Fatalf("information_schema.columns missing column %q (got %v)", wantCol, foundCols)
			}
		}
		globalORMScorecard.pass(orm, "AutoMigrate Introspection", "information_schema.tables & columns", ep.kind, tablesSQL+"; "+colsSQL)
	})

	t.Run("AutoMigrate/Introspection_PGCatalogTablesColumnsIndexes", func(t *testing.T) {
		const idxSQL = `SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'gorm_orders' ORDER BY indexname`
		rows, err := conn.Query(ctx, idxSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "pg_indexes + pg_catalog joins", ep.kind,
				idxSQL, "lists indexes for gorm_orders", formatPGError(err))
			return
		}
		var idxNames []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var name, def string
			if err := r.Scan(&name, &def); err != nil {
				return err
			}
			idxNames = append(idxNames, unquoteWireText(name))
			return nil
		}); err != nil {
			t.Fatalf("pg_indexes: %v", err)
		}
		if len(idxNames) == 0 {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "pg_indexes + pg_catalog joins", ep.kind,
				idxSQL, "returns idx_gorm_orders_user_id and pkey index rows", "returned 0 rows")
			return
		}

		const pgClassSQL = `
			SELECT c.relname, a.attname, t.typname, a.attnotnull
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
			JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
			WHERE n.nspname = 'public' AND c.relname = 'gorm_users' AND a.attnum > 0 AND NOT a.attisdropped
			ORDER BY a.attnum`
		rows, err = conn.Query(ctx, pgClassSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "pg_indexes + pg_catalog joins", ep.kind,
				pgClassSQL, "joins pg_class/pg_namespace/pg_attribute/pg_type", formatPGError(err))
			return
		}
		colCount := 0
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var rel, att, typ string
			var notNull bool
			if err := r.Scan(&rel, &att, &typ, &notNull); err != nil {
				return err
			}
			colCount++
			return nil
		}); err != nil {
			t.Fatalf("pg_catalog join: %v", err)
		}
		if colCount != 6 {
			t.Fatalf("pg_catalog column count for gorm_users = %d, want 6", colCount)
		}
		globalORMScorecard.pass(orm, "AutoMigrate Introspection", "pg_indexes + pg_catalog joins", ep.kind, idxSQL)
	})

	t.Run("AutoMigrate/Introspection_Constraints", func(t *testing.T) {
		const conSQL = `
			SELECT con.contype, COALESCE(ref.relname, '')
			FROM pg_catalog.pg_constraint con
			JOIN pg_catalog.pg_class tbl ON tbl.oid = con.conrelid
			LEFT JOIN pg_catalog.pg_class ref ON ref.oid = con.confrelid
			WHERE tbl.relname = 'gorm_orders'
			ORDER BY con.contype`
		rows, err := conn.Query(ctx, conSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "pg_constraint PK/FK/CHECK introspection", ep.kind,
				conSQL, "reports p (PK), f (FK -> gorm_users), c (CHECK)", formatPGError(err))
			return
		}
		got := map[string]bool{}
		sawFK := false
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var contype, refRel string
			if err := r.Scan(&contype, &refRel); err != nil {
				return err
			}
			ct := unquoteWireText(contype)
			rr := unquoteWireText(refRel)
			got[ct] = true
			if ct == "f" && rr == "gorm_users" {
				sawFK = true
			}
			return nil
		}); err != nil {
			t.Fatalf("pg_constraint: %v", err)
		}
		if !got["p"] || !got["c"] || !sawFK {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "pg_constraint PK/FK/CHECK introspection", ep.kind,
				conSQL,
				"contypes containing p (PK), c (CHECK), and f referencing gorm_users",
				fmt.Sprintf("got contypes=%v sawFKToGormUsers=%t", got, sawFK))
			return
		}
		globalORMScorecard.pass(orm, "AutoMigrate Introspection", "pg_constraint PK/FK/CHECK introspection", ep.kind, conSQL)
	})

	t.Run("AutoMigrate/Introspection_GORMFormatTypeExpr", func(t *testing.T) {
		const gormColSQL = `
			SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), pg_catalog.pg_get_expr(d.adbin, d.adrelid)
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
			LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
			WHERE c.relname = 'gorm_users' AND a.attnum > 0 AND NOT a.attisdropped
			ORDER BY a.attnum`
		rows, err := conn.Query(ctx, gormColSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "GORM ColumnTypes (format_type + pg_get_expr)", ep.kind,
				gormColSQL,
				"returns formatted column types and default expressions",
				formatPGError(err))
			return
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			count++
		}
		if err := rows.Err(); err != nil {
			globalORMScorecard.knownGap(t, orm, "AutoMigrate Introspection", "GORM ColumnTypes (format_type + pg_get_expr)", ep.kind,
				gormColSQL,
				"returns formatted column types and default expressions",
				formatPGError(err))
			return
		}
		if count != 6 {
			t.Fatalf("GORM ColumnTypes row count = %d, want 6", count)
		}
		globalORMScorecard.pass(orm, "AutoMigrate Introspection", "GORM ColumnTypes (format_type + pg_get_expr)", ep.kind, gormColSQL)
	})

	// 4. BIGSERIAL PK + UNIQUE column INSERT probe (explicitly captures cluster global-index locator bug!).
	t.Run("CRUD/InsertSerialPKWithUniqueColumn", func(t *testing.T) {
		const insUniqueSQL = `INSERT INTO gorm_users (email, name) VALUES ($1, $2) RETURNING id`
		var uid int64
		if err := conn.QueryRow(ctx, insUniqueSQL, "unique-probe@gorm.dev", "UniqueProbe").Scan(&uid); err != nil {
			globalORMScorecard.knownGap(t, orm, "CRUD", "INSERT omitting BIGSERIAL PK on table with UNIQUE col", ep.kind,
				insUniqueSQL,
				"generates BIGSERIAL id before validating global unique index locator path /id",
				formatPGError(err))
			return
		}
		if uid <= 0 {
			t.Fatalf("BIGSERIAL+UNIQUE INSERT returned id=%d, want >0", uid)
		}
		globalORMScorecard.pass(orm, "CRUD", "INSERT omitting BIGSERIAL PK on table with UNIQUE col", ep.kind, insUniqueSQL)
	})

	// 5. Single & Batch INSERT ... RETURNING id (BIGSERIAL + DEFAULT) on gorm_members.
	var aliceID, bobID, carolID int64
	t.Run("CRUD/InsertSingleReturningID", func(t *testing.T) {
		const insSQL = `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id, role, active`
		var role string
		var active bool
		if err := conn.QueryRow(ctx, insSQL, "alice@gorm.dev", "Alice").Scan(&aliceID, &role, &active); err != nil {
			t.Fatalf("INSERT ... RETURNING id: %v", err)
		}
		if aliceID <= 0 || unquoteWireText(role) != "member" || !active {
			t.Fatalf("INSERT RETURNING = (id=%d, role=%q, active=%t), want (>0, member, true)", aliceID, role, active)
		}
		globalORMScorecard.pass(orm, "CRUD", "Single INSERT ... RETURNING id (BIGSERIAL+DEFAULT)", ep.kind, insSQL)
	})

	t.Run("CRUD/InsertBatchMultiRowReturningID", func(t *testing.T) {
		const batchSQL = `INSERT INTO gorm_members (email, name) VALUES ($1, $2), ($3, $4) RETURNING id, email`
		rows, err := conn.Query(ctx, batchSQL, "bob@gorm.dev", "Bob", "carol@gorm.dev", "Carol")
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "CRUD", "Batch multi-row INSERT ... RETURNING id", ep.kind,
				batchSQL, "returns 2 generated IDs with matching emails", formatPGError(err))
			return
		}
		defer rows.Close()
		got := map[string]int64{}
		for rows.Next() {
			var id int64
			var email string
			if err := rows.Scan(&id, &email); err != nil {
				t.Fatalf("scan batch RETURNING: %v", err)
			}
			got[unquoteWireText(email)] = id
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("batch RETURNING rows err: %v", err)
		}
		bobID = got["bob@gorm.dev"]
		carolID = got["carol@gorm.dev"]
		if bobID <= 0 || carolID <= 0 || bobID == carolID || bobID == aliceID {
			globalORMScorecard.knownGap(t, orm, "CRUD", "Batch multi-row INSERT ... RETURNING id", ep.kind,
				batchSQL,
				"returns 2 distinct generated IDs for bob and carol",
				fmt.Sprintf("got map=%v (alice=%d bob=%d carol=%d)", got, aliceID, bobID, carolID))
			return
		}
		globalORMScorecard.pass(orm, "CRUD", "Batch multi-row INSERT ... RETURNING id", ep.kind, batchSQL)
	})

	if bobID == 0 {
		if err := conn.QueryRow(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "bob@gorm.dev", "Bob").Scan(&bobID); err != nil {
			t.Fatalf("fallback insert bob: %v", err)
		}
	}
	if carolID == 0 {
		if err := conn.QueryRow(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "carol@gorm.dev", "Carol").Scan(&carolID); err != nil {
			t.Fatalf("fallback insert carol: %v", err)
		}
	}

	// 6. Batch Multi-Row INSERT ... ON CONFLICT (...) DO UPDATE SET ... (with & without RETURNING).
	t.Run("Upsert/BatchOnConflictPKDoUpdateReturning", func(t *testing.T) {
		const upsertRetSQL = `
			INSERT INTO gorm_members (id, email, name)
			VALUES ($1, $2, $3), ($4, $5, $6)
			ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name
			RETURNING id, name`
		rows, err := conn.Query(ctx, upsertRetSQL,
			aliceID, "alice@gorm.dev", "Alice Updated",
			bobID, "bob@gorm.dev", "Bob Updated",
		)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "Batch INSERT ... ON CONFLICT (id) DO UPDATE RETURNING", ep.kind,
				upsertRetSQL,
				"updates both rows and returns (id, name) for both",
				formatPGError(err))
			return
		}
		defer rows.Close()
		got := map[int64]string{}
		for rows.Next() {
			var id int64
			var name string
			if err := rows.Scan(&id, &name); err != nil {
				t.Fatalf("scan upsert RETURNING: %v", err)
			}
			got[id] = unquoteWireText(name)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("upsert RETURNING err: %v", err)
		}
		if got[aliceID] != "Alice Updated" || got[bobID] != "Bob Updated" {
			t.Fatalf("upsert RETURNING got=%v, want Alice Updated & Bob Updated", got)
		}
		globalORMScorecard.pass(orm, "Upsert", "Batch INSERT ... ON CONFLICT (id) DO UPDATE RETURNING", ep.kind, upsertRetSQL)
	})

	t.Run("Upsert/OnConflictPKDoUpdateWithoutReturning", func(t *testing.T) {
		const upsertSQL = `
			INSERT INTO gorm_members (id, email, name)
			VALUES ($1, $2, $3), ($4, $5, $6)
			ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name`
		if _, err := conn.Exec(ctx, upsertSQL,
			aliceID, "alice@gorm.dev", "Alice V2",
			bobID, "bob@gorm.dev", "Bob V2",
		); err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "Batch INSERT ... ON CONFLICT (id) DO UPDATE", ep.kind,
				upsertSQL, "updates conflicting rows atomically", formatPGError(err))
			return
		}
		var name string
		if err := conn.QueryRow(ctx, `SELECT name FROM gorm_members WHERE id = $1`, aliceID).Scan(&name); err != nil || unquoteWireText(name) != "Alice V2" {
			t.Fatalf("after ON CONFLICT DO UPDATE, alice name=%q err=%v, want Alice V2", name, err)
		}
		globalORMScorecard.pass(orm, "Upsert", "Batch INSERT ... ON CONFLICT (id) DO UPDATE", ep.kind, upsertSQL)
	})

	t.Run("Upsert/OnConflictUniqueColumnDoUpdate", func(t *testing.T) {
		const uniqueUpsertSQL = `
			INSERT INTO gorm_users (id, email, name)
			VALUES ($1, $2, $3)
			ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name`
		if _, err := conn.Exec(ctx, uniqueUpsertSQL, int64(500), "unique-probe@gorm.dev", "UniqueUpsert"); err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "INSERT ... ON CONFLICT (unique_col) DO UPDATE", ep.kind,
				uniqueUpsertSQL, "conflicts on UNIQUE email column and updates name", formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Upsert", "INSERT ... ON CONFLICT (unique_col) DO UPDATE", ep.kind, uniqueUpsertSQL)
	})

	// 7. UPDATE ... WHERE id = $1 RETURNING.
	t.Run("CRUD/UpdateWhereIDReturning", func(t *testing.T) {
		const updSQL = `UPDATE gorm_members SET name = $1, role = $2 WHERE id = $3 RETURNING id, name, role`
		var gotID int64
		var gotName, gotRole string
		if err := conn.QueryRow(ctx, updSQL, "Alice Prime", "admin", aliceID).Scan(&gotID, &gotName, &gotRole); err != nil {
			t.Fatalf("UPDATE ... RETURNING: %v", err)
		}
		if gotID != aliceID || unquoteWireText(gotName) != "Alice Prime" || unquoteWireText(gotRole) != "admin" {
			t.Fatalf("UPDATE RETURNING = (%d, %q, %q), want (%d, Alice Prime, admin)", gotID, gotName, gotRole, aliceID)
		}
		globalORMScorecard.pass(orm, "CRUD", "UPDATE ... WHERE id = $1 RETURNING", ep.kind, updSQL)
	})

	// 8. Soft-Delete: UPDATE deleted_at + WHERE deleted_at IS NULL.
	t.Run("SoftDelete/DeletedAtIsNull", func(t *testing.T) {
		const softDelSQL = `UPDATE gorm_members SET deleted_at = $1 WHERE id = $2 AND deleted_at IS NULL`
		tag, err := conn.Exec(ctx, softDelSQL, "2026-12-12T12:00:00Z", carolID)
		if err != nil {
			t.Fatalf("soft-delete UPDATE: %v", err)
		}
		if tag.RowsAffected() != 1 {
			t.Fatalf("soft-delete affected %d rows, want 1", tag.RowsAffected())
		}
		const activeSQL = `SELECT id FROM gorm_members WHERE deleted_at IS NULL ORDER BY id`
		rows, err := conn.Query(ctx, activeSQL)
		if err != nil {
			t.Fatalf("SELECT WHERE deleted_at IS NULL: %v", err)
		}
		var activeIDs []int64
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var id int64
			if err := r.Scan(&id); err != nil {
				return err
			}
			activeIDs = append(activeIDs, id)
			return nil
		}); err != nil {
			t.Fatalf("active members query: %v", err)
		}
		if len(activeIDs) != 2 {
			t.Fatalf("active members count = %d (%v), want 2", len(activeIDs), activeIDs)
		}
		var unscoped int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_members`).Scan(&unscoped); err != nil || unscoped != 3 {
			t.Fatalf("unscoped count = %d, err=%v; want 3", unscoped, err)
		}
		globalORMScorecard.pass(orm, "Soft Delete", "UPDATE deleted_at + WHERE deleted_at IS NULL", ep.kind, softDelSQL+"; "+activeSQL)
	})

	// Seed line items for Preload & JOIN queries.
	for _, item := range []struct {
		mid   int64
		code  string
		cents int64
	}{
		{aliceID, "ORD-100", 5000},
		{aliceID, "ORD-101", 12500},
		{bobID, "ORD-200", 7500},
		{carolID, "ORD-300", 99000}, // soft-deleted member's item
	} {
		if _, err := conn.Exec(ctx,
			`INSERT INTO gorm_line_items (member_id, item_code, total_cents) VALUES ($1, $2, $3)`,
			item.mid, item.code, item.cents); err != nil {
			t.Fatalf("seed gorm_line_items %s: %v", item.code, err)
		}
	}

	// 9. Preload (IN list & = ANY($1)) and JOIN with ORDER BY + LIMIT/OFFSET.
	t.Run("Associations/PreloadINAndJoinOrderLimitOffset", func(t *testing.T) {
		const preloadSQL = `SELECT id, member_id, item_code, total_cents FROM gorm_line_items WHERE member_id IN ($1, $2) ORDER BY item_code ASC`
		rows, err := conn.Query(ctx, preloadSQL, aliceID, bobID)
		if err != nil {
			t.Fatalf("GORM Preload IN query: %v", err)
		}
		var codes []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var id, uid, cents int64
			var code string
			if err := r.Scan(&id, &uid, &code, &cents); err != nil {
				return err
			}
			codes = append(codes, unquoteWireText(code))
			return nil
		}); err != nil {
			t.Fatalf("preload query: %v", err)
		}
		if strings.Join(codes, ",") != "ORD-100,ORD-101,ORD-200" {
			t.Fatalf("Preload IN codes = %v, want [ORD-100 ORD-101 ORD-200]", codes)
		}

		const joinSQL = `
			SELECT o.item_code, o.total_cents, u.name
			FROM gorm_line_items o
			JOIN gorm_members u ON u.id = o.member_id
			WHERE u.deleted_at IS NULL
			ORDER BY o.total_cents DESC, o.id ASC
			LIMIT $1 OFFSET $2`
		rows, err = conn.Query(ctx, joinSQL, int64(2), int64(1))
		if err != nil {
			t.Fatalf("GORM JOIN ORDER BY LIMIT/OFFSET: %v", err)
		}
		var joinCodes []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var code, name string
			var cents int64
			if err := r.Scan(&code, &cents, &name); err != nil {
				return err
			}
			joinCodes = append(joinCodes, unquoteWireText(code))
			return nil
		}); err != nil {
			t.Fatalf("join query: %v", err)
		}
		if strings.Join(joinCodes, ",") != "ORD-200,ORD-100" {
			t.Fatalf("JOIN LIMIT/OFFSET codes = %v, want [ORD-200 ORD-100]", joinCodes)
		}
		globalORMScorecard.pass(orm, "Associations", "Preload IN ($1,$2) + JOIN ORDER BY LIMIT/OFFSET", ep.kind, preloadSQL+"; "+joinSQL)
	})

	t.Run("Associations/PreloadAnyArrayParam", func(t *testing.T) {
		const anySQL = `SELECT item_code FROM gorm_line_items WHERE member_id = ANY($1) ORDER BY item_code`
		rows, err := conn.Query(ctx, anySQL, []int64{aliceID, bobID})
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Associations", "Array parameter bind WHERE col = ANY($1)", ep.kind,
				anySQL, "binds int8[] array OID 1016 and returns 3 rows", formatPGError(err))
			return
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			count++
		}
		if err := rows.Err(); err != nil {
			globalORMScorecard.knownGap(t, orm, "Associations", "Array parameter bind WHERE col = ANY($1)", ep.kind,
				anySQL, "binds int8[] array OID 1016 and returns 3 rows", formatPGError(err))
			return
		}
		if count != 3 {
			t.Fatalf("ANY($1) row count = %d, want 3", count)
		}
		globalORMScorecard.pass(orm, "Associations", "Array parameter bind WHERE col = ANY($1)", ep.kind, anySQL)
	})

	// 10. Interactive Transactions: BEGIN / COMMIT / ROLLBACK + 23505 / 23503 recovery + SAVEPOINT.
	t.Run("Transactions/CommitAndRollback", func(t *testing.T) {
		// Commit across two tables.
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN commit tx: %v", err)
		}
		var newUID int64
		if err := tx.QueryRow(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "dave@gorm.dev", "Dave").Scan(&newUID); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("tx INSERT member: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO gorm_line_items (member_id, item_code, total_cents) VALUES ($1, $2, $3)`, newUID, "ORD-400", int64(4200)); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("tx INSERT line item: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("tx COMMIT: %v", err)
		}
		var cnt int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_line_items WHERE item_code = $1`, "ORD-400").Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("post-commit ORD-400 count=%d err=%v, want 1", cnt, err)
		}

		// Rollback across two tables.
		tx, err = conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN rollback tx: %v", err)
		}
		var rolledUID int64
		if err := tx.QueryRow(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "rolled@gorm.dev", "Rolled").Scan(&rolledUID); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("tx INSERT rolled member: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO gorm_line_items (member_id, item_code, total_cents) VALUES ($1, $2, $3)`, rolledUID, "ORD-ROLL", int64(100)); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("tx INSERT rolled line item: %v", err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatalf("tx ROLLBACK: %v", err)
		}
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_members WHERE email = $1`, "rolled@gorm.dev").Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("post-rollback member count=%d err=%v, want 0", cnt, err)
		}
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_line_items WHERE item_code = $1`, "ORD-ROLL").Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("post-rollback item count=%d err=%v, want 0", cnt, err)
		}
		globalORMScorecard.pass(orm, "Transactions", "Interactive BEGIN/COMMIT & ROLLBACK multi-table", ep.kind,
			`BEGIN; INSERT gorm_members RETURNING id; INSERT gorm_line_items; COMMIT/ROLLBACK`)
	})

	t.Run("Transactions/ErrorRecovery23505And23503", func(t *testing.T) {
		// 23505 (duplicate primary key) inside BEGIN -> 25P02 until ROLLBACK -> session recovers cleanly.
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN 23505 tx: %v", err)
		}
		_, err = tx.Exec(ctx, `INSERT INTO gorm_members (id, email, name) VALUES ($1, $2, $3)`, aliceID, "dup@gorm.dev", "Dup Alice")
		if err == nil {
			err = tx.Commit(ctx)
			if !isPGErrorCode(err, "23505") {
				t.Fatalf("duplicate PK inside tx = %v, want SQLSTATE 23505", err)
			}
		} else {
			if !isPGErrorCode(err, "23505") {
				_ = tx.Rollback(ctx)
				t.Fatalf("duplicate PK inside tx = %v, want SQLSTATE 23505", err)
			}
			_, nextErr := tx.Exec(ctx, `SELECT 1`)
			if !isPGErrorCode(nextErr, "25P02") {
				_ = tx.Rollback(ctx)
				t.Fatalf("statement after 23505 in tx = %v, want SQLSTATE 25P02", nextErr)
			}
			if err := tx.Rollback(ctx); err != nil {
				t.Fatalf("ROLLBACK after 23505: %v", err)
			}
		}

		var one int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_members WHERE id = $1`, aliceID).Scan(&one); err != nil || one != 1 {
			t.Fatalf("post-23505 recovery query = %d, %v; want 1", one, err)
		}

		// 23503 (foreign key violation) inside BEGIN -> ROLLBACK -> session recovers cleanly.
		tx, err = conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN 23503 tx: %v", err)
		}
		_, err = tx.Exec(ctx, `INSERT INTO gorm_line_items (member_id, item_code, total_cents) VALUES ($1, $2, $3)`, int64(999999999), "ORD-ORPHAN", int64(500))
		if err == nil {
			err = tx.Commit(ctx)
			if !isPGErrorCode(err, "23503") {
				t.Fatalf("FK violation inside tx = %v, want SQLSTATE 23503", err)
			}
		} else {
			if !isPGErrorCode(err, "23503") {
				_ = tx.Rollback(ctx)
				t.Fatalf("FK violation inside tx = %v, want SQLSTATE 23503", err)
			}
			if err := tx.Rollback(ctx); err != nil {
				t.Fatalf("ROLLBACK after 23503: %v", err)
			}
		}
		var zero int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_line_items WHERE item_code = $1`, "ORD-ORPHAN").Scan(&zero); err != nil || zero != 0 {
			t.Fatalf("post-23503 recovery count = %d, %v; want 0", zero, err)
		}
		globalORMScorecard.pass(orm, "Transactions", "Error recovery after 23505 (PK/UNIQUE) & 23503 (FK)", ep.kind,
			`BEGIN; INSERT dup(23505)/orphan(23503); ROLLBACK; SELECT`)
	})

	t.Run("Transactions/SavepointNestedTx", func(t *testing.T) {
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN savepoint tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		var spUID int64
		if err := tx.QueryRow(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "sp@gorm.dev", "SavepointUser").Scan(&spUID); err != nil {
			t.Fatalf("outer INSERT before SAVEPOINT: %v", err)
		}
		if _, err := tx.Exec(ctx, `SAVEPOINT sp_gorm`); err != nil {
			globalORMScorecard.knownGap(t, orm, "Transactions", "Nested tx via SAVEPOINT + ROLLBACK TO SAVEPOINT", ep.kind,
				`SAVEPOINT sp_gorm; ...; ROLLBACK TO SAVEPOINT sp_gorm`, "recovers inner failure and commits outer write", formatPGError(err))
			return
		}
		_, dupErr := tx.Exec(ctx, `INSERT INTO gorm_members (id, email, name) VALUES ($1, $2, $3)`, aliceID, "dup-sp@gorm.dev", "Dup")
		if dupErr == nil {
			_, dupErr = tx.Exec(ctx, `INSERT INTO gorm_line_items (member_id, item_code, total_cents) VALUES ($1, $2, $3)`, int64(888888888), "ORD-SP-BAD", int64(10))
		}
		if dupErr == nil {
			globalORMScorecard.knownGap(t, orm, "Transactions", "Nested tx via SAVEPOINT + ROLLBACK TO SAVEPOINT", ep.kind,
				`SAVEPOINT sp_gorm; INSERT dup; ROLLBACK TO SAVEPOINT sp_gorm`,
				"duplicate PK/FK fails immediately inside SAVEPOINT so ROLLBACK TO SAVEPOINT can recover",
				"constraint violation was not raised before COMMIT")
			return
		}
		if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_gorm`); err != nil {
			globalORMScorecard.knownGap(t, orm, "Transactions", "Nested tx via SAVEPOINT + ROLLBACK TO SAVEPOINT", ep.kind,
				`ROLLBACK TO SAVEPOINT sp_gorm`, "restores clean tx state", formatPGError(err))
			return
		}
		if _, err := tx.Exec(ctx, `RELEASE SAVEPOINT sp_gorm`); err != nil {
			t.Fatalf("RELEASE SAVEPOINT sp_gorm: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("COMMIT after SAVEPOINT recovery: %v", err)
		}
		var cnt int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM gorm_members WHERE email = $1`, "sp@gorm.dev").Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("outer member after savepoint commit count=%d err=%v, want 1", cnt, err)
		}
		globalORMScorecard.pass(orm, "Transactions", "Nested tx via SAVEPOINT + ROLLBACK TO SAVEPOINT", ep.kind,
			`BEGIN; SAVEPOINT sp_gorm; ROLLBACK TO SAVEPOINT sp_gorm; COMMIT`)
	})

	// 11. database/sql + lib/pq driver parity.
	t.Run("DriverParity/DatabaseSQLWithLibPQ", func(t *testing.T) {
		db := ep.openStdSQL(t, ctx, "postgres")
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("lib/pq Conn: %v", err)
		}
		defer c.Close()

		tx, err := c.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("lib/pq BeginTx: %v", err)
		}
		var pqUID int64
		if err := tx.QueryRowContext(ctx, `INSERT INTO gorm_members (email, name) VALUES ($1, $2) RETURNING id`, "libpq@gorm.dev", "LibPQ").Scan(&pqUID); err != nil {
			_ = tx.Rollback()
			t.Fatalf("lib/pq INSERT RETURNING: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("lib/pq Commit: %v", err)
		}
		if pqUID <= 0 {
			t.Fatalf("lib/pq returned id=%d, want >0", pqUID)
		}
		var gotName string
		if err := c.QueryRowContext(ctx, `SELECT name FROM gorm_members WHERE id = $1`, pqUID).Scan(&gotName); err != nil {
			t.Fatalf("lib/pq SELECT: %v", err)
		}
		if unquoteWireText(gotName) != "LibPQ" {
			t.Fatalf("lib/pq SELECT name = %q, want LibPQ", gotName)
		}
		globalORMScorecard.pass(orm, "Driver Parity", "database/sql (lib/pq) CRUD & transactions", ep.kind,
			`database/sql(postgres): BEGIN; INSERT ... RETURNING id; COMMIT; SELECT`)
	})
}
