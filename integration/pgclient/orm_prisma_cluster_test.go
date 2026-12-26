package pgclient_test

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestORMPrisma qualifies real Prisma Client and Prisma Migrate patterns over
// live TCP pgwire (pgx/v5) against both embedded and RF3 cluster endpoints:
// introspection, _prisma_migrations tracking, nested-create interactive
// transactions, upsert, cursor pagination, GROUP BY/HAVING aggregations,
// JSONB field filtering, and ALTER TABLE / INDEX migration sequences.
func TestORMPrisma(t *testing.T) {
	runORMAgainstEndpoints(t, "prisma", runPrismaQualification)
	t.Log(globalORMScorecard.formatReport("Prisma"))
}

func runPrismaQualification(t *testing.T, ep *ormEndpoint) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	const orm = "Prisma"
	conn := ep.connectPGXTyped(t, ctx)

	// 1. Prisma Migrate tracking table + base schema setup.
	const migrationsDDL = `CREATE TABLE "_prisma_migrations" (
		id TEXT PRIMARY KEY,
		checksum TEXT NOT NULL,
		migration_name TEXT NOT NULL,
		applied_steps_count INTEGER NOT NULL DEFAULT 0
	)`
	const authorsDDL = `CREATE TABLE prisma_authors (
		id BIGSERIAL PRIMARY KEY,
		email TEXT NOT NULL UNIQUE,
		display_name TEXT NOT NULL
	)`
	const postsDDL = `CREATE TABLE prisma_posts (
		id BIGSERIAL PRIMARY KEY,
		author_id BIGINT NOT NULL REFERENCES prisma_authors(id) ON DELETE CASCADE,
		slug TEXT NOT NULL UNIQUE,
		title TEXT NOT NULL,
		published BOOLEAN NOT NULL DEFAULT false
	)`
	for _, ddl := range []string{migrationsDDL, authorsDDL, postsDDL} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("Prisma setup DDL %q: %v", ddl, err)
		}
	}

	t.Run("Migrate/MigrationsTrackingTable", func(t *testing.T) {
		const insMig = `INSERT INTO "_prisma_migrations" (id, checksum, migration_name) VALUES ($1, $2, $3)`
		if _, err := conn.Exec(ctx, insMig, "mig-001", "sha256:abc", "20261212_init"); err != nil {
			t.Fatalf("INSERT _prisma_migrations: %v", err)
		}
		if _, err := conn.Exec(ctx, `UPDATE "_prisma_migrations" SET applied_steps_count = $1 WHERE id = $2`, int32(3), "mig-001"); err != nil {
			t.Fatalf("UPDATE _prisma_migrations: %v", err)
		}
		var steps int64
		if err := conn.QueryRow(ctx, `SELECT applied_steps_count FROM "_prisma_migrations" WHERE id = $1`, "mig-001").Scan(&steps); err != nil || steps != 3 {
			t.Fatalf("SELECT _prisma_migrations applied_steps_count = %d, %v; want 3", steps, err)
		}
		globalORMScorecard.pass(orm, "Prisma Migrate", "_prisma_migrations tracking table lifecycle", ep.kind, migrationsDDL)
	})

	// 2. Prisma Introspection Queries.
	t.Run("Introspection/InformationSchemaConstraintsAndKeys", func(t *testing.T) {
		const tcSQL = `SELECT constraint_name, table_name, constraint_type FROM information_schema.table_constraints WHERE table_schema = 'public' AND table_name = 'prisma_posts' ORDER BY constraint_name`
		rows, err := conn.Query(ctx, tcSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				tcSQL, "lists PRIMARY KEY, UNIQUE, FOREIGN KEY constraints on prisma_posts", formatPGError(err))
			return
		}
		types := map[string]bool{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var cname, tname, ctype string
			if err := r.Scan(&cname, &tname, &ctype); err != nil {
				return err
			}
			types[ctype] = true
			return nil
		}); err != nil {
			t.Fatalf("table_constraints: %v", err)
		}
		if !types["PRIMARY KEY"] {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				tcSQL, "reports PRIMARY KEY, UNIQUE, FOREIGN KEY", fmt.Sprintf("got types=%v", types))
			return
		}

		const kcuSQL = `SELECT column_name, constraint_name FROM information_schema.key_column_usage WHERE table_schema = 'public' AND table_name = 'prisma_posts' ORDER BY ordinal_position`
		rows, err = conn.Query(ctx, kcuSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				kcuSQL, "lists key columns for prisma_posts", formatPGError(err))
			return
		}
		kcuCount := 0
		if err := scanAllRows(rows, func(pgx.Rows) error {
			kcuCount++
			return nil
		}); err != nil {
			t.Fatalf("key_column_usage: %v", err)
		}
		if kcuCount == 0 {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				kcuSQL, "at least 1 key column row", "returned 0 rows")
			return
		}

		const rcSQL = `SELECT constraint_name, delete_rule FROM information_schema.referential_constraints WHERE constraint_schema = 'public'`
		rows, err = conn.Query(ctx, rcSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				rcSQL, "lists foreign key delete rules", formatPGError(err))
			return
		}
		rcCount := 0
		if err := scanAllRows(rows, func(pgx.Rows) error {
			rcCount++
			return nil
		}); err != nil {
			t.Fatalf("referential_constraints: %v", err)
		}
		if rcCount == 0 {
			globalORMScorecard.knownGap(t, orm, "Introspection", "information_schema constraints & key usage", ep.kind,
				rcSQL, "reports FK from prisma_posts.author_id -> prisma_authors.id", "returned 0 rows")
			return
		}
		globalORMScorecard.pass(orm, "Introspection", "information_schema constraints & key usage", ep.kind, tcSQL+"; "+kcuSQL+"; "+rcSQL)
	})

	t.Run("Introspection/PGEnumAndCurrentSchemas", func(t *testing.T) {
		// Prisma schema engine queries pg_enum to introspect custom enum types.
		const enumSQL = `SELECT n.nspname, t.typname, e.enumlabel FROM pg_catalog.pg_enum e JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace`
		rows, err := conn.Query(ctx, enumSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Introspection", "pg_catalog.pg_enum introspection query", ep.kind,
				enumSQL, "returns 0 rows cleanly when no enum types exist", formatPGError(err))
			return
		}
		rows.Close()
		globalORMScorecard.pass(orm, "Introspection", "pg_catalog.pg_enum introspection query", ep.kind, enumSQL)
	})

	// 3. Nested-Create Multi-Table Interactive Transaction.
	t.Run("NestedCreate/SerialPKWithUniqueParent", func(t *testing.T) {
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN serial+unique nested-create: %v", err)
		}
		var authorID int64
		const insAuthor = `INSERT INTO prisma_authors (email, display_name) VALUES ($1, $2) RETURNING id`
		if err := tx.QueryRow(ctx, insAuthor, "serial-probe@prisma.io", "Serial Probe").Scan(&authorID); err != nil {
			_ = tx.Rollback(ctx)
			globalORMScorecard.knownGap(t, orm, "Nested Create", "Parent INSERT omitting BIGSERIAL PK with UNIQUE col", ep.kind,
				insAuthor,
				"generates BIGSERIAL id and returns it inside BEGIN tx",
				formatPGError(err))
			return
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatalf("ROLLBACK serial probe: %v", err)
		}
		globalORMScorecard.pass(orm, "Nested Create", "Parent INSERT omitting BIGSERIAL PK with UNIQUE col", ep.kind, insAuthor)
	})

	t.Run("NestedCreate/InteractiveTxWithGlobalUniqueIndex", func(t *testing.T) {
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN nested-create unique: %v", err)
		}
		const insAuthor = `INSERT INTO prisma_authors (id, email, display_name) VALUES ($1, $2, $3) RETURNING id`
		var authorID int64
		if err := tx.QueryRow(ctx, insAuthor, int64(301), "uq-tx@prisma.io", "UniqueTx").Scan(&authorID); err != nil {
			_ = tx.Rollback(ctx)
			globalORMScorecard.knownGap(t, orm, "Nested Create", "Interactive tx writes to tables with UNIQUE global index", ep.kind,
				insAuthor, "commits parent + child writes with secondary UNIQUE columns inside BEGIN...COMMIT", formatPGError(err))
			return
		}
		const insPost = `INSERT INTO prisma_posts (id, author_id, slug, title) VALUES ($1, $2, $3, $4)`
		if _, err := tx.Exec(ctx, insPost, int64(401), authorID, "uq-slug-1", "Unique Post"); err != nil {
			_ = tx.Rollback(ctx)
			globalORMScorecard.knownGap(t, orm, "Nested Create", "Interactive tx writes to tables with UNIQUE global index", ep.kind,
				insPost, "commits parent + child writes with secondary UNIQUE columns inside BEGIN...COMMIT", formatPGError(err))
			return
		}
		if err := tx.Commit(ctx); err != nil {
			globalORMScorecard.knownGap(t, orm, "Nested Create", "Interactive tx writes to tables with UNIQUE global index", ep.kind,
				`BEGIN; INSERT prisma_authors; INSERT prisma_posts; COMMIT`,
				"commits interactive tx across tables with global UNIQUE indexes",
				formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Nested Create", "Interactive tx writes to tables with UNIQUE global index", ep.kind,
			`BEGIN; INSERT prisma_authors; INSERT prisma_posts; COMMIT`)
	})

	t.Run("NestedCreate/ParentReturningChildFKAndJoinVerify", func(t *testing.T) {
		// Use FK-linked tables without secondary global UNIQUE indexes so real
		// multi-table interactive transactions + FK enforcement + in-tx JOIN are
		// verified end-to-end on both embedded and RF3 cluster endpoints.
		for _, ddl := range []string{
			`CREATE TABLE prisma_tx_authors (id BIGSERIAL PRIMARY KEY, display_name TEXT NOT NULL)`,
			`CREATE TABLE prisma_tx_posts (id BIGSERIAL PRIMARY KEY, author_id BIGINT NOT NULL REFERENCES prisma_tx_authors(id) ON DELETE CASCADE, slug TEXT NOT NULL, title TEXT NOT NULL)`,
		} {
			if _, err := conn.Exec(ctx, ddl); err != nil {
				t.Fatalf("CREATE TABLE for nested-create: %v", err)
			}
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN nested-create: %v", err)
		}
		var authorID int64
		const insAuthor = `INSERT INTO prisma_tx_authors (display_name) VALUES ($1) RETURNING id`
		if err := tx.QueryRow(ctx, insAuthor, "Ada Lovelace").Scan(&authorID); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("nested-create parent INSERT RETURNING: %v", err)
		}
		const insPost = `INSERT INTO prisma_tx_posts (author_id, slug, title) VALUES ($1, $2, $3)`
		if _, err := tx.Exec(ctx, insPost, authorID, "notes-on-engine", "Notes on the Analytical Engine"); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("nested-create child 1 INSERT: %v", err)
		}
		if _, err := tx.Exec(ctx, insPost, authorID, "algorithm-g", "Algorithm G"); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("nested-create child 2 INSERT: %v", err)
		}

		// Verify read-your-writes JOIN inside the same interactive transaction.
		const joinSQL = `
			SELECT a.display_name, p.slug
			FROM prisma_tx_authors a
			JOIN prisma_tx_posts p ON p.author_id = a.id
			WHERE a.id = $1
			ORDER BY p.slug`
		rows, err := tx.Query(ctx, joinSQL, authorID)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("nested-create in-tx JOIN: %v", err)
		}
		var slugs []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var author, slug string
			if err := r.Scan(&author, &slug); err != nil {
				return err
			}
			slugs = append(slugs, unquoteWireText(slug))
			return nil
		}); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("nested-create JOIN: %v", err)
		}
		if strings.Join(slugs, ",") != "algorithm-g,notes-on-engine" {
			_ = tx.Rollback(ctx)
			t.Fatalf("in-tx nested-create slugs = %v, want [algorithm-g notes-on-engine]", slugs)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("nested-create COMMIT: %v", err)
		}

		// Atomicity check: child FK violation rolls back parent too!
		tx2, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("BEGIN nested-create failure tx: %v", err)
		}
		var tempID int64
		if err := tx2.QueryRow(ctx, insAuthor, "Should Rollback").Scan(&tempID); err != nil {
			_ = tx2.Rollback(ctx)
			t.Fatalf("parent INSERT in rollback tx: %v", err)
		}
		_, fkErr := tx2.Exec(ctx, insPost, int64(999999999), "orphan-slug", "Orphan")
		if fkErr == nil {
			fkErr = tx2.Commit(ctx)
			if !isPGErrorCode(fkErr, "23503") {
				t.Fatalf("nested-create invalid FK = %v, want SQLSTATE 23503", fkErr)
			}
		} else {
			if !isPGErrorCode(fkErr, "23503") {
				_ = tx2.Rollback(ctx)
				t.Fatalf("nested-create invalid FK = %v, want SQLSTATE 23503", fkErr)
			}
			if err := tx2.Rollback(ctx); err != nil {
				t.Fatalf("nested-create ROLLBACK: %v", err)
			}
		}
		var leaked int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM prisma_tx_authors WHERE display_name = $1`, "Should Rollback").Scan(&leaked); err != nil || leaked != 0 {
			t.Fatalf("aborted nested-create leaked parent rows = %d, err=%v; want 0", leaked, err)
		}
		globalORMScorecard.pass(orm, "Nested Create", "BEGIN -> parent INSERT RETURNING -> child FK INSERT -> JOIN -> COMMIT/ROLLBACK", ep.kind,
			`BEGIN; INSERT prisma_tx_authors RETURNING id; INSERT prisma_tx_posts; SELECT JOIN; COMMIT`)
	})

	// 4. Upsert (ON CONFLICT DO UPDATE).
	const settingsDDL = `CREATE TABLE prisma_settings (
		id BIGINT PRIMARY KEY,
		bio TEXT NOT NULL
	)`
	const upsertTblDDL = `CREATE TABLE prisma_profiles (
		id BIGINT PRIMARY KEY,
		handle TEXT NOT NULL UNIQUE,
		bio TEXT NOT NULL
	)`
	for _, ddl := range []string{settingsDDL, upsertTblDDL} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("CREATE TABLE for upsert: %v", err)
		}
	}

	t.Run("Upsert/OnConflictPKDoUpdate", func(t *testing.T) {
		const upsertSQL = `
			INSERT INTO prisma_settings (id, bio)
			VALUES ($1, $2)
			ON CONFLICT (id) DO UPDATE SET bio = EXCLUDED.bio`
		if _, err := conn.Exec(ctx, upsertSQL, int64(1), "v1"); err != nil {
			t.Fatalf("upsert create: %v", err)
		}
		if _, err := conn.Exec(ctx, upsertSQL, int64(1), "v2"); err != nil {
			t.Fatalf("upsert update: %v", err)
		}
		var bio string
		if err := conn.QueryRow(ctx, `SELECT bio FROM prisma_settings WHERE id = $1`, int64(1)).Scan(&bio); err != nil || unquoteWireText(bio) != "v2" {
			t.Fatalf("upsert bio = %q, err=%v; want v2", bio, err)
		}
		globalORMScorecard.pass(orm, "Upsert", "INSERT ... ON CONFLICT (id) DO UPDATE", ep.kind, upsertSQL)
	})

	t.Run("Upsert/OnConflictPKWithUniqueGlobalIndex", func(t *testing.T) {
		const uqUpsertSQL = `
			INSERT INTO prisma_profiles (id, handle, bio)
			VALUES ($1, $2, $3)
			ON CONFLICT (id) DO UPDATE SET bio = EXCLUDED.bio`
		if _, err := conn.Exec(ctx, uqUpsertSQL, int64(1), "ada", "v1"); err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "ON CONFLICT (id) DO UPDATE on table with UNIQUE col", ep.kind,
				uqUpsertSQL, "upserts row while maintaining secondary UNIQUE index on handle", formatPGError(err))
			return
		}
		if _, err := conn.Exec(ctx, uqUpsertSQL, int64(1), "ada", "v2"); err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "ON CONFLICT (id) DO UPDATE on table with UNIQUE col", ep.kind,
				uqUpsertSQL, "updates existing row on conflict", formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Upsert", "ON CONFLICT (id) DO UPDATE on table with UNIQUE col", ep.kind, uqUpsertSQL)
	})

	t.Run("Upsert/OnConflictPKDoUpdateReturning", func(t *testing.T) {
		const upsertRetSQL = `
			INSERT INTO prisma_settings (id, bio)
			VALUES ($1, $2)
			ON CONFLICT (id) DO UPDATE SET bio = EXCLUDED.bio
			RETURNING id, bio`
		var id int64
		var bio string
		if err := conn.QueryRow(ctx, upsertRetSQL, int64(1), "v3").Scan(&id, &bio); err != nil {
			globalORMScorecard.knownGap(t, orm, "Upsert", "INSERT ... ON CONFLICT (id) DO UPDATE RETURNING", ep.kind,
				upsertRetSQL, "returns (1, 'v3')", formatPGError(err))
			return
		}
		if id != 1 || unquoteWireText(bio) != "v3" {
			t.Fatalf("upsert RETURNING = (%d, %q), want (1, v3)", id, bio)
		}
		globalORMScorecard.pass(orm, "Upsert", "INSERT ... ON CONFLICT (id) DO UPDATE RETURNING", ep.kind, upsertRetSQL)
	})

	// 5. Cursor-Based Pagination & 6. Aggregations (COUNT/SUM/AVG/MIN/MAX + GROUP BY/HAVING).
	const itemsDDL = `CREATE TABLE prisma_items (
		id BIGINT PRIMARY KEY,
		category TEXT NOT NULL,
		amount DOUBLE PRECISION NOT NULL,
		meta JSONB
	)`
	if _, err := conn.Exec(ctx, itemsDDL); err != nil {
		t.Fatalf("CREATE TABLE prisma_items: %v", err)
	}
	for i := int64(1); i <= 15; i++ {
		cat := "books"
		tier := "free"
		beta := "false"
		if i%3 == 0 {
			cat = "hardware"
			tier = "pro"
			beta = "true"
		} else if i%3 == 1 {
			cat = "software"
			tier = "pro"
		}
		if i == 15 {
			cat = "rare" // only 1 item -> filtered out by HAVING COUNT(*) >= 2
		}
		// Insert whole JSON document so meta is stored as a nested JSONB object.
		doc := fmt.Sprintf(`{"id":%d,"category":"%s","amount":%d.0,"meta":{"tier":"%s","rank":%d,"flags":{"beta":%s}}}`, i, cat, i*10, tier, i, beta)
		if _, err := conn.Exec(ctx, `INSERT INTO prisma_items VALUES ($1)`, doc); err != nil {
			t.Fatalf("seed prisma_items %d: %v", i, err)
		}
	}

	t.Run("Pagination/CursorWhereIDGtOrderLimit", func(t *testing.T) {
		const pageSQL = `SELECT id FROM prisma_items WHERE id > $1 ORDER BY id ASC LIMIT $2`
		var collected []int64
		var cursor int64 = 0
		const pageSize int64 = 4
		pages := 0
		for {
			rows, err := conn.Query(ctx, pageSQL, cursor, pageSize)
			if err != nil {
				t.Fatalf("cursor page %d (cursor=%d): %v", pages, cursor, err)
			}
			pageCount := 0
			if err := scanAllRows(rows, func(r pgx.Rows) error {
				var id int64
				if err := r.Scan(&id); err != nil {
					return err
				}
				collected = append(collected, id)
				cursor = id
				pageCount++
				return nil
			}); err != nil {
				t.Fatalf("cursor page %d: %v", pages, err)
			}
			if pageCount == 0 {
				break
			}
			pages++
			if pages > 10 {
				t.Fatal("cursor pagination exceeded expected page count")
			}
		}
		if len(collected) != 15 || pages != 4 {
			t.Fatalf("cursor pagination collected=%d pages=%d, want 15 items across 4 pages", len(collected), pages)
		}
		for i, id := range collected {
			if id != int64(i+1) {
				t.Fatalf("cursor pagination item[%d]=%d, want %d", i, id, i+1)
			}
		}
		globalORMScorecard.pass(orm, "Pagination", "Cursor pagination WHERE id > $1 ORDER BY id LIMIT $2", ep.kind, pageSQL)
	})

	t.Run("Aggregations/CountSumAvgMinMaxGroupByHaving", func(t *testing.T) {
		const aggSQL = `
			SELECT category, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount)
			FROM prisma_items
			GROUP BY category
			HAVING COUNT(*) >= $1
			ORDER BY category`
		rows, err := conn.Query(ctx, aggSQL, int64(2))
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Aggregations", "COUNT/SUM/AVG/MIN/MAX + GROUP BY + HAVING", ep.kind,
				aggSQL, "returns books, hardware, software aggregates (excluding rare)", formatPGError(err))
			return
		}
		defer rows.Close()
		type aggRow struct {
			cat              string
			cnt              int64
			sum, avg, mn, mx float64
		}
		got := map[string]aggRow{}
		for rows.Next() {
			var r aggRow
			if err := rows.Scan(&r.cat, &r.cnt, &r.sum, &r.avg, &r.mn, &r.mx); err != nil {
				t.Fatalf("scan aggregation row: %v", err)
			}
			r.cat = unquoteWireText(r.cat)
			got[r.cat] = r
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("aggregation rows err: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("HAVING COUNT(*) >= 2 returned %d groups (%v), want 3 (books, hardware, software)", len(got), got)
		}
		if _, hasRare := got["rare"]; hasRare {
			t.Fatalf("HAVING failed to exclude rare group: %v", got)
		}
		// hardware has ids 3, 6, 9, 12 -> amounts 30, 60, 90, 120 -> cnt=4, sum=300, avg=75, min=30, max=120.
		hw := got["hardware"]
		if hw.cnt != 4 || math.Abs(hw.sum-300) > 1e-6 || math.Abs(hw.avg-75) > 1e-6 || math.Abs(hw.mn-30) > 1e-6 || math.Abs(hw.mx-120) > 1e-6 {
			t.Fatalf("hardware aggregate = %+v, want cnt=4 sum=300 avg=75 min=30 max=120", hw)
		}
		globalORMScorecard.pass(orm, "Aggregations", "COUNT/SUM/AVG/MIN/MAX + GROUP BY + HAVING", ep.kind, aggSQL)
	})

	// 7. JSONB Field Filtering.
	t.Run("JSONB/PathExtractionOperators", func(t *testing.T) {
		const jsonPathSQL = `SELECT id FROM prisma_items WHERE meta->>'tier' = $1 AND meta->'flags'->>'beta' = 'true' ORDER BY id`
		rows, err := conn.Query(ctx, jsonPathSQL, "pro")
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "JSONB path extraction (->> and ->)", ep.kind,
				jsonPathSQL, "returns ids [3, 6, 9, 12, 15]", formatPGError(err))
			return
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan jsonb path: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "JSONB path extraction (->> and ->)", ep.kind,
				jsonPathSQL, "returns ids [3, 6, 9, 12, 15]", formatPGError(err))
			return
		}
		if len(ids) != 5 || ids[0] != 3 || ids[4] != 15 {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "JSONB path extraction (->> and ->)", ep.kind,
				jsonPathSQL, "returns 5 matching ids [3 6 9 12 15]", fmt.Sprintf("got ids=%v", ids))
			return
		}
		globalORMScorecard.pass(orm, "JSONB Filtering", "JSONB path extraction (->> and ->)", ep.kind, jsonPathSQL)
	})

	t.Run("JSONB/PathExtractionWithBoolTextParam", func(t *testing.T) {
		const paramPathSQL = `SELECT id FROM prisma_items WHERE meta->'flags'->>'beta' = $1 ORDER BY id`
		rows, err := conn.Query(ctx, paramPathSQL, "true")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan jsonb bool-text param: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if want := []int64{3, 6, 9, 12, 15}; !slices.Equal(ids, want) {
			t.Fatalf("JSONB text filter returned %v, want %v", ids, want)
		}
		globalORMScorecard.pass(orm, "JSONB Filtering", "JSONB ->> comparison with string 'true' param", ep.kind, paramPathSQL)
	})

	t.Run("JSONB/ContainmentOperator", func(t *testing.T) {
		const containSQL = `SELECT COUNT(*) FROM prisma_items WHERE meta @> '{"tier":"pro"}'::jsonb`
		var cnt int64
		if err := conn.QueryRow(ctx, containSQL).Scan(&cnt); err != nil {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "JSONB containment operator (@>)", ep.kind,
				containSQL, "returns count=10 for tier=pro documents", formatPGError(err))
			return
		}
		if cnt != 10 {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "JSONB containment operator (@>)", ep.kind,
				containSQL, "returns count=10 for tier=pro documents", fmt.Sprintf("returned count=%d (single-quoted JSONB literal not parsed as JSON object for @>)", cnt))
			return
		}
		globalORMScorecard.pass(orm, "JSONB Filtering", "JSONB containment operator (@>)", ep.kind, containSQL)
	})

	t.Run("JSONB/StringLiteralInsertIntoJSONBColumn", func(t *testing.T) {
		// Standard PostgreSQL/Prisma syntax inserts JSONB via single-quoted JSON string literal.
		const strLitSQL = `INSERT INTO prisma_items (id, category, amount, meta) VALUES (99, 'json_lit', 1.0, '{"tier":"pro"}')`
		if _, err := conn.Exec(ctx, strLitSQL); err != nil {
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "Single-quoted JSON string literal into JSONB column", ep.kind,
				strLitSQL, "parses JSON text literal into JSONB object so meta->>'tier' = 'pro'", formatPGError(err))
			return
		}
		var tier *string
		if err := conn.QueryRow(ctx, `SELECT meta->>'tier' FROM prisma_items WHERE id = 99`).Scan(&tier); err != nil {
			t.Fatalf("SELECT meta->>'tier' for id=99: %v", err)
		}
		if tier == nil || unquoteWireText(*tier) != "pro" {
			got := "<NULL>"
			if tier != nil {
				got = *tier
			}
			globalORMScorecard.knownGap(t, orm, "JSONB Filtering", "Single-quoted JSON string literal into JSONB column", ep.kind,
				strLitSQL,
				`meta->>'tier' returns "pro" (stored as JSONB object)`,
				fmt.Sprintf("meta->>'tier' returned %s (single-quoted JSON literal was stored as a JSON string instead of parsed JSONB object)", got))
			return
		}
		globalORMScorecard.pass(orm, "JSONB Filtering", "Single-quoted JSON string literal into JSONB column", ep.kind, strLitSQL)
	})

	// 8. ALTER TABLE & INDEX Migration Sequences.
	// Order clean online DDL first (ADD COLUMN, CREATE INDEX, CREATE UNIQUE INDEX,
	// RENAME COLUMN, ALTER COLUMN TYPE), then isolate SET/DROP DEFAULT & NOT NULL
	// and DROP COLUMN on separate tables with bounded timeouts so a stalled rollout
	// on one table cannot poison subsequent DDL checks.
	const migTblDDL = `CREATE TABLE prisma_mig_target (
		id BIGINT PRIMARY KEY,
		title TEXT NOT NULL,
		legacy_code TEXT,
		score INTEGER
	)`
	if _, err := conn.Exec(ctx, migTblDDL); err != nil {
		t.Fatalf("CREATE TABLE prisma_mig_target: %v", err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO prisma_mig_target (id, title, legacy_code, score) VALUES (1, 'initial', 'L1', 10)`); err != nil {
		t.Fatalf("seed prisma_mig_target: %v", err)
	}

	t.Run("AlterMigrations/AddColumn", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 20*time.Second)
		defer tcancel()
		const addSQL = `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`
		if _, err := c.Exec(tctx, addSQL); err != nil {
			t.Fatalf("%s: %v", addSQL, err)
		}
		if _, err := c.Exec(tctx, `UPDATE prisma_mig_target SET subtitle = $1 WHERE id = $2`, "sub-1", int64(1)); err != nil {
			t.Fatalf("UPDATE added column: %v", err)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "ALTER TABLE ADD COLUMN", ep.kind, addSQL)
	})

	t.Run("AlterMigrations/CreateIndex", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 25*time.Second)
		defer tcancel()
		const createIdxSQL = `CREATE INDEX idx_prisma_mig_score ON prisma_mig_target (score)`
		if _, err := c.Exec(tctx, createIdxSQL); err != nil {
			t.Fatalf("%s: %v", createIdxSQL, err)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "CREATE INDEX on existing table", ep.kind, createIdxSQL)
	})

	t.Run("AlterMigrations/CreateUniqueIndex", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 20*time.Second)
		defer tcancel()
		const createUniqueSQL = `CREATE UNIQUE INDEX uq_prisma_mig_score ON prisma_mig_target (score)`
		if _, err := c.Exec(tctx, createUniqueSQL); err != nil {
			t.Fatalf("%s: %v", createUniqueSQL, err)
		}
		_, dupErr := c.Exec(tctx, `INSERT INTO prisma_mig_target (id, title, score) VALUES (2, 'dup', 10)`)
		if !isPGErrorCode(dupErr, "23505") {
			t.Fatalf("duplicate after CREATE UNIQUE INDEX = %v, want SQLSTATE 23505", dupErr)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "CREATE UNIQUE INDEX on existing table", ep.kind, createUniqueSQL)
	})

	t.Run("AlterMigrations/RenameColumn", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 15*time.Second)
		defer tcancel()
		const renameSQL = `ALTER TABLE prisma_mig_target RENAME COLUMN title TO heading`
		if _, err := c.Exec(tctx, renameSQL); err != nil {
			t.Fatalf("%s: %v", renameSQL, err)
		}
		var heading string
		if err := c.QueryRow(tctx, `SELECT heading FROM prisma_mig_target WHERE id = 1`).Scan(&heading); err != nil || unquoteWireText(heading) != "initial" {
			t.Fatalf("SELECT renamed heading = %q, err=%v; want initial", heading, err)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "ALTER TABLE RENAME COLUMN", ep.kind, renameSQL)
	})

	t.Run("AlterMigrations/AlterColumnType", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 15*time.Second)
		defer tcancel()
		const alterTypeSQL = `ALTER TABLE prisma_mig_target ALTER COLUMN score TYPE DOUBLE PRECISION`
		if _, err := c.Exec(tctx, alterTypeSQL); err != nil {
			t.Fatalf("%s: %v", alterTypeSQL, err)
		}
		_, dupErr := c.Exec(tctx, `INSERT INTO prisma_mig_target (id, heading, score) VALUES (3, 'dup', 10.0)`)
		if !isPGErrorCode(dupErr, "23505") {
			t.Fatalf("duplicate after ALTER TYPE = %v, want SQLSTATE 23505", dupErr)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "ALTER TABLE ALTER COLUMN TYPE", ep.kind, alterTypeSQL)
	})

	t.Run("AlterMigrations/SetDropDefaultAndNotNull", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		tctx, tcancel := context.WithTimeout(ctx, 25*time.Second)
		defer tcancel()
		const seqSQL = `ALTER TABLE prisma_mig_target ALTER COLUMN score SET DEFAULT 42; SET NOT NULL; DROP NOT NULL; DROP DEFAULT`
		for _, stmt := range []string{
			`ALTER TABLE prisma_mig_target ALTER COLUMN score SET DEFAULT 42`,
			`ALTER TABLE prisma_mig_target ALTER COLUMN score SET NOT NULL`,
			`ALTER TABLE prisma_mig_target ALTER COLUMN score DROP NOT NULL`,
			`ALTER TABLE prisma_mig_target ALTER COLUMN score DROP DEFAULT`,
		} {
			if _, err := c.Exec(tctx, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "ALTER COLUMN SET/DROP DEFAULT & NOT NULL", ep.kind, seqSQL)
	})

	t.Run("AlterMigrations/DropPublicIndex", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		const dropSQL = `DROP INDEX public.idx_prisma_mig_score`
		if _, err := c.Exec(ctx, dropSQL); err != nil {
			t.Fatalf("%s: %v", dropSQL, err)
		}
		if _, err := c.Exec(ctx, `DROP INDEX IF EXISTS public.idx_prisma_mig_score`); err != nil {
			t.Fatalf("repeat drop: %v", err)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "DROP INDEX with public schema", ep.kind, dropSQL)
	})

	t.Run("AlterMigrations/DropColumn", func(t *testing.T) {
		c := ep.connectPGXTyped(t, ctx)
		if _, err := c.Exec(ctx, `CREATE TABLE prisma_mig_drop (id BIGINT PRIMARY KEY, keep_col TEXT NOT NULL, drop_me TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE prisma_mig_drop: %v", err)
		}
		if _, err := c.Exec(ctx, `INSERT INTO prisma_mig_drop (id, keep_col, drop_me) VALUES (1, 'ok', 'bye')`); err != nil {
			t.Fatalf("seed prisma_mig_drop: %v", err)
		}
		tctx, tcancel := context.WithTimeout(ctx, 20*time.Second)
		defer tcancel()
		const dropSQL = `ALTER TABLE prisma_mig_drop DROP COLUMN drop_me`
		if _, err := c.Exec(tctx, dropSQL); err != nil {
			t.Fatalf("%s: %v", dropSQL, err)
		}
		globalORMScorecard.pass(orm, "ALTER Migrations", "ALTER TABLE DROP COLUMN", ep.kind, dropSQL)
	})
}

func TestConcurrentSchemaJobs(t *testing.T) {
	runORMAgainstEndpoints(t, "jobs", func(t *testing.T, ep *ormEndpoint) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		a, b := ep.connectPGXTyped(t, ctx), ep.connectPGXTyped(t, ctx)
		for _, table := range []string{"job_left", "job_right"} {
			if _, err := a.Exec(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
		}
		start := make(chan struct{})
		done := make(chan error, 2)
		for i := range 2 {
			go func() {
				<-start
				conn, table := a, "job_left"
				if i == 1 {
					conn, table = b, "job_right"
				}
				_, err := conn.Exec(ctx, "ALTER TABLE "+table+" ADD COLUMN score BIGINT")
				done <- err
			}()
		}
		close(start)
		for range 2 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		for _, table := range []string{"job_left", "job_right"} {
			if _, err := a.Exec(ctx, "SELECT score FROM "+table); err != nil {
				t.Error(err)
			}
		}
	})
}
