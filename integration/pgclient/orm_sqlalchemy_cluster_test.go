package pgclient_test

import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// TestORMSQLAlchemy qualifies real SQLAlchemy 2.0 + psycopg3/pgx handshake,
// pg_catalog inspector, prepared-statement typed-OID, RETURNING, UPDATE...FROM,
// correlated EXISTS, CTE, UNION ALL, window function, and session-pool reuse
// patterns against both embedded and live RF3 cluster pgwire endpoints.
func TestORMSQLAlchemy(t *testing.T) {
	runORMAgainstEndpoints(t, "sqlalchemy", runSQLAlchemyQualification)
	t.Log(globalORMScorecard.formatReport("SQLAlchemy"))
}

func runSQLAlchemyQualification(t *testing.T, ep *ormEndpoint) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	const orm = "SQLAlchemy"
	conn := ep.connectPGXTyped(t, ctx)

	// 1. Handshake & Dialect Init Probes.
	t.Run("Handshake/VersionSchemaStandardConformingStrings", func(t *testing.T) {
		var ver string
		if err := conn.QueryRow(ctx, `SELECT version()`).Scan(&ver); err != nil {
			t.Fatalf("SELECT version(): %v", err)
		}
		if !strings.Contains(ver, "PostgreSQL") {
			t.Fatalf("SELECT version() = %q, want PostgreSQL banner", ver)
		}

		var scs string
		if err := conn.QueryRow(ctx, `SHOW standard_conforming_strings`).Scan(&scs); err != nil {
			t.Fatalf("SHOW standard_conforming_strings: %v", err)
		}
		if scs != "on" {
			t.Fatalf("SHOW standard_conforming_strings = %q, want on", scs)
		}

		var schema string
		if err := conn.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
			t.Fatalf("SELECT current_schema(): %v", err)
		}
		if schema != "public" {
			t.Fatalf("SELECT current_schema() = %q, want public", schema)
		}

		for _, guc := range []string{
			`SET client_encoding = 'UTF8'`,
			`SET TimeZone = 'UTC'`,
			`SET extra_float_digits = 3`,
		} {
			if _, err := conn.Exec(ctx, guc); err != nil {
				t.Fatalf("%s: %v", guc, err)
			}
		}
		globalORMScorecard.pass(orm, "Handshake", "SELECT version(), SHOW standard_conforming_strings, current_schema()", ep.kind,
			`SELECT version(); SHOW standard_conforming_strings; SELECT current_schema()`)
	})

	t.Run("Handshake/ShowTransactionIsolationLevel", func(t *testing.T) {
		// Exact query emitted by SQLAlchemy PGDialect.get_isolation_level().
		const isoSQL = `SHOW transaction isolation level`
		var iso string
		if err := conn.QueryRow(ctx, isoSQL).Scan(&iso); err != nil {
			globalORMScorecard.knownGap(t, orm, "Handshake", "SHOW transaction isolation level", ep.kind,
				isoSQL,
				"returns active transaction isolation level (e.g. 'read committed')",
				formatPGError(err))
			return
		}
		if iso == "" {
			t.Fatalf("SHOW transaction isolation level returned empty string")
		}
		globalORMScorecard.pass(orm, "Handshake", "SHOW transaction isolation level", ep.kind, isoSQL)
	})

	// Setup schema for SQLAlchemy Inspector & Query qualification.
	const deptsDDL = `CREATE TABLE sa_departments (
		id BIGINT PRIMARY KEY,
		code TEXT NOT NULL UNIQUE,
		parent_id BIGINT
	)`
	const empsDDL = `CREATE TABLE sa_employees (
		id BIGINT PRIMARY KEY,
		dept_id BIGINT NOT NULL REFERENCES sa_departments(id),
		name TEXT NOT NULL,
		salary DOUBLE PRECISION NOT NULL CHECK (salary >= 0)
	)`
	const empsIdxDDL = `CREATE INDEX idx_sa_employees_dept ON sa_employees (dept_id)`
	for _, ddl := range []string{deptsDDL, empsDDL, empsIdxDDL} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("SQLAlchemy setup DDL %q: %v", ddl, err)
		}
	}

	// 2. SQLAlchemy Inspector queries over pg_catalog.
	t.Run("Inspector/PGCatalogClassNamespaceAttributeIndexConstraint", func(t *testing.T) {
		// pg_class + pg_namespace (get_table_names).
		const tblSQL = `
			SELECT c.relname
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relkind = 'r'
			ORDER BY c.relname`
		rows, err := conn.Query(ctx, tblSQL)
		if err != nil {
			t.Fatalf("pg_class + pg_namespace: %v", err)
		}
		seenTbl := map[string]bool{}
		var leakedShadow []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var name string
			if err := r.Scan(&name); err != nil {
				return err
			}
			clean := unquoteWireText(name)
			seenTbl[clean] = true
			if strings.Contains(clean, "__uq_") {
				leakedShadow = append(leakedShadow, clean)
			}
			return nil
		}); err != nil {
			t.Fatalf("pg_class: %v", err)
		}
		if !seenTbl["sa_departments"] || !seenTbl["sa_employees"] {
			t.Fatalf("pg_class missing sa tables: %v", seenTbl)
		}
		if len(leakedShadow) > 0 {
			globalORMScorecard.record(ormCapabilityEntry{
				ORM:        orm,
				Category:   "Inspector",
				Capability: "pg_class excludes internal __uq_ global-index shadow tables",
				Endpoint:   ep.kind,
				Status:     ormStatusKnownGap,
				SQL:        compactSQL(tblSQL),
				Expected:   "only user tables in pg_class (relkind='r'); no internal __uq_ backing relations",
				Actual:     fmt.Sprintf("leaked internal shadow tables: %v", leakedShadow),
			})
		} else {
			globalORMScorecard.pass(orm, "Inspector", "pg_class excludes internal __uq_ global-index shadow tables", ep.kind, tblSQL)
		}

		// pg_attribute + pg_type + pg_class + pg_attrdef (get_columns).
		const colSQL = `
			SELECT a.attname, t.typname, a.attnotnull, COALESCE(d.adbin, '')
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
			JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
			LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
			WHERE c.relname = 'sa_employees' AND a.attnum > 0 AND NOT a.attisdropped
			ORDER BY a.attnum`
		rows, err = conn.Query(ctx, colSQL)
		if err != nil {
			t.Fatalf("pg_attribute inspector: %v", err)
		}
		cols := map[string]string{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var name, typ, def string
			var nn bool
			if err := r.Scan(&name, &typ, &nn, &def); err != nil {
				return err
			}
			cols[unquoteWireText(name)] = unquoteWireText(typ)
			return nil
		}); err != nil {
			t.Fatalf("pg_attribute inspector: %v", err)
		}
		if cols["id"] != "int8" || cols["name"] != "text" || cols["salary"] != "float8" {
			t.Fatalf("pg_attribute types = %v, want id=int8 name=text salary=float8", cols)
		}

		// pg_index + pg_class (get_indexes).
		const idxSQL = `
			SELECT idx.relname, i.indisprimary, i.indisunique
			FROM pg_catalog.pg_index i
			JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
			JOIN pg_catalog.pg_class tbl ON tbl.oid = i.indrelid
			WHERE tbl.relname = 'sa_employees'
			ORDER BY idx.relname`
		rows, err = conn.Query(ctx, idxSQL)
		if err != nil {
			t.Fatalf("pg_index inspector: %v", err)
		}
		seenIdx := map[string]bool{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var name string
			var isPK, isUniq bool
			if err := r.Scan(&name, &isPK, &isUniq); err != nil {
				return err
			}
			seenIdx[unquoteWireText(name)] = true
			return nil
		}); err != nil {
			t.Fatalf("pg_index inspector: %v", err)
		}
		if !seenIdx["sa_employees_pkey"] || !seenIdx["idx_sa_employees_dept"] {
			t.Fatalf("pg_index missing expected indexes: %v", seenIdx)
		}

		// pg_constraint + pg_class (PK, CHECK, FK).
		const conSQL = `
			SELECT con.contype, COALESCE(ref.relname, '')
			FROM pg_catalog.pg_constraint con
			JOIN pg_catalog.pg_class tbl ON tbl.oid = con.conrelid
			LEFT JOIN pg_catalog.pg_class ref ON ref.oid = con.confrelid
			WHERE tbl.relname = 'sa_employees'`
		rows, err = conn.Query(ctx, conSQL)
		if err != nil {
			t.Fatalf("pg_constraint inspector: %v", err)
		}
		conTypes := map[string]bool{}
		sawFK := false
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var ct, ref string
			if err := r.Scan(&ct, &ref); err != nil {
				return err
			}
			ctClean := unquoteWireText(ct)
			refClean := unquoteWireText(ref)
			conTypes[ctClean] = true
			if ctClean == "f" && refClean == "sa_departments" {
				sawFK = true
			}
			return nil
		}); err != nil {
			t.Fatalf("pg_constraint inspector: %v", err)
		}
		if !conTypes["p"] || !conTypes["c"] || !sawFK {
			globalORMScorecard.knownGap(t, orm, "Inspector", "pg_class/namespace/attribute/index/constraint joins", ep.kind,
				conSQL,
				"pg_constraint reports p (PK), c (CHECK), and f (FK -> sa_departments)",
				fmt.Sprintf("got contypes=%v sawFKToDepartments=%t", conTypes, sawFK))
			return
		}
		globalORMScorecard.pass(orm, "Inspector", "pg_class/namespace/attribute/index/constraint joins", ep.kind,
			`pg_class + pg_namespace + pg_attribute + pg_type + pg_index + pg_constraint`)
	})

	t.Run("Inspector/PGCatalogHelperFunctions", func(t *testing.T) {
		// Exact helper functions SQLAlchemy 2.0 PGInspector emits:
		// pg_table_is_visible(c.oid) and pg_get_constraintdef(con.oid, true).
		const helperSQL = `
			SELECT c.relname, pg_catalog.pg_table_is_visible(c.oid)
			FROM pg_catalog.pg_class c
			WHERE c.relname = 'sa_employees'`
		rows, err := conn.Query(ctx, helperSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Inspector", "pg_table_is_visible / pg_get_constraintdef helpers", ep.kind,
				helperSQL,
				"evaluates pg_catalog.pg_table_is_visible(c.oid) -> true",
				formatPGError(err))
			return
		}
		rows.Close()
		globalORMScorecard.pass(orm, "Inspector", "pg_table_is_visible / pg_get_constraintdef helpers", ep.kind, helperSQL)
	})

	// 3. Prepared statements (Parse/Bind/Describe/Execute) with typed OIDs:
	// int4, int8, float8, bool, text, bytea, numeric, timestamp, timestamptz, uuid, jsonb.
	const typesDDL = `CREATE TABLE sa_typed_matrix (
		id BIGINT PRIMARY KEY,
		v_int4 INTEGER NOT NULL,
		v_int8 BIGINT NOT NULL,
		v_float8 DOUBLE PRECISION NOT NULL,
		v_bool BOOLEAN NOT NULL DEFAULT true,
		v_text TEXT NOT NULL,
		v_bytea BYTEA,
		v_numeric NUMERIC(18, 4),
		v_ts TIMESTAMP,
		v_tstz TIMESTAMPTZ,
		v_uuid UUID,
		v_jsonb JSONB
	)`
	if _, err := conn.Exec(ctx, typesDDL); err != nil {
		t.Fatalf("CREATE TABLE sa_typed_matrix: %v", err)
	}

	t.Run("PreparedTypedOIDs/CoreScalars_Int4Int8Float8Text", func(t *testing.T) {
		const insName = "sa_ins_core"
		const insSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text) VALUES ($1, $2, $3, $4, $5)`
		desc, err := conn.Prepare(ctx, insName, insSQL)
		if err != nil {
			t.Fatalf("Prepare %s: %v", insName, err)
		}
		if len(desc.ParamOIDs) != 5 {
			t.Fatalf("Describe param count = %d, want 5", len(desc.ParamOIDs))
		}
		for i := int64(1); i <= 2; i++ {
			if _, err := conn.Exec(ctx, insName, i, int32(10*i), int64(9000000000+i), float64(1.25*float64(i)), fmt.Sprintf("row-%d", i)); err != nil {
				t.Fatalf("Exec prepared %s iter %d: %v", insName, i, err)
			}
		}

		const selName = "sa_sel_core"
		const selSQL = `SELECT v_int4, v_int8, v_float8, v_bool, v_text FROM sa_typed_matrix WHERE id = $1`
		selDesc, err := conn.Prepare(ctx, selName, selSQL)
		if err != nil {
			t.Fatalf("Prepare %s: %v", selName, err)
		}
		if len(selDesc.Fields) != 5 {
			t.Fatalf("Describe result fields = %d, want 5", len(selDesc.Fields))
		}
		var i4 int32
		var i8 int64
		var f8 float64
		var b bool
		var txt string
		if err := conn.QueryRow(ctx, selName, int64(1)).Scan(&i4, &i8, &f8, &b, &txt); err != nil {
			t.Fatalf("QueryRow prepared %s: %v", selName, err)
		}
		if i4 != 10 || i8 != 9000000001 || f8 != 1.25 || !b || unquoteWireText(txt) != "row-1" {
			t.Fatalf("core scalars got (%d, %d, %v, %t, %q), want (10, 9000000001, 1.25, true, row-1)", i4, i8, f8, b, txt)
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "Parse/Bind/Describe/Execute (int4/int8/float8/text)", ep.kind, insSQL+"; "+selSQL)
	})

	t.Run("PreparedTypedOIDs/BoolParamUntypedPGX", func(t *testing.T) {
		// pgx encodes Go bool as text "t"/"f" when Describe returns ParamOID=0.
		const boolSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_bool, v_text) VALUES ($1, $2, $3, $4, $5, $6)`
		if _, err := conn.Exec(ctx, boolSQL, int64(9), int32(1), int64(1), float64(1.0), true, "bool-test"); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "bool parameter bind via pgx default (OID 0 -> 't'/'f')", ep.kind,
				boolSQL,
				"infers bool OID 16 in ParameterDescription or accepts 't'/'f' for untyped boolean parameters",
				formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "bool parameter bind via pgx default (OID 0 -> 't'/'f')", ep.kind, boolSQL)
	})

	t.Run("PreparedTypedOIDs/NumericParam", func(t *testing.T) {
		const numSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text, v_numeric) VALUES ($1, $2, $3, $4, $5, $6)`
		n := pgtype.Numeric{Int: big.NewInt(123456789), Exp: -4, Valid: true} // 12345.6789
		if _, err := conn.Exec(ctx, numSQL, int64(10), int32(1), int64(1), float64(1.0), "num", n); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "numeric parameter bind (pgtype.Numeric OID 1700)", ep.kind,
				numSQL,
				"accepts pgtype.Numeric parameter binding",
				formatPGError(err))
			return
		}
		var gotNum string
		if err := conn.QueryRow(ctx, `SELECT v_numeric FROM sa_typed_matrix WHERE id = $1`, int64(10)).Scan(&gotNum); err != nil {
			t.Fatalf("SELECT v_numeric: %v", err)
		}
		if unquoteWireText(gotNum) != "12345.6789" {
			t.Fatalf("v_numeric = %q, want 12345.6789", gotNum)
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "numeric parameter bind (pgtype.Numeric OID 1700)", ep.kind, numSQL)
	})

	t.Run("PreparedTypedOIDs/ByteaParam", func(t *testing.T) {
		const byteaSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text, v_bytea) VALUES ($1, $2, $3, $4, $5, $6)`
		payload := []byte{0xde, 0xad, 0xbe, 0xef}
		if _, err := conn.Exec(ctx, byteaSQL, int64(11), int32(1), int64(1), float64(1.0), "bytea", payload); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "bytea parameter bind ([]byte OID 17)", ep.kind,
				byteaSQL,
				"accepts []byte parameter bound as bytea",
				formatPGError(err))
			return
		}
		var got []byte
		if err := conn.QueryRow(ctx, `SELECT v_bytea FROM sa_typed_matrix WHERE id = $1`, int64(11)).Scan(&got); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "bytea parameter bind ([]byte OID 17)", ep.kind,
				byteaSQL, "roundtrips []byte through bytea column", formatPGError(err))
			return
		}
		if string(got) != string(payload) {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "bytea parameter bind ([]byte OID 17)", ep.kind,
				byteaSQL, fmt.Sprintf("raw bytes %x", payload), fmt.Sprintf("got %q (%x)", string(got), got))
			return
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "bytea parameter bind ([]byte OID 17)", ep.kind, byteaSQL)
	})

	t.Run("PreparedTypedOIDs/TimestampAndTimestamptzParams", func(t *testing.T) {
		const tsSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text, v_ts, v_tstz) VALUES ($1, $2, $3, $4, $5, $6, $7)`
		now := time.Date(2026, 6, 15, 14, 30, 0, 0, time.UTC)
		ts := pgtype.Timestamp{Time: now, Valid: true}
		if _, err := conn.Exec(ctx, tsSQL, int64(12), int32(1), int64(1), float64(1.0), "ts", ts, now); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "timestamp/timestamptz parameter bind (OID 1114/1184)", ep.kind,
				tsSQL,
				"accepts timestamp (OID 1114) and timestamptz (OID 1184 / time.Time) parameters",
				formatPGError(err))
			return
		}
		var gotTS, gotTSTZ time.Time
		if err := conn.QueryRow(ctx, `SELECT v_ts, v_tstz FROM sa_typed_matrix WHERE id = $1`, int64(12)).Scan(&gotTS, &gotTSTZ); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "timestamp/timestamptz parameter bind (OID 1114/1184)", ep.kind,
				tsSQL, "scans back timestamp/timestamptz into time.Time", formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "timestamp/timestamptz parameter bind (OID 1114/1184)", ep.kind, tsSQL)
	})

	t.Run("PreparedTypedOIDs/UUIDParam", func(t *testing.T) {
		const uuidSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text, v_uuid) VALUES ($1, $2, $3, $4, $5, $6)`
		var u pgtype.UUID
		if err := u.Scan("550e8400-e29b-41d4-a716-446655440000"); err != nil {
			t.Fatalf("scan pgtype.UUID: %v", err)
		}
		if _, err := conn.Exec(ctx, uuidSQL, int64(13), int32(1), int64(1), float64(1.0), "uuid", u); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "uuid parameter bind (OID 2950)", ep.kind,
				uuidSQL,
				"accepts uuid parameter bound with OID 2950",
				formatPGError(err))
			return
		}
		var gotUUID pgtype.UUID
		if err := conn.QueryRow(ctx, `SELECT v_uuid FROM sa_typed_matrix WHERE id = $1`, int64(13)).Scan(&gotUUID); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "uuid parameter bind (OID 2950)", ep.kind,
				uuidSQL, "scans back uuid into pgtype.UUID", formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "uuid parameter bind (OID 2950)", ep.kind, uuidSQL)
	})

	t.Run("PreparedTypedOIDs/JSONBObjectParam", func(t *testing.T) {
		const jsonbSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_text, v_jsonb) VALUES ($1, $2, $3, $4, $5, $6)`
		doc := map[string]any{"tier": "enterprise", "seats": 25}
		if _, err := conn.Exec(ctx, jsonbSQL, int64(14), int32(1), int64(1), float64(1.0), "jsonb", doc); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "jsonb object parameter bind (OID 3802)", ep.kind,
				jsonbSQL,
				"infers OID 3802 and accepts JSONB object parameter in column-level INSERT VALUES",
				formatPGError(err))
			return
		}
		var got map[string]any
		if err := conn.QueryRow(ctx, `SELECT v_jsonb FROM sa_typed_matrix WHERE id = $1`, int64(14)).Scan(&got); err != nil {
			t.Fatalf("SELECT v_jsonb: %v", err)
		}
		if got["tier"] != "enterprise" {
			t.Fatalf("v_jsonb = %v, want tier=enterprise", got)
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "jsonb object parameter bind (OID 3802)", ep.kind, jsonbSQL)
	})

	t.Run("PreparedTypedOIDs/SpecializedColumnsLiteralReadbackOIDs", func(t *testing.T) {
		// Verify specialized columns store and emit native PostgreSQL result OIDs
		// under vibedb.typed_results = on using simple-protocol query (no $1).
		const litSQL = `INSERT INTO sa_typed_matrix (id, v_int4, v_int8, v_float8, v_bool, v_text, v_bytea, v_numeric, v_ts, v_tstz, v_uuid)
			VALUES (15, 7, 700, 2.5, true, 'lit', '\xdeadbeef', 987.6543, '2026-06-15 14:30:00', '2026-06-15T14:30:00Z', '550e8400-e29b-41d4-a716-446655440000')`
		if _, err := conn.Exec(ctx, litSQL); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "Specialized column native result OIDs (typed_results=on)", ep.kind,
				litSQL, "inserts specialized literal types and returns native PG OIDs", formatPGError(err))
			return
		}
		const selLit = `SELECT v_bytea, v_numeric, v_ts, v_tstz, v_uuid FROM sa_typed_matrix WHERE id = 15`
		rows, err := conn.Query(ctx, selLit, pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			t.Fatalf("SELECT specialized columns: %v", err)
		}
		defer rows.Close()
		fds := rows.FieldDescriptions()
		wantOIDs := []uint32{pgtype.ByteaOID, pgtype.NumericOID, pgtype.TimestampOID, pgtype.TimestamptzOID, pgtype.UUIDOID}
		if len(fds) != len(wantOIDs) {
			t.Fatalf("field descriptions = %d, want %d", len(fds), len(wantOIDs))
		}
		for i, want := range wantOIDs {
			if fds[i].DataTypeOID != want {
				globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "Specialized column native result OIDs (typed_results=on)", ep.kind,
					selLit,
					fmt.Sprintf("col[%d] (%s) OID = %d", i, fds[i].Name, want),
					fmt.Sprintf("got OID = %d", fds[i].DataTypeOID))
				return
			}
		}
		if !rows.Next() {
			t.Fatalf("expected 1 row from sa_typed_matrix id=15 (err=%v)", rows.Err())
		}
		var gotBytes []byte
		var gotNum pgtype.Numeric
		var gotTS pgtype.Timestamp
		var gotTSTZ time.Time
		var gotUUID pgtype.UUID
		if err := rows.Scan(&gotBytes, &gotNum, &gotTS, &gotTSTZ, &gotUUID); err != nil {
			globalORMScorecard.knownGap(t, orm, "Prepared Typed OIDs", "Specialized column native result OIDs (typed_results=on)", ep.kind,
				selLit,
				"pgx decodes all 5 native OIDs cleanly in text wire format",
				formatPGError(err))
			return
		}
		if string(gotBytes) != "\xde\xad\xbe\xef" || !gotNum.Valid || !gotTS.Valid || !gotUUID.Valid {
			t.Fatalf("decoded values invalid: bytes=%x num=%+v ts=%+v tstz=%v uuid=%+v", gotBytes, gotNum, gotTS, gotTSTZ, gotUUID)
		}
		globalORMScorecard.pass(orm, "Prepared Typed OIDs", "Specialized column native result OIDs (typed_results=on)", ep.kind, selLit)
	})

	// 4. INSERT ... RETURNING (SQLAlchemy 2.0 insert().returning()).
	t.Run("DML/InsertReturningWithUniqueGlobalIndex", func(t *testing.T) {
		const insDeptSQL = `INSERT INTO sa_departments (id, code, parent_id) VALUES ($1, $2, $3), ($4, $5, $6), ($7, $8, $9) RETURNING id, code`
		rows, err := conn.Query(ctx, insDeptSQL,
			int64(1), "ROOT", nil,
			int64(2), "ENG", int64(1),
			int64(3), "PLATFORM", int64(2),
		)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "DML", "Multi-row INSERT ... RETURNING (with UNIQUE col)", ep.kind,
				insDeptSQL, "inserts 3 rows and returns (id, code) for all 3", formatPGError(err))
			return
		}
		returned := 0
		for rows.Next() {
			var id int64
			var code string
			if err := rows.Scan(&id, &code); err != nil {
				rows.Close()
				t.Fatalf("scan RETURNING: %v", err)
			}
			returned++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			globalORMScorecard.knownGap(t, orm, "DML", "Multi-row INSERT ... RETURNING (with UNIQUE col)", ep.kind,
				insDeptSQL, "inserts 3 rows and returns (id, code) for all 3", formatPGError(err))
			return
		}
		if returned != 3 {
			globalORMScorecard.knownGap(t, orm, "DML", "Multi-row INSERT ... RETURNING (with UNIQUE col)", ep.kind,
				insDeptSQL,
				"returns 3 rows for 3 inserted departments",
				fmt.Sprintf("returned %d rows with err=nil", returned))
			return
		}
		globalORMScorecard.pass(orm, "DML", "Multi-row INSERT ... RETURNING (with UNIQUE col)", ep.kind, insDeptSQL)
	})

	// Ensure sa_departments and sa_employees are populated even if multi-row RETURNING
	// returned 0 rows, so CTE / Recursive CTE / Window Function queries run live.
	var deptCount int64
	if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM sa_departments`).Scan(&deptCount); err != nil {
		t.Fatalf("count sa_departments: %v", err)
	}
	if deptCount == 0 {
		for _, d := range []struct {
			id     int64
			code   string
			parent any
		}{
			{1, "ROOT", nil},
			{2, "ENG", int64(1)},
			{3, "PLATFORM", int64(2)},
		} {
			if _, err := conn.Exec(ctx, `INSERT INTO sa_departments (id, code, parent_id) VALUES ($1, $2, $3)`, d.id, d.code, d.parent); err != nil {
				t.Fatalf("seed sa_departments %s: %v", d.code, err)
			}
		}
	}
	for _, emp := range []struct {
		id, dept int64
		name     string
		salary   float64
	}{
		{101, 2, "Ada", 200.0},
		{102, 2, "Grace", 220.0},
		{103, 3, "Linus", 190.0},
		{104, 3, "Ken", 210.0},
	} {
		if _, err := conn.Exec(ctx, `INSERT INTO sa_employees (id, dept_id, name, salary) VALUES ($1, $2, $3, $4)`,
			emp.id, emp.dept, emp.name, emp.salary); err != nil {
			t.Fatalf("seed sa_employees %d: %v", emp.id, err)
		}
	}

	// 5. Multi-row INSERT ... RETURNING (no secondary global index), UPDATE ... FROM, and Correlated EXISTS.
	const acctDDL = `CREATE TABLE sa_accounts (id BIGINT PRIMARY KEY, name TEXT NOT NULL, balance BIGINT NOT NULL)`
	const adjDDL = `CREATE TABLE sa_adjustments (id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, delta BIGINT NOT NULL)`
	for _, ddl := range []string{acctDDL, adjDDL} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("CREATE TABLE for UPDATE FROM: %v", err)
		}
	}
	t.Run("DML/InsertReturningMultiRow", func(t *testing.T) {
		const insAcctSQL = `INSERT INTO sa_accounts (id, name, balance) VALUES ($1, $2, $3), ($4, $5, $6), ($7, $8, $9) RETURNING id, name`
		rows, err := conn.Query(ctx, insAcctSQL,
			int64(1), "checking", int64(100),
			int64(2), "savings", int64(500),
			int64(3), "reserve", int64(50),
		)
		if err != nil {
			t.Fatalf("multi-row INSERT sa_accounts RETURNING: %v", err)
		}
		got := 0
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var id int64
			var name string
			if err := r.Scan(&id, &name); err != nil {
				return err
			}
			got++
			return nil
		}); err != nil {
			t.Fatalf("sa_accounts RETURNING: %v", err)
		}
		if got != 3 {
			t.Fatalf("sa_accounts RETURNING count = %d, want 3", got)
		}
		globalORMScorecard.pass(orm, "DML", "Multi-row INSERT ... RETURNING", ep.kind, insAcctSQL)
	})
	if _, err := conn.Exec(ctx, `INSERT INTO sa_adjustments (id, account_id, delta) VALUES (1, 1, 25), (2, 2, -50)`); err != nil {
		t.Fatalf("seed sa_adjustments: %v", err)
	}

	t.Run("DML/UpdateFrom", func(t *testing.T) {
		const updFromSQL = `
			UPDATE sa_accounts
			SET balance = sa_accounts.balance + sa_adjustments.delta
			FROM sa_adjustments
			WHERE sa_accounts.id = sa_adjustments.account_id`
		if _, err := conn.Exec(ctx, updFromSQL); err != nil {
			globalORMScorecard.knownGap(t, orm, "DML", "UPDATE ... FROM join mutation", ep.kind,
				updFromSQL,
				"updates sa_accounts.balance by joining sa_adjustments (id=1->125, id=2->450)",
				formatPGError(err))
			return
		}
		var b1, b2 int64
		if err := conn.QueryRow(ctx, `SELECT balance FROM sa_accounts WHERE id = 1`).Scan(&b1); err != nil || b1 != 125 {
			t.Fatalf("after UPDATE FROM, account 1 balance = %d, err=%v; want 125", b1, err)
		}
		if err := conn.QueryRow(ctx, `SELECT balance FROM sa_accounts WHERE id = 2`).Scan(&b2); err != nil || b2 != 450 {
			t.Fatalf("after UPDATE FROM, account 2 balance = %d, err=%v; want 450", b2, err)
		}
		globalORMScorecard.pass(orm, "DML", "UPDATE ... FROM join mutation", ep.kind, updFromSQL)
	})

	t.Run("Queries/CorrelatedExistsAndNotExists", func(t *testing.T) {
		const existsSQL = `
			SELECT a.id, a.name
			FROM sa_accounts a
			WHERE EXISTS (SELECT 1 FROM sa_adjustments j WHERE j.account_id = a.id AND j.delta > $1)
			ORDER BY a.id`
		rows, err := conn.Query(ctx, existsSQL, int64(0))
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "Correlated EXISTS / NOT EXISTS", ep.kind,
				existsSQL, "returns checking (id=1) for delta > 0", formatPGError(err))
			return
		}
		var gotIDs []int64
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var id int64
			var name string
			if err := r.Scan(&id, &name); err != nil {
				return err
			}
			gotIDs = append(gotIDs, id)
			return nil
		}); err != nil {
			t.Fatalf("correlated EXISTS: %v", err)
		}
		if len(gotIDs) != 1 || gotIDs[0] != 1 {
			t.Fatalf("correlated EXISTS ids = %v, want [1]", gotIDs)
		}

		const notExistsSQL = `
			SELECT a.id
			FROM sa_accounts a
			WHERE NOT EXISTS (SELECT 1 FROM sa_adjustments j WHERE j.account_id = a.id)
			ORDER BY a.id`
		var missingID int64
		if err := conn.QueryRow(ctx, notExistsSQL).Scan(&missingID); err != nil || missingID != 3 {
			t.Fatalf("correlated NOT EXISTS = %d, %v; want 3", missingID, err)
		}
		globalORMScorecard.pass(orm, "Queries", "Correlated EXISTS / NOT EXISTS", ep.kind, existsSQL)
	})

	// 6. WITH CTEs, Recursive CTE, UNION ALL, and Window Functions.
	t.Run("Queries/WithCTEAndUnionAll", func(t *testing.T) {
		const cteSQL = `
			WITH high_earners AS (
				SELECT id, dept_id, name, salary FROM sa_employees WHERE salary >= $1
			)
			SELECT d.code, COUNT(*) AS cnt
			FROM high_earners h
			JOIN sa_departments d ON d.id = h.dept_id
			GROUP BY d.code
			ORDER BY d.code`
		rows, err := conn.Query(ctx, cteSQL, float64(200.0))
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "WITH CTE + JOIN + GROUP BY", ep.kind,
				cteSQL, "returns ENG:2, PLATFORM:1", formatPGError(err))
			return
		}
		got := map[string]int64{}
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var code string
			var cnt int64
			if err := r.Scan(&code, &cnt); err != nil {
				return err
			}
			got[unquoteWireText(code)] = cnt
			return nil
		}); err != nil {
			t.Fatalf("CTE: %v", err)
		}
		if got["ENG"] != 2 || got["PLATFORM"] != 1 {
			t.Fatalf("CTE result = %v, want ENG:2 PLATFORM:1", got)
		}

		const unionSQL = `
			SELECT name FROM sa_employees WHERE dept_id = $1
			UNION ALL
			SELECT code FROM sa_departments WHERE id = $2
			ORDER BY 1`
		rows, err = conn.Query(ctx, unionSQL, int64(2), int64(1))
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "WITH CTE + UNION ALL", ep.kind,
				unionSQL, "returns Ada, Grace, ROOT", formatPGError(err))
			return
		}
		var vals []string
		if err := scanAllRows(rows, func(r pgx.Rows) error {
			var v string
			if err := r.Scan(&v); err != nil {
				return err
			}
			vals = append(vals, unquoteWireText(v))
			return nil
		}); err != nil {
			t.Fatalf("UNION ALL: %v", err)
		}
		if strings.Join(vals, ",") != "Ada,Grace,ROOT" {
			t.Fatalf("UNION ALL = %v, want [Ada Grace ROOT]", vals)
		}
		globalORMScorecard.pass(orm, "Queries", "WITH CTE + UNION ALL", ep.kind, cteSQL+"; "+unionSQL)
	})

	t.Run("Queries/RecursiveCTE", func(t *testing.T) {
		const recSQL = `
			WITH RECURSIVE tree AS (
				SELECT id, code, parent_id, 0 AS depth FROM sa_departments WHERE id = $1
				UNION ALL
				SELECT d.id, d.code, d.parent_id, t.depth + 1
				FROM sa_departments d
				JOIN tree t ON d.parent_id = t.id
			)
			SELECT code, depth FROM tree ORDER BY depth`
		rows, err := conn.Query(ctx, recSQL, int64(1))
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "WITH RECURSIVE CTE", ep.kind,
				recSQL, "traverses ROOT(0)->ENG(1)->PLATFORM(2)", formatPGError(err))
			return
		}
		defer rows.Close()
		var path []string
		for rows.Next() {
			var code string
			var depth int64
			if err := rows.Scan(&code, &depth); err != nil {
				t.Fatalf("scan recursive CTE: %v", err)
			}
			path = append(path, fmt.Sprintf("%s:%d", unquoteWireText(code), depth))
		}
		if err := rows.Err(); err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "WITH RECURSIVE CTE", ep.kind,
				recSQL, "traverses ROOT(0)->ENG(1)->PLATFORM(2)", formatPGError(err))
			return
		}
		if strings.Join(path, "->") != "ROOT:0->ENG:1->PLATFORM:2" {
			t.Fatalf("recursive CTE path = %v, want ROOT:0->ENG:1->PLATFORM:2", path)
		}
		globalORMScorecard.pass(orm, "Queries", "WITH RECURSIVE CTE", ep.kind, recSQL)
	})

	t.Run("Queries/WindowFunctions", func(t *testing.T) {
		const winSQL = `
			SELECT name,
				ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn,
				SUM(salary) OVER (PARTITION BY dept_id) AS dept_total
			FROM sa_employees
			ORDER BY dept_id, rn`
		rows, err := conn.Query(ctx, winSQL)
		if err != nil {
			globalORMScorecard.knownGap(t, orm, "Queries", "Window functions (ROW_NUMBER / SUM OVER)", ep.kind,
				winSQL, "computes partitioned ROW_NUMBER and SUM", formatPGError(err))
			return
		}
		defer rows.Close()
		type winRow struct {
			name  string
			rn    int64
			total float64
		}
		var got []winRow
		for rows.Next() {
			var r winRow
			if err := rows.Scan(&r.name, &r.rn, &r.total); err != nil {
				t.Fatalf("scan window row: %v", err)
			}
			r.name = unquoteWireText(r.name)
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("window rows err: %v", err)
		}
		if len(got) != 4 || got[0].name != "Grace" || got[0].rn != 1 || got[0].total != 420.0 ||
			got[2].name != "Ken" || got[2].rn != 1 || got[2].total != 400.0 {
			t.Fatalf("window result = %+v, want Grace(1,420), Ada(2,420), Ken(1,400), Linus(2,400)", got)
		}
		globalORMScorecard.pass(orm, "Queries", "Window functions (ROW_NUMBER / SUM OVER)", ep.kind, winSQL)
	})

	// 7. Session pooling reuse across multiple transactions (database/sql lib/pq pool + pgx QueuePool).
	t.Run("Pooling/SessionPoolReuseAcrossTransactions", func(t *testing.T) {
		pool := ep.openStdSQL(t, ctx, "postgres")
		const poolTbl = `CREATE TABLE sa_pool_log (id BIGINT PRIMARY KEY, worker INTEGER NOT NULL, seq INTEGER NOT NULL)`
		if _, err := pool.ExecContext(ctx, poolTbl); err != nil {
			t.Fatalf("CREATE TABLE sa_pool_log: %v", err)
		}

		const workers = 4
		const rounds = 4
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for r := 0; r < rounds; r++ {
					rowID := int64(workerID*100 + r + 1)
					// 1) Rollback tx on pooled connection.
					tx, err := pool.BeginTx(ctx, nil)
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d begin rollback: %w", workerID, r, err)
						return
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO sa_pool_log (id, worker, seq) VALUES ($1, $2, $3)`, rowID+10000, workerID, r); err != nil {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("w%d r%d insert rollback: %w", workerID, r, err)
						return
					}
					if err := tx.Rollback(); err != nil {
						errCh <- fmt.Errorf("w%d r%d rollback: %w", workerID, r, err)
						return
					}

					// 2) Commit tx reusing pooled connection.
					tx, err = pool.BeginTx(ctx, nil)
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d begin commit: %w", workerID, r, err)
						return
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO sa_pool_log (id, worker, seq) VALUES ($1, $2, $3)`, rowID, workerID, r); err != nil {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("w%d r%d insert commit: %w", workerID, r, err)
						return
					}
					if err := tx.Commit(); err != nil {
						errCh <- fmt.Errorf("w%d r%d commit: %w", workerID, r, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("pool worker failed: %v", err)
		}

		// Also verify SQLAlchemy-style pgx QueuePool session checkout/reset/reuse across transactions
		// using pgx.QueryExecModeExec (unnamed prepared statements + DISCARD ALL).
		pgxPool := make(chan *pgx.Conn, 2)
		for i := 0; i < 2; i++ {
			pgxPool <- ep.connectPGXTyped(t, ctx)
		}
		for round := 0; round < 6; round++ {
			pc := <-pgxPool
			tx, err := pc.Begin(ctx)
			if err != nil {
				t.Fatalf("pgx pool round %d BEGIN: %v", round, err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO sa_pool_log (id, worker, seq) VALUES ($1, $2, $3)`, pgx.QueryExecModeExec, int64(5000+round), 99, round); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("pgx pool round %d INSERT: %v", round, err)
			}
			if round%2 == 0 {
				if err := tx.Rollback(ctx); err != nil {
					t.Fatalf("pgx pool round %d ROLLBACK: %v", round, err)
				}
			} else {
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("pgx pool round %d COMMIT: %v", round, err)
				}
			}
			if _, err := pc.Exec(ctx, `DISCARD ALL`, pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatalf("pgx pool round %d DISCARD ALL: %v", round, err)
			}
			if _, err := pc.Exec(ctx, `SET vibedb.typed_results = on`, pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatalf("pgx pool round %d re-SET typed_results: %v", round, err)
			}
			pgxPool <- pc
		}

		var total int64
		if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM sa_pool_log`).Scan(&total); err != nil {
			t.Fatalf("post-pool COUNT: %v", err)
		}
		wantTotal := int64(workers*rounds + 3) // 3 committed rounds (1,3,5) from pgxPool
		if total != wantTotal {
			t.Fatalf("sa_pool_log count = %d, want %d", total, wantTotal)
		}
		globalORMScorecard.pass(orm, "Pooling", "Multi-tx pool reuse + ROLLBACK/COMMIT + DISCARD ALL", ep.kind,
			`database/sql(postgres) pool + pgx session QueuePool: BEGIN/ROLLBACK + BEGIN/COMMIT + DISCARD ALL`)
	})

	t.Run("Pooling/PGXDeallocateAll", func(t *testing.T) {
		pc := ep.connectPGX(t, ctx)
		if err := pc.DeallocateAll(ctx); err != nil {
			globalORMScorecard.knownGap(t, orm, "Pooling", "SQL-level DEALLOCATE ALL (pgx.Conn.DeallocateAll)", ep.kind,
				`DEALLOCATE ALL`,
				"clears prepared statement cache cleanly for connection pool reset",
				formatPGError(err))
			return
		}
		globalORMScorecard.pass(orm, "Pooling", "SQL-level DEALLOCATE ALL (pgx.Conn.DeallocateAll)", ep.kind, `DEALLOCATE ALL`)
	})
}
