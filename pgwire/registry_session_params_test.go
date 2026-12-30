package pgwire

import (
	"github.com/thesyncim/vibekit/pgv3enc"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestRegistrySessionParamsSOTAParityAndZeroAllocs(t *testing.T) {
	// 1. lookupParameterFast == lookupParameter across every registered parameter
	//    (lower, upper, mixed) plus unknown/custom/reserved names.
	for _, e := range parameters {
		canonical, wantP := e.canonical, e.p
		for _, probe := range []string{canonical, strings.ToUpper(canonical)} {
			gotC, gotP, gotOK := lookupParameterFast(probe)
			if !gotOK || gotC != canonical || gotP != wantP {
				t.Fatalf("lookupParameterFast(%q) = (%q, %v, %v), want (%q, %v, true)",
					probe, gotC, gotP, gotOK, canonical, wantP)
			}
		}
	}
	for _, unknown := range []string{"", "no_such_param", "NO_SUCH_PARAM", "app.tenant", "work_mem"} {
		wantC, wantP, wantOK := lookupParameter(unknown)
		gotC, gotP, gotOK := lookupParameterFast(unknown)
		if gotOK != wantOK || gotC != wantC || gotP != wantP {
			t.Fatalf("lookupParameterFast(%q) = (%q, %v, %v), want (%q, %v, %v)",
				unknown, gotC, gotP, gotOK, wantC, wantP, wantOK)
		}
	}

	// 2. resolveSetting parity across provided, custom, reserved, unprovided, unknown.
	for _, name := range []string{
		"search_path", "SEARCH_PATH", "DateStyle",
		"app.tenant", "App.Tenant",
		"vibedb.nope", "HNSW.nope",
		"archive_mode", "ARCHIVE_MODE", "block_size",
		"definitely_not_a_param",
	} {
		r, err := resolveSetting(name)
		switch name {
		case "search_path", "SEARCH_PATH", "DateStyle":
			if err != nil || r.class != settingProvided {
				t.Fatalf("resolveSetting(%q) = (%+v, %v), want settingProvided", name, r, err)
			}
		case "app.tenant", "App.Tenant":
			if err != nil || r.class != settingCustom || r.name != "app.tenant" {
				t.Fatalf("resolveSetting(%q) = (%+v, %v), want custom app.tenant", name, r, err)
			}
		case "vibedb.nope", "HNSW.nope", "definitely_not_a_param":
			if err == nil {
				t.Fatalf("resolveSetting(%q) succeeded, want error", name)
			}
		case "archive_mode", "ARCHIVE_MODE", "block_size":
			if err != nil || r.class != settingUnprovided {
				t.Fatalf("resolveSetting(%q) = (%+v, %v), want settingUnprovided", name, r, err)
			}
		}
	}

	// 3. lowerPublicRelations parity across DML, DDL, guards, quotes, dollar-quotes.
	publicCases := []struct {
		sql     string
		changed bool
	}{
		{"SELECT * FROM users WHERE id = 1", false},
		{"SELECT * FROM public.users", true},
		{"SELECT * FROM PUBLIC.users JOIN \"public\".orders ON true", true},
		{"CREATE TABLE IF NOT EXISTS public.items (id int)", true},
		{"CREATE INDEX CONCURRENTLY idx ON public.items (id)", true},
		{"DROP TABLE ONLY public.items", true},
		{"TRUNCATE public.items", true},
		{"SELECT 'FROM public.users' AS s", false},
		{"SELECT $$FROM public.users$$ AS s", false},
	}
	for _, tc := range publicCases {
		_, changed, err := lowerPublicRelations(tc.sql, nil)
		if err != nil || changed != tc.changed {
			t.Fatalf("lowerPublicRelations(%q) = (changed=%v, err=%v), want %v", tc.sql, changed, err, tc.changed)
		}
	}

	// 4. typed_results & typed_params helpers parity.
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"on", true}, {"ON", true}, {"true", true}, {" True ", true}, {"'yes'", true}, {"1", true},
		{"off", false}, {"false", false}, {"0", false}, {"", false},
	} {
		if got := pgv3enc.ParseBoolGUC(tc.in); got != tc.want {
			t.Fatalf("pgv3enc.ParseBoolGUC(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct {
		sqlType string
		wantOID int32
	}{
		{"jsonb", oidJSONB}, {"JSONB", oidJSONB}, {"json", oidJSON}, {"uuid", oidUUID},
		{"bytea", oidBytea}, {"date", oidDate}, {"time", oidTime}, {"numeric", oidNumeric},
		{"smallint", oidInt2}, {"integer", oidInt4}, {"bigint", oidInt8},
	} {
		col := sqldriver.ColumnInfo{SQLType: tc.sqlType}
		if got := inferredColumnParamOID(col, true); got != tc.wantOID {
			t.Fatalf("inferredColumnParamOID(%q) = %d, want %d", tc.sqlType, got, tc.wantOID)
		}
		if _, ok := nativeColumnTypeForColumn(col); !ok && tc.sqlType != "json" {
			t.Fatalf("nativeColumnTypeForColumn(%q) returned !ok", tc.sqlType)
		}
	}
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"infinity", true}, {"INFINITY", true}, {"-Infinity", true}, {"+infinity", true},
		{"nan", false}, {"inf", false}, {"", false},
	} {
		if got := pgv3enc.IsPGInfinity([]byte(tc.in)); got != tc.want {
			t.Fatalf("pgv3enc.IsPGInfinity(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"pg_tables", "pg_catalog.pg_tables"},
		{"PG_TABLES", "pg_catalog.pg_tables"},
		{"pg_catalog.pg_tables", "pg_catalog.pg_tables"},
		{"PG_CATALOG.PG_TABLES", "pg_catalog.pg_tables"},
		{"information_schema.tables", "information_schema.tables"},
		{"INFORMATION_SCHEMA.TABLES", "information_schema.tables"},
	} {
		got, ok := canonicalVirtualCatalogName(tc.in)
		if !ok || got != tc.want {
			t.Fatalf("canonicalVirtualCatalogName(%q) = (%q, %v), want (%q, true)", tc.in, got, ok, tc.want)
		}
	}

	// 5. parseVirtualCatalogQuery parity.
	if q, ok := parseVirtualCatalogQuery("select table_name from information_schema.tables where table_schema = 'public' and table_name IS NOT NULL order by table_name desc limit 5;"); !ok ||
		q.table != "information_schema.tables" || q.orderCol != "table_name" || !q.orderDesc || q.limit != 5 || len(q.preds) != 2 {
		t.Fatalf("parseVirtualCatalogQuery unexpected result: %+v ok=%v", q, ok)
	}
	if _, ok := parseVirtualCatalogQuery("SELECT * FROM users"); ok {
		t.Fatal("parseVirtualCatalogQuery accepted non-catalog table")
	}

	// 6. Warm zero-alloc gates.
	gates := []struct {
		name string
		fn   func()
	}{
		{"lookup_param_lower", func() { _, _, _ = lookupParameterFast("search_path") }},
		{"lookup_param_upper", func() { _, _, _ = lookupParameterFast("SEARCH_PATH") }},
		{"resolve_setting_unprovided", func() { _, _ = resolveSetting("ARCHIVE_MODE") }},
		{"lower_public_no_prefix", func() { _, _, _ = lowerPublicRelations("SELECT id, name FROM users WHERE id = 1", nil) }},
		{"native_col_type_lower", func() { _, _ = nativeColumnTypeForColumn(sqldriver.ColumnInfo{SQLType: "bigint"}) }},
		{"inferred_param_oid_mixed", func() { _ = inferredColumnParamOID(sqldriver.ColumnInfo{SQLType: "Integer"}, true) }},
		{"canonical_vcat_short_upper", func() { _, _ = canonicalVirtualCatalogName("PG_TABLES") }},
		{"canonical_vcat_full_upper", func() { _, _ = canonicalVirtualCatalogName("INFORMATION_SCHEMA.TABLES") }},
		{"parse_bool_guc", func() { _ = pgv3enc.ParseBoolGUC("True") }},
		{"is_pg_infinity", func() { _ = pgv3enc.IsPGInfinity([]byte("-Infinity")) }},
	}
	for _, g := range gates {
		if allocs := testing.AllocsPerRun(100, g.fn); allocs != 0 {
			t.Fatalf("zero-alloc gate %s failed: %.2f allocs/run", g.name, allocs)
		}
	}
}

func BenchmarkRegistrySessionParams(b *testing.B) {
	b.Run("lookup_param_lower", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _, _ = lookupParameterFast("search_path")
		}
	})
	b.Run("lookup_param_upper", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _, _ = lookupParameterFast("SEARCH_PATH")
		}
	})
	b.Run("resolve_unprovided_upper", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = resolveSetting("ARCHIVE_MODE")
		}
	})
	b.Run("lower_public_relations", func(b *testing.B) {
		const sql = "SELECT u.id, u.name FROM users u JOIN orders o ON o.user_id = u.id WHERE u.active = true"
		for i := 0; i < b.N; i++ {
			_, _, _ = lowerPublicRelations(sql, nil)
		}
	})
	b.Run("native_col_type_lower", func(b *testing.B) {
		col := sqldriver.ColumnInfo{SQLType: "bigint"}
		for i := 0; i < b.N; i++ {
			_, _ = nativeColumnTypeForColumn(col)
		}
	})
	b.Run("canonical_vcat_short_upper", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = canonicalVirtualCatalogName("PG_TABLES")
		}
	})
	b.Run("parse_vcat_query", func(b *testing.B) {
		const sql = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name IS NOT NULL ORDER BY table_name DESC LIMIT 5"
		for i := 0; i < b.N; i++ {
			_, _ = parseVirtualCatalogQuery(sql)
		}
	})
}
