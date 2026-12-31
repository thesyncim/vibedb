package driver

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

// setupCoverage10ClassDB creates a purely generic multi-tenant schema
// (items, memberships, events + row-store oracle mirrors items_ref,
// memberships_ref, events_ref) covering every column type exercised by the
// 10 relational workload classes.
func setupCoverage10ClassDB(tb testing.TB, rows int) (*Database, *Session, int64) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "coverage_10class.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}

	pinned := time.Date(2025, 6, 15, 12, 0, 0, 500_000_000, time.UTC).UnixMicro()
	sess.SetClock(query.Clock{Transaction: pinned, Statement: pinned})

	itemsDDL := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		tenant_id BIGINT NOT NULL,
		entity_id UUID,
		created_at TIMESTAMPTZ,
		deleted_at TIMESTAMPTZ,
		status TEXT,
		label TEXT,
		score DOUBLE PRECISION,
		amount NUMERIC(12, 2),
		attrs JSONB,
		tags TEXT[],
		body TEXT
	)%s`
	membershipsDDL := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		tenant_id BIGINT NOT NULL,
		item_id BIGINT NOT NULL,
		status TEXT NOT NULL,
		label TEXT NOT NULL,
		deleted_at TIMESTAMPTZ
	)%s`
	eventsDDL := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		tenant_id BIGINT NOT NULL,
		entity_id UUID,
		created_at TIMESTAMPTZ,
		status TEXT NOT NULL,
		score BIGINT,
		attrs JSONB,
		body TEXT
	)%s`

	for _, ddl := range []string{
		fmt.Sprintf(itemsDDL, "items", " USING columnar"),
		fmt.Sprintf(itemsDDL, "items_ref", ""),
		fmt.Sprintf(membershipsDDL, "memberships", " USING columnar"),
		fmt.Sprintf(membershipsDDL, "memberships_ref", ""),
		fmt.Sprintf(eventsDDL, "events", " USING columnar"),
		fmt.Sprintf(eventsDDL, "events_ref", ""),
	} {
		if _, err := sess.Exec(ctx, ddl); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("ddl %q: %v", ddl, err)
		}
	}

	statuses := []string{"active", "pending", "archived", "draft"}
	tagPool := []string{"core", "beta", "alpha", "gamma", "delta", "ops", "sec", "io"}
	words := []string{"signal", "metric", "record", "stream", "index", "cache", "shard", "batch"}
	baseTime := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)

	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var ib bytes.Buffer
		ib.WriteString(`INSERT INTO items (id, tenant_id, entity_id, created_at, deleted_at, status, label, score, amount, attrs, tags, body) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				ib.WriteByte(',')
			}
			tenantID := int64((id-1)%8 + 1)
			entityID := fmt.Sprintf("'%08x-%04x-4000-8000-%012x'", uint32(id)*2654435761, uint16((id*31)&0xffff), uint64(id))
			if id%19 == 0 {
				entityID = "NULL"
			}
			created := fmt.Sprintf("'%s'", baseTime.Add(-time.Duration(id*7)*time.Minute).Format(time.RFC3339))
			if id%23 == 0 {
				created = "NULL"
			}
			deleted := "NULL"
			if id%9 == 0 {
				deleted = fmt.Sprintf("'%s'", baseTime.Add(-time.Duration(id*3)*time.Minute).Format(time.RFC3339))
			}
			status := fmt.Sprintf("'%s'", statuses[id%len(statuses)])
			if id%17 == 0 {
				status = "NULL"
			}
			label := fmt.Sprintf("'lbl-%03d-item'", id%120)
			if id%13 == 0 {
				label = fmt.Sprintf("'PRE-%03d-tag'", id%40)
			} else if id%31 == 0 {
				label = "NULL"
			}
			score := fmt.Sprintf("%.2f", float64((id*13)%200)-50.25)
			if id%11 == 0 {
				score = "NULL"
			}
			amount := fmt.Sprintf("%.2f", float64((id*37)%10000)/100.0)
			if id%15 == 0 {
				amount = "NULL"
			}
			var attrs string
			switch id % 12 {
			case 0:
				attrs = "NULL"
			case 1:
				attrs = `'{}'`
			case 2:
				attrs = `'{"cat": null, "num": null, "flag": null}'`
			case 3:
				attrs = fmt.Sprintf(`'{"cat": "alpha", "num": "not_num", "flag": true, "meta": {"tier": "gold"}}'`)
			default:
				cat := statuses[id%len(statuses)]
				if id%4 == 0 {
					cat = "alpha"
				}
				attrs = fmt.Sprintf(`'{"cat": "%s", "num": %d, "flag": %t, "meta": {"tier": "%s"}}'`,
					cat, (id*7)%100-15, id%2 == 0, tagPool[id%3])
			}
			t1 := tagPool[id%len(tagPool)]
			t2 := tagPool[(id+3)%len(tagPool)]
			tags := fmt.Sprintf("ARRAY['%s', '%s']", t1, t2)
			if id%21 == 0 {
				tags = "NULL"
			}
			body := fmt.Sprintf("'%s %s item_%d'", words[id%len(words)], words[(id*3)%len(words)], id)
			if id%37 == 0 {
				body = fmt.Sprintf("'raretoken %s item_%d'", words[id%len(words)], id)
			}
			fmt.Fprintf(&ib, "(%d, %d, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
				id, tenantID, entityID, created, deleted, status, label, score, amount, attrs, tags, body)
		}
		insItems := ib.String()
		if _, err := sess.Exec(ctx, insItems); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items %d..%d: %v", start, end, err)
		}
		if _, err := sess.Exec(ctx, strings.Replace(insItems, "INTO items ", "INTO items_ref ", 1)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items_ref %d..%d: %v", start, end, err)
		}

		// Events table (same size)
		var eb bytes.Buffer
		eb.WriteString(`INSERT INTO events (id, tenant_id, entity_id, created_at, status, score, attrs, body) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				eb.WriteByte(',')
			}
			tenantID := int64((id-1)%8 + 1)
			entityID := fmt.Sprintf("'%08x-%04x-4000-8000-%012x'", uint32(id)*2246822519, uint16((id*17)&0xffff), uint64(id))
			created := fmt.Sprintf("'%s'", baseTime.Add(-time.Duration(id*5)*time.Minute).Format(time.RFC3339))
			if id%19 == 0 {
				created = "NULL"
			}
			status := statuses[id%len(statuses)]
			score := fmt.Sprintf("%d", (id*29)%500)
			if id%14 == 0 {
				score = "NULL"
			}
			attrs := fmt.Sprintf(`'{"kind": "%s", "prio": %d}'`, status, id%5)
			body := fmt.Sprintf("'%s event_%d'", words[(id*5)%len(words)], id)
			fmt.Fprintf(&eb, "(%d, %d, %s, %s, '%s', %s, %s, %s)",
				id, tenantID, entityID, created, status, score, attrs, body)
		}
		insEvents := eb.String()
		if _, err := sess.Exec(ctx, insEvents); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events %d..%d: %v", start, end, err)
		}
		if _, err := sess.Exec(ctx, strings.Replace(insEvents, "INTO events ", "INTO events_ref ", 1)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events_ref %d..%d: %v", start, end, err)
		}
	}

	// Memberships table (half as many rows, matching subset of items)
	mRows := max(1, rows/2)
	for start := 1; start <= mRows; start += chunk {
		end := min(start+chunk-1, mRows)
		var mb bytes.Buffer
		mb.WriteString(`INSERT INTO memberships (id, tenant_id, item_id, status, label, deleted_at) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				mb.WriteByte(',')
			}
			itemID := int64(id * 2)
			tenantID := (itemID-1)%8 + 1
			status := statuses[id%len(statuses)]
			label := fmt.Sprintf("lbl-%03d-item", itemID%120)
			deleted := "NULL"
			if id%7 == 0 {
				deleted = fmt.Sprintf("'%s'", baseTime.Add(-time.Duration(id)*time.Minute).Format(time.RFC3339))
			}
			fmt.Fprintf(&mb, "(%d, %d, %d, '%s', '%s', %s)", id, tenantID, itemID, status, label, deleted)
		}
		insM := mb.String()
		if _, err := sess.Exec(ctx, insM); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert memberships %d..%d: %v", start, end, err)
		}
		if _, err := sess.Exec(ctx, strings.Replace(insM, "INTO memberships ", "INTO memberships_ref ", 1)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert memberships_ref %d..%d: %v", start, end, err)
		}
	}

	return db, sess, pinned
}

func assertCoverageDirect(
	t *testing.T,
	sess *Session,
	name string,
	sqlStr string,
	refSQL string,
	oids []int32,
	fmts []int16,
	args []any,
	checkZeroAlloc bool,
) {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sqlStr)
	if err != nil {
		t.Fatalf("%s prepare %q: %v", name, sqlStr, err)
	}
	defer p.Close()

	var refArgs []any
	if strings.Contains(refSQL, "$") {
		refArgs = args
	}
	want, wantRows := encodeQueryWave14Ref(t, sess, refSQL, oids, fmts, refArgs...)
	buf := make([]byte, 0, max(4096, len(want)+64))
	got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
	if err != nil || !handled {
		t.Fatalf("%s WriteDirectPGv3(%q): handled=%v err=%v", name, sqlStr, handled, err)
	}
	if gotRows != wantRows || !bytes.Equal(got, want) {
		t.Fatalf("%s parity mismatch: rows=%d/%d bytesMatch=%v sql=%q", name, gotRows, wantRows, bytes.Equal(got, want), sqlStr)
	}

	if checkZeroAlloc {
		buf = got[:0]
		runtime.GC()
		runtime.Gosched()
		allocs := testing.AllocsPerRun(50, func() {
			var h bool
			var werr error
			buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
			if werr != nil || !h {
				t.Fatalf("%s warm exec: h=%v err=%v", name, h, werr)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0 (sql=%q)", name, allocs, sqlStr)
		}
	}
}

func queryRowsCanonical(tb testing.TB, sess *Session, sqlStr string, args ...any) []string {
	tb.Helper()
	ctx := context.Background()
	r, err := sess.Query(ctx, sqlStr, args...)
	if err != nil {
		tb.Fatalf("query %q: %v", sqlStr, err)
	}
	defer r.Close()
	cols := r.Columns()
	var out []string
	for r.Next() {
		parts := make([]string, len(cols))
		for i := range cols {
			c := r.Cell(i)
			if c.IsNull() {
				parts[i] = "<NULL>"
			} else {
				parts[i] = c.String()
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func assertCoverageSQLParity(t *testing.T, sess *Session, name, sqlStr, refSQL string, args ...any) {
	t.Helper()
	got := queryRowsCanonical(t, sess, sqlStr, args...)
	want := queryRowsCanonical(t, sess, refSQL, args...)
	if len(got) != len(want) {
		t.Fatalf("%s row count mismatch: got=%d want=%d sql=%q", name, len(got), len(want), sqlStr)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s row %d mismatch: got=%q want=%q sql=%q", name, i, got[i], want[i], sqlStr)
		}
	}
}

func TestJITWorkloadCoverage10Classes(t *testing.T) {
	db, sess, _ := setupCoverage10ClassDB(t, 400)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	txt := pgDirectOIDText
	tstz := pgDirectOIDTimestamptz
	uuidOID := pgDirectOIDUUID
	binFmt := []int16{1}
	txtFmt := []int16{0}

	// Class 1: Multi-predicate boolean trees (AND/OR/NOT, IS [NOT] NULL, CASE, COALESCE, NULLIF, LEAST/GREATEST, IS DISTINCT FROM)
	t.Run("class1_boolean_trees", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
		}{
			{"and_or_null", `SELECT COUNT(*) FROM items WHERE deleted_at IS NULL AND ((status = 'active' AND score > 10) OR (status = 'pending' AND score IS NULL))`, []int32{i8}, binFmt},
			{"case_coalesce", `SELECT COUNT(*) FROM items WHERE COALESCE(score, 0) + CASE WHEN status = 'active' THEN 5 ELSE -5 END > 20`, []int32{i8}, binFmt},
			{"nullif_least_greatest", `SELECT COUNT(*) FROM items WHERE GREATEST(COALESCE(score, 0), 10) - LEAST(COALESCE(score, 0), 50) >= 0 AND NULLIF(tenant_id, 8) IS NOT NULL`, []int32{i8}, binFmt},
			{"is_distinct_from", `SELECT COUNT(*) FROM items WHERE tenant_id IS DISTINCT FROM 1 AND NOT (score IS NULL)`, []int32{i8}, binFmt},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
		}
		assertCoverageSQLParity(t, sess, "is_distinct_from_text",
			`SELECT COUNT(*) FROM items WHERE status IS DISTINCT FROM 'archived' AND NULLIF(status, 'draft') IS NOT NULL`,
			`SELECT COUNT(*) FROM items_ref WHERE status IS DISTINCT FROM 'archived' AND NULLIF(status, 'draft') IS NOT NULL`)
	})

	// Class 2: Temporal range scans, NOW() - INTERVAL, DATE_TRUNC, & UUID comparisons
	t.Run("class2_temporal_uuid", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
		}{
			{"now_interval", `SELECT COUNT(*) FROM items WHERE created_at >= NOW() - INTERVAL '1 day' AND deleted_at IS NULL`, []int32{i8}, binFmt},
			{"date_trunc", `SELECT COUNT(*) FROM items WHERE DATE_TRUNC('hour', created_at) >= '2025-06-15T00:00:00Z'`, []int32{i8}, binFmt},
			{"uuid_range", `SELECT COUNT(*) FROM items WHERE entity_id IS NOT NULL AND entity_id > '40000000-0000-0000-0000-000000000000'`, []int32{i8}, binFmt},
			{"uuid_eq", `SELECT id, entity_id FROM items WHERE entity_id = '9e3779b1-001f-4000-8000-000000000001'`, []int32{i8, uuidOID}, txtFmt},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
		}
	})

	// Class 3: Multi-key nullable paginated Top-K
	t.Run("class3_multikey_topk", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
			args []any
		}{
			{"created_desc_nulls_last", `SELECT id, created_at FROM events ORDER BY created_at DESC NULLS LAST, id DESC LIMIT 21`, []int32{i8, tstz}, txtFmt, nil},
			{"coalesce_order", `SELECT id, score FROM events ORDER BY COALESCE(score, -1) DESC, id ASC LIMIT 21`, []int32{i8, i8}, binFmt, nil},
			{"keyset_tuple", `SELECT id, created_at FROM events WHERE (created_at, id) < ($1, $2) ORDER BY created_at DESC NULLS LAST, id DESC LIMIT 20`, []int32{i8, tstz}, txtFmt, []any{"2025-06-15T10:00:00Z", int64(300)}},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM events", "FROM events_ref")
			if tc.name == "created_desc_nulls_last" {
				assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, tc.args, true)
			} else {
				assertCoverageSQLParity(t, sess, tc.name, tc.sql, ref, tc.args...)
			}
		}
	})

	// Class 4: Semi-structured JSONB filters & sorts
	t.Run("class4_jsonb", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
		}{
			{"plain_contains", `SELECT id FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`, []int32{i8}, binFmt},
			{"plain_exists", `SELECT id FROM items WHERE attrs ? 'meta'`, []int32{i8}, binFmt},
			{"text_eq_count", `SELECT COUNT(*) FROM items WHERE attrs->>'cat' = 'alpha'`, []int32{i8}, binFmt},
			{"typeof_num_count", `SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END > 10`, []int32{i8}, binFmt},
			{"order_by_jsonb_text", `SELECT id, score FROM items ORDER BY attrs->>'cat' ASC, id DESC LIMIT 20`, []int32{i8, f8}, binFmt},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
		}
	})

	// Class 5: Batch IN / = ANY($1) / NOT IN + array tags && / @> / $1 = ANY(tags)
	t.Run("class5_in_and_arrays", func(t *testing.T) {
		largeInts := make([]string, 0, 80)
		for i := 1; i <= 80; i++ {
			largeInts = append(largeInts, fmt.Sprintf("%d", i*3))
		}
		largeStrs := make([]string, 0, 80)
		for i := 0; i < 80; i++ {
			largeStrs = append(largeStrs, fmt.Sprintf("'lbl-%03d-item'", i))
		}
		cases := []struct {
			name   string
			sql    string
			refSQL string
			oids   []int32
			fmts   []int16
			args   []any
			direct bool
		}{
			{"int_in_large", `SELECT COUNT(*) FROM items WHERE id IN (` + strings.Join(largeInts, ",") + `)`, "", []int32{i8}, binFmt, nil, true},
			{"str_in_hash_probe", `SELECT id FROM items WHERE label IN (` + strings.Join(largeStrs, ",") + `)`, "", []int32{i8}, binFmt, nil, true},
			{"not_in_status", `SELECT COUNT(*) FROM items WHERE status NOT IN ('archived', 'draft')`, "", []int32{i8}, binFmt, nil, true},
			{"array_overlap", `SELECT id FROM items WHERE tags && $1::jsonb`, "", []int32{i8}, binFmt, []any{`["alpha","ops"]`}, true},
			{"array_contains", `SELECT id FROM items WHERE tags @> ARRAY['core']`, "", []int32{i8}, binFmt, nil, true},
			{"array_any_elem", `SELECT id FROM items WHERE 'beta' = ANY(tags)`, "", []int32{i8}, binFmt, nil, true},
			{"int_any_param", `SELECT id FROM items WHERE tenant_id = ANY($1)`, `SELECT id FROM items_ref WHERE tenant_id IN (1, 3, 5)`, []int32{i8}, binFmt, []any{[]int64{1, 3, 5}}, true},
		}
		for _, tc := range cases {
			ref := tc.refSQL
			if ref == "" {
				ref = strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			}
			refArgs := tc.args
			if tc.refSQL != "" {
				refArgs = nil
			}
			if tc.direct {
				assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, tc.args, true)
			} else {
				assertCoverageSQLParity(t, sess, tc.name, tc.sql, ref, refArgs...)
			}
		}
	})

	// Class 6: Composite (int64, string) semi-join / anti-join (EXISTS / NOT EXISTS / JOIN)
	t.Run("class6_composite_semijoin", func(t *testing.T) {
		existsSQL := `SELECT i.id FROM items i WHERE EXISTS (
			SELECT 1 FROM memberships m WHERE m.tenant_id = i.tenant_id AND m.label = i.label AND m.deleted_at IS NULL
		) ORDER BY i.id LIMIT 30`
		existsRef := strings.ReplaceAll(strings.ReplaceAll(existsSQL, "FROM items ", "FROM items_ref "), "FROM memberships ", "FROM memberships_ref ")
		assertCoverageSQLParity(t, sess, "exists_composite", existsSQL, existsRef)

		notExistsSQL := `SELECT i.id FROM items i WHERE NOT EXISTS (
			SELECT 1 FROM memberships m WHERE m.tenant_id = i.tenant_id AND m.label = i.label AND m.deleted_at IS NULL
		) ORDER BY i.id LIMIT 30`
		notExistsRef := strings.ReplaceAll(strings.ReplaceAll(notExistsSQL, "FROM items ", "FROM items_ref "), "FROM memberships ", "FROM memberships_ref ")
		assertCoverageSQLParity(t, sess, "not_exists_composite", notExistsSQL, notExistsRef)

		joinSQL := `SELECT i.id, m.status FROM items i JOIN memberships m ON i.tenant_id = m.tenant_id AND i.label = m.label WHERE m.deleted_at IS NULL ORDER BY i.id, m.status LIMIT 30`
		joinRef := strings.ReplaceAll(strings.ReplaceAll(joinSQL, "FROM items ", "FROM items_ref "), "JOIN memberships ", "JOIN memberships_ref ")
		assertCoverageSQLParity(t, sess, "join_composite", joinSQL, joinRef)
	})

	// Class 7: Prefix / case-insensitive / substring string matching + non-ASCII fallback
	t.Run("class7_string_matching", func(t *testing.T) {
		cases := []struct {
			name   string
			sql    string
			direct bool
		}{
			{"like_prefix", `SELECT COUNT(*) FROM items WHERE label LIKE 'lbl-01%'`, true},
			{"ilike_prefix", `SELECT COUNT(*) FROM items WHERE label ILIKE 'pre-%'`, true},
			{"like_substr", `SELECT COUNT(*) FROM items WHERE label LIKE '%-item%'`, true},
			{"ilike_substr", `SELECT COUNT(*) FROM items WHERE label ILIKE '%TAG%'`, true},
			{"lower_like_prefix", `SELECT COUNT(*) FROM items WHERE LOWER(label) LIKE 'pre-%'`, true},
			{"non_ascii_fallback", `SELECT COUNT(*) FROM items WHERE label ILIKE 'CAFÉ%'`, false},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			if tc.direct {
				assertCoverageDirect(t, sess, tc.name, tc.sql, ref, []int32{i8}, binFmt, nil, true)
			} else {
				assertCoverageSQLParity(t, sess, tc.name, tc.sql, ref)
			}
		}
	})

	// Class 8: Conditional & grouped aggregations (COUNT(*) FILTER, SUM(CASE WHEN), GROUP BY, MultiAgg)
	t.Run("class8_conditional_grouped_aggs", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
		}{
			{"multi_agg_filter", `SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'active'), SUM(CASE WHEN status = 'pending' THEN score ELSE 0 END) FROM items WHERE deleted_at IS NULL`, []int32{i8, i8, f8}, binFmt},
			{"group_by_status", `SELECT status, COUNT(*), SUM(score) FROM items WHERE deleted_at IS NULL GROUP BY status ORDER BY status`, []int32{txt, i8, f8}, txtFmt},
			{"group_by_tenant_agg", `SELECT tenant_id, COUNT(*), MIN(score), MAX(score) FROM items GROUP BY tenant_id ORDER BY tenant_id`, []int32{i8, i8, f8, f8}, binFmt},
		}
		for _, tc := range cases {
			ref := strings.ReplaceAll(tc.sql, "FROM items", "FROM items_ref")
			if tc.name == "multi_agg_filter" {
				assertCoverageDirect(t, sess, tc.name, tc.sql, ref, tc.oids, tc.fmts, nil, true)
			} else {
				assertCoverageSQLParity(t, sess, tc.name, tc.sql, ref)
			}
		}
	})

	// Class 9: Partitioned Top-1 / DISTINCT ON (AggArgMaxI64 / AggArgMinI64)
	t.Run("class9_partitioned_top1_distinct_on", func(t *testing.T) {
		top1DescSQL := `SELECT DISTINCT ON (tenant_id) tenant_id, id, score FROM events WHERE score IS NOT NULL ORDER BY tenant_id ASC, score DESC, id ASC`
		top1DescRef := strings.ReplaceAll(top1DescSQL, "FROM events", "FROM events_ref")
		assertCoverageSQLParity(t, sess, "distinct_on_max", top1DescSQL, top1DescRef)

		top1AscSQL := `SELECT DISTINCT ON (tenant_id) tenant_id, id, score FROM events WHERE score IS NOT NULL ORDER BY tenant_id ASC, score ASC, id ASC`
		top1AscRef := strings.ReplaceAll(top1AscSQL, "FROM events", "FROM events_ref")
		assertCoverageSQLParity(t, sess, "distinct_on_min", top1AscSQL, top1AscRef)

		// Verify AggArgMaxI64 / AggArgMinI64 IR executes cleanly (native JIT when supported, interpreter on -tags nojit).
		scores := []int64{10, 42, 42, 7, 99, 12}
		groups := []int64{0, 0, 0, 1, 1, 1}
		outScores := make([]int64, 2)
		outRows := make([]int64, 2)
		outCounts := make([]uint64, 2)
		prog := &exprjit.Program{
			Nodes:      []exprjit.Node{exprjit.ColRef(0), exprjit.ColRef(1)},
			NumCols:    2,
			FilterNode: -1,
			ValueNode:  -1,
			GroupCol:   1,
			MaxGroups:  2,
			Sink:       exprjit.SinkGroupMultiAgg,
			Aggs:       []exprjit.AggSpec{{Op: exprjit.AggArgMaxI64, ValueNode: 0}},
		}
		in := &exprjit.EvalInput{
			RowCount:       len(scores),
			Cols:           [exprjit.MaxCols][]int64{0: scores, 1: groups},
			ColNoNullMask:  3,
			GroupCounts:    make([]uint64, 2),
			HashAggVals:    [exprjit.MaxAggs][]int64{0: outScores},
			HashAggCounts:  [exprjit.MaxAggs][]uint64{0: outCounts},
			HashAggArgRows: [exprjit.MaxAggs][]int64{0: outRows},
		}
		cp, err := query.SharedExprJIT().Cache().Compile(prog)
		if err != nil {
			t.Fatalf("AggArgMaxI64 compile: %v", err)
		}
		if exprjit.NativeJITSupported() && !cp.IsNative() {
			t.Fatalf("AggArgMaxI64 expected native JIT compilation on v0.8.1, got interpreted fallback")
		}
		var res exprjit.EvalResult
		if err := cp.Eval(in, &res); err != nil {
			t.Fatalf("AggArgMaxI64 eval: %v", err)
		}
		if outScores[0] != 42 || outRows[0] != 1 || outScores[1] != 99 || outRows[1] != 4 {
			t.Fatalf("AggArgMaxI64 got scores=%v rows=%v, want [42 99] [1 4]", outScores, outRows)
		}
	})

	// Class 10: Hybrid FTS (vibetin) -> OpBitsetSlot residual filter bridge
	t.Run("class10_hybrid_fts_bitset_bridge", func(t *testing.T) {
		ctx := context.Background()
		ftsDB, err := Open(filepath.Join(t.TempDir(), "fts_bridge.vdb"))
		if err != nil {
			t.Fatalf("open fts db: %v", err)
		}
		defer ftsDB.Close()
		ftsSess, err := ftsDB.NewSession(ctx)
		if err != nil {
			t.Fatalf("open fts session: %v", err)
		}
		defer ftsSess.Close()

		for _, q := range []string{
			`CREATE TABLE docs (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, status TEXT NOT NULL, score DOUBLE PRECISION, body_tsv TSVECTOR)`,
			`CREATE INDEX idx_docs_tsv ON docs USING gin (body_tsv)`,
			`INSERT INTO docs VALUES
				(1, 1, 'active', 10.5, to_tsvector('simple', 'alpha signal metric')),
				(2, 1, 'archived', 99.0, to_tsvector('simple', 'alpha archived metric')),
				(3, 1, 'active', 25.0, to_tsvector('simple', 'beta signal record')),
				(4, 2, 'active', 50.0, to_tsvector('simple', 'alpha tenant two'))`,
		} {
			if _, err := ftsSess.Exec(ctx, q); err != nil {
				t.Fatalf("fts setup %q: %v", q, err)
			}
		}

		// Verify FTS residual filter returns exact match set.
		got := queryRowsCanonical(t, ftsSess, `SELECT id FROM docs WHERE tenant_id = 1 AND status = 'active' AND body_tsv @@ to_tsquery('simple', 'alpha') ORDER BY id`)
		if len(got) != 1 || got[0] != "1" {
			t.Fatalf("hybrid FTS residual got=%v, want [1]", got)
		}

		// Exercise OpBitsetSlot residual filter bridge over matching doc IDs.
		scores := []int64{10, 99, 25, 50}
		docIDs := []int64{0, 1, 2, 3}
		bitset := []uint64{0b0011} // rows 0 and 1 matched FTS
		prog := &exprjit.Program{
			Nodes: []exprjit.Node{
				exprjit.ColRef(0),
				exprjit.BitsetSlot(0, 0),
				exprjit.ColRef(1),
				exprjit.ConstI64(20),
				exprjit.Binary(exprjit.OpLt, 2, 3),
				exprjit.Binary(exprjit.OpAnd, 1, 4),
			},
			NumCols:    2,
			FilterNode: 5,
			ValueNode:  -1,
			GroupCol:   -1,
			Sink:       exprjit.SinkFilterIndices,
		}
		outIdx := make([]uint32, 4)
		in := &exprjit.EvalInput{
			RowCount:        4,
			Cols:            [exprjit.MaxCols][]int64{0: docIDs, 1: scores},
			ColNoNullMask:   3,
			Bitsets:         [exprjit.MaxBitsets][]uint64{0: bitset},
			BitsetSlotsBits: [exprjit.MaxBitsets]uint64{0: 4},
			OutIndices:      outIdx,
		}
		cp, err := query.SharedExprJIT().Cache().Compile(prog)
		if err != nil {
			t.Fatalf("OpBitsetSlot compile: %v", err)
		}
		if exprjit.NativeJITSupported() && !cp.IsNative() {
			t.Fatalf("OpBitsetSlot expected native JIT compilation, got interpreted fallback")
		}
		var res exprjit.EvalResult
		if err := cp.Eval(in, &res); err != nil {
			t.Fatalf("OpBitsetSlot eval: %v", err)
		}
		if res.Count != 1 || outIdx[0] != 0 {
			t.Fatalf("OpBitsetSlot bridge got count=%d idx=%v, want count=1 idx=[0]", res.Count, outIdx[:res.Count])
		}
	})
}

func BenchmarkJITWorkloadCoverage10Class(b *testing.B) {
	ctx := b.Context()
	db, sess, _ := setupCoverage10ClassDB(b, 4000)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	tstz := pgDirectOIDTimestamptz
	binFmt := []int16{1}
	txtFmt := []int16{0}

	runBench := func(name, sqlStr string, oids []int32, fmts []int16, args ...any) {
		p, err := sess.Prepare(ctx, sqlStr)
		if err != nil {
			b.Fatalf("%s prepare: %v", name, err)
		}
		defer p.Close()
		buf := make([]byte, 0, 8192)
		if _, _, h, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil); err != nil || !h {
			b.Fatalf("%s warmup: h=%v err=%v", name, h, err)
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
				if werr != nil || !h {
					b.Fatalf("%s exec: h=%v err=%v", name, h, werr)
				}
			}
		})
	}

	runBench("C1_BoolTree_Count", `SELECT COUNT(*) FROM items WHERE deleted_at IS NULL AND ((status = 'active' AND score > 10) OR (status = 'pending' AND score IS NULL))`, []int32{i8}, binFmt)
	runBench("C2_Temporal_NowInterval", `SELECT COUNT(*) FROM items WHERE created_at >= NOW() - INTERVAL '1 day' AND deleted_at IS NULL`, []int32{i8}, binFmt)
	runBench("C3_TopK_CreatedDesc", `SELECT id, created_at FROM events ORDER BY created_at DESC NULLS LAST, id DESC LIMIT 21`, []int32{i8, tstz}, txtFmt)
	runBench("C4_JSONB_PlainContains", `SELECT id FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`, []int32{i8}, binFmt)
	runBench("C4_JSONB_PlainExists", `SELECT id FROM items WHERE attrs ? 'meta'`, []int32{i8}, binFmt)
	runBench("C5_Array_Overlap", `SELECT id FROM items WHERE tags && $1::jsonb`, []int32{i8}, binFmt, `["alpha","ops"]`)
	runBench("C7_Str_ILikePrefix", `SELECT COUNT(*) FROM items WHERE label ILIKE 'pre-%'`, []int32{i8}, binFmt)
	runBench("C8_MultiAgg_Filter", `SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'active'), SUM(CASE WHEN status = 'pending' THEN score ELSE 0 END) FROM items WHERE deleted_at IS NULL`, []int32{i8, i8, f8}, binFmt)
}
