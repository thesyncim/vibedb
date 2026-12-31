package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func openArrayTestDB(tb testing.TB) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "array_jit.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	return db, sess
}

func decodePGv3Int64Col0(tb testing.TB, raw []byte, wantRows int64) []int64 {
	tb.Helper()
	out := make([]int64, 0, wantRows)
	pos := 0
	for pos < len(raw) {
		if pos+5 > len(raw) || raw[pos] != 'D' {
			tb.Fatalf("bad DataRow at %d", pos)
		}
		msgLen := int(binary.BigEndian.Uint32(raw[pos+1 : pos+5]))
		if pos+1+msgLen > len(raw) {
			tb.Fatalf("truncated DataRow at %d", pos)
		}
		ncols := int(binary.BigEndian.Uint16(raw[pos+5 : pos+7]))
		if ncols < 1 {
			tb.Fatalf("expected >=1 col, got %d", ncols)
		}
		colLen := int(int32(binary.BigEndian.Uint32(raw[pos+7 : pos+11])))
		if colLen < 0 {
			tb.Fatalf("unexpected NULL id")
		}
		val, err := strconv.ParseInt(string(raw[pos+11:pos+11+colLen]), 10, 64)
		if err != nil {
			tb.Fatalf("parse id %q: %v", raw[pos+11:pos+11+colLen], err)
		}
		out = append(out, val)
		pos += 1 + msgLen
	}
	if int64(len(out)) != wantRows {
		tb.Fatalf("decoded %d rows, want %d", len(out), wantRows)
	}
	return out
}

func queryIDsOracle(tb testing.TB, sess *Session, sqlText string, args ...any) []int64 {
	tb.Helper()
	ctx := context.Background()
	rows, err := sess.Query(ctx, sqlText, args...)
	if err != nil {
		tb.Fatalf("oracle Query(%q): %v", sqlText, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		cell := rows.Cell(0)
		id, ok := cell.Int64()
		if !ok {
			tb.Fatalf("oracle Cell(0) not int64 for %q: %+v", sqlText, cell)
		}
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func queryIDsDirect(tb testing.TB, p *Prepared, colOIDs []int32, args ...any) ([]int64, bool) {
	tb.Helper()
	ctx := context.Background()
	var dst []byte
	dst, n, handled, err := p.WriteDirectPGv3(ctx, dst[:0], colOIDs, nil, args, nil)
	if err != nil {
		tb.Fatalf("WriteDirectPGv3 err: %v", err)
	}
	if !handled {
		return nil, false
	}
	ids := decodePGv3Int64Col0(tb, dst, n)
	slices.Sort(ids)
	return ids, true
}

func assertParityIDs(tb testing.TB, sess *Session, sqlText string, wantHandled bool, args ...any) {
	tb.Helper()
	ctx := context.Background()
	want := queryIDsOracle(tb, sess, sqlText, args...)
	p, err := sess.Prepare(ctx, sqlText)
	if err != nil {
		tb.Fatalf("Prepare(%q): %v", sqlText, err)
	}
	defer p.Close()
	got, handled := queryIDsDirect(tb, p, []int32{pgDirectOIDInt8}, args...)
	if handled != wantHandled {
		tb.Fatalf("query %q: handled=%v, want %v (wantIDs=%v)", sqlText, handled, wantHandled, want)
	}
	if handled && !slices.Equal(got, want) {
		tb.Fatalf("query %q args=%v:\n got=%v\nwant=%v", sqlText, args, got, want)
	}
}

func TestDurableColumnarArrayMaskAndBitmapParity(t *testing.T) {
	ctx := context.Background()
	db, sess := openArrayTestDB(t)
	defer db.Close()
	defer sess.Close()

	if _, err := sess.Exec(ctx, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		tags TEXT[],
		ids INT[],
		uids UUID[],
		label TEXT,
		status TEXT,
		tenant_id BIGINT
	) USING columnar`); err != nil {
		t.Fatalf("create items: %v", err)
	}

	u1 := "11111111-1111-1111-1111-111111111111"
	u2 := "22222222-2222-2222-2222-222222222222"
	u3 := "33333333-3333-3333-3333-333333333333"
	uAbsent := "99999999-9999-9999-9999-999999999999"

	inserts := []string{
		fmt.Sprintf(`(1, ARRAY['alpha','beta'], ARRAY[1,2], ARRAY['%s','%s'], 'one', 'active', 10)`, u1, u2),
		fmt.Sprintf(`(2, ARRAY['beta','gamma'], ARRAY[2,3], ARRAY['%s'], 'two', 'active', 10)`, u2),
		fmt.Sprintf(`(3, ARRAY['alpha', NULL], ARRAY[1, NULL], ARRAY['%s', NULL], 'three', 'active', 20)`, u1),
		fmt.Sprintf(`(4, ARRAY[]::TEXT[], ARRAY[]::INT[], ARRAY[]::UUID[], 'four', 'inactive', 20)`),
		fmt.Sprintf(`(5, NULL, NULL, NULL, 'five', 'active', 10)`),
		fmt.Sprintf(`(6, ARRAY['delta'], ARRAY[4,5], ARRAY['%s'], 'six', 'active', 10)`, u3),
		fmt.Sprintf(`(7, ARRAY[NULL]::TEXT[], ARRAY[NULL]::INT[], ARRAY[NULL]::UUID[], 'seven', 'inactive', 10)`),
	}
	for _, row := range inserts {
		if _, err := sess.Exec(ctx, `INSERT INTO items (id, tags, ids, uids, label, status, tenant_id) VALUES `+row); err != nil {
			t.Fatalf("insert %s: %v", row, err)
		}
	}

	// Mask mode (<= 64 distinct elements).
	cases := []struct {
		name        string
		sql         string
		wantHandled bool
		args        []any
	}{
		{"text_overlap_jsonb_param", `SELECT id FROM items WHERE tags && $1::jsonb`, true, []any{`["beta","absent"]`}},
		{"text_overlap_jsonb_absent", `SELECT id FROM items WHERE tags && $1::jsonb`, true, []any{`["absent1","absent2"]`}},
		{"text_overlap_jsonb_empty", `SELECT id FROM items WHERE tags && $1::jsonb`, true, []any{`[]`}},
		{"text_overlap_null_elem_rhs_bail", `SELECT id FROM items WHERE tags && $1::jsonb`, false, []any{`["delta",null]`}},
		{"text_overlap_only_null_rhs_bail", `SELECT id FROM items WHERE tags && $1::jsonb`, false, []any{`[null]`}},
		{"text_not_overlap", `SELECT id FROM items WHERE NOT (tags && $1::jsonb)`, true, []any{`["beta"]`}},
		{"text_not_overlap_null_elem", `SELECT id FROM items WHERE NOT (tags && $1::jsonb)`, true, []any{`["delta"]`}},
		{"text_contains_lit", `SELECT id FROM items WHERE tags @> ARRAY['alpha','beta']`, true, nil},
		{"text_contains_param", `SELECT id FROM items WHERE tags @> $1`, true, []any{`["beta"]`}},
		{"text_contains_empty", `SELECT id FROM items WHERE tags @> $1`, true, []any{`[]`}},
		{"text_contains_absent", `SELECT id FROM items WHERE tags @> $1`, true, []any{`["alpha","nope"]`}},
		{"text_contains_null_needle_bail", `SELECT id FROM items WHERE tags @> $1`, false, []any{`[null]`}},
		{"text_not_contains", `SELECT id FROM items WHERE NOT (tags @> $1)`, true, []any{`["alpha"]`}},
		{"text_any_eq_lit", `SELECT id FROM items WHERE 'alpha' = ANY(tags)`, true, nil},
		{"text_any_eq_param", `SELECT id FROM items WHERE $1 = ANY(tags)`, true, []any{"alpha"}},
		{"text_any_eq_absent", `SELECT id FROM items WHERE $1 = ANY(tags)`, true, []any{"absent"}},
		{"text_all_ne_param", `SELECT id FROM items WHERE $1 != ALL(tags)`, true, []any{"alpha"}},
		{"text_all_ne_absent", `SELECT id FROM items WHERE $1 != ALL(tags)`, true, []any{"absent"}},
		{"text_overlap_and_status", `SELECT id FROM items WHERE tags && $1::jsonb AND status = 'active'`, true, []any{`["alpha","beta","delta"]`}},
		{"int_overlap", `SELECT id FROM items WHERE ids && $1::jsonb`, true, []any{`[2,4]`}},
		{"int_contains", `SELECT id FROM items WHERE ids @> ARRAY[1,2]`, true, nil},
		{"int_any_eq_lit", `SELECT id FROM items WHERE 1 = ANY(ids)`, true, nil},
		{"int_any_eq_param", `SELECT id FROM items WHERE $1 = ANY(ids)`, true, []any{int64(2)}},
		{"int_all_ne_lit", `SELECT id FROM items WHERE 2 != ALL(ids)`, true, nil},
		{"int_all_ne_absent", `SELECT id FROM items WHERE $1 != ALL(ids)`, true, []any{int64(999)}},
		{"uuid_overlap", `SELECT id FROM items WHERE uids && $1::jsonb`, true, []any{fmt.Sprintf(`["%s","%s"]`, u1, u3)}},
		{"uuid_contains", `SELECT id FROM items WHERE uids @> $1`, true, []any{fmt.Sprintf(`["%s","%s"]`, u1, u2)}},
		{"uuid_any_eq", `SELECT id FROM items WHERE $1 = ANY(uids)`, true, []any{u2}},
		{"uuid_any_eq_absent", `SELECT id FROM items WHERE $1 = ANY(uids)`, true, []any{uAbsent}},
		{"uuid_all_ne", `SELECT id FROM items WHERE $1 != ALL(uids)`, true, []any{u1}},
		{"null_param_any_bail", `SELECT id FROM items WHERE $1 = ANY(tags)`, false, []any{nil}},
		{"null_param_overlap_bail", `SELECT id FROM items WHERE tags && $1::jsonb`, false, []any{nil}},
	}
	for _, tc := range cases {
		t.Run("mask/"+tc.name, func(t *testing.T) {
			assertParityIDs(t, sess, tc.sql, tc.wantHandled, tc.args...)
		})
	}

	// Verify exact SQL 3VL expectations explicitly on row 3 ([alpha, NULL]), row 4 ([]), row 5 (NULL), row 7 ([NULL]).
	if got := queryIDsOracle(t, sess, `SELECT id FROM items WHERE 1 = ANY(ids)`); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("1 = ANY(ids) = %v, want [1 3]", got)
	}
	if got := queryIDsOracle(t, sess, `SELECT id FROM items WHERE 2 = ANY(ids)`); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("2 = ANY(ids) = %v, want [1 2]", got)
	}
	if got := queryIDsOracle(t, sess, `SELECT id FROM items WHERE 2 != ALL(ids)`); !slices.Equal(got, []int64{4, 6}) {
		t.Fatalf("2 != ALL(ids) = %v, want [4 6] (rows 3, 5, 7 must be UNKNOWN/excluded!)", got)
	}

	// Warm mode-transition test: keep a prepared statement across the 64-distinct threshold.
	pTrans, err := sess.Prepare(ctx, `SELECT id FROM items WHERE tags && $1::jsonb`)
	if err != nil {
		t.Fatal(err)
	}
	defer pTrans.Close()
	if got, h := queryIDsDirect(t, pTrans, []int32{pgDirectOIDInt8}, `["alpha"]`); !h || !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("pre-transition: got=%v h=%v", got, h)
	}

	// Insert 80 more distinct tags -> crosses 64 distinct threshold into inverted-bitmap mode!
	for i := 0; i < 80; i++ {
		id := 100 + i
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			`INSERT INTO items (id, tags, ids, uids, label, status, tenant_id) VALUES (%d, ARRAY['t%03d','common'], ARRAY[%d,%d], ARRAY['%s'], 'lbl%03d', 'active', %d)`,
			id, i, id, id+1000, u1, i, i%4,
		)); err != nil {
			t.Fatalf("insert %d: %v", id, err)
		}
	}

	// First call after crossing 64 flips mode and requests replan (may return handled=false once).
	_, _ = queryIDsDirect(t, pTrans, []int32{pgDirectOIDInt8}, `["t010","t020"]`)
	// Second call must run in inverted-bitmap JIT mode with exact parity!
	wantTrans := queryIDsOracle(t, sess, `SELECT id FROM items WHERE tags && $1::jsonb`, `["t010","t020"]`)
	gotTrans, hTrans := queryIDsDirect(t, pTrans, []int32{pgDirectOIDInt8}, `["t010","t020"]`)
	if !hTrans || !slices.Equal(gotTrans, wantTrans) {
		t.Fatalf("post-transition: got=%v h=%v want=%v", gotTrans, hTrans, wantTrans)
	}

	// Bitmap mode (> 64 distinct elements) parity suite.
	bmCases := []struct {
		name        string
		sql         string
		wantHandled bool
		args        []any
	}{
		{"text_overlap", `SELECT id FROM items WHERE tags && $1::jsonb`, true, []any{`["alpha","t005","t079","absent"]`}},
		{"text_overlap_absent", `SELECT id FROM items WHERE tags && $1::jsonb`, true, []any{`["absent"]`}},
		{"text_not_overlap", `SELECT id FROM items WHERE NOT (tags && $1::jsonb)`, true, []any{`["common","beta"]`}},
		{"text_contains_multi", `SELECT id FROM items WHERE tags @> $1`, true, []any{`["t010","common"]`}},
		{"text_contains_empty", `SELECT id FROM items WHERE tags @> $1`, true, []any{`[]`}},
		{"text_contains_absent", `SELECT id FROM items WHERE tags @> $1`, true, []any{`["common","missing"]`}},
		{"text_contains_null_needle_bail", `SELECT id FROM items WHERE tags @> $1`, false, []any{`[null]`}},
		{"text_any_eq", `SELECT id FROM items WHERE $1 = ANY(tags)`, true, []any{"t042"}},
		{"text_any_eq_null_row_check", `SELECT id FROM items WHERE $1 = ANY(tags)`, true, []any{"alpha"}},
		{"text_all_ne", `SELECT id FROM items WHERE $1 != ALL(tags)`, true, []any{"common"}},
		{"text_all_ne_absent", `SELECT id FROM items WHERE $1 != ALL(tags)`, true, []any{"missing"}},
		{"int_overlap", `SELECT id FROM items WHERE ids && $1::jsonb`, true, []any{`[101,105,1,99999]`}},
		{"int_contains", `SELECT id FROM items WHERE ids @> $1`, true, []any{`[105,1105]`}},
		{"int_any_eq", `SELECT id FROM items WHERE $1 = ANY(ids)`, true, []any{int64(107)}},
		{"int_all_ne", `SELECT id FROM items WHERE $1 != ALL(ids)`, true, []any{int64(2)}},
	}
	for _, tc := range bmCases {
		t.Run("bitmap/"+tc.name, func(t *testing.T) {
			assertParityIDs(t, sess, tc.sql, tc.wantHandled, tc.args...)
		})
	}
}

func TestDurableColumnarArrayUnsupportedFallback(t *testing.T) {
	ctx := context.Background()
	db, sess := openArrayTestDB(t)
	defer db.Close()
	defer sess.Close()

	if _, err := sess.Exec(ctx, `CREATE TABLE records (id BIGINT PRIMARY KEY, weights DOUBLE PRECISION[]) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO records (id, weights) VALUES (1, ARRAY[1.5, 2.5]), (2, ARRAY[3.5])`); err != nil {
		t.Fatal(err)
	}
	assertParityIDs(t, sess, `SELECT id FROM records WHERE weights && $1::jsonb`, false, `[1.5]`)
}

func TestColumnarStrViewHashProbeDriverAndQueryParity(t *testing.T) {
	ctx := context.Background()
	db, sess := openArrayTestDB(t)
	defer db.Close()
	defer sess.Close()

	if _, err := sess.Exec(ctx, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		label TEXT,
		status TEXT
	) USING columnar`); err != nil {
		t.Fatal(err)
	}
	const nRows = 500
	var vals strings.Builder
	for i := 0; i < nRows; i++ {
		if i > 0 {
			vals.WriteByte(',')
		}
		switch {
		case i%25 == 0:
			fmt.Fprintf(&vals, "(%d, NULL, 's%d')", i, i%3)
		case i%25 == 1:
			fmt.Fprintf(&vals, "(%d, '', 's%d')", i, i%3)
		default:
			// >16-byte arena strings mixed with unique high-cardinality values.
			fmt.Fprintf(&vals, "(%d, 'long-arena-label-value-%05d', 's%d')", i, i, i%3)
		}
	}
	if _, err := sess.Exec(ctx, `INSERT INTO events (id, label, status) VALUES `+vals.String()); err != nil {
		t.Fatal(err)
	}

	// Build 200-item IN list containing empty string, >16-byte arena strings, and absent values.
	inItems := make([]string, 0, 200)
	inSQLParts := make([]string, 0, 200)
	inItems = append(inItems, "")
	inSQLParts = append(inSQLParts, "''")
	for i := 0; i < 199; i++ {
		s := fmt.Sprintf("long-arena-label-value-%05d", i*2)
		inItems = append(inItems, s)
		inSQLParts = append(inSQLParts, "'"+s+"'")
	}
	inListSQL := strings.Join(inSQLParts, ",")

	inJSONParts := make([]string, len(inItems))
	for i, s := range inItems {
		inJSONParts[i] = `"` + s + `"`
	}
	inJSON := "[" + strings.Join(inJSONParts, ",") + "]"
	shortJSON := "[" + strings.Join(inJSONParts[:20], ",") + "]"

	// sql/driver direct columnar JIT parity.
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label IN (`+inListSQL+`)`, true)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label NOT IN (`+inListSQL+`)`, true)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label IN (`+inListSQL+`, NULL)`, true)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label NOT IN (`+inListSQL+`, NULL)`, false)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label = ANY($1)`, true, shortJSON)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label != ALL($1)`, true, shortJSON)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label = ANY($1)`, false, `[]`)
	assertParityIDs(t, sess, `SELECT id FROM events WHERE label = ANY($1)`, false, `["a",null]`)

	// Verify 200-item = ANY($1) / != ALL($1) directly against expected IDs.
	inSet := make(map[string]struct{}, len(inItems))
	for _, s := range inItems {
		inSet[s] = struct{}{}
	}
	var wantInIDs, wantNotInIDs []int64
	for i := 0; i < nRows; i++ {
		switch {
		case i%25 == 0:
		case i%25 == 1:
			if _, ok := inSet[""]; ok {
				wantInIDs = append(wantInIDs, int64(i))
			} else {
				wantNotInIDs = append(wantNotInIDs, int64(i))
			}
		default:
			if _, ok := inSet[fmt.Sprintf("long-arena-label-value-%05d", i)]; ok {
				wantInIDs = append(wantInIDs, int64(i))
			} else {
				wantNotInIDs = append(wantNotInIDs, int64(i))
			}
		}
	}
	pAny, err := sess.Prepare(ctx, `SELECT id FROM events WHERE label = ANY($1)`)
	if err != nil {
		t.Fatal(err)
	}
	defer pAny.Close()
	if got, h := queryIDsDirect(t, pAny, []int32{pgDirectOIDInt8}, inJSON); !h || !slices.Equal(got, wantInIDs) {
		t.Fatalf("200-item = ANY($1): h=%v len(got)=%d len(want)=%d", h, len(got), len(wantInIDs))
	}
	pAll, err := sess.Prepare(ctx, `SELECT id FROM events WHERE label != ALL($1)`)
	if err != nil {
		t.Fatal(err)
	}
	defer pAll.Close()
	if got, h := queryIDsDirect(t, pAll, []int32{pgDirectOIDInt8}, inJSON); !h || !slices.Equal(got, wantNotInIDs) {
		t.Fatalf("200-item != ALL($1): h=%v len(got)=%d len(want)=%d", h, len(got), len(wantNotInIDs))
	}

	// Compute exact expected match/non-match counts for SQL 3VL verification.
	wantInCount, wantNotInCount := int64(len(wantInIDs)), int64(len(wantNotInIDs))

	// query/ file_columnar_agg_jit.go parity (nullable high-cardinality string column).
	aggCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT COUNT(*) FROM events WHERE label IN (` + inListSQL + `)`, wantInCount},
		{`SELECT COUNT(*) FROM events WHERE label NOT IN (` + inListSQL + `)`, wantNotInCount},
		{`SELECT COUNT(*) FROM events WHERE label IN (` + inListSQL + `, NULL)`, wantInCount},
		{`SELECT COUNT(*) FROM events WHERE label NOT IN (` + inListSQL + `, NULL)`, 0},
	}
	for _, tc := range aggCases {
		got := queryIDsOracle(t, sess, tc.sql)
		if len(got) != 1 || got[0] != tc.want {
			t.Fatalf("query %q = %v, want [%d]", tc.sql, got, tc.want)
		}
	}
}

func TestDurableColumnarArrayAndHashProbeWarmZeroAllocs(t *testing.T) {
	ctx := context.Background()
	db, sess := openArrayTestDB(t)
	defer db.Close()
	defer sess.Close()

	if _, err := sess.Exec(ctx, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		tags TEXT[],
		btags TEXT[],
		label TEXT
	) USING columnar`); err != nil {
		t.Fatal(err)
	}
	var vals strings.Builder
	for i := 0; i < 200; i++ {
		if i > 0 {
			vals.WriteByte(',')
		}
		fmt.Fprintf(&vals, "(%d, ARRAY['tag%02d','shared'], ARRAY['bt%03d','shared'], 'long-arena-label-value-%05d')", i, i%20, i%100, i)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO items (id, tags, btags, label) VALUES `+vals.String()); err != nil {
		t.Fatal(err)
	}

	inSQLParts := make([]string, 0, 200)
	inSlice := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		s := fmt.Sprintf("long-arena-label-value-%05d", i)
		inSlice = append(inSlice, s)
		inSQLParts = append(inSQLParts, "'"+s+"'")
	}

	checks := []struct {
		name string
		sql  string
		args []any
	}{
		{"mask_overlap", `SELECT id FROM items WHERE tags && $1::jsonb`, []any{`["tag01","tag02"]`}},
		{"mask_contains", `SELECT id FROM items WHERE tags @> $1`, []any{`["shared","tag01"]`}},
		{"mask_any_eq", `SELECT id FROM items WHERE $1 = ANY(tags)`, []any{"tag03"}},
		{"mask_all_ne", `SELECT id FROM items WHERE $1 != ALL(tags)`, []any{"tag03"}},
		{"bitmap_overlap", `SELECT id FROM items WHERE btags && $1::jsonb`, []any{`["bt003","bt050"]`}},
		{"str_in_200", `SELECT id FROM items WHERE label IN (` + strings.Join(inSQLParts, ",") + `)`, nil},
		{"str_any_200", `SELECT id FROM items WHERE label = ANY($1)`, []any{inSlice}},
	}
	oids := []int32{pgDirectOIDInt8}
	for _, tc := range checks {
		t.Run(tc.name, func(t *testing.T) {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			dst := make([]byte, 0, 16384)
			var handled bool
			for range 4 {
				dst, _, handled, err = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, tc.args, nil)
				if err != nil || !handled {
					t.Fatalf("warmup failed: handled=%v err=%v", handled, err)
				}
			}
			runtime.GC()
			runtime.Gosched()
			allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, tc.args, nil)
				if werr != nil || !h {
					t.Fatalf("run failed: handled=%v err=%v", h, werr)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s: warm allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func setupArrayBenchDB(tb testing.TB, rows, distinctTags int) (*Database, *Session, []string) {
	tb.Helper()
	ctx := context.Background()
	db, sess := openArrayTestDB(tb)
	if _, err := sess.Exec(ctx, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		tags TEXT[],
		label TEXT,
		status TEXT
	) USING columnar`); err != nil {
		tb.Fatal(err)
	}
	const chunk = 64
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO events (id, tags, label, status) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				buf.WriteByte(',')
			}
			fmt.Fprintf(&buf, "(%d, ARRAY['t%03d','t%03d'], 'long-arena-label-value-%05d', 's%d')",
				i, i%distinctTags, (i*7)%distinctTags, i%5000, i%4)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			tb.Fatal(err)
		}
	}
	inSlice := make([]string, 200)
	for i := range 200 {
		inSlice[i] = fmt.Sprintf("long-arena-label-value-%05d", i*11)
	}
	return db, sess, inSlice
}

func benchDirectVsOracle(b *testing.B, rows, distinctTags int, sqlText string, args []any, jit bool) {
	ctx := context.Background()
	db, sess, _ := setupArrayBenchDB(b, rows, distinctTags)
	defer db.Close()
	defer sess.Close()
	p, err := sess.Prepare(ctx, sqlText)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDInt8}
	dst := make([]byte, 0, rows*16+64)
	if jit {
		var h bool
		dst, _, h, err = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, args, nil)
		if err != nil || !h {
			b.Fatalf("warmup jit: handled=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _, h, err = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, args, nil)
			if err != nil || !h {
				b.Fatalf("jit: handled=%v err=%v", h, err)
			}
		}
		return
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r, qerr := sess.Query(ctx, sqlText, args...)
		if qerr != nil {
			b.Fatal(qerr)
		}
		for r.Next() {
			_, _ = r.Cell(0).Int64()
		}
		_ = r.Close()
	}
}

func BenchmarkColumnarArrayOverlapMaskJIT(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE tags && $1::jsonb`, []any{`["t003","t011"]`}, true)
}

func BenchmarkColumnarArrayOverlapMaskQueryScan(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE tags && $1::jsonb`, []any{`["t003","t011"]`}, false)
}

func BenchmarkColumnarArrayOverlapBitmapJIT(b *testing.B) {
	benchDirectVsOracle(b, 8192, 128, `SELECT id FROM events WHERE tags && $1::jsonb`, []any{`["t003","t047","t099"]`}, true)
}

func BenchmarkColumnarArrayOverlapBitmapQueryScan(b *testing.B) {
	benchDirectVsOracle(b, 8192, 128, `SELECT id FROM events WHERE tags && $1::jsonb`, []any{`["t003","t047","t099"]`}, false)
}

func BenchmarkColumnarArrayContainsMaskJIT(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE tags @> $1`, []any{`["t003","t021"]`}, true)
}

func BenchmarkColumnarArrayContainsMaskQueryScan(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE tags @> $1`, []any{`["t003","t021"]`}, false)
}

func BenchmarkColumnarArrayAnyEqMaskJIT(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE $1 = ANY(tags)`, []any{"t007"}, true)
}

func BenchmarkColumnarArrayAnyEqMaskQueryScan(b *testing.B) {
	benchDirectVsOracle(b, 8192, 32, `SELECT id FROM events WHERE $1 = ANY(tags)`, []any{"t007"}, false)
}

func BenchmarkColumnarStrIn200HashProbeJIT(b *testing.B) {
	ctx := context.Background()
	db, sess, inSlice := setupArrayBenchDB(b, 8192, 32)
	defer db.Close()
	defer sess.Close()
	parts := make([]string, len(inSlice))
	for i, s := range inSlice {
		parts[i] = "'" + s + "'"
	}
	sqlText := `SELECT id FROM events WHERE label IN (` + strings.Join(parts, ",") + `)`
	p, err := sess.Prepare(ctx, sqlText)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDInt8}
	dst := make([]byte, 0, 8192*16+64)
	var h bool
	dst, _, h, err = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, nil, nil)
	if err != nil || !h {
		b.Fatalf("warmup: handled=%v err=%v", h, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst, _, h, err = p.WriteDirectPGv3(ctx, dst[:0], oids, nil, nil, nil)
		if err != nil || !h {
			b.Fatalf("jit: handled=%v err=%v", h, err)
		}
	}
}

func BenchmarkColumnarStrIn200HashProbeQueryScan(b *testing.B) {
	ctx := context.Background()
	db, sess, inSlice := setupArrayBenchDB(b, 8192, 32)
	defer db.Close()
	defer sess.Close()
	parts := make([]string, len(inSlice))
	for i, s := range inSlice {
		parts[i] = "'" + s + "'"
	}
	sqlText := `SELECT id FROM events WHERE label IN (` + strings.Join(parts, ",") + `)`
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r, qerr := sess.Query(ctx, sqlText)
		if qerr != nil {
			b.Fatal(qerr)
		}
		for r.Next() {
			_, _ = r.Cell(0).Int64()
		}
		_ = r.Close()
	}
}
