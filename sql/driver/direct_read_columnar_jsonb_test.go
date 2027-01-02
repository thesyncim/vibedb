package driver

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func setupWave16JSONBItemsDB(tb testing.TB, rows int) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wave16_jsonb.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	ddl := `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		status TEXT NOT NULL,
		score DOUBLE PRECISION,
		attrs JSONB
	) USING columnar`
	if _, err := sess.Exec(ctx, ddl); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create items: %v", err)
	}
	if _, err := sess.Exec(ctx, strings.Replace(ddl, "items", "items_ref", 1)); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create items_ref: %v", err)
	}

	statuses := []string{"active", "pending", "archived", "draft"}
	cats := []string{"alpha", "beta", "gamma", "delta_long_prefix_01", "delta_long_prefix_02"}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO items (id, status, score, attrs) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			st := statuses[id%len(statuses)]
			sc := fmt.Sprintf("%.2f", float64(id%200)-50.5)
			if id%17 == 0 {
				sc = "NULL"
			}
			var attrs string
			switch id % 20 {
			case 0:
				// SQL NULL document
				attrs = "NULL"
			case 1:
				// Empty object (all keys missing)
				attrs = `'{}'`
			case 2:
				// Explicit JSON nulls
				attrs = `'{"cat": null, "num": null, "flag": null, "tags": []}'`
			case 3:
				// Mixed types: num is string, flag is string, cat is number
				attrs = fmt.Sprintf(`'{"cat": %d, "num": "not_a_num", "flag": "yes", "tags": ["t1"], "meta": {"tier": "gold", "lvl": 3}}'`, id%5)
			case 4:
				// Fractional & negative numbers + nested object + long prefix keys
				attrs = fmt.Sprintf(`'{"cat": "%s", "num": -12.5, "flag": true, "tags": ["alpha", "beta"], "meta": {"tier": "silver", "lvl": 1}, "k17_extra": "extra_%d"}'`, cats[id%len(cats)], id%3)
			case 5:
				// Integer 1 vs 1.0 parity
				attrs = `'{"cat": "alpha", "num": 1.0, "flag": false, "tags": ["beta"], "meta": {"tier": "gold"}}'`
			case 6:
				// 17+ extra keys to exercise unshredded fallback keys (> maxJSONBShredKeys=16)
				attrs = fmt.Sprintf(`'{"cat": "%s", "num": %d, "flag": %t, "tags": ["alpha"], "f01": 1, "f02": 2, "f03": 3, "f04": 4, "f05": 5, "f06": 6, "f07": 7, "f08": 8, "f09": 9, "f10": 10, "f11": 11, "f12": 12, "f13": 13, "f14": 14, "f15": 15, "f16": 16, "f17_rare": "rare_hit", "f18_rare": %d, "f19_rare": true}'`,
					cats[id%len(cats)], id%100, id%2 == 0, id%7)
			default:
				tag := "alpha"
				if id%3 == 0 {
					tag = "gamma"
				}
				num := fmt.Sprintf("%d", (id*7)%100-20)
				if id%6 == 0 {
					num = fmt.Sprintf("%.2f", float64(id%100)*0.25-5.5)
				}
				attrs = fmt.Sprintf(`'{"cat": "%s", "num": %s, "flag": %t, "tags": ["%s", "common"], "f01": 1, "f02": 2, "f03": 3, "f04": 4, "f05": 5, "f06": 6, "f07": 7, "f08": 8, "f09": 9, "f10": 10, "f11": 11, "f12": 12, "f13": 13, "f14": 14, "f15": 15, "f16": 16}'`,
					cats[id%len(cats)], num, id%2 == 0, tag)
			}
			fmt.Fprintf(&buf, "(%d, '%s', %s, %s)", id, st, sc, attrs)
		}
		ins := buf.String()
		if _, err := sess.Exec(ctx, ins); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items %d..%d: %v", start, end, err)
		}
		refIns := strings.Replace(ins, "INTO items ", "INTO items_ref ", 1)
		if _, err := sess.Exec(ctx, refIns); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items_ref %d..%d: %v", start, end, err)
		}
	}
	return db, sess
}

func setupWave16EventsTopKDB(tb testing.TB, rows int) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wave16_events.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	ddl := `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		entity_id UUID,
		created_at TIMESTAMPTZ,
		status TEXT NOT NULL,
		score DOUBLE PRECISION
	) USING columnar`
	if _, err := sess.Exec(ctx, ddl); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create events: %v", err)
	}
	if _, err := sess.Exec(ctx, strings.Replace(ddl, "events", "events_ref", 1)); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create events_ref: %v", err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO events (id, entity_id, created_at, status, score) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			// Share high-64-bit UUID prefixes to exercise uuidLo tie-breaking.
			hi := (id / 8) % 16
			lo := uint64(id) * 2654435761
			uuidStr := fmt.Sprintf("'%08x-0000-0000-0000-%012x'", hi, lo&0xffffffffffff)
			if id%13 == 0 {
				uuidStr = "NULL"
			}
			// Duplicate timestamps to exercise secondary tie-breaker (", id DESC").
			sec := (id / 4) % 3600
			tsStr := fmt.Sprintf("'2024-06-15T%02d:%02d:%02d.000000Z'", sec/3600, (sec%3600)/60, sec%60)
			if id%11 == 0 {
				tsStr = "NULL"
			}
			st := "ok"
			if id%3 == 0 {
				st = "warn"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, '%s', %.2f)", id, uuidStr, tsStr, st, float64(id)*0.5)
		}
		ins := buf.String()
		if _, err := sess.Exec(ctx, ins); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events %d..%d: %v", start, end, err)
		}
		refIns := strings.Replace(ins, "INTO events ", "INTO events_ref ", 1)
		if _, err := sess.Exec(ctx, refIns); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events_ref %d..%d: %v", start, end, err)
		}
	}
	return db, sess
}

func assertZeroAllocsDirect(t *testing.T, p *Prepared, oids []int32, fmts []int16, args []any, name string) {
	t.Helper()
	ctx := context.Background()
	buf := make([]byte, 0, 8192)
	eval := func() {
		var h bool
		var err error
		buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
		if err != nil || !h {
			t.Fatalf("%s alloc: h=%v err=%v", name, h, err)
		}
	}
	var allocs float64
	for range 3 {
		runtime.GC()
		runtime.Gosched()
		allocs = testing.AllocsPerRun(20, eval)
		if allocs == 0 {
			break
		}
	}
	if allocs != 0 {
		t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
	}
}

func assertWave16Parity(t *testing.T, sess *Session, tbl, refTbl, sql string, oids []int32, fmts []int16, args []any, checkZeroAlloc bool) *Prepared {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%q): %v", sql, err)
	}
	refSQL := strings.ReplaceAll(sql, "FROM "+tbl, "FROM "+refTbl)
	want, wantRows := encodeQueryWave14Ref(t, sess, refSQL, oids, fmts, args...)
	got, gotRows, handled, werr := p.WriteDirectPGv3(ctx, nil, oids, fmts, args, nil)
	if werr != nil || !handled {
		p.Close()
		t.Errorf("%q: handled=%v err=%v", sql, handled, werr)
		return nil
	}
	if gotRows != wantRows || !bytes.Equal(got, want) {
		p.Close()
		t.Errorf("%q mismatch: got %d rows (%x), want %d rows (%x)", sql, gotRows, got, wantRows, want)
		return nil
	}
	if checkZeroAlloc {
		assertZeroAllocsDirect(t, p, oids, fmts, args, sql)
	}
	return p
}

func TestDurableColumnarJSONBParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWave16JSONBItemsDB(t, 600)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	txtFmt := []int16{0}
	binFmt := []int16{1}

	aggCases := []struct {
		sql  string
		args []any
	}{
		// Family 1: attrs->>'k' (=, !=, <, <=, >, >=, IN, LIKE, ILIKE, IS NULL, IS NOT NULL)
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' = 'alpha'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' != 'alpha'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' < 'gamma'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' >= 'delta_long_prefix_01'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' IN ('alpha', 'beta')`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' LIKE 'delta%'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' ILIKE 'ALPHA'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' = $1`, []any{"beta"}},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' IS NULL`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' IS NOT NULL`, nil},
		// Unshredded fallback key (> 16 hot keys)
		{`SELECT COUNT(*) FROM items WHERE attrs->>'f17_rare' = 'rare_hit'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'f17_rare' LIKE 'rare%'`, nil},
		// Mixed-type ->> comparison (number converted to unquoted text)
		{`SELECT COUNT(*) FROM items WHERE attrs->>'cat' = '3'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs->>'num' = '-12.5'`, nil},
		// Family 2: attrs @> '...' (flat multi-key, type distinction, 1==1.0, array, nested, empty, param)
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"num": 1}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"num": 1.0}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"num": -12.5}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "1"}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": null}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"tags": ["alpha"]}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"meta": {"tier": "gold"}}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE NOT (attrs @> '{"flag": true}')`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> $1`, []any{`{"cat": "alpha"}`}},
		// Unshredded fallback containment
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"f17_rare": "rare_hit"}'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs @> '{"f19_rare": true}'`, nil},
		// Family 3: attrs ? 'k' and NOT (attrs ? 'k') OR attrs IS NULL (+ ?|, ?&, param)
		{`SELECT COUNT(*) FROM items WHERE attrs ? 'cat'`, nil},
		{`SELECT COUNT(*) FROM items WHERE NOT (attrs ? 'cat') OR attrs IS NULL`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs ? 'f17_rare'`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs ?| ARRAY['meta', 'f17_rare']`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs ?& ARRAY['cat', 'flag']`, nil},
		{`SELECT COUNT(*) FROM items WHERE attrs ? 'meta'`, nil},
		// Family 4: CASE WHEN jsonb_typeof(attrs->'k') = 'number'|'boolean' THEN ...
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END > 10`, nil},
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END < -5.5`, nil},
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END = $1`, []any{float64(1)}},
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'flag') = 'boolean' THEN (attrs->>'flag')::boolean END = true`, nil},
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'flag') = 'boolean' THEN (attrs->>'flag')::boolean END = false`, nil},
		{`SELECT COUNT(*) FROM items WHERE jsonb_typeof(attrs->'num') = 'number'`, nil},
		{`SELECT COUNT(*) FROM items WHERE jsonb_typeof(attrs->'num') != 'number'`, nil},
		{`SELECT COUNT(*) FROM items WHERE jsonb_typeof(attrs->'cat') IS NULL`, nil},
		{`SELECT COUNT(*) FROM items WHERE jsonb_typeof(attrs->'cat') IS NOT NULL`, nil},
		{`SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'f18_rare') = 'number' THEN (attrs->>'f18_rare')::numeric END >= 3`, nil},
		// Combined predicates
		{`SELECT COUNT(*) FROM items WHERE attrs ? 'num' AND attrs @> '{"flag": true}' AND CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END >= 0`, nil},
	}
	for _, tc := range aggCases {
		if p := assertWave16Parity(t, sess, "items", "items_ref", tc.sql, []int32{i8}, binFmt, tc.args, true); p != nil {
			p.Close()
		}
	}

	// Family 5: ORDER BY attrs->>'k' and ORDER BY (attrs->>'k')::numeric
	topKCases := []struct {
		sql  string
		oids []int32
		fmts []int16
	}{
		{`SELECT id, score FROM items ORDER BY attrs->>'cat' ASC, id DESC LIMIT 20`, []int32{i8, f8}, txtFmt},
		{`SELECT id, score FROM items ORDER BY attrs->>'cat' DESC, id ASC LIMIT 20`, []int32{i8, f8}, txtFmt},
		{`SELECT id, score FROM items ORDER BY attrs->>'cat' ASC NULLS FIRST, id ASC LIMIT 20`, []int32{i8, f8}, txtFmt},
		{`SELECT id, score FROM items ORDER BY attrs->>'cat' DESC NULLS LAST, id DESC LIMIT 20`, []int32{i8, f8}, txtFmt},
		{`SELECT id, score FROM items WHERE attrs @> '{"flag": true}' ORDER BY attrs->>'cat' ASC, id DESC LIMIT 15`, []int32{i8, f8}, binFmt},
	}
	for _, tc := range topKCases {
		if p := assertWave16Parity(t, sess, "items", "items_ref", tc.sql, tc.oids, tc.fmts, nil, true); p != nil {
			p.Close()
		}
	}

	// ORDER BY (attrs->>'num')::numeric on a clean numeric/null JSONB column.
	t.Run("NumericOrderBy", func(t *testing.T) {
		if _, err := sess.Exec(ctx, `CREATE TABLE num_items (id BIGINT PRIMARY KEY, attrs JSONB) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `CREATE TABLE num_items_ref (id BIGINT PRIMARY KEY, attrs JSONB) USING columnar`); err != nil {
			t.Fatal(err)
		}
		var b bytes.Buffer
		b.WriteString(`INSERT INTO num_items (id, attrs) VALUES `)
		for id := 1; id <= 200; id++ {
			if id > 1 {
				b.WriteByte(',')
			}
			var a string
			switch {
			case id%15 == 0:
				a = "NULL"
			case id%10 == 0:
				a = `'{}'`
			case id%9 == 0:
				a = `'{"num": null}'`
			case id%5 == 0:
				a = fmt.Sprintf(`'{"num": "%.2f"}'`, float64(id)*-0.75)
			default:
				a = fmt.Sprintf(`'{"num": %.2f}'`, float64((id*37)%100)-40.25)
			}
			fmt.Fprintf(&b, "(%d, %s)", id, a)
		}
		ins := b.String()
		if _, err := sess.Exec(ctx, ins); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, strings.Replace(ins, "INTO num_items ", "INTO num_items_ref ", 1)); err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{
			`SELECT id FROM num_items ORDER BY (attrs->>'num')::numeric DESC, id ASC LIMIT 20`,
			`SELECT id FROM num_items ORDER BY (attrs->>'num')::numeric ASC, id DESC LIMIT 20`,
			`SELECT id FROM num_items ORDER BY (attrs->>'num')::numeric ASC NULLS FIRST, id ASC LIMIT 20`,
			`SELECT id FROM num_items ORDER BY (attrs->>'num')::numeric DESC NULLS LAST, id DESC LIMIT 20`,
		} {
			if p := assertWave16Parity(t, sess, "num_items", "num_items_ref", q, []int32{i8}, binFmt, nil, true); p != nil {
				p.Close()
			}
		}
	})

	// High-precision > 2^53 numeric fallback parity (must never lose precision in float64).
	t.Run("HighPrecisionFallback", func(t *testing.T) {
		if _, err := sess.Exec(ctx, `CREATE TABLE big_items (id BIGINT PRIMARY KEY, attrs JSONB) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `CREATE TABLE big_items_ref (id BIGINT PRIMARY KEY, attrs JSONB) USING columnar`); err != nil {
			t.Fatal(err)
		}
		ins := `INSERT INTO big_items (id, attrs) VALUES
			(1, '{"n": 9007199254740992}'),
			(2, '{"n": 9007199254740993}'),
			(3, '{"n": 9007199254740994}')`
		if _, err := sess.Exec(ctx, ins); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, strings.Replace(ins, "INTO big_items ", "INTO big_items_ref ", 1)); err != nil {
			t.Fatal(err)
		}
		p := assertWave16Parity(t, sess, "big_items", "big_items_ref",
			`SELECT COUNT(*) FROM big_items WHERE attrs @> '{"n": 9007199254740993}'`, []int32{i8}, binFmt, nil, true)
		p.Close()
	})

	// Live DML invalidation test.
	t.Run("DMLInvalidation", func(t *testing.T) {
		q := `SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`
		p := assertWave16Parity(t, sess, "items", "items_ref", q, []int32{i8}, binFmt, nil, false)
		defer p.Close()
		for _, mut := range []string{
			`INSERT INTO items (id, status, score, attrs) VALUES (99999, 'active', 1.0, '{"cat": "alpha", "flag": true}')`,
			`INSERT INTO items_ref (id, status, score, attrs) VALUES (99999, 'active', 1.0, '{"cat": "alpha", "flag": true}')`,
			`DELETE FROM items WHERE id = 24`,
			`DELETE FROM items_ref WHERE id = 24`,
		} {
			if _, err := sess.Exec(ctx, mut); err != nil {
				t.Fatal(err)
			}
		}
		want, wantRows := encodeQueryWave14Ref(t, sess, strings.ReplaceAll(q, "FROM items", "FROM items_ref"), []int32{i8}, binFmt)
		got, gotRows, h, err := p.WriteDirectPGv3(ctx, nil, []int32{i8}, binFmt, nil, nil)
		if err != nil || !h || gotRows != wantRows || !bytes.Equal(got, want) {
			t.Fatalf("post-DML mismatch: h=%v rows=%d/%d err=%v", h, gotRows, wantRows, err)
		}
	})
}

func TestDurableColumnarTemporalUUIDTopKParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWave16EventsTopKDB(t, 800)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	tstz := pgDirectOIDTimestamptz
	uuidOID := pgDirectOIDUUID
	txtFmt := []int16{0}

	cases := []struct {
		sql  string
		oids []int32
	}{
		{`SELECT id, created_at FROM events ORDER BY created_at DESC, id DESC LIMIT 20`, []int32{i8, tstz}},
		{`SELECT id, created_at FROM events ORDER BY created_at ASC, id DESC LIMIT 20`, []int32{i8, tstz}},
		{`SELECT id, created_at FROM events ORDER BY created_at DESC NULLS LAST, id DESC LIMIT 20`, []int32{i8, tstz}},
		{`SELECT id, created_at FROM events ORDER BY created_at ASC NULLS FIRST, id ASC LIMIT 20`, []int32{i8, tstz}},
		{`SELECT id, created_at FROM events WHERE created_at >= '2024-06-15T00:01:00Z' ORDER BY created_at DESC, id DESC LIMIT 15`, []int32{i8, tstz}},
		{`SELECT id, entity_id FROM events ORDER BY entity_id ASC LIMIT 20`, []int32{i8, uuidOID}},
		{`SELECT id, entity_id FROM events ORDER BY entity_id DESC, id ASC LIMIT 20`, []int32{i8, uuidOID}},
		{`SELECT id, entity_id FROM events ORDER BY entity_id ASC NULLS FIRST, id DESC LIMIT 20`, []int32{i8, uuidOID}},
		{`SELECT id, entity_id FROM events ORDER BY entity_id DESC NULLS LAST, id ASC LIMIT 20`, []int32{i8, uuidOID}},
		{`SELECT id, entity_id FROM events WHERE entity_id >= '00000008-0000-0000-0000-000000000000' ORDER BY entity_id ASC LIMIT 15`, []int32{i8, uuidOID}},
	}
	for _, tc := range cases {
		p := assertWave16Parity(t, sess, "events", "events_ref", tc.sql, tc.oids, txtFmt, nil, true)
		if p == nil {
			continue
		}
		sc := p.statement.directColScan
		if sc == nil || sc.topK == nil || sc.whereProg.active() {
			p.Close()
			t.Errorf("%q did not route to DynamicTopKExecutor (sc=%v)", tc.sql, sc)
			continue
		}
		p.Close()
	}

	// Verify live DML invalidation on temporal/UUID Top-K.
	q := `SELECT id, entity_id FROM events ORDER BY entity_id ASC LIMIT 10`
	p := assertWave16Parity(t, sess, "events", "events_ref", q, []int32{i8, uuidOID}, txtFmt, nil, false)
	defer p.Close()
	for _, mut := range []string{
		`INSERT INTO events (id, entity_id, created_at, status, score) VALUES (99999, '00000000-0000-0000-0000-000000000001', '2024-06-15T00:00:00Z', 'ok', 1.0)`,
		`INSERT INTO events_ref (id, entity_id, created_at, status, score) VALUES (99999, '00000000-0000-0000-0000-000000000001', '2024-06-15T00:00:00Z', 'ok', 1.0)`,
	} {
		if _, err := sess.Exec(ctx, mut); err != nil {
			t.Fatal(err)
		}
	}
	want, wantRows := encodeQueryWave14Ref(t, sess, strings.ReplaceAll(q, "FROM events", "FROM events_ref"), []int32{i8, uuidOID}, txtFmt)
	got, gotRows, h, err := p.WriteDirectPGv3(ctx, nil, []int32{i8, uuidOID}, txtFmt, nil, nil)
	if err != nil || !h || gotRows != wantRows || !bytes.Equal(got, want) {
		t.Fatalf("post-DML uuid topk mismatch: h=%v rows=%d/%d err=%v", h, gotRows, wantRows, err)
	}
}

func BenchmarkDurableColumnarWave16(b *testing.B) {
	ctx := b.Context()
	dbJ, sessJ := setupWave16JSONBItemsDB(b, 20_000)
	defer dbJ.Close()
	defer sessJ.Close()

	dbE, sessE := setupWave16EventsTopKDB(b, 20_000)
	defer dbE.Close()
	defer sessE.Close()
	pinnedMicros := int64(1718452800_500000)
	sessE.SetClock(query.Clock{Transaction: pinnedMicros, Statement: pinnedMicros})

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	tstz := pgDirectOIDTimestamptz
	uuidOID := pgDirectOIDUUID
	txtFmt := []int16{0}
	binFmt := []int16{1}

	run := func(name string, sess *Session, sql string, oids []int32, fmts []int16) {
		p, err := sess.Prepare(ctx, sql)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		work := make([]byte, 0, 4096)
		b.Run(name+"/WriteDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryWave14Ref(b, sess, sql, oids, fmts)
			}
		})
	}

	run("JSONB_TextEq_Count", sessJ, `SELECT COUNT(*) FROM items WHERE attrs->>'cat' = 'alpha'`, []int32{i8}, binFmt)
	run("JSONB_Contains_Flat_Count", sessJ, `SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`, []int32{i8}, binFmt)
	run("JSONB_Contains_Array_Count", sessJ, `SELECT COUNT(*) FROM items WHERE attrs @> '{"tags": ["alpha"]}'`, []int32{i8}, binFmt)
	run("JSONB_HasKey_Count", sessJ, `SELECT COUNT(*) FROM items WHERE attrs ? 'meta'`, []int32{i8}, binFmt)
	run("JSONB_CaseTypeOf_Num_Count", sessJ, `SELECT COUNT(*) FROM items WHERE CASE WHEN jsonb_typeof(attrs->'num') = 'number' THEN (attrs->>'num')::numeric END > 10`, []int32{i8}, binFmt)
	run("JSONB_OrderBy_Text_Top20", sessJ, `SELECT id, score FROM items ORDER BY attrs->>'cat' ASC, id DESC LIMIT 20`, []int32{i8, f8}, binFmt)
	run("TopK_CreatedAtDesc_IdDesc", sessE, `SELECT id, created_at FROM events ORDER BY created_at DESC, id DESC LIMIT 20`, []int32{i8, tstz}, txtFmt)
	run("TopK_EntityIDAsc", sessE, `SELECT id, entity_id FROM events ORDER BY entity_id ASC LIMIT 20`, []int32{i8, uuidOID}, txtFmt)
}

func TestWave17PlainScanJSONBParityAndAllocs(t *testing.T) {
	ctx := context.Background()
	db, sess := setupWave16JSONBItemsDB(t, 500)
	defer db.Close()
	defer sess.Close()

	i8 := pgDirectOIDInt8
	binFmt := []int16{1}
	queries := []struct {
		name string
		sql  string
	}{
		{"contains_flat", `SELECT id FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`},
		{"contains_nested", `SELECT id FROM items WHERE attrs @> '{"meta": {"tier": "gold"}}'`},
		{"contains_array", `SELECT id FROM items WHERE attrs @> '{"tags": ["alpha"]}'`},
		{"exists_key", `SELECT id FROM items WHERE attrs ? 'meta'`},
		{"exists_rare", `SELECT id FROM items WHERE attrs ? 'f17_rare'`},
		{"text_eq", `SELECT id FROM items WHERE attrs->>'cat' = 'alpha'`},
		{"is_not_null", `SELECT id FROM items WHERE attrs IS NOT NULL AND attrs ? 'cat'`},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("prepare %s: %v", tc.sql, err)
			}
			defer p.Close()

			refSQL := strings.Replace(tc.sql, "FROM items", "FROM items_ref", 1)
			want, wantRows := encodeQueryWave14Ref(t, sess, refSQL, []int32{i8}, binFmt)
			buf := make([]byte, 0, max(4096, len(want)+64))
			got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], []int32{i8}, binFmt, nil, nil)
			if err != nil || !handled {
				t.Fatalf("WriteDirectPGv3(%s): handled=%v err=%v", tc.sql, handled, err)
			}
			if gotRows != wantRows || !bytes.Equal(got, want) {
				t.Fatalf("parity mismatch(%s): rows=%d/%d bytesMatch=%v", tc.sql, gotRows, wantRows, bytes.Equal(got, want))
			}

			buf = got[:0]
			runtime.GC()
			runtime.Gosched()
			allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], []int32{i8}, binFmt, nil, nil)
				if werr != nil || !h {
					t.Fatalf("warm exec: h=%v err=%v", h, werr)
				}
			})
			if allocs != 0 {
				t.Fatalf("warm allocs(%s) = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func TestJSONBBytesAllASCIIFast(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"", true},
		{"a", true},
		{"hello", true},
		{"1234567", true},
		{"12345678", true},
		{"1234567890abcdef", true},
		{"1234567890abcdefX", true},
		{"\x7f", true},
		{"\x80", false},
		{"1234567\x80", false},
		{"\x801234567", false},
		{"12345678\xff90abcdef", false},
		{"ascii prefix café", false},
		{"0123456789abcdef\x80", false},
	}
	for _, tc := range cases {
		if got := bytesAllASCIIFast([]byte(tc.in)); got != tc.want {
			t.Errorf("bytesAllASCIIFast(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func BenchmarkJSONBShredAndContainsShapes(b *testing.B) {
	ctx := b.Context()
	dbJ, sessJ := setupWave16JSONBItemsDB(b, 20_000)
	defer dbJ.Close()
	defer sessJ.Close()

	// Shred / ensureJSONB benchmark (rebuilding fresh directJSONBCol each iter).
	b.Run("EnsureJSONB_And_Shred_20k", func(b *testing.B) {
		p, err := sessJ.Prepare(ctx, `SELECT COUNT(*) FROM items WHERE attrs ? 'cat'`)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		work := make([]byte, 0, 128)
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], []int32{pgDirectOIDInt8}, []int16{1}, nil, nil); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		sc := p.statement.directColScan
		var srcCol *directColumnarCol
		for _, c := range sc.cache.cols {
			if c != nil && c.jsonb != nil {
				srcCol = c
				break
			}
		}
		if srcCol == nil {
			b.Fatal("JSONB column not found in cache")
		}
		rows := sc.cache.rows
		col := &directColumnarCol{
			typ:      srcCol.typ,
			arena:    srcCol.arena,
			byteOff:  srcCol.byteOff,
			byteLen:  srcCol.byteLen,
			hasNulls: srcCol.hasNulls,
			nulls:    srcCol.nulls,
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			col.jsonb = nil
			col.jsonbOnce = sync.Once{}
			if _, ok := col.ensureJSONB(rows); !ok {
				b.Fatal("ensureJSONB failed")
			}
		}
	})

	b.Run("BytesAllASCIIFast_32B", func(b *testing.B) {
		src := []byte("delta_long_prefix_01_extra_bytes")
		b.ReportAllocs()
		for range b.N {
			if !bytesAllASCIIFast(src) {
				b.Fatal("unexpected non-ascii")
			}
		}
	})

	// Compare @> shapes: single bool, single num, single str, flat multi-key.
	i8 := pgDirectOIDInt8
	binFmt := []int16{1}
	shapes := []struct {
		name string
		sql  string
	}{
		{"Contains_SingleBool", `SELECT COUNT(*) FROM items WHERE attrs @> '{"flag": true}'`},
		{"Contains_SingleNum", `SELECT COUNT(*) FROM items WHERE attrs @> '{"num": 1}'`},
		{"Contains_SingleStr", `SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "alpha"}'`},
		{"Contains_Flat2Key", `SELECT COUNT(*) FROM items WHERE attrs @> '{"cat": "alpha", "flag": true}'`},
	}
	for _, sc := range shapes {
		p, err := sessJ.Prepare(ctx, sc.sql)
		if err != nil {
			b.Fatal(err)
		}
		work := make([]byte, 0, 128)
		b.Run(sc.name, func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], []int32{i8}, binFmt, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], []int32{i8}, binFmt, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		p.Close()
	}
}
