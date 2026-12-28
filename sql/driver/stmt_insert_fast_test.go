package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestExecSimpleInsertTemplateCacheParityAndInvalidation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "items.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	c := rawConn.(*conn)
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	execMust := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	execMust(`CREATE TABLE items (
		id INT PRIMARY KEY,
		grp INT NOT NULL,
		val INT NOT NULL,
		body TEXT NOT NULL,
		tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
	)`)
	execMust(`CREATE INDEX items_grp_idx ON items (grp)`)
	execMust(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`)

	// First insert misses and caches the template (a single table-init
	// layoutEpoch bump may occur on the first write); subsequent steady-state
	// inserts must all hit.
	for i := 1; i <= 10; i++ {
		q := fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'consensus raft node %d')`, i, i%2, i*10, i)
		res, err := c.ExecContext(ctx, q, nil)
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("insert %d rows affected = %d, err = %v", i, n, err)
		}
	}
	baseMisses := c.simpleInserts.misses
	baseHits := c.simpleInserts.hits
	if baseMisses == 0 || baseMisses > 2 || baseHits < 8 || baseHits+baseMisses != 10 {
		t.Fatalf("cache stats = (hits=%d, misses=%d), want hits>=8 misses in [1,2]", baseHits, baseMisses)
	}

	// Duplicate PK must still fail cleanly on a cache hit.
	if _, err := c.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (1, 0, 99, 'duplicate key')`, nil); err == nil {
		t.Fatal("expected duplicate primary key error")
	} else if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey, got %v", err)
	}
	if c.simpleInserts.hits != baseHits+1 {
		t.Fatalf("expected cache hit on duplicate pk insert, hits=%d, want %d", c.simpleInserts.hits, baseHits+1)
	}

	// Verify secondary index and generated tsvector queries reflect cached inserts.
	queryInt := func(q string) int64 {
		t.Helper()
		ps, err := c.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer ps.Close()
		rows, err := ps.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rows.Close()
		var dst [1]sqldriver.Value
		if err := rows.Next(dst[:]); err != nil {
			t.Fatalf("next %q: %v", q, err)
		}
		switch v := dst[0].(type) {
		case int64:
			return v
		case int:
			return int64(v)
		default:
			t.Fatalf("unexpected value type %T (%v) for %q", dst[0], dst[0], q)
			return 0
		}
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE grp = 1`); got != 5 {
		t.Fatalf("grp=1 count = %d, want 5", got)
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus')`); got != 10 {
		t.Fatalf("tsv count = %d, want 10", got)
	}

	// DDL bumps layoutEpoch and must invalidate the cached template in place.
	execMust(`CREATE INDEX items_val_idx ON items (val)`)
	if _, err := c.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (11, 0, 110, 'after ddl')`, nil); err != nil {
		t.Fatalf("insert after ddl: %v", err)
	}
	if c.simpleInserts.misses != baseMisses+1 {
		t.Fatalf("expected cache invalidation after DDL, misses=%d, want %d", c.simpleInserts.misses, baseMisses+1)
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE val = 110`); got != 1 {
		t.Fatalf("val=110 count = %d, want 1", got)
	}

	// Release clears all cached statements cleanly.
	c.simpleInserts.release()
	for i := range c.simpleInserts.entries {
		if c.simpleInserts.entries[i].stmt != nil {
			t.Fatalf("entry %d not released", i)
		}
	}
}

func TestExecSimpleInsertTemplateJSONLiteralCoercion(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "json_literal.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	c := rawConn.(*conn)
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	execMust := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	queryRow := func(q string, dst []sqldriver.Value) {
		t.Helper()
		ps, err := c.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer ps.Close()
		rs, err := ps.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rs.Close()
		if err := rs.Next(dst); err != nil {
			t.Fatalf("next %q: %v", q, err)
		}
	}

	execMust(`CREATE TABLE required (id BIGINT PRIMARY KEY, payload JSONB NOT NULL, doc JSON NOT NULL)`)
	if _, err := c.ExecContext(ctx, `INSERT INTO required (id, payload, doc) VALUES (1, 'null', 'null')`, nil); err == nil {
		t.Fatal("JSON null literal passed NOT NULL constraint")
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO required (id, payload, doc) VALUES (1, 'null', '{}')`, nil); err == nil {
		t.Fatal("JSONB null literal passed NOT NULL constraint")
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO required (id, payload, doc) VALUES (1, '{}', 'null')`, nil); err == nil {
		t.Fatal("JSON null literal passed NOT NULL constraint")
	}
	if c.simpleInserts.hits != 0 || c.simpleInserts.misses != 0 {
		t.Fatalf("JSON literal inserts should bypass template cache, got hits=%d misses=%d",
			c.simpleInserts.hits, c.simpleInserts.misses)
	}

	execMust(`CREATE TABLE docs (id BIGINT PRIMARY KEY, label TEXT, payload JSONB, doc JSON)`)
	execMust(`INSERT INTO docs (id, label, payload, doc) VALUES (1, 'null', 'null', 'null')`)
	execMust(`INSERT INTO docs (id, label, payload, doc) VALUES (2, 'obj', '{"a":1}', '[1,2]')`)
	execMust(`INSERT INTO docs (id, label, payload, doc) VALUES (3, 'str', '"hello"', '"world"')`)

	// Bound string "null" must stay a JSON string, not coerce to SQL/JSON NULL.
	ps, err := c.PrepareContext(ctx, `INSERT INTO docs (id, label, payload, doc) VALUES (?, ?, ?, ?)`)
	if err != nil {
		t.Fatalf("prepare bound insert: %v", err)
	}
	_, err = ps.(*stmt).ExecContext(ctx, []sqldriver.NamedValue{
		{Ordinal: 1, Value: int64(4)},
		{Ordinal: 2, Value: "bound"},
		{Ordinal: 3, Value: "null"},
		{Ordinal: 4, Value: "null"},
	})
	_ = ps.Close()
	if err != nil {
		t.Fatalf("bound insert: %v", err)
	}

	valString := func(v sqldriver.Value) (string, bool) {
		switch x := v.(type) {
		case nil:
			return "", false
		case []byte:
			return string(x), true
		case string:
			return x, true
		default:
			t.Fatalf("unexpected column value type %T (%#v)", v, v)
			return "", false
		}
	}
	assertRow := func(q string, wantLabel string, wantPayloadOK bool, wantPayload string, wantDocOK bool, wantDoc string) {
		t.Helper()
		var row [3]sqldriver.Value
		queryRow(q, row[:])
		label, labelOK := valString(row[0])
		payload, payloadOK := valString(row[1])
		doc, docOK := valString(row[2])
		if !labelOK || label != wantLabel ||
			payloadOK != wantPayloadOK || payload != wantPayload ||
			docOK != wantDocOK || doc != wantDoc {
			t.Fatalf("%s got (label=%q/%v, payload=%q/%v, doc=%q/%v), want (%q/true, %q/%v, %q/%v)",
				q, label, labelOK, payload, payloadOK, doc, docOK,
				wantLabel, wantPayload, wantPayloadOK, wantDoc, wantDocOK)
		}
	}

	assertRow(`SELECT label, payload, doc FROM docs WHERE id = 1`, "null", false, "", false, "")
	assertRow(`SELECT label, payload, doc FROM docs WHERE id = 2`, "obj", true, `{"a":1}`, true, `[1,2]`)
	assertRow(`SELECT label, payload, doc FROM docs WHERE id = 3`, "str", true, `"hello"`, true, `"world"`)
	assertRow(`SELECT label, payload, doc FROM docs WHERE id = 4`, "bound", true, `null`, true, `null`)

	// Non-JSON text literal 'null' on a plain table inserts literal "null"
	// (row 1 materializes the table via the template cache; subsequent rows
	// take the direct fast path cleanly once the table is materialized).
	execMust(`CREATE TABLE notes (id BIGINT PRIMARY KEY, label TEXT)`)
	execMust(`INSERT INTO notes (id, label) VALUES (1, 'null')`)
	execMust(`INSERT INTO notes (id, label) VALUES (2, 'null')`)
	execMust(`INSERT INTO notes (id, label) VALUES (3, 'null')`)
	for _, id := range []int{1, 2, 3} {
		var note [1]sqldriver.Value
		queryRow(fmt.Sprintf(`SELECT label FROM notes WHERE id = %d`, id), note[:])
		if got, ok := valString(note[0]); !ok || got != "null" {
			t.Fatalf("notes id=%d label = %#v, want \"null\"", id, note[0])
		}
	}
	if c.simpleInserts.misses < 1 {
		t.Fatalf("expected non-JSON text 'null' materializing insert to populate template cache, got hits=%d misses=%d",
			c.simpleInserts.hits, c.simpleInserts.misses)
	}
}

func TestParseSimpleInsertLiteralAndZeroAllocs(t *testing.T) {
	var spec simpleInsertSpec
	const q = `INSERT INTO items (id, grp, val, body) VALUES (10001, 42, -7, 'distributed consensus raft')`
	if !parseSimpleInsertLiteral(q, &spec) {
		t.Fatalf("expected parse success for %q", q)
	}
	if spec.table != "items" || spec.nCols != 4 {
		t.Fatalf("unexpected header: table=%q nCols=%d", spec.table, spec.nCols)
	}
	if spec.cols[0] != "id" || spec.cols[1] != "grp" || spec.cols[2] != "val" || spec.cols[3] != "body" {
		t.Fatalf("unexpected cols: %v", spec.cols[:spec.nCols])
	}
	if spec.values[0].kind != simpleInsertLitInt || spec.values[0].i64 != 10001 ||
		spec.values[1].kind != simpleInsertLitInt || spec.values[1].i64 != 42 ||
		spec.values[2].kind != simpleInsertLitInt || spec.values[2].i64 != -7 ||
		spec.values[3].kind != simpleInsertLitText || spec.values[3].text != "distributed consensus raft" {
		t.Fatalf("unexpected values: %+v", spec.values[:spec.nCols])
	}

	// Trailing whitespace + semicolon accepted.
	if !parseSimpleInsertLiteral("  insert into t (a) values (1) ;  ", &spec) {
		t.Fatal("expected lowercase with semicolon to parse")
	}

	// Reject anything outside the narrow literal contract.
	for _, reject := range []string{
		`INSERT INTO s.t (a) VALUES (1)`,
		`INSERT INTO t (a) VALUES ($1)`,
		`INSERT INTO t (a) VALUES (NULL)`,
		`INSERT INTO t (a) VALUES (1), (2)`,
		`INSERT INTO t (a) VALUES (1) RETURNING a`,
		`INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING`,
		`INSERT INTO t (a) VALUES ('it''s')`,
		`INSERT INTO t (a) VALUES ('bad\esc')`,
		`INSERT INTO t (a) VALUES (1.5)`,
		`INSERT INTO t (a) VALUES (1e3)`,
		`INSERT INTO t (a, b) VALUES (1)`,
		`INSERT INTO t (a) VALUES (1, 2)`,
		`UPDATE t SET a = 1`,
	} {
		if parseSimpleInsertLiteral(reject, &spec) {
			t.Errorf("expected reject for %q", reject)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		if !parseSimpleInsertLiteral(q, &spec) {
			t.Fatal("parse failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("parseSimpleInsertLiteral allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestSimpleInsertDirectGenAndNoKeyMap(t *testing.T) {
	// Parser checks for generated to_tsvector expression.
	for _, okCase := range []string{
		`to_tsvector('english', body)`,
		`  TO_TSVECTOR ( 'simple' , doc_text ) `,
		`to_tsvector('portuguese', content)`,
	} {
		if _, col, ok := parseSimpleToTSVectorGenExpr(okCase); !ok || col == "" {
			t.Fatalf("expected accept for %q, got ok=%v col=%q", okCase, ok, col)
		}
	}
	for _, badCase := range []string{
		`to_tsvector('english', immutable_unaccent(body))`,
		`setweight(to_tsvector('english', body), 'A')`,
		`to_tsvector('unknown_cfg', body)`,
		`to_tsvector(body)`,
		`lower(body)`,
	} {
		if _, _, ok := parseSimpleToTSVectorGenExpr(badCase); ok {
			t.Fatalf("expected reject for %q", badCase)
		}
	}

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "direct_gen.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	c := rawConn.(*conn)
	defer c.Close()

	for _, q := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
	} {
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("ddl %q: %v", q, err)
		}
	}
	// Seed rows in non-lexicographic order so docIDBaseSorted is 0.
	tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 50; i++ {
		q := fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'distributed consensus raft')`, i, i%5, i*3)
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Build BP128 and release duplicate tin.Index + keyToDocID.
	entry := c.db.pgftsIdx.lookup("items", "/tsv")
	if entry == nil {
		t.Fatal("missing pgfts entry")
	}
	c.db.mu.RLock()
	tbl := c.db.tables.get("items")
	c.db.mu.RUnlock()
	entry.ensureBP128(tbl)
	entry.mu.Lock()
	entry.releaseRedundantTINLocked()
	entry.mu.Unlock()

	// Single-row autocommit INSERT must succeed via direct path WITHOUT reviving tin.Index OR keyToDocID!
	for i := 51; i <= 60; i++ {
		q := fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'quorum leader novelterm')`, i, i%5, i*7)
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("direct insert %d: %v", i, err)
		}
	}
	entry.mu.RLock()
	if entry.idx != nil || entry.keyToDocID != nil || entry.bp128Stale {
		entry.mu.RUnlock()
		t.Fatalf("direct insert revived sidecar structures: idx=%v keyMap=%v stale=%v",
			entry.idx != nil, entry.keyToDocID != nil, entry.bp128Stale)
	}
	entry.mu.RUnlock()

	// Literal kind mismatch must fall back cleanly instead of reusing the cached int plan.
	if _, err := c.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (999, 'not_an_int', 1, 'bad type')`, nil); err == nil {
		t.Fatal("expected error for mismatched literal kind on grp")
	}
}

func TestSimpleInsertTypedTupleExactIndexBypassEndToEnd(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "typed_bypass.vdb")
	openConn := func() *conn {
		t.Helper()
		rawConn, err := (Driver{}).Open(dbPath)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		return rawConn.(*conn)
	}
	c := openConn()

	for _, q := range []string{
		`CREATE TABLE events (id INT PRIMARY KEY, a INT NOT NULL, b TEXT NOT NULL, c INT NOT NULL, grp INT NOT NULL, tag TEXT NOT NULL)`,
		`CREATE INDEX ev_a ON events (a)`,
		`CREATE INDEX ev_ab ON events (a, b)`,
		`CREATE INDEX ev_abc ON events (a, b, c)`,
		`CREATE INDEX ev_grp ON events (grp)`,
		`CREATE INDEX ev_grptag ON events (grp, tag)`,
		`CREATE INDEX ev_agrp ON events (a, grp)`,
		`CREATE INDEX ev_tagc ON events (tag, c)`,
		`CREATE INDEX ev_atag ON events (a, tag)`,
	} {
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("ddl %q: %v", q, err)
		}
	}

	const rows = 120
	for i := 1; i <= rows; i++ {
		q := fmt.Sprintf(
			`INSERT INTO events (id, a, b, c, grp, tag) VALUES (%d, %d, 'b%d', %d, %d, 'tag-%d')`,
			i, i%5, i%3, i%7, i%4, i%6,
		)
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if c.simpleInserts.hits < rows-2 {
		t.Fatalf("expected direct typed insert plan hits >= %d, got hits=%d misses=%d",
			rows-2, c.simpleInserts.hits, c.simpleInserts.misses)
	}

	queryCount := func(cn *conn, q string) int64 {
		t.Helper()
		ps, err := cn.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer ps.Close()
		rs, err := ps.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rs.Close()
		var dst [1]sqldriver.Value
		if err := rs.Next(dst[:]); err != nil {
			t.Fatalf("next %q: %v", q, err)
		}
		switch v := dst[0].(type) {
		case int64:
			return v
		case int:
			return int64(v)
		default:
			t.Fatalf("unexpected count type %T (%v) for %q", dst[0], dst[0], q)
			return 0
		}
	}

	verify := func(cn *conn) {
		t.Helper()
		if got := queryCount(cn, `SELECT COUNT(*) FROM events WHERE a = 0`); got != 24 {
			t.Fatalf("a=0 count = %d, want 24", got)
		}
		if got := queryCount(cn, `SELECT COUNT(*) FROM events WHERE a = 1 AND b = 'b1'`); got != 8 {
			t.Fatalf("a=1 AND b='b1' count = %d, want 8", got)
		}
		if got := queryCount(cn, `SELECT COUNT(*) FROM events WHERE grp = 2 AND tag = 'tag-2'`); got != 10 {
			t.Fatalf("grp=2 AND tag='tag-2' count = %d, want 10", got)
		}
		if got := queryCount(cn, `SELECT COUNT(*) FROM events WHERE tag = 'tag-0' AND c = 0`); got != 2 {
			t.Fatalf("tag='tag-0' AND c=0 count = %d, want 2", got)
		}
		if got := queryCount(cn, `SELECT COUNT(*) FROM events WHERE a = 3 AND grp = 3`); got != 6 {
			t.Fatalf("a=3 AND grp=3 count = %d, want 6", got)
		}
	}

	verify(c)
	// Duplicate PK must still fail cleanly through typed bypass.
	if _, err := c.ExecContext(ctx, `INSERT INTO events (id, a, b, c, grp, tag) VALUES (1, 0, 'x', 0, 0, 'y')`, nil); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey, got %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify all persisted composite exact indexes match 100%.
	c2 := openConn()
	defer c2.Close()
	verify(c2)
}

func BenchmarkSimpleInsertMultiIndexTypedBypass(b *testing.B) {
	ctx := context.Background()
	ddlSets := map[int][]string{
		1: {`CREATE INDEX ev_a ON events (a)`},
		4: {
			`CREATE INDEX ev_a ON events (a)`,
			`CREATE INDEX ev_ab ON events (a, b)`,
			`CREATE INDEX ev_abc ON events (a, b, c)`,
			`CREATE INDEX ev_grp ON events (grp)`,
		},
		8: {
			`CREATE INDEX ev_a ON events (a)`,
			`CREATE INDEX ev_ab ON events (a, b)`,
			`CREATE INDEX ev_abc ON events (a, b, c)`,
			`CREATE INDEX ev_grp ON events (grp)`,
			`CREATE INDEX ev_grptag ON events (grp, tag)`,
			`CREATE INDEX ev_agrp ON events (a, grp)`,
			`CREATE INDEX ev_tagc ON events (tag, c)`,
			`CREATE INDEX ev_atag ON events (a, tag)`,
		},
	}
	for _, nIdx := range []int{1, 4, 8} {
		for _, mode := range []string{"TypedBypass", "JSONTrie"} {
			b.Run(fmt.Sprintf("Indexes=%d/Mode=%s", nIdx, mode), func(b *testing.B) {
				dbPath := filepath.Join(b.TempDir(), "bench.vdb")
				rawConn, err := (Driver{}).Open(dbPath)
				if err != nil {
					b.Fatal(err)
				}
				c := rawConn.(*conn)
				defer c.Close()
				if _, err := c.ExecContext(ctx, `CREATE TABLE events (id INT PRIMARY KEY, a INT NOT NULL, b TEXT NOT NULL, c INT NOT NULL, grp INT NOT NULL, tag TEXT NOT NULL)`, nil); err != nil {
					b.Fatal(err)
				}
				for _, q := range ddlSets[nIdx] {
					if _, err := c.ExecContext(ctx, q, nil); err != nil {
						b.Fatal(err)
					}
				}
				c.db.mu.RLock()
				tbl := c.db.tables.get("events")
				c.db.mu.RUnlock()
				// Warm schema/plan once before timing.
				if _, err := c.ExecContext(ctx, `INSERT INTO events (id, a, b, c, grp, tag) VALUES (0, 0, 'b0', 0, 0, 'tag-0')`, nil); err != nil {
					b.Fatal(err)
				}
				const pool = 1024
				docs := make([][]byte, pool)
				typed := make([][6]durable.ExactTypedColumn, pool)
				for i := range pool {
					bVal := fmt.Sprintf("b%d", i%3)
					tagVal := fmt.Sprintf("tag-%d", i%6)
					docs[i] = fmt.Appendf(nil, `{"id":%d,"a":%d,"b":%q,"c":%d,"grp":%d,"tag":%q}`, i, i%5, bVal, i%7, i%4, tagVal)
					typed[i] = [6]durable.ExactTypedColumn{
						{Name: "id", Kind: durable.ExactTypedInt64, I64: int64(i)},
						{Name: "a", Kind: durable.ExactTypedInt64, I64: int64(i % 5)},
						{Name: "b", Kind: durable.ExactTypedText, Text: bVal},
						{Name: "c", Kind: durable.ExactTypedInt64, I64: int64(i % 7)},
						{Name: "grp", Kind: durable.ExactTypedInt64, I64: int64(i % 4)},
						{Name: "tag", Kind: durable.ExactTypedText, Text: tagVal},
					}
				}
				var keyBuf [12]byte
				copy(keyBuf[:], "k-0000000000")
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					v := i + 1
					for pos := 11; pos >= 2; pos-- {
						keyBuf[pos] = byte('0' + v%10)
						v /= 10
					}
					slot := i % pool
					if mode == "TypedBypass" {
						if _, err := tbl.collection.PutWithTypedColumns(keyBuf[:], docs[slot], typed[slot][:]); err != nil {
							b.Fatal(err)
						}
					} else {
						if _, err := tbl.collection.Put(keyBuf[:], docs[slot]); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			})
		}
	}
}

// The wire server passes a view of its read buffer, which the next message
// overwrites, so no cache may keep a string that points into the statement.
func TestTryExecSimpleInsertDoesNotKeepStatementText(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ name, index string }{
		{"direct", ""},
		{"template", "CREATE INDEX t_a_lower ON t (a) WHERE id > 100"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "borrowed.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			exec := func(q string) {
				t.Helper()
				if _, err := s.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec(`CREATE TABLE t (id INT PRIMARY KEY, a TEXT, b TEXT, n INT)`)
			if tc.index != "" {
				exec(tc.index)
			}
			var buf [128]byte
			for i, q := range []string{
				`INSERT INTO t (id, a) VALUES (1, 'a')`,
				`INSERT INTO t (id, b) VALUES (2, 'b')`,
				`INSERT INTO t (id, n) VALUES (3, 1)`,
				`INSERT INTO t (id, a, b) VALUES (4, 'a', 'b')`,
				`INSERT INTO t (id, b, a) VALUES (5, 'b', 'a')`,
			} {
				borrowed := byteview.String(buf[:copy(buf[:], q)])
				if _, handled, err := s.TryExecSimpleInsert(ctx, borrowed); err != nil {
					t.Fatalf("%s: %v", q, err)
				} else if !handled {
					t.Fatalf("statement %d left the simple path", i)
				}
			}
			for _, q := range []string{
				`SELECT id FROM t WHERE a = 'a' AND b IS NULL AND n IS NULL AND id = 1`,
				`SELECT id FROM t WHERE a IS NULL AND b = 'b' AND n IS NULL AND id = 2`,
				`SELECT id FROM t WHERE a IS NULL AND b IS NULL AND n = 1 AND id = 3`,
				`SELECT id FROM t WHERE a = 'a' AND b = 'b' AND id = 4`,
				`SELECT id FROM t WHERE a = 'a' AND b = 'b' AND id = 5`,
			} {
				cur, err := s.Query(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				if !cur.Next() {
					t.Errorf("no row for %s", q)
				}
				cur.Close()
			}
		})
	}
}

func TestExecDirectPGv3InsertBatchCombinerAndBatchPGFTS(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "batch_insert.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const conns = 16
	sessions := make([]*Session, conns)
	preps := make([]*Prepared, conns)
	doNothingPreps := make([]*Prepared, conns)
	for i := range conns {
		sessions[i], err = db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sessions[i].Close()
	}
	for _, q := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
	} {
		if _, err := sessions[0].Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := range conns {
		preps[i], err = sessions[i].Prepare(ctx, "INSERT INTO items (id, grp, val, body) VALUES ($1, $2, $3, $4)")
		if err != nil {
			t.Fatal(err)
		}
		defer preps[i].Close()
		doNothingPreps[i], err = sessions[i].Prepare(ctx, "INSERT INTO items (id, grp, val, body) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
		if err != nil {
			t.Fatal(err)
		}
		defer doNothingPreps[i].Close()
	}

	body := []byte("consensus raft batch index")

	// Seed row 1 via standard SQL so the table collection is opened lazily.
	if _, err := sessions[0].Exec(ctx, "INSERT INTO items (id, grp, val, body) VALUES (1, 1, 10, 'consensus raft batch index')"); err != nil {
		t.Fatal(err)
	}

	// Uncontended k==1 insert must bypass combiner queue and leave leaderState idle (0).
	var row [1]DirectInsertRow
	var aff [1]int64
	var errs [1]error
	row[0].Args[0] = DirectInsertArg{IntVal: 2}
	row[0].Args[1] = DirectInsertArg{IntVal: 2}
	row[0].Args[2] = DirectInsertArg{IntVal: 20}
	row[0].Args[3] = DirectInsertArg{TextVal: body, IsText: true}
	handled := preps[0].ExecDirectPGv3InsertBatch(ctx, row[:], 4, aff[:], errs[:])
	if !handled || errs[0] != nil || aff[0] != 1 {
		t.Fatalf("1c k=1 insert failed: handled=%v aff=%d err=%v", handled, aff[0], errs[0])
	}
	if st := db.connector.db.tables.get("items").directCombiner.leaderState.Load(); st != 0 {
		t.Fatalf("1c k=1 insert left leaderState=%d, want 0", st)
	}
	// Single-row duplicate PK must return ErrDuplicatePrimaryKey via outErrs[0].
	row[0].Args[0] = DirectInsertArg{IntVal: 1}
	if !preps[0].ExecDirectPGv3InsertBatch(ctx, row[:], 4, aff[:], errs[:]) {
		t.Fatal("1c k=1 dup insert returned handled=false, want true with ErrDuplicatePrimaryKey")
	}
	if !errors.Is(errs[0], ErrDuplicatePrimaryKey) || aff[0] != 0 {
		t.Fatalf("1c k=1 dup insert = (aff=%d, err=%v), want (0, ErrDuplicatePrimaryKey)", aff[0], errs[0])
	}

	// Concurrent 16-session k==1 inserts + duplicate PKs through directCombiner.
	const per = 10
	var dupErrs atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range conns {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var r [1]DirectInsertRow
			var a [1]int64
			var e [1]error
			r[0].Args[3] = DirectInsertArg{TextVal: body, IsText: true}
			<-start
			// Intentional duplicate of id=1.
			r[0].Args[0] = DirectInsertArg{IntVal: 1}
			r[0].Args[1] = DirectInsertArg{IntVal: 1}
			r[0].Args[2] = DirectInsertArg{IntVal: 99}
			if !preps[w].ExecDirectPGv3InsertBatch(ctx, r[:], 4, a[:], e[:]) {
				t.Errorf("w=%d dup k=1 returned handled=false", w)
			} else if errors.Is(e[0], ErrDuplicatePrimaryKey) && a[0] == 0 {
				dupErrs.Add(1)
			} else {
				t.Errorf("w=%d dup k=1 = (%d, %v), want (0, ErrDuplicatePrimaryKey)", w, a[0], e[0])
			}
			for i := range per {
				id := int64(100 + w*per + i)
				r[0].Args[0] = DirectInsertArg{IntVal: id}
				r[0].Args[1] = DirectInsertArg{IntVal: (id % 8) + 1}
				r[0].Args[2] = DirectInsertArg{IntVal: id}
				if !preps[w].ExecDirectPGv3InsertBatch(ctx, r[:], 4, a[:], e[:]) || e[0] != nil || a[0] != 1 {
					t.Errorf("w=%d i=%d id=%d: aff=%d err=%v", w, i, id, a[0], e[0])
					return
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	if got := dupErrs.Load(); got != conns {
		t.Fatalf("dupErrs = %d, want %d", got, conns)
	}

	// k>1 batch insert exercising LatestContainsKeys + pgftsOnPutNewTSVEntriesBatchLocked.
	var batchRows [8]DirectInsertRow
	var batchAff [8]int64
	var batchErrs [8]error
	for i := range 8 {
		id := int64(1000 + i)
		batchRows[i].Args[0] = DirectInsertArg{IntVal: id}
		batchRows[i].Args[1] = DirectInsertArg{IntVal: (id % 8) + 1}
		batchRows[i].Args[2] = DirectInsertArg{IntVal: id}
		batchRows[i].Args[3] = DirectInsertArg{TextVal: body, IsText: true}
	}
	if !preps[0].ExecDirectPGv3InsertBatch(ctx, batchRows[:], 4, batchAff[:], batchErrs[:]) {
		t.Fatal("k=8 batch insert returned handled=false")
	}
	for i := range 8 {
		if batchErrs[i] != nil || batchAff[i] != 1 {
			t.Fatalf("k=8 batch[%d] = (%d, %v), want (1, nil)", i, batchAff[i], batchErrs[i])
		}
	}

	// k>1 with existing PK and no ON CONFLICT must fail closed (handled=false, zero side effects).
	batchRows[3].Args[0] = DirectInsertArg{IntVal: 1}
	batchRows[4].Args[0] = DirectInsertArg{IntVal: 2004}
	for i := range 8 {
		batchAff[i] = -7
		batchErrs[i] = nil
	}
	if preps[0].ExecDirectPGv3InsertBatch(ctx, batchRows[:], 4, batchAff[:], batchErrs[:]) {
		t.Fatal("k=8 batch with existing PK returned handled=true, want false")
	}
	if batchAff[0] != -7 || batchAff[4] != -7 {
		t.Fatalf("fail-closed batch mutated outAffected: %v", batchAff)
	}

	// k>1 ON CONFLICT DO NOTHING must skip existing keys and insert new ones.
	batchRows[0].Args[0] = DirectInsertArg{IntVal: 1}
	batchRows[1].Args[0] = DirectInsertArg{IntVal: 3001}
	batchRows[2].Args[0] = DirectInsertArg{IntVal: 1000}
	batchRows[3].Args[0] = DirectInsertArg{IntVal: 3003}
	if !doNothingPreps[0].ExecDirectPGv3InsertBatch(ctx, batchRows[:4], 4, batchAff[:4], batchErrs[:4]) {
		t.Fatal("k=4 ON CONFLICT DO NOTHING returned handled=false")
	}
	wantAff := [4]int64{0, 1, 0, 1}
	for i, want := range wantAff {
		if batchErrs[i] != nil || batchAff[i] != want {
			t.Fatalf("doNothing[%d] = (%d, %v), want (%d, nil)", i, batchAff[i], batchErrs[i], want)
		}
	}

	wantTotal := int64(2 + conns*per + 8 + 2)
	rows, err := sessions[0].Query(ctx, "SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus')")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatal("missing FTS COUNT(*) row")
	}
	gotFTS, ok := rows.Cell(0).Int64()
	_ = rows.Close()
	if !ok || gotFTS != wantTotal {
		t.Fatalf("FTS COUNT(*) = (%d, %v), want %d", gotFTS, ok, wantTotal)
	}
}
