package driver

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func testQueryInt64(t *testing.T, s *Session, q string, args ...any) int64 {
	t.Helper()
	cur, err := s.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("query %q returned no rows", q)
	}
	v, ok := cur.Cell(0).Int64()
	if !ok {
		t.Fatalf("query %q Cell(0).Int64() failed: %q", q, cur.Cell(0).String())
	}
	return v
}

func testQueryString(t *testing.T, s *Session, q string, args ...any) string {
	t.Helper()
	cur, err := s.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("query %q returned no rows", q)
	}
	v, ok := cur.Cell(0).Text()
	if !ok {
		t.Fatalf("query %q Cell(0).Text() failed: %q", q, cur.Cell(0).String())
	}
	return v
}

func TestSimpleMultiInsertParityAndFallbacks(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "multi.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, ddl := range []string{
		`CREATE TABLE docs (
			id BIGINT PRIMARY KEY,
			tenant INT NOT NULL,
			title VARCHAR(64) NOT NULL,
			score INT NOT NULL,
			ratio DOUBLE PRECISION NOT NULL,
			active BOOLEAN NOT NULL,
			note TEXT,
			meta JSONB NOT NULL,
			tsv TSVECTOR NOT NULL
		)`,
		`CREATE INDEX docs_tenant_idx ON docs (tenant)`,
		`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`,
	} {
		if _, err := s.Exec(ctx, ddl); err != nil {
			t.Fatalf("ddl %q: %v", ddl, err)
		}
	}

	// First batch materializes the brand-new table directly.
	batch1 := `INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES
		(1, 10, 'it''s first <ok> & fine', -42, 3.14, true, NULL, '{"a":"b''c","n":1,"arr":[1,2]}'::jsonb, to_tsvector('english', 'distributed consensus raft')),
		(2, 20, 'second row', 7, 0.5, FALSE, 'café note', '  { "nested": {"x": true} } '::json, to_tsvector('simple', 'alpha beta gamma')),
		(3, 10, 'third', 100, 1e2, TRUE, 'it''s ok', '{"ok":true}'::jsonb, to_tsvector('don''t stop running'));`
	rows, handled, err := s.TryExecSimpleMultiInsert(ctx, batch1)
	if err != nil || !handled || rows != 3 {
		t.Fatalf("batch1: rows=%d handled=%v err=%v", rows, handled, err)
	}

	// Verify secondary index & values.
	if got := testQueryInt64(t, s, `SELECT count(*) FROM docs WHERE tenant = 10`); got != 2 {
		t.Fatalf("tenant=10 count = %d, want 2", got)
	}
	if got := testQueryString(t, s, `SELECT title FROM docs WHERE id = 1`); got != "it's first <ok> & fine" {
		t.Fatalf("id=1 title = %q", got)
	}
	if got := testQueryString(t, s, `SELECT note FROM docs WHERE id = 2`); got != "café note" {
		t.Fatalf("id=2 note = %q", got)
	}
	// Verify GIN PGFTS index updated directly from cached TSVectors.
	if got := testQueryInt64(t, s, `SELECT count(*) FROM docs WHERE tsv @@ to_tsquery('english', 'consensus')`); got != 1 {
		t.Fatalf("fts 'consensus' count = %d, want 1", got)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM docs WHERE tsv @@ to_tsquery('simple', 'alpha')`); got != 1 {
		t.Fatalf("fts 'alpha' count = %d, want 1", got)
	}

	// Reordered columns + uppercase keywords/idents.
	reordered := `insert into DOCS (TSV, id, note, active, ratio, score, title, tenant, meta) values
		(to_tsvector('english', 'raft replication'), 4, NULL, true, -2.25, 9, 'reordered', 30, '{"r":true}'::jsonb)`
	if rows, handled, err := s.TryExecSimpleMultiInsert(ctx, reordered); err != nil || !handled || rows != 1 {
		t.Fatalf("reordered: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM docs WHERE tsv @@ to_tsquery('english', 'raft')`); got != 2 {
		t.Fatalf("fts 'raft' count = %d, want 2", got)
	}

	// Fallbacks must return handled=false with zero side effects.
	fallbacks := []string{
		// Duplicate PK on disk.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (1, 1, 'dup', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		// Intra-batch duplicate PK.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (50, 1, 'a', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x')), (50, 1, 'b', 2, 2.0, false, NULL, '{}'::jsonb, to_tsvector('english', 'y'))`,
		// NOT NULL violation.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (51, 1, NULL, 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		// VARCHAR(64) limit exceeded.
		fmt.Sprintf(`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (52, 1, '%s', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`, strings.Repeat("a", 65)),
		// INT4 overflow.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (53, 1, 'ok', 9999999999, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		// Invalid JSONB cast.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (54, 1, 'ok', 1, 1.0, true, NULL, '{bad}'::jsonb, to_tsvector('english', 'x'))`,
		// JSON null cast into NOT NULL JSONB column.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (540, 1, 'ok', 1, 1.0, true, NULL, 'null'::jsonb, to_tsvector('english', 'x'))`,
		// Unknown to_tsvector config.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (55, 1, 'ok', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('klingon', 'qapla'))`,
		// Expression / ON CONFLICT / RETURNING / param / backslash escape / omitted col.
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (56, 1, 'ok', 1+2, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (57, 1, 'ok', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x')) ON CONFLICT DO NOTHING`,
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (58, 1, 'ok', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x')) RETURNING id`,
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES ($1, 1, 'ok', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		`INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (59, 1, 'bad\escape', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`,
		`INSERT INTO docs (id, tenant, title, score, ratio, active, meta, tsv) VALUES (60, 1, 'omit', 1, 1.0, true, '{}'::jsonb, to_tsvector('english', 'x'))`,
	}
	for i, q := range fallbacks {
		if rows, handled, err := s.TryExecSimpleMultiInsert(ctx, q); handled || err != nil || rows != 0 {
			t.Errorf("fallback[%d] %q: got rows=%d handled=%v err=%v, want (0, false, nil)", i, q, rows, handled, err)
		}
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM docs`); got != 4 {
		t.Fatalf("total rows after fallbacks = %d, want 4", got)
	}

	// Active explicit tx must fail closed.
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, handled, err := s.TryExecSimpleMultiInsert(ctx, `INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES (70, 1, 'tx', 1, 1.0, true, NULL, '{}'::jsonb, to_tsvector('english', 'x'))`); handled || err != nil {
		t.Fatalf("in tx: handled=%v err=%v", handled, err)
	}
	_ = s.Rollback(ctx)
}

func TestSimpleMultiInsertGeneratedAndEscapedNote(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "gen.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Exec(ctx, `CREATE TABLE notes (
		id BIGINT PRIMARY KEY,
		body TEXT NOT NULL,
		other TEXT NOT NULL,
		tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX notes_tsv_gin ON notes USING gin (tsv)`); err != nil {
		t.Fatal(err)
	}
	// Both body and later column other use SQL '' escaping; genSrcBuf must preserve body.
	q := `INSERT INTO notes (id, body, other) VALUES
		(1, 'it''s zephyr consensus', 'don''t overwrite'),
		(2, 'quasar replication', 'also ''quoted''')`
	rows, handled, err := s.TryExecSimpleMultiInsert(ctx, q)
	if err != nil || !handled || rows != 2 {
		t.Fatalf("rows=%d handled=%v err=%v", rows, handled, err)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM notes WHERE tsv @@ to_tsquery('english', 'zephyr')`); got != 1 {
		t.Fatalf("fts 'zephyr' count = %d, want 1", got)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM notes WHERE tsv @@ to_tsquery('english', 'overwrite')`); got != 0 {
		t.Fatalf("fts 'overwrite' count = %d, want 0 (genSrcBuf clobbered!)", got)
	}
	if got := testQueryString(t, s, `SELECT other FROM notes WHERE id = 1`); got != "don't overwrite" {
		t.Fatalf("other = %q", got)
	}
}

func TestSimpleMultiInsertLargeBatchDupCheck(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "large.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Exec(ctx, `CREATE TABLE ckv (tenant INT NOT NULL, id BIGINT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant, id))`); err != nil {
		t.Fatal(err)
	}
	build := func(dup bool) string {
		var sb strings.Builder
		sb.WriteString("INSERT INTO ckv (tenant, id, val) VALUES ")
		for i := range 64 {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := i + 1
			if dup && i == 50 {
				id = 10
			}
			fmt.Fprintf(&sb, "(1, %d, 'v%d')", id, i)
		}
		return sb.String()
	}
	if rows, handled, err := s.TryExecSimpleMultiInsert(ctx, build(true)); handled || err != nil || rows != 0 {
		t.Fatalf("dup large batch: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if rows, handled, err := s.TryExecSimpleMultiInsert(ctx, build(false)); !handled || err != nil || rows != 64 {
		t.Fatalf("clean large batch: rows=%d handled=%v err=%v", rows, handled, err)
	}
}

func TestCompositePKFastDMLParityAndSelectivePGFTS(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "comp.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, ddl := range []string{
		`CREATE TABLE items (
			tenant INT NOT NULL,
			id BIGINT NOT NULL,
			score INT NOT NULL,
			title TEXT NOT NULL,
			active BOOLEAN NOT NULL,
			note TEXT,
			meta JSONB NOT NULL,
			tsv TSVECTOR NOT NULL,
			PRIMARY KEY (tenant, id)
		)`,
		`CREATE INDEX items_score_idx ON items (score)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
	} {
		if _, err := s.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		q := fmt.Sprintf(
			`INSERT INTO items (tenant, id, score, title, active, note, meta, tsv) VALUES (%d, %d, %d, 't-%d', true, 'n-%d', '{"nested":{"k":"v"},"arr":[1,2]}'::jsonb, to_tsvector('english', 'falcon horizon %d'))`,
			(i%4)+1, int64(i+1), i*10, i, i, i,
		)
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Multi-column update with reversed WHERE order & untouched PGFTS column.
	res, err := s.Exec(ctx, `UPDATE items SET score = $3, title = $4, active = $5, note = $6 WHERE id = $2 AND tenant = $1`, int64(2), int64(2), int64(999), "updated\"quoted", false, nil)
	if err != nil || res.RowsAffected != 1 {
		t.Fatalf("update reversed: res=%+v err=%v", res, err)
	}
	if got := testQueryInt64(t, s, `SELECT score FROM items WHERE tenant = 2 AND id = 2`); got != 999 {
		t.Fatalf("score = %d, want 999", got)
	}
	if got := testQueryString(t, s, `SELECT title FROM items WHERE tenant = 2 AND id = 2`); got != `updated"quoted` {
		t.Fatalf("title = %q", got)
	}
	// Secondary index on score must reflect update.
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items WHERE score = 999`); got != 1 {
		t.Fatalf("score idx count = %d, want 1", got)
	}
	// Untouched GIN tsv index remains intact.
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items WHERE tsv @@ to_tsquery('english', 'falcon')`); got != 20 {
		t.Fatalf("fts 'falcon' count = %d, want 20", got)
	}

	// 2. Single unindexed NOT NULL int update (exercises UpdateJSONIntFieldDirect path).
	if _, err := s.Exec(ctx, `CREATE TABLE counters (k1 INT NOT NULL, k2 BIGINT NOT NULL, cnt BIGINT NOT NULL, PRIMARY KEY (k1, k2))`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `INSERT INTO counters (k1, k2, cnt) VALUES (1, 100, 5)`); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Exec(ctx, `UPDATE counters SET cnt = 42 WHERE k1 = 1 AND k2 = 100`); err != nil || res.RowsAffected != 1 {
		t.Fatalf("counters update: res=%+v err=%v", res, err)
	}
	if got := testQueryInt64(t, s, `SELECT cnt FROM counters WHERE k1 = 1 AND k2 = 100`); got != 42 {
		t.Fatalf("counters cnt = %d, want 42", got)
	}
	// Missing key returns 0.
	if res, err := s.Exec(ctx, `UPDATE counters SET cnt = 99 WHERE k1 = 1 AND k2 = 999`); err != nil || res.RowsAffected != 0 {
		t.Fatalf("counters miss: res=%+v err=%v", res, err)
	}
	// NULL in composite PK predicate returns 0.
	if res, err := s.Exec(ctx, `UPDATE counters SET cnt = 99 WHERE k1 = $1 AND k2 = 100`, nil); err != nil || res.RowsAffected != 0 {
		t.Fatalf("counters null pk: res=%+v err=%v", res, err)
	}

	// 3. Updating indexed PGFTS column must update the GIN index.
	if res, err := s.Exec(ctx, `UPDATE items SET tsv = to_tsvector('english', 'neptune aurora') WHERE tenant = 2 AND id = 2`); err != nil || res.RowsAffected != 1 {
		t.Fatalf("update tsv: res=%+v err=%v", res, err)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items WHERE tsv @@ to_tsquery('english', 'neptune')`); got != 1 {
		t.Fatalf("fts 'neptune' count = %d, want 1", got)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items WHERE tsv @@ to_tsquery('english', 'falcon')`); got != 19 {
		t.Fatalf("fts 'falcon' count = %d, want 19", got)
	}

	// 4. Composite-PK DELETE removes row and updates GIN index.
	if res, err := s.Exec(ctx, `DELETE FROM items WHERE id = $2 AND tenant = $1`, int64(2), int64(2)); err != nil || res.RowsAffected != 1 {
		t.Fatalf("delete existing: res=%+v err=%v", res, err)
	}
	if res, err := s.Exec(ctx, `DELETE FROM items WHERE tenant = 2 AND id = 2`); err != nil || res.RowsAffected != 0 {
		t.Fatalf("delete missing: res=%+v err=%v", res, err)
	}
	if res, err := s.Exec(ctx, `DELETE FROM items WHERE tenant = $1 AND id = 1`, nil); err != nil || res.RowsAffected != 0 {
		t.Fatalf("delete null pk: res=%+v err=%v", res, err)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items WHERE tsv @@ to_tsquery('english', 'neptune')`); got != 0 {
		t.Fatalf("fts 'neptune' after delete = %d, want 0", got)
	}
	if got := testQueryInt64(t, s, `SELECT count(*) FROM items`); got != 19 {
		t.Fatalf("count after delete = %d, want 19", got)
	}
}

func TestCompositePKConcurrentWriteTurns(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "comp_conc.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s0, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s0.Close()

	if _, err := s0.Exec(ctx, `CREATE TABLE ctable (t INT NOT NULL, id BIGINT NOT NULL, v INT NOT NULL, label TEXT NOT NULL, PRIMARY KEY (t, id))`); err != nil {
		t.Fatal(err)
	}
	const workers = 4
	const perWorker = 20
	for w := range workers {
		for i := range perWorker {
			q := fmt.Sprintf(`INSERT INTO ctable (t, id, v, label) VALUES (%d, %d, 0, 'init')`, w+1, int64(i+1))
			if _, err := s0.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			sw, err := db.NewSession(ctx)
			if err != nil {
				errs <- err
				return
			}
			defer sw.Close()
			pu, err := sw.Prepare(ctx, `UPDATE ctable SET v = $3, label = $4 WHERE t = $1 AND id = $2`)
			if err != nil {
				errs <- err
				return
			}
			defer pu.Close()
			pd, err := sw.Prepare(ctx, `DELETE FROM ctable WHERE t = $1 AND id = $2`)
			if err != nil {
				errs <- err
				return
			}
			defer pd.Close()
			for i := range perWorker {
				res, err := pu.Exec(ctx, []any{int64(worker + 1), int64(i + 1), int64(i + 100), "done"})
				if err != nil || res.RowsAffected != 1 {
					errs <- fmt.Errorf("w%d upd %d: res=%+v err=%v", worker, i, res, err)
					return
				}
				if i%2 == 0 {
					res, err := pd.Exec(ctx, []any{int64(worker + 1), int64(i + 1)})
					if err != nil || res.RowsAffected != 1 {
						errs <- fmt.Errorf("w%d del %d: res=%+v err=%v", worker, i, res, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := testQueryInt64(t, s0, `SELECT count(*) FROM ctable`); got != workers*(perWorker/2) {
		t.Fatalf("remaining rows = %d, want %d", got, workers*(perWorker/2))
	}
}

func TestSinglePassJSONPatchParityAndZeroAlloc(t *testing.T) {
	cases := []struct {
		name    string
		doc     string
		patches []singlePassJSONPatch
		wantOK  bool
	}{
		{
			name: "replace_multiple",
			doc:  `{"id":1,"name":"alice","score":10,"nested":{"a":[1,"x\"y",{"b":2}]},"active":true}`,
			patches: []singlePassJSONPatch{
				{column: "score", value: []byte(`42`)},
				{column: "active", value: []byte(`false`)},
				{column: "name", value: []byte(`"bob"`)},
			},
			wantOK: true,
		},
		{
			name: "append_missing",
			doc:  `{"id":1,"score":10}`,
			patches: []singlePassJSONPatch{
				{column: "note", value: []byte(`"hi"`)},
			},
			wantOK: true,
		},
		{
			name: "duplicate_patch_last_wins",
			doc:  `{"id":1,"score":10}`,
			patches: []singlePassJSONPatch{
				{column: "score", value: []byte(`1`)},
				{column: "score", value: []byte(`99`)},
			},
			wantOK: true,
		},
		{
			name: "escaped_key_fallback",
			doc:  `{"\u0061":1,"score":10}`,
			patches: []singlePassJSONPatch{
				{column: "a", value: []byte(`2`)},
			},
			wantOK: false,
		},
		{
			name: "duplicate_doc_key_fallback",
			doc:  `{"score":1,"score":2}`,
			patches: []singlePassJSONPatch{
				{column: "score", value: []byte(`9`)},
			},
			wantOK: false,
		},
	}

	dst := make([]byte, 0, 256)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := patchJSONObjectSinglePass(dst[:0], []byte(tc.doc), tc.patches, 1024)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v, want %v", ok, tc.wantOK)
			}
			if !ok {
				return
			}
			jp := make([]jsonObjectPatch, len(tc.patches))
			for i, p := range tc.patches {
				jp[i] = jsonObjectPatch{column: p.column, value: p.value}
			}
			want, err := patchJSONObjectInto(nil, []byte(tc.doc), jp, 1024)
			if err != nil {
				t.Fatalf("patchJSONObjectInto: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got %s, want %s", got, want)
			}
		})
	}
}

func TestSimpleMultiInsertCanonicalTypedColumns(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "canon.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Exec(ctx, `CREATE TABLE events (
		id UUID PRIMARY KEY,
		created_at TIMESTAMPTZ NOT NULL,
		local_ts TIMESTAMP NOT NULL,
		ev_date DATE NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}

	// Fast-path canonicalization of space-separated TIMESTAMPTZ/TIMESTAMP,
	// non-UTC offset, DATE, and uppercase/braced UUID PK.
	q := `INSERT INTO events (id, created_at, local_ts, ev_date) VALUES
		('00000000-0000-4000-8000-00000000000A', '2025-06-05 00:00:03.000000+00', '2025-06-05 00:00:03', '2025-06-05'),
		('{00000000-0000-4000-8000-00000000000B}', '2025-06-05 02:00:04+02:00', '2025-06-05 02:00:04.5', '2025-06-06'),
		('00000000-0000-4000-8000-00000000000c', '2025-06-04 23:59:59+00', '2025-06-04 23:59:59', '2025-06-04')`
	rows, handled, err := s.TryExecSimpleMultiInsert(ctx, q)
	if err != nil || !handled || rows != 3 {
		t.Fatalf("canonical fast batch: rows=%d handled=%v err=%v", rows, handled, err)
	}

	// Range query across the day boundary must return both 2025-06-05 rows (space < 'T' bug).
	if got := testQueryInt64(t, s, `SELECT count(*) FROM events WHERE created_at >= '2025-06-05 00:00:00+00'`); got != 2 {
		t.Fatalf("created_at >= 2025-06-05 count = %d, want 2", got)
	}
	// Uppercase and braced UUID PKs must match lowercase lookups.
	if got := testQueryString(t, s, `SELECT ev_date FROM events WHERE id = '00000000-0000-4000-8000-00000000000a'`); got != "2025-06-05" {
		t.Fatalf("lookup uppercase UUID pk: ev_date = %q, want 2025-06-05", got)
	}
	if got := testQueryString(t, s, `SELECT ev_date FROM events WHERE id = '00000000-0000-4000-8000-00000000000b'`); got != "2025-06-06" {
		t.Fatalf("lookup braced UUID pk: ev_date = %q, want 2025-06-06", got)
	}
	// Prepared INSERT parity check on stored spelling.
	if _, err := s.Exec(ctx, `INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ($1, $2, $3, $4)`,
		"00000000-0000-4000-8000-00000000000D", "2025-06-05 00:00:03.000000+00", "2025-06-05 00:00:03", "2025-06-05"); err != nil {
		t.Fatalf("prepared insert: %v", err)
	}
	fastTS := testQueryString(t, s, `SELECT created_at FROM events WHERE id = '00000000-0000-4000-8000-00000000000a'`)
	prepTS := testQueryString(t, s, `SELECT created_at FROM events WHERE id = '00000000-0000-4000-8000-00000000000d'`)
	if fastTS != prepTS {
		t.Fatalf("TIMESTAMPTZ mismatch: fast=%q prepared=%q", fastTS, prepTS)
	}
	fastLocal := testQueryString(t, s, `SELECT local_ts FROM events WHERE id = '00000000-0000-4000-8000-00000000000a'`)
	prepLocal := testQueryString(t, s, `SELECT local_ts FROM events WHERE id = '00000000-0000-4000-8000-00000000000d'`)
	if fastLocal != prepLocal {
		t.Fatalf("TIMESTAMP mismatch: fast=%q prepared=%q", fastLocal, prepLocal)
	}

	// Non-offset TIMESTAMPTZ, 'today', and invalid literals must fall back cleanly.
	fallbacks := []string{
		`INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ('00000000-0000-4000-8000-000000000010', '2025-06-05 00:00:03', '2025-06-05 00:00:03', '2025-06-05')`,
		`INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ('00000000-0000-4000-8000-000000000011', '2025-06-05 00:00:03+00', '2025-06-05 00:00:03', 'today')`,
		`INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ('not-a-uuid', '2025-06-05 00:00:03+00', '2025-06-05 00:00:03', '2025-06-05')`,
		`INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ('00000000-0000-4000-8000-000000000012', 'not-a-timestamp', '2025-06-05 00:00:03', '2025-06-05')`,
		`INSERT INTO events (id, created_at, local_ts, ev_date) VALUES ('00000000-0000-4000-8000-000000000013', '2025-06-05 00:00:03+00', '2025-06-05 00:00:03', '2025-99-99')`,
	}
	for i, fq := range fallbacks {
		if r, h, e := s.TryExecSimpleMultiInsert(ctx, fq); h || e != nil || r != 0 {
			t.Errorf("fallback[%d] %q: got (%d, %v, %v), want (0, false, nil)", i, fq, r, h, e)
		}
	}
	// Invalid literals must surface errors via standard Exec.
	for i, bad := range fallbacks[2:] {
		if _, err := s.Exec(ctx, bad); err == nil {
			t.Errorf("invalid[%d] %q unexpectedly succeeded via Exec", i, bad)
		}
	}
	// Non-offset TIMESTAMPTZ and 'today'/'now' must succeed via standard Exec.
	for i, good := range fallbacks[:2] {
		if _, err := s.Exec(ctx, good); err != nil {
			t.Errorf("fallback Exec[%d] %q failed: %v", i, good, err)
		}
	}

	// Non-fast typed columns (NUMERIC, CHAR(n), BYTEA, TEXT[]) must be declined
	// by TryExecSimpleMultiInsert and coerced correctly by standard Exec.
	if _, err := s.Exec(ctx, `CREATE TABLE exotic (
		id BIGINT PRIMARY KEY,
		amt NUMERIC(10,2) NOT NULL,
		code CHAR(5) NOT NULL,
		raw BYTEA NOT NULL,
		tags TEXT[] NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	exoticQ := `INSERT INTO exotic (id, amt, code, raw, tags) VALUES (1, '12.3', 'ab', '\xdeadbeef', '{x,y}')`
	if r, h, e := s.TryExecSimpleMultiInsert(ctx, exoticQ); h || e != nil || r != 0 {
		t.Fatalf("exotic typed insert: got (%d, %v, %v), want (0, false, nil)", r, h, e)
	}
	if _, err := s.Exec(ctx, exoticQ); err != nil {
		t.Fatalf("exotic Exec: %v", err)
	}
	cur, err := s.Query(ctx, `SELECT amt FROM exotic WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	hasAmt := cur.Next()
	gotAmt := ""
	if hasAmt {
		gotAmt = cur.Cell(0).String()
	}
	cur.Close()
	if !hasAmt || gotAmt != "12.30" {
		t.Fatalf("exotic amt = %q (has=%v), want 12.30", gotAmt, hasAmt)
	}
	if got := testQueryString(t, s, `SELECT code FROM exotic WHERE id = 1`); got != "ab" {
		t.Fatalf("exotic code = %q, want %q", got, "ab")
	}
	if got := testQueryString(t, s, `SELECT raw FROM exotic WHERE id = 1`); got != `\xdeadbeef` {
		t.Fatalf("exotic raw = %q, want %q", got, `\xdeadbeef`)
	}
	if _, err := s.Exec(ctx, `INSERT INTO exotic (id, amt, code, raw, tags) VALUES (2, '1.0', 'abcdef', '\x00', '{}')`); err == nil {
		t.Fatal("expected CHAR(5) length violation error for 'abcdef'")
	}
}

func TestSimpleMultiInsertEmptySQLTypeGenNullAndNegZero(t *testing.T) {
	// Empty SQLType must use f.Types and f.ExactNumeric instead of smColUntyped.
	if _, _, _, ok := classifySimpleMultiCol(&schemaFieldMeta{ExactNumeric: true, Types: uint16(store.SchemaNumber)}); ok {
		t.Fatal("expected ExactNumeric field to be declined")
	}
	if k, _, _, ok := classifySimpleMultiCol(&schemaFieldMeta{Types: uint16(store.SchemaInteger)}); !ok || k != smColInt {
		t.Fatalf("empty SQLType SchemaInteger: got kind=%v ok=%v", k, ok)
	}
	if _, _, _, ok := classifySimpleMultiCol(&schemaFieldMeta{Types: uint16(store.SchemaArray)}); ok {
		t.Fatal("expected empty SQLType SchemaArray to be declined")
	}

	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "smi_edges.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Generated TSVECTOR with NULL source must bail cleanly so NULL is stored.
	if _, err := s.Exec(ctx, `CREATE TABLE docs_gen (id BIGINT PRIMARY KEY, body TEXT, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`); err != nil {
		t.Fatal(err)
	}
	qNull := `INSERT INTO docs_gen (id, body) VALUES (1, NULL)`
	if r, h, e := s.TryExecSimpleMultiInsert(ctx, qNull); h || e != nil || r != 0 {
		t.Fatalf("NULL generated TSVECTOR source: got (%d, %v, %v), want (0, false, nil)", r, h, e)
	}
	if _, err := s.Exec(ctx, qNull); err != nil {
		t.Fatal(err)
	}
	if got := testQueryString(t, s, `SELECT COALESCE(tsv, '<NULL>') FROM docs_gen WHERE id = 1`); got != "<NULL>" {
		t.Fatalf("generated tsv for NULL body = %q, want <NULL>", got)
	}

	// Negative zero float canonicalization.
	if _, err := s.Exec(ctx, `CREATE TABLE flt_zero (id BIGINT PRIMARY KEY, x DOUBLE PRECISION)`); err != nil {
		t.Fatal(err)
	}
	if r, h, e := s.TryExecSimpleMultiInsert(ctx, `INSERT INTO flt_zero (id, x) VALUES (1, -0.0)`); !h || e != nil || r != 1 {
		t.Fatalf("float -0.0 insert: got (%d, %v, %v)", r, h, e)
	}
	cur, err := s.Query(ctx, `SELECT x FROM flt_zero WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		cur.Close()
		t.Fatal("expected row for flt_zero")
	}
	if got := cur.Cell(0).String(); got != "0" {
		cur.Close()
		t.Fatalf("stored -0.0 = %q, want 0", got)
	}
	cur.Close()
}
