package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func buildMultiRowDocInsertSQL(baseID, rows int) string {
	var sb strings.Builder
	sb.Grow(rows * 192)
	sb.WriteString("INSERT INTO docs (id, tenant, title, score, ratio, active, note, meta, tsv) VALUES ")
	for i := range rows {
		if i > 0 {
			sb.WriteByte(',')
		}
		id := baseID + i
		tenant := (id % 8) + 1
		active := "true"
		if id%2 == 0 {
			active = "false"
		}
		note := "NULL"
		if id%3 == 0 {
			note = "'it''s noted'"
		}
		fmt.Fprintf(
			&sb,
			"(%d, %d, 'doc ''alpha'' %d', %d, %d.%02d, %s, %s, '{\"k\":\"v%d\",\"n\":%d,\"tags\":[\"a\",\"b\"]}'::jsonb, to_tsvector('english', 'distributed consensus raft storage engine node %d'))",
			id, tenant, id, id*7, id%100, id%97, active, note, id, id%5, id,
		)
	}
	return sb.String()
}

func openLane29CBenchDB(b *testing.B, name string) (*Session, *conn) {
	b.Helper()
	dbPath := filepath.Join(b.TempDir(), name+".vdb")
	db, err := Open(dbPath)
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	s, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatalf("open session: %v", err)
	}
	b.Cleanup(func() { _ = s.Close() })
	return s, s.conn
}

func BenchmarkLane29C_MultiRowInsertBaseline(b *testing.B) {
	ctx := context.Background()
	const batchRows = 32
	s, _ := openLane29CBenchDB(b, "multi_ins")
	if _, err := s.Exec(ctx, `CREATE TABLE docs (
		id BIGINT PRIMARY KEY,
		tenant INT NOT NULL,
		title TEXT NOT NULL,
		score INT NOT NULL,
		ratio DOUBLE PRECISION NOT NULL,
		active BOOLEAN NOT NULL,
		note TEXT,
		meta JSONB NOT NULL,
		tsv TSVECTOR NOT NULL
	)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX docs_tenant_idx ON docs (tenant)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`); err != nil {
		b.Fatal(err)
	}

	const maxBatches = 256
	queries := make([]string, maxBatches)
	for i := range queries {
		queries[i] = buildMultiRowDocInsertSQL(1+i*batchRows, batchRows)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i >= len(queries) {
			b.StopTimer()
			q := buildMultiRowDocInsertSQL(1+i*batchRows, batchRows)
			b.StartTimer()
			if _, err := s.Exec(ctx, q); err != nil {
				b.Fatalf("exec batch %d: %v", i, err)
			}
			continue
		}
		if _, err := s.Exec(ctx, queries[i]); err != nil {
			b.Fatalf("exec batch %d: %v", i, err)
		}
	}
}

func BenchmarkLane29C_MultiRowInsertFast(b *testing.B) {
	ctx := context.Background()
	const batchRows = 32
	s, _ := openLane29CBenchDB(b, "multi_ins_fast")
	if _, err := s.Exec(ctx, `CREATE TABLE docs (
		id BIGINT PRIMARY KEY,
		tenant INT NOT NULL,
		title TEXT NOT NULL,
		score INT NOT NULL,
		ratio DOUBLE PRECISION NOT NULL,
		active BOOLEAN NOT NULL,
		note TEXT,
		meta JSONB NOT NULL,
		tsv TSVECTOR NOT NULL
	)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX docs_tenant_idx ON docs (tenant)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`); err != nil {
		b.Fatal(err)
	}

	const maxBatches = 256
	queries := make([]string, maxBatches)
	for i := range queries {
		queries[i] = buildMultiRowDocInsertSQL(1+i*batchRows, batchRows)
	}

	// Warm pool once outside timer.
	if rows, handled, err := s.TryExecSimpleMultiInsert(ctx, buildMultiRowDocInsertSQL(100000000, batchRows)); err != nil || !handled || rows != batchRows {
		b.Fatalf("warmup failed: rows=%d handled=%v err=%v", rows, handled, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i >= len(queries) {
			b.StopTimer()
			q := buildMultiRowDocInsertSQL(1+i*batchRows, batchRows)
			b.StartTimer()
			rows, handled, err := s.TryExecSimpleMultiInsert(ctx, q)
			if err != nil || !handled || rows != batchRows {
				b.Fatalf("fast exec batch %d: rows=%d handled=%v err=%v", i, rows, handled, err)
			}
			continue
		}
		rows, handled, err := s.TryExecSimpleMultiInsert(ctx, queries[i])
		if err != nil || !handled || rows != batchRows {
			b.Fatalf("fast exec batch %d: rows=%d handled=%v err=%v", i, rows, handled, err)
		}
	}
}

func BenchmarkLane29C_CompositePKUpdate(b *testing.B) {
	ctx := context.Background()
	s, _ := openLane29CBenchDB(b, "comp_upd")
	if _, err := s.Exec(ctx, `CREATE TABLE kv (
		tenant INT NOT NULL,
		id BIGINT NOT NULL,
		score INT NOT NULL,
		title TEXT NOT NULL,
		active BOOLEAN NOT NULL,
		tag INT NOT NULL,
		tsv TSVECTOR NOT NULL,
		PRIMARY KEY (tenant, id)
	)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX kv_tag_idx ON kv (tag)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX kv_tsv_gin ON kv USING gin (tsv)`); err != nil {
		b.Fatal(err)
	}
	const nRows = 256
	for i := range nRows {
		q := fmt.Sprintf(
			`INSERT INTO kv (tenant, id, score, title, active, tag, tsv) VALUES (%d, %d, %d, 'init-%d', true, %d, to_tsvector('english', 'alpha beta gamma delta %d'))`,
			(i%8)+1, int64(i+1), i, i, i%16, i,
		)
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	prep, err := s.Prepare(ctx, `UPDATE kv SET score = $3, title = $4, active = $5 WHERE tenant = $1 AND id = $2`)
	if err != nil {
		b.Fatal(err)
	}
	defer prep.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % nRows
		tenant := int64((idx % 8) + 1)
		id := int64(idx + 1)
		score := int64(i * 3)
		active := i%2 == 0
		res, err := prep.Exec(ctx, []any{tenant, id, score, "updated", active})
		if err != nil {
			b.Fatal(err)
		}
		if res.RowsAffected != 1 {
			b.Fatalf("expected 1 row affected, got %d", res.RowsAffected)
		}
	}
}

func BenchmarkLane29C_CompositePKDelete(b *testing.B) {
	ctx := context.Background()
	s, _ := openLane29CBenchDB(b, "comp_del")
	if _, err := s.Exec(ctx, `CREATE TABLE kv (
		tenant INT NOT NULL,
		id BIGINT NOT NULL,
		score INT NOT NULL,
		title TEXT NOT NULL,
		tsv TSVECTOR NOT NULL,
		PRIMARY KEY (tenant, id)
	)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `CREATE INDEX kv_tsv_gin ON kv USING gin (tsv)`); err != nil {
		b.Fatal(err)
	}
	const nRows = 4096
	for i := range nRows {
		q := fmt.Sprintf(
			`INSERT INTO kv (tenant, id, score, title, tsv) VALUES (%d, %d, %d, 'row-%d', to_tsvector('english', 'item %d'))`,
			(i%8)+1, int64(i+1), i, i, i,
		)
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	prep, err := s.Prepare(ctx, `DELETE FROM kv WHERE tenant = $1 AND id = $2`)
	if err != nil {
		b.Fatal(err)
	}
	defer prep.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % nRows
		tenant := int64((idx % 8) + 1)
		id := int64(idx + 1)
		if _, err := prep.Exec(ctx, []any{tenant, id}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane29C_JSONPatchCompare(b *testing.B) {
	doc := []byte(`{"id":1,"tenant":2,"title":"hello world","score":42,"ratio":3.14,"active":true,"note":"ok","meta":{"k":"v","n":1}}`)
	dst := make([]byte, 0, 256)
	sp := []singlePassJSONPatch{
		{column: "score", value: []byte(`99`)},
		{column: "title", value: []byte(`"updated"`)},
		{column: "active", value: []byte(`false`)},
	}
	jp := []jsonObjectPatch{
		{column: "score", value: []byte(`99`)},
		{column: "title", value: []byte(`"updated"`)},
		{column: "active", value: []byte(`false`)},
	}

	b.Run("patchJSONObjectInto", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := patchJSONObjectInto(dst[:0], doc, jp, 4096); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("patchJSONObjectSinglePass", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := patchJSONObjectSinglePass(dst[:0], doc, sp, 4096); !ok {
				b.Fatal("unexpected fallback")
			}
		}
	})
}

func BenchmarkLane29C_CompositePKMatchBind(b *testing.B) {
	where := &sqlast.Expr{
		Kind: sqlast.ExprAnd,
		Kids: []*sqlast.Expr{
			{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "id"}}},
				Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1},
			},
			{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "tenant"}}},
				Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0},
			},
		},
	}
	pks := []string{"/tenant", "/id"}
	args := []any{int64(7), int64(42)}
	var keyBuf [128]byte

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ops, arity, ok := matchCompositePKPointPredicate(where, pks)
		if !ok {
			b.Fatal("match failed")
		}
		if _, m, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, 128); err != nil || !m {
			b.Fatalf("bind failed: %v", err)
		}
	}
}
