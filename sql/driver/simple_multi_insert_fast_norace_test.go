//go:build !race

package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestSimpleMultiInsertAndCompositePKZeroAlloc(t *testing.T) {
	t.Run("patchJSONObjectSinglePass_zero_alloc", func(t *testing.T) {
		doc := []byte(`{"id":1,"name":"alice","score":10,"active":true,"team":"core"}`)
		dst := make([]byte, 0, 256)
		patches := []singlePassJSONPatch{
			{column: "score", value: []byte(`42`)},
			{column: "active", value: []byte(`false`)},
		}
		allocs := testing.AllocsPerRun(200, func() {
			out, ok := patchJSONObjectSinglePass(dst[:0], doc, patches, 1024)
			if !ok || len(out) == 0 {
				t.Fatal("unexpected fallback")
			}
		})
		if allocs != 0 {
			t.Fatalf("patchJSONObjectSinglePass allocs = %.2f, want 0", allocs)
		}
	})

	t.Run("parseSimpleMultiInsertHeader_zero_alloc", func(t *testing.T) {
		src := `INSERT INTO docs (id, tenant, title, score, meta, tsv) VALUES (1, 2, 'a', 3, '{}'::jsonb, to_tsvector('english', 'hello'))`
		var cols [simpleInsertMaxCols]string
		allocs := testing.AllocsPerRun(200, func() {
			tbl, n, pos, ok := parseSimpleMultiInsertHeader(src, &cols)
			if !ok || tbl != "docs" || n != 6 || pos <= 0 {
				t.Fatal("header parse failed")
			}
		})
		if allocs != 0 {
			t.Fatalf("parseSimpleMultiInsertHeader allocs = %.2f, want 0", allocs)
		}
	})

	t.Run("compositePK_match_and_bind_zero_alloc", func(t *testing.T) {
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
		allocs := testing.AllocsPerRun(200, func() {
			ops, arity, ok := matchCompositePKPointPredicate(where, pks)
			if !ok || arity != 2 {
				t.Fatal("match failed")
			}
			key, m, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, 128)
			if err != nil || !m || len(key) == 0 {
				t.Fatalf("bind failed: m=%v err=%v", m, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("compositePK match+bind allocs = %.2f, want 0", allocs)
		}
	})

	t.Run("TryExecSimpleMultiInsert_warm_low_alloc", func(t *testing.T) {
		ctx := context.Background()
		db, err := Open(filepath.Join(t.TempDir(), "zalloc.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		s, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if _, err := s.Exec(ctx, `CREATE TABLE docs (
			id BIGINT PRIMARY KEY,
			tenant INT NOT NULL,
			title TEXT NOT NULL,
			score INT NOT NULL,
			ratio DOUBLE PRECISION NOT NULL,
			active BOOLEAN NOT NULL,
			meta JSONB NOT NULL,
			tsv TSVECTOR NOT NULL
		)`); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Exec(ctx, `CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`); err != nil {
			t.Fatal(err)
		}

		makeBatch := func(base int) string {
			var sb strings.Builder
			sb.WriteString("INSERT INTO docs (id, tenant, title, score, ratio, active, meta, tsv) VALUES ")
			for i := range 8 {
				if i > 0 {
					sb.WriteByte(',')
				}
				id := base + i
				fmt.Fprintf(&sb, "(%d, %d, 'item %d', %d, 1.5, true, '{\"n\":%d}'::jsonb, to_tsvector('english', 'distributed consensus raft'))", id, id%4, id, id*2, id)
			}
			return sb.String()
		}

		const nRuns = 20
		batches := make([]string, nRuns+2)
		for i := range batches {
			batches[i] = makeBatch(1 + i*8)
		}
		// Warm up pool & table materialization & GIN delta overlay.
		if rows, ok, err := s.TryExecSimpleMultiInsert(ctx, batches[0]); err != nil || !ok || rows != 8 {
			t.Fatalf("warmup: rows=%d ok=%v err=%v", rows, ok, err)
		}
		idx := 1
		allocs := testing.AllocsPerRun(nRuns, func() {
			rows, ok, err := s.TryExecSimpleMultiInsert(ctx, batches[idx])
			idx++
			if err != nil || !ok || rows != 8 {
				t.Fatalf("run %d: rows=%d ok=%v err=%v", idx-1, rows, ok, err)
			}
		})
		t.Logf("TryExecSimpleMultiInsert(8 rows, ::jsonb, to_tsvector, GIN) warm allocs/op = %.2f", allocs)
	})
}
