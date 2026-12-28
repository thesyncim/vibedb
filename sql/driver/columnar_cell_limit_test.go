package driver

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestAppendNodeToColumnRejectsOversizedCellsWithoutPanic(t *testing.T) {
	oversized := strings.Repeat("a", columnbatch.MaxCellLen+1)

	t.Run("TypeBytesClean", func(t *testing.T) {
		doc := `{"s":"` + oversized + `"}`
		idx, poolBuf, err := buildPooledJSONIndex([]byte(doc))
		if err != nil {
			t.Fatalf("buildPooledJSONIndex: %v", err)
		}
		defer releasePooledJSONIndex(poolBuf)

		node, ok := idx.Root().Get("s")
		if !ok {
			t.Fatal("missing field s")
		}
		var col columnbatch.Column
		col.Init(columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes})
		_, err = appendNodeToColumn(&col, node, nil)
		if !errors.Is(err, durable.ErrDocumentTooLarge) {
			t.Fatalf("appendNodeToColumn clean oversized string err = %v, want ErrDocumentTooLarge", err)
		}
		if col.Rows != 0 || len(col.Arena) != 0 || len(col.Refs) != 0 {
			t.Fatalf("column mutated on error: rows=%d arena=%d refs=%d", col.Rows, len(col.Arena), len(col.Refs))
		}
	})

	t.Run("TypeBytesEscaped", func(t *testing.T) {
		// Leading escaped quote forces the slow AppendText decode path; decoded length is MaxCellLen+1.
		doc := `{"s":"\"` + strings.Repeat("b", columnbatch.MaxCellLen) + `"}`
		idx, poolBuf, err := buildPooledJSONIndex([]byte(doc))
		if err != nil {
			t.Fatalf("buildPooledJSONIndex: %v", err)
		}
		defer releasePooledJSONIndex(poolBuf)

		node, ok := idx.Root().Get("s")
		if !ok {
			t.Fatal("missing field s")
		}
		var col columnbatch.Column
		col.Init(columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes})
		_, err = appendNodeToColumn(&col, node, nil)
		if !errors.Is(err, durable.ErrDocumentTooLarge) {
			t.Fatalf("appendNodeToColumn escaped oversized string err = %v, want ErrDocumentTooLarge", err)
		}
		if col.Rows != 0 || len(col.Arena) != 0 || len(col.Refs) != 0 {
			t.Fatalf("column mutated on error: rows=%d arena=%d refs=%d", col.Rows, len(col.Arena), len(col.Refs))
		}
	})

	t.Run("TypeDynamic", func(t *testing.T) {
		doc := `{"d":{"k":"` + oversized + `"}}`
		idx, poolBuf, err := buildPooledJSONIndex([]byte(doc))
		if err != nil {
			t.Fatalf("buildPooledJSONIndex: %v", err)
		}
		defer releasePooledJSONIndex(poolBuf)

		node, ok := idx.Root().Get("d")
		if !ok {
			t.Fatal("missing field d")
		}
		var col columnbatch.Column
		col.Init(columnbatch.ColSpec{Name: "d", Type: columnbatch.TypeDynamic})
		_, err = appendNodeToColumn(&col, node, nil)
		if !errors.Is(err, durable.ErrDocumentTooLarge) {
			t.Fatalf("appendNodeToColumn oversized dynamic err = %v, want ErrDocumentTooLarge", err)
		}
		if col.Rows != 0 || len(col.Arena) != 0 || len(col.Kinds) != 0 || len(col.Words) != 0 {
			t.Fatalf("dynamic column mutated on error: rows=%d arena=%d kinds=%d words=%d",
				col.Rows, len(col.Arena), len(col.Kinds), len(col.Words))
		}
	})
}

func TestColumnarDirectInsertRejectsOversizedCellWithoutPanic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "columnar_cap.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	stmt, err := sess.Prepare(context.Background(), `CREATE TABLE big_col (id BIGINT PRIMARY KEY, body TEXT) USING columnar`)
	if err != nil {
		t.Fatalf("Prepare CREATE TABLE: %v", err)
	}
	if _, err := stmt.Exec(context.Background(), nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	_ = stmt.Close()

	tbl, ok := sess.conn.db.tables.find("big_col")
	if !ok {
		t.Fatal("table big_col not found")
	}

	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, `INSERT INTO big_col (id, body) VALUES (1, ?)`); err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}

	oversized := strings.Repeat("x", columnbatch.MaxCellLen+1)
	// Use a generous MaxDocumentBytes so only the MaxCellLen guard fires (testing the exact panic boundary).
	limits := durable.Options{
		MaxKeyBytes:      4096,
		MaxDocumentBytes: 32 << 20,
		MaxBatchBytes:    64 << 20,
	}
	_, handled, err := sess.conn.tryInsertColumnarValuesDirect(context.Background(), parsed.Insert, []any{oversized}, tbl, limits)
	if !handled {
		t.Fatal("expected tryInsertColumnarValuesDirect to handle oversized cell with an error instead of falling back")
	}
	if !errors.Is(err, durable.ErrDocumentTooLarge) {
		t.Fatalf("tryInsertColumnarValuesDirect err = %v, want ErrDocumentTooLarge", err)
	}

	// Verify table remains clean and subsequent normal inserts succeed.
	ins, err := sess.Prepare(context.Background(), `INSERT INTO big_col (id, body) VALUES (2, 'ok')`)
	if err != nil {
		t.Fatalf("Prepare follow-up INSERT: %v", err)
	}
	defer ins.Close()
	if _, err := ins.Exec(context.Background(), nil); err != nil {
		t.Fatalf("follow-up INSERT failed: %v", err)
	}
}
