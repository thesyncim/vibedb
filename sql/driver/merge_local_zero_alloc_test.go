package driver

import (
	"database/sql"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestMergeSourceTableColumnAlias(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			dsn := ":memory:"
			if mode == "file" {
				dsn = filepath.Join(t.TempDir(), "merge_alias.vdb")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				`CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)`,
				`CREATE TABLE src (a INTEGER PRIMARY KEY, b INTEGER)`,
				`INSERT INTO t VALUES (1, 10)`,
				`INSERT INTO src VALUES (1, 5), (2, 20)`,
				`MERGE INTO t USING src AS s(k, w) ON t.id = s.k WHEN MATCHED THEN UPDATE SET val = t.val + s.w WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.w)`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			if got := mergeTestRows(t, db, `SELECT id, val FROM t ORDER BY id`); got != "1 15,2 20" {
				t.Fatalf("after aliased MERGE: got %q, want %q", got, "1 15,2 20")
			}
		})
	}
}

func TestMergeSourceHelpersZeroAllocsWarm(t *testing.T) {
	doc := []byte(`{"a":1,"b":"hello","c":true}`)
	cols := []string{"a", "b", "c"}
	alias := []string{"k", "msg", "flag"}
	dst := make([]byte, 0, 128)
	var err error
	dst, err = RenameMergeSourceInto(dst, doc, cols, alias)
	if err != nil {
		t.Fatal(err)
	}
	if string(dst) != `{"k":1,"msg":"hello","flag":true}` {
		t.Fatalf("unexpected renamed doc: %s", dst)
	}
	allocs := testing.AllocsPerRun(200, func() {
		dst, err = RenameMergeSourceInto(dst, doc, cols, alias)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm RenameMergeSourceInto allocs = %v, want 0", allocs)
	}

	fieldDst := make([]byte, 0, 128)
	val := []byte("42")
	fieldDst = appendMergeSourceField(fieldDst[:0], "id", val)
	fieldAllocs := testing.AllocsPerRun(200, func() {
		fieldDst = appendMergeSourceField(fieldDst[:0], "id", val)
	})
	if fieldAllocs != 0 {
		t.Fatalf("warm appendMergeSourceField allocs = %v, want 0", fieldAllocs)
	}
}

type stubColResolver struct{}

func (stubColResolver) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	if table == "src" && len(segments) == 1 && segments[0].Key == "a" {
		return sqlast.SQLTypeInt4
	}
	return sqlast.SQLTypeUnknown
}

func TestAliasedTableColumnsZeroAllocsWarm(t *testing.T) {
	r := AliasedTableColumns(stubColResolver{}, []string{"a", "b"}, []string{"k", "w"})
	segs := []sqlast.Segment{{Key: "k"}}
	if got := r.ResolveColumnType("src", segs); got != sqlast.SQLTypeInt4 {
		t.Fatalf("got %v, want SQLTypeInt4", got)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if r.ResolveColumnType("src", segs) != sqlast.SQLTypeInt4 {
			t.Fatal("unexpected type")
		}
	})
	if allocs != 0 {
		t.Fatalf("warm AliasedTableColumns.ResolveColumnType allocs = %v, want 0", allocs)
	}
}

func BenchmarkRenameMergeSourceOld(b *testing.B) {
	doc := []byte(`{"a":1,"b":"hello","c":true}`)
	cols := []string{"a", "b", "c"}
	alias := []string{"k", "msg", "flag"}
	b.ReportAllocs()
	for b.Loop() {
		out, err := RenameMergeSource(doc, cols, alias)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkRenameMergeSourceInto(b *testing.B) {
	doc := []byte(`{"a":1,"b":"hello","c":true}`)
	cols := []string{"a", "b", "c"}
	alias := []string{"k", "msg", "flag"}
	dst := make([]byte, 0, 128)
	b.ReportAllocs()
	for b.Loop() {
		var err error
		dst, err = RenameMergeSourceInto(dst, doc, cols, alias)
		if err != nil || len(dst) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkMergeLocalMemory(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	if _, err := s.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, v INTEGER)`); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Exec(ctx, `INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3), (4, 40, 4)`); err != nil {
		b.Fatal(err)
	}
	const q = `MERGE INTO t USING (VALUES (1, 10, 11), (2, 20, 22), (5, 50, 5)) AS s(id, a, v) ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.a, s.v)`
	const del = `DELETE FROM t WHERE id = 5`
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
		if _, err := s.Exec(ctx, del); err != nil {
			b.Fatal(err)
		}
	}
}
