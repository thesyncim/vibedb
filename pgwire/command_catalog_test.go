package pgwire

import (
	"testing"
)

func TestClassifyAndCatalogMetaSOTAParityAndZeroAllocs(t *testing.T) {
	cases := []struct {
		sql    string
		kind   statementKind
		reason string
	}{
		{"", kindEmpty, ""},
		{"(SELECT 1) UNION (SELECT 2)", kindSelect, ""},
		{"select * from t", kindSelect, ""},
		{"WITH cte AS (SELECT 1) SELECT * FROM cte", kindSelect, ""},
		{"insert into t values (1)", kindCatalogSQL, ""},
		{"UPDATE t SET a = 1", kindCatalogSQL, ""},
		{"delete from t", kindCatalogSQL, ""},
		{"merge into t using s on true when matched then delete", kindCatalogSQL, ""},
		{"do $$ begin end $$", kindCatalogSQL, ""},
		{"begin", kindBegin, ""},
		{"START TRANSACTION", kindBegin, ""},
		{"commit", kindCommit, ""},
		{"END", kindCommit, ""},
		{"abort", kindRollback, ""},
		{"rollback", kindRollback, ""},
		{"ROLLBACK TO sp1", kindRollbackToSavepoint, ""},
		{"savepoint sp1", kindSavepoint, ""},
		{"release savepoint sp1", kindReleaseSavepoint, ""},
		{"set search_path = public", kindSet, ""},
		{"SET ROLE admin", kindCatalogSQL, ""},
		{"SET role = 'admin'", kindSet, ""},
		{"SET role TO 'admin'", kindSet, ""},
		{"reset all", kindReset, ""},
		{"RESET ROLE", kindCatalogSQL, ""},
		{"show all", kindShow, ""},
		{"discard all", kindDiscard, ""},
		{"deallocate all", kindDeallocate, ""},
		{"copy t to stdout", kindCopy, ""},
		{"listen ch", kindListen, ""},
		{"unlisten ch", kindUnlisten, ""},
		{"notify ch", kindNotify, ""},
		{"vacuum", kindCatalogSQL, unsupportedStatementReason("VACUUM")},
		{"REPLACE INTO t VALUES (1)", kindCatalogSQL, unsupportedStatementReason("REPLACE")},
		{"PREPARE p AS SELECT 1", kindCatalogSQL, unsupportedStatementReason("PREPARE")},
		{"execute p", kindCatalogSQL, unsupportedStatementReason("EXECUTE")},
		{"DECLARE c CURSOR FOR SELECT 1", kindCatalogSQL, unsupportedStatementReason("DECLARE")},
		{"MOVE 1 FROM c", kindCatalogSQL, unsupportedStatementReason("MOVE")},
		{"LOCK TABLE t", kindCatalogSQL, unsupportedStatementReason("LOCK")},
		{"REINDEX TABLE t", kindCatalogSQL, unsupportedStatementReason("REINDEX")},
		{"CLUSTER t", kindCatalogSQL, unsupportedStatementReason("CLUSTER")},
		{"FOOBAR baz", kindCatalogSQL, ""},
	}
	for _, tc := range cases {
		kind, reason := classify(tc.sql)
		if kind != tc.kind || reason != tc.reason {
			t.Fatalf("classify(%q) = (%v, %q), want (%v, %q)", tc.sql, kind, reason, tc.kind, tc.reason)
		}
	}

	if got := toLowerASCIIIfNeeded("select"); got != "select" {
		t.Fatalf("got %q", got)
	}
	if got := toLowerASCIIIfNeeded("SeLeCt"); got != "select" {
		t.Fatalf("got %q", got)
	}

	reg := newCatalogMetadataRegistry()
	reg.recordDDL("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)", nil)
	s1 := reg.snapshot()
	if s1 == nil || len(s1.tables) != 1 {
		t.Fatalf("unexpected snapshot: %+v", s1)
	}
	s2 := reg.snapshot()
	if s1 != s2 {
		t.Fatal("expected cached immutable snapshot pointer reuse")
	}
	reg.recordDDL("CREATE TABLE extra (id INT PRIMARY KEY)", nil)
	s3 := reg.snapshot()
	if s3 == s1 || len(s3.tables) != 2 {
		t.Fatalf("snapshot did not invalidate after DDL: %+v", s3)
	}

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"classify_select", func() { _, _ = classify("SELECT id, name FROM items WHERE id = $1") }},
		{"classify_notify", func() { _, _ = classify("NOTIFY events, 'hello'") }},
		{"classify_vacuum", func() { _, _ = classify("VACUUM items") }},
		{"classify_unknown", func() { _, _ = classify("FOOBAR baz") }},
		{"to_lower_clean", func() { _ = toLowerASCIIIfNeeded("information_schema") }},
		{"catalog_meta_snapshot_hit", func() { _ = reg.snapshot() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if a := testing.AllocsPerRun(500, tc.fn); a != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, a)
			}
		})
	}
}

func BenchmarkClassify(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{"select", "SELECT id, name FROM items WHERE id = $1"},
		{"update", "UPDATE items SET name = $2 WHERE id = $1"},
		{"notify", "NOTIFY events, 'hello'"},
		{"vacuum_unsupported", "VACUUM items"},
		{"unknown", "FOOBAR baz"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = classify(tc.sql)
			}
		})
	}
}

func BenchmarkCatalogMetaSnapshotParallel(b *testing.B) {
	reg := newCatalogMetadataRegistry()
	for i := range 8 {
		reg.recordDDL("CREATE TABLE t"+string(rune('a'+i))+" (id INT PRIMARY KEY, name TEXT, score INT)", nil)
	}
	_ = reg.snapshot()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if reg.snapshot() == nil {
				b.Fatal("nil snapshot")
			}
		}
	})
}
