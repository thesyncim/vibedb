package query

import (
	"testing"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestEvalArrayQuantZeroAlloc(t *testing.T) {
	parsed, err := vibejson.ParseOptions(
		[]byte(`["alpha","beta","gamma","delta","esc\nval","omega"]`),
		vibejson.Options{ZeroCopy: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	root := parsed.Node()

	if !evalArrayQuant(root, scalar{kind: kindString, sval: "esc\nval"}, Eq, false) {
		t.Fatalf("ANY escaped string match = false, want true")
	}
	if evalArrayQuant(root, scalar{kind: kindString, sval: "missing"}, Eq, false) {
		t.Fatalf("ANY missing string match = true, want false")
	}
	if !evalArrayQuant(root, scalar{kind: kindString, sval: "zzz"}, Gt, true) {
		t.Fatalf("ALL string Gt match = false, want true")
	}
	if evalArrayQuant(root, scalar{kind: kindString, sval: "beta"}, Gt, true) {
		t.Fatalf("ALL string Gt mismatch = true, want false")
	}

	// Empty array: ANY is false, ALL is true.
	emptyDoc, err := vibejson.ParseOptions([]byte(`[]`), vibejson.Options{ZeroCopy: true})
	if err != nil {
		t.Fatal(err)
	}
	if evalArrayQuant(emptyDoc.Node(), scalar{kind: kindString, sval: "a"}, Eq, false) {
		t.Fatalf("ANY on empty array = true, want false")
	}
	if !evalArrayQuant(emptyDoc.Node(), scalar{kind: kindString, sval: "a"}, Eq, true) {
		t.Fatalf("ALL on empty array = false, want true")
	}

	plainDoc, err := vibejson.ParseOptions(
		[]byte(`["alpha","beta","gamma","delta","epsilon","omega"]`),
		vibejson.Options{ZeroCopy: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	left := scalar{kind: kindString, sval: "missing"}
	allocs := alloctest.PerRun(1000, func() {
		if evalArrayQuant(plainDoc.Node(), left, Eq, false) {
			t.Fatal("unexpected match")
		}
	})
	if allocs != 0 {
		t.Fatalf("evalArrayQuant plain string elements: got %.2f allocs/run, want 0", allocs)
	}
}

func BenchmarkEvalArrayQuantStrings(b *testing.B) {
	parsed, err := vibejson.ParseOptions(
		[]byte(`["alpha","beta","gamma","delta","epsilon","zeta","eta","theta"]`),
		vibejson.Options{ZeroCopy: true},
	)
	if err != nil {
		b.Fatal(err)
	}
	root := parsed.Node()
	left := scalar{kind: kindString, sval: "theta"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !evalArrayQuant(root, left, Eq, false) {
			b.Fatal("expected match")
		}
	}
}

// TestJoinInnerDenseIntColumnBatchPreservesScalar pins the regression from
// TestSQLOracleDQPIndexedVsScan/seed=0xd09cafe000000001 where an inner join
// whose WHERE predicate is column-batch-eligible on the join-key column skipped
// populating ctx.values[j.innerPath], causing observeSQLInnerKinds / drainBuild
// / drainCollect to panic with index out of range [0] with length 0.
func TestJoinInnerDenseIntColumnBatchPreservesScalar(t *testing.T) {
	db := legacySQLJoinDatabase(
		t,
		[]string{`{"id":1,"k":10}`, `{"id":2,"k":20}`},
		[]string{`{"k":10,"v":100}`, `{"k":20,"v":200}`, `{"k":30,"v":300}`},
		false,
	)

	// Fan-out (drainBuild) + SQL origin with column-batch-eligible inner WHERE on join key k.
	stmtFanOut, execFanOut, err := runLegacySQLJoin(
		t, db,
		`SELECT l.id, r.v FROM left_docs l JOIN right_docs r ON l.k = r.k WHERE r.k > 15 ORDER BY l.id`,
	)
	if err != nil {
		t.Fatalf("fan-out join failed: %v", err)
	}
	defer stmtFanOut.Release()
	if execFanOut.Result.RowCount != 1 {
		t.Fatalf("fan-out rows = %d, want 1", execFanOut.Result.RowCount)
	}

	// Semi-join (drainCollect) + SQL origin with column-batch-eligible inner WHERE on join key k.
	stmtSemi, execSemi, err := runLegacySQLJoin(
		t, db,
		`SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k WHERE r.k > 15 ORDER BY l.id`,
	)
	if err != nil {
		t.Fatalf("semi-join failed: %v", err)
	}
	defer stmtSemi.Release()
	if execSemi.Result.RowCount != 1 {
		t.Fatalf("semi-join rows = %d, want 1", execSemi.Result.RowCount)
	}
}
