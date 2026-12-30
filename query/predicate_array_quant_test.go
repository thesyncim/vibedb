package query

import (
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func evalArrayQuant(root vibejson.Node, left scalar, op Op, isAll bool) bool {
	if root.Kind() != document.Array {
		return false
	}
	it, ok := root.ArrayIter()
	if !ok {
		return isAll
	}
	var scratch []byte
	for {
		el, hasNext := it.Next()
		if !hasNext {
			return isAll
		}
		right, ok := decodeArrayElemScalar(el, &scratch)
		if !ok {
			if isAll {
				return false
			}
			continue
		}
		matched := evalCmp(left, op, right)
		if isAll && !matched {
			return false
		}
		if !isAll && matched {
			return true
		}
	}
}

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
	stmtFanOut, execFanOut, err := runSQLJoin(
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
	stmtSemi, execSemi, err := runSQLJoin(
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

func BenchmarkParseArrayParamValuesBytes(b *testing.B) {
	jsonInput := []byte(`["alpha","beta","gamma\ndelta","epsilon",123,true,null]`)
	pgInput := []byte(`{"alpha","beta","gamma\"delta",epsilon,123,true,NULL}`)
	var c compiler
	b.Run("JSON_Bytes_WithCompiler", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			c.resetReadReuse()
			vals, hasNull, isNull, err := c.parseArrayParamValues(jsonInput)
			if err != nil || isNull || !hasNull || len(vals) != 6 {
				b.Fatalf("unexpected result: len=%d hasNull=%v isNull=%v err=%v", len(vals), hasNull, isNull, err)
			}
		}
	})
	b.Run("PG_Bytes_WithCompiler", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			c.resetReadReuse()
			vals, hasNull, isNull, err := c.parseArrayParamValues(pgInput)
			if err != nil || isNull || !hasNull || len(vals) != 6 {
				b.Fatalf("unexpected result: len=%d hasNull=%v isNull=%v err=%v", len(vals), hasNull, isNull, err)
			}
		}
	})
}

func TestParseArrayParamValuesBufferOverwrite(t *testing.T) {
	// With nil compiler, returned string/Number values must survive input mutation.
	jbuf := []byte(`["alpha","esc\nval",1.25]`)
	jvals, _, _, err := (*compiler)(nil).parseArrayParamValues(jbuf)
	if err != nil {
		t.Fatal(err)
	}
	for i := range jbuf {
		jbuf[i] = 'Z'
	}
	if jvals[0].(string) != "alpha" || jvals[1].(string) != "esc\nval" || jvals[2].(Number) != "1.25" {
		t.Fatalf("JSON nil-compiler values corrupted after overwrite: %#v", jvals)
	}

	pbuf := []byte(`{"quoted\"x",plain,2.50,null}`)
	pvals, hasNull, _, err := (*compiler)(nil).parseArrayParamValues(pbuf)
	if err != nil || !hasNull {
		t.Fatalf("PG parse failed: hasNull=%v err=%v", hasNull, err)
	}
	for i := range pbuf {
		pbuf[i] = 'Q'
	}
	if pvals[0].(string) != `quoted"x` || pvals[1].(string) != "plain" || pvals[2].(Number) != "2.50" {
		t.Fatalf("PG nil-compiler values corrupted after overwrite: %#v", pvals)
	}

	// With non-nil compiler, interned values live in compiler arena and survive input mutation.
	var c compiler
	jbuf2 := []byte(`["alpha","esc\nval",1.25]`)
	jvals2, _, _, err := c.parseArrayParamValues(jbuf2)
	if err != nil {
		t.Fatal(err)
	}
	for i := range jbuf2 {
		jbuf2[i] = 'Z'
	}
	if *jvals2[0].(*string) != "alpha" || *jvals2[1].(*string) != "esc\nval" || *jvals2[2].(*Number) != "1.25" {
		t.Fatalf("JSON compiler values corrupted after overwrite: %#v", jvals2)
	}

	pbuf2 := []byte(`{"quoted\"x",plain,2.50,null}`)
	pvals2, hasNull2, _, err := c.parseArrayParamValues(pbuf2)
	if err != nil || !hasNull2 {
		t.Fatalf("PG parse with compiler failed: hasNull=%v err=%v", hasNull2, err)
	}
	for i := range pbuf2 {
		pbuf2[i] = 'Q'
	}
	if *pvals2[0].(*string) != `quoted"x` || *pvals2[1].(*string) != "plain" || *pvals2[2].(*Number) != "2.50" {
		t.Fatalf("PG compiler values corrupted after overwrite: %#v", pvals2)
	}
}
