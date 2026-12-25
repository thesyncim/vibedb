package query

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func legacySQLJoinDatabase(
	t testing.TB,
	leftDocs, rightDocs []string,
	indexLeftKey bool,
) *store.Database {
	t.Helper()
	db := new(store.Database)
	left, err := db.CreateTable("left_docs", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range leftDocs {
		if _, err := left.Put(fmt.Sprintf("l%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if indexLeftKey {
		if _, err := left.CreateIndex(store.IndexDefinition{
			Name: "left-k", Paths: []string{"/k"},
		}); err != nil {
			t.Fatal(err)
		}
		if info, err := left.BackfillIndex("left-k", 0); err != nil || info.State != store.IndexReady {
			t.Fatalf("BackfillIndex(left-k) = (%+v, %v)", info, err)
		}
	}
	right, err := db.CreateTable("right_docs", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range rightDocs {
		if _, err := right.Put(fmt.Sprintf("r%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func runLegacySQLJoin(
	t testing.TB,
	db *store.Database,
	source string,
) (*Statement, *Exec, error) {
	t.Helper()
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	if statement.UsesGeneralizedRelationJoin() {
		statement.Release()
		t.Fatalf("statement unexpectedly selected generalized relation JOIN: %s", source)
	}
	plan, err := statement.q.compiled()
	if err != nil {
		statement.Release()
		t.Fatal(err)
	}
	if len(plan.joins) != 1 || plan.joins[0].origin != joinOriginSQL {
		statement.Release()
		t.Fatalf("legacy JOIN provenance = %+v", plan.joins)
	}
	exec := new(Exec)
	_, err = statement.RunInto(exec, FromDatabase(db.Snapshot(), "left_docs"), nil)
	return statement, exec, err
}

func TestLegacySQLJoinRejectsUndefinedPathOperators(t *testing.T) {
	tests := []struct {
		name       string
		left       string
		right      string
		source     string
		wantLeft   string
		wantRight  string
		positioned bool
	}{
		{
			name: "inner normalized", left: `{"id":"l","k":1}`, right: `{"id":"r","k":"1"}`,
			source:   `SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k`,
			wantLeft: "numeric", wantRight: "text", positioned: true,
		},
		{
			name: "inner authored reverse", left: `{"id":"l","k":1}`, right: `{"id":"r","k":"1"}`,
			source:   `SELECT l.id FROM left_docs l JOIN right_docs r ON r.k = l.k`,
			wantLeft: "text", wantRight: "numeric", positioned: true,
		},
		{
			name: "left", left: `{"id":"l","k":1}`, right: `{"id":"r","k":"1"}`,
			source:   `SELECT l.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k`,
			wantLeft: "numeric", wantRight: "text", positioned: true,
		},
		{
			name: "json inner", left: `{"id":"l","k":{"x":1}}`, right: `{"id":"r","k":{"x":1}}`,
			source:   `SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k`,
			wantLeft: "json", wantRight: "json", positioned: true,
		},
		{
			name: "json left", left: `{"id":"l","k":{"x":1}}`, right: `{"id":"r","k":{"x":1}}`,
			source:   `SELECT l.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k`,
			wantLeft: "json", wantRight: "json", positioned: true,
		},
		{
			name: "using generated equality", left: `{"id":"l","k":1}`, right: `{"id":"r","k":"1"}`,
			source:   `SELECT l.id FROM left_docs l JOIN right_docs r USING (k)`,
			wantLeft: "numeric", wantRight: "text", positioned: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := legacySQLJoinDatabase(t, []string{test.left}, []string{test.right}, false)
			statement, _, err := runLegacySQLJoin(t, db, test.source)
			defer statement.Release()
			var undefined *sqlast.UndefinedOperatorError
			if !errors.As(err, &undefined) {
				t.Fatalf("error = %T %v", err, err)
			}
			if undefined.Left != test.wantLeft || undefined.Operator != "=" ||
				undefined.Right != test.wantRight || undefined.Unpositioned == test.positioned {
				t.Fatalf("undefined operator = %+v", undefined)
			}
			if test.positioned && undefined.Pos != strings.Index(test.source, "=") {
				t.Fatalf("operator position = %d, want %d", undefined.Pos, strings.Index(test.source, "="))
			}
			if !test.positioned {
				var positioned *sqlast.ParseError
				if errors.As(err, &positioned) {
					t.Fatalf("generated USING equality exposed position %+v", positioned)
				}
			}
		})
	}
}

func TestLegacySQLJoinNullAndMissingRemainUnknown(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"null","k":null}`, `{"id":"missing"}`},
		[]string{`{"id":"right","k":1}`}, false,
	)
	inner, innerExec, err := runLegacySQLJoin(t, db,
		`SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k`)
	defer inner.Release()
	if err != nil || innerExec.Result.RowCount != 0 {
		t.Fatalf("INNER null/missing = (%d rows, %v)", innerExec.Result.RowCount, err)
	}
	left, leftExec, err := runLegacySQLJoin(t, db,
		`SELECT l.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k`)
	defer left.Release()
	if err != nil || leftExec.Result.RowCount != 2 {
		t.Fatalf("LEFT null/missing = (%d rows, %v), want two null-extended rows",
			leftExec.Result.RowCount, err)
	}
}

func TestLegacySQLJoinForcesFullScanBeforeRuntimeDomainCheck(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"bad","k":1}`},
		[]string{`{"id":"right","k":"1"}`}, true,
	)
	source := `SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k WHERE l.k = 1`
	statement, exec, err := runLegacySQLJoin(t, db, source)
	defer statement.Release()
	var undefined *sqlast.UndefinedOperatorError
	if !errors.As(err, &undefined) {
		t.Fatalf("error = %T %v", err, err)
	}
	if exec.Workspace.storeIndexProbes != 0 || exec.Stats.IndexBounded {
		t.Fatalf("runtime-typed JOIN used candidate pruning: probes=%d stats=%+v",
			exec.Workspace.storeIndexProbes, exec.Stats)
	}
}

func TestLegacySQLJoinResolvesONBeforeOuterWhere(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"bad","k":1,"keep":false}`},
		[]string{`{"id":"right","k":"1"}`}, false,
	)
	for _, source := range []string{
		`SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k WHERE l.keep = TRUE`,
		`SELECT l.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k WHERE l.keep = TRUE`,
	} {
		statement, exec, err := runLegacySQLJoin(t, db, source)
		statement.Release()
		var undefined *sqlast.UndefinedOperatorError
		if !errors.As(err, &undefined) || undefined.Left != "numeric" ||
			undefined.Operator != "=" || undefined.Right != "text" ||
			undefined.Unpositioned || undefined.Pos != strings.Index(source, "=") {
			t.Fatalf("%s: error = %T %+v", source, err, undefined)
		}
		if exec.Result.RowCount != 0 {
			t.Fatalf("%s: partial result has %d rows", source, exec.Result.RowCount)
		}
	}
}

func TestSQLJoinResolvesONBeforeJoinedSideWhere(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"bad","k":1}`},
		[]string{`{"id":"right","k":"1","active":false}`}, false,
	)
	source := `SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k WHERE r.active = TRUE`
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	if statement.UsesGeneralizedRelationJoin() {
		t.Fatal("single-key INNER joined-side WHERE left the legacy physical pipeline")
	}
	var exec Exec
	_, err = statement.RunInto(&exec, FromDatabase(db.Snapshot(), "left_docs"), nil)
	var undefined *sqlast.UndefinedOperatorError
	if !errors.As(err, &undefined) || undefined.Left != "numeric" ||
		undefined.Operator != "=" || undefined.Right != "text" ||
		undefined.Unpositioned || undefined.Pos != strings.Index(source, "=") {
		t.Fatalf("error = %T %+v", err, undefined)
	}
}

func TestGeneralizedSQLJoinResolvesResidualOperatorBeforeShortCircuit(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"left","k":1,"keep":false}`},
		[]string{`{"id":"right","owner":"left","k":"1"}`}, false,
	)
	source := `SELECT l.id FROM left_docs l JOIN right_docs r ` +
		`ON l.id = r.owner AND l.keep = TRUE AND l.k < r.k`
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	if !statement.UsesGeneralizedRelationJoin() {
		t.Fatal("residual ON did not select generalized relation JOIN")
	}
	var exec Exec
	_, err = statement.RunInto(&exec, FromDatabase(db.Snapshot(), "left_docs"), nil)
	var undefined *sqlast.UndefinedOperatorError
	if !errors.As(err, &undefined) || undefined.Left != "numeric" ||
		undefined.Operator != "<" || undefined.Right != "text" ||
		undefined.Unpositioned || undefined.Pos != strings.Index(source, "<") {
		t.Fatalf("error = %T %+v", err, undefined)
	}
}

func TestLegacySQLJoinResolvesONBeforeLimitZero(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"bad","k":1}`},
		[]string{`{"id":"right","k":"1"}`}, false,
	)
	for _, source := range []string{
		`SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k LIMIT 0`,
		`SELECT l.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k LIMIT 0`,
	} {
		statement, _, err := runLegacySQLJoin(t, db, source)
		statement.Release()
		var undefined *sqlast.UndefinedOperatorError
		if !errors.As(err, &undefined) || undefined.Left != "numeric" ||
			undefined.Operator != "=" || undefined.Right != "text" ||
			undefined.Unpositioned || undefined.Pos != strings.Index(source, "=") {
			t.Fatalf("%s: error = %T %+v", source, err, undefined)
		}
	}
}

func TestLegacySQLJoinLayoutAndWarmAllocationGates(t *testing.T) {
	switch unsafe.Sizeof(uintptr(0)) {
	case 8:
		if got := unsafe.Sizeof(Join{}); got != 208 {
			t.Fatalf("Join size = %d, want unchanged 208", got)
		}
		if got := unsafe.Sizeof(planJoin{}); got != 104 {
			t.Fatalf("planJoin size = %d, want unchanged 104", got)
		}
		// 3760 before store.Segment shed its 248-byte ingest shape cache
		// (perf/commit-garbage): joinBinding.file.docs is a batch Segment,
		// so the binding shrinks with it. Layout of query-owned fields is
		// unchanged — lits offset below still pins that.
		// 3520 before ==> bindings: the binding's inner scan Workspace
		// carries one parsed-query slice and its evaluator one parsed-query
		// alias plus one scratch slice (24 + 48 bytes incl. alignment).
		// 3600 before ==> pruning: the Workspace gains the parallel
		// build-pointer slice plus the DocID enumeration scratch (48
		// bytes), both nil until an ==> node binds.
		// 3648 before durable ==> pruning: the Workspace gains the
		// durable build-pointer slice, the live primary router, and the
		// ordinal-to-slot hit scratch (24 + 8 + 24 bytes), all nil until
		// an ==> node binds against a durable database.
		// 3704 before SCORE(): the Workspace gains the per-execution BM25
		// statistics slice (24 bytes), refreshed only when the statement
		// scores, so statements without SCORE() pay nothing per row.
		// 3728 before index-driven top-K: the Workspace gains the Score
		// ranking scratch slice plus the restriction-engaged flag (24 + 8
		// bytes incl. alignment), both nil/false until an ORDER BY
		// SCORE() ... LIMIT statement restricts its scan.
		// 3760 before verdict/sort skipping: the Workspace gains the
		// restricting plan pointer (8 bytes), matched by the sort-skip
		// reader so foreign plans never skip.
		// 3768 before segmented ==> search: the Workspace gains the
		// per-slot segment shard slice plus the raw pattern slice
		// (24 + 24 bytes), both nil until an ==> node binds a
		// fan-out-sized heap snapshot.
		// 3816 before columnbatch SIMD wire-up: execCtx gains a single lazy
		// *columnBatchScratch pointer (8 bytes), nil until a columnbatch SIMD
		// filter or aggregate runs so joinBinding pays no buffer overhead.
		// 3824 before flat grouped-aggregation slabs: stringHash/stringSlot
		// (24 + 24 bytes) move alongside flat group scalars/accs into one lazy
		// *groupedScratch pointer (8 bytes), shrinking joinBinding by 40 bytes.
		// 3784 before node memory accounting: the heap-work, aggregate, and
		// join-pair budgets inside the binding's Workspace each gain a node
		// account (reservation pointer, statement epoch, charged mark: 3 x 24
		// bytes) so their growth charges the node query share.
		// 3856 before store.Segment compaction (#655): outlining ingest-only
		// arena pools and opt-in ValueDict state plus pointer-first packing
		// shrinks embedded fileJoinSide.docs (store.Segment) from 616 to 304
		// bytes (-312 bytes).
		// 3544 before numeric SUM and AVG scale: the Workspace gains a lazy
		// 8-byte *sqlScalarDecimal output scratch.
		// Measured at 3528 (-24 B vs 3552: file=792 [docs=304, index=328],
		// snapshot=16, bloom=40, build=144, scan=2264); lits offset stays 8.
		// 3696 after joinBuild Bloom pushdown (#1485: +72 B for bloomDisabled,
		// bloom, and bloomHashes), embedded topKScratch (#1497: +96 B), and
		// liveComplex pointer (#1621: +8 B; -8 B alignment delta -> +168 B total).
		// Making Workspace.topKScratch a lazy *vecTopKScratch pointer (-88 B)
		// brings joinBinding down to 3608 (+72 B bloom + 8 B liveComplex).
		// 3608 before index-covered WHERE elision and binary rows: the Workspace
		// gains the covered-column slice and its AND flag (24 + 8 bytes), and
		// fileJoinSide a row decode buffer (24 bytes).
		if got := unsafe.Sizeof(joinBinding{}); got != 3664 {
			t.Fatalf("joinBinding size = %d, want unchanged 3664", got)
		}
		if got := unsafe.Offsetof(joinBinding{}.lits); got != 8 {
			t.Fatalf("joinBinding.lits offset = %d, want unchanged 8", got)
		}
		if got := unsafe.Sizeof(Predicate{}); got != 136 {
			t.Fatalf("Predicate size = %d, want unchanged 136", got)
		}
		if got := unsafe.Sizeof(compiledPredicate{}); got != 360 {
			t.Fatalf("compiledPredicate size = %d, want unchanged 360", got)
		}
		if got := unsafe.Sizeof(scalar{}); got != 88 {
			t.Fatalf("scalar size = %d, want unchanged 88", got)
		}
	case 4:
		if got := unsafe.Sizeof(Join{}); got != 108 {
			t.Fatalf("Join size = %d, want unchanged 108", got)
		}
		if got := unsafe.Sizeof(planJoin{}); got != 56 {
			t.Fatalf("planJoin size = %d, want unchanged 56", got)
		}
		// 2064 before store.Segment shed its ingest shape cache: a 192-byte
		// cache becomes a 4-byte pointer on 32-bit, derived analytically
		// (no 32-bit runner here; the 64-bit pin above is measured and CI
		// covers 386). All fields after docs are 4-aligned slices and ints
		// on 32-bit, so the tail only shifts by the delta, never repacks.
		// 1876 before index-driven top-K: the Workspace gains a 12-byte
		// Score ranking scratch slice plus a bool flag padded to 4 (16
		// bytes), shifting the tail by the delta exactly like the 64-bit
		// pin above.
		// 1892 before verdict/sort skipping: the Workspace gains a 4-byte
		// restricting plan pointer.
		// 1896 before columnbatch SIMD wire-up: execCtx gains a single lazy
		// 4-byte *columnBatchScratch pointer.
		// 1900 before flat grouped-aggregation slabs: stringHash/stringSlot
		// (12 + 12 bytes) move into one lazy 4-byte *groupedScratch pointer.
		// 1880 before node memory accounting (#506), segmented ==> search,
		// and store.Segment compaction (#655); verified on GOARCH=386.
		// The 4-byte *sqlScalarDecimal pointer numeric SUM and AVG scale
		// added to the Workspace fits existing padding. Measured on
		// GOARCH=386 (linux/386 under emulation); the analytic 1988 it
		// replaces was never run.
		// 1984 before joinBuild Bloom pushdown (#1485), lazy topKScratch
		// (*vecTopKScratch, +4 B), and lazy liveComplex pointer (#1621, +4 B).
		// Verified at 2024 via GOOS=linux GOARCH=386 compile-time check.
		if got := unsafe.Sizeof(joinBinding{}); got != 2024 {
			t.Fatalf("joinBinding size = %d, want unchanged 2024", got)
		}
		if got := unsafe.Offsetof(joinBinding{}.lits); got != 4 {
			t.Fatalf("joinBinding.lits offset = %d, want unchanged 4", got)
		}
		if got := unsafe.Sizeof(Predicate{}); got != 72 {
			t.Fatalf("Predicate size = %d, want unchanged 72", got)
		}
		if got := unsafe.Sizeof(compiledPredicate{}); got != 184 {
			t.Fatalf("compiledPredicate size = %d, want unchanged 184", got)
		}
		if got := unsafe.Sizeof(scalar{}); got != 48 {
			t.Fatalf("scalar size = %d, want unchanged 48", got)
		}
	}

	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"left","k":1}`},
		[]string{`{"id":"right","k":1}`}, false,
	)
	statement, err := PrepareStatement(
		`SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	source := FromDatabase(db.Snapshot(), "left_docs")
	exec := Exec{Options: ExecOptions{Workers: 1, IntermediateBytes: -1, JoinPairBytes: -1}}
	run := func() {
		if _, err := statement.RunInto(&exec, source, nil); err != nil {
			panic(err)
		}
		if exec.Result.RowCount != 1 {
			panic("legacy SQL JOIN returned the wrong row count")
		}
	}
	run()
	run()
	if allocs := alloctest.PerRun(25, run); allocs != 0 {
		t.Fatalf("warmed legacy SQL JOIN allocated %.2f/run", allocs)
	}
}
