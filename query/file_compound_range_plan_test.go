package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestDurableCompoundIndexPrefixRangeExplain(t *testing.T) {
	indexed, _, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
	})
	if _, err := indexed.Put([]byte("k1"), []byte(`{"id":1,"a":"us","b":10,"p":"us","q":"active","r":100}`)); err != nil {
		t.Fatal(err)
	}
	snap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	opts := ExplainOptions{
		IndexCatalogKnown: true,
		Indexes:           snap.AppendIndexes(nil),
		IndexRanges:       true,
	}

	cases := []struct {
		sql      string
		args     []any
		wantPath string
	}{
		{`SELECT id FROM t WHERE a = ? AND b IN (?, ?)`, []any{"us", 5, 10}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a = ? AND b >= ? AND b < ?`, []any{"us", 5, 20}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a = ? AND b BETWEEN ? AND ?`, []any{"us", 5, 20}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a BETWEEN ? AND ? AND b = ?`, []any{"ap", "us", 10}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE p = ? AND q = ? AND r >= ? AND r <= ?`, []any{"us", "active", 50, 200}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE p = ? AND q = ? AND r < ?`, []any{"us", "active", 50}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE p = ? AND q = ? AND r > ?`, []any{"us", "active", 50}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a = ?`, []any{"us"}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a BETWEEN ? AND ?`, []any{"ap", "us"}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a IN (?, ?)`, []any{"ap", "us"}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE p = ? AND q = ?`, []any{"us", "active"}, `"access_path":"adaptive-exact-index-or-scan"`},
		{`SELECT id FROM t WHERE a > ?`, []any{"eu"}, `"access_path":"full-scan"`},
		{`SELECT id FROM t WHERE b = ?`, []any{10}, `"access_path":"full-scan"`},
		{`SELECT id FROM t WHERE b >= ? AND b < ?`, []any{5, 20}, `"access_path":"full-scan"`},
	}

	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		planJSON, err := stmt.ExplainBoundWith(tc.args, opts)
		if err != nil {
			t.Fatalf("ExplainBoundWith(%q): %v", tc.sql, err)
		}
		if !strings.Contains(planJSON, tc.wantPath) {
			t.Fatalf("EXPLAIN(%q) = %s, want %s", tc.sql, planJSON, tc.wantPath)
		}
	}
}

func TestDurableCompoundIndexRangeMaxTermsFallback(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
	})

	// Insert 4200 distinct b values under a="hot" (> primaryExactRangeMaxTerms=4096)
	// plus 20 distinct b values under a="cold".
	const hotCount = 4200
	const coldCount = 20
	keys := make([][]byte, 0, hotCount+coldCount)
	docs := make([][]byte, 0, hotCount+coldCount)
	for i := 0; i < hotCount; i++ {
		keys = append(keys, fmt.Appendf(nil, "h%05d", i))
		docs = append(docs, fmt.Appendf(nil, `{"id":%d,"a":"hot","b":%d}`, i, i))
	}
	for i := 0; i < coldCount; i++ {
		keys = append(keys, fmt.Appendf(nil, "c%05d", i))
		docs = append(docs, fmt.Appendf(nil, `{"id":%d,"a":"cold","b":%d}`, 10000+i, i))
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}

	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()
	plnSnap, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plnSnap.Close()

	// 1. Broad prefix+range exceeding primaryExactRangeMaxTerms must decline
	// cleanly and return exact parity via full scan.
	res, stats := runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ? ORDER BY id`, "hot", 0, hotCount)
	if stats.IndexBounded {
		t.Fatalf("expected broad prefix+range to decline, got bounded stats=%+v", stats)
	}
	if res.RowCount != hotCount {
		t.Fatalf("broad prefix+range RowCount = %d, want %d", res.RowCount, hotCount)
	}

	// 2. Broad bare prefix exceeding primaryExactRangeMaxTerms must decline cleanly.
	res, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? ORDER BY id`, "hot")
	if stats.IndexBounded {
		t.Fatalf("expected broad bare prefix to decline, got bounded stats=%+v", stats)
	}
	if res.RowCount != hotCount {
		t.Fatalf("broad bare prefix RowCount = %d, want %d", res.RowCount, hotCount)
	}

	// 3. Narrow slice of the same "hot" prefix stays bounded via compound index!
	res, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ? ORDER BY id`, "hot", 100, 150)
	if !stats.IndexBounded || stats.IndexLookups != 1 || stats.CandidateRows != 50 || res.RowCount != 50 {
		t.Fatalf("narrow hot prefix+range stats=%+v rows=%d", stats, res.RowCount)
	}

	// 4. Full-arity hot prefix+IN executes 2 exact point probes (bypasses max-terms
	//    prefix limit completely and touches only 2 candidate rows!).
	res, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b IN (?, ?) ORDER BY id`, "hot", 10, 20)
	if !stats.IndexBounded || stats.IndexLookups != 2 || stats.CandidateRows != 2 || res.RowCount != 2 {
		t.Fatalf("hot exact compound IN stats=%+v rows=%d", stats, res.RowCount)
	}

	// 5. Cold bare prefix stays bounded via compound index!
	res, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? ORDER BY id`, "cold")
	if !stats.IndexBounded || stats.IndexLookups != 1 || stats.CandidateRows != coldCount || res.RowCount != coldCount {
		t.Fatalf("cold bare prefix stats=%+v rows=%d", stats, res.RowCount)
	}
}

func TestDurableCompoundIndexPreference(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_a", Paths: []string{"/a"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_abc", Paths: []string{"/a", "/b", "/c"}},
	})
	keys := make([][]byte, 200)
	docs := make([][]byte, 200)
	for i := 0; i < 200; i++ {
		keys[i] = fmt.Appendf(nil, "k%04d", i)
		docs[i] = fmt.Appendf(nil, `{"id":%d,"a":"g%d","b":%d,"c":%d}`, i, i%10, i%20, i)
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()
	plnSnap, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plnSnap.Close()

	// a = ? AND b >= ? AND b < ? should use idx_ab in 1 probe (not idx_a + recheck all).
	_, stats := runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ? ORDER BY id`, "g3", 2, 5)
	if !stats.IndexBounded || stats.IndexLookups != 1 {
		t.Fatalf("prefix+range preference stats=%+v", stats)
	}

	// a = ? AND b = ? should use full-arity idx_ab in 1 probe.
	_, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b = ? ORDER BY id`, "g3", 3)
	if !stats.IndexBounded || stats.IndexLookups != 1 {
		t.Fatalf("full-arity preference stats=%+v", stats)
	}

	// a = ? AND b = ? AND c >= ? AND c < ? should use idx_abc in 1 probe.
	_, stats = runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b = ? AND c >= ? AND c < ? ORDER BY id`, "g3", 3, 10, 150)
	if !stats.IndexBounded || stats.IndexLookups != 1 {
		t.Fatalf("3col prefix+range preference stats=%+v", stats)
	}
}

func TestDurableCompoundIndexConflictingEqualitiesCountParity(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
	})
	keys := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}
	docs := [][]byte{
		[]byte(`{"id":1,"a":"us","b":10}`),
		[]byte(`{"id":2,"a":"us","b":10}`),
		[]byte(`{"id":3,"a":"eu","b":10}`),
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()
	plnSnap, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plnSnap.Close()

	// Conflicting equalities on the same prefix column must return 0 even on
	// the direct indexed COUNT(*) exact lane.
	runSQLPairParity(t, idxSnap, plnSnap, `SELECT COUNT(*) FROM t WHERE a = ? AND b = ? AND a = ?`, "us", 10, "eu")
	runSQLPairParity(t, idxSnap, plnSnap, `SELECT COUNT(*) FROM t WHERE a = ? AND b = ? AND b = ?`, "us", 10, 20)
	runSQLPairParity(t, idxSnap, plnSnap, `SELECT COUNT(*) FROM t WHERE a = ? AND a = ? AND b = ?`, "us", "eu", 10)
	runSQLPairParity(t, idxSnap, plnSnap, `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ? AND a = ?`, "us", 5, 15, "eu")
}

func TestDurableCompoundIndexBoundedMemoryBudgetPrecision(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_c", Paths: []string{"/c"}},
	})
	keys := make([][]byte, 256)
	docs := make([][]byte, 256)
	for i := 0; i < 256; i++ {
		keys[i] = fmt.Appendf(nil, "k%04d", i)
		docs[i] = fmt.Appendf(nil, `{"id":%d,"a":"g%d","b":%d,"c":"c%d"}`, i, i%8, i%32, i%16)
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	snap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	bound, err := snap.IndexProbeMemoryBound()
	if err != nil {
		t.Fatal(err)
	}
	if bound.RangeWorkspaceBytes <= bound.CandidateWorkspaceBytes {
		t.Fatalf("expected RangeWorkspaceBytes (%d) > CandidateWorkspaceBytes (%d)", bound.RangeWorkspaceBytes, bound.CandidateWorkspaceBytes)
	}

	// Single-column exact lookup and full-arity compound exact lookup never touch
	// the range workspace, so they must remain admitted under a budget that fits
	// CandidateWorkspaceBytes even when a compound index exists on the table.
	var session durable.IndexSession
	var w Workspace
	for _, tc := range []struct {
		name string
		q    *Query
	}{
		{"single_col_eq", Select(Path("id")).Where(Cmp("c", Eq, "c3"))},
		{"full_arity_compound_eq", Select(Path("id")).Where(And(Cmp("a", Eq, "g3"), Cmp("b", Eq, 3)))},
		{"full_arity_compound_in", Select(Path("id")).Where(And(Cmp("a", Eq, "g3"), In("b", 3, 11)))},
	} {
		p, err := tc.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		exactBudget := p.fileIndexPlanMemoryBytes(bound, bound.CandidateWorkspaceBytes)
		rangeBudget := p.fileIndexPlanMemoryBytes(bound, bound.RangeWorkspaceBytes)
		if exactBudget >= rangeBudget {
			t.Fatalf("%s: expected exactBudget (%d) < rangeBudget (%d)", tc.name, exactBudget, rangeBudget)
		}
		masks, planned, err := p.fileCandidateMasksBounded(snap, &session, &w, exactBudget, false)
		if err != nil {
			t.Fatalf("%s: fileCandidateMasksBounded failed: %v", tc.name, err)
		}
		if masks == nil || w.storeIndexProbes == 0 {
			t.Fatalf("%s: expected bounded exact probe under exactBudget=%d (rangeBudget=%d), got masks=%v planned=%d probes=%d", tc.name, exactBudget, rangeBudget, masks, planned, w.storeIndexProbes)
		}
	}

	// A prefix-only compound probe DOES need RangeWorkspaceBytes, so it must
	// decline cleanly under exactBudget and succeed under rangeBudget.
	prefixQ := Select(Path("id")).Where(Cmp("a", Eq, "g3"))
	prefixPlan, err := prefixQ.compiled()
	if err != nil {
		t.Fatal(err)
	}
	exactBudget := prefixPlan.fileIndexPlanMemoryBytes(bound, bound.CandidateWorkspaceBytes)
	rangeBudget := prefixPlan.fileIndexPlanMemoryBytes(bound, bound.RangeWorkspaceBytes)
	masks, _, err := prefixPlan.fileCandidateMasksBounded(snap, &session, &w, exactBudget, false)
	if err != nil {
		t.Fatalf("prefix under exactBudget failed: %v", err)
	}
	if masks != nil {
		t.Fatalf("expected prefix probe to decline under exactBudget=%d (rangeBudget=%d), got masks=%v", exactBudget, rangeBudget, masks)
	}
	masks, _, err = prefixPlan.fileCandidateMasksBounded(snap, &session, &w, rangeBudget, false)
	if err != nil {
		t.Fatalf("prefix under rangeBudget failed: %v", err)
	}
	if masks == nil || w.storeIndexProbes != 1 {
		t.Fatalf("expected prefix probe to succeed under rangeBudget=%d, got masks=%v probes=%d", rangeBudget, masks, w.storeIndexProbes)
	}
}

func TestDurableCompoundIndexCorrelatedBoundPredicates(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
	})
	docs := []string{
		`{"id":1,"a":"us","b":5}`,
		`{"id":2,"a":"us","b":10}`,
		`{"id":3,"a":"us","b":15}`,
		`{"id":4,"a":"us","b":25}`,
		`{"id":5,"a":"us","b":null}`,
		`{"id":6,"a":"us"}`,
		`{"id":7,"a":"us","b":[1,2]}`,
		`{"id":8,"a":100,"b":10}`,
		`{"id":9,"a":100,"b":20}`,
		`{"id":10,"a":true,"b":10}`,
	}
	keys := make([][]byte, len(docs))
	raws := make([][]byte, len(docs))
	for i, d := range docs {
		keys[i] = fmt.Appendf(nil, "k%03d", i+1)
		raws[i] = []byte(d)
	}
	putBatchBoth(t, indexed, plain, keys, raws)
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()

	// Build a predicate with correlated predCmpBound slots:
	// a = $slot0 AND b >= $slot1 AND b < $slot2
	q := Select(Path("id")).Where(And(
		Predicate{kind: predCmpBound, path: "a", op: Eq, slot: 0},
		Predicate{kind: predCmpBound, path: "b", op: Ge, slot: 1},
		Predicate{kind: predCmpBound, path: "b", op: Lt, slot: 2},
	)).OrderBy("id", Asc)
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}

	sStr := func(s string) scalar { return scalar{kind: kindString, sval: s} }
	sInt := func(n int64) scalar {
		return scalar{kind: kindNumber, isInt: true, ival: n, num: fmt.Appendf(nil, "%d", n)}
	}
	sBool := func(b bool) scalar { return scalar{kind: kindBool, bval: b} }

	type corrCase struct {
		name        string
		slots       []scalar
		wantBounded bool
		wantProbes  int
		wantEmpty   bool
	}
	cases := []corrCase{
		{
			name:        "normal_string_prefix_range",
			slots:       []scalar{sStr("us"), sInt(10), sInt(20)},
			wantBounded: true,
			wantProbes:  1,
		},
		{
			name:        "type_change_int_prefix_range",
			slots:       []scalar{sInt(100), sInt(5), sInt(25)},
			wantBounded: true,
			wantProbes:  1,
		},
		{
			name:        "type_change_bool_prefix_range",
			slots:       []scalar{sBool(true), sInt(5), sInt(15)},
			wantBounded: true,
			wantProbes:  1,
		},
		{
			name:        "null_prefix",
			slots:       []scalar{{kind: kindNull}, sInt(10), sInt(20)},
			wantBounded: true,
			wantProbes:  0,
			wantEmpty:   true,
		},
		{
			name:        "null_lower_bound",
			slots:       []scalar{sStr("us"), {kind: kindNull}, sInt(20)},
			wantBounded: true,
			wantProbes:  0,
			wantEmpty:   true,
		},
		{
			name:        "null_upper_bound",
			slots:       []scalar{sStr("us"), sInt(10), {kind: kindNull}},
			wantBounded: true,
			wantProbes:  0,
			wantEmpty:   true,
		},
		{
			name:        "container_lower_bound",
			slots:       []scalar{sStr("us"), {kind: kindContainer, raw: []byte("[1,2]")}, sInt(20)},
			wantBounded: true,
			wantProbes:  1,
		},
	}

	var session durable.IndexSession
	var w Workspace
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w.correlations = append(w.correlations[:0], tc.slots...)
			if err := w.buildCorrelationNeedles(); err != nil {
				t.Fatalf("buildCorrelationNeedles: %v", err)
			}
			masks, err := p.fileCandidateMasks(idxSnap, &session, &w)
			if err != nil {
				t.Fatalf("fileCandidateMasks: %v", err)
			}
			if (masks != nil) != tc.wantBounded {
				t.Fatalf("bounded = %v, want %v (masks=%v probes=%d)", masks != nil, tc.wantBounded, masks, w.storeIndexProbes)
			}
			if w.storeIndexProbes != tc.wantProbes {
				t.Fatalf("probes = %d, want %d (masks=%v)", w.storeIndexProbes, tc.wantProbes, masks)
			}
			if tc.wantEmpty && len(masks) != 0 {
				t.Fatalf("expected empty masks, got %v", masks)
			}
		})
	}

	// Container correlated lower bound alongside a valid scalar lower+upper bound
	// must not clobber the valid scalar range in collectRangeBounds.
	qMixed := Select(Path("id")).Where(And(
		Predicate{kind: predCmpBound, path: "a", op: Eq, slot: 0},
		Cmp("b", Ge, 10),
		Predicate{kind: predCmpBound, path: "b", op: Ge, slot: 1},
		Cmp("b", Lt, 20),
	))
	pMixed, err := qMixed.compiled()
	if err != nil {
		t.Fatal(err)
	}
	w.correlations = append(w.correlations[:0], sStr("us"), scalar{kind: kindContainer, raw: []byte("[1,2]")})
	if err := w.buildCorrelationNeedles(); err != nil {
		t.Fatalf("buildCorrelationNeedles: %v", err)
	}
	masks, err := pMixed.fileCandidateMasks(idxSnap, &session, &w)
	if err != nil {
		t.Fatalf("pMixed fileCandidateMasks: %v", err)
	}
	if masks == nil || w.storeIndexProbes != 1 {
		t.Fatalf("expected bounded prefix+range probe despite unbindable container leaf, got masks=%v probes=%d", masks, w.storeIndexProbes)
	}
}

func BenchmarkDurableCompoundIndexPrefixRange(b *testing.B) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(b, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
	})

	const totalRows = 8192
	keys := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		keys[i] = fmt.Appendf(nil, "k%05d", i)
		docs[i] = fmt.Appendf(
			nil,
			`{"id":%d,"a":"tenant_%03d","b":%d,"p":"tenant_%03d","q":"s%d","r":%d}`,
			i, i%256, i/256, i%128, (i/128)%4, i/512,
		)
	}
	putBatchBoth(b, indexed, plain, keys, docs)
	if err := indexed.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := plain.Flush(); err != nil {
		b.Fatal(err)
	}
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer idxSnap.Close()
	plnSnap, err := plain.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer plnSnap.Close()

	benchCases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "PrefixEqWithIn_2Col",
			sql:  `SELECT id FROM t WHERE a = ? AND b IN (?, ?)`,
			args: []any{"tenant_042", 10, 14},
		},
		{
			name: "PrefixRange_2Col",
			sql:  `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ?`,
			args: []any{"tenant_042", 10, 15},
		},
		{
			name: "PrefixRange_3Col",
			sql:  `SELECT id FROM t WHERE p = ? AND q = ? AND r >= ? AND r < ?`,
			args: []any{"tenant_042", "s2", 4, 8},
		},
		{
			name: "LeadingRangeWithEq_2Col",
			sql:  `SELECT id FROM t WHERE a >= ? AND a < ? AND b = ?`,
			args: []any{"tenant_040", "tenant_043", 10},
		},
	}

	for _, bc := range benchCases {
		stmt, err := PrepareStatement(bc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(bc.name+"/Unindexed", func(b *testing.B) {
			var exec Exec
			if _, err := stmt.RunInto(&exec, FromFile(plnSnap), bc.args); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stmt.RunInto(&exec, FromFile(plnSnap), bc.args); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(bc.name+"/CompoundIndexed", func(b *testing.B) {
			var exec Exec
			if _, err := stmt.RunInto(&exec, FromFile(idxSnap), bc.args); err != nil {
				b.Fatal(err)
			}
			if !exec.Stats.IndexBounded || exec.Stats.IndexLookups == 0 {
				b.Fatalf("expected bounded compound index probe, got stats=%+v", exec.Stats)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stmt.RunInto(&exec, FromFile(idxSnap), bc.args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
