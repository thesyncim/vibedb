package query

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func openDurablePairForCompoundTest(
	t testing.TB,
	indexes []store.IndexDefinition,
) (indexed, unindexed *durable.Collection, indexedPath string, indexedOpts durable.Options) {
	t.Helper()
	dir := t.TempDir()
	fIdx, err := os.CreateTemp(dir, "compound-idx-*")
	if err != nil {
		t.Fatal(err)
	}
	indexedPath = fIdx.Name()
	indexedOpts = durable.Options{
		Indexes:    indexes,
		Durability: durable.DurabilityBufferedVisible,
	}
	indexed, err = durable.Create(fIdx, indexedOpts)
	if err != nil {
		fIdx.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = indexed.Close()
		_ = fIdx.Close()
	})

	fPlain, err := os.CreateTemp(dir, "compound-plain-*")
	if err != nil {
		t.Fatal(err)
	}
	unindexed, err = durable.Create(fPlain, durable.Options{
		Durability: durable.DurabilityBufferedVisible,
	})
	if err != nil {
		fPlain.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = unindexed.Close()
		_ = fPlain.Close()
	})
	return indexed, unindexed, indexedPath, indexedOpts
}

func putBatchBoth(
	t testing.TB,
	indexed, plain *durable.Collection,
	keys, docs [][]byte,
) {
	t.Helper()
	batchSize := min(indexed.MaxBatchDocuments(), plain.MaxBatchDocuments())
	if batchSize <= 0 {
		batchSize = 64
	}
	for start := 0; start < len(keys); start += batchSize {
		end := min(start+batchSize, len(keys))
		if err := indexed.Update(func(b *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				if err := b.Put(keys[i], docs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("indexed Update[%d:%d]: %v", start, end, err)
		}
		if err := plain.Update(func(b *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				if err := b.Put(keys[i], docs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("plain Update[%d:%d]: %v", start, end, err)
		}
	}
}

func runSQLPairParity(
	t *testing.T,
	indexedSnap, plainSnap *durable.Snapshot,
	sqlText string,
	args ...any,
) (Result, ExecStats) {
	t.Helper()
	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sqlText, err)
	}
	var wantExec Exec
	if _, err := stmt.RunInto(&wantExec, FromFile(plainSnap), args); err != nil {
		t.Fatalf("unindexed RunInto(%q, %v): %v", sqlText, args, err)
	}
	gotExec := Exec{Options: ExecOptions{
		Workers:     2,
		BatchRows:   16,
		BatchBytes:  32 << 10,
		MemoryBytes: 4 << 20,
	}}
	if _, err := stmt.RunInto(&gotExec, FromFile(indexedSnap), args); err != nil {
		t.Fatalf("indexed RunInto(%q, %v): %v", sqlText, args, err)
	}
	if gotKey, wantKey := resultKey(gotExec.Result), resultKey(wantExec.Result); gotKey != wantKey {
		t.Fatalf("SQL %q args=%v mismatch:\n got: %s\nwant: %s", sqlText, args, gotKey, wantKey)
	}
	return gotExec.Result, gotExec.Stats
}

func TestDurableCompoundIndexPrefixAndRangeParity(t *testing.T) {
	indexed, plain, indexedPath, indexedOpts := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
		{Name: "idx_abcd", Paths: []string{"/k1", "/k2", "/k3", "/k4"}},
	})

	var keys, docs [][]byte
	regions := []string{"ap", "eu", "latam", "us"}
	statuses := []string{"active", "paused", "closed"}
	id := 0
	for _, r := range regions {
		for _, st := range statuses {
			for score := 0; score < 30; score++ {
				id++
				keys = append(keys, fmt.Appendf(nil, "k%05d", id))
				docs = append(docs, fmt.Appendf(
					nil,
					`{"id":%d,"a":%q,"b":%d,"p":%q,"q":%q,"r":%d,"k1":%q,"k2":%q,"k3":%d,"k4":%d}`,
					id, r, score, r, st, score*10, r, st, score%5, score,
				))
			}
		}
	}
	// Mixed scalar types, NULLs, missing trailing fields, and non-scalar trailing fields.
	specialDocs := []string{
		`{"id":9001,"a":"us","b":null,"p":"us","q":"active","r":null}`,
		`{"id":9002,"a":"us","p":"us","q":"active"}`,
		`{"id":9003,"a":null,"b":10,"p":null,"q":"active","r":50}`,
		`{"id":9004,"a":"us","b":"15","p":"us","q":"active","r":"50"}`,
		`{"id":9005,"a":"us","b":true,"p":"us","q":"active","r":false}`,
		`{"id":9006,"a":100,"b":10,"p":100,"q":true,"r":12.5}`,
		`{"id":9007,"a":100,"b":15.5,"p":100,"q":true,"r":15.5}`,
		`{"id":9008,"a":true,"b":5,"p":true,"q":"active","r":5}`,
		`{"id":9009,"a":"ap","b":10.5,"p":"ap","q":"active","r":105}`,
		`{"id":9010,"a":"us","b":[1,2],"p":"us","q":"active","r":{"nested":1}}`,
	}
	for i, doc := range specialDocs {
		keys = append(keys, fmt.Appendf(nil, "k%05d", 9001+i))
		docs = append(docs, []byte(doc))
	}
	putBatchBoth(t, indexed, plain, keys, docs)

	verifyAll := func(phase string, idxSnap, plnSnap *durable.Snapshot) {
		t.Helper()
		type testCase struct {
			name         string
			sql          string
			args         []any
			wantBounded  bool
			wantLookups  int
			wantScanLess bool
		}
		cases := []testCase{
			{
				name:         "2col_prefix_eq_with_trailing_in",
				sql:          `SELECT id, a, b FROM t WHERE a = ? AND b IN (?, ?, ?) ORDER BY id`,
				args:         []any{"us", 5, 10, 15},
				wantBounded:  true,
				wantLookups:  3,
				wantScanLess: true,
			},
			{
				name:         "2col_prefix_half_open_range",
				sql:          `SELECT id, a, b FROM t WHERE a = ? AND b >= ? AND b < ? ORDER BY id`,
				args:         []any{"us", 10, 15},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_prefix_between",
				sql:          `SELECT id, a, b FROM t WHERE a = ? AND b BETWEEN ? AND ? ORDER BY id`,
				args:         []any{"eu", 5, 10},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_prefix_redundant_bounds",
				sql:          `SELECT id FROM t WHERE a = ? AND b >= ? AND b > ? AND b <= ? AND b < ? ORDER BY id`,
				args:         []any{"us", 5, 10, 25, 20},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_prefix_one_sided_le",
				sql:          `SELECT id FROM t WHERE a = ? AND b <= ? ORDER BY id`,
				args:         []any{"latam", 5},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_prefix_one_sided_gt_sound_with_container",
				sql:          `SELECT id FROM t WHERE a = ? AND b > ? ORDER BY id`,
				args:         []any{"us", 25},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_leading_between_with_trailing_eq",
				sql:          `SELECT id, a, b FROM t WHERE a BETWEEN ? AND ? AND b = ? ORDER BY id`,
				args:         []any{"eu", "latam", 10},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "2col_leading_half_open_with_trailing_le",
				sql:          `SELECT id, a, b FROM t WHERE a >= ? AND a < ? AND b <= ? ORDER BY id`,
				args:         []any{"ap", "eu", 10},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "3col_prefix2_eq_with_trailing_in",
				sql:          `SELECT id FROM t WHERE p = ? AND q = ? AND r IN (?, ?) ORDER BY id`,
				args:         []any{"us", "active", 100, 200},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "3col_prefix2_trailing_range_order_limit",
				sql:          `SELECT id, r FROM t WHERE p = ? AND q = ? AND r > ? AND r <= ? ORDER BY r DESC, id ASC LIMIT 5`,
				args:         []any{"us", "active", 200, 290},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "3col_prefix2_trailing_gt_sound_with_container",
				sql:          `SELECT id, r FROM t WHERE p = ? AND q = ? AND r > ? ORDER BY r DESC, id ASC LIMIT 5`,
				args:         []any{"us", "active", 200},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "3col_prefix2_trailing_between_limit_offset",
				sql:          `SELECT id, r FROM t WHERE p = ? AND q = ? AND r BETWEEN ? AND ? ORDER BY r ASC, id ASC LIMIT 4 OFFSET 2`,
				args:         []any{"eu", "paused", 50, 180},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "4col_prefix3_trailing_range",
				sql:          `SELECT id, k4 FROM t WHERE k1 = ? AND k2 = ? AND k3 = ? AND k4 >= ? AND k4 <= ? ORDER BY id`,
				args:         []any{"us", "active", 2, 5, 25},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "or_of_compound_prefix_ranges",
				sql:          `SELECT id FROM t WHERE (a = ? AND b >= ? AND b < ?) OR (a = ? AND b BETWEEN ? AND ?) ORDER BY id`,
				args:         []any{"ap", 0, 3, "us", 27, 29},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "mixed_numeric_prefix_range",
				sql:          `SELECT id, b FROM t WHERE a = ? AND b >= ? AND b <= ? ORDER BY id`,
				args:         []any{100, 10, 16},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "empty_range_inverted_bounds",
				sql:          `SELECT id FROM t WHERE a = ? AND b >= ? AND b < ? ORDER BY id`,
				args:         []any{"us", 20, 10},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			// Leftmost-prefix scans are now sound even with unconstrained, NULL,
			// missing, or container trailing columns thanks to truncated leading-
			// prefix indexing.
			{
				name:         "bare_2col_prefix_bounded",
				sql:          `SELECT id, a, b FROM t WHERE a = ? ORDER BY id`,
				args:         []any{"us"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "bare_2col_leading_range_bounded",
				sql:          `SELECT id, a FROM t WHERE a BETWEEN ? AND ? ORDER BY id`,
				args:         []any{"eu", "latam"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "bare_3col_prefix2_bounded",
				sql:          `SELECT id FROM t WHERE p = ? AND q = ? ORDER BY id`,
				args:         []any{"us", "active"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "prefix_with_is_null_residual_bounded",
				sql:          `SELECT id FROM t WHERE a = ? AND b IS NULL ORDER BY id`,
				args:         []any{"us"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:        "bare_leading_open_upper_gt_declines_for_col0_container_soundness",
				sql:         `SELECT id FROM t WHERE a > ? ORDER BY id`,
				args:        []any{"eu"},
				wantBounded: false,
				wantLookups: 0,
			},
			{
				name:        "non_leading_col_not_bounded",
				sql:         `SELECT id FROM t WHERE b = ? ORDER BY id`,
				args:        []any{10},
				wantBounded: false,
				wantLookups: 0,
			},
			{
				name:        "non_leading_col_range_not_bounded",
				sql:         `SELECT id FROM t WHERE b >= ? AND b < ? ORDER BY id`,
				args:        []any{10, 15},
				wantBounded: false,
				wantLookups: 0,
			},
		}

		for _, tc := range cases {
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				_, stats := runSQLPairParity(t, idxSnap, plnSnap, tc.sql, tc.args...)
				if stats.IndexBounded != tc.wantBounded {
					t.Fatalf("%s: IndexBounded = %v, want %v (stats=%+v)", tc.name, stats.IndexBounded, tc.wantBounded, stats)
				}
				if stats.IndexLookups != tc.wantLookups {
					t.Fatalf("%s: IndexLookups = %d, want %d (stats=%+v)", tc.name, stats.IndexLookups, tc.wantLookups, stats)
				}
				if tc.wantScanLess && stats.RowsScanned >= stats.RowsTotal {
					t.Fatalf("%s: RowsScanned=%d not less than RowsTotal=%d (stats=%+v)", tc.name, stats.RowsScanned, stats.RowsTotal, stats)
				}
			})
		}
	}

	// Phase 1: Mid-window overlay (before flush).
	idxSnap1, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	plnSnap1, err := plain.Snapshot()
	if err != nil {
		idxSnap1.Close()
		t.Fatal(err)
	}
	verifyAll("mid_window", idxSnap1, plnSnap1)
	idxSnap1.Close()
	plnSnap1.Close()

	// Phase 2: Flush + mutate (updates, deletes, inserts) -> overlay over base.
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := plain.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, delID := range []int{1, 15, 95, 200, 9001} {
		key := fmt.Appendf(nil, "k%05d", delID)
		if _, err := indexed.Delete(key); err != nil {
			t.Fatal(err)
		}
		if _, err := plain.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	putBatchBoth(t, indexed, plain,
		[][]byte{[]byte("k00002"), []byte("k09500")},
		[][]byte{
			[]byte(`{"id":2,"a":"us","b":12,"p":"us","q":"active","r":215,"k1":"us","k2":"active","k3":2,"k4":12}`),
			[]byte(`{"id":9500,"a":"us","b":13,"p":"us","q":"active","r":225,"k1":"us","k2":"active","k3":2,"k4":13}`),
		},
	)

	idxSnap2, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	plnSnap2, err := plain.Snapshot()
	if err != nil {
		idxSnap2.Close()
		t.Fatal(err)
	}
	verifyAll("post_mutate_overlay", idxSnap2, plnSnap2)
	idxSnap2.Close()
	plnSnap2.Close()

	// Phase 3: Flush & reopen from disk.
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := indexed.Close(); err != nil {
		t.Fatal(err)
	}
	reopenFile, err := os.OpenFile(indexedPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenFile.Close()
	reopened, err := durable.Open(reopenFile, indexedOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	idxSnap3, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap3.Close()
	plnSnap3, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plnSnap3.Close()
	verifyAll("reopened", idxSnap3, plnSnap3)
}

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
	sInt := func(n int64) scalar { return scalar{kind: kindNumber, isInt: true, ival: n, num: fmt.Appendf(nil, "%d", n)} }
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
