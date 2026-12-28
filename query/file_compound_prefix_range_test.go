package query

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func openDurablePairForCompoundTest(
	t testing.TB,
	indexes []store.IndexDefinition,
) (indexed, unindexed *durable.Table, indexedPath string, indexedOpts durable.Options) {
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
	indexed, plain *durable.Table,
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
