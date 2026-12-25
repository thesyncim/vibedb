package query

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestInMultiProbeAndLeftmostPrefixParityAcrossLifecycle(t *testing.T) {
	indexed, plain, indexedPath, indexedOpts := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_single", Paths: []string{"/tag"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
		{Name: "idx_abcd", Paths: []string{"/k1", "/k2", "/k3", "/k4"}},
		{Name: "uq_quad", Paths: []string{"/a", "/b", "/k3", "/k4"}, Unique: true},
	})

	// Also build an identical heap store.Table to verify heap IN multi-probe
	// (single-col and full-arity composite exact IN) parity alongside durable.
	heapColl := new(store.Table)
	for _, def := range []store.IndexDefinition{
		{Name: "idx_single", Paths: []string{"/tag"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
	} {
		if _, err := heapColl.CreateIndex(def); err != nil {
			t.Fatal(err)
		}
		if _, err := heapColl.BackfillIndex(def.Name, 1<<20); err != nil {
			t.Fatal(err)
		}
	}

	var keys, docs [][]byte
	srcRefs := []string{"CC:ART_1097", "CT:ART_387", "CPC:ART_50", "CRP:ART_10", "CIRS:ART_44"}
	rels := []string{"ALTERA", "REVOGA", "ADITA", "INTERPRETA"}
	id := 0
	for si, src := range srcRefs {
		for rank := 1; rank <= 12; rank++ {
			for _, rel := range rels {
				id++
				key := fmt.Appendf(nil, "row_%05d", id)
				doc := fmt.Appendf(
					nil,
					`{"id":%d,"tag":"t_%03d","a":%q,"b":%d,"p":"diploma","q":%d,"r":%q,"k1":%q,"k2":%q,"k3":%d,"k4":%d}`,
					id, id%300, src, rank, si+1, rel, src, rel, rank%4, id,
				)
				keys = append(keys, key)
				docs = append(docs, doc)
				if _, err := heapColl.Put(string(key), doc); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	// Add sparse/NULL/container edge rows (note: uq_quad permits missing /k3,/k4
	// and rejects containers only in its own columns, so keep /k3,/k4 scalar or absent).
	edgeDocs := []string{
		`{"id":9001,"tag":"t_null","a":"CC:ART_1097","b":null,"p":"diploma","q":1,"r":null,"k1":"CC:ART_1097","k2":"ALTERA"}`,
		`{"id":9002,"tag":"t_miss","a":"CC:ART_1097","p":"diploma","q":1,"k1":"CC:ART_1097","k2":"ALTERA"}`,
		`{"id":9003,"tag":"t_arr","a":"CT:ART_387","b":1,"p":"diploma","q":2,"r":[1,2],"k1":"CT:ART_387","k2":"REVOGA"}`,
		`{"id":9004,"tag":null,"a":"CT:ART_387","p":"diploma","q":2,"k1":"CT:ART_387"}`,
		`{"id":9005,"a":"CC:ART_1097","b":2,"p":"diploma","q":1,"r":"ALTERA","k1":"CC:ART_1097"}`,
	}
	for i, d := range edgeDocs {
		key := fmt.Appendf(nil, "edge_%02d", i+1)
		keys = append(keys, key)
		docs = append(docs, []byte(d))
		if _, err := heapColl.Put(string(key), []byte(d)); err != nil {
			t.Fatal(err)
		}
	}
	putBatchBoth(t, indexed, plain, keys, docs)

	// Verify heap parity on single-col IN and full-arity compound IN.
	heapSnap, _ := heapColl.Snapshot()
	for _, htc := range []struct {
		name        string
		sql         string
		args        []any
		wantLookups int
	}{
		{"heap_single_in", `SELECT id FROM t WHERE tag IN (?, ?, ?) ORDER BY id`, []any{"t_001", "t_010", "t_001"}, 2},
		{"heap_compound_2col_in", `SELECT id FROM t WHERE a = ? AND b IN (?, ?, ?) ORDER BY id`, []any{"CC:ART_1097", 1, 5, 1}, 2},
		{"heap_compound_leading_in_trailing_eq", `SELECT id FROM t WHERE a IN (?, ?) AND b = ? ORDER BY id`, []any{"CC:ART_1097", "CT:ART_387", 2}, 2},
		{"heap_compound_3col_in", `SELECT id FROM t WHERE p = ? AND q = ? AND r IN (?, ?) ORDER BY id`, []any{"diploma", 1, "ALTERA", "REVOGA"}, 2},
		{"heap_compound_count_in", `SELECT COUNT(*) FROM t WHERE a = ? AND b IN (?, ?)`, []any{"CC:ART_1097", 1, 2}, 2},
		{"heap_empty_null_in", `SELECT id FROM t WHERE a = ? AND b IN (?, ?) ORDER BY id`, []any{"CC:ART_1097", nil, nil}, 0},
	} {
		t.Run(htc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(htc.sql)
			if err != nil {
				t.Fatal(err)
			}
			plnSnap, err := plain.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer plnSnap.Close()
			var wantExec, gotExec Exec
			if _, err := stmt.RunInto(&wantExec, FromFile(plnSnap), htc.args); err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.RunInto(&gotExec, FromSnapshot(heapSnap), htc.args); err != nil {
				t.Fatal(err)
			}
			if resultKey(gotExec.Result) != resultKey(wantExec.Result) {
				t.Fatalf("heap mismatch: got %s want %s", resultKey(gotExec.Result), resultKey(wantExec.Result))
			}
			if gotExec.Workspace.storeIndexProbes != htc.wantLookups {
				t.Fatalf("heap storeIndexProbes=%d, want %d", gotExec.Workspace.storeIndexProbes, htc.wantLookups)
			}
		})
	}

	// Build a 260-item IN list (> maxCompoundInProbes=256) to verify clean fallback.
	manyPlaceholders := strings.TrimSuffix(strings.Repeat("?,", 260), ",")
	manyTags := make([]any, 260)
	manyInts := make([]any, 260)
	for i := range 260 {
		manyTags[i] = fmt.Sprintf("t_%03d", i)
		manyInts[i] = i + 1
	}

	verifyPhase := func(phase string, idxSnap, plnSnap *durable.Snapshot) {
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
			// 1. LexSimplex core shapes:
			{
				name:         "lexsimplex_legal_edges_2of3_prefix",
				sql:          `SELECT id, r FROM t WHERE p = 'diploma' AND q = ? ORDER BY id`,
				args:         []any{1},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "lexsimplex_official_table_1of2_prefix_prefers_narrow_over_unique4",
				sql:          `SELECT id, a, b FROM t WHERE a = ? ORDER BY id`,
				args:         []any{"CC:ART_1097"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "lexsimplex_expand_correlated_in_plus_range",
				sql:          `SELECT id, a, b FROM t WHERE a IN (?, ?) AND b <= 6 ORDER BY id`,
				args:         []any{"CC:ART_1097", "CT:ART_387"},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			// 2. 4-column prefix lengths (1-of-4, 2-of-4, 3-of-4, full 4-of-4):
			{
				name:         "4col_1of4_prefix",
				sql:          `SELECT id FROM t WHERE k1 = ? ORDER BY id`,
				args:         []any{"CC:ART_1097"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "4col_2of4_prefix",
				sql:          `SELECT id FROM t WHERE k1 = ? AND k2 = ? ORDER BY id`,
				args:         []any{"CC:ART_1097", "ALTERA"},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "4col_3of4_prefix",
				sql:          `SELECT id FROM t WHERE k1 = ? AND k2 = ? AND k3 = ? ORDER BY id`,
				args:         []any{"CC:ART_1097", "ALTERA", 1},
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
			{
				name:         "4col_prefix2_in_col3",
				sql:          `SELECT id FROM t WHERE k1 = ? AND k2 = ? AND k3 IN (?, ?) ORDER BY id`,
				args:         []any{"CC:ART_1097", "ALTERA", 0, 2},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			// 3. Multi-probe IN shapes:
			{
				name:         "single_col_in_with_duplicates",
				sql:          `SELECT id FROM t WHERE tag IN (?, ?, ?, ?) ORDER BY id`,
				args:         []any{"t_001", "t_010", "t_001", "t_050"},
				wantBounded:  true,
				wantLookups:  3,
				wantScanLess: true,
			},
			{
				name:         "single_col_in_with_null_member",
				sql:          `SELECT id FROM t WHERE tag IN (?, ?, ?) ORDER BY id`,
				args:         []any{"t_001", nil, "t_010"},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "single_col_in_all_null",
				sql:          `SELECT id FROM t WHERE tag IN (?, ?) ORDER BY id`,
				args:         []any{nil, nil},
				wantBounded:  true,
				wantLookups:  0,
				wantScanLess: true,
			},
			{
				name:         "compound_leading_col_in_only",
				sql:          `SELECT id FROM t WHERE a IN (?, ?, ?) ORDER BY id`,
				args:         []any{"CC:ART_1097", "CT:ART_387", "CC:ART_1097"},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "compound_leading_in_plus_trailing_eq",
				sql:          `SELECT id FROM t WHERE a IN (?, ?) AND b = ? ORDER BY id`,
				args:         []any{"CC:ART_1097", "CT:ART_387", 3},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "compound_3col_prefix1_in_col2_plus_range_col3",
				sql:          `SELECT id FROM t WHERE p = 'diploma' AND q IN (?, ?) AND r <= 'INTERPRETA' ORDER BY id`,
				args:         []any{1, 2},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "compound_2col_count_exact_in",
				sql:          `SELECT COUNT(*) FROM t WHERE a = ? AND b IN (?, ?)`,
				args:         []any{"CC:ART_1097", 1, 2},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "compound_2col_in_with_null_in_list",
				sql:          `SELECT id FROM t WHERE a = ? AND b IN (?, ?, ?) ORDER BY id`,
				args:         []any{"CC:ART_1097", 1, nil, 2},
				wantBounded:  true,
				wantLookups:  2,
				wantScanLess: true,
			},
			{
				name:         "compound_2col_in_all_null_empty",
				sql:          `SELECT id FROM t WHERE a = ? AND b IN (?) ORDER BY id`,
				args:         []any{"CC:ART_1097", nil},
				wantBounded:  true,
				wantLookups:  0,
				wantScanLess: true,
			},
			// 4. Bounded > 256 IN handling:
			{
				// Single-column index still handles 260 items with constant 3-buffer ping-pong!
				name:        "single_col_in_260_items",
				sql:         `SELECT id FROM t WHERE tag IN (` + manyPlaceholders + `) ORDER BY id`,
				args:        manyTags,
				wantBounded: true,
				wantLookups: 260,
			},
			{
				// Leading compound IN with >256 items declines cleanly to full scan.
				name:        "compound_leading_in_260_declines",
				sql:         `SELECT id FROM t WHERE a IN (` + manyPlaceholders + `) ORDER BY id`,
				args:        manyTags,
				wantBounded: false,
				wantLookups: 0,
			},
			{
				// a = ? AND b IN (260 items): b IN exceeds maxCompoundInProbes, so planner
				// gracefully falls back to 1-col prefix scan on a = ? (1 lookup!).
				name:         "compound_prefix_eq_plus_260_in_falls_back_to_prefix",
				sql:          `SELECT id FROM t WHERE a = ? AND b IN (` + manyPlaceholders + `) ORDER BY id`,
				args:         append([]any{"CC:ART_1097"}, manyInts...),
				wantBounded:  true,
				wantLookups:  1,
				wantScanLess: true,
			},
		}

		for _, tc := range cases {
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				_, stats := runSQLPairParity(t, idxSnap, plnSnap, tc.sql, tc.args...)
				if stats.IndexBounded != tc.wantBounded {
					t.Fatalf("%s: IndexBounded=%v want %v (stats=%+v)", tc.name, stats.IndexBounded, tc.wantBounded, stats)
				}
				if stats.IndexLookups != tc.wantLookups {
					t.Fatalf("%s: IndexLookups=%d want %d (stats=%+v)", tc.name, stats.IndexLookups, tc.wantLookups, stats)
				}
				if tc.wantScanLess && stats.RowsScanned >= stats.RowsTotal {
					t.Fatalf("%s: RowsScanned=%d not less than RowsTotal=%d", tc.name, stats.RowsScanned, stats.RowsTotal)
				}
			})
		}
	}

	// Phase 1: Mid-window overlay.
	snap1, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	pln1, err := plain.Snapshot()
	if err != nil {
		snap1.Close()
		t.Fatal(err)
	}
	verifyPhase("overlay", snap1, pln1)
	snap1.Close()
	pln1.Close()

	// Phase 2: Flush, mutate (delete + update + insert), verify overlay over base.
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := plain.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, dk := range [][]byte{[]byte("row_00001"), []byte("edge_01"), []byte("row_00060")} {
		if _, err := indexed.Delete(dk); err != nil {
			t.Fatal(err)
		}
		if _, err := plain.Delete(dk); err != nil {
			t.Fatal(err)
		}
	}
	putBatchBoth(t, indexed, plain,
		[][]byte{[]byte("row_00002"), []byte("edge_06")},
		[][]byte{
			[]byte(`{"id":2,"tag":"t_001","a":"CT:ART_387","b":4,"p":"diploma","q":2,"r":"ADITA","k1":"CT:ART_387","k2":"ADITA","k3":0,"k4":2}`),
			[]byte(`{"id":9006,"tag":"t_new","a":"CC:ART_1097","p":"diploma","q":1,"r":{"nested":true},"k1":"CC:ART_1097"}`),
		},
	)
	snap2, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	pln2, err := plain.Snapshot()
	if err != nil {
		snap2.Close()
		t.Fatal(err)
	}
	verifyPhase("mutated", snap2, pln2)
	snap2.Close()
	pln2.Close()

	// Phase 3: Flush, Close, offline Verify, Reopen, verify parity.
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
	report, err := durable.Verify(reopenFile)
	if err != nil {
		t.Fatalf("durable.Verify error: %v", err)
	}
	if !report.OK() {
		t.Fatalf("durable.Verify failed: %+v", report.Findings)
	}
	reopened, err := durable.Open(reopenFile, indexedOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	snap3, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap3.Close()
	pln3, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer pln3.Close()
	verifyPhase("reopened", snap3, pln3)
}

func TestZeroAllocWarmPrefixAndInMultiProbe(t *testing.T) {
	indexed, _, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_tag", Paths: []string{"/tag"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_pqr", Paths: []string{"/p", "/q", "/r"}},
	})
	heapColl := new(store.Table)
	for _, def := range []store.IndexDefinition{
		{Name: "idx_tag", Paths: []string{"/tag"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
	} {
		if _, err := heapColl.CreateIndex(def); err != nil {
			t.Fatal(err)
		}
		if _, err := heapColl.BackfillIndex(def.Name, 1<<20); err != nil {
			t.Fatal(err)
		}
	}

	keys := make([][]byte, 256)
	docs := make([][]byte, 256)
	for i := range 256 {
		keys[i] = fmt.Appendf(nil, "k%04d", i)
		docs[i] = fmt.Appendf(
			nil,
			`{"id":%d,"tag":"t%02d","a":"g%d","b":%d,"p":"diploma","q":%d,"r":"rel_%d"}`,
			i, i%32, i%8, i%16, i%16, i%4,
		)
		if _, err := heapColl.Put(string(keys[i]), docs[i]); err != nil {
			t.Fatal(err)
		}
	}
	batchSize := indexed.MaxBatchDocuments()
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
			t.Fatal(err)
		}
	}
	if err := indexed.Flush(); err != nil {
		t.Fatal(err)
	}

	durableSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer durableSnap.Close()
	heapSnap, _ := heapColl.Snapshot()

	in16 := make([]any, 16)
	for i := range 16 {
		in16[i] = fmt.Sprintf("t%02d", i)
	}

	durableCases := []struct {
		name string
		q    *Query
	}{
		{"durable_bare_1of2_prefix", Select(Path("id")).Where(Cmp("a", Eq, "g3"))},
		{"durable_bare_2of3_prefix", Select(Path("id")).Where(And(Cmp("p", Eq, "diploma"), Cmp("q", Eq, 5)))},
		{"durable_single_in_16", Select(Path("id")).Where(In("tag", in16...))},
		{"durable_compound_leading_in", Select(Path("id")).Where(In("a", "g1", "g3", "g5"))},
		{"durable_compound_in_plus_range", Select(Path("id")).Where(And(In("a", "g1", "g3"), Cmp("b", Le, 6)))},
		{"durable_compound_exact_in", Select(Path("id")).Where(And(Cmp("a", Eq, "g3"), In("b", 3, 11)))},
	}

	var session durable.IndexSession
	var w Workspace
	for _, tc := range durableCases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.q.compiled()
			if err != nil {
				t.Fatal(err)
			}
			// Warm twice so all scratch buffers reach steady-state capacity.
			for range 2 {
				masks, err := p.fileCandidateMasks(durableSnap, &session, &w)
				if err != nil || len(masks) == 0 {
					t.Fatalf("warm %s: masks=%v err=%v", tc.name, masks, err)
				}
			}
			allocs := alloctest.PerRun(100, func() {
				masks, err := p.fileCandidateMasks(durableSnap, &session, &w)
				if err != nil || len(masks) == 0 {
					panic("warm probe failed")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}

	heapCases := []struct {
		name string
		q    *Query
	}{
		{"heap_single_in_16", Select(Path("id")).Where(In("tag", in16...))},
		{"heap_compound_exact_in", Select(Path("id")).Where(And(Cmp("a", Eq, "g3"), In("b", 3, 11)))},
	}
	for _, tc := range heapCases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.q.compiled()
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				masks, err := p.storeCandidateMasks(heapSnap, &w)
				if err != nil || len(masks) == 0 {
					t.Fatalf("warm %s: masks=%v err=%v", tc.name, masks, err)
				}
			}
			allocs := alloctest.PerRun(100, func() {
				masks, err := p.storeCandidateMasks(heapSnap, &w)
				if err != nil || len(masks) == 0 {
					panic("warm heap probe failed")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}
