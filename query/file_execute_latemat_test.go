package query

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func makeLiveLateMatDocs(n int) func(int) []byte {
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	rng := rand.New(rand.NewSource(42))
	urls := make([]string, n)
	for i := range n {
		hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
		urls[i] = fmt.Sprintf("https://%s/v1/items/%08x", hosts[i%len(hosts)], rng.Uint32())
	}
	return func(row int) []byte {
		note := `"ok"`
		if row%5 == 0 {
			note = "null"
		}
		return fmt.Appendf(nil,
			`{"bucket":%d,"id":%d,"note":%s,"tenant":"%s","url":"%s"}`,
			row%16, row, note, tenants[row%len(tenants)], urls[row],
		)
	}
}

func assertResultsEqual(t *testing.T, name string, got, want Result) {
	t.Helper()
	if got.RowCount != want.RowCount || len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: shape mismatch got=(%d rows, %d cols) want=(%d rows, %d cols)",
			name, got.RowCount, len(got.Columns), want.RowCount, len(want.Columns))
	}
	for c := range want.Columns {
		gc, wc := got.Columns[c].Cells[:got.RowCount], want.Columns[c].Cells[:want.RowCount]
		for r := range want.RowCount {
			var gb, wb []byte
			gb = gc[r].AppendJSON(gb[:0])
			wb = wc[r].AppendJSON(wb[:0])
			if string(gb) != string(wb) {
				t.Fatalf("%s: col=%d row=%d got=%s want=%s", name, c, r, gb, wb)
			}
		}
	}
}

func TestLiveLateMatAggAndGroupByParity(t *testing.T) {
	snap, heap := filePackedIntegerExtremaSnapshot(t, 4096,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		makeLiveLateMatDocs(4096),
	)

	cases := []struct {
		name      string
		q         *Query
		zeroAlloc bool
	}{
		{"agg_full", Select(Count(), Count("note"), Sum("id"), Min("id"), Max("id")), true},
		{"agg_sel_1pct", Select(Count(), Count("note"), Sum("id"), Min("id"), Max("id")).
			Where(And(Cmp("id", Ge, 1000), Cmp("id", Le, 1160), Cmp("tenant", Eq, "acme"))), true},
		{"agg_ne_3valued", Select(Count(), Count("note"), Sum("id")).
			Where(And(Cmp("note", Ne, "never"), Cmp("tenant", Ne, "umbrella"))), true},
		{"agg_or_isnull", Select(Count(), Count("note"), Sum("id")).
			Where(Or(IsNull("note"), Cmp("bucket", Eq, 3))), true},
		{"agg_not_isnull_in", Select(Count(), Sum("id")).
			Where(And(Not(IsNull("note")), In("tenant", "acme", "globex"))), true},
		{"agg_like_prefix", Select(Count(), Sum("id")).
			Where(Like("url", "https://api.example.com/%")), true},
		{"agg_empty_0match", Select(Count(), Count("note"), Sum("id"), Min("id"), Max("id")).
			Where(Cmp("id", Eq, 999999)), true},
		{"agg_absent_key", Select(Count(), Sum("id")).
			Where(Cmp("missing_col", Eq, 1)), true},
		{"gb_tenant_asc", Select(Path("tenant"), Count(), Count("note"), Sum("id"), Min("id"), Max("id")).
			GroupBy("tenant").OrderBy("tenant", Asc), true},
		{"gb_tenant_desc_limit", Select(Path("tenant"), Count(), Sum("id")).
			GroupBy("tenant").OrderBy("tenant", Desc).Limit(2), true},
		{"gb_tenant_filtered", Select(Path("tenant"), Count(), Count("note"), Sum("id")).
			Where(And(Cmp("id", Ge, 500), Cmp("id", Le, 2500))).
			GroupBy("tenant").OrderBy("tenant", Asc), true},
		{"gb_note_null_asc", Select(Path("note"), Count(), Sum("id")).
			GroupBy("note").OrderBy("note", Asc), true},
		{"gb_note_null_desc", Select(Path("note"), Count(), Sum("id")).
			GroupBy("note").OrderBy("note", Desc), true},
		{"gb_note_null_asc_first", Select(Path("note"), Count(), Sum("id")).
			GroupBy("note").OrderBy("note", AscNullsFirst), true},
		{"gb_note_null_desc_last", Select(Path("note"), Count(), Sum("id")).
			GroupBy("note").OrderBy("note", DescNullsLast), true},
		{"gb_id_desc_nulls_last", Select(Path("id"), Count(), Sum("id")).
			GroupBy("id").OrderBy("id", DescNullsLast), false},
		{"gb_bucket_for_int", Select(Path("bucket"), Count(), Sum("id"), Min("id"), Max("id")).
			GroupBy("bucket").OrderBy("bucket", Asc), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var want Exec
			if err := tc.q.RunInto(&want, FromSnapshot(heap)); err != nil {
				t.Fatalf("heap err: %v", err)
			}
			defer want.Release()

			var idleCancel CancelFlag
			var got Exec
			got.Options.Workers = 1
			got.Options.Cancel = &idleCancel
			defer got.Release()
			if err := tc.q.RunInto(&got, FromFile(snap)); err != nil {
				t.Fatalf("file err: %v", err)
			}
			assertResultsEqual(t, tc.name, got.Result, want.Result)

			// Verify exact match when LateMat is explicitly disabled too.
			var ref Exec
			ref.Options.Workers = 1
			ref.Options.Cancel = &idleCancel
			defer ref.Release()
			disableLateMatForBench.Store(true)
			err := tc.q.RunInto(&ref, FromFile(snap))
			disableLateMatForBench.Store(false)
			if err != nil {
				t.Fatalf("fallback err: %v", err)
			}
			assertResultsEqual(t, tc.name+"/vs_fallback", got.Result, ref.Result)

			if tc.zeroAlloc {
				// An idle non-nil CancelFlag above keeps unattached scans from
				// triggering PromoteAndRefreshAutoSidecar's debounced background
				// worker (whose allocations would pollute testing.AllocsPerRun).
				// Pin GOMAXPROCS(1) around warm-up + measurement so lateMatScratchPool
				// warms the same P that AllocsPerRun measures.
				prevProcs := runtime.GOMAXPROCS(1)
				defer runtime.GOMAXPROCS(prevProcs)
				for range 3 {
					if err := tc.q.RunInto(&got, FromFile(snap)); err != nil {
						t.Fatal(err)
					}
				}
				allocs := alloctest.PerRun(50, func() {
					if err := tc.q.RunInto(&got, FromFile(snap)); err != nil {
						t.Fatal(err)
					}
				})
				if allocs != 0 {
					t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, allocs)
				}
			}
		})
	}
}

func BenchmarkLiveLateMat(b *testing.B) {
	snap, _ := filePackedIntegerExtremaSnapshot(b, 16384,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		makeLiveLateMatDocs(16384),
	)

	cases := []struct {
		name string
		q    *Query
	}{
		{"agg_full", Select(Count(), Count("note"), Sum("id"), Min("id"), Max("id"))},
		{"agg_sel_1pct", Select(Count(), Count("note"), Sum("id"), Min("id"), Max("id")).
			Where(And(Cmp("id", Ge, 4000), Cmp("id", Le, 4650), Cmp("tenant", Eq, "acme")))},
		{"agg_short_circuit", Select(Count(), Sum("id")).Where(Cmp("id", Eq, 999999))},
		{"agg_sum_text_eq", Select(Count(), Sum("id")).Where(Cmp("tenant", Eq, "acme"))},
		{"agg_sum_int_eq", Select(Count(), Sum("id")).Where(Cmp("bucket", Eq, 3))},
		{"agg_sum_int_ge", Select(Count(), Sum("id")).Where(Cmp("bucket", Ge, 3))},
		{"agg_absent_key", Select(Count(), Sum("id")).Where(Cmp("missing_col", Eq, 1))},
		{"gb_tenant_full", Select(Path("tenant"), Count(), Count("note"), Sum("id"), Min("id"), Max("id")).
			GroupBy("tenant").OrderBy("tenant", Asc)},
		{"gb_tenant_sel_10pct", Select(Path("tenant"), Count(), Count("note"), Sum("id")).
			Where(And(Cmp("id", Ge, 2000), Cmp("id", Le, 3638))).
			GroupBy("tenant").OrderBy("tenant", Asc)},
		{"gb_bucket_full", Select(Path("bucket"), Count(), Sum("id"), Min("id"), Max("id")).
			GroupBy("bucket").OrderBy("bucket", Asc)},
	}

	for _, tc := range cases {
		for _, off := range []bool{false, true} {
			label := "latemat_on"
			if off {
				label = "latemat_off"
			}
			b.Run(tc.name+"/"+label, func(b *testing.B) {
				disableLateMatForBench.Store(off)
				defer disableLateMatForBench.Store(false)
				var e Exec
				e.Options.Workers = 1
				defer e.Release()
				if err := tc.q.RunInto(&e, FromFile(snap)); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := tc.q.RunInto(&e, FromFile(snap)); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
