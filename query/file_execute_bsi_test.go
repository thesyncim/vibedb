package query

import (
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildFileBSITestTable(t testing.TB, rows int) (*durable.Table, *durable.Snapshot, [16]byte) {
	t.Helper()
	dbPath := t.TempDir() + "/qbsi.vjc"
	vsbPath := dbPath + durable.AutoSidecarSuffix
	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	countries := []string{"AU", "BR", "CA", "DE", "ES", "FR", "GB", "IN", "JP", "NL", "SG", "US"}
	plans := []string{"free", "starter", "pro", "team", "enterprise"}
	endpoints := []string{"/api/v1/users", "/api/v1/orders", "/api/v2/events", "/auth/login", "/health/live"}
	rng := rand.New(rand.NewPCG(2026, 42))

	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				cc := countries[rng.IntN(len(countries))]
				pl := plans[rng.IntN(len(plans))]
				ep := endpoints[rng.IntN(len(endpoints))]
				price := rng.IntN(100_000) - 5_000
				var doc []byte
				if i%17 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"plan":%q,"endpoint":%q,"price":%d}`, i, pl, ep, price) // country omitted
				} else if i%23 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"country":null,"plan":%q,"endpoint":%q,"price":null}`, i, pl, ep)
				} else {
					doc = fmt.Appendf(nil, `{"id":%d,"country":%q,"plan":%q,"endpoint":%q,"price":%d}`, i, cc, pl, ep, price)
				}
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
	}
	// Save a matching .vsb1 sidecar before closing and reopening read-write so
	// tryLoadAutoSidecar() succeeds immediately and no debounced autoSidecarWorker
	// goroutine allocates during testing.AllocsPerRun.
	snap0, err := tbl.Snapshot()
	if err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatal(err)
	}
	sb, err := durable.BuildSidecarBundle(snap0, durable.SidecarBundleOptions{
		IntCols:  []string{"/price"},
		DictCols: []string{"/country", "/plan", "/endpoint"},
		MaxCard:  128,
	})
	_ = snap0.Close()
	if err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatal(err)
	}
	if err := durable.SaveSidecarBundle(vsbPath, sb); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	f2, err := os.OpenFile(dbPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f2.Close() })
	reopened, err := durable.Open(f2, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	snap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return reopened, snap, sb.Identity.StoreID
}

func assertBSIResultsEqual(t *testing.T, name string, got, want *Result) {
	t.Helper()
	if got.RowCount != want.RowCount {
		t.Fatalf("%s: RowCount got %d want %d", name, got.RowCount, want.RowCount)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: cols got %d want %d", name, len(got.Columns), len(want.Columns))
	}
	for r := range got.RowCount {
		for c := range len(got.Columns) {
			gc := got.Columns[c].Cells[r]
			wc := want.Columns[c].Cells[r]
			if gc.Kind() != wc.Kind() {
				t.Fatalf("%s [%d,%d]: kind got %v want %v (g=%v w=%v)", name, r, c, gc.Kind(), wc.Kind(), gc, wc)
			}
			switch gc.Kind() {
			case TypeNumber:
				gi, gok := gc.Int64()
				wi, wok := wc.Int64()
				if gok != wok || gi != wi {
					t.Fatalf("%s [%d,%d]: int got (%d,%v) want (%d,%v)", name, r, c, gi, gok, wi, wok)
				}
			case TypeString:
				gt, gok := gc.Text()
				wt, wok := wc.Text()
				if gok != wok || gt != wt {
					t.Fatalf("%s [%d,%d]: text got (%q,%v) want (%q,%v)", name, r, c, gt, gok, wt, wok)
				}
			case TypeNull:
			default:
				t.Fatalf("%s [%d,%d]: unexpected kind %v", name, r, c, gc.Kind())
			}
		}
	}
}

func TestFileBSIQueryParityAndStaleness(t *testing.T) {
	const rows = 8192
	tbl, snap, _ := buildFileBSITestTable(t, rows)
	bundle, err := BuildFileBSIBundle(snap, []string{"/price"}, []string{"/country", "/plan", "/endpoint"}, 128)
	if err != nil {
		t.Fatal(err)
	}
	defer DetachFileBSI(snap)

	queries := []struct {
		name string
		q    *Query
	}{
		{
			"scalar_count_sum_compound",
			Select(Count(), Sum("price"), Min("price"), Max("price")).
				Where(And(
					In("country", "BR", "DE", "US"),
					Like("endpoint", "/api/v1/%"),
					Cmp("price", Ge, 1000),
					Cmp("price", Le, 50000),
				)),
		},
		{
			"scalar_empty_match",
			Select(Count(), Sum("price"), Min("price"), Max("price")).
				Where(Cmp("country", Eq, "ZZ")),
		},
		{
			"scalar_unfiltered",
			Select(Count(), Sum("price")),
		},
		{
			"groupby_country_count_sum_asc",
			Select(Path("country"), Count(), Sum("price")).
				GroupBy("country").
				OrderBy("country", Asc),
		},
		{
			"groupby_country_filtered_desc_nf_limit",
			Select(Path("country"), Count(), Sum("price")).
				Where(And(Cmp("plan", Eq, "pro"), Cmp("price", Ge, 0))).
				GroupBy("country").
				OrderBy("country", Desc).
				Limit(5),
		},
		{
			"topk_price_desc_nulls_last",
			Select(Path("price")).
				OrderBy("price", DescNullsLast).
				Limit(10),
		},
		{
			"topk_price_asc_nulls_first_filtered",
			Select(Path("price")).
				Where(Cmp("country", Eq, "US")).
				OrderBy("price", AscNullsFirst).
				Limit(12),
		},
		{
			"topk_limit_0",
			Select(Path("price")).OrderBy("price", Desc).Limit(0),
		},
	}

	var execBase, execBSI Exec
	for _, tc := range queries {
		// Baseline without BSI attached.
		DetachFileBSI(snap)
		if err := tc.q.RunInto(&execBase, FromFile(snap)); err != nil {
			t.Fatalf("%s baseline: %v", tc.name, err)
		}
		// Live BSI dispatch!
		AttachFileBSI(snap, bundle)
		if err := tc.q.RunInto(&execBSI, FromFile(snap)); err != nil {
			t.Fatalf("%s bsi: %v", tc.name, err)
		}
		assertBSIResultsEqual(t, tc.name, &execBSI.Result, &execBase.Result)
	}

	// Staleness fail-closed: mutate table -> new snapshot MUST NOT use old bundle.
	if err := tbl.Update(func(batch *durable.WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":999999,"country":"ZZ","plan":"pro","endpoint":"/api/v1/users","price":999999}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if lookupFileBSI(snap2) != nil {
		t.Fatal("stale FileBSIBundle matched mutated snapshot")
	}
	qCheck := Select(Count()).Where(Cmp("country", Eq, "ZZ"))
	if err := qCheck.RunInto(&execBSI, FromFile(snap2)); err != nil {
		t.Fatal(err)
	}
	if n, ok := execBSI.Result.Columns[0].Cells[0].Int64(); !ok || n != 1 {
		t.Fatalf("stale query returned (%d,%v), want (1,true)", n, ok)
	}
}

func TestFileBSIQueryZeroAllocs(t *testing.T) {
	// 12,288 rows puts VRP1 bit-slices above vrpMaxArr (4,096) into zero-copy
	// RoaringBitmap mode so all three BSI query shapes stay on the BSI lane.
	const rows = 12288
	_, snap, _ := buildFileBSITestTable(t, rows)
	bundle, err := BuildFileBSIBundle(snap, []string{"/price"}, []string{"/country", "/plan", "/endpoint"}, 128)
	if err != nil {
		t.Fatal(err)
	}
	AttachFileBSI(snap, bundle)
	defer DetachFileBSI(snap)

	src := FromFile(snap)
	var e Exec
	queries := []struct {
		name string
		q    *Query
	}{
		{
			"CompoundCountSum",
			Select(Count(), Sum("price")).
				Where(And(
					In("country", "BR", "DE", "US"),
					Like("endpoint", "/api/v1/%"),
					Cmp("price", Ge, 1000),
					Cmp("price", Le, 50000),
				)),
		},
		{
			"GroupByCountrySum",
			Select(Path("country"), Count(), Sum("price")).
				GroupBy("country").
				OrderBy("country", Asc),
		},
		{
			"TopK10Price",
			Select(Path("price")).
				OrderBy("price", DescNullsLast).
				Limit(10),
		},
	}
	// Pin GOMAXPROCS(1) around both warm-up and AllocsPerRun so
	// the bundle scratch pool warms the same P that testing.AllocsPerRun measures.
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	for _, tc := range queries {
		// Warm query compilation, Result slabs, and pooled scratch.
		for range 3 {
			if err := tc.q.RunInto(&e, src); err != nil {
				t.Fatalf("%s warm: %v", tc.name, err)
			}
		}
		if a := alloctest.PerRun(50, func() {
			if err := tc.q.RunInto(&e, src); err != nil {
				t.Fatal(err)
			}
		}); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func BenchmarkFileBSIQuery(b *testing.B) {
	const rows = 32768
	_, snap, _ := buildFileBSITestTable(b, rows)
	bundle, err := BuildFileBSIBundle(snap, []string{"/price"}, []string{"/country", "/plan", "/endpoint"}, 128)
	if err != nil {
		b.Fatal(err)
	}
	defer DetachFileBSI(snap)
	src := FromFile(snap)

	queries := []struct {
		name string
		q    *Query
	}{
		{
			"CompoundCountSum",
			Select(Count(), Sum("price")).
				Where(And(
					In("country", "BR", "DE", "US"),
					Like("endpoint", "/api/v1/%"),
					Cmp("price", Ge, 1000),
					Cmp("price", Le, 50000),
				)),
		},
		{
			"GroupByCountrySum",
			Select(Path("country"), Count(), Sum("price")).
				GroupBy("country").
				OrderBy("country", Asc),
		},
		{
			"TopK10Price",
			Select(Path("price")).
				OrderBy("price", DescNullsLast).
				Limit(10),
		},
	}

	var e Exec
	for _, tc := range queries {
		b.Run(tc.name+"_BSI", func(b *testing.B) {
			AttachFileBSI(snap, bundle)
			_ = tc.q.RunInto(&e, src)
			b.ReportAllocs()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"_Fallback", func(b *testing.B) {
			DetachFileBSI(snap)
			_ = tc.q.RunInto(&e, src)
			b.ReportAllocs()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func buildFileBSIVCC1TestTable(t testing.TB, rows int) (*durable.Table, *durable.Snapshot, *durable.SidecarBundle) {
	t.Helper()
	dir := t.TempDir()
	dbPath := dir + "/vcc1q.vjc"
	vsbPath := dbPath + durable.AutoSidecarSuffix
	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	countries := []string{"AU", "BR", "CA", "DE", "ES", "FR", "GB", "IN", "JP", "NL", "SG", "US"}
	currencies := []string{"AUD", "BRL", "CAD", "EUR", "EUR", "EUR", "GBP", "INR", "JPY", "EUR", "SGD", "USD"}
	endpoints := []string{"/api/v1/users", "/api/v1/orders", "/auth/login", "/health/live"}
	services := []string{"core", "core", "auth", "edge"}
	rng := rand.New(rand.NewPCG(909, 101))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				ci := rng.IntN(len(countries))
				ei := rng.IntN(len(endpoints))
				cur := currencies[ci]
				if i%250 == 0 {
					cur = "USD"
				}
				price := rng.IntN(100_000) - 5_000
				doc := fmt.Appendf(nil, `{"id":%d,"country":%q,"currency":%q,"endpoint":%q,"service":%q,"price":%d}`, i, countries[ci], cur, endpoints[ei], services[ei], price)
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Save the bundle at tbl.AutoSidecarPath() BEFORE closing and reopening so
	// tryLoadAutoSidecar() finds a matching .vsb1 immediately and never spawns a
	// debounced autoSidecarWorker goroutine during testing.AllocsPerRun.
	snap0, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sb, err := durable.BuildSidecarBundle(snap0, durable.SidecarBundleOptions{
		IntCols:   []string{"/price"},
		DictCols:  []string{"/country", "/endpoint"},
		FDPairs:   [][2]string{{"/country", "/currency"}, {"/endpoint", "/service"}},
		MaxCard:   128,
		MaxExcPct: 5,
	})
	_ = snap0.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := durable.SaveSidecarBundle(vsbPath, sb); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	f2, err := os.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f2.Close() })
	reopened, err := durable.Open(f2, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	snap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	reloaded, err := durable.OpenSidecarBundleMmap(vsbPath, snap)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reloaded.Close() })
	return reopened, snap, reloaded
}

func TestFileBSIVCC1FDQueryParityAndZeroAllocs(t *testing.T) {
	_, snap, sb := buildFileBSIVCC1TestTable(t, 8192)
	bundle := FileBSIBundleFromSidecar(sb)
	defer DetachFileBSI(snap)
	src := FromFile(snap)

	queries := []struct {
		name string
		q    *Query
	}{
		{"fd_eq_count_sum", Select(Count(), Sum("price")).Where(Cmp("currency", Eq, "EUR"))},
		{"pure_fd_compound_range", Select(Count(), Sum("price")).
			Where(And(Cmp("service", Eq, "core"), Cmp("price", Ge, 1000), Cmp("price", Le, 50000)))},
		{"fd_compound_range", Select(Count(), Sum("price"), Min("price"), Max("price")).
			Where(And(Cmp("currency", Eq, "EUR"), Cmp("price", Ge, 1000), Cmp("price", Le, 50000)))},
		{"fd_groupby_country", Select(Path("country"), Count(), Sum("price")).
			Where(Cmp("currency", Eq, "EUR")).GroupBy("country").OrderBy("country", Asc)},
		{"fd_topk_price", Select(Path("price")).
			Where(Cmp("currency", Eq, "EUR")).OrderBy("price", DescNullsLast).Limit(10)},
	}

	// Run the warm zero-alloc gate BEFORE unattached baseline scans, because
	// an unattached scan triggers PromoteAndRefreshAutoSidecar's debounced
	// background worker whose allocations would pollute process-wide
	// testing.AllocsPerRun (MemStats.Mallocs). Pin GOMAXPROCS(1) around both
	// the warm-up and AllocsPerRun so the bundle scratch pool warms the same P that
	// testing.AllocsPerRun measures (preventing a cold 850 KiB pool miss inside
	// AllocsPerRun's warm-up from triggering an async GC mid-measurement).
	var eBase, eVCC Exec
	AttachFileBSI(snap, bundle)
	func() {
		prev := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prev)
		for _, tc := range queries {
			for range 3 {
				if err := tc.q.RunInto(&eVCC, src); err != nil {
					t.Fatal(err)
				}
			}
			if a := alloctest.PerRun(50, func() {
				if err := tc.q.RunInto(&eVCC, src); err != nil {
					t.Fatal(err)
				}
			}); a != 0 {
				t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
			}
		}
	}()

	for _, tc := range queries {
		DetachFileBSI(snap)
		if err := tc.q.RunInto(&eBase, src); err != nil {
			t.Fatalf("%s base: %v", tc.name, err)
		}
		AttachFileBSI(snap, bundle)
		if err := tc.q.RunInto(&eVCC, src); err != nil {
			t.Fatalf("%s vcc: %v", tc.name, err)
		}
		assertBSIResultsEqual(t, tc.name, &eVCC.Result, &eBase.Result)
	}
}

func BenchmarkFileBSIVCC1FD(b *testing.B) {
	_, snap, sb := buildFileBSIVCC1TestTable(b, 32768)
	bundle := FileBSIBundleFromSidecar(sb)
	defer DetachFileBSI(snap)
	src := FromFile(snap)
	q := Select(Count(), Sum("price")).Where(And(Cmp("currency", Eq, "EUR"), Cmp("price", Ge, 1000), Cmp("price", Le, 50000)))
	qPure := Select(Count(), Sum("price")).Where(And(Cmp("service", Eq, "core"), Cmp("price", Ge, 1000), Cmp("price", Le, 50000)))
	var e Exec

	b.Run("VCC1_PureFD_SQL_Mmap", func(b *testing.B) {
		AttachFileBSI(snap, bundle)
		_ = qPure.RunInto(&e, src)
		b.ReportAllocs()
		for b.Loop() {
			if err := qPure.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VCC1_PureFD_Fallback", func(b *testing.B) {
		DetachFileBSI(snap)
		_ = qPure.RunInto(&e, src)
		b.ReportAllocs()
		for b.Loop() {
			if err := qPure.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VCC1_FD_SQL_Mmap", func(b *testing.B) {
		AttachFileBSI(snap, bundle)
		_ = q.RunInto(&e, src)
		b.ReportAllocs()
		for b.Loop() {
			if err := q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Fallback_SQL", func(b *testing.B) {
		DetachFileBSI(snap)
		_ = q.RunInto(&e, src)
		b.ReportAllocs()
		for b.Loop() {
			if err := q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
	})
}
