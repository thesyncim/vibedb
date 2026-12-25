package query

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildAutoSidecarQueryTable(tb testing.TB, rows int) (dbPath string, tbl *durable.Table, f *os.File) {
	tb.Helper()
	dbPath = filepath.Join(tb.TempDir(), "orders_auto.vjc")
	var err error
	f, err = os.Create(dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	tbl, err = durable.Create(f, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	statuses := []string{"ok", "ok_fast", "warn", "err"}
	rng := rand.New(rand.NewPCG(77, 88))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				doc := fmt.Appendf(nil,
					`{"id":%d,"amount":%d,"score":%d,"country":%q,"status":%q}`,
					i, 10+rng.IntN(1000), rng.IntN(100000),
					countries[i%len(countries)], statuses[i%len(statuses)],
				)
				if err := b.Put(fmt.Appendf(nil, "k%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	tbl.PromoteOLAP()
	if err := tbl.Flush(); err != nil {
		tb.Fatal(err)
	}
	return dbPath, tbl, f
}

func TestAutoSidecarDemandPromotionOnSQL(t *testing.T) {
	const rows = 2048
	dbPath := filepath.Join(t.TempDir(), "demand_olap.vjc")
	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = tbl.Close()
		_ = f.Close()
	}()
	countries := []string{"BR", "DE", "US"}
	rng := rand.New(rand.NewPCG(9, 10))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				doc := fmt.Appendf(nil, `{"id":%d,"amount":%d,"country":%q}`, i, 1+rng.IntN(500), countries[i%len(countries)])
				if err := b.Put(fmt.Appendf(nil, "k%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dbPath + durable.AutoSidecarSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected no .vsb1 sidecar before first analytical SQL query, err=%v", err)
	}

	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	var exec Exec
	q := Select(Count(), Sum("amount")).Where(Cmp("country", Eq, "US"))
	if err := q.RunInto(&exec, FromFile(&snap)); err != nil {
		snap.Close()
		t.Fatal(err)
	}
	snap.Close()

	// Wait briefly for the debounced background refresh triggered by the SQL query.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if tbl.AutoSidecarBundle() != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if tbl.AutoSidecarBundle() == nil {
		t.Fatal("expected first analytical SQL query to promote table and build .vsb1 sidecar")
	}
	if _, err := os.Stat(dbPath + durable.AutoSidecarSuffix); err != nil {
		t.Fatalf("expected .vsb1 persisted after SQL promotion: %v", err)
	}
}

func TestAutoSidecarDefaultSQLDispatchAndParity(t *testing.T) {
	const rows = 4096
	dbPath, tbl, f := buildAutoSidecarQueryTable(t, rows)
	// Close and reopen without ANY BuildFileBSIBundle / AttachFileBSI call.
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	rf, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	rt, err := durable.Open(rf, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}

	var snap durable.Snapshot
	if err := rt.SnapshotInto(&snap); err != nil {
		_ = rt.Close()
		t.Fatal(err)
	}
	if snap.AutoSidecarBundle() == nil {
		snap.Close()
		_ = rt.Close()
		t.Fatal("expected reopened table to have auto-loaded VSB1 sidecar")
	}

	queries := []struct {
		name string
		q    *Query
	}{
		{
			"count_sum_eq",
			Select(Count(), Sum("amount"), Min("amount"), Max("amount")).
				Where(Cmp("country", Eq, "US")),
		},
		{
			"count_sum_compound",
			Select(Count(), Sum("amount")).
				Where(And(Cmp("country", Eq, "US"), Cmp("amount", Ge, 500))),
		},
		{
			"groupby_country",
			Select(Path("country"), Count(), Sum("amount")).
				GroupBy("country").
				OrderBy("country", Asc),
		},
		{
			"topk_score_desc",
			Select(Path("score")).
				OrderBy("score", DescNullsLast).
				Limit(10),
		},
		{
			"like_prefix",
			Select(Count(), Sum("amount")).
				Where(Like("status", "ok%")),
		},
	}

	src := FromFile(&snap)
	var execAuto, execRef Exec
	var cf CancelFlag
	execRef.Options.Cancel = &cf // bypasses auto-wire BSI path for reference scan
	for _, tc := range queries {
		if err := tc.q.RunInto(&execAuto, src); err != nil {
			t.Fatalf("auto RunInto(%s): %v", tc.name, err)
		}
		if lookupFileBSI(&snap) == nil {
			t.Fatalf("expected auto-wire to attach FileBSIBundle for %s", tc.name)
		}
		if err := tc.q.RunInto(&execRef, src); err != nil {
			t.Fatalf("ref RunInto(%s): %v", tc.name, err)
		}
		assertBSIResultsEqual(t, tc.name, &execAuto.Result, &execRef.Result)
	}

	// Verify warm full-query execution via auto-wired VSB1 allocates 0 times.
	qHot := queries[1].q
	if err := qHot.RunInto(&execAuto, src); err != nil {
		t.Fatal(err)
	}
	if a := alloctest.PerRun(50, func() {
		if err := qHot.RunInto(&execAuto, src); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("warm auto-wired VSB1 query allocated %.2f times, want 0", a)
	}

	// Verify Table.Close clears instance-owned FileBSIBundle before Munmap (zero dangling pointers).
	snap.Close()
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if rt.AttachedBSI() != nil {
		t.Fatal("expected Table.Close to clear instance-owned FileBSIBundle before Munmap")
	}
}

func BenchmarkAutoSidecarSQLQueries(b *testing.B) {
	const rows = 8192
	dbPath, tbl, f := buildAutoSidecarQueryTable(b, rows)
	_ = tbl.Close()
	_ = f.Close()

	rf, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer rf.Close()
	rt, err := durable.Open(rf, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		b.Fatal(err)
	}
	defer rt.Close()

	var snap durable.Snapshot
	if err := rt.SnapshotInto(&snap); err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	src := FromFile(&snap)

	cases := []struct {
		name string
		q    *Query
	}{
		{
			"CountSum_Compound",
			Select(Count(), Sum("amount")).Where(And(Cmp("country", Eq, "US"), Cmp("amount", Ge, 500))),
		},
		{
			"GroupBy_Country",
			Select(Path("country"), Count(), Sum("amount")).GroupBy("country").OrderBy("country", Asc),
		},
		{
			"TopK_Score",
			Select(Path("score")).OrderBy("score", DescNullsLast).Limit(10),
		},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/AutoVSB1_Mmap", func(b *testing.B) {
			var e Exec
			if err := tc.q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/InMemBSI", func(b *testing.B) {
			var e Exec
			bundle, err := BuildFileBSIBundle(&snap, []string{"/amount", "/score"}, []string{"/country", "/status"}, 4096)
			if err != nil {
				b.Fatal(err)
			}
			AttachFileBSI(&snap, bundle)
			defer func() {
				DetachFileBSI(&snap)
			}()
			if err := tc.q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/NoSidecar_Fallback", func(b *testing.B) {
			var e Exec
			var cf CancelFlag
			e.Options.Cancel = &cf
			if err := tc.q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
