package tpch_test

import (
	"context"
	stdsql "database/sql"
	"math/big"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb-ext/tpch"
	_ "github.com/thesyncim/vibedb/sql/driver"
)

func openTPCHDB(tb testing.TB, name string) *stdsql.DB {
	tb.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(tb.TempDir(), name))
	if err != nil {
		tb.Fatalf("open vibedb: %v", err)
	}
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Errorf("close vibedb: %v", err)
		}
	})
	return db
}

func TestTPCHGeneratorDeterministic(t *testing.T) {
	t.Parallel()
	cfg := tpch.DefaultTestConfig()
	ds1 := tpch.Generate(cfg)
	ds2 := tpch.Generate(cfg)
	if !reflect.DeepEqual(ds1, ds2) {
		t.Fatal("Generate is not deterministic for identical Config")
	}
	if len(ds1.Regions) != 5 || len(ds1.Nations) != 25 {
		t.Fatalf("unexpected static table counts: regions=%d nations=%d", len(ds1.Regions), len(ds1.Nations))
	}
	if len(ds1.Orders) != cfg.Orders || len(ds1.LineItems) == 0 {
		t.Fatalf("unexpected generated counts: orders=%d lineitems=%d", len(ds1.Orders), len(ds1.LineItems))
	}
}

func TestTPCHDataCoverage(t *testing.T) {
	t.Parallel()
	configs := []struct {
		name string
		cfg  tpch.Config
	}{
		{"DefaultTestConfig", tpch.DefaultTestConfig()},
		{"DefaultBenchConfig", tpch.DefaultBenchConfig()},
		{"ZeroConfig", tpch.Config{}},
	}

	for _, tc := range configs {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ds := tpch.Generate(tc.cfg)

			for _, q := range tpch.Queries() {
				rows := q.Reference(ds)
				if len(rows) == 0 {
					t.Errorf("%s (%s): produced 0 rows", q.ID, q.Name)
					continue
				}
				// Scalar aggregate queries always return 1 row; verify non-trivial non-zero output.
				switch q.ID {
				case "Q06", "Q19":
					rev, ok := rows[0][0].(*big.Rat)
					if !ok || rev.Sign() <= 0 {
						t.Errorf("%s (%s): expected positive revenue, got %v", q.ID, q.Name, rows[0][0])
					}
				case "Q14":
					pct, ok := rows[0][0].(*big.Rat)
					if !ok || pct.Sign() <= 0 || pct.Cmp(big.NewRat(100, 1)) >= 0 {
						t.Errorf("%s (%s): expected promo_revenue strictly in (0, 100), got %v", q.ID, q.Name, rows[0][0])
					}
				case "Q07":
					var hasFG, hasGF bool
					for _, r := range rows {
						if r[0] == "FRANCE" && r[1] == "GERMANY" {
							hasFG = true
						}
						if r[0] == "GERMANY" && r[1] == "FRANCE" {
							hasGF = true
						}
					}
					if !hasFG || !hasGF {
						t.Errorf("Q07: expected both FRANCE->GERMANY and GERMANY->FRANCE rows, got %v", rows)
					}
				case "Q12":
					if len(rows) != 2 {
						t.Errorf("Q12: expected both MAIL and SHIP rows, got %d rows: %v", len(rows), rows)
					}
				case "Q13":
					var hasZero, hasPos bool
					for _, r := range rows {
						if cnt, ok := r[0].(int64); ok {
							if cnt == 0 {
								hasZero = true
							} else if cnt > 0 {
								hasPos = true
							}
						}
					}
					if !hasZero || !hasPos {
						t.Errorf("Q13: expected both c_count=0 and c_count>0 buckets, got %v", rows)
					}
				}
			}

			// Verify all 3 disjunctive OR branches of Q19 are exercised.
			partByKey := make(map[int64]tpch.Part, len(ds.Parts))
			for _, p := range ds.Parts {
				partByKey[p.PartKey] = p
			}
			var b1, b2, b3 int
			for _, l := range ds.LineItems {
				if l.ShipInstruct != "DELIVER IN PERSON" || (l.ShipMode != "AIR" && l.ShipMode != "REG AIR") {
					continue
				}
				p := partByKey[l.PartKey]
				switch {
				case p.Brand == "Brand#12" &&
					(p.Container == "SM CASE" || p.Container == "SM BOX" || p.Container == "SM PACK" || p.Container == "SM PKG") &&
					l.Quantity >= 1 && l.Quantity <= 11 && p.Size >= 1 && p.Size <= 5:
					b1++
				case p.Brand == "Brand#23" &&
					(p.Container == "MED BAG" || p.Container == "MED BOX" || p.Container == "MED PKG" || p.Container == "MED PACK") &&
					l.Quantity >= 10 && l.Quantity <= 20 && p.Size >= 1 && p.Size <= 10:
					b2++
				case p.Brand == "Brand#34" &&
					(p.Container == "LG CASE" || p.Container == "LG BOX" || p.Container == "LG PACK" || p.Container == "LG PKG") &&
					l.Quantity >= 20 && l.Quantity <= 30 && p.Size >= 1 && p.Size <= 15:
					b3++
				}
			}
			if b1 == 0 || b2 == 0 || b3 == 0 {
				t.Errorf("Q19 disjunctive branches under-covered: branch1=%d branch2=%d branch3=%d", b1, b2, b3)
			}
		})
	}
}

func TestTPCHCompareResults(t *testing.T) {
	t.Parallel()
	spec := tpch.QuerySpec{
		ID:      "TEST",
		Name:    "CompareResults",
		Columns: []tpch.ColKind{tpch.ColString, tpch.ColInt, tpch.ColNumeric, tpch.ColApproxNumeric},
	}
	base := [][]any{{"A", int64(42), big.NewRat(12345, 100), big.NewRat(1, 3)}}
	if err := tpch.CompareResults(spec, base, [][]any{{"A", int64(42), "123.45", "0.3333333333"}}); err != nil {
		t.Fatalf("expected match, got %v", err)
	}
	if err := tpch.CompareResults(spec, base, nil); err == nil {
		t.Fatal("expected error on row count mismatch")
	}
	if err := tpch.CompareResults(spec, base, [][]any{{"B", int64(42), "123.45", "0.3333333333"}}); err == nil {
		t.Fatal("expected error on string mismatch")
	}
	if err := tpch.CompareResults(spec, base, [][]any{{"A", int64(43), "123.45", "0.3333333333"}}); err == nil {
		t.Fatal("expected error on int mismatch")
	}
	if err := tpch.CompareResults(spec, base, [][]any{{"A", int64(42), "123.46", "0.3333333333"}}); err == nil {
		t.Fatal("expected error on exact numeric mismatch")
	}
	if err := tpch.CompareResults(spec, base, [][]any{{"A", int64(42), "123.45", "0.34"}}); err == nil {
		t.Fatal("expected error on approx numeric mismatch")
	}
	if err := tpch.CompareResults(spec, base, [][]any{{"A", int64(42), nil, "0.3333333333"}}); err == nil {
		t.Fatal("expected error on null mismatch")
	}
}

func verifyTPCHParity(t *testing.T, ctx context.Context, db *stdsql.DB, queries []tpch.QuerySpec, expected [][][]any) {
	t.Helper()
	for i, q := range queries {
		q := q
		exp := expected[i]
		t.Run(q.ID, func(t *testing.T) {
			got, err := tpch.ExecuteQuery(ctx, db, q)
			if err != nil {
				t.Fatal(err)
			}
			if err := tpch.CompareResults(q, exp, got); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTPCHGroundTruthParity(t *testing.T) {
	ctx := context.Background()
	cfg := tpch.DefaultTestConfig()
	ds := tpch.Generate(cfg)
	queries := tpch.Queries()

	expected := make([][][]any, len(queries))
	for i, q := range queries {
		expected[i] = q.Reference(ds)
		if len(expected[i]) == 0 {
			t.Fatalf("%s (%s): reference produced 0 rows; dataset must exercise non-empty output", q.ID, q.Name)
		}
	}

	t.Run("unindexed", func(t *testing.T) {
		t.Parallel()
		dbUnindexed := openTPCHDB(t, "tpch_unindexed.vdb")
		if err := tpch.CreateTables(ctx, dbUnindexed); err != nil {
			t.Fatalf("CreateTables (unindexed): %v", err)
		}
		if err := tpch.Load(ctx, dbUnindexed, ds); err != nil {
			t.Fatalf("Load (unindexed): %v", err)
		}
		verifyTPCHParity(t, ctx, dbUnindexed, queries, expected)
	})

	t.Run("indexed", func(t *testing.T) {
		t.Parallel()
		dbIndexed := openTPCHDB(t, "tpch_indexed.vdb")
		if err := tpch.CreateTables(ctx, dbIndexed); err != nil {
			t.Fatalf("CreateTables (indexed): %v", err)
		}
		if err := tpch.CreateIndexes(ctx, dbIndexed); err != nil {
			t.Fatalf("CreateIndexes (indexed): %v", err)
		}
		if err := tpch.Load(ctx, dbIndexed, ds); err != nil {
			t.Fatalf("Load (indexed): %v", err)
		}
		verifyTPCHParity(t, ctx, dbIndexed, queries, expected)
	})
}

func TestTPCHEmptyTablesParity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	empty := &tpch.DataSet{}
	db := openTPCHDB(t, "tpch_empty.vdb")
	if err := tpch.CreateTables(ctx, db); err != nil {
		t.Fatalf("CreateTables: %v", err)
	}
	if err := tpch.CreateIndexes(ctx, db); err != nil {
		t.Fatalf("CreateIndexes: %v", err)
	}
	queries := tpch.Queries()
	expected := make([][][]any, len(queries))
	for i, q := range queries {
		expected[i] = q.Reference(empty)
	}
	verifyTPCHParity(t, ctx, db, queries, expected)
}

func BenchmarkTPCHQueries(b *testing.B) {
	ctx := context.Background()
	ds := tpch.Generate(tpch.DefaultBenchConfig())
	db := openTPCHDB(b, "tpch_bench.vdb")
	if err := tpch.CreateTables(ctx, db); err != nil {
		b.Fatalf("CreateTables: %v", err)
	}
	if err := tpch.CreateIndexes(ctx, db); err != nil {
		b.Fatalf("CreateIndexes: %v", err)
	}
	if err := tpch.Load(ctx, db, ds); err != nil {
		b.Fatalf("Load: %v", err)
	}

	for _, q := range tpch.Queries() {
		q := q
		exp := q.Reference(ds)
		got, err := tpch.ExecuteQuery(ctx, db, q)
		if err != nil {
			b.Fatalf("preflight %s: %v", q.ID, err)
		}
		if err := tpch.CompareResults(q, exp, got); err != nil {
			b.Logf("WARNING: preflight parity discrepancy on %s (continuing benchmark): %v", q.ID, err)
		}

		b.Run(q.ID, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := tpch.ExecuteQuery(ctx, db, q)
				if err != nil {
					b.Fatal(err)
				}
				if len(rows) != len(exp) {
					b.Fatalf("row count drift: got %d, want %d", len(rows), len(exp))
				}
			}
		})
	}
}
