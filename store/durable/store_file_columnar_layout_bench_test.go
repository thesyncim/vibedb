package durable

import (
	"encoding/binary"
	"os"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// BenchmarkClusteredLayout measures preparation separately from publication.
// File size includes the catalog, roots and page rounding in a fresh sync table.
func BenchmarkClusteredLayout(b *testing.B) {
	const rows = 4096
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts_us", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
	}
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	wb.Rows = rows
	for r := range rows {
		wb.Cols[0].AppendInt64(1000000 + int64(r))
		wb.Cols[1].AppendInt64(1767225600000000 + int64(r)*1000)
		wb.Cols[2].AppendInt64([...]int64{200, 200, 201, 200, 404, 500, 200}[r%7])
		wb.Cols[3].AppendString([...]string{"auth", "orders", "catalog", "billing", "web", "notify"}[r%6])
	}
	prepare := func(b *testing.B) PreparedWideBlock {
		blk, err := PrepareColumnarWideBlock(nil, &wb, []int{0}, nil, 1, nil)
		if err != nil {
			b.Fatal(err)
		}
		return blk
	}
	block := prepare(b)
	f, err := os.CreateTemp(b.TempDir(), "events-*.vjc")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{ColumnarCols: specs, Durability: DurabilitySync})
	if err != nil {
		b.Fatal(err)
	}
	defer tbl.Close()
	if err := tbl.PutColumnarWideBlocks([]PreparedWideBlock{block}); err != nil {
		b.Fatal(err)
	}
	st, err := f.Stat()
	if err != nil {
		b.Fatal(err)
	}
	state := tbl.state.Load()
	var leafBytes uint64
	if err := tbl.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, tbl.primaryCatalogBounds(state), func(route storeio.SegmentedTabletRouterRoute) error {
		leafBytes += uint64(route.Ref.Length)
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	b.Run("Prepare", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			prepare(b)
		}
		b.ReportMetric(float64(len(block.blk.keyBlock)), "key-B")
		b.ReportMetric(float64(len(block.Stripe())), "stripe-B")
		b.ReportMetric(float64(block.ApproxBytes()), "payload-B")
		b.ReportMetric(float64(st.Size()), "file-B")
		b.ReportMetric(float64(leafBytes), "leaf-B")
	})
	b.Run("ClusterByService", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := PrepareColumnarWideBlock(nil, &wb, []int{3, 0}, nil, 1, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0}
	var key [8]byte
	b.Run("Point", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			v := uint64((i*997)%rows) + 1
			binary.BigEndian.PutUint64(key[:], v)
			ok, err := tbl.GetColumnarInto(key[:], proj, dst)
			if err != nil || !ok || dst.Cols[0].I64[0] != 999999+int64(v) {
				b.Fatalf("point %d: %v %v", v, ok, err)
			}
		}
	})
	b.Run("Range10", func(b *testing.B) {
		lo := binary.BigEndian.AppendUint64(nil, 2039)
		hi := binary.BigEndian.AppendUint64(nil, 2049)
		b.ReportAllocs()
		for b.Loop() {
			got := 0
			err := tbl.ScanColumnarRangeInto(lo, hi, false, proj, dst, nil, func(_ *columnbatch.Batch, start, end int) error { got += end - start; return nil })
			if err != nil || got != 10 {
				b.Fatalf("range: %d %v", got, err)
			}
		}
	})
}

// BenchmarkOverflowProjection uses a warm page cache. Each scan decodes
// the selected values from the stripe. The cold case drops only the cached
// stripe directory so its construction is included in the timed operation.
func BenchmarkOverflowProjection(b *testing.B) {
	const rows = 4096
	tbl, _, cleanup := buildDualOverflow64ColTable(b, rows)
	defer cleanup()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	for _, tc := range []struct {
		name string
		proj []int
		cold bool
	}{
		{"LastCold", []int{63}, true},
		{"Last", []int{63}, false},
		{"FourCold", []int{63, 5, 0, 31}, true},
		{"Four", []int{63, 5, 0, 31}, false},
		{"All", nil, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var entry *columnarOverflowDirEntry
			scan := func() {
				n := 0
				err := tbl.ScanColumnarInto(tc.proj, dst, func(batch *columnbatch.Batch) error {
					idx := 0
					if tc.proj == nil {
						idx = 63
					}
					if batch.Cols[idx].I64[0] != int64(n)*100+63 {
						b.Fatal("wrong projection")
					}
					n += batch.Rows
					return nil
				})
				if err != nil || n != rows {
					b.Fatalf("rows=%d err=%v", n, err)
				}
			}
			scan()
			for i := range tbl.overflowDir {
				if e := tbl.overflowDir[i].Load(); e != nil && e.stripeCols.Load() != nil {
					entry = e
					break
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if tc.cold && entry != nil {
					entry.stripeCols.Store(nil)
				}
				scan()
			}
			b.ReportMetric(float64(tbl.state.Load().fileEnd), "file-B")
		})
	}
}
