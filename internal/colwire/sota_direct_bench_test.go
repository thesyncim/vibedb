package colwire

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func buildJSONBatch(tb testing.TB, n int, gen func(i int) string) []byte {
	tb.Helper()
	enc := NewEncoder(1, Options{Shred: true})
	for i := range n {
		enc.AppendCell(0, query.JSONValueCell([]byte(gen(i))))
		enc.EndRow()
	}
	return enc.AppendBatch(nil)
}

func flatJSONGen(i int) string {
	statuses := [4]string{"open", "paid", "ship", "done"}
	return fmt.Sprintf(`{"id":%d,"ok":%t,"amt":%d.%02d,"st":"%s","tag":"item-%03d"}`,
		i, i&1 == 0, i%9000+10, i%100, statuses[i&3], i%500)
}

func nestedJSONGen(i int) string {
	statuses := [4]string{"open", "paid", "ship", "done"}
	return fmt.Sprintf(`{"id":%d,"meta":{"ok":%t,"st":"%s","amt":%d.%02d}}`,
		i, i&1 == 0, statuses[i&3], i%500+1, i%100)
}

func multiJSONGen(i int) string {
	if i&1 == 0 {
		return fmt.Sprintf(`{"id":%d,"ok":true,"amt":%d.%02d}`, i, i%1000+1, i%100)
	}
	return fmt.Sprintf(`{"id":%d,"st":"s%d","code":"code-%06d"}`, i, i&7, i%200)
}

func TestDirectPGWireAndKeptZeroAllocs(t *testing.T) {
	const rows = 512
	t.Run("FlatJSONPlan", func(t *testing.T) {
		batch := buildJSONBatch(t, rows, flatJSONGen)
		var dec Decoder
		if _, err := dec.Decode(batch); err != nil {
			t.Fatal(err)
		}
		var plan FlatJSONPlan
		if !dec.InitFlatJSONPlan(0, &plan) {
			t.Fatal("InitFlatJSONPlan returned false")
		}
		dst := make([]byte, 0, rows*256)
		run := func() {
			dst = dst[:0]
			for i := range rows {
				dst = plan.AppendRow(dst, i)
			}
		}
		run()
		if a := testing.AllocsPerRun(20, run); a != 0 {
			t.Fatalf("FlatJSONPlan.AppendRow warm allocs = %v, want 0", a)
		}
		var want []byte
		v := dec.View(0)
		v.RewindJSON()
		for range rows {
			want = v.AppendNextJSON(want, 1<<30)
		}
		if string(dst) != string(want) {
			t.Fatalf("FlatJSONPlan output mismatch:\n got: %q\nwant: %q", dst[:min(len(dst), 160)], want[:min(len(want), 160)])
		}
	})
	t.Run("MultiJSONPlan", func(t *testing.T) {
		batch := buildJSONBatch(t, rows, multiJSONGen)
		var dec Decoder
		if _, err := dec.Decode(batch); err != nil {
			t.Fatal(err)
		}
		var plan MultiJSONPlan
		if !dec.InitMultiJSONPlan(0, &plan) {
			t.Fatal("InitMultiJSONPlan returned false")
		}
		dst := make([]byte, 0, rows*256)
		run := func() {
			dec.InitMultiJSONPlan(0, &plan)
			dst = dst[:0]
			for i := range rows {
				dst = plan.AppendRow(dst, i)
			}
		}
		run()
		if a := testing.AllocsPerRun(20, run); a != 0 {
			t.Fatalf("MultiJSONPlan warm allocs = %v, want 0", a)
		}
	})
	t.Run("AppendDecimal", func(t *testing.T) {
		dst := make([]byte, 0, 128)
		run := func() {
			dst = dst[:0]
			dst = AppendDecimal(dst, 1234567, 2)
			dst = AppendDecimal(dst, -987654, 4)
			dst = AppendDecimal(dst, 42, 6)
		}
		run()
		if a := testing.AllocsPerRun(50, run); a != 0 {
			t.Fatalf("AppendDecimal warm allocs = %v, want 0", a)
		}
	})
	t.Run("AppendKeptBlocksDict", func(t *testing.T) {
		entries := [][]byte{[]byte(`"alpha"`), []byte(`"beta"`), []byte(`"gamma"`), []byte(`"delta"`)}
		codes := make([]int64, 0, rows)
		nulls := make([]uint64, (rows+63)>>6)
		keep := make([]uint64, (rows+63)>>6)
		kept := 0
		for i := range rows {
			if i%5 == 0 {
				nulls[i>>6] |= uint64(1) << (i & 63)
			} else {
				codes = append(codes, int64(i&3))
			}
			if i&1 == 0 {
				keep[i>>6] |= uint64(1) << (i & 63)
				kept++
			}
		}
		blocks := []storeio.ColumnBlock{
			{Kind: storeio.ColumnBlockDict, Count: len(codes), Entries: entries, Codes: codes, Nulls: nulls},
		}
		outputs := []int{0}
		enc := NewEncoder(1, Options{})
		run := func() {
			enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
			enc.Reset(1)
		}
		run()
		if a := testing.AllocsPerRun(50, run); a != 0 {
			t.Fatalf("AppendKeptBlocksDict warm allocs = %v, want 0", a)
		}
	})
}

func BenchmarkFlatJSONPlan(b *testing.B) {
	const rows = 4096
	for _, tc := range []struct {
		name string
		gen  func(int) string
	}{
		{"flat", flatJSONGen},
		{"nested", nestedJSONGen},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := buildJSONBatch(b, rows, tc.gen)
			var dec Decoder
			if _, err := dec.Decode(batch); err != nil {
				b.Fatal(err)
			}
			var plan FlatJSONPlan
			if !dec.InitFlatJSONPlan(0, &plan) {
				b.Fatal("InitFlatJSONPlan returned false")
			}
			dst := make([]byte, 0, rows*256)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst = dst[:0]
				for i := range rows {
					dst = plan.AppendRow(dst, i)
				}
			}
			b.SetBytes(int64(len(dst)))
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
}

func BenchmarkDirectJSONCompare(b *testing.B) {
	const rows = 4096
	batch := buildJSONBatch(b, rows, flatJSONGen)
	var dec Decoder
	if _, err := dec.Decode(batch); err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, rows*256)
	b.Run("AppendNextJSON_old_path", func(b *testing.B) {
		v := dec.View(0)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			v.RewindJSON()
			dst = dst[:0]
			for range rows {
				dst = v.AppendNextJSON(dst, 1<<30)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	b.Run("InitFlatJSONPlan_fixed_path", func(b *testing.B) {
		var plan FlatJSONPlan
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if !dec.InitFlatJSONPlan(0, &plan) {
				b.Fatal("InitFlatJSONPlan returned false")
			}
			dst = dst[:0]
			for i := range rows {
				dst = plan.AppendRow(dst, i)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
}

func BenchmarkMultiJSONPlan(b *testing.B) {
	const rows = 4096
	batch := buildJSONBatch(b, rows, multiJSONGen)
	var dec Decoder
	if _, err := dec.Decode(batch); err != nil {
		b.Fatal(err)
	}
	var plan MultiJSONPlan
	if !dec.InitMultiJSONPlan(0, &plan) {
		b.Fatal("InitMultiJSONPlan returned false")
	}
	dst := make([]byte, 0, rows*256)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if !dec.InitMultiJSONPlan(0, &plan) {
			b.Fatal("InitMultiJSONPlan returned false")
		}
		dst = dst[:0]
		for i := range rows {
			dst = plan.AppendRow(dst, i)
		}
	}
	b.SetBytes(int64(len(dst)))
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func BenchmarkFlatRenderColumn(b *testing.B) {
	const rows = 4096
	batch := buildJSONBatch(b, rows, flatJSONGen)
	var dec Decoder
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := dec.Decode(batch); err != nil {
			b.Fatal(err)
		}
		if _, err := dec.Column(0); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func BenchmarkAppendDecimal(b *testing.B) {
	for _, tc := range []struct {
		name  string
		mant  int64
		scale int
	}{
		{"s0", 123456789, 0},
		{"s2_small", 4299, 2},
		{"s2_large", 123456789, 2},
		{"s4", -98765432, 4},
		{"s6", 123456789012, 6},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, 64)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst = AppendDecimal(dst[:0], tc.mant, tc.scale)
			}
		})
	}
}

func BenchmarkAppendPadded(b *testing.B) {
	dst := make([]byte, 0, 32)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = appendPadded(dst[:0], 12345678, 10)
	}
}

func BenchmarkAppendKeptBlocksModes(b *testing.B) {
	const rows = 1024
	nulls := make([]uint64, (rows+63)>>6)
	keep := make([]uint64, (rows+63)>>6)
	ints := make([]int64, 0, rows)
	denseInts := make([]int64, rows)
	kept := 0
	for i := range rows {
		denseInts[i] = int64(i * 13)
		if i%5 == 0 {
			nulls[i>>6] |= uint64(1) << (i & 63)
		} else {
			ints = append(ints, int64(i*13))
		}
		if i&1 == 0 {
			keep[i>>6] |= uint64(1) << (i & 63)
			kept++
		}
	}
	blocksNull := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: len(ints), Ints: ints, Nulls: nulls},
	}
	blocksDense := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: len(denseInts), Ints: denseInts},
	}
	outputs := []int{0}
	enc := NewEncoder(1, Options{})
	b.Run("ints_with_nulls", func(b *testing.B) {
		enc.AppendKeptBlocks(rows, kept, keep, blocksNull, outputs)
		enc.Reset(1)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			enc.AppendKeptBlocks(rows, kept, keep, blocksNull, outputs)
			enc.Reset(1)
		}
	})
	b.Run("ints_dense", func(b *testing.B) {
		enc.AppendKeptBlocks(rows, kept, keep, blocksDense, outputs)
		enc.Reset(1)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			enc.AppendKeptBlocks(rows, kept, keep, blocksDense, outputs)
			enc.Reset(1)
		}
	})
}
