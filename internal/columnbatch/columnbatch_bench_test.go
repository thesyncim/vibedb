package columnbatch

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func makeBenchInt64Column(n int) *Column {
	col := &Column{}
	col.Init(ColSpec{Name: "id", Type: TypeInt64})
	rng := rand.New(rand.NewPCG(101, 202))
	for i := 0; i < n; i++ {
		col.AppendInt64(rng.Int64N(100_000))
	}
	return col
}

func makeBenchAnalyticalBatch() *Batch {
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}
	statuses := []string{"completed", "pending", "settled", "refunded"}
	rng := rand.New(rand.NewPCG(7, 13))

	b := GetBatch()
	b.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "ts", Type: TypeInt64},
		ColSpec{Name: "account_id", Type: TypeInt64},
		ColSpec{Name: "region", Type: TypeBytes},
		ColSpec{Name: "status", Type: TypeBytes},
		ColSpec{Name: "amount_cents", Type: TypeDecimal, Scale: 2},
		ColSpec{Name: "active", Type: TypeBool},
	)
	b.Rows = MaxBatchRows
	ts := int64(1730000000000)
	for i := 0; i < MaxBatchRows; i++ {
		ts += rng.Int64N(250) + 1
		b.Cols[0].AppendInt64(int64(10_000_000 + i))
		b.Cols[1].AppendInt64(ts)
		b.Cols[2].AppendInt64(int64(100_000 + rng.Int64N(1000)))
		b.Cols[3].AppendString(regions[i%len(regions)])
		b.Cols[4].AppendString(statuses[rng.IntN(len(statuses))])
		b.Cols[5].AppendDecimal(int64(100 + rng.Int64N(50_000)))
		b.Cols[6].AppendBool(i%5 != 0)
	}
	return b
}

var (
	benchSinkSel   []uint16
	benchSinkI64   int64
	benchSinkF64   float64
	benchSinkBytes []byte
	benchSinkHash  []uint64
)

func BenchmarkFilterInt64_4096(b *testing.B) {
	col := makeBenchInt64Column(MaxBatchRows)
	sel := make([]uint16, 0, MaxBatchRows)
	b.SetBytes(MaxBatchRows * 8)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sel = FilterInt64(OpGT, col, 50_000, nil, sel)
	}
	benchSinkSel = sel
}

func BenchmarkSumInt64_4096(b *testing.B) {
	col := makeBenchInt64Column(MaxBatchRows)
	b.SetBytes(MaxBatchRows * 8)
	b.ReportAllocs()
	b.ResetTimer()
	var s int64
	for i := 0; i < b.N; i++ {
		sum, _, _ := SumInt64(col, nil)
		s += sum
	}
	benchSinkI64 = s
}

func BenchmarkMinMaxInt64_4096(b *testing.B) {
	col := makeBenchInt64Column(MaxBatchRows)
	b.SetBytes(MaxBatchRows * 8)
	b.ReportAllocs()
	b.ResetTimer()
	var s int64
	for i := 0; i < b.N; i++ {
		mn, mx, _ := MinMaxInt64(col, nil)
		s += mn ^ mx
	}
	benchSinkI64 = s
}

func BenchmarkSumFloat64_4096(b *testing.B) {
	col := &Column{}
	col.Init(ColSpec{Name: "f", Type: TypeFloat64})
	for i := 0; i < MaxBatchRows; i++ {
		col.AppendFloat64(float64(i) * 0.125)
	}
	b.SetBytes(MaxBatchRows * 8)
	b.ReportAllocs()
	b.ResetTimer()
	var s float64
	for i := 0; i < b.N; i++ {
		sum, _ := SumFloat64(col, nil)
		s += sum
	}
	benchSinkF64 = s
}

func BenchmarkHashColumn64_Int64_4096(b *testing.B) {
	col := makeBenchInt64Column(MaxBatchRows)
	hashes := make([]uint64, MaxBatchRows)
	b.SetBytes(MaxBatchRows * 8)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clear(hashes)
		hashes = HashColumn64(col, nil, hashes)
	}
	benchSinkHash = hashes
}

func BenchmarkStripeEncode_4096(b *testing.B) {
	batch := makeBenchAnalyticalBatch()
	defer PutBatch(batch)
	buf, err := EncodeBatch(nil, batch)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = EncodeBatch(buf[:0], batch)
		if err != nil {
			b.Fatal(err)
		}
	}
	benchSinkBytes = buf
}

func BenchmarkStripeDecodeInto_Warm_4096(b *testing.B) {
	batch := makeBenchAnalyticalBatch()
	defer PutBatch(batch)
	encoded, err := EncodeBatch(nil, batch)
	if err != nil {
		b.Fatal(err)
	}
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, encoded); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(encoded)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := DecodeBatchInto(dst, encoded); err != nil {
			b.Fatal(err)
		}
	}
}

func makeBenchHighCardBatch() *Batch {
	b := GetBatch()
	b.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "uuid", Type: TypeBytes},
		ColSpec{Name: "payload", Type: TypeBytes},
	)
	b.Rows = MaxBatchRows
	for i := 0; i < MaxBatchRows; i++ {
		b.Cols[0].AppendInt64(int64(i))
		b.Cols[1].AppendString(fmt.Sprintf("user-%08x-%04d", uint32(i)*2654435761, i))
		b.Cols[2].AppendString(fmt.Sprintf(`{"event":"click","seq":%d,"path":"/items/%d","ok":true}`, i, i*7))
	}
	return b
}

func BenchmarkStripeEncode_HighCard_4096(b *testing.B) {
	batch := makeBenchHighCardBatch()
	defer PutBatch(batch)
	buf, err := EncodeBatch(nil, batch)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = EncodeBatch(buf[:0], batch)
		if err != nil {
			b.Fatal(err)
		}
	}
	benchSinkBytes = buf
}

func makeBenchDecodedDictColumn(b testing.TB, withNulls bool) *Column {
	b.Helper()
	vals := []string{
		"us-east-1", "us-west-2", "eu-central-1", "eu-west-1",
		"ap-southeast-1", "ap-northeast-1", "sa-east-1", "ca-central-1",
	}
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	src.Rows = MaxBatchRows
	for i := 0; i < MaxBatchRows; i++ {
		if withNulls && i%19 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(vals[i%len(vals)])
		}
	}
	encoded, err := EncodeBatch(nil, src)
	if err != nil {
		b.Fatal(err)
	}
	dst := GetBatch()
	if err := DecodeBatchInto(dst, encoded); err != nil {
		PutBatch(dst)
		b.Fatal(err)
	}
	col := dst.Cols[0]
	if !col.HasDict() {
		b.Fatal("expected decoded column to have dictionary")
	}
	return &col
}

func BenchmarkFilterBytesEQ_Dict_4096(b *testing.B) {
	col := makeBenchDecodedDictColumn(b, true)
	sel := make([]uint16, 0, MaxBatchRows)
	b.Run("hit", func(b *testing.B) {
		target := []byte("eu-central-1")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sel = FilterBytesEQ(col, target, nil, sel)
		}
		benchSinkSel = sel
	})
	b.Run("miss", func(b *testing.B) {
		target := []byte("nonexistent-region")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sel = FilterBytesEQ(col, target, nil, sel)
		}
		benchSinkSel = sel
	})
}

func BenchmarkFilterBytesPrefix_Dict_4096(b *testing.B) {
	col := makeBenchDecodedDictColumn(b, true)
	sel := make([]uint16, 0, MaxBatchRows)
	prefix := []byte("eu-")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sel = FilterBytesPrefix(col, prefix, nil, sel)
	}
	benchSinkSel = sel
}

func BenchmarkUnpackFORInt64_4096(b *testing.B) {
	for _, bw := range []int{1, 2, 4, 8, 10, 12, 16} {
		b.Run(fmt.Sprintf("bw%d", bw), func(b *testing.B) {
			var col Column
			col.Init(ColSpec{Name: "x", Type: TypeInt64})
			mask := int64((uint64(1) << uint(bw)) - 1)
			for i := 0; i < MaxBatchRows; i++ {
				col.AppendInt64(1000 + (int64(i*37) & mask))
			}
			packed := packFORInt64(nil, &col, col.I64, col.I64[0], 1000, bw)
			dst := make([]int64, MaxBatchRows)
			b.SetBytes(MaxBatchRows * 8)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackFORInt64(dst, packed, 1000, bw)
			}
			benchSinkI64 = dst[MaxBatchRows-1]
		})
	}
}

func BenchmarkUnpackDeltaInt64_4096(b *testing.B) {
	for _, bw := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("bw%d", bw), func(b *testing.B) {
			var col Column
			col.Init(ColSpec{Name: "x", Type: TypeInt64})
			mask := int64((uint64(1) << uint(bw)) - 1)
			cur := int64(1_000_000)
			for i := 0; i < MaxBatchRows; i++ {
				col.AppendInt64(cur)
				cur += 5 + (int64(i*13) & mask)
			}
			packed := packDeltaInt64(nil, &col, col.I64, col.I64[0], 5, bw)
			dst := make([]int64, MaxBatchRows)
			b.SetBytes(MaxBatchRows * 8)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackDeltaInt64(dst, packed, col.I64[0], 5, bw)
			}
			benchSinkI64 = dst[MaxBatchRows-1]
		})
	}
}

func BenchmarkUnpackUint32_4096(b *testing.B) {
	for _, bw := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("bw%d", bw), func(b *testing.B) {
			mask := uint32((uint64(1) << uint(bw)) - 1)
			vals := make([]uint32, MaxBatchRows)
			for i := range vals {
				vals[i] = uint32(i*31) & mask
			}
			packed := packUint32(nil, vals, bw)
			dst := make([]uint32, MaxBatchRows)
			b.SetBytes(MaxBatchRows * 4)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackUint32(dst, packed, bw)
			}
			benchSinkI64 = int64(dst[MaxBatchRows-1])
		})
	}
}
