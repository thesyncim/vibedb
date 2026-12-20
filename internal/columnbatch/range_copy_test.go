package columnbatch

import "testing"

func rangeFixture(n int) *Batch {
	b := new(Batch)
	for _, typ := range []ColType{TypeInt64, TypeDecimal, TypeBool, TypeFloat64, TypeInt64, TypeBytes} {
		b.Cols = append(b.Cols, Column{Type: typ})
	}
	for i := range n {
		b.Cols[0].AppendInt64(int64(i))
		b.Cols[1].AppendDecimal(int64(i * 9))
		b.Cols[2].AppendBool(i%3 != 0)
		b.Cols[3].AppendFloat64(float64(i) + 0.25)
		if i%7 == 0 {
			b.Cols[4].AppendNull()
		} else {
			b.Cols[4].AppendInt64(int64(i))
		}
		b.Cols[5].AppendBytes([]byte{byte(i)})
	}
	b.Rows = n
	return b
}

func TestCopyRangeMatchesScalar(t *testing.T) {
	b := rangeFixture(259)
	var dst Batch
	for start := 0; start < 130; start++ {
		for _, n := range []int{129, 128, 65, 64, 63, 2, 1, 0} {
			if err := b.SliceRowsInto(&dst, start, start+n); err != nil || dst.Rows != n {
				t.Fatal(start, n, err)
			}
			c := dst.Cols
			for i := range n {
				r := start + i
				if c[0].I64[i] != int64(r) || c[1].I64[i] != int64(r*9) || c[2].Bool(i) != (r%3 != 0) || c[3].F64[i] != float64(r)+.25 || c[4].IsNull(i) != (r%7 == 0) || c[5].Bytes(i)[0] != byte(r) {
					t.Fatal(start, n, i)
				}
			}
			if n%64 != 0 && c[2].Bools[n/64]>>uint(n%64) != 0 {
				t.Fatal("dirty padding", start, n)
			}
		}
	}
	if err := b.SliceRowsInto(b, 0, 4); err != ErrInvalidBatch || b.Rows != 259 {
		t.Fatal("self copy", err)
	}
	b.Cols[4].Rows = 1
	if err := b.SliceRowsInto(&dst, 0, 8); err != ErrInvalidColumn || dst.Rows != 0 {
		t.Fatal("short column", err)
	}
}

func BenchmarkColumnWindow(b *testing.B) {
	src := rangeFixture(MaxBatchRows)
	src.Cols = src.Cols[:4]
	for _, bulk := range []bool{false, true} {
		name := "scalar"
		if bulk {
			name = "bulk"
		}
		b.Run(name, func(b *testing.B) {
			var dst Batch
			if err := src.SliceRowsInto(&dst, 7, MaxBatchRows); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if bulk {
					if err := src.SliceRowsInto(&dst, 7, MaxBatchRows); err != nil {
						b.Fatal(err)
					}
				} else {
					dst.ResetSchemaFrom(src)
					for r := 7; r < MaxBatchRows; r++ {
						if err := dst.AppendRowFrom(src, r); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
		})
	}
}
