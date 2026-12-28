package query

import (
	"fmt"
	"math"
	"testing"
)

func BenchmarkVecPackedFilter(b *testing.B) {
	for _, n := range []int{64, 511, 1024} {
		var c VecInt64Col
		var f VecFloat64Col
		for i := 0; i < n; i++ {
			v := int64(uint64(i) * 0x9e3779b97f4a7c15)
			if i%7 == 0 {
				c.AppendNull()
				f.AppendNull()
			} else {
				c.Append(v)
				f.Append(float64(v))
			}
		}
		var out VecSelection
		for _, op := range []VecCmpOp{VecCmpGT, VecCmpLT, VecCmpEQ} {
			b.Run(fmt.Sprintf("int%d/%d", op, n), func(b *testing.B) {
				for b.Loop() {
					c.Filter(op, 0, &out)
				}
			})
		}
		b.Run(fmt.Sprintf("floatGT/%d", n), func(b *testing.B) {
			for b.Loop() {
				f.Filter(VecCmpGT, 0, &out)
			}
		})
	}
}

func TestVecFilterPacking(t *testing.T) {
	ints := []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64}
	floats := []float64{math.NaN(), math.Inf(-1), -math.MaxFloat64, math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, math.Inf(1)}
	var iv [VecBatchSize + 4]int64
	var fv [VecBatchSize + 4]float64
	for i := range iv {
		iv[i] = ints[(i*i+i/3)%len(ints)]
		fv[i] = floats[(i+i/5)%len(floats)]
	}
	for off := 0; off < 4; off++ {
		for n := 0; n <= VecBatchSize; n++ {
			if n > 130 && n%64 > 1 && n%64 < 62 {
				continue
			}
			x, y := iv[off:off+n], fv[off:off+n]
			for j, v := range ints {
				for _, pair := range []struct {
					name         string
					impl, scalar func([]int64, int64, *[VecMaskWords]uint64)
				}{{"GT", vecFilterInt64GTImpl, vecFilterInt64GTScalar}, {"LT", vecFilterInt64LTImpl, vecFilterInt64LTScalar}, {"EQ", vecFilterInt64EQImpl, vecFilterInt64EQScalar}} {
					var got, want [VecMaskWords]uint64
					pair.impl(x, v, &got)
					pair.scalar(x, v, &want)
					if got != want {
						t.Fatalf("%s off=%d n=%d target=%d got=%x want=%x", pair.name, off, n, v, got, want)
					}
				}
				var got, want [VecMaskWords]uint64
				vecFilterFloat64GTImpl(y, floats[j], &got)
				vecFilterFloat64GTScalar(y, floats[j], &want)
				if got != want {
					t.Fatalf("float off=%d n=%d target=%g got=%x want=%x", off, n, floats[j], got, want)
				}
			}
		}
	}
}

func TestVecFilterNullableWords(t *testing.T) {
	var c VecInt64Col
	var f VecFloat64Col
	var out VecSelection
	for i := 0; i < VecBatchSize; i++ {
		if i%5 == 1 {
			c.AppendNull()
			f.AppendNull()
		} else {
			c.Append(int64(i%3) - 1)
			f.Append(float64(i%3) - 1)
		}
	}
	for _, n := range []int{1024, 1023, 129, 128, 127, 65, 64, 63, 1, 0} {
		c.Len = n
		f.Len = n
		for _, op := range []VecCmpOp{VecCmpGT, VecCmpLT, VecCmpEQ, VecCmpNE, VecCmpLE, VecCmpGE} {
			var want [VecMaskWords]uint64
			for i := 0; i < n; i++ {
				v := c.Vals[i]
				if i%5 != 1 && (op == VecCmpGT && v > 0 || op == VecCmpLT && v < 0 || op == VecCmpEQ && v == 0 || op == VecCmpNE && v != 0 || op == VecCmpLE && v <= 0 || op == VecCmpGE && v >= 0) {
					want[i/64] |= uint64(1) << uint(i%64)
				}
			}
			out.SetAll(VecBatchSize)
			c.Filter(op, 0, &out)
			if out.Mask != want {
				t.Fatalf("int n=%d op=%d", n, op)
			}
			if op == VecCmpGT {
				out.SetAll(VecBatchSize)
				f.Filter(op, 0, &out)
				if out.Mask != want {
					t.Fatalf("float n=%d", n)
				}
			}
		}
	}
}
