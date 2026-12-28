package colbert

import (
	"bytes"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

func BenchmarkTokenEncoding(b *testing.B) {
	for _, dim := range []int{128, 385, 1024} {
		r := rand.New(rand.NewPCG(123, 456))
		src := make([]float32, dim*128)
		for i := range src {
			src[i] = r.Float32()*2 - 1
		}
		dst := make([]byte, dim)
		b.Run("Binary/"+strconv.Itoa(dim), func(b *testing.B) {
			i := 0
			for b.Loop() {
				QuantizeTokenBinary(src[i:i+dim], dst[:(dim+7)/8])
				i = (i + dim) % len(src)
			}
		})
		b.Run("SQ8/"+strconv.Itoa(dim), func(b *testing.B) {
			i := 0
			for b.Loop() {
				QuantizeTokenSQ8(src[i:i+dim], dst)
				i = (i + dim) % len(src)
			}
		})
	}
}

func TestTokenEncodingScalarParity(t *testing.T) {
	r := rand.New(rand.NewPCG(19, 23))
	for _, n := range []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 385, 1024} {
		src := make([]float32, n+1)[1:]
		got := make([]byte, n+6)[1:]
		want := make([]byte, len(got))
		check := func() {
			clear(want)
			var sum float64
			for i, v := range src {
				if !isFiniteF32(v) {
					clear(want)
					sum = 0
					break
				}
				if v >= 0 {
					want[i/8] |= 1 << uint(i%8)
				}
				sum += math.Abs(float64(v))
			}
			scale := float32(sum / float64(max(n, 1)))
			for i := range got {
				got[i] = 255
			}
			if s := QuantizeTokenBinary(src, got); s != scale || !bytes.Equal(got, want) {
				t.Fatalf("binary n=%d scale=%v want %v", n, s, scale)
			}
			clear(want)
			m := referenceTokenSQ8(src, want)
			for i := range got {
				got[i] = 255
			}
			if g := QuantizeTokenSQ8(src, got); g != m || math.Float32bits(g.Offset) != math.Float32bits(m.Offset) || !bytes.Equal(got, want) {
				t.Fatalf("SQ8 n=%d got=%v want=%v", n, g, m)
			}
		}
		check()
		for i := range src {
			src[i] = float32(math.Copysign(0, -1))
		}
		check()
		for i := range src {
			src[i] = r.Float32()*2 - 1
		}
		check()
		for i, v := range src {
			if i >= 32 && i != n-1 {
				continue
			}
			for _, x := range []float32{0, float32(math.Copysign(0, -1)), math.MaxFloat32, -math.MaxFloat32, math.SmallestNonzeroFloat32, float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
				src[i] = x
				check()
			}
			src[i] = v
		}
	}
}

func referenceTokenSQ8(src []float32, dst []byte) SQ8Meta {
	if len(src) == 0 {
		return SQ8Meta{}
	}
	lo, hi := float64(src[0]), float64(src[0])
	for _, v := range src {
		x := float64(v)
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return SQ8Meta{}
		}
		if x < lo {
			lo = x
		}
		if x > hi {
			hi = x
		}
	}
	mid := (lo + hi) / 2
	if hi == lo {
		return SQ8Meta{Offset: float32(mid)}
	}
	scale, inv := (hi-lo)/254, 254/(hi-lo)
	var sum int64
	for i, v := range src {
		q := int8(math.Round((float64(v) - mid) * inv))
		dst[i] = byte(q)
		sum += int64(q)
	}
	return SQ8Meta{Offset: float32(mid), Scale: float32(scale), SumR: float32(scale * float64(sum))}
}
