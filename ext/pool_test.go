package ext

import "testing"

func TestPoolScratchRetention(t *testing.T) {
	lev := levScratch{dp: make([]int, levMaxPooledCap), ra: make([]rune, levMaxPooledCap+1)}
	if !lev.resetForPool() || cap(lev.dp) != levMaxPooledCap || len(lev.dp) != 0 || lev.ra != nil {
		t.Fatal("unexpected edit distance scratch retention")
	}
	trgm := trgmScratch{word: make([]rune, trgmMaxPooledCap+1), matched: make([]bool, 8)}
	if !trgm.resetForPool() || trgm.word != nil || len(trgm.matched) != 0 || cap(trgm.matched) != 8 {
		t.Fatal("unexpected trigram scratch retention")
	}
	vec := vectorScratch{f32a: make([]float32, vectorMaxPooledDims+1), f64b: make([]float64, 32)}
	if !vec.resetForPool() || vec.f32a != nil || len(vec.f64b) != 0 || cap(vec.f64b) != 32 {
		t.Fatal("unexpected vector scratch retention")
	}
}

func TestHMACPoolClearsScratch(t *testing.T) {
	s := hmacSHA256Pool.Get()
	defer hmacSHA256Pool.Put(s)
	h := s.h
	s.kBlock[0], s.ipad[127], s.opad[127], s.inner[0], s.outer[0] = 1, 2, 3, 4, 5
	s.saltBuf[127], s.u[31], s.t[31] = 6, 7, 8
	if !s.resetForPool() || *s != (hmacScratch{h: h}) {
		t.Fatal("hash scratch was not cleared")
	}
}
