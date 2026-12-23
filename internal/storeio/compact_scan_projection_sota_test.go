package storeio

import (
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestAppendPreparedCompactPrimarySummariesZeroAllocs(t *testing.T) {
	ptr, err := vibejson.CompilePointer("/score")
	if err != nil {
		t.Fatal(err)
	}
	var b UnifiedPrimaryLeafBuilder
	b.compactSummaryPointers = []vibejson.CompiledPointer{ptr}
	b.compactSummaryMin = [][]byte{[]byte("001")}
	b.compactSummaryMax = [][]byte{[]byte("999")}
	b.compactSummaryValid = []bool{true}
	dst := make([]byte, 0, 128)
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		dst, err = appendPreparedCompactPrimarySummaries(dst[:0], &b, 10)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("appendPreparedCompactPrimarySummaries allocs=%v, want 0", allocs)
	}
}

func BenchmarkAppendPreparedCompactPrimarySummaries(b *testing.B) {
	ptr, err := vibejson.CompilePointer("/score")
	if err != nil {
		b.Fatal(err)
	}
	var lb UnifiedPrimaryLeafBuilder
	lb.compactSummaryPointers = []vibejson.CompiledPointer{ptr}
	lb.compactSummaryMin = [][]byte{[]byte("001")}
	lb.compactSummaryMax = [][]byte{[]byte("999")}
	lb.compactSummaryValid = []bool{true}
	dst := make([]byte, 0, 128)
	b.ReportAllocs()
	for b.Loop() {
		dst, err = appendPreparedCompactPrimarySummaries(dst[:0], &lb, 10)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCompactAlphabetSIMDDecode(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"64B", 64}, {"256B", 256}, {"1024B", 1024}} {
		data := make([]byte, (3+tc.size*5+7)/8+16)
		for i := range tc.size {
			compactPutBits(data, 3+i*5, 5, uint64(i%26))
		}
		dst := make([]byte, tc.size)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				n, ok := compactScanAlphabetSIMD(dst, data, 3, 5, 26, 'a')
				if !ok || n < 0 {
					b.Fatalf("compactScanAlphabetSIMD failed: n=%d ok=%v", n, ok)
				}
			}
		})
	}
}
