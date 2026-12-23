//go:build go1.27 && !go1.28 && goexperiment.simd && (amd64 || arm64)

package tin

import (
	"bytes"
	"strings"
	"testing"
)

func TestFoldASCIIWideParityAndZeroAllocs(t *testing.T) {
	lengths := []int{0, 1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 257, 1024}
	sample := "Hello, WORLD! 0123456789 ABCDEFGHIJKLMNOPQRSTUVWXYZ _-.\x80\xff\xc3\xa9"
	for _, n := range lengths {
		srcStr := strings.Repeat(sample, n/len(sample)+1)[:n]
		srcBytes := []byte(srcStr)
		want := make([]byte, n)
		for i := range n {
			want[i] = foldByte(srcBytes[i])
		}
		gotStr := make([]byte, n)
		foldASCIIWide(gotStr, srcStr)
		if !bytes.Equal(gotStr, want) {
			t.Fatalf("len=%d foldASCIIWide mismatch", n)
		}
		gotBytes := make([]byte, n)
		foldASCIIWideBytes(gotBytes, srcBytes)
		if !bytes.Equal(gotBytes, want) {
			t.Fatalf("len=%d foldASCIIWideBytes mismatch", n)
		}
	}
	src := strings.Repeat(sample, 20)[:1024]
	srcB := []byte(src)
	dst := make([]byte, len(src))
	if a := testing.AllocsPerRun(200, func() {
		foldASCIIWide(dst, src)
		foldASCIIWideBytes(dst, srcB)
	}); a != 0 {
		t.Fatalf("foldASCIIWide* allocs=%v want=0", a)
	}
}

func BenchmarkFoldASCIIWide(b *testing.B) {
	for _, size := range []int{64, 256, 1024} {
		src := strings.Repeat("TheQuickBrownFoxJUMPSOver1234567", size/32+1)[:size]
		srcB := []byte(src)
		dst := make([]byte, size)
		b.Run("string_"+string(rune('0'+size/1000))+map[int]string{64: "64", 256: "256", 1024: "024"}[size], func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				foldASCIIWide(dst, src)
			}
		})
		b.Run("bytes_"+string(rune('0'+size/1000))+map[int]string{64: "64", 256: "256", 1024: "024"}[size], func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				foldASCIIWideBytes(dst, srcB)
			}
		})
	}
}
