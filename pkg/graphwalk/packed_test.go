package graphwalk

import (
	"encoding/binary"
	"fmt"
	"testing"
)

func TestPacked(t *testing.T) {
	for offset := 0; offset < 16; offset++ {
		var data [16 + 260*4]byte
		for i := 0; i < 260; i++ {
			binary.LittleEndian.PutUint32(data[offset+i*4:], uint32(i)*0x9e3779b1)
		}
		for n := 0; n < 260; n++ {
			ids := data[offset : offset+4*n]
			for _, j := range []int{0, n / 2, n - 1, n} {
				target := uint32(j) * 0x9e3779b1
				if Contains(ids, target) != containsScalar(ids, target) {
					t.Fatalf("offset=%d n=%d j=%d", offset, n, j)
				}
			}
		}
	}
}

func BenchmarkGraphPacked(b *testing.B) {
	for _, n := range []int{4, 16, 64, 256, 1024} {
		data := make([]byte, n*4+1)[1:]
		binary.LittleEndian.PutUint32(data[len(data)-4:], 0xffffffff)
		for _, tc := range []struct {
			name string
			fn   func([]byte, uint32) bool
		}{{"scalar", containsScalar}, {"dispatch", Contains}} {
			b.Run(fmt.Sprintf("%d/%s", n, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if !tc.fn(data, 0xffffffff) {
						b.Fatal("miss")
					}
				}
			})
		}
	}
}
