package storeio

import (
	"fmt"
	"testing"
)

func BenchmarkLane31GPrefixEqualHead(b *testing.B) {
	const size = 4096
	a := make([]byte, size)
	c := make([]byte, size)
	for i := range size {
		a[i] = byte(i*13 + 7)
		c[i] = a[i]
	}
	c[size-1] ^= 1
	b.SetBytes(size)
	b.ReportAllocs()
	var sink int
	for b.Loop() {
		sink += compactCommonPrefixEqualHead(a, c)
	}
	_ = sink
}

func BenchmarkLane31GVCD1DecodeWidths(b *testing.B) {
	const rows = 32768
	colA := make([]int64, rows)
	for i := range rows {
		colA[i] = 1_700_000_000 + int64(i)*3
	}
	for _, bw := range []int{7, 10, 16, 20} {
		colB := make([]int64, rows)
		span := int64(1)<<bw - 1
		for i := range rows {
			colB[i] = colA[i] + 5 + int64((uint64(i)*2654435761)&uint64(span))
		}
		var sc VCC1Scratch
		enc, err := BuildCrossDeltaInto(nil, colA, colB, nil, 0, &sc)
		if err != nil {
			b.Fatalf("bw=%d: %v", bw, err)
		}
		var dv CrossDeltaView
		if err := OpenVCD1Into(enc, &dv); err != nil {
			b.Fatalf("bw=%d open: %v", bw, err)
		}
		dst := make([]int64, rows)
		dst, _ = dv.DecodeInto(dst[:0], colA, &sc)
		b.Run(fmt.Sprintf("bw%d", bw), func(b *testing.B) {
			b.SetBytes(rows * 8)
			b.ReportAllocs()
			for b.Loop() {
				var e error
				dst, e = dv.DecodeInto(dst[:0], colA, &sc)
				if e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}
