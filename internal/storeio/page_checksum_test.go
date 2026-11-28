package storeio

import (
	"fmt"
	"hash/crc32"
	"testing"
)

func TestPageChecksumParityAllSizes(t *testing.T) {
	table := crc32.MakeTable(crc32.Castagnoli)
	data := make([]byte, 65536+32)
	for i := range data {
		data[i] = byte(i*131 + i>>4 + 17)
	}
	for size := 0; size <= 65536; size++ {
		input := data[:size]
		if got, want := PageChecksum(input), crc32.Checksum(input, table); got != want {
			t.Fatalf("size=%d: PageChecksum=%08x, want %08x", size, got, want)
		}
	}
	boundarySizes := []int{
		0, 1, 15, 16, 63, 64, 127, 128, 129, 143, 144, 145,
		255, 256, 257, 1023, 1024, 1025, 4095, 4096, 4097, 65535, 65536,
	}
	for alignment := 1; alignment < 16; alignment++ {
		for _, size := range boundarySizes {
			input := data[alignment : alignment+size]
			if got, want := PageChecksum(input), crc32.Checksum(input, table); got != want {
				t.Fatalf("alignment=%d size=%d: PageChecksum=%08x, want %08x", alignment, size, got, want)
			}
		}
	}
}

func BenchmarkPageChecksum(b *testing.B) {
	for _, size := range []int{256, 1024, 4096, 65536} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			data := make([]byte, size)
			for i := range data {
				data[i] = byte(i*131 + i>>4 + 17)
			}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint32
			for range b.N {
				sink ^= PageChecksum(data)
			}
			if sink == 0 && b.N < 0 {
				b.Fatal(sink)
			}
		})
	}
}
