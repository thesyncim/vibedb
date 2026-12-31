package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func TestColumnarSeekParityAndZeroAlloc(t *testing.T) {
	for _, n := range []int{0, 1, 15, 16, 17, 32, 4096} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			keys := make([][]byte, n)
			for i := range n {
				// Mix normal and longer keys (>15 byte suffix to trigger 0xff escape tags).
				if i%7 == 0 {
					keys[i] = []byte(fmt.Sprintf("tenant-%04d/region-us-west-2/partition-%02d/item-%08d", i/128, i%4, i*2))
				} else {
					keys[i] = []byte(fmt.Sprintf("k%08d", i*2))
				}
			}
			// Re-sort because tenant-... and k... interleave.
			sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })

			var block []byte
			if n > 0 {
				var err error
				block, err = EncodeColumnarKeyBlockInto(nil, keys)
				if err != nil {
					t.Fatalf("EncodeColumnarKeyBlockInto: %v", err)
				}
			}
			refKeys, _, ok := columnbatch.DecodeKeyBlockInto(block, n, nil, nil)
			if !ok || len(refKeys) != n {
				t.Fatalf("DecodeKeyBlockInto: ok=%v len=%d want=%d", ok, len(refKeys), n)
			}

			// Probe every hit and miss (< first, between, > last).
			for i := range n {
				gotIdx, found, valid := columnbatch.SeekKeyBlock(block, n, keys[i])
				if !valid || !found || gotIdx != i {
					t.Fatalf("hit %d (%q): got=(%d,%v,%v)", i, keys[i], gotIdx, found, valid)
				}
				miss := append(append([]byte(nil), keys[i]...), '!')
				if gotIdx, found, valid := columnbatch.SeekKeyBlock(block, n, miss); !valid || found {
					t.Fatalf("miss after %d: got=(%d,%v,%v)", i, gotIdx, found, valid)
				}
			}
			if _, found, valid := columnbatch.SeekKeyBlock(block, n, []byte{0x00}); !valid || found {
				t.Fatalf("miss before first: found=%v valid=%v", found, valid)
			}
			if _, found, valid := columnbatch.SeekKeyBlock(block, n, []byte{0xff, 0xff}); !valid || found {
				t.Fatalf("miss after last: found=%v valid=%v", found, valid)
			}
			if _, found, valid := columnbatch.SeekKeyBlock(block, n, nil); !valid || found {
				t.Fatalf("empty key: found=%v valid=%v", found, valid)
			}

			if n == 4096 {
				hitKey := keys[3333]
				missKey := append(append([]byte(nil), keys[2222]...), 'z')
				hitAllocs := testing.AllocsPerRun(500, func() {
					idx, found, valid := columnbatch.SeekKeyBlock(block, n, hitKey)
					if !valid || !found || idx != 3333 {
						t.Fatalf("unexpected hit result: %d %v %v", idx, found, valid)
					}
				})
				missAllocs := testing.AllocsPerRun(500, func() {
					_, found, valid := columnbatch.SeekKeyBlock(block, n, missKey)
					if !valid || found {
						t.Fatalf("unexpected miss result: %v %v", found, valid)
					}
				})
				if hitAllocs != 0 || missAllocs != 0 {
					t.Fatalf("allocs hit=%.2f miss=%.2f, want 0", hitAllocs, missAllocs)
				}
			}
		})
	}
}

func TestColumnarSeekCorruption(t *testing.T) {
	keys := make([][]byte, 40)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%06d", i*2))
	}
	valid, err := EncodeColumnarKeyBlockInto(nil, keys)
	if err != nil {
		t.Fatal(err)
	}
	probe := keys[20]
	lastBlockMiss := []byte("key-999999")

	cases := []struct {
		name  string
		data  []byte
		rows  int
		probe []byte
	}{
		{"negative_rows", valid, -1, probe},
		{"too_many_rows", valid, ColumnarWideLeafMaxRows + 1, probe},
		{"non_empty_zero_rows", []byte{1}, 0, probe},
		{"truncated_restart_table", valid[:8], 40, probe},
		{"truncated_block_body", valid[:len(valid)-3], 40, lastBlockMiss},
		{"trailing_bytes", append(append([]byte(nil), valid...), 0xaa), 40, lastBlockMiss},
		{"nonzero_block0_off", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(b[0:4], binary.LittleEndian.Uint32(b[0:4])+1)
			return b
		}(), 40, probe},
		{"inverted_next_block_off", func() []byte {
			b := append([]byte(nil), valid...)
			b0 := binary.LittleEndian.Uint32(b[0:4])
			binary.LittleEndian.PutUint32(b[8:12], b0)
			return b
		}(), 40, probe},
		{"oob_block_off", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(b[4:8], uint32(len(b)+10))
			return b
		}(), 40, probe},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, ok := columnbatch.SeekKeyBlock(tc.data, tc.rows, tc.probe); ok {
				t.Fatalf("expected corruption rejection for %s", tc.name)
			}
		})
	}
}

func BenchmarkColumnarSeek4096(b *testing.B) {
	keys := make([][]byte, 4096)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("acct-%010d", i*2))
	}
	block, err := EncodeColumnarKeyBlockInto(nil, keys)
	if err != nil {
		b.Fatal(err)
	}
	hitKey := keys[2731]
	missKey := []byte("acct-0000005463")
	b.Run("DirectRestartSearch_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			idx, found, ok := columnbatch.SeekKeyBlock(block, 4096, hitKey)
			if !ok || !found || idx != 2731 {
				b.Fatalf("bad result: %d %v %v", idx, found, ok)
			}
		}
	})
	b.Run("DirectRestartSearch_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_, found, ok := columnbatch.SeekKeyBlock(block, 4096, missKey)
			if !ok || found {
				b.Fatalf("bad result: %v %v", found, ok)
			}
		}
	})
	b.Run("FullDecodeThenBinarySearch_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			decoded, _, ok := columnbatch.DecodeKeyBlockInto(block, 4096, nil, nil)
			if !ok {
				b.Fatal("decode failed")
			}
			idx, found := sort.Find(len(decoded), func(i int) int { return bytes.Compare(hitKey, decoded[i]) })
			if !found || idx != 2731 {
				b.Fatalf("bad result: %d %v", idx, found)
			}
		}
	})
}
