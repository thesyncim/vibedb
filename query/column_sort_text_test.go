package query

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func makeBenchURLDict(rows int) (dict []colString, ints []int64, nulls []bool) {
	rng := rand.New(rand.NewPCG(42, 7))
	dict = make([]colString, 0, rows)
	ints = make([]int64, rows)
	nulls = make([]bool, rows)
	perm := rng.Perm(rows)
	for i, id := range perm {
		id1 := id + 1
		if id1%29 == 0 {
			nulls[i] = true
			continue
		}
		var s string
		if id1%11 == 0 {
			s = fmt.Sprintf("https://cdn.example.net/assets/widget-%d/img.webp", id1%200)
		} else {
			s = fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", id1)
		}
		ints[i] = int64(len(dict))
		dict = append(dict, colString{text: []byte(s)})
	}
	return dict, ints, nulls
}

func TestColumnSortTextRadixEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewPCG(17, 23))
	cases := []struct {
		name  string
		build func() (dict []colString, ints []int64, nulls []bool, tie []int64)
	}{
		{
			name: "urls_with_ties_and_nulls",
			build: func() ([]colString, []int64, []bool, []int64) {
				d, ints, nulls := makeBenchURLDict(4096)
				tie := make([]int64, len(ints))
				for i := range tie {
					tie[i] = int64(len(ints) - i)
				}
				return d, ints, nulls, tie
			},
		},
		{
			name: "long_common_prefix_and_short_tails",
			build: func() ([]colString, []int64, []bool, []int64) {
				prefix := bytes.Repeat([]byte("a"), 32)
				var d []colString
				const n = 1500
				ints := make([]int64, n)
				nulls := make([]bool, n)
				tie := make([]int64, n)
				for i := range n {
					var s []byte
					switch i % 6 {
					case 0:
						s = append([]byte(nil), prefix...)
					case 1:
						s = append(append([]byte(nil), prefix...), "x"...)
					case 2:
						s = append(append([]byte(nil), prefix...), "xyz"...)
					case 3:
						s = append(append([]byte(nil), prefix...), "12345678"...)
					case 4:
						s = append(append([]byte(nil), prefix...), fmt.Sprintf("12345678%04d", i%50)...)
					default:
						s = append(append([]byte(nil), prefix...), fmt.Sprintf("%03d", rng.IntN(200))...)
					}
					d = append(d, colString{text: s})
					ints[i] = int64(i)
					nulls[i] = i%13 == 0
					tie[i] = int64(rng.IntN(5))
				}
				return d, ints, nulls, tie
			},
		},
		{
			name: "binary_bytes_and_embedded_nul",
			build: func() ([]colString, []int64, []bool, []int64) {
				const n = 1024
				d := make([]colString, n)
				ints := make([]int64, n)
				tie := make([]int64, n)
				for i := range n {
					ln := rng.IntN(24)
					b := make([]byte, ln)
					for j := range b {
						if j%5 == 0 {
							b[j] = 0
						} else {
							b[j] = byte(rng.IntN(256))
						}
					}
					d[i] = colString{text: b}
					ints[i] = int64(i)
					tie[i] = int64(i % 7)
				}
				return d, ints, nil, tie
			},
		},
		{
			name: "all_identical",
			build: func() ([]colString, []int64, []bool, []int64) {
				const n = 512
				d := []colString{{text: []byte("https://same.example.com/path/to/resource")}}
				ints := make([]int64, n)
				tie := make([]int64, n)
				for i := range tie {
					tie[i] = int64(rng.IntN(100))
				}
				return d, ints, nil, tie
			},
		},
		{
			name: "all_null",
			build: func() ([]colString, []int64, []bool, []int64) {
				const n = 256
				d := []colString{{text: []byte("unused")}}
				ints := make([]int64, n)
				nulls := make([]bool, n)
				tie := make([]int64, n)
				for i := range nulls {
					nulls[i] = true
					tie[i] = int64(n - i)
				}
				return d, ints, nulls, tie
			},
		},
		{
			name: "multi_key_packed_prefix_then_text",
			build: func() ([]colString, []int64, []bool, []int64) {
				d, ints, nulls := makeBenchURLDict(2048)
				tie := make([]int64, len(ints))
				for i := range tie {
					tie[i] = int64(i % 3)
				}
				return d, ints, nulls, tie
			},
		},
		{
			name: "single_word_short_ties_desc",
			build: func() ([]colString, []int64, []bool, []int64) {
				const n = 1000
				words := [][]byte{
					[]byte("a"),
					[]byte("a\x00"),
					[]byte("a\x00\x00"),
					[]byte("a\x00\x00\x00\x00\x00\x00\x00"),
					[]byte("a\x00\x00\x00\x00\x00\x00\x00\x00"),
					[]byte("a\x00\x00\x00\x00\x00\x00\x00b"),
				}
				d := make([]colString, len(words))
				for i, w := range words {
					d[i] = colString{text: w}
				}
				ints := make([]int64, n)
				tie := make([]int64, n)
				for i := range n {
					ints[i] = int64(rng.IntN(len(words)))
					tie[i] = int64(rng.IntN(17))
				}
				return d, ints, nil, tie
			},
		},
	}

	var s colSort
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dict, ints, nulls, tie := tc.build()
			n := len(ints)
			for _, desc := range []bool{false, true} {
				for _, nullsFirst := range []bool{false, true} {
					if tc.name == "multi_key_packed_prefix_then_text" {
						keys := s.begin(2)
						keys[0] = colSortKey{vec: colVec{ints: tie}, typ: colType{kind: colInt, width: 8}}
						keys[1] = colSortKey{vec: colVec{ints: ints, nulls: nulls, dict: dict}, typ: colType{kind: colText}, desc: desc, nullsFirst: nullsFirst}
					} else {
						keys := s.begin(2)
						keys[0] = colSortKey{vec: colVec{ints: ints, nulls: nulls, dict: dict}, typ: colType{kind: colText}, desc: desc, nullsFirst: nullsFirst}
						keys[1] = colSortKey{vec: colVec{ints: tie}, typ: colType{kind: colInt, width: 8}, desc: !desc}
					}
					want := make([]int32, n)
					for i := range want {
						want[i] = int32(i)
					}
					slices.SortStableFunc(want, func(a, b int32) int {
						return s.compare(a, b, 0, len(s.keys))
					})
					for _, keep := range []int{0, 1, 5, 31, 64, n / 4, n} {
						k := min(keep, n)
						s.first(n, k)
						for i := range k {
							if s.items[i].row != want[i] {
								t.Fatalf("desc=%v nf=%v keep=%d pos=%d got=%d want=%d", desc, nullsFirst, k, i, s.items[i].row, want[i])
							}
						}
					}
				}
			}
		})
	}
}

func BenchmarkColSortTextURL200k(b *testing.B) {
	dict, ints, nulls := makeBenchURLDict(200_000)
	var s colSort
	for _, tc := range []struct {
		name string
		desc bool
		keep int
	}{
		{"full_asc", false, 200_000},
		{"full_desc", true, 200_000},
		{"limit5_desc", true, 5},
		{"limit500_asc", false, 500},
	} {
		b.Run(tc.name, func(b *testing.B) {
			keys := s.begin(1)
			keys[0] = colSortKey{
				vec:  colVec{ints: ints, nulls: nulls, dict: dict},
				typ:  colType{kind: colText},
				desc: tc.desc,
			}
			// Warmup once.
			s.first(len(ints), tc.keep)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				s.first(len(ints), tc.keep)
			}
		})
	}
}
