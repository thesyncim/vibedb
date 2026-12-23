package storeio

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func buildEFTestContainer(card int, seed uint64) (vals []uint16, encoded []byte) {
	rng := rand.New(rand.NewPCG(seed, seed+1))
	seen := make([]bool, 65536)
	vals = make([]uint16, 0, card)
	for len(vals) < card {
		v := uint16(rng.IntN(65536))
		if seen[v] {
			continue
		}
		seen[v] = true
		vals = append(vals, v)
	}
	// Simple insertion sort? Use counting sweep over seen for O(65536) exact sort.
	vals = vals[:0]
	for i := range 65536 {
		if seen[i] {
			vals = append(vals, uint16(i))
		}
	}
	encoded = efEncodeInto(nil, vals)
	return vals, encoded
}

func TestEFBulkDecodeParityAndBounds(t *testing.T) {
	cards := []int{1, 2, 3, 7, 15, 16, 17, 63, 64, 127, 256, 513, 1024, 2048, 4095, 4096}
	var dst [vrpMaxArr]uint16
	var bm [8192]byte
	for i, card := range cards {
		want, enc := buildEFTestContainer(card, uint64(100+i))
		if !efValidate(enc, card) {
			t.Fatalf("card=%d: efValidate rejected valid encoding", card)
		}
		got := efDecodeInto(dst[:], enc, card)
		if len(got) != len(want) {
			t.Fatalf("card=%d: len=%d want=%d", card, len(got), len(want))
		}
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("card=%d idx=%d: got=%d want=%d", card, j, got[j], want[j])
			}
		}
		// Verify zero-alloc decode warm.
		if a := testing.AllocsPerRun(50, func() { _ = efDecodeInto(dst[:], enc, card) }); a != 0 {
			t.Fatalf("card=%d: efDecodeInto allocated %.2f allocs/run", card, a)
		}
		// Reference bitmap compare (direct single-pass scatter + fillChunkBM).
		var refBM [8192]byte
		for _, v := range want {
			refBM[v>>3] |= 1 << (v & 7)
		}
		clear(bm[:])
		var arr []uint16
		res := fillChunkBM(&bm, RoaringEliasFano, uint32(card), 0, enc, &arr)
		if string(res) != string(refBM[:]) {
			t.Fatalf("card=%d: fillChunkBM bitmap mismatch", card)
		}
		efScatterIntoBitmap(&bm, enc, card)
		if bm != refBM {
			t.Fatalf("card=%d: efScatterIntoBitmap mismatch", card)
		}
		if a := testing.AllocsPerRun(50, func() { efScatterIntoBitmap(&bm, enc, card) }); a != 0 {
			t.Fatalf("card=%d: efScatterIntoBitmap allocated %.2f allocs/run", card, a)
		}
	}
	// Fail-closed bounds checks on truncated/invalid EF inputs (must not panic).
	var badInputs = []struct {
		card int
		data []byte
	}{
		{0, nil},
		{-1, []byte{4, 0, 0, 0}},
		{vrpMaxArr + 1, []byte{4, 0, 0, 0}},
		{16, []byte{4, 0}},
		{16, []byte{17, 0, 0, 0}},
		{16, []byte{12, 0, 1, 0, 0xff}},
	}
	for _, tc := range badInputs {
		_ = efDecodeInto(dst[:], tc.data, tc.card)
		efScatterIntoBitmap(&bm, tc.data, tc.card)
	}
}

func buildBSITopKBenchView(tb testing.TB, rows int, maxVal int64) (*BSIView, []byte) {
	tb.Helper()
	rng := rand.New(rand.NewPCG(77, 88))
	vals := make([]int64, rows)
	valid := make([]bool, rows)
	for i := range rows {
		vals[i] = int64(rng.IntN(int(maxVal)))
		valid[i] = true
	}
	raw, err := BuildBSIInto(nil, vals, valid, nil)
	if err != nil {
		tb.Fatal(err)
	}
	var v BSIView
	if err := OpenBSIInto(raw, &v); err != nil {
		tb.Fatal(err)
	}
	return &v, raw
}

func BenchmarkEFDecode(b *testing.B) {
	for _, card := range []int{256, 1024, 4096} {
		_, enc := buildEFTestContainer(card, uint64(card))
		var dst [vrpMaxArr]uint16
		var bm [8192]byte
		b.Run(fmt.Sprintf("card=%d", card), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = efDecodeInto(dst[:], enc, card)
			}
		})
		b.Run(fmt.Sprintf("scatter/card=%d", card), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				efScatterIntoBitmap(&bm, enc, card)
			}
		})
	}
}

func BenchmarkBSITopKEFAndBitmap(b *testing.B) {
	for _, rows := range []int{8192, 32768, 131072} {
		v, _ := buildBSITopKBenchView(b, rows, 100_000)
		var sc BSITopKScratch
		var out []BSITopKEntry
		// Warm scratch.
		out = v.TopKInto(out[:0], nil, 10, true, false, &sc)
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out = v.TopKInto(out[:0], nil, 10, true, false, &sc)
			}
		})
		_ = out
	}
}
