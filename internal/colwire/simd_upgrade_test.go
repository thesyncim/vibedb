package colwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestColwireIntFORDeltaZeroAllocs(t *testing.T) {
	const n = 2048
	// Large int64 base (9-byte varint) with small signed deltas triggers vecFORDelta.
	ts := make([]int64, n)
	rng := rand.New(rand.NewSource(42))
	cur := int64(1_700_000_000_000_000_000)
	for i := range n {
		ts[i] = cur
		cur += int64(rng.Intn(7) - 3)
	}
	st := statVec(ts)
	if !st.forDeltaUsable {
		t.Fatalf("expected vecFORDelta selected for large-base signed-delta ints, got forSize=%d deltaSize=%d forDeltaSize=%d",
			st.forSize, st.deltaSize, st.forDeltaSize)
	}

	// Random full-width int64 must NOT select vecFORDelta.
	rnd := make([]int64, n)
	for i := range n {
		rnd[i] = int64(rng.Uint64())
	}
	if sr := statVec(rnd); sr.forDeltaUsable {
		t.Fatalf("random int64 unexpectedly selected vecFORDelta (for=%d delta=%d forDelta=%d)",
			sr.forSize, sr.deltaSize, sr.forDeltaSize)
	}

	// Round-trip + warm zero-alloc check for encoder and decoder.
	enc := NewEncoder(1, Options{})
	buf := make([]byte, 0, n*10)
	encode := func() {
		for _, v := range ts {
			enc.AppendInt64(0, v)
			enc.EndRow()
		}
		buf = enc.AppendBatch(buf[:0])
	}
	encode()
	encode()

	var dec Decoder
	if _, err := dec.Decode(buf); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if got := dec.View(0).Ints(); !slices.Equal(got, ts) {
		t.Fatalf("round-trip mismatch (len got=%d want=%d)", len(got), len(ts))
	}

	// Constant large negative int64 also round-trips cleanly via vecFORDelta.
	neg := make([]int64, 64)
	for i := range neg {
		neg[i] = -1_000_000_000_000_000_000
	}
	for _, v := range neg {
		enc.AppendInt64(0, v)
		enc.EndRow()
	}
	negBuf := enc.AppendBatch(nil)
	if _, err := dec.Decode(negBuf); err != nil {
		t.Fatalf("constant neg decode failed: %v", err)
	}
	if !slices.Equal(dec.View(0).Ints(), neg) {
		t.Fatal("constant neg mismatch")
	}

	// Warm zero-alloc gates on the vecFORDelta batch.
	if a := testing.AllocsPerRun(100, encode); a != 0 {
		t.Fatalf("vecFORDelta encode warm allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, err := dec.Decode(buf); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("vecFORDelta decode warm allocs = %v, want 0", a)
	}
}

func TestColwireIntFORDeltaFailClosed(t *testing.T) {
	// Helper to wrap raw vecFORDelta payload into a Decoder.readModeVec check.
	checkBad := func(name string, payload []byte, n int) {
		t.Helper()
		var dec Decoder
		r := reader{b: payload}
		_ = dec.readModeVec(&r, vecFORDelta, n)
		if !r.bad {
			t.Fatalf("%s: expected fail-closed r.bad=true", name)
		}
	}

	checkBad("n<2", make([]byte, 16), 1)
	checkBad("n=0", make([]byte, 16), 0)
	checkBad("short header", make([]byte, 8), 4)
	for _, badBW := range []byte{65, 127, 255} {
		hdr := make([]byte, 64)
		hdr[8] = badBW
		checkBad("invalid bw", hdr, 4)
	}
	// Valid bw=4 for n=5 needs 9 + ceil(4*4/8) = 11 bytes. 10 must fail.
	trunc := make([]byte, 10)
	trunc[8] = 4
	checkBad("truncated packed bytes", trunc, 5)
	// Valid bw=64 for n=4 needs 9 + 24 = 33 bytes. 32 must fail.
	trunc64 := make([]byte, 32)
	trunc64[8] = 64
	checkBad("truncated bw64", trunc64, 4)

	// Extreme deltas including math.MinInt64 / math.MaxInt64 round-trip cleanly.
	extremes := []int64{0, math.MinInt64, math.MaxInt64, math.MinInt64, 0, -1, 1}
	enc := NewEncoder(1, Options{})
	raw := enc.appendVec(nil, extremes)
	var dec Decoder
	r := reader{b: raw}
	got := dec.readVec(&r, len(extremes))
	if r.bad || r.off != len(raw) || !slices.Equal(got, extremes) {
		t.Fatalf("extremes round-trip failed: bad=%v off=%d/%d got=%v want=%v", r.bad, r.off, len(raw), got, extremes)
	}
}

func TestAppendKeptBlocksMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, rows := range []int{1, 63, 64, 65, 130, 512} {
		words := (rows + 63) >> 6
		keep := make([]uint64, words)
		kept := 0
		for i := range rows {
			if rng.Intn(4) == 0 {
				keep[i>>6] |= uint64(1) << (i & 63)
				kept++
			}
		}
		if kept == 0 {
			keep[0] |= 1
			kept = 1
		}
		// Col 0: NOT NULL ints.
		col0 := make([]int64, rows)
		// Col 1: nullable ints (mixed sparse/all-null words).
		col1Nulls := make([]uint64, words)
		col1 := make([]int64, 0, rows)
		for i := range rows {
			col0[i] = int64(i*17 - 100)
			if (i>>6) == 1 || i%3 == 0 {
				col1Nulls[i>>6] |= uint64(1) << (i & 63)
			} else {
				col1 = append(col1, int64(i*31))
			}
		}
		// Col 2: NOT NULL dict strings.
		entries := [][]byte{[]byte(`"alpha"`), []byte(`"beta"`), []byte(`"gamma"`)}
		codes := make([]int64, rows)
		for i := range rows {
			codes[i] = int64(i % len(entries))
		}
		blocks := []storeio.ColumnBlock{
			{Kind: storeio.ColumnBlockInts, Count: len(col0), Ints: col0},
			{Kind: storeio.ColumnBlockInts, Count: len(col1), Ints: col1, Nulls: col1Nulls},
			{Kind: storeio.ColumnBlockDict, Count: len(codes), Codes: codes, Entries: entries},
		}
		outputs := []int{0, 1, 2}

		enc := NewEncoder(3, Options{})
		enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
		batch := enc.AppendBatch(nil)

		var dec Decoder
		if _, err := dec.Decode(batch); err != nil {
			t.Fatalf("rows=%d decode failed: %v", rows, err)
		}
		if dec.Rows() != kept {
			t.Fatalf("rows=%d got kept=%d want %d", rows, dec.Rows(), kept)
		}

		// Verify col 0 exact values.
		var want0 []int64
		var want1Vals []int64
		var want1Null []bool
		var want2 []string
		val1 := 0
		for i := range rows {
			isNull1 := col1Nulls[i>>6]>>(i&63)&1 != 0
			var v1 int64
			if !isNull1 {
				v1 = col1[val1]
				val1++
			}
			if keep[i>>6]>>(i&63)&1 != 0 {
				want0 = append(want0, col0[i])
				want1Null = append(want1Null, isNull1)
				if !isNull1 {
					want1Vals = append(want1Vals, v1)
				}
				want2 = append(want2, string(entries[codes[i]][1:len(entries[codes[i]])-1]))
			}
		}
		if got0 := dec.View(0).Ints(); !slices.Equal(got0, want0) {
			t.Fatalf("rows=%d col0 mismatch got=%v want=%v", rows, got0, want0)
		}
		v1View := dec.View(1)
		if !slices.Equal(v1View.Ints(), want1Vals) {
			t.Fatalf("rows=%d col1 vals mismatch got=%v want=%v", rows, v1View.Ints(), want1Vals)
		}
		for i, wantN := range want1Null {
			gotN := v1View.allNull || (v1View.bitmap != nil && v1View.bitmap[i>>3]>>(i&7)&1 != 0)
			if gotN != wantN {
				t.Fatalf("rows=%d col1 null[%d]=%v want %v", rows, i, gotN, wantN)
			}
		}
		v2 := dec.View(2).Strings()
		for i, w := range want2 {
			if got := string(v2.At(i)); got != w {
				t.Fatalf("rows=%d col2[%d]=%q want %q", rows, i, got, w)
			}
		}
	}
}

func TestPlainContentAndStringEndControlBytes(t *testing.T) {
	// Ensure stringEnd matches scalar semantics on clean/escaped/control inputs.
	for _, s := range [][]byte{
		[]byte(`"short"`),
		[]byte(`"short\nesc"`),
		[]byte(`"a_very_long_clean_string_over_32_bytes_0123456789"`),
		[]byte(`"a_very_long_escaped_string_over_32_bytes_\"quote\"_end"`),
		append(append([]byte(`"long_ctrl_`), 0x07), []byte(`_trailing_bytes_12345"`)...),
		[]byte(`"unterminated_very_long_string_with_no_closing_quote`),
	} {
		end, plain := stringEnd(s, 0)
		if bytes.HasPrefix(s, []byte(`"unterminated`)) {
			if end != -1 {
				t.Fatalf("unterminated string returned end=%d", end)
			}
			continue
		}
		if end != len(s) {
			t.Fatalf("string %q end=%d want %d", s, end, len(s))
		}
		wantPlain := plainContent(s[1 : len(s)-1])
		if plain != wantPlain {
			t.Fatalf("string %q plain=%v want %v", s, plain, wantPlain)
		}
	}
}

func FuzzColwireIntFORDelta(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add([]byte{0xff, 0x00, 0x01, 0x80, 0x7f, 0x04, 0x10, 0x20, 0x30})
	f.Add([]byte("plain text without any json escapes at all 0123456789"))
	f.Add([]byte("text with \"quote\" and \\backslash\\ and \n control"))
	f.Fuzz(func(t *testing.T, data []byte) {
		// 1. FindJSONEscape == scalar reference.
		if got, want := FindJSONEscape(data), findJSONEscapeScalar(data); got != want {
			t.Fatalf("FindJSONEscape mismatch got=%d want=%d", got, want)
		}
		// 2. Arbitrary raw bytes into vecFORDelta decoder must fail closed or succeed safely.
		for _, n := range []int{0, 1, 2, 7, 33} {
			var dec Decoder
			r := reader{b: data}
			got := dec.readModeVec(&r, vecFORDelta, n)
			if !r.bad {
				if n < 2 || len(got) != n {
					t.Fatalf("invalid decode succeeded n=%d len=%d", n, len(got))
				}
				// Re-verify against FORDeltaDecodeU64Into scalar path.
				if len(data) >= 9 {
					bw := data[8]
					need, ok := BitpackByteLen(n-1, bw)
					if !ok || 9+need > len(data) {
						t.Fatalf("bad length accepted bw=%d n=%d", bw, n)
					}
					scalar := make([]uint64, n)
					scalar[0] = binary.LittleEndian.Uint64(data[0:8])
					if n > 1 && bw > 0 {
						bitpackDecodeU64Scalar(scalar[1:], data[9:9+need], bw)
						cur := scalar[0]
						for i := 1; i < n; i++ {
							z := scalar[i]
							cur += uint64(int64(z>>1) ^ -int64(z&1))
							scalar[i] = cur
						}
					} else if n > 1 {
						for i := 1; i < n; i++ {
							scalar[i] = scalar[0]
						}
					}
					for i := range n {
						if uint64(got[i]) != scalar[i] {
							t.Fatalf("simd!=scalar at %d: got=%d want=%d", i, got[i], scalar[i])
						}
					}
				}
			}
		}
		// 3. Round-trip arbitrary int64 vectors through Encoder/Decoder.
		count := len(data) / 8
		if count == 0 || count > 256 {
			return
		}
		vals := make([]int64, count)
		for i := range count {
			vals[i] = int64(binary.LittleEndian.Uint64(data[i*8:]))
		}
		enc := NewEncoder(1, Options{})
		wire := enc.appendVec(nil, vals)
		var dec Decoder
		r := reader{b: wire}
		got := dec.readVec(&r, count)
		if r.bad || r.off != len(wire) || !slices.Equal(got, vals) {
			t.Fatalf("intvec round-trip failed count=%d bad=%v off=%d/%d", count, r.bad, r.off, len(wire))
		}
	})
}

func BenchmarkColwireSIMDUpgrade(b *testing.B) {
	const n = 4096
	rng := rand.New(rand.NewSource(7))
	mono := make([]int64, n)
	clustered := make([]int64, n)
	randomInts := make([]int64, n)
	cur := int64(1_700_000_000_000_000_000)
	for i := range n {
		mono[i] = int64(100_000 + i*7)
		clustered[i] = cur
		cur += int64(rng.Intn(7) - 3)
		randomInts[i] = int64(rng.Uint64())
	}

	for _, tc := range []struct {
		name string
		vals []int64
	}{
		{"ints_mono", mono},
		{"ints_clustered_signed", clustered},
		{"ints_random", randomInts},
	} {
		enc := NewEncoder(1, Options{})
		buf := make([]byte, 0, n*10)
		encode := func() {
			for _, v := range tc.vals {
				enc.AppendInt64(0, v)
				enc.EndRow()
			}
			buf = enc.AppendBatch(buf[:0])
		}
		encode()
		encode()
		b.Run(tc.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				encode()
			}
			b.ReportMetric(float64(len(buf))/n, "B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
		var dec Decoder
		if _, err := dec.Decode(buf); err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := dec.Decode(buf); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(buf))/n, "B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}

	// JSON escape scanning via live plainContent and stringEnd.
	clean4K := append(append([]byte{'"'}, bytes.Repeat([]byte("https://example.com/api/v1/items/123456?a=b&c=d;"), 85)...), '"')
	esc4K := bytes.Clone(clean4K)
	esc4K[len(esc4K)/2] = '\\'
	b.Run("stringEnd_clean_4KiB", func(b *testing.B) {
		b.SetBytes(int64(len(clean4K)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			end, ok := stringEnd(clean4K, 0)
			if end != len(clean4K) || !ok {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("plainContent_clean_4KiB", func(b *testing.B) {
		inner := clean4K[1 : len(clean4K)-1]
		b.SetBytes(int64(len(inner)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if !plainContent(inner) {
				b.Fatal("unexpected")
			}
		}
	})

	// Multi-column AppendKeptBlocks (8 NOT NULL cols, ~5% kept).
	const keepRows = 1024
	words := (keepRows + 63) >> 6
	keep := make([]uint64, words)
	kept := 0
	for i := range keepRows {
		if i%20 == 0 {
			keep[i>>6] |= uint64(1) << (i & 63)
			kept++
		}
	}
	blocks := make([]storeio.ColumnBlock, 8)
	outputs := make([]int, 8)
	for c := range 8 {
		vals := make([]int64, keepRows)
		for i := range keepRows {
			vals[i] = int64(c*10000 + i)
		}
		blocks[c] = storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: keepRows, Ints: vals}
		outputs[c] = c
	}
	enc := NewEncoder(8, Options{})
	enc.AppendKeptBlocks(keepRows, kept, keep, blocks, outputs)
	enc.Reset(8)
	b.Run("kept_blocks_sparse_8col_1024", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			enc.AppendKeptBlocks(keepRows, kept, keep, blocks, outputs)
			enc.Reset(8)
		}
	})

	// Null-bitmap decode popcount benchmark.
	encNull := NewEncoder(1, Options{})
	for i := range n {
		if i%7 == 0 {
			encNull.AppendNull(0)
		} else {
			encNull.AppendInt64(0, int64(i))
		}
		encNull.EndRow()
	}
	nullBuf := encNull.AppendBatch(nil)
	var decNull Decoder
	b.Run("null_bitmap_decode_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := decNull.Decode(nullBuf); err != nil {
				b.Fatal(err)
			}
		}
	})
}
