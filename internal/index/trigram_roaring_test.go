package index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"testing"
)

func genLogCorpus(n int) [][]byte {
	hosts := []string{"api.edge.local", "auth.core.local", "billing.prod.local", "cdn.static.local"}
	paths := []string{"/v1/orders/list", "/v1/users/profile", "/v1/health/check", "/v1/items/search", "/v1/metrics/push"}
	levels := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}

	docs := make([][]byte, n)
	for i := range n {
		extra := ""
		switch {
		case i%2000 == 0:
			extra = " token=RARE_SENTINEL_XYZ" // 0.05%
		case i%100 == 0:
			extra = " feature=MEDIUM_CANARY_BETA" // 1%
		case i%10 == 0:
			extra = " env=COMMON_PROD_CLUSTER" // 10%
		}
		docs[i] = []byte(fmt.Sprintf(
			"ts=%d level=%s host=%s path=%s req=%06d%s",
			1_700_000_000+i, levels[i%len(levels)], hosts[i%len(hosts)], paths[i%len(paths)], i, extra,
		))
	}
	return docs
}

func linearScanContains(docs [][]byte, needle []byte, dst []uint32) []uint32 {
	out := dst[:0]
	for i, d := range docs {
		if bytes.Contains(d, needle) {
			out = append(out, uint32(i))
		}
	}
	return out
}

func TestTRG1ExactParityAndShortFallback(t *testing.T) {
	docs := genLogCorpus(10_000)
	idx := BuildTrigramIndex(docs)

	patterns := [][]byte{
		[]byte("RARE_SENTINEL_XYZ"),   // 0.05%
		[]byte("MEDIUM_CANARY_BETA"),  // 1%
		[]byte("COMMON_PROD_CLUSTER"), // 10%
		[]byte("DOES_NOT_EXIST_999"),  // 0%
		[]byte("/users/prof"),         // mid-path
		[]byte("WARN"),                // 20%
		[]byte("xy"),                  // < 3 bytes fallback
		[]byte("a"),                   // 1 byte fallback
		[]byte(""),                    // empty fallback
	}
	var sc TrigramScratch
	var got, want []uint32
	for _, pat := range patterns {
		want = linearScanContains(docs, pat, want)
		got = idx.QueryLikeCandidatesInto(pat, got, &sc)
		// Filter through exact substring check via QueryLikeInto.
		got = idx.QueryLikeInto(pat, func(id uint32) bool {
			return bytes.Contains(docs[id], pat)
		}, got, &sc)
		if !slicesEqualU32(got, want) {
			t.Fatalf("pattern %q mismatch: got len=%d, want len=%d", pat, len(got), len(want))
		}
	}
}

func TestTRG1LongNeedleAndMixedSkewSwap(t *testing.T) {
	// Build a corpus where one trigram ("aaa") is very common (bitmap chunk) and
	// another ("zzz") is very rare inside chunk 0 (small array chunk), while
	// having a long needle (>16 unique trigrams) with duplicates.
	const n = 5000
	docs := make([][]byte, n)
	for i := range n {
		if i == 7 || i == 42 || i == 3000 {
			docs[i] = []byte("aaa_common_pad_zzz_unique_long_needle_0123456789abcdef_common_pad_aaa")
		} else {
			docs[i] = []byte("aaa_common_pad_filler_doc_body_repeated_common_pad_aaa")
		}
	}
	idx := BuildTrigramIndex(docs)
	var sc TrigramScratch
	var got, want []uint32
	for _, pat := range [][]byte{
		[]byte("aaa_common_pad_zzz_unique_long_needle_0123456789abcdef_common_pad_aaa"),
		[]byte("zzz_unique"),
		[]byte("common_pad_zzz"),
	} {
		want = linearScanContains(docs, pat, want)
		got = idx.QueryLikeInto(pat, func(id uint32) bool {
			return bytes.Contains(docs[id], pat)
		}, got, &sc)
		if !slicesEqualU32(got, want) {
			t.Fatalf("pattern %q mismatch: got=%v want=%v", pat, got, want)
		}
	}
}

func TestTRG1SerializationFailClosed(t *testing.T) {
	docs := genLogCorpus(500)
	idx := BuildTrigramIndex(docs)
	raw, err := idx.MarshalInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenTRG1(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumDocs() != idx.NumDocs() || got.NumTrigrams() != idx.NumTrigrams() {
		t.Fatalf("round-trip metadata mismatch")
	}
	var sc TrigramScratch
	for _, pat := range [][]byte{[]byte("RARE_SENTINEL_XYZ"), []byte("COMMON_PROD_CLUSTER"), []byte("NOPE")} {
		a := idx.QueryLikeCandidatesInto(pat, nil, &sc)
		b := got.QueryLikeCandidatesInto(pat, nil, &sc)
		if !slicesEqualU32(a, b) {
			t.Fatalf("round-trip query mismatch for %q", pat)
		}
	}

	reCRC := func(b []byte) []byte {
		cp := append([]byte(nil), b...)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc32.Checksum(cp[:len(cp)-4], trgCRCTable))
		return cp
	}
	cases := []struct {
		name string
		cor  func([]byte) []byte
	}{
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 9; return reCRC(c) }},
		{"truncated", func(b []byte) []byte { return b[:len(b)-5] }},
		{"trailing", func(b []byte) []byte { return append(append([]byte(nil), b...), 0x42) }},
		{"bitflip_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[trgHdrLen+1] ^= 0x01; return c }},
		{"bad_reserved", func(b []byte) []byte { c := append([]byte(nil), b...); c[32] = 1; return reCRC(c) }},
		{"gram_overflow", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			c[trgHdrLen+3] = 0x01 // > 0x00FFFFFF
			return reCRC(c)
		}},
		{"unsorted_grams", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			var tmp [trgEntryLen]byte
			copy(tmp[:], c[trgHdrLen:trgHdrLen+trgEntryLen])
			copy(c[trgHdrLen:trgHdrLen+trgEntryLen], c[trgHdrLen+trgEntryLen:trgHdrLen+2*trgEntryLen])
			copy(c[trgHdrLen+trgEntryLen:trgHdrLen+2*trgEntryLen], tmp[:])
			return reCRC(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenTRG1(tc.cor(raw)); !errors.Is(err, ErrTrigramCorrupt) {
				t.Fatalf("%s: got %v, want ErrTrigramCorrupt", tc.name, err)
			}
		})
	}
}

func TestTRG1ZeroAllocsWarm(t *testing.T) {
	docs := genLogCorpus(20_000)
	idx := BuildTrigramIndex(docs)
	var sc TrigramScratch
	dst := make([]uint32, 0, 4096)

	for _, pat := range [][]byte{
		[]byte("RARE_SENTINEL_XYZ"),
		[]byte("MEDIUM_CANARY_BETA"),
		[]byte("COMMON_PROD_CLUSTER"),
		[]byte("MISSING_PATTERN_ZZZ"),
	} {
		// Warm scratch capacity once.
		dst = idx.QueryLikeInto(pat, func(id uint32) bool { return bytes.Contains(docs[id], pat) }, dst, &sc)
		allocs := testing.AllocsPerRun(200, func() {
			dst = idx.QueryLikeInto(pat, func(id uint32) bool { return bytes.Contains(docs[id], pat) }, dst, &sc)
		})
		if allocs != 0 {
			t.Fatalf("pattern %q allocs/run = %.2f, want 0", pat, allocs)
		}
	}
}

func BenchmarkTRG1VsLinearScan100k(b *testing.B) {
	docs := genLogCorpus(100_000)
	idx := BuildTrigramIndex(docs)
	idxBytes := idx.SerializedSize()
	cases := []struct {
		name string
		pat  []byte
	}{
		{"rare_0.05pct", []byte("RARE_SENTINEL_XYZ")},
		{"medium_1pct", []byte("MEDIUM_CANARY_BETA")},
		{"common_10pct", []byte("COMMON_PROD_CLUSTER")},
		{"miss_0pct", []byte("DOES_NOT_EXIST_999")},
	}
	for _, tc := range cases {
		var sc TrigramScratch
		dst := make([]uint32, 0, 16384)
		b.Run(tc.name+"/TRG1", func(b *testing.B) {
			b.ReportMetric(float64(idxBytes), "idxB")
			b.ReportAllocs()
			for range b.N {
				dst = idx.QueryLikeInto(tc.pat, func(id uint32) bool {
					return bytes.Contains(docs[id], tc.pat)
				}, dst, &sc)
			}
		})
		b.Run(tc.name+"/LinearScan", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				dst = linearScanContains(docs, tc.pat, dst)
			}
		})
	}
}

func slicesEqualU32(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
