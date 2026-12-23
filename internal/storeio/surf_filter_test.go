package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func surfTestDatasets() []struct {
	name string
	keys [][]byte
} {
	const n = 2048
	ids := make([][]byte, n)
	ts := make([][]byte, n)
	urls := make([][]byte, n)
	comp := make([][]byte, n)
	for i := range n {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(i*17+5))
		ids[i] = b

		tb := make([]byte, 8)
		binary.BigEndian.PutUint64(tb, uint64(1735000000_000_000_000)+uint64(i)*1_000_000)
		ts[i] = tb

		urls[i] = []byte(fmt.Sprintf("https://example.com/api/v1/items/%04d/details", i*3))
		comp[i] = []byte(fmt.Sprintf("tenant-%02d/region-%02d/row-%06d", i/64, (i/8)%8, i*5))
	}
	return []struct {
		name string
		keys [][]byte
	}{
		{"sorted_ids", ids},
		{"timestamps", ts},
		{"urls", urls},
		{"composite_strings", comp},
	}
}

func surfTestModes() []struct {
	name string
	opt  SuRFOptions
} {
	return []struct {
		name string
		opt  SuRFOptions
	}{
		{"base", SuRFOptions{SuffixType: SuRFSuffixNone}},
		{"hash4", SuRFOptions{SuffixType: SuRFSuffixHash, SuffixBits: 4}},
		{"hash8", SuRFOptions{SuffixType: SuRFSuffixHash, SuffixBits: 8}},
		{"real4", SuRFOptions{SuffixType: SuRFSuffixReal, SuffixBits: 4}},
		{"real8", SuRFOptions{SuffixType: SuRFSuffixReal, SuffixBits: 8}},
	}
}

func TestSuRFFilterZeroFalseNegativesAndFPRReport(t *testing.T) {
	for _, ds := range surfTestDatasets() {
		for _, mode := range surfTestModes() {
			t.Run(ds.name+"/"+mode.name, func(t *testing.T) {
				raw, err := BuildSuRFFilterInto(nil, ds.keys, mode.opt)
				if err != nil {
					t.Fatalf("build: %v", err)
				}
				var v SuRFFilterView
				if err := OpenSuRFFilterInto(raw, &v); err != nil {
					t.Fatalf("open: %v", err)
				}
				if v.KeyCount() != len(ds.keys) {
					t.Fatalf("KeyCount=%d want=%d", v.KeyCount(), len(ds.keys))
				}

				// 1. Every inserted key must satisfy MayExist, closed RangeMayExist, and PrefixMayExist.
				for i, k := range ds.keys {
					if !v.MayExist(k) {
						t.Fatalf("false negative MayExist on key %d (%q)", i, k)
					}
					if !v.RangeMayExist(k, k, true, true) {
						t.Fatalf("false negative exact RangeMayExist on key %d (%q)", i, k)
					}
					if len(k) > 2 && !v.PrefixMayExist(k[:len(k)-2]) {
						t.Fatalf("false negative PrefixMayExist on key %d (%q)", i, k[:len(k)-2])
					}
					if i > 0 {
						// Range containing both keys[i-1] and keys[i] (inclusive and half-open).
						if !v.RangeMayExist(ds.keys[i-1], k, true, false) {
							t.Fatalf("false negative half-open [k[%d], k[%d])", i-1, i)
						}
						if !v.RangeMayExist(ds.keys[i-1], k, false, true) {
							t.Fatalf("false negative half-open (k[%d], k[%d]]", i-1, i)
						}
					}
				}

				// 2. Measure point & range FPR on guaranteed absent keys/gaps.
				pointFP, pointTrials := 0, 0
				rangeFP, rangeTrials := 0, 0
				if ds.name == "sorted_ids" || ds.name == "timestamps" {
					step := uint64(17)
					base := uint64(5)
					if ds.name == "timestamps" {
						step = 1_000_000
						base = 1735000000_000_000_000
					}
					var lo, hi [8]byte
					for i := 0; i < len(ds.keys)-1; i++ {
						a := base + uint64(i)*step
						// Absent point strictly between adjacent keys.
						binary.BigEndian.PutUint64(lo[:], a+step/2)
						if v.MayExist(lo[:]) {
							pointFP++
						}
						pointTrials++
						// Empty gap strictly between adjacent keys.
						binary.BigEndian.PutUint64(lo[:], a+1)
						binary.BigEndian.PutUint64(hi[:], a+step-1)
						if v.RangeMayExist(lo[:], hi[:], true, true) {
							rangeFP++
						}
						rangeTrials++
					}
				} else {
					for i := 0; i < len(ds.keys); i++ {
						var miss []byte
						if ds.name == "urls" {
							miss = []byte(fmt.Sprintf("https://example.com/api/v1/items/%04d/details", i*3+1))
						} else {
							miss = []byte(fmt.Sprintf("tenant-%02d/region-%02d/row-%06d", i/64, (i/8)%8, i*5+1))
						}
						if v.MayExist(miss) {
							pointFP++
						}
						pointTrials++
						if v.RangeMayExist(miss, miss, true, true) {
							rangeFP++
						}
						rangeTrials++
					}
				}
				t.Logf("%s/%s: %.2f bits/key | point FPR=%.2f%% (%d/%d) | range FPR=%.2f%% (%d/%d)",
					ds.name, mode.name, v.BitsPerKey(),
					100*float64(pointFP)/float64(pointTrials), pointFP, pointTrials,
					100*float64(rangeFP)/float64(rangeTrials), rangeFP, rangeTrials)
			})
		}
	}
}

func TestSuRFBinaryAndPrefixEdgeCases(t *testing.T) {
	// Strict prefix chains, empty key, NUL bytes, 0xFF bytes, duplicates.
	keys := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x01},
		[]byte("a"),
		[]byte("a"), // duplicate
		[]byte("ab"),
		[]byte("abc"),
		[]byte("abc\x00"),
		[]byte("abcd"),
		[]byte("abce"),
		[]byte("abd"),
		{0xfe, 0xff},
		{0xff},
		{0xff, 0xff},
	}
	unique := make([][]byte, 0, len(keys))
	for i, k := range keys {
		if i > 0 && bytes.Equal(keys[i-1], k) {
			continue
		}
		unique = append(unique, k)
	}
	for _, mode := range surfTestModes() {
		t.Run(mode.name, func(t *testing.T) {
			raw, err := BuildSuRFFilterInto(nil, keys, mode.opt)
			if err != nil {
				t.Fatal(err)
			}
			var v SuRFFilterView
			if err := OpenSuRFFilterInto(raw, &v); err != nil {
				t.Fatal(err)
			}
			if v.KeyCount() != len(unique) {
				t.Fatalf("KeyCount=%d want=%d", v.KeyCount(), len(unique))
			}
			for _, k := range unique {
				if !v.MayExist(k) {
					t.Fatalf("false negative MayExist(%x)", k)
				}
				if !v.RangeMayExist(k, k, true, true) {
					t.Fatalf("false negative RangeMayExist([%x,%x])", k, k)
				}
				if !v.PrefixMayExist(k) {
					t.Fatalf("false negative PrefixMayExist(%x)", k)
				}
			}
			// Exhaustive range checks against brute-force oracle.
			probes := [][]byte{
				{}, {0x00}, {0x00, 0x00}, {0x00, 0x01}, {0x00, 0x02},
				[]byte("a"), []byte("aa"), []byte("ab"), []byte("abc"),
				[]byte("abc\x00"), []byte("abc\x01"), []byte("abcd"), []byte("abcf"),
				[]byte("abd"), []byte("abe"), []byte("b"), {0xfe}, {0xff}, {0xff, 0x00}, {0xff, 0xff},
			}
			for _, lo := range probes {
				for _, hi := range probes {
					for _, loIncl := range []bool{false, true} {
						for _, hiIncl := range []bool{false, true} {
							exists := false
							for _, k := range unique {
								cl := bytes.Compare(k, lo)
								ch := bytes.Compare(k, hi)
								okL := cl > 0 || (loIncl && cl == 0)
								okH := ch < 0 || (hiIncl && ch == 0)
								if okL && okH {
									exists = true
									break
								}
							}
							if exists && !v.RangeMayExist(lo, hi, loIncl, hiIncl) {
								t.Fatalf("false negative RangeMayExist(%q, %q, %v, %v)", lo, hi, loIncl, hiIncl)
							}
						}
					}
				}
			}
		})
	}
}

func TestSuRFEmptyUnsortedAndFailClosed(t *testing.T) {
	// Empty filter.
	emptyRaw, err := BuildSuRFFilterInto(nil, nil, SuRFOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var ev SuRFFilterView
	if err := OpenSuRFFilterInto(emptyRaw, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.MayExist([]byte("x")) || ev.RangeMayExist([]byte("a"), []byte("z"), true, true) || ev.PrefixMayExist(nil) {
		t.Fatal("empty filter must reject all queries")
	}

	// Unsorted input rejected.
	if _, err := BuildSuRFFilterInto(nil, [][]byte{[]byte("b"), []byte("a")}, SuRFOptions{}); err == nil {
		t.Fatal("expected ErrSuRFUnsorted")
	}

	// Invalid options rejected.
	if _, err := BuildSuRFFilterInto(nil, nil, SuRFOptions{SuffixType: SuRFSuffixNone, SuffixBits: 4}); err == nil {
		t.Fatal("expected ErrSuRFOptions")
	}
	if _, err := BuildSuRFFilterInto(nil, nil, SuRFOptions{SuffixType: SuRFSuffixReal, SuffixBits: 17}); err == nil {
		t.Fatal("expected ErrSuRFOptions")
	}

	// Corrupt/truncated/trailing-byte rejection.
	raw, err := BuildSuRFFilterInto(nil, [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma")}, SuRFOptions{SuffixType: SuRFSuffixReal, SuffixBits: 8})
	if err != nil {
		t.Fatal(err)
	}
	var v SuRFFilterView
	for _, bad := range [][]byte{
		nil,
		raw[:10],
		raw[:len(raw)-1],
		append(append([]byte(nil), raw...), 0x00),
	} {
		if err := OpenSuRFFilterInto(bad, &v); err == nil {
			t.Fatalf("expected OpenSuRFFilterInto failure for len=%d", len(bad))
		}
	}
	tampered := append([]byte(nil), raw...)
	tampered[len(tampered)-1] ^= 0x55
	if err := OpenSuRFFilterInto(tampered, &v); err == nil {
		t.Fatal("expected OpenSuRFFilterInto failure on flipped CRC bit")
	}
	tampered2 := append([]byte(nil), raw...)
	tampered2[0] = 'X'
	if err := OpenSuRFFilterInto(tampered2, &v); err == nil {
		t.Fatal("expected OpenSuRFFilterInto failure on bad magic")
	}
}

func TestSuRFWarmZeroAllocs(t *testing.T) {
	ds := surfTestDatasets()[2] // urls
	raw, err := BuildSuRFFilterInto(nil, ds.keys, SuRFOptions{SuffixType: SuRFSuffixReal, SuffixBits: 8})
	if err != nil {
		t.Fatal(err)
	}
	var v SuRFFilterView
	if err := OpenSuRFFilterInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	hit := ds.keys[512]
	miss := []byte("https://example.com/api/v1/items/0001/details")
	lo := []byte("https://example.com/api/v1/items/0500/details")
	hi := []byte("https://example.com/api/v1/items/0502/details")
	pfx := []byte("https://example.com/api/v1/items/05")

	check := func(name string, fn func()) {
		t.Helper()
		if a := testing.AllocsPerRun(200, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("OpenSuRFFilterInto", func() {
		if err := OpenSuRFFilterInto(raw, &v); err != nil {
			t.Fatal(err)
		}
	})
	check("MayExist_hit", func() {
		if !v.MayExist(hit) {
			t.Fatal("false negative")
		}
	})
	check("MayExist_miss", func() { _ = v.MayExist(miss) })
	check("RangeMayExist", func() { _ = v.RangeMayExist(lo, hi, true, true) })
	check("PrefixMayExist", func() { _ = v.PrefixMayExist(pfx) })
}

func BenchmarkSuRFQueries(b *testing.B) {
	for _, ds := range surfTestDatasets() {
		for _, opt := range []SuRFOptions{
			{SuffixType: SuRFSuffixNone},
			{SuffixType: SuRFSuffixHash, SuffixBits: 8},
			{SuffixType: SuRFSuffixReal, SuffixBits: 8},
		} {
			mode := "base"
			if opt.SuffixType == SuRFSuffixHash {
				mode = "hash8"
			} else if opt.SuffixType == SuRFSuffixReal {
				mode = "real8"
			}
			raw, err := BuildSuRFFilterInto(nil, ds.keys, opt)
			if err != nil {
				b.Fatal(err)
			}
			var v SuRFFilterView
			if err := OpenSuRFFilterInto(raw, &v); err != nil {
				b.Fatal(err)
			}
			b.Run(ds.name+"/"+mode+"/point", func(b *testing.B) {
				b.ReportAllocs()
				b.ReportMetric(v.BitsPerKey(), "bits/key")
				n := len(ds.keys)
				for i := 0; b.Loop(); i++ {
					_ = v.MayExist(ds.keys[i%n])
				}
			})
		}
	}
}
