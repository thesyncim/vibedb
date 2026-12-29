package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// encodeNonCanonicalVFD1 encodes rows into a valid VFD1 column by randomly
// escaping bytes instead of emitting symbols, proving soundness of our filter
// fallback even against adversarial non-canonical encoders.
func encodeNonCanonicalVFD1(t testing.TB, dict *TableDict, id uint16, rows [][]byte, seed int64) []byte {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	enc := &dict.fsstEncs[id]
	lens := make([]int, len(rows))
	var comp []byte
	for i, r := range rows {
		start := len(comp)
		if rng.Intn(2) == 0 {
			// Escape every single byte literally (completely non-canonical!).
			for _, b := range r {
				comp = append(comp, fsstEscapeCode, b)
			}
		} else {
			// Mix canonical prefix with escaped tail.
			cut := 0
			if len(r) > 0 {
				cut = rng.Intn(len(r) + 1)
			}
			comp = enc.encodeRow(comp, r[:cut])
			for _, b := range r[cut:] {
				comp = append(comp, fsstEscapeCode, b)
			}
		}
		lens[i] = len(comp) - start
	}
	var out []byte
	var hdr [tableDictFSSTColHeaderBytes]byte
	copy(hdr[:4], tableDictFSSTColMagic) // "VFD1" (non-canonical)
	binary.LittleEndian.PutUint16(hdr[4:6], id)
	binary.LittleEndian.PutUint32(hdr[6:10], uint32(len(rows)))
	out = append(out, hdr[:]...)
	out = encodeRawOffsetsFromLens(out, lens)
	out = append(out, comp...)
	return out
}

func bruteFilterEqual(t testing.TB, col *TableDictFSSTColumn, needle []byte) []uint32 {
	t.Helper()
	var buf []byte
	var want []uint32
	for r := range col.rows {
		var err error
		buf, err = col.DecodeRowInto(buf[:0], r)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(buf, needle) {
			want = append(want, uint32(r))
		}
	}
	return want
}

func bruteFilterPrefix(t testing.TB, col *TableDictFSSTColumn, prefix []byte) []uint32 {
	t.Helper()
	var buf []byte
	var want []uint32
	for r := range col.rows {
		var err error
		buf, err = col.DecodeRowInto(buf[:0], r)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.HasPrefix(buf, prefix) {
			want = append(want, uint32(r))
		}
	}
	return want
}

func bruteFilterIn(t testing.TB, col *TableDictFSSTColumn, needles [][]byte) []uint32 {
	t.Helper()
	var buf []byte
	var want []uint32
	for r := range col.rows {
		var err error
		buf, err = col.DecodeRowInto(buf[:0], r)
		if err != nil {
			t.Fatal(err)
		}
		for _, nd := range needles {
			if bytes.Equal(buf, nd) {
				want = append(want, uint32(r))
				break
			}
		}
	}
	return want
}

func TestTableDictFSSTBlockMasksMatchScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for n := 0; n <= 16; n++ {
		lens := make([]byte, n)
		for i := range n {
			lens[i] = byte(rng.Intn(256))
		}
		for _, target := range []uint8{0, 1, 7, 15, 127, 255} {
			if got, want := fsstBlockLenEqMaskImpl(lens, target), fsstBlockLenEqMaskScalar(lens, target); got != want {
				t.Fatalf("eq n=%d target=%d: got=%#x want=%#x", n, target, got, want)
			}
			if got, want := fsstBlockLenGeMaskImpl(lens, target), fsstBlockLenGeMaskScalar(lens, target); got != want {
				t.Fatalf("ge n=%d target=%d: got=%#x want=%#x", n, target, got, want)
			}
		}
		for _, rngPair := range [][2]uint8{{0, 0}, {0, 255}, {10, 20}, {100, 100}, {200, 250}, {50, 10}} {
			if got, want := fsstBlockLenRangeMaskImpl(lens, rngPair[0], rngPair[1]), fsstBlockLenRangeMaskScalar(lens, rngPair[0], rngPair[1]); got != want {
				t.Fatalf("range n=%d [%d,%d]: got=%#x want=%#x", n, rngPair[0], rngPair[1], got, want)
			}
		}
	}
}

func TestTableDictFSSTFilterParity(t *testing.T) {
	rows := makeTableDictURLRows(257) // non-multiple of 16 to cover tail block
	// Mix in empty strings, UTF-8, escape-like bytes, and shared prefixes.
	rows[0] = []byte{}
	rows[1] = []byte("café/naïve/日本語/path")
	rows[2] = []byte("café/naïve/日本語/other")
	rows[3] = []byte("https://api.example.com/v2/accounts/item-000003/status?region=us-east-1&ver=3")
	rows[4] = []byte("https://api.example.com/v2/accounts/item-000003/status?region=us-east-1&ver=3")
	rows[5] = []byte{0x00, 0xff, 'a', 'b', 0xff, 0x00}
	rows[6] = []byte("a")

	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	id, err := b.TrainAndAddFSST(rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	dict := b.Build()

	vfcBytes, err := dict.EncodeFSSTColumnInto(nil, id, rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	vfdBytes := encodeNonCanonicalVFD1(t, dict, id, rows, 42)

	var vfc, vfd TableDictFSSTColumn
	if err := dict.OpenFSSTColumn(vfcBytes, &vfc); err != nil {
		t.Fatal(err)
	}
	if !vfc.Canonical() {
		t.Fatal("expected VFC1 column to report Canonical() == true")
	}
	if err := dict.OpenFSSTColumn(vfdBytes, &vfd); err != nil {
		t.Fatal(err)
	}
	if vfd.Canonical() {
		t.Fatal("expected VFD1 column to report Canonical() == false")
	}

	eqNeedles := [][]byte{
		{},
		[]byte("a"),
		[]byte("absent-needle"),
		rows[1],
		rows[3],
		rows[5],
		rows[len(rows)-1],
		[]byte("https://api.example.com/v2/accounts/item-000003/status?region=us-east-1&ver=9"),
	}
	prefixes := [][]byte{
		{},
		[]byte("h"),
		[]byte("https://api"),
		[]byte("https://api.example.com/v2/accounts/item-0000"),
		[]byte("https://cdn."),
		[]byte("café/naïve/"),
		[]byte("café/naïve/日本語/p"),
		[]byte{0x00, 0xff},
		[]byte("zzz"),
		rows[3],
	}
	inSets := [][][]byte{
		{},
		{rows[3]},
		{{}, rows[1], rows[3], []byte("nope")},
		{rows[5], rows[6], rows[256], rows[100]},
		{[]byte("missing1"), []byte("missing2")},
	}

	var fsc FSSTFilterScratch
	var got []uint32
	for _, tc := range []struct {
		name string
		col  *TableDictFSSTColumn
	}{
		{"VFC1_canonical", &vfc},
		{"VFD1_noncanonical", &vfd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, nd := range eqNeedles {
				want := bruteFilterEqual(t, tc.col, nd)
				got, err = tc.col.FilterEqualInto(got[:0], nd, dict, &fsc)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("FilterEqual(%q): got=%v want=%v", nd, got, want)
				}
				cnt, err := tc.col.CountEqual(nd, dict, &fsc)
				if err != nil || cnt != len(want) {
					t.Fatalf("CountEqual(%q): got=%d err=%v want=%d", nd, cnt, err, len(want))
				}
			}
			for _, pfx := range prefixes {
				want := bruteFilterPrefix(t, tc.col, pfx)
				got, err = tc.col.FilterPrefixInto(got[:0], pfx, &fsc)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("FilterPrefix(%q): got=%v want=%v", pfx, got, want)
				}
			}
			for _, set := range inSets {
				want := bruteFilterIn(t, tc.col, set)
				got, err = tc.col.FilterInInto(got[:0], set, dict, &fsc)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("FilterIn(%d): got=%v want=%v", len(set), got, want)
				}
			}
		})
	}
}

func TestTableDictTemplateKeySkip(t *testing.T) {
	const n = 128
	train := tableDictCorpora(n, 1)
	test := tableDictCorpora(n, 2)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()

	cases := []struct {
		name      string
		present   []string
		absent    []string
		expectHit bool // false for non-dict / KV-bag leaves (conservative true)
	}{
		{"urls", []string{"id", "url"}, []string{"email", "missing_col", "ua"}, true},
		{"api_uniform", []string{"id", "description", "tenant", "version"}, []string{"url", "missing_col"}, true},
		{"opt24", []string{"id", "k00", "k12", "k23"}, []string{"k99", "missing_col", "email"}, true},
		{"mixed_api", []string{"id", "a", "b", "c"}, []string{"z", "missing_col"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dict := buildTableDictFromStripe(t, train[tc.name])
			recs := test[tc.name]
			page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
			hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
			enc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, recs, builder, dict)
			if err != nil {
				t.Fatal(err)
			}
			ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
			view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict)
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range tc.present {
				if !view.LeafMayHaveKey([]byte(k)) {
					t.Fatalf("FALSE NEGATIVE: LeafMayHaveKey(%q) = false on %s", k, tc.name)
				}
			}
			for _, k := range tc.absent {
				if got := view.LeafMayHaveKey([]byte(k)); tc.expectHit && got {
					t.Fatalf("expected O(1) skip LeafMayHaveKey(%q) = false on %s", k, tc.name)
				}
			}
			// Without dict (baseline leaf), LeafMayHaveKey must fail safe (return true).
			encBase, err := EncodeBestCompactPrimaryStripe(page, hdr, storeID, recs, builder)
			if err != nil {
				t.Fatal(err)
			}
			refBase := PageRef{Offset: 4096, Length: uint32(len(encBase)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
			viewBase, err := OpenCompactPrimaryStripe(encBase, storeID, 0, refBase, 2, bounds)
			if err != nil {
				t.Fatal(err)
			}
			if !viewBase.LeafMayHaveKey([]byte("missing_col")) {
				t.Fatal("non-dict leaf must return conservative true")
			}
		})
	}
}

func TestTableDictFilterAndKeySkipZeroAllocs(t *testing.T) {
	rows := makeTableDictURLRows(256)
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	id, err := b.TrainAndAddFSST(rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	dict := b.Build()
	vfcBytes, err := dict.EncodeFSSTColumnInto(nil, id, rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	vfdBytes := encodeNonCanonicalVFD1(t, dict, id, rows, 7)

	var vfc, vfd TableDictFSSTColumn
	if err := dict.OpenFSSTColumn(vfcBytes, &vfc); err != nil {
		t.Fatal(err)
	}
	if err := dict.OpenFSSTColumn(vfdBytes, &vfd); err != nil {
		t.Fatal(err)
	}
	var fsc FSSTFilterScratch
	dst := make([]uint32, 0, 256)
	needle := rows[123]
	prefix := []byte("https://api.example.com/v2/")
	inSet := [][]byte{rows[10], rows[100], rows[200]}

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := testing.AllocsPerRun(50, fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}
	check("VFC1.FilterEqualInto", func() {
		var err error
		if dst, err = vfc.FilterEqualInto(dst[:0], needle, dict, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFC1.CountEqual", func() {
		if _, err := vfc.CountEqual(needle, dict, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFC1.FilterPrefixInto", func() {
		var err error
		if dst, err = vfc.FilterPrefixInto(dst[:0], prefix, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFC1.FilterInInto", func() {
		var err error
		if dst, err = vfc.FilterInInto(dst[:0], inSet, dict, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFD1.FilterEqualInto", func() {
		var err error
		if dst, err = vfd.FilterEqualInto(dst[:0], needle, dict, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFD1.FilterPrefixInto", func() {
		var err error
		if dst, err = vfd.FilterPrefixInto(dst[:0], prefix, &fsc); err != nil {
			t.Fatal(err)
		}
	})
	check("VFD1.FilterInInto", func() {
		var err error
		if dst, err = vfd.FilterInInto(dst[:0], inSet, dict, &fsc); err != nil {
			t.Fatal(err)
		}
	})

	// Key-skip zero-alloc gates.
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	td := buildTableDictFromStripe(t, tableDictCorpora(128, 1)["opt24"])
	recs := tableDictCorpora(128, 2)["opt24"]
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, recs, builder, td)
	if err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, td)
	if err != nil {
		t.Fatal(err)
	}
	absent := []byte("missing_key")
	present := []byte("k12")
	check("TemplateMayHaveKey", func() { _ = td.TemplateMayHaveKey(0, absent) })
	check("TemplateHasKey.absent", func() { _, _ = td.TemplateHasKey(0, absent) })
	check("TemplateHasKey.present", func() { _, _ = td.TemplateHasKey(0, present) })
	check("LeafMayHaveKey.absent", func() { _ = view.LeafMayHaveKey(absent) })
	check("LeafMayHaveKey.present", func() { _ = view.LeafMayHaveKey(present) })
}

func FuzzTableDictFSSTFilter(f *testing.F) {
	f.Add([]byte("https://api.example.com/v1/item-1"), []byte("https://api."), int64(1))
	f.Add([]byte("café/naïve/日本語"), []byte("café/"), int64(2))
	f.Add([]byte{0x00, 0xff, 'x', 'y'}, []byte{0x00, 0xff}, int64(3))

	f.Fuzz(func(t *testing.T, needle, prefix []byte, seed int64) {
		if len(needle) > 128 || len(prefix) > 128 {
			return
		}
		rows := makeTableDictURLRows(32)
		rows[0] = []byte{}
		rows[1] = needle
		rows[2] = append(append([]byte(nil), prefix...), []byte("tail-suffix")...)
		if len(needle) > 0 {
			rows[3] = append(append([]byte(nil), needle...), '!')
		}
		var b TableDictBuilder
		var sc TableDictScratch
		b.Reset(1)
		id, err := b.TrainAndAddFSST(rows, &sc)
		if err != nil {
			return
		}
		dict := b.Build()
		vfcBytes, err := dict.EncodeFSSTColumnInto(nil, id, rows, &sc)
		if err != nil {
			return
		}
		vfdBytes := encodeNonCanonicalVFD1(t, dict, id, rows, seed)

		var vfc, vfd TableDictFSSTColumn
		if err := dict.OpenFSSTColumn(vfcBytes, &vfc); err != nil {
			t.Fatal(err)
		}
		if err := dict.OpenFSSTColumn(vfdBytes, &vfd); err != nil {
			t.Fatal(err)
		}
		var fsc FSSTFilterScratch
		var got []uint32
		for _, col := range []*TableDictFSSTColumn{&vfc, &vfd} {
			wantEq := bruteFilterEqual(t, col, needle)
			if got, err = col.FilterEqualInto(got[:0], needle, dict, &fsc); err != nil || !slices.Equal(got, wantEq) {
				t.Fatalf("FilterEqual mismatch: got=%v want=%v err=%v", got, wantEq, err)
			}
			if cnt, err := col.CountEqual(needle, dict, &fsc); err != nil || cnt != len(wantEq) {
				t.Fatalf("CountEqual mismatch: got=%d want=%d err=%v", cnt, len(wantEq), err)
			}
			wantPfx := bruteFilterPrefix(t, col, prefix)
			if got, err = col.FilterPrefixInto(got[:0], prefix, &fsc); err != nil || !slices.Equal(got, wantPfx) {
				t.Fatalf("FilterPrefix mismatch: got=%v want=%v err=%v", got, wantPfx, err)
			}
			set := [][]byte{needle, rows[2]}
			wantIn := bruteFilterIn(t, col, set)
			if got, err = col.FilterInInto(got[:0], set, dict, &fsc); err != nil || !slices.Equal(got, wantIn) {
				t.Fatalf("FilterIn mismatch: got=%v want=%v err=%v", got, wantIn, err)
			}
		}
	})
}

func BenchmarkTableDictFSSTFilter(b *testing.B) {
	const n = 4096
	rows := makeTableDictURLRows(n)
	var tb TableDictBuilder
	var sc TableDictScratch
	tb.Reset(1)
	id, err := tb.TrainAndAddFSST(rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	dict := tb.Build()
	colBytes, err := dict.EncodeFSSTColumnInto(nil, id, rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	var col TableDictFSSTColumn
	if err := dict.OpenFSSTColumn(colBytes, &col); err != nil {
		b.Fatal(err)
	}

	// Build deterministic selectivity columns for EQ (0.1%, 1%, 10%, 50%).
	for _, sel := range []struct {
		name  string
		every int
	}{
		{"0.1pct", 1024},
		{"1pct", 100},
		{"10pct", 10},
		{"50pct", 2},
	} {
		selRows := make([][]byte, n)
		target := []byte("https://api.example.com/v2/accounts/hot-target/status?region=us-east-1&ver=3")
		for i := range n {
			if i%sel.every == 0 {
				selRows[i] = target
			} else {
				selRows[i] = rows[i]
			}
		}
		eb, err := dict.EncodeFSSTColumnInto(nil, id, selRows, &sc)
		if err != nil {
			b.Fatal(err)
		}
		var ec TableDictFSSTColumn
		if err := dict.OpenFSSTColumn(eb, &ec); err != nil {
			b.Fatal(err)
		}
		b.Run("eq_"+sel.name+"/decode_scan", func(b *testing.B) {
			var buf [256]byte
			dst := make([]uint32, 0, n)
			b.ReportAllocs()
			for b.Loop() {
				dst = dst[:0]
				for r := range n {
					val, err := ec.DecodeRowInto(buf[:0], r)
					if err != nil {
						b.Fatal(err)
					}
					if bytes.Equal(val, target) {
						dst = append(dst, uint32(r))
					}
				}
			}
		})
		b.Run("eq_"+sel.name+"/compressed_vfc1", func(b *testing.B) {
			var fsc FSSTFilterScratch
			dst := make([]uint32, 0, n)
			b.ReportAllocs()
			for b.Loop() {
				var err error
				dst, err = ec.FilterEqualInto(dst[:0], target, dict, &fsc)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("eq_"+sel.name+"/count_vfc1", func(b *testing.B) {
			var fsc FSSTFilterScratch
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ec.CountEqual(target, dict, &fsc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	prefix := []byte("https://api.example.com/v2/accounts/")
	b.Run("prefix_25pct/decode_scan", func(b *testing.B) {
		var buf [256]byte
		dst := make([]uint32, 0, n)
		b.ReportAllocs()
		for b.Loop() {
			dst = dst[:0]
			for r := range n {
				val, err := col.DecodeRowInto(buf[:0], r)
				if err != nil {
					b.Fatal(err)
				}
				if bytes.HasPrefix(val, prefix) {
					dst = append(dst, uint32(r))
				}
			}
		}
	})
	b.Run("prefix_25pct/compressed_vfc1", func(b *testing.B) {
		var fsc FSSTFilterScratch
		dst := make([]uint32, 0, n)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = col.FilterPrefixInto(dst[:0], prefix, &fsc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	inSet := [][]byte{rows[10], rows[500], rows[1500], rows[2500], rows[3500]}
	b.Run("in5/decode_scan", func(b *testing.B) {
		var buf [256]byte
		dst := make([]uint32, 0, n)
		b.ReportAllocs()
		for b.Loop() {
			dst = dst[:0]
			for r := range n {
				val, err := col.DecodeRowInto(buf[:0], r)
				if err != nil {
					b.Fatal(err)
				}
				for _, nd := range inSet {
					if bytes.Equal(val, nd) {
						dst = append(dst, uint32(r))
						break
					}
				}
			}
		}
	})
	b.Run("in5/compressed_vfc1", func(b *testing.B) {
		var fsc FSSTFilterScratch
		dst := make([]uint32, 0, n)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = col.FilterInInto(dst[:0], inSet, dict, &fsc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	// Template O(1) skip benchmark.
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	td := buildTableDictFromStripe(b, tableDictCorpora(128, 1)["opt24"])
	recs := tableDictCorpora(128, 2)["opt24"]
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, recs, builder, td)
	if err != nil {
		b.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, td)
	if err != nil {
		b.Fatal(err)
	}
	absent := []byte("missing_key")
	b.Run("tpl_skip/leaf_may_have_key_absent", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if view.LeafMayHaveKey(absent) {
				b.Fatal("unexpected hit")
			}
		}
	})
	b.Run("tpl_skip/decode_key_check_absent", func(b *testing.B) {
		var buf [512]byte
		needle := []byte(fmt.Sprintf(`"%s":`, strings.TrimSpace(string(absent))))
		b.ReportAllocs()
		for b.Loop() {
			for r := range view.rows {
				val, ok := view.AppendValue(buf[:0], r)
				if !ok {
					b.Fatal("decode failed")
				}
				if bytes.Contains(val, needle) {
					b.Fatal("unexpected hit")
				}
			}
		}
	})
}
