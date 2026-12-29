package query

import (
	"bytes"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func assertPointerFreeType(t *testing.T, typ reflect.Type) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map,
		reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		t.Fatalf("type %v contains pointer-bearing kind %v", typ, typ.Kind())
	case reflect.Struct:
		for i := range typ.NumField() {
			assertPointerFreeType(t, typ.Field(i).Type)
		}
	case reflect.Array:
		assertPointerFreeType(t, typ.Elem())
	}
}

func TestGermanStringLayoutPointerFree(t *testing.T) {
	typ := reflect.TypeOf(germanString{})
	if got := typ.Size(); got != 16 {
		t.Fatalf("sizeof(germanString) = %d, want 16", got)
	}
	assertPointerFreeType(t, typ)
	if typ.NumField() != 3 {
		t.Fatalf("num fields = %d, want 3 (length, prefix, tail)", typ.NumField())
	}
	if f := typ.Field(0); f.Name != "length" || f.Type.Kind() != reflect.Uint32 || f.Offset != 0 {
		t.Fatalf("field 0 = %+v, want length uint32 @ 0", f)
	}
	if f := typ.Field(1); f.Name != "prefix" || f.Type != reflect.TypeOf([4]byte{}) || f.Offset != 4 {
		t.Fatalf("field 1 = %+v, want prefix [4]byte @ 4", f)
	}
	if f := typ.Field(2); f.Name != "tail" || f.Type != reflect.TypeOf([8]byte{}) || f.Offset != 8 {
		t.Fatalf("field 2 = %+v, want tail [8]byte @ 8", f)
	}
}

func germanTestCorpus() [][]byte {
	base := [][]byte{
		{},
		[]byte("a"),
		[]byte("z"),
		[]byte("\x00"),
		[]byte("\xff"),
		[]byte("ab"),
		[]byte("a\x00"),
		[]byte("ab\x00"),
		[]byte("abc"),
		[]byte("abc\x00"),
		[]byte("abcd"),
		[]byte("abcd\x00"),
		[]byte("abcde"),
		[]byte("abcdef"),
		[]byte("abcdefg"),
		[]byte("abcdefgh"),
		[]byte("abcdefghi"),
		[]byte("abcdefghij"),
		[]byte("abcdefghijk"),
		[]byte("abcdefghijkl"),     // exact 12B inline limit
		[]byte("abcdefghijkl\x00"), // exact 13B boundary with NUL
		[]byte("abcdefghijklm"),    // exact 13B boundary
		[]byte("abcdefghijk\x00"),  // 12B with trailing NUL
		[]byte("abcdefghijk\x00m"), // 13B with embedded NUL
		[]byte("abcdefghijkl0"),
		[]byte("abcdefghijkl1"),
		[]byte("abcd\x00\x00\x00\x00\x00\x00\x00\x00"),
		[]byte("abcd\x00\x00\x00\x00\x00\x00\x00\x00x"),
		[]byte("abcd\x00\x00\x00\x00\x00\x00\x00\x01x"),
		[]byte("abcdxy"),
		[]byte("abcdxy\x00\x00\x00\x00\x00\x00z"),
		[]byte("abcdxy\x00\x00\x00\x00\x00\x01z"),
		[]byte("abcdxz"),
		[]byte("café"),
		[]byte("café-long-suffix"),
		[]byte("日本語"),
		[]byte("日本語テスト文字列"),
		[]byte("🎉"),
		[]byte("🎉🎉🎉🎉"),
		[]byte("https://vibedb.io/"),
		[]byte("https://vibedb.io/docs/sql"),
		[]byte("https://vibedb.io/blog/release"),
		[]byte(strings.Repeat("a", 64)),
		[]byte(strings.Repeat("a", 63) + "b"),
		[]byte(strings.Repeat("a", 128) + "\x00tail"),
	}
	// Include one string differing at every byte position 0..15.
	seed := []byte("0123456789abcdef")
	base = append(base, slices.Clone(seed))
	for pos := range 16 {
		mut := slices.Clone(seed)
		mut[pos]++
		base = append(base, mut)
	}
	// Include every exact length 0..16 for shared prefix "pppppppppppppppp".
	pfx := bytes.Repeat([]byte("p"), 16)
	for n := 0; n <= 16; n++ {
		base = append(base, slices.Clone(pfx[:n]))
	}
	return base
}

func TestGermanStringRoundTripAndInlineBoundary(t *testing.T) {
	var arena []byte
	for i, raw := range germanTestCorpus() {
		gs, ok := makeGermanString(raw, &arena, uint32(i+1))
		if !ok {
			t.Fatalf("case %d (len=%d): makeGermanString failed", i, len(raw))
		}
		if gs.Len() != len(raw) {
			t.Fatalf("case %d: Len()=%d want %d", i, gs.Len(), len(raw))
		}
		wantInline := len(raw) <= 12
		if gs.IsInline() != wantInline {
			t.Fatalf("case %d (len=%d): IsInline()=%v want %v", i, len(raw), gs.IsInline(), wantInline)
		}
		if wantInline {
			if gs.Tag() != 0 {
				t.Fatalf("inline string tag=%d, want 0", gs.Tag())
			}
			if _, ok := newGermanStringInline(raw); !ok {
				t.Fatalf("newGermanStringInline rejected len=%d", len(raw))
			}
			if got := gs.ArenaBytes(arena); got != nil {
				t.Fatalf("inline ArenaBytes returned non-nil slice %q", got)
			}
			var buf [germanInlineLimit]byte
			gotInline := gs.AppendTo(buf[:0], nil)
			if !bytes.Equal(gotInline, raw) {
				t.Fatalf("inlineBytes mismatch: got %x want %x", gotInline, raw)
			}
		} else {
			if gs.Tag() != uint32(i+1) {
				t.Fatalf("out-of-line tag=%d, want %d", gs.Tag(), i+1)
			}
			if _, ok := newGermanStringInline(raw); ok {
				t.Fatalf("newGermanStringInline accepted len=%d", len(raw))
			}
			if got := gs.ArenaBytes(arena); !bytes.Equal(got, raw) {
				t.Fatalf("ArenaBytes mismatch: got %x want %x", got, raw)
			}
		}
		var out []byte
		out = gs.AppendTo(out, arena)
		if !bytes.Equal(out, raw) {
			t.Fatalf("AppendTo mismatch: got %x want %x", out, raw)
		}
	}
	// Make sure inline strings do not grow arena at all and accept nil arena.
	var nilArena *[]byte
	for n := 0; n <= 12; n++ {
		raw := bytes.Repeat([]byte{'x'}, n)
		gs, ok := makeGermanString(raw, nilArena, 9)
		if !ok || !gs.IsInline() || !gs.EqualBytes(raw, nil) {
			t.Fatalf("inline len=%d failed with nil arena", n)
		}
	}
	if _, ok := makeGermanString(bytes.Repeat([]byte{'x'}, 13), nilArena, 9); ok {
		t.Fatal("13B string with nil arena must fail closed")
	}
}

func TestGermanStringEqualityOrderingHashParity(t *testing.T) {
	corpus := germanTestCorpus()
	var arenaA, arenaB []byte
	encA := make([]germanString, len(corpus))
	encB := make([]germanString, len(corpus))
	// Append a duplicate copy in arenaA so two out-of-line strings can be equal
	// with different offsets.
	encADup := make([]germanString, len(corpus))
	for i, raw := range corpus {
		var ok bool
		if encA[i], ok = makeGermanString(raw, &arenaA, 1); !ok {
			t.Fatalf("encode A[%d] failed", i)
		}
		if encB[i], ok = makeGermanString(raw, &arenaB, 2); !ok {
			t.Fatalf("encode B[%d] failed", i)
		}
	}
	for i, raw := range corpus {
		var ok bool
		if encADup[i], ok = makeGermanString(raw, &arenaA, 1); !ok {
			t.Fatalf("encode ADup[%d] failed", i)
		}
	}
	for i, rawA := range corpus {
		ga := encA[i]
		gaDup := encADup[i]
		if !ga.EqualSameArena(gaDup, arenaA) {
			t.Fatalf("EqualSameArena false for identical bytes len=%d", len(rawA))
		}
		if got := ga.CompareSameArena(gaDup, arenaA); got != 0 {
			t.Fatalf("CompareSameArena=%d for identical bytes len=%d", got, len(rawA))
		}
		if ga.Hash(arenaA) != gaDup.Hash(arenaA) || ga.Hash(arenaA) != encB[i].Hash(arenaB) {
			t.Fatalf("Hash mismatch across equal copies for %x", rawA)
		}
		if ga.IsInline() && ga.Hash(nil) != ga.Hash(arenaA) {
			t.Fatalf("inline Hash touched arena for %x", rawA)
		}
		for j, rawB := range corpus {
			gb := encB[j]
			wantEq := bytes.Equal(rawA, rawB)
			wantCmp := bytes.Compare(rawA, rawB)

			if got := ga.Equal(gb, arenaA, arenaB); got != wantEq {
				t.Fatalf("Equal(%x, %x) = %v, want %v", rawA, rawB, got, wantEq)
			}
			if got := ga.EqualSameArena(encA[j], arenaA); got != wantEq {
				t.Fatalf("EqualSameArena(%x, %x) = %v, want %v", rawA, rawB, got, wantEq)
			}
			if got := ga.EqualBytes(rawB, arenaA); got != wantEq {
				t.Fatalf("EqualBytes(%x, %x) = %v, want %v", rawA, rawB, got, wantEq)
			}
			if got := ga.Compare(gb, arenaA, arenaB); got != wantCmp {
				t.Fatalf("Compare(%x, %x) = %d, want %d", rawA, rawB, got, wantCmp)
			}
			if got := ga.CompareSameArena(encA[j], arenaA); got != wantCmp {
				t.Fatalf("CompareSameArena(%x, %x) = %d, want %d", rawA, rawB, got, wantCmp)
			}
			if got := ga.CompareBytes(rawB, arenaA); got != wantCmp {
				t.Fatalf("CompareBytes(%x, %x) = %d, want %d", rawA, rawB, got, wantCmp)
			}
			hdrA, _ := newGermanStringHeader(rawA)
			hdrB, _ := newGermanStringHeader(rawB)
			if got := compareGermanHeader(hdrA, hdrB, rawA, rawB); got != wantCmp {
				t.Fatalf("compareGermanHeader(%x, %x) = %d, want %d", rawA, rawB, got, wantCmp)
			}
			if got := equalGermanHeader(hdrA, hdrB, rawA, rawB); got != wantEq {
				t.Fatalf("equalGermanHeader(%x, %x) = %v, want %v", rawA, rawB, got, wantEq)
			}
			if got := ga.HasPrefixBytes(rawB, arenaA); got != bytes.HasPrefix(rawA, rawB) {
				t.Fatalf("HasPrefixBytes(%x, %x) = %v, want %v", rawA, rawB, got, bytes.HasPrefix(rawA, rawB))
			}
			if got := ga.HasSuffixBytes(rawB, arenaA); got != bytes.HasSuffix(rawA, rawB) {
				t.Fatalf("HasSuffixBytes(%x, %x) = %v, want %v", rawA, rawB, got, bytes.HasSuffix(rawA, rawB))
			}
			if got := ga.ContainsBytes(rawB, arenaA); got != bytes.Contains(rawA, rawB) {
				t.Fatalf("ContainsBytes(%x, %x) = %v, want %v", rawA, rawB, got, bytes.Contains(rawA, rawB))
			}
			if got := bytesEqual4(rawA, rawB); got != wantEq {
				t.Fatalf("bytesEqual4(%x, %x) = %v, want %v", rawA, rawB, got, wantEq)
			}
			if got := bytesHasPrefix4(rawA, rawB); got != bytes.HasPrefix(rawA, rawB) {
				t.Fatalf("bytesHasPrefix4(%x, %x) = %v, want %v", rawA, rawB, got, bytes.HasPrefix(rawA, rawB))
			}
			if got := bytesHasSuffix4(rawA, rawB); got != bytes.HasSuffix(rawA, rawB) {
				t.Fatalf("bytesHasSuffix4(%x, %x) = %v, want %v", rawA, rawB, got, bytes.HasSuffix(rawA, rawB))
			}
		}
	}
}

func TestGermanStringLikeMatchFastParity(t *testing.T) {
	patterns := []string{
		"", "%", "%%", "a", "abcd", "abcdefghijkl", "abcdefghijklm",
		"abcd%", "https://vibedb.io/%", "%sql", "%release", "%\x00tail",
		"%vibedb%", "%\x00%", "ab%cd", "abcd%efgh%ijkl", "http%://%io/%sql",
		"a%a%a", "a_c%", `abc\%`, "日本語%", "%日本語%", "%テスト%",
	}
	corpus := germanTestCorpus()
	var l colLike
	for _, pat := range patterns {
		l.compile(pat)
		for _, s := range corpus {
			got := likeMatchFast(&l, s)
			want := l.match(s)
			if got != want {
				t.Fatalf("pattern %q on %x: likeMatchFast=%v want %v", pat, s, got, want)
			}
		}
	}
}

func TestColumnGroupTextMinMaxGerman(t *testing.T) {
	corpus := germanTestCorpus()
	var run colRun
	var g colGrouping
	g.aggs = []colAgg{
		{kind: sqlast.AggMin, typ: colType{kind: colText}},
		{kind: sqlast.AggMax, typ: colType{kind: colText}},
	}
	g.reset(&run)
	for i, raw := range corpus {
		g.aggs[0].count[0]++
		g.aggs[1].count[0]++
		s := colString{text: raw}
		if err := g.aggs[0].fold(&g, 0, 0, 1, s); err != nil {
			t.Fatalf("min fold %d: %v", i, err)
		}
		if err := g.aggs[1].fold(&g, 0, 0, 1, s); err != nil {
			t.Fatalf("max fold %d: %v", i, err)
		}
	}
	wantMin, wantMax := corpus[0], corpus[0]
	for _, raw := range corpus[1:] {
		if bytes.Compare(raw, wantMin) < 0 {
			wantMin = raw
		}
		if bytes.Compare(raw, wantMax) > 0 {
			wantMax = raw
		}
	}
	if got := g.aggs[0].best[0].text; !bytes.Equal(got, wantMin) {
		t.Fatalf("MIN = %x, want %x", got, wantMin)
	}
	if got := g.aggs[1].best[0].text; !bytes.Equal(got, wantMax) {
		t.Fatalf("MAX = %x, want %x", got, wantMax)
	}
	// Verify parallel merge into a second grouping agrees.
	var g2 colGrouping
	g2.aggs = []colAgg{
		{kind: sqlast.AggMin, typ: colType{kind: colText}},
		{kind: sqlast.AggMax, typ: colType{kind: colText}},
	}
	g2.reset(&run)
	if err := g2.merge(&run, &g); err != nil {
		t.Fatalf("merge: %v", err)
	}
	if !bytes.Equal(g2.aggs[0].best[0].text, wantMin) || !bytes.Equal(g2.aggs[1].best[0].text, wantMax) {
		t.Fatalf("merged min/max mismatch: got %x/%x want %x/%x", g2.aggs[0].best[0].text, g2.aggs[1].best[0].text, wantMin, wantMax)
	}
}

func TestColumnSortHighCardGermanStrings(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 101))
	const n = 2000
	dict := make([]colString, n)
	ints := make([]int64, n)
	nulls := make([]bool, n)
	corpus := germanTestCorpus()
	for i := range n {
		var s []byte
		if i < len(corpus) {
			s = corpus[i]
		} else {
			ln := rng.IntN(28)
			buf := make([]byte, ln)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			s = buf
		}
		dict[i] = colString{text: s}
		ints[i] = int64(i)
		nulls[i] = i%17 == 0
	}
	var s colSort
	for _, desc := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			keys := s.begin(1)
			keys[0] = colSortKey{
				vec:        colVec{ints: ints, nulls: nulls, dict: dict},
				typ:        colType{kind: colText},
				desc:       desc,
				nullsFirst: nullsFirst,
			}
			want := make([]int32, n)
			for i := range want {
				want[i] = int32(i)
			}
			slices.SortStableFunc(want, func(a, b int32) int {
				na, nb := nulls[a], nulls[b]
				if na != nb {
					if na == nullsFirst {
						return -1
					}
					return 1
				}
				if na {
					return 0
				}
				c := bytes.Compare(dict[ints[a]].text, dict[ints[b]].text)
				if desc {
					return -c
				}
				return c
			})
			s.sort(n)
			for i, w := range want {
				if s.items[i].row != w {
					t.Fatalf("desc=%v nullsFirst=%v pos=%d got row %d want %d", desc, nullsFirst, i, s.items[i].row, w)
				}
			}
		}
	}
	// Verify memory accounting includes germanString scratch buffers.
	if s.bytes() <= 0 {
		t.Fatalf("expected positive sorter bytes, got %d", s.bytes())
	}
}

func TestColumnarGroupTableInlineArenaInvariant(t *testing.T) {
	shortKeys := [][]byte{
		{}, []byte("a"), []byte("us-east"), []byte("abcdefghijkl"),
		[]byte("abc\x00def"), []byte("café"),
	}
	longKeys := [][]byte{
		[]byte("abcdefghijklm"),
		[]byte("https://vibedb.io/docs/sql"),
		[]byte("abcdefghijkl\x00"),
	}
	runCheck := func(keys [][]byte, wantArenaEmpty bool) {
		var b columnbatch.Batch
		b.ResetSchema(
			columnbatch.ColSpec{Name: "k", Type: columnbatch.TypeBytes},
			columnbatch.ColSpec{Name: "v", Type: columnbatch.TypeInt64},
		)
		for i, k := range keys {
			b.Cols[0].AppendBytes(k)
			b.Cols[1].AppendInt64(int64(i + 1))
			// Insert duplicates to exercise matchRow.
			b.Cols[0].AppendBytes(k)
			b.Cols[1].AppendInt64(int64(i + 10))
		}
		b.Rows = len(keys) * 2
		planCols := []planColumn{{slot: 0}, {agg: aggCount, value: -1}}
		groupCols := []int{0}
		valToBatch := []int{0, 1}
		hashes := make([]uint64, b.Rows)
		hashes = columnbatch.HashColumn64(&b.Cols[0], nil, hashes)

		var gt, merged columnarGroupTable
		for row := range b.Rows {
			idx, ok := gt.findOrInsert(hashes[row], &b, groupCols, valToBatch, planCols, row)
			if !ok {
				t.Fatalf("findOrInsert failed at row %d", row)
			}
			gt.aggs[gt.entries[idx].aggStart+1].count++
		}
		if len(gt.entries) != len(keys) {
			t.Fatalf("entries=%d want %d", len(gt.entries), len(keys))
		}
		if wantArenaEmpty && len(gt.arena) != 0 {
			t.Fatalf("expected 0 arena bytes for <=12B keys, got %d", len(gt.arena))
		}
		if !wantArenaEmpty && len(gt.arena) == 0 {
			t.Fatal("expected non-empty arena for >12B keys")
		}
		if !merged.mergeFrom(&gt, 1, planCols) {
			t.Fatal("mergeFrom failed")
		}
		if wantArenaEmpty && len(merged.arena) != 0 {
			t.Fatalf("expected 0 merged arena bytes for <=12B keys, got %d", len(merged.arena))
		}
		var res Result
		for i := range merged.entries {
			c := merged.keyCell(merged.entries[i].keyStart, &res)
			if c.kind != TypeString {
				t.Fatalf("entry %d cell kind=%v, want TypeString", i, c.kind)
			}
			if !bytes.Equal([]byte(c.text), keys[i]) {
				t.Fatalf("entry %d cell=%x want %x", i, c.text, keys[i])
			}
			if merged.aggs[merged.entries[i].aggStart+1].count != 2 {
				t.Fatalf("entry %d count=%d want 2", i, merged.aggs[merged.entries[i].aggStart+1].count)
			}
		}
		for i := range len(keys) {
			for j := range len(keys) {
				got, ok := merged.comparePostOrder(
					&merged.entries[i], &merged, &merged.entries[j],
					planCols, []planGroupPostOrder{{colIdx: 0, dir: Asc}},
				)
				want := bytes.Compare(keys[i], keys[j])
				if !ok || got != want {
					t.Fatalf("comparePostOrder(%x, %x) = (%d, %v), want (%d, true)", keys[i], keys[j], got, ok, want)
				}
			}
		}
		// Ensure nil arena rejection for 13B string.
		if _, ok := makeGermanString(make([]byte, 13), nil, 0); ok {
			t.Fatal("expected nil arena rejection for 13B string")
		}
	}
	runCheck(shortKeys, true)
	runCheck(longKeys, false)
	runCheck(append(slices.Clone(shortKeys), longKeys...), false)
}

func BenchmarkGermanStringSortHighCard(b *testing.B) {
	rng := rand.New(rand.NewPCG(42, 77))
	const n = 4096
	dict := make([]colString, n)
	ints := make([]int64, n)
	for i := range n {
		buf := make([]byte, 8+rng.IntN(20))
		for j := range buf {
			buf[j] = 'a' + byte(rng.IntN(26))
		}
		dict[i] = colString{text: buf}
		ints[i] = int64(i)
	}
	var s colSort
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		keys := s.begin(1)
		keys[0] = colSortKey{
			vec: colVec{ints: ints, dict: dict},
			typ: colType{kind: colText},
		}
		s.sort(n)
	}
}

func BenchmarkGermanStringCompare(b *testing.B) {
	rawA := []byte("us-east-1a")
	rawB := []byte("us-west-2b")
	rawLongA := []byte("https://vibedb.io/docs/sql")
	rawLongB := []byte("https://api.example.com/v1")
	var arena []byte
	gA, _ := makeGermanString(rawA, &arena, 1)
	gB, _ := makeGermanString(rawB, &arena, 1)
	gLA, _ := makeGermanString(rawLongA, &arena, 1)
	gLB, _ := makeGermanString(rawLongB, &arena, 1)
	b.Run("Inline10B_German", func(b *testing.B) {
		var sink int
		for b.Loop() {
			sink += gA.CompareSameArena(gB, arena)
		}
		_ = sink
	})
	b.Run("Inline10B_Bytes", func(b *testing.B) {
		var sink int
		for b.Loop() {
			sink += bytes.Compare(rawA, rawB)
		}
		_ = sink
	})
	b.Run("Long26B_PrefixDiff_German", func(b *testing.B) {
		var sink int
		for b.Loop() {
			sink += gLA.CompareSameArena(gLB, arena)
		}
		_ = sink
	})
	b.Run("Long26B_PrefixDiff_Bytes", func(b *testing.B) {
		var sink int
		for b.Loop() {
			sink += bytes.Compare(rawLongA, rawLongB)
		}
		_ = sink
	})
}
