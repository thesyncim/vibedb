package storeio

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func indexTerm(kind IndexTermKind, raw string) IndexTermComponent {
	return IndexTermComponent{
		Kind: kind, Direction: IndexTermAscending, JSON: []byte(raw),
	}
}

func TestIndexTermCatalogWidth(t *testing.T) {
	var terms [PageCatalogMaxIndexColumns + 1]IndexTermComponent
	for i := range terms {
		terms[i] = indexTerm(IndexTermNumber, strconv.Itoa(i))
	}
	for width := 1; width <= PageCatalogMaxIndexColumns; width++ {
		key := mustIndexTermKey(t, terms[:width]...)
		if size, ok := IndexTermKeyEncodedSize(terms[:width]); !ok || size != len(key) {
			t.Fatalf("width %d size %d, want %d", width, size, len(key))
		}
		if null, ok := IndexTermKeyContainsNull(key); !ok || null {
			t.Fatalf("invalid key at width %d", width)
		}
	}
	// A well-formed ninth component must be rejected on decode too.
	key := mustIndexTermKey(t, terms[:PageCatalogMaxIndexColumns]...)
	extra := mustIndexTermKey(t, terms[PageCatalogMaxIndexColumns])
	if ValidIndexTermKey(append(key[:len(key)-1], extra[1:]...)) {
		t.Fatal("accepted a tuple wider than the page catalog")
	}
}

func mustIndexTermKey(t testing.TB, components ...IndexTermComponent) []byte {
	t.Helper()
	key, ok := AppendIndexTermKey(nil, components)
	if !ok {
		t.Fatalf("AppendIndexTermKey(%q) rejected", components)
	}
	if !ValidIndexTermKey(key) {
		t.Fatalf("AppendIndexTermKey(%q) emitted invalid key %x", components, key)
	}
	return key
}

func TestIndexTermSemanticCanonicalization(t *testing.T) {
	numberSpellings := []string{
		"1", "1.0", "1e0", "1.000e+0", "0.10e1",
	}
	wantNumber := mustIndexTermKey(t, indexTerm(IndexTermNumber, numberSpellings[0]))
	for _, spelling := range numberSpellings[1:] {
		got := mustIndexTermKey(t, indexTerm(IndexTermNumber, spelling))
		if !bytes.Equal(got, wantNumber) {
			t.Fatalf("number %q = %x, want canonical %x", spelling, got, wantNumber)
		}
	}
	zero := mustIndexTermKey(t, indexTerm(IndexTermNumber, "0"))
	for _, spelling := range []string{"-0", "0.0", "-0e999"} {
		got := mustIndexTermKey(t, indexTerm(IndexTermNumber, spelling))
		if !bytes.Equal(got, zero) {
			t.Fatalf("zero %q = %x, want %x", spelling, got, zero)
		}
	}

	stringSpellings := []string{
		`"A/😀"`,
		`"\u0041\/\ud83d\ude00"`,
		`"\u0041/\uD83D\uDE00"`,
	}
	wantString := mustIndexTermKey(t, indexTerm(IndexTermString, stringSpellings[0]))
	for _, spelling := range stringSpellings[1:] {
		got := mustIndexTermKey(t, indexTerm(IndexTermString, spelling))
		if !bytes.Equal(got, wantString) {
			t.Fatalf("string %q = %x, want decoded canonical %x", spelling, got, wantString)
		}
	}
}

func TestIndexTermTypeOrderAndCompoundBoundaries(t *testing.T) {
	ordered := [][]byte{
		mustIndexTermKey(t, indexTerm(IndexTermNull, "null")),
		mustIndexTermKey(t, indexTerm(IndexTermBool, "false")),
		mustIndexTermKey(t, indexTerm(IndexTermBool, "true")),
		mustIndexTermKey(t, indexTerm(IndexTermNumber, "-1")),
		mustIndexTermKey(t, indexTerm(IndexTermNumber, "0")),
		mustIndexTermKey(t, indexTerm(IndexTermNumber, "1")),
		mustIndexTermKey(t, indexTerm(IndexTermString, `""`)),
		mustIndexTermKey(t, indexTerm(IndexTermString, `"a"`)),
	}
	for i := 1; i < len(ordered); i++ {
		if bytes.Compare(ordered[i-1], ordered[i]) >= 0 {
			t.Fatalf("key %d (%x) does not sort before %d (%x)", i-1, ordered[i-1], i, ordered[i])
		}
	}

	short := mustIndexTermKey(t, indexTerm(IndexTermString, `"tenant"`))
	long := mustIndexTermKey(t,
		indexTerm(IndexTermString, `"tenant"`),
		indexTerm(IndexTermNumber, "7"),
	)
	if bytes.HasPrefix(long, short) {
		t.Fatalf("complete tuple %x is a prefix of %x", short, long)
	}
	if bytes.Compare(short, long) >= 0 {
		t.Fatalf("short tuple %x does not sort before its extension %x", short, long)
	}

	left := mustIndexTermKey(t,
		indexTerm(IndexTermString, `"ab"`),
		indexTerm(IndexTermString, `"c"`),
	)
	right := mustIndexTermKey(t,
		indexTerm(IndexTermString, `"a"`),
		indexTerm(IndexTermString, `"bc"`),
	)
	if bytes.Equal(left, right) {
		t.Fatalf("compound boundaries collapsed: %x", left)
	}
}

func TestIndexTermRejectsInvalidWithoutPartialAppend(t *testing.T) {
	huge := make([]byte, IndexTermMaxKeyBytes+1)
	for i := range huge {
		huge[i] = '1'
	}
	wideString := `"` + strings.Repeat("x", IndexTermMaxKeyBytes/2) + `"`
	cases := []struct {
		name       string
		components []IndexTermComponent
	}{
		{name: "empty"},
		{name: "zero direction", components: []IndexTermComponent{{Kind: IndexTermNull, JSON: []byte("null")}}},
		{name: "unknown direction", components: []IndexTermComponent{{Kind: IndexTermNull, Direction: 2, JSON: []byte("null")}}},
		{name: "invalid kind", components: []IndexTermComponent{indexTerm(IndexTermInvalid, "null")}},
		{name: "array", components: []IndexTermComponent{indexTerm(IndexTermArray, "[]")}},
		{name: "object", components: []IndexTermComponent{indexTerm(IndexTermObject, "{}")}},
		{name: "kind mismatch", components: []IndexTermComponent{indexTerm(IndexTermNumber, `"1"`)}},
		{name: "null whitespace", components: []IndexTermComponent{indexTerm(IndexTermNull, "null ")}},
		{name: "bool case", components: []IndexTermComponent{indexTerm(IndexTermBool, "TRUE")}},
		{name: "malformed number", components: []IndexTermComponent{indexTerm(IndexTermNumber, "01")}},
		{name: "malformed string", components: []IndexTermComponent{indexTerm(IndexTermString, `"\ud800"`)}},
		{name: "container as string", components: []IndexTermComponent{indexTerm(IndexTermString, "{}")}},
		{name: "huge", components: []IndexTermComponent{{
			Kind: IndexTermNumber, Direction: IndexTermAscending, JSON: huge,
		}}},
		{name: "oversized compound", components: []IndexTermComponent{
			indexTerm(IndexTermString, wideString),
			indexTerm(IndexTermString, wideString),
		}},
		{name: "too many", components: slices.Repeat([]IndexTermComponent{indexTerm(IndexTermNull, "null")}, PageCatalogMaxIndexColumns+1)},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			backing := make([]byte, 3, 64)
			copy(backing, "pre")
			before := append([]byte(nil), backing...)
			got, ok := AppendIndexTermKey(backing, test.components)
			if ok || len(got) != len(backing) || &got[0] != &backing[0] ||
				!bytes.Equal(got, before) {
				t.Fatalf("failure changed dst: got=(%x,%v), want %x", got, ok, before)
			}
		})
	}
}

func TestIndexTermKeyExactSizeBoundary(t *testing.T) {
	payload := strings.Repeat("x", IndexTermMaxKeyBytes-5)
	component := indexTerm(IndexTermString, `"`+payload+`"`)
	key := mustIndexTermKey(t, component)
	if len(key) != IndexTermMaxKeyBytes {
		t.Fatalf("boundary key size = %d, want %d", len(key), IndexTermMaxKeyBytes)
	}
	if size, ok := IndexTermKeyEncodedSize([]IndexTermComponent{component}); !ok || size != len(key) {
		t.Fatalf("boundary encoded size = %d,%v want %d,true", size, ok, len(key))
	}
	tooLarge := indexTerm(IndexTermString, `"`+payload+"x"+`"`)
	if got, ok := AppendIndexTermKey(nil, []IndexTermComponent{tooLarge}); ok || got != nil {
		t.Fatalf("oversized canonical key = (%x,%v), want (nil,false)", got, ok)
	}
	if size, ok := IndexTermKeyEncodedSize([]IndexTermComponent{tooLarge}); ok || size != 0 {
		t.Fatalf("oversized encoded size = %d,%v want 0,false", size, ok)
	}
}

func TestIndexTermKeyValidationRejectsMalformed(t *testing.T) {
	valid := mustIndexTermKey(t,
		indexTerm(IndexTermString, `"tenant"`),
		indexTerm(IndexTermNumber, "7"),
	)
	number := mustIndexTermKey(t, indexTerm(IndexTermNumber, "1"))
	nonCanonicalNumber := append([]byte(nil), number[:len(number)-2]...)
	nonCanonicalNumber = append(nonCanonicalNumber, 1)
	nonCanonicalNumber = append(nonCanonicalNumber, number[len(number)-2:]...)
	cases := [][]byte{
		nil,
		{indexTermKeyVersion, indexTermKeyTerminator},
		append([]byte{2}, valid[1:]...),
		append([]byte(nil), valid[:len(valid)-1]...),
		append(append([]byte(nil), valid...), 1),
		{indexTermKeyVersion, 0xff, indexTermKeyTerminator},
		append(append([]byte{indexTermKeyVersion}, bytes.Repeat([]byte{0x10}, PageCatalogMaxIndexColumns+1)...), indexTermKeyTerminator),
		nonCanonicalNumber,
	}
	for _, key := range cases {
		if ValidIndexTermKey(key) {
			t.Fatalf("malformed key accepted: %x", key)
		}
		if _, ok := IndexTermKeyContainsNull(key); ok {
			t.Fatalf("malformed key accepted by null inspection: %x", key)
		}
		if _, ok := OpenIndexTermKeyRecord(testStoreID, key); ok {
			t.Fatalf("malformed key record accepted: %x", key)
		}
	}
}

func TestIndexTermKeyContainsNull(t *testing.T) {
	cases := []struct {
		name       string
		components []IndexTermComponent
		want       bool
	}{
		{
			name: "only null",
			components: []IndexTermComponent{
				indexTerm(IndexTermNull, "null"),
			},
			want: true,
		},
		{
			name: "compound leading null",
			components: []IndexTermComponent{
				indexTerm(IndexTermNull, "null"),
				indexTerm(IndexTermString, `"tenant"`),
			},
			want: true,
		},
		{
			name: "compound trailing null",
			components: []IndexTermComponent{
				indexTerm(IndexTermNumber, "7"),
				indexTerm(IndexTermNull, "null"),
			},
			want: true,
		},
		{
			name: "non-null",
			components: []IndexTermComponent{
				indexTerm(IndexTermBool, "false"),
				indexTerm(IndexTermString, `"tenant"`),
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			key := mustIndexTermKey(t, test.components...)
			got, valid := IndexTermKeyContainsNull(key)
			if !valid || got != test.want {
				t.Fatalf("IndexTermKeyContainsNull = (%v,%v), want (%v,true)",
					got, valid, test.want)
			}
		})
	}
}

func TestIndexTermRouteIsKeyedButCanonicalBytesAreIdentity(t *testing.T) {
	a := mustIndexTermKey(t, indexTerm(IndexTermString, `"alpha"`))
	b := mustIndexTermKey(t, indexTerm(IndexTermString, `"beta"`))
	firstStore := [16]byte{1, 2, 3, 4}
	secondStore := [16]byte{4, 3, 2, 1}
	firstHash := IndexTermRouteHash(firstStore, a)
	if second := IndexTermRouteHash(secondStore, a); second == firstHash {
		t.Fatalf("different StoreIDs produced the same test route %#x", firstHash)
	}

	record, ok := OpenIndexTermKeyRecord(firstStore, a)
	if !ok || !record.Matches(firstHash, a) {
		t.Fatalf("record did not match its canonical key: %+v", record)
	}
	// Force a routing collision. Identity still consults the complete key.
	collision := IndexTermKeyRecord{RouteHash: record.RouteHash, Canonical: b}
	if record.SameIdentity(collision) || record.Matches(record.RouteHash, b) {
		t.Fatal("forced hash collision merged distinct canonical terms")
	}
	equal := IndexTermKeyRecord{
		RouteHash: record.RouteHash,
		Canonical: append([]byte(nil), a...),
	}
	if !record.SameIdentity(equal) {
		t.Fatal("equal canonical bytes did not match")
	}
}

func TestIndexTermIntegerSpellingProperty(t *testing.T) {
	for value := -1000; value <= 1000; value++ {
		plain := strconv.Itoa(value)
		exponent := plain + "e0"
		decimal := plain + ".000"
		want := mustIndexTermKey(t, indexTerm(IndexTermNumber, plain))
		for _, spelling := range []string{exponent, decimal} {
			got := mustIndexTermKey(t, indexTerm(IndexTermNumber, spelling))
			if !bytes.Equal(got, want) {
				t.Fatalf("%q = %x, want %q = %x", spelling, got, plain, want)
			}
		}
	}
}

func TestIndexTermWarmAppendAllocations(t *testing.T) {
	components := []IndexTermComponent{
		indexTerm(IndexTermString, `"tenant\u0000west"`),
		indexTerm(IndexTermNumber, "-123456.7500e-2"),
		indexTerm(IndexTermBool, "true"),
	}
	dst := make([]byte, 0, 128)
	want, ok := AppendIndexTermKey(dst[:0], components)
	if !ok {
		t.Fatal("warm key rejected")
	}
	wantHash := IndexTermRouteHash(testStoreID, want)
	var sink []byte
	var hashSink uint64
	allocs := testing.AllocsPerRun(1000, func() {
		var encoded bool
		sink, encoded = AppendIndexTermKey(dst[:0], components)
		if !encoded {
			panic("AppendIndexTermKey failed")
		}
		hashSink = IndexTermRouteHash(testStoreID, sink)
	})
	if allocs != 0 {
		t.Fatalf("warm append/hash allocations = %g, want 0", allocs)
	}
	if !bytes.Equal(sink, want) || hashSink != wantHash {
		t.Fatal("warm append/hash changed output")
	}
}

func FuzzAppendIndexTermKey(f *testing.F) {
	f.Add(uint8(IndexTermNumber), uint8(IndexTermAscending), "1.00e0")
	f.Add(uint8(IndexTermString), uint8(IndexTermAscending), `"\u0041"`)
	f.Add(uint8(IndexTermArray), uint8(IndexTermAscending), "[]")
	f.Add(uint8(IndexTermBool), uint8(0), "true")
	f.Fuzz(func(t *testing.T, kind, direction uint8, raw string) {
		if len(raw) > IndexTermMaxKeyBytes+32 {
			t.Skip()
		}
		component := IndexTermComponent{
			Kind: IndexTermKind(kind), Direction: IndexTermDirection(direction),
			JSON: []byte(raw),
		}
		backing := make([]byte, 4, IndexTermMaxKeyBytes+16)
		copy(backing, "seed")
		before := append([]byte(nil), backing...)
		size, sized := IndexTermKeyEncodedSize([]IndexTermComponent{component})
		got, ok := AppendIndexTermKey(backing, []IndexTermComponent{component})
		if ok != sized {
			t.Fatalf(
				"size/append admission differs: size=%d,%v append=%v",
				size, sized, ok,
			)
		}
		if !ok {
			if len(got) != len(backing) || !bytes.Equal(got, before) {
				t.Fatalf("rejected append changed dst: %x => %x", before, got)
			}
			return
		}
		key := got[len(backing):]
		if size != len(key) {
			t.Fatalf("encoded size=%d, appended=%d", size, len(key))
		}
		if !ValidIndexTermKey(key) {
			t.Fatalf("accepted input emitted invalid key: kind=%d direction=%d raw=%q key=%x",
				kind, direction, raw, key)
		}
	})
}

func BenchmarkAppendIndexTermKeyScalar(b *testing.B) {
	components := []IndexTermComponent{indexTerm(IndexTermString, `"customer\u0000west"`)}
	dst := make([]byte, 0, 64)
	b.ReportAllocs()
	b.SetBytes(int64(len(components[0].JSON)))
	for b.Loop() {
		var ok bool
		dst, ok = AppendIndexTermKey(dst[:0], components)
		if !ok {
			b.Fatal("encoding failed")
		}
	}
}

func BenchmarkAppendIndexTermKeyCompoundAndRoute(b *testing.B) {
	components := []IndexTermComponent{
		indexTerm(IndexTermString, `"tenant-west"`),
		indexTerm(IndexTermNumber, "-123456.7500e-2"),
		indexTerm(IndexTermBool, "true"),
	}
	dst := make([]byte, 0, 128)
	var route uint64
	b.ReportAllocs()
	for b.Loop() {
		var ok bool
		dst, ok = AppendIndexTermKey(dst[:0], components)
		if !ok {
			b.Fatal("encoding failed")
		}
		route = IndexTermRouteHash(testStoreID, dst)
	}
	_ = route
}

func TestIndexTermPrefixBoundsLexicalOrderAndDisambiguation(t *testing.T) {
	// Include tricky prefixes: empty string, "a", "a\u0000", "ab", "b",
	// plus null, false, true, negative/zero/positive numbers.
	firstCols := []IndexTermComponent{
		indexTerm(IndexTermNull, "null"),
		indexTerm(IndexTermBool, "false"),
		indexTerm(IndexTermBool, "true"),
		indexTerm(IndexTermNumber, "-10"),
		indexTerm(IndexTermNumber, "0"),
		indexTerm(IndexTermNumber, "10"),
		indexTerm(IndexTermString, `""`),
		indexTerm(IndexTermString, `"a"`),
		indexTerm(IndexTermString, `"a\u0000"`),
		indexTerm(IndexTermString, `"ab"`),
		indexTerm(IndexTermString, `"b"`),
	}
	secondCols := []IndexTermComponent{
		indexTerm(IndexTermNull, "null"),
		indexTerm(IndexTermBool, "false"),
		indexTerm(IndexTermBool, "true"),
		indexTerm(IndexTermNumber, "-1"),
		indexTerm(IndexTermNumber, "0"),
		indexTerm(IndexTermNumber, "5"),
		indexTerm(IndexTermNumber, "10"),
		indexTerm(IndexTermString, `""`),
		indexTerm(IndexTermString, `"z"`),
	}

	type tuple struct {
		c0, c1 int
		key    []byte
	}
	var all []tuple
	for i, c0 := range firstCols {
		for j, c1 := range secondCols {
			all = append(all, tuple{
				c0: i, c1: j,
				key: mustIndexTermKey(t, c0, c1),
			})
		}
	}

	// Verify 1-component prefix equality bounds [lower, upper).
	for i, c0 := range firstCols {
		lower, ok := AppendIndexTermPrefixLower(nil, []IndexTermComponent{c0})
		if !ok {
			t.Fatalf("AppendIndexTermPrefixLower(%d) failed", i)
		}
		upper, ok := AppendIndexTermPrefixUpper(nil, []IndexTermComponent{c0})
		if !ok {
			t.Fatalf("AppendIndexTermPrefixUpper(%d) failed", i)
		}
		if bytes.Compare(lower, upper) >= 0 {
			t.Fatalf("prefix %d: lower %x >= upper %x", i, lower, upper)
		}
		if ValidIndexTermKey(lower) || ValidIndexTermKey(upper) {
			t.Fatalf("prefix bounds must not validate as complete canonical keys")
		}
		for _, item := range all {
			inRange := bytes.Compare(item.key, lower) >= 0 && bytes.Compare(item.key, upper) < 0
			want := item.c0 == i
			if inRange != want {
				t.Fatalf("prefix c0=%d on (%d,%d): inRange=%v want=%v", i, item.c0, item.c1, inRange, want)
			}
			if item.c0 < i && bytes.Compare(item.key, lower) >= 0 {
				t.Fatalf("tuple (%d,%d) not < lower(%d)", item.c0, item.c1, i)
			}
			if item.c0 > i && bytes.Compare(item.key, upper) < 0 {
				t.Fatalf("tuple (%d,%d) not >= upper(%d)", item.c0, item.c1, i)
			}
		}
	}

	// Verify prefix + trailing range across all 4 inclusivity combinations.
	for i, c0 := range firstCols {
		for loIdx := 0; loIdx < len(secondCols); loIdx++ {
			for hiIdx := loIdx; hiIdx < len(secondCols); hiIdx++ {
				for _, loInc := range []bool{true, false} {
					for _, hiInc := range []bool{true, false} {
						loComp := []IndexTermComponent{c0, secondCols[loIdx]}
						hiComp := []IndexTermComponent{c0, secondCols[hiIdx]}
						var lower, upper []byte
						var ok bool
						if loInc {
							lower, ok = AppendIndexTermPrefixLower(nil, loComp)
						} else {
							lower, ok = AppendIndexTermPrefixUpper(nil, loComp)
						}
						if !ok {
							t.Fatal("lower bound failed")
						}
						if hiInc {
							upper, ok = AppendIndexTermPrefixUpper(nil, hiComp)
						} else {
							upper, ok = AppendIndexTermPrefixLower(nil, hiComp)
						}
						if !ok {
							t.Fatal("upper bound failed")
						}
						for _, item := range all {
							inRange := bytes.Compare(lower, upper) < 0 &&
								bytes.Compare(item.key, lower) >= 0 &&
								bytes.Compare(item.key, upper) < 0
							want := item.c0 == i &&
								(item.c1 > loIdx || (loInc && item.c1 == loIdx)) &&
								(item.c1 < hiIdx || (hiInc && item.c1 == hiIdx))
							if inRange != want {
								t.Fatalf(
									"range c0=%d c1 in [%d(%v), %d(%v)] on (%d,%d): got=%v want=%v",
									i, loIdx, loInc, hiIdx, hiInc, item.c0, item.c1, inRange, want,
								)
							}
						}
					}
				}
			}
		}
	}
}

func TestIndexTermPrefixBoundsRejectInvalidWithoutPartialAppend(t *testing.T) {
	payload := strings.Repeat("x", IndexTermMaxKeyBytes-5)
	boundary := indexTerm(IndexTermString, `"`+payload+`"`)
	lower, ok := AppendIndexTermPrefixLower(nil, []IndexTermComponent{boundary})
	if !ok || len(lower) != IndexTermMaxKeyBytes-1 {
		t.Fatalf("boundary prefix lower = (%d,%v), want (%d,true)", len(lower), ok, IndexTermMaxKeyBytes-1)
	}
	upper, ok := AppendIndexTermPrefixUpper(nil, []IndexTermComponent{boundary})
	if !ok || len(upper) != IndexTermMaxKeyBytes {
		t.Fatalf("boundary prefix upper = (%d,%v), want (%d,true)", len(upper), ok, IndexTermMaxKeyBytes)
	}

	tooLarge := indexTerm(IndexTermString, `"`+payload+"x"+`"`)
	badCases := [][]IndexTermComponent{
		nil,
		{indexTerm(IndexTermArray, "[]")},
		{tooLarge},
		slices.Repeat([]IndexTermComponent{indexTerm(IndexTermNull, "null")}, PageCatalogMaxIndexColumns+1),
	}
	for i, components := range badCases {
		backing := make([]byte, 3, 64)
		copy(backing, "pre")
		before := append([]byte(nil), backing...)
		if got, ok := AppendIndexTermPrefixLower(backing, components); ok || len(got) != len(backing) || !bytes.Equal(got, before) {
			t.Fatalf("case %d lower mutated dst: (%x,%v)", i, got, ok)
		}
		if got, ok := AppendIndexTermPrefixUpper(backing, components); ok || len(got) != len(backing) || !bytes.Equal(got, before) {
			t.Fatalf("case %d upper mutated dst: (%x,%v)", i, got, ok)
		}
	}
}

func TestIndexTermPrefixBoundsOnVJTLLeafRange(t *testing.T) {
	// Build a real VJTL leaf with 3-column compound keys (region, status, score)
	// and verify leaf.Range(lower, upper) returns exact matching compound keys.
	regions := []string{`"ap"`, `"eu"`, `"us"`, `"us-east"`}
	statuses := []string{`"active"`, `"paused"`}
	scores := []string{"1", "5", "10", "20"}

	var terms []IndexTermLeafTerm
	var live [TermPostingTileChunks]uint64
	live[0] = 1
	storeID := indexTermLeafTestStoreID()
	posting := buildIndexTermLeafPosting(t, 1, &live, &live)
	lookup := func(tileID uint32) *[TermPostingTileChunks]uint64 {
		if tileID == 1 {
			return &live
		}
		return nil
	}

	for _, r := range regions {
		for _, st := range statuses {
			for _, sc := range scores {
				k := mustIndexTermKey(t,
					indexTerm(IndexTermString, r),
					indexTerm(IndexTermString, st),
					indexTerm(IndexTermNumber, sc),
				)
				rec, ok := OpenIndexTermKeyRecord(storeID, k)
				if !ok {
					t.Fatalf("OpenIndexTermKeyRecord failed for %x", k)
				}
				terms = append(terms, IndexTermLeafTerm{
					Key:      rec,
					Postings: []IndexTermLeafPosting{posting},
				})
			}
		}
	}
	encoded, err := AppendIndexTermLeaf(nil, storeID, terms)
	if err != nil {
		t.Fatalf("AppendIndexTermLeaf: %v", err)
	}
	view, err := OpenIndexTermLeaf(encoded, storeID, lookup)
	if err != nil {
		t.Fatalf("OpenIndexTermLeaf: %v", err)
	}

	// 1) Prefix equality: region = "us" (must NOT match "us-east")
	lo, ok := AppendIndexTermPrefixLower(nil, []IndexTermComponent{indexTerm(IndexTermString, `"us"`)})
	if !ok {
		t.Fatal("prefix lower failed")
	}
	hi, ok := AppendIndexTermPrefixUpper(nil, []IndexTermComponent{indexTerm(IndexTermString, `"us"`)})
	if !ok {
		t.Fatal("prefix upper failed")
	}
	count := 0
	it := view.Range(lo, hi)
	for {
		k, _, next := it.Next()
		if !next {
			break
		}
		if !bytes.HasPrefix(k, lo) {
			t.Fatalf("unexpected key %x outside prefix %x", k, lo)
		}
		count++
	}
	if count != len(statuses)*len(scores) {
		t.Fatalf("region=\"us\" count = %d, want %d", count, len(statuses)*len(scores))
	}

	// 2) 2-column prefix + trailing range: region = "us" AND status = "active" AND score > 1 AND score <= 10
	lo, ok = AppendIndexTermPrefixUpper(nil, []IndexTermComponent{
		indexTerm(IndexTermString, `"us"`),
		indexTerm(IndexTermString, `"active"`),
		indexTerm(IndexTermNumber, "1"),
	})
	if !ok {
		t.Fatal("prefix range lower failed")
	}
	hi, ok = AppendIndexTermPrefixUpper(nil, []IndexTermComponent{
		indexTerm(IndexTermString, `"us"`),
		indexTerm(IndexTermString, `"active"`),
		indexTerm(IndexTermNumber, "10"),
	})
	if !ok {
		t.Fatal("prefix range upper failed")
	}
	count = 0
	it = view.Range(lo, hi)
	for {
		_, _, next := it.Next()
		if !next {
			break
		}
		count++
	}
	if count != 2 { // scores 5 and 10
		t.Fatalf("us/active/(1,10] count = %d, want 2", count)
	}
}

func TestIndexTermPrefixBoundsZeroAllocs(t *testing.T) {
	components := []IndexTermComponent{
		indexTerm(IndexTermString, `"us-west"`),
		indexTerm(IndexTermNumber, "42"),
	}
	dst := make([]byte, 0, 64)
	allocs := testing.AllocsPerRun(100, func() {
		var ok bool
		dst, ok = AppendIndexTermPrefixLower(dst[:0], components)
		if !ok {
			panic("lower failed")
		}
		dst, ok = AppendIndexTermPrefixUpper(dst[:0], components)
		if !ok {
			panic("upper failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("prefix bounds allocated %.2f times, want 0", allocs)
	}
}
