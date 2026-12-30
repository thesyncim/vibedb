package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// buildTestIndex builds a tape over src, growing storage on ErrIndexFull the
// way production builders do.
func buildTestIndex(t testing.TB, src []byte) vibejson.Index {
	t.Helper()
	storage := make([]vibejson.IndexEntry, 0, 64)
	for {
		index, err := vibejson.BuildIndex(src, storage)
		if err == nil {
			return index
		}
		if !errors.Is(err, document.ErrIndexFull) {
			t.Fatalf("BuildIndex(%q): %v", src, err)
		}
		storage = make([]vibejson.IndexEntry, 0, 2*cap(storage)+64)
	}
}

// checkCanonicalAgainstLibrary pins three differential properties for
// one document: the tape render equals AppendCanonicalize, the render is
// idempotent, and IndexIsCanonical is exactly the already-canonical
// predicate (true iff the source equals its own canonicalization).
func checkCanonicalAgainstLibrary(t *testing.T, ws *CanonicalWorkspace, src []byte) {
	t.Helper()
	want, err := vibejson.AppendCanonicalize(nil, src)
	if err != nil {
		t.Fatalf("AppendCanonicalize(%q): %v", src, err)
	}
	index := buildTestIndex(t, src)
	got, err := AppendCanonicalIndexed(nil, index, ws)
	if err != nil {
		t.Fatalf("AppendCanonicalIndexed(%q): %v", src, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("canonical render diverges from library:\n src  %q\n got  %q\n want %q", src, got, want)
	}
	spanStorage := make([]UnifiedTokenSpan, 0, len(index.Entries))
	spanned, certificate, err := AppendCanonicalIndexedSpans(
		nil, index, ws, spanStorage,
	)
	if err != nil {
		t.Fatalf("AppendCanonicalIndexedSpans(%q): %v", src, err)
	}
	if !bytes.Equal(spanned, want) ||
		!bytes.Equal(certificate.Bytes(), want) {
		t.Fatalf(
			"spanned canonical render diverges:\n src  %q\n got  %q\n cert %q\n want %q",
			src, spanned, certificate.Bytes(), want,
		)
	}
	wantCheck := bytes.Equal(src, want)
	if gotCheck := IndexIsCanonical(index, ws); gotCheck != wantCheck {
		t.Fatalf("IndexIsCanonical(%q) = %v, want %v (canonical form %q)", src, gotCheck, wantCheck, want)
	}
	if gotCheck := indexIsCanonicalValidatedTape(index, ws); gotCheck != wantCheck {
		t.Fatalf("indexIsCanonicalValidatedTape(%q) = %v, want %v (canonical form %q)", src, gotCheck, wantCheck, want)
	}
	// Idempotence: rendering the canonical bytes reproduces them and the
	// fast check accepts them, so journal replay of canonical bytes is a
	// fixed point.
	canonIndex := buildTestIndex(t, want)
	wantSpans := appendHoleSpans(
		make([]UnifiedTokenSpan, 0, len(canonIndex.Entries)), canonIndex,
	)
	if !slices.Equal(certificate.Spans(), wantSpans) {
		t.Fatalf(
			"rendered span certificate diverges:\n src  %q\n got  %#v\n want %#v",
			src, certificate.Spans(), wantSpans,
		)
	}
	indexedCertificate, ok := CanonicalSpanIndexOf(
		canonIndex, ws,
		make([]UnifiedTokenSpan, 0, len(canonIndex.Entries)),
	)
	if !ok || !bytes.Equal(indexedCertificate.Bytes(), want) ||
		!slices.Equal(indexedCertificate.Spans(), wantSpans) {
		t.Fatalf(
			"indexed canonical certificate = ok %v, bytes %q, spans %#v; want %q/%#v",
			ok, indexedCertificate.Bytes(), indexedCertificate.Spans(),
			want, wantSpans,
		)
	}
	again, err := AppendCanonicalIndexed(nil, canonIndex, ws)
	if err != nil {
		t.Fatalf("AppendCanonicalIndexed(canonical %q): %v", want, err)
	}
	if !bytes.Equal(again, want) {
		t.Fatalf("canonical render not idempotent:\n once  %q\n twice %q", want, again)
	}
	if !IndexIsCanonical(canonIndex, ws) {
		t.Fatalf("IndexIsCanonical rejects its own render: %q", want)
	}
	if !indexIsCanonicalValidatedTape(canonIndex, ws) {
		t.Fatalf("validated-tape checker rejects its own render: %q", want)
	}
}

// competitiveShapeJSON is one document of the ~250 B competitive-corpus
// shape (bench/competitive/corpus.go CorpusOf), reproduced literally because
// that module is separate; the source shape is not key-sorted, so this
// exercises the sorting render.
const competitiveShapeJSON = "{\"id\":7,\"name\":\"user-7\",\"country\":\"DE\",\"score\":481,\"active\":true," +
	"\"profile\":{\"tier\":\"pro\",\"region\":\"eu-west-1\",\"joined\":\"2020-04-17\"}," +
	"\"tags\":[\"alpha\",\"beta\"],\"note\":\"steady state, no anomalies observed in the last reporting window\"}"

func TestCanonicalRenderHandcrafted(t *testing.T) {
	ws := &CanonicalWorkspace{}
	cases := []string{
		// Scalar roots: every kind, verbatim number spellings.
		"null", "true", "false", "0", "-0", "1e9", "1E+9", "-0.5",
		"\"x\"", "\"\"", "123456789012345678901234567890",
		// Empty containers, including whitespace-carrying spellings that
		// must collapse to the pinned scalar-leaf forms.
		"{}", "[]", "{ }", "[ ]", "{\"a\":{ },\"b\":[  ]}",
		// Member sorting by decoded byte order, nesting, arrays in order.
		"{\"b\":1,\"a\":2}", "{\"a\":2,\"b\":1}",
		"{\"b\":{\"d\":1,\"c\":2},\"a\":[3,2,1]}",
		"[{\"z\":1,\"y\":2},{\"y\":1,\"z\":2}]",
		// Duplicate keys retained in original relative order: the
		// first two are different documents at rest.
		"{\"a\":1,\"a\":2}", "{\"a\":2,\"a\":1}",
		"{\"b\":0,\"a\":1,\"a\":2,\"a\":3}",
		// Whitespace stripping.
		"  {\n\t\"b\" : 1 ,\r\n \"a\" : [ 1 , 2 ] }  ",
		// Escape normalization: over-escaped spellings collapse, mandatory
		// escapes keep their short forms, hex is lowercase, solidus stays
		// raw.
		"\"\\u0041\"", "\"\\/\"", "\"/\"", "\"\\n\"", "\"\\u000a\"",
		"\"\\u000A\"", "\"\\t\\r\\b\\f\"", "\"\\\"\"", "\"\\\\\"",
		"\"\\u0022\"", "\"\\u005C\"", "\"\\u0000\"", "\"\\u001f\"",
		"\"\\u001F\"",
		// Surrogate pairs decode to raw characters; unpaired surrogates are
		// rejected at admission and cannot occur.
		"\"\\uD83D\\uDE00\"", "\"\U0001F600\"", "{\"\U0001F600\":1}",
		// Raw U+2028/U+2029 normalize to their lowercase escapes for
		// JSON/JavaScript compatibility; those escaped spellings remain fixed.
		"\"a b\"", "\"a b\"", "\"\\u2028\"", "\"\\u2029\"",
		// The separator check must also cover object keys, byte boundaries,
		// and valid multibyte text around the sequence.
		"\" start\"", "\"end \"",
		"{\"a \":1}", "{\"a \":1}", "{\"\\u2028\":1}",
		"{\"é\":\"x y\",\"→\":\"z w\"}",
		// Escaped keys sort by their *decoded* spelling: "c" decodes
		// to "c" and must sort after "b" even though its raw first byte
		// '\\' precedes 'b'.
		"{\"\\u0063\":1,\"b\":2}", "{\"b\":1,\"\\u0061\":2}",
		// Multi-byte UTF-8 keys and values pass through raw.
		"{\"é\":1,\"→\":2,\"z\":3}", "\"héllo → wörld\"",
		competitiveShapeJSON,
	}
	for _, src := range cases {
		checkCanonicalAgainstLibrary(t, ws, []byte(src))
	}
}

// appendRandomCanonicalTestValue writes one random valid JSON value,
// deliberately mixing canonical and non-canonical spellings: unsorted and
// duplicate keys, whitespace, over-escaping, varied number spellings.
func appendRandomCanonicalTestValue(dst []byte, rng *rand.Rand, depth int) []byte {
	keys := []string{
		"a", "b", "aa", "ab", "z", "id", "name", "é", "\\u0061",
		"\\n", "k\\u002fx", "→", "", "score", "active", "A", "Z",
		"\\uD83D\\uDE00", "line key", "para key", "line\\u2028key",
	}
	strs := []string{
		"", "x", "hello world", "\\u0041\\u005A", "line\\nbreak", "\\/",
		"emoji \\ud83d\\ude00", "é→", "tab\\there", "\\u001f",
		"q\\\"q", "a b", "before after", "a\\u2028b",
	}
	nums := []string{
		"0", "-0", "1", "-1", "42", "1234567890123", "0.5", "-3.25",
		"1e9", "1E+9", "2.5e-3", "999999999999999999",
		"1000000000000000000", "123456789012345678901234567890",
	}
	pad := func(dst []byte) []byte {
		for rng.IntN(3) == 0 {
			dst = append(dst, " \t\n\r"[rng.IntN(4)])
		}
		return dst
	}
	dst = pad(dst)
	kind := rng.IntN(7)
	if depth <= 0 && kind >= 5 {
		kind = rng.IntN(5)
	}
	switch kind {
	case 0:
		dst = append(dst, "null"...)
	case 1:
		if rng.IntN(2) == 0 {
			dst = append(dst, "true"...)
		} else {
			dst = append(dst, "false"...)
		}
	case 2:
		dst = append(dst, nums[rng.IntN(len(nums))]...)
	case 3, 4:
		dst = append(dst, '"')
		dst = append(dst, strs[rng.IntN(len(strs))]...)
		dst = append(dst, '"')
	case 5:
		n := rng.IntN(5)
		dst = append(dst, '[')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendRandomCanonicalTestValue(dst, rng, depth-1)
		}
		dst = pad(dst)
		dst = append(dst, ']')
	default:
		n := rng.IntN(6)
		dst = append(dst, '{')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = pad(dst)
			dst = append(dst, '"')
			dst = append(dst, keys[rng.IntN(len(keys))]...)
			dst = append(dst, '"')
			dst = pad(dst)
			dst = append(dst, ':')
			dst = appendRandomCanonicalTestValue(dst, rng, depth-1)
		}
		dst = pad(dst)
		dst = append(dst, '}')
	}
	return pad(dst)
}

// TestCanonicalRenderDifferentialGenerative sweeps randomized documents —
// duplicate keys arise naturally from the small key pool — through the
// library differential. Seeds are fixed so a failure replays.
func TestCanonicalRenderDifferentialGenerative(t *testing.T) {
	ws := &CanonicalWorkspace{}
	rng := rand.New(rand.NewPCG(0x5EED, 0xD1FF))
	for i := 0; i < 4000; i++ {
		src := appendRandomCanonicalTestValue(nil, rng, 4)
		checkCanonicalAgainstLibrary(t, ws, src)
	}
}

// TestCanonicalRenderWideObject pushes past the insertion-sort threshold so
// the merge path is exercised, with duplicates to prove its stability.
func TestCanonicalRenderWideObject(t *testing.T) {
	ws := &CanonicalWorkspace{}
	var src []byte
	src = append(src, '{')
	rng := rand.New(rand.NewPCG(7, 11))
	for i := 0; i < 200; i++ {
		if i > 0 {
			src = append(src, ',')
		}
		// Roughly four duplicates per key on average; distinct values keep
		// the stable order observable in the output.
		src = append(src, '"', 'k')
		src = strconv.AppendInt(src, int64(rng.IntN(50)), 10)
		src = append(src, '"', ':')
		src = strconv.AppendInt(src, int64(i), 10)
	}
	src = append(src, '}')
	checkCanonicalAgainstLibrary(t, ws, src)
}

func TestCanonicalCheckRejectsNonCanonical(t *testing.T) {
	ws := &CanonicalWorkspace{}
	cases := []string{
		" {}", "{} ", "{\"a\" :1}", "{\"a\": 1}", "{\"b\":1,\"a\":2}",
		"[1, 2]", "{ }", "[ ]",
		"\"\\u0041\"", "\"\\/\"", "\"\\u000A\"", "\"\\u000a\"",
		"\"\\uD83D\\uDE00\"", "\"\\u001F\"",
		// Decoded-key order violation behind canonical-looking spellings.
		"{\"\\u0063\":1,\"b\":2}",
	}
	for _, src := range cases {
		index := buildTestIndex(t, []byte(src))
		if IndexIsCanonical(index, ws) {
			t.Errorf("IndexIsCanonical(%q) = true, want false", src)
		}
	}
	if IndexIsCanonical(vibejson.Index{}, ws) {
		t.Error("IndexIsCanonical(zero index) = true, want false")
	}
}

func TestIndexIsCanonicalStillChecksUTF8ForExternallyMutatedTapeSource(t *testing.T) {
	src := []byte(`"é"`)
	index := buildTestIndex(t, src)
	// Index aliases its source. Mutate one byte without changing the length to
	// model an index whose source no longer satisfies BuildIndex's proof. The
	// exported check remains defensive and must reject malformed UTF-8.
	src[1] = 0xff
	if IndexIsCanonical(index, &CanonicalWorkspace{}) {
		t.Fatalf("IndexIsCanonical accepted a tape with mutated invalid UTF-8 source %x", src)
	}
}

func TestCanonicalRenderEmptyTapeFailsClosed(t *testing.T) {
	ws := &CanonicalWorkspace{}
	if _, err := AppendCanonicalIndexed(nil, vibejson.Index{}, ws); err == nil {
		t.Fatal("AppendCanonicalIndexed(zero index) succeeded, want error")
	}
	if _, _, err := AppendCanonicalIndexedSpans(
		nil, vibejson.Index{}, ws, nil,
	); err == nil {
		t.Fatal("AppendCanonicalIndexedSpans(zero index) succeeded, want error")
	}
	index := buildTestIndex(t, []byte(competitiveShapeJSON))
	if _, _, err := AppendCanonicalIndexedSpans(
		nil, index, ws,
		make([]UnifiedTokenSpan, 0, len(index.Entries)-1),
	); !errors.Is(err, document.ErrIndexFull) {
		t.Fatalf("short span scratch error = %v, want ErrIndexFull", err)
	}
}

// TestCanonicalRenderZeroAllocs pins the allocation contract: once the
// workspace has warmed, neither the render nor the check allocates.
func TestCanonicalRenderZeroAllocs(t *testing.T) {
	ws := &CanonicalWorkspace{}
	src := []byte(competitiveShapeJSON)
	index := buildTestIndex(t, src)
	dst := make([]byte, 0, 4*len(src))
	spans := make([]UnifiedTokenSpan, 0, len(index.Entries))
	var err error
	dst, err = AppendCanonicalIndexed(dst[:0], index, ws)
	if err != nil {
		t.Fatal(err)
	}
	canonIndex := buildTestIndex(t, append([]byte(nil), dst...))
	if allocs := testing.AllocsPerRun(200, func() {
		dst, _ = AppendCanonicalIndexed(dst[:0], index, ws)
	}); allocs != 0 {
		t.Errorf("AppendCanonicalIndexed allocates %.1f/op, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		dst, _, _ = AppendCanonicalIndexedSpans(
			dst[:0], index, ws, spans[:0],
		)
	}); allocs != 0 {
		t.Errorf("AppendCanonicalIndexedSpans allocates %.1f/op, want 0", allocs)
	}
	ok := true
	if allocs := testing.AllocsPerRun(200, func() {
		_, indexed := CanonicalSpanIndexOf(canonIndex, ws, spans[:0])
		ok = ok && indexed
	}); allocs != 0 {
		t.Errorf("CanonicalSpanIndexOf allocates %.1f/op, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		ok = ok && IndexIsCanonical(canonIndex, ws)
	}); allocs != 0 {
		t.Errorf("IndexIsCanonical allocates %.1f/op, want 0", allocs)
	}
	validatedOK := true
	if allocs := testing.AllocsPerRun(200, func() {
		validatedOK = validatedOK && indexIsCanonicalValidatedTape(canonIndex, ws)
	}); allocs != 0 {
		t.Errorf("indexIsCanonicalValidatedTape allocates %.1f/op, want 0", allocs)
	}
	if !ok {
		t.Error("IndexIsCanonical rejected the canonical render")
	}
	if !validatedOK {
		t.Error("validated-tape checker rejected the canonical render")
	}
}

func TestCompactStripeValidatedTapeCanonicalBytes(t *testing.T) {
	documents := []string{
		`{"b":2,"a":"é→"}`,
		`"before middle after"`,
		`{"line key":"x","line\u2029key":"y"}`,
		`{"a":[1,{"b":"x\u2028y","b":"y"}],"a":2}`,
		`["x ","x\u2029","é"]`,
	}
	storeID := unifiedTestStoreID()
	records := make([]CommonPrimaryLeafRecord, len(documents))
	want := make([][]byte, len(documents))
	for i, src := range documents {
		records[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("doc:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(src)},
		}
		canonical, err := vibejson.AppendCanonicalize(nil, []byte(src))
		if err != nil {
			t.Fatalf("AppendCanonicalize row %d: %v", i, err)
		}
		want[i] = canonical
	}
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0,
		},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		t.Fatalf("EncodeBestCompactPrimaryStripe: %v", err)
	}
	view, ok := AdmittedCompactPrimaryStripe(page, storeID, 0)
	if !ok || view.Len() != len(records) {
		t.Fatalf("admitted compact stripe: ok=%v len=%d", ok, view.Len())
	}
	for row := range records {
		got, ok := view.AppendValue(nil, row)
		if !ok || !bytes.Equal(got, want[row]) {
			t.Fatalf("row %d compact bytes: ok=%v got=%q want=%q", row, ok, got, want[row])
		}
	}
}

func TestUnifiedBuilderRejectsInvalidUTF8BeforeCanonicalFastCheck(t *testing.T) {
	large := append([]byte{'"'}, bytes.Repeat([]byte{'x'}, 4096)...)
	large = append(large[:len(large)-8], 0xff)
	large = append(large, bytes.Repeat([]byte{'x'}, 7)...)
	large = append(large, '"')
	cases := [][]byte{
		{'"', 0xff, '"'},
		{'{', '"', 0xff, '"', ':', '1', '}'},
		{'{', '"', 'k', '"', ':', '"', 0xe2, 0x28, 0xa1, '"', '}'},
		large,
	}
	for i, src := range cases {
		builder := NewUnifiedPrimaryLeafBuilder()
		records := []CommonPrimaryLeafRecord{{
			Key:   []byte("doc"),
			Value: CommonPrimaryLeafValue{Inline: src},
		}}
		if err := builder.extract(records); err == nil {
			t.Errorf("case %d: builder admitted malformed UTF-8 %x", i, src)
		}
	}
}
