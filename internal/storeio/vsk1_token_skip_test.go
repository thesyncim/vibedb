package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func testRefLikeMatch(pattern, text string, insensitive bool) bool {
	pi, ti := 0, 0
	star, starText := -1, -1
	for ti < len(text) {
		kind, r, next, ok := testRefLikeToken(pattern, pi)
		tr, tn := utf8.DecodeRuneInString(text[ti:])
		switch {
		case ok && kind == '%':
			star, starText = next, ti
			pi = next
			continue
		case ok && (kind == '_' || (kind == 'c' && testRefRuneEqual(r, tr, insensitive))):
			pi = next
			ti += tn
			continue
		case star >= 0:
			_, sn := utf8.DecodeRuneInString(text[starText:])
			starText += sn
			ti = starText
			pi = star
			continue
		default:
			return false
		}
	}
	for pi < len(pattern) {
		kind, _, next, ok := testRefLikeToken(pattern, pi)
		if !ok || kind != '%' {
			return false
		}
		pi = next
	}
	return true
}

func testRefLikeToken(pattern string, pos int) (kind byte, literal rune, next int, ok bool) {
	if pos >= len(pattern) {
		return 0, 0, pos, false
	}
	r, n := utf8.DecodeRuneInString(pattern[pos:])
	if r == '%' || r == '_' {
		return byte(r), 0, pos + n, true
	}
	if r == '\\' {
		if pos+n >= len(pattern) {
			return 0, 0, pos, false
		}
		lit, m := utf8.DecodeRuneInString(pattern[pos+n:])
		return 'c', lit, pos + n + m, true
	}
	return 'c', r, pos + n, true
}

func testRefRuneEqual(a, b rune, insensitive bool) bool {
	if a == b || !insensitive {
		return a == b
	}
	for folded := unicode.SimpleFold(a); folded != a; folded = unicode.SimpleFold(folded) {
		if folded == b {
			return true
		}
	}
	return false
}

func testEscapeLikeLiteral(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == '%' || r == '_' || r == '\\' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func TestVSK1TokenTrigramZeroFalseNegativesRandomized(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	alphabet := []rune{
		'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'k', 's', 't', 'o', 'u',
		'A', 'B', 'K', 'S', 'E', 'R', '0', '1', '5', '9', '_', '-', '/', ':', '.', ' ',
		'%', '\\',
		'\u00e9', // é
		'\u00c9', // É
		'\u212a', // Kelvin sign K (folds to k/K)
		'\u017f', // long s ſ (folds to s/S)
	}

	const numBlocks = 25
	const rowsPerBlock = 20
	blocks := make([][][]byte, numBlocks)
	blockStrs := make([][]string, numBlocks)

	for bi := range numBlocks {
		vals := make([][]byte, rowsPerBlock)
		strs := make([]string, rowsPerBlock)
		for ri := range rowsPerBlock {
			// Mix pure ASCII blocks and Unicode blocks (including Kelvin/long-s in every 5th block).
			includeFold := bi%5 == 0
			n := 4 + rng.Intn(28)
			var sb strings.Builder
			for range n {
				maxIdx := len(alphabet) - 4
				if includeFold {
					maxIdx = len(alphabet)
				} else if ri%3 == 0 {
					maxIdx = len(alphabet) - 2
				}
				sb.WriteRune(alphabet[rng.Intn(maxIdx)])
			}
			// Inject structured log-like fragments occasionally.
			if ri%4 == 0 {
				sb.WriteString(fmt.Sprintf(" err_%03d status=%d path=/api/v1/item-%d", rng.Intn(1000), 200+rng.Intn(400), rng.Intn(500)))
			}
			strs[ri] = sb.String()
			vals[ri] = []byte(strs[ri])
		}
		blocks[bi] = vals
		blockStrs[bi] = strs
	}

	// Build VSK1 with col 0 = TokenFuse8, col 1 = TrigramFuse8.
	builder, err := NewVSK1Builder(VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	var sc VSK1TokenScratch
	ttViews := make([]VSK1TokenTrigramView, numBlocks)
	var ttBuf []byte
	for bi := range numBlocks {
		if err := builder.AddLeaf(VSK1LeafInput{
			RowCount: rowsPerBlock,
			Cols:     []VSK1ColInput{{IsString: true}, {IsString: true}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddLeafTokens(bi, 0, blocks[bi], &sc); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddLeafTrigrams(bi, 1, blocks[bi], &sc); err != nil {
			t.Fatal(err)
		}
		ttBuf, err = EncodeTokenTrigramFilterInto(ttBuf[:0], blocks[bi], true, true, &sc)
		if err != nil {
			t.Fatal(err)
		}
		raw := slices.Clone(ttBuf)
		tv, err := DecodeTokenTrigramFilter(raw)
		if err != nil {
			t.Fatalf("decode VTT1 block %d: %v", bi, err)
		}
		ttViews[bi] = tv
	}
	rawVSK1, err := builder.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenVSK1ZeroCopy(rawVSK1)
	if err != nil {
		t.Fatal(err)
	}

	const numPatterns = 10000
	checkedMatches := 0
	for pi := range numPatterns {
		insensitive := pi%2 == 1
		var pattern string
		switch pi % 6 {
		case 0:
			// Random substring from an actual row (with escaped LIKE specials).
			bi := rng.Intn(numBlocks)
			s := []rune(blockStrs[bi][rng.Intn(rowsPerBlock)])
			if len(s) == 0 {
				pattern = "%"
			} else {
				a := rng.Intn(len(s))
				b := a + 1 + rng.Intn(len(s)-a)
				if b-a > 10 {
					b = a + 10
				}
				pattern = "%" + testEscapeLikeLiteral(string(s[a:b])) + "%"
			}
		case 1:
			// Bounded substring with spaces or punctuation (exercises token boundary logic).
			bi := rng.Intn(numBlocks)
			parts := strings.Fields(blockStrs[bi][rng.Intn(rowsPerBlock)])
			if len(parts) > 0 {
				w := testEscapeLikeLiteral(parts[rng.Intn(len(parts))])
				if rng.Intn(2) == 0 {
					pattern = "% " + w + " %"
				} else {
					pattern = w
				}
			} else {
				pattern = "err\\_504"
			}
		case 2:
			// Wildcard '_' interleaved with literals and escapes.
			bi := rng.Intn(numBlocks)
			s := []rune(blockStrs[bi][rng.Intn(rowsPerBlock)])
			if len(s) >= 4 {
				a := rng.Intn(len(s) - 3)
				var sb strings.Builder
				sb.WriteByte('%')
				for k := a; k < min(len(s), a+8); k++ {
					if rng.Intn(5) == 0 {
						sb.WriteByte('_')
					} else {
						r := s[k]
						if r == '%' || r == '_' || r == '\\' {
							sb.WriteByte('\\')
						}
						sb.WriteRune(r)
					}
				}
				sb.WriteByte('%')
				pattern = sb.String()
			} else {
				pattern = "%_%"
			}
		case 3:
			// Case-flipped ASCII & Unicode fold edge cases (Kelvin/long-s).
			switch rng.Intn(4) {
			case 0:
				pattern = "%\u212a%"
			case 1:
				pattern = "%\u017f%"
			case 2:
				pattern = "%ERR\\_%"
			default:
				pattern = "%\u00e9%"
			}
		case 4:
			// Fully synthetic pattern with escapes and wildcards.
			var sb strings.Builder
			ln := 1 + rng.Intn(12)
			for range ln {
				switch rng.Intn(10) {
				case 0:
					sb.WriteByte('%')
				case 1:
					sb.WriteByte('_')
				case 2:
					sb.WriteString(`\_`)
				case 3:
					sb.WriteString(`\%`)
				case 4:
					sb.WriteString(`\\`)
				default:
					sb.WriteRune(alphabet[rng.Intn(len(alphabet))])
				}
			}
			pattern = sb.String()
		case 5:
			// Multi-segment pattern: %lit1%lit2%
			bi := rng.Intn(numBlocks)
			s := []rune(blockStrs[bi][rng.Intn(rowsPerBlock)])
			if len(s) >= 6 {
				a := rng.Intn(len(s) - 5)
				mid := a + 2
				b := mid + 1 + rng.Intn(len(s)-mid)
				if b-mid > 5 {
					b = mid + 5
				}
				pattern = "%" + testEscapeLikeLiteral(string(s[a:mid])) + "%" + testEscapeLikeLiteral(string(s[mid:b])) + "%"
			} else {
				pattern = "%a%b%"
			}
		}

		patBytes := []byte(pattern)
		// Test against every matching row across all blocks.
		for bi := range numBlocks {
			for ri, s := range blockStrs[bi] {
				if !testRefLikeMatch(pattern, s, insensitive) {
					continue
				}
				checkedMatches++
				if !view.MayContainLikePattern(bi, 0, patBytes, insensitive) {
					t.Fatalf("FALSE NEGATIVE VSK1 token pat=%q ci=%v block=%d row=%d text=%q", pattern, insensitive, bi, ri, s)
				}
				if !view.MayContainLikePattern(bi, 1, patBytes, insensitive) {
					t.Fatalf("FALSE NEGATIVE VSK1 trigram pat=%q ci=%v block=%d row=%d text=%q", pattern, insensitive, bi, ri, s)
				}
				if !TokenTrigramMayContainLike(ttViews[bi], patBytes, insensitive) {
					t.Fatalf("FALSE NEGATIVE VTT1 pat=%q ci=%v block=%d row=%d text=%q", pattern, insensitive, bi, ri, s)
				}
				// Verify MayContainAllTrigrams on any pure literal slice without wildcards/escapes.
				if !strings.ContainsAny(pattern, `%_\`) {
					if !view.MayContainAllTrigrams(bi, 1, patBytes, insensitive) {
						t.Fatalf("FALSE NEGATIVE VSK1 all-trigrams needle=%q ci=%v block=%d row=%d text=%q", pattern, insensitive, bi, ri, s)
					}
					if !TokenTrigramMayContainTrigrams(ttViews[bi], patBytes, insensitive) {
						t.Fatalf("FALSE NEGATIVE VTT1 all-trigrams needle=%q ci=%v block=%d row=%d text=%q", pattern, insensitive, bi, ri, s)
					}
				}
			}
		}
	}
	t.Logf("verified 0 false negatives across %d patterns (%d matched row checks)", numPatterns, checkedMatches)
}

func TestVSK1TokenTrigramUnicodeCaseFoldEdgeCases(t *testing.T) {
	// Sanity-check our detector catches every non-ASCII rune folding to ASCII.
	for r := rune(0x80); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		ref := false
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < 0x80 {
				ref = true
				break
			}
		}
		if got := vsk1NonASCIIFoldsToASCII(r); got != ref {
			t.Fatalf("vsk1NonASCIIFoldsToASCII(U+%04X) = %v, want %v", r, got, ref)
		}
	}

	var sc VSK1TokenScratch
	blocks := [][][]byte{
		{[]byte("\u212aelvin temperature reading"), []byte("normal line")}, // Kelvin sign in text
		{[]byte("\u017focket timeout event"), []byte("normal line")},       // long s in text
		{[]byte("kelvin temperature reading"), []byte("socket timeout")},   // pure ASCII
		{[]byte("healthy heartbeat ok"), []byte("status=200 latency=4ms")}, // unrelated pure ASCII
	}
	b, err := NewVSK1Builder(VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i, vals := range blocks {
		_ = b.AddLeaf(VSK1LeafInput{RowCount: uint32(len(vals)), Cols: []VSK1ColInput{{IsString: true}, {IsString: true}}})
		if err := b.AddLeafTokens(i, 0, vals, &sc); err != nil {
			t.Fatal(err)
		}
		if err := b.AddLeafTrigrams(i, 1, vals, &sc); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}

	if !v.HasFoldToASCII(0, 0) || !v.HasFoldToASCII(0, 1) {
		t.Fatal("expected HasFoldToASCII true for Kelvin block")
	}
	if !v.HasFoldToASCII(1, 0) || !v.HasFoldToASCII(1, 1) {
		t.Fatal("expected HasFoldToASCII true for long-s block")
	}
	if v.HasFoldToASCII(2, 0) || v.HasFoldToASCII(3, 0) {
		t.Fatal("expected HasFoldToASCII false for pure ASCII blocks")
	}

	// Must keep Kelvin block for ILIKE '%kelvin%' (fail-closed) and token probe.
	if !v.MayContainLikePattern(0, 1, []byte("%kelvin%"), true) {
		t.Fatal("FALSE NEGATIVE: Kelvin block skipped on ILIKE '%kelvin%'")
	}
	if !v.MayContainAllTrigrams(0, 1, []byte("kelvin"), true) {
		t.Fatal("FALSE NEGATIVE: Kelvin block skipped on trigrams 'kelvin' ci")
	}
	if !v.MayContainAllTokens(0, 0, [][]byte{[]byte("kelvin")}) {
		t.Fatal("FALSE NEGATIVE: Kelvin block skipped on token 'kelvin'")
	}
	// Must keep long-s block for ILIKE '%socket%'.
	if !v.MayContainLikePattern(1, 1, []byte("%socket%"), true) {
		t.Fatalf("FALSE NEGATIVE: long-s block skipped on ILIKE '%%socket%%'")
	}
	if !v.MayContainAllTokens(1, 0, [][]byte{[]byte("socket")}) {
		t.Fatal("FALSE NEGATIVE: long-s block skipped on token 'socket'")
	}
	// Must keep pure ASCII block for ILIKE '%Kelvin%' and '%ſocket%'.
	if !v.MayContainLikePattern(2, 1, []byte("%\u212aelvin%"), true) {
		t.Fatal("FALSE NEGATIVE: ASCII kelvin block skipped on ILIKE '%Kelvin%'")
	}
	if !v.MayContainLikePattern(2, 0, []byte("\u212aelvin %"), true) {
		t.Fatal("FALSE NEGATIVE: ASCII kelvin block skipped on token ILIKE 'Kelvin %'")
	}
	if !v.MayContainLikePattern(2, 1, []byte("%\u017focket%"), true) {
		t.Fatal("FALSE NEGATIVE: ASCII socket block skipped on ILIKE '%ſocket%'")
	}
	// Unrelated pure ASCII block MUST still be pruned!
	if v.MayContainLikePattern(3, 1, []byte("%kelvin%"), true) {
		t.Fatal("expected unrelated pure ASCII block to be pruned on ILIKE '%kelvin%'")
	}
	if v.MayContainLikePattern(3, 1, []byte("%socket%"), true) {
		t.Fatalf("expected unrelated pure ASCII block to be pruned on ILIKE '%%socket%%'")
	}
	if v.MayContainAllTokens(3, 0, [][]byte{[]byte("socket")}) {
		t.Fatal("expected unrelated pure ASCII block to be pruned on token 'socket'")
	}
}

func TestVSK1TokenTrigramWholeWordBoundarySoundness(t *testing.T) {
	var sc VSK1TokenScratch
	ttRaw, err := EncodeTokenTrigramFilterInto(nil, [][]byte{
		[]byte("barfoobar"),
		[]byte("xfooy"),
		[]byte("alpha_beta_gamma"),
	}, true, true, &sc)
	if err != nil {
		t.Fatal(err)
	}
	tv, err := DecodeTokenTrigramFilter(ttRaw)
	if err != nil {
		t.Fatal(err)
	}

	// %foo% and _foo_ are NOT bounded on both sides -> must NOT reject via token filter.
	if !TokenTrigramMayContainLike(tv, []byte("%foo%"), false) {
		t.Fatalf("FALSE NEGATIVE: %%foo%% rejected barfoobar")
	}
	if !TokenTrigramMayContainLike(tv, []byte("_foo_"), false) {
		t.Fatal("FALSE NEGATIVE: _foo_ rejected xfooy")
	}
	// Exact whole-word token "foo" IS bounded on both sides -> rejected!
	if TokenTrigramMayContainLike(tv, []byte("foo"), false) {
		t.Fatal("expected bounded whole-word 'foo' to be rejected")
	}
	if TokenTrigramMayContainLike(tv, []byte("% foo %"), false) {
		t.Fatalf("expected bounded whole-word '%% foo %%' to be rejected")
	}
	// Escaped underscore is a literal token char; unescaped underscore is a wildcard.
	if !TokenTrigramMayContainLike(tv, []byte(`alpha\_beta\_gamma`), false) {
		t.Fatal("FALSE NEGATIVE: escaped underscore token rejected")
	}
	if !TokenTrigramMayContainLike(tv, []byte("alpha_beta_gamma"), false) {
		t.Fatal("FALSE NEGATIVE: wildcard underscore rejected")
	}
	// Token-only filter must NOT reject %foo% even though "foo" is not a whole token.
	tokOnlyRaw, err := EncodeTokenTrigramFilterInto(nil, [][]byte{[]byte("barfoobar")}, true, false, &sc)
	if err != nil {
		t.Fatal(err)
	}
	tokOnly, err := DecodeTokenTrigramFilter(tokOnlyRaw)
	if err != nil {
		t.Fatal(err)
	}
	if !TokenTrigramMayContainLike(tokOnly, []byte("%foo%"), false) {
		t.Fatalf("FALSE NEGATIVE: token-only %%foo%% rejected barfoobar")
	}
	if TokenTrigramMayContainLike(tokOnly, []byte("% foo %"), false) {
		t.Fatalf("expected token-only '%% foo %%' to reject barfoobar")
	}
}

func TestVSK1TokenTrigramSkipRateNeedleInHaystack(t *testing.T) {
	const (
		numBlocks    = 1000
		rowsPerBlock = 64
		targetBlock  = 617
	)
	var sc VSK1TokenScratch
	b, err := NewVSK1Builder(VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	services := []string{"auth", "billing", "catalog", "gateway", "ingest", "worker"}
	levels := []string{"INFO", "WARN", "DEBUG"}
	for bi := range numBlocks {
		vals := make([][]byte, rowsPerBlock)
		for ri := range rowsPerBlock {
			line := fmt.Sprintf("ts=%d level=%s svc=%s code=200 msg=request_completed latency_ms=%d trace=%06x-%04x",
				bi*1000+ri,
				levels[(bi+ri)%len(levels)],
				services[(bi*7+ri)%len(services)],
				5+(ri*13)%90,
				bi*17+ri,
				ri*31,
			)
			if bi == targetBlock && ri == 29 {
				line = "ts=617029 level=ERROR svc=gateway code=504 msg=err_504_timeout upstream=req-9f8e7d6c-dead"
			}
			vals[ri] = []byte(line)
		}
		if err := b.AddLeaf(VSK1LeafInput{
			RowCount: rowsPerBlock,
			Cols:     []VSK1ColInput{{IsString: true}, {IsString: true}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddLeafTokens(bi, 0, vals, &sc); err != nil {
			t.Fatal(err)
		}
		if err := b.AddLeafTrigrams(bi, 1, vals, &sc); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		fn   func(int) bool
	}{
		{"LIKE '%err_504_timeout%'", func(l int) bool { return v.MayContainLikePattern(l, 1, []byte("%err_504_timeout%"), false) }},
		{"ILIKE '%ERR_504_TIMEOUT%'", func(l int) bool { return v.MayContainLikePattern(l, 1, []byte("%ERR_504_TIMEOUT%"), true) }},
		{"LIKE '%req-9f8e7d6c%'", func(l int) bool { return v.MayContainLikePattern(l, 1, []byte("%req-9f8e7d6c%"), false) }},
		{`LIKE '% err\_504\_timeout %' (tok)`, func(l int) bool { return v.MayContainLikePattern(l, 0, []byte(`% err\_504\_timeout %`), false) }},
		{"AllTokens(err_504_timeout, gateway)", func(l int) bool {
			return v.MayContainAllTokens(l, 0, [][]byte{[]byte("err_504_timeout"), []byte("gateway")})
		}},
	}
	for _, chk := range checks {
		kept := 0
		for l := range numBlocks {
			if chk.fn(l) {
				kept++
			}
		}
		if !chk.fn(targetBlock) {
			t.Fatalf("FALSE NEGATIVE for %s on targetBlock=%d", chk.name, targetBlock)
		}
		skipRate := float64(numBlocks-kept) / float64(numBlocks) * 100
		t.Logf("%s: skip_rate=%.2f%% (%d/%d blocks kept)", chk.name, skipRate, kept, numBlocks)
		if skipRate < 99.0 {
			t.Fatalf("expected >99%% skip rate for %s, got %.2f%% (kept=%d)", chk.name, skipRate, kept)
		}
	}
	t.Logf("total VSK1 (tok+tri) bytes=%d (%.2f B/row)", v.Bytes(), v.BytesPerRow())
}

func TestVSK1TokenTrigramZeroAllocsWarm(t *testing.T) {
	vals := make([][]byte, 128)
	for i := range vals {
		vals[i] = []byte(fmt.Sprintf("service=gateway level=ERROR path=/api/v2/orders/%d msg=err_504_timeout", i))
	}
	var sc VSK1TokenScratch
	b, err := NewVSK1Builder(VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddLeaf(VSK1LeafInput{RowCount: uint32(len(vals)), Cols: []VSK1ColInput{{IsString: true}, {IsString: true}}})
	if err := b.AddLeafTokens(0, 0, vals, &sc); err != nil {
		t.Fatal(err)
	}
	if err := b.AddLeafTrigrams(0, 1, vals, &sc); err != nil {
		t.Fatal(err)
	}
	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}
	ttBuf, err := EncodeTokenTrigramFilterInto(nil, vals, true, true, &sc)
	if err != nil {
		t.Fatal(err)
	}
	tv, err := DecodeTokenTrigramFilter(ttBuf)
	if err != nil {
		t.Fatal(err)
	}

	tokens := [][]byte{[]byte("gateway"), []byte("err_504_timeout")}
	needle := []byte("err_504_timeout")
	likePat := []byte(`%err\_504\_timeout%`)
	tokPat := []byte(`% err\_504\_timeout %`)

	checks := []struct {
		name string
		fn   func()
	}{
		{"VSK1.MayContainAllTokens", func() { _ = v.MayContainAllTokens(0, 0, tokens) }},
		{"VSK1.MayContainAllTrigrams", func() { _ = v.MayContainAllTrigrams(0, 1, needle, true) }},
		{"VSK1.MayContainLikePattern(tri)", func() { _ = v.MayContainLikePattern(0, 1, likePat, true) }},
		{"VSK1.MayContainLikePattern(tok)", func() { _ = v.MayContainLikePattern(0, 0, tokPat, true) }},
		{"VTT1.MayContainAllTokens", func() { _ = TokenTrigramMayContainTokens(tv, tokens) }},
		{"VTT1.MayContainAllTrigrams", func() { _ = TokenTrigramMayContainTrigrams(tv, needle, true) }},
		{"VTT1.MayContainLike", func() { _ = TokenTrigramMayContainLike(tv, likePat, true) }},
		{"VTT1.EncodeIntoWarm", func() {
			var err error
			ttBuf, err = EncodeTokenTrigramFilterInto(ttBuf[:0], vals, true, true, &sc)
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"VTT1.DecodeWarm", func() {
			var err error
			tv, err = DecodeTokenTrigramFilter(ttBuf)
			if err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, chk := range checks {
		chk.fn() // warm up
		allocs := testing.AllocsPerRun(200, chk.fn)
		if allocs != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", chk.name, allocs)
		}
	}
}

func TestVSK1TokenTrigramFailClosedCorruption(t *testing.T) {
	vals := [][]byte{[]byte("alpha beta err_504_timeout"), []byte("gamma delta req-12345")}
	var sc VSK1TokenScratch

	// 1. VSK1 with VSK1FilterTokenFuse8 and VSK1FilterTrigramFuse8.
	b, err := NewVSK1Builder(VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddLeaf(VSK1LeafInput{RowCount: 2, Cols: []VSK1ColInput{{IsString: true}, {IsString: true}}})
	if err := b.AddLeafTokens(0, 0, vals, &sc); err != nil {
		t.Fatal(err)
	}
	if err := b.AddLeafTrigrams(0, 1, vals, &sc); err != nil {
		t.Fatal(err)
	}
	validVSK1, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(validVSK1)
	if err != nil {
		t.Fatalf("valid VSK1 failed: %v", err)
	}
	if v.FilterKind(0, 0) != VSK1FilterTokenFuse8 || v.FilterKind(0, 1) != VSK1FilterTrigramFuse8 {
		t.Fatalf("unexpected filter kinds: %v, %v", v.FilterKind(0, 0), v.FilterKind(0, 1))
	}
	for cut := range len(validVSK1) {
		if _, err := OpenVSK1ZeroCopy(validVSK1[:cut]); err == nil {
			t.Fatalf("VSK1 accepted truncated len %d", cut)
		}
	}
	if _, err := OpenVSK1ZeroCopy(append(slices.Clone(validVSK1), 0)); err == nil {
		t.Fatal("VSK1 accepted trailing byte")
	}
	// Flip byte in filter payload.
	badVSK1 := slices.Clone(validVSK1)
	badVSK1[len(badVSK1)-1] ^= 0x01
	if _, err := OpenVSK1ZeroCopy(badVSK1); err == nil {
		t.Fatal("VSK1 accepted flipped payload bit")
	}
	// Forged unknown kind with valid CRC.
	forged := slices.Clone(validVSK1)
	descOff := vsk1HdrLen + 4
	forged[descOff+34] = 99
	binary.LittleEndian.PutUint32(forged[vsk1CRCOffset:vsk1HdrLen], vsk1CRC32(forged[:vsk1CRCOffset], forged[vsk1HdrLen:]))
	if _, err := OpenVSK1ZeroCopy(forged); err == nil {
		t.Fatal("VSK1 accepted unknown filter kind")
	}
	// Forged filterOff overflow with valid CRC.
	forgedOff := slices.Clone(validVSK1)
	binary.LittleEndian.PutUint32(forgedOff[descOff+24:descOff+28], 0xffffff00)
	binary.LittleEndian.PutUint32(forgedOff[vsk1CRCOffset:vsk1HdrLen], vsk1CRC32(forgedOff[:vsk1CRCOffset], forgedOff[vsk1HdrLen:]))
	if _, err := OpenVSK1ZeroCopy(forgedOff); err == nil {
		t.Fatal("VSK1 accepted overflowed filterOff")
	}

	// 2. Standalone VTT1 trailer.
	validTT, err := EncodeTokenTrigramFilterInto(nil, vals, true, true, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeTokenTrigramFilter(validTT); err != nil {
		t.Fatalf("valid VTT1 failed: %v", err)
	}
	for cut := range len(validTT) {
		if _, err := DecodeTokenTrigramFilter(validTT[:cut]); err == nil {
			t.Fatalf("VTT1 accepted truncated len %d", cut)
		}
	}
	if _, err := DecodeTokenTrigramFilter(append(slices.Clone(validTT), 0)); err == nil {
		t.Fatal("VTT1 accepted trailing byte")
	}
	for _, pos := range []int{0, 4, 5, 6, 8, 28, len(validTT) - 1} {
		bad := slices.Clone(validTT)
		bad[pos] ^= 0x40
		if _, err := DecodeTokenTrigramFilter(bad); err == nil {
			t.Fatalf("VTT1 accepted bit flip at %d", pos)
		}
	}
	// Forged reserved flag bit with valid CRC.
	forgedTT := slices.Clone(validTT)
	forgedTT[5] |= 0x80
	binary.LittleEndian.PutUint32(forgedTT[vsk1TTCRCOffset:vsk1TTHdrLen], vsk1CRC32(forgedTT[:vsk1TTCRCOffset], forgedTT[vsk1TTHdrLen:]))
	if _, err := DecodeTokenTrigramFilter(forgedTT); err == nil {
		t.Fatal("VTT1 accepted unknown flag bit")
	}
	// Forged non-zero tokSeed with HasToken cleared and valid CRC.
	forgedMeta := slices.Clone(validTT)
	forgedMeta[5] = VSK1TTFlagHasTrigram
	binary.LittleEndian.PutUint32(forgedMeta[vsk1TTCRCOffset:vsk1TTHdrLen], vsk1CRC32(forgedMeta[:vsk1TTCRCOffset], forgedMeta[vsk1TTHdrLen:]))
	if _, err := DecodeTokenTrigramFilter(forgedMeta); err == nil {
		t.Fatal("VTT1 accepted stray token metadata")
	}
	// Verify empty/punctuation-only input encodes cleanly with no filter bits set.
	emptyTT, err := EncodeTokenTrigramFilterInto(nil, [][]byte{[]byte("---"), []byte("a")}, true, true, &sc)
	if err != nil {
		t.Fatal(err)
	}
	emptyView, err := DecodeTokenTrigramFilter(emptyTT)
	if err != nil {
		t.Fatal(err)
	}
	if emptyView.HasTokens() || !emptyView.HasTrigrams() {
		t.Fatalf("unexpected flags for punctuation-only input: hasTok=%v hasTri=%v", emptyView.HasTokens(), emptyView.HasTrigrams())
	}
	if !bytes.Equal(emptyTT[:4], []byte("VTT1")) {
		t.Fatal("unexpected magic")
	}
}

func BenchmarkVSK1TokenTrigram(b *testing.B) {
	vals := make([][]byte, 256)
	for i := range vals {
		vals[i] = []byte(fmt.Sprintf("ts=170000%04d level=INFO svc=gateway code=200 msg=request_completed latency_ms=%d trace=%08x", i, i%90, uint32(i)*2654435761))
	}
	var sc VSK1TokenScratch
	ttBuf, err := EncodeTokenTrigramFilterInto(nil, vals, true, true, &sc)
	if err != nil {
		b.Fatal(err)
	}
	tv, err := DecodeTokenTrigramFilter(ttBuf)
	if err != nil {
		b.Fatal(err)
	}
	patMiss := []byte("%err_504_timeout%")
	tokMiss := [][]byte{[]byte("err_504_timeout")}
	b.Logf("VTT1 256 log rows: total=%d B (tok=%d B, tri=%d B)", tv.Bytes(), tv.TokenFilterBytes(), tv.TrigramFilterBytes())

	b.Run("EncodeWarm", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			ttBuf, err = EncodeTokenTrigramFilterInto(ttBuf[:0], vals, true, true, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := DecodeTokenTrigramFilter(ttBuf); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("LikeMiss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = TokenTrigramMayContainLike(tv, patMiss, true)
		}
	})
	b.Run("TokensMiss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = TokenTrigramMayContainTokens(tv, tokMiss)
		}
	})
}
