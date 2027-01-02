package query

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

// refSQLLike is an independent recursive-with-memoization SQL LIKE reference
// matcher for differential testing against vibecodec & query LIKE paths.
func refSQLLike(pat, txt string, insensitive bool) bool {
	type tok struct {
		kind byte // '%', '_', 'c'
		r    rune
	}
	var toks []tok
	for i := 0; i < len(pat); {
		r, n := utf8.DecodeRuneInString(pat[i:])
		i += n
		switch r {
		case '%', '_':
			toks = append(toks, tok{kind: byte(r)})
		case '\\':
			if i >= len(pat) {
				// Trailing dangling backslash cannot match.
				return false
			}
			lit, m := utf8.DecodeRuneInString(pat[i:])
			i += m
			toks = append(toks, tok{kind: 'c', r: lit})
		default:
			toks = append(toks, tok{kind: 'c', r: r})
		}
	}
	var runes []rune
	for _, r := range txt {
		runes = append(runes, r)
	}
	eq := func(a, b rune) bool {
		if a == b {
			return true
		}
		if !insensitive {
			return false
		}
		for f := unicode.SimpleFold(a); f != a; f = unicode.SimpleFold(f) {
			if f == b {
				return true
			}
		}
		return false
	}
	m, n := len(toks), len(runes)
	dp := make([]bool, n+1)
	dp[0] = true
	for i := range m {
		next := make([]bool, n+1)
		t := toks[i]
		if t.kind == '%' {
			seen := false
			for j := 0; j <= n; j++ {
				if dp[j] {
					seen = true
				}
				next[j] = seen
			}
		} else {
			for j := 0; j < n; j++ {
				if dp[j] && (t.kind == '_' || eq(t.r, runes[j])) {
					next[j+1] = true
				}
			}
		}
		dp = next
	}
	return dp[n]
}

func decodeAllBytesCol(t *testing.T, vs *columnbatch.VerifiedStripe, col, rows int) ([]string, []bool) {
	t.Helper()
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	var sc columnbatch.CompressedOpScratch
	if err := vs.DecodeWideChunkWithScratchInto(b, 0, rows, []int{col}, &sc); err != nil {
		t.Fatalf("DecodeWideChunk col %d: %v", col, err)
	}
	vals := make([]string, rows)
	nulls := make([]bool, rows)
	c := &b.Cols[0]
	for r := range rows {
		if c.IsNull(r) {
			nulls[r] = true
			continue
		}
		vals[r] = string(c.Bytes(r))
	}
	return vals, nulls
}

func TestAdversarialEncTemplateEdgeCases(t *testing.T) {
	// Build a single stripe containing multiple tricky EncTemplate columns
	// plus EncDict and EncLZ4-ish columns to test encoding interactions.
	const rows = 512
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "tpl_pad", Type: columnbatch.TypeBytes},    // padWidth overflow + negative ints
		columnbatch.ColSpec{Name: "tpl_ovlp", Type: columnbatch.TypeBytes},   // overlapping prefixes "a{d}b" vs "a0{d}b"
		columnbatch.ColSpec{Name: "tpl_suf_lt", Type: columnbatch.TypeBytes}, // suffix < '0' ('-')
		columnbatch.ColSpec{Name: "tpl_suf_ge", Type: columnbatch.TypeBytes}, // suffix >= '0' ('z')
		columnbatch.ColSpec{Name: "tpl_big", Type: columnbatch.TypeBytes},    // 19-digit boundary ints
		columnbatch.ColSpec{Name: "dict", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "lz4", Type: columnbatch.TypeBytes},
	)

	padSamples := []string{
		"https://api.example.com/v2/items/999999/detail",
		"https://api.example.com/v2/items/1000000/detail",
		"https://api.example.com/v2/items/000000/detail",
		"https://api.example.com/v2/items/000001/detail",
		"https://api.example.com/v2/items/000999/detail",
		"https://api.example.com/v2/items/-1/detail",
		"https://api.example.com/v2/items/-100/detail",
		"https://api.example.com/v2/items/-9223372036854775808/detail",
		"https://api.example.com/v2/items/0/detail",
		"https://api.example.com/v2/items/9/detail",
		"https://api.example.com/v2/items/10/detail",
	}
	bigVals := []int64{
		0, 1, 9, 10, 99, 100, 999999, 1000000,
		999999999999999999, 1000000000000000000, math.MaxInt64,
	}

	for i := range rows {
		b.Cols[0].AppendInt64(int64(i))
		if i%19 == 0 {
			for c := 1; c <= 7; c++ {
				b.Cols[c].AppendNull()
			}
			continue
		}
		if i < len(padSamples) {
			b.Cols[1].AppendString(padSamples[i])
		} else {
			b.Cols[1].AppendString(fmt.Sprintf("https://api.example.com/v2/items/%d/detail", i%1500))
		}
		if i%2 == 0 {
			b.Cols[2].AppendString(fmt.Sprintf("pfx-a/%d/b", i*7))
		} else {
			b.Cols[2].AppendString(fmt.Sprintf("pfx-a0/%d/b", i*7))
		}
		// Suffix < '0' ('-' = 45 < 48)
		b.Cols[3].AppendString(fmt.Sprintf("https://svc.io/r/%d-end", i*11))
		// Suffix >= '0' ('z' = 122 > 48)
		b.Cols[4].AppendString(fmt.Sprintf("https://svc.io/r/%dzend", i*11))
		// Pure canonical non-negative ints including 19-digit MaxInt64
		if i%11 == 0 {
			b.Cols[5].AppendString(fmt.Sprintf("https://big.io/id/%d/ok", bigVals[i%len(bigVals)]))
		} else {
			b.Cols[5].AppendString(fmt.Sprintf("https://big.io/id/%d/ok", i*13))
		}
		b.Cols[6].AppendString(fmt.Sprintf("grp-%02d", i%8))
		// Repetitive text to trigger LZ4/FSST/Raw.
		b.Cols[7].AppendString(strings.Repeat(fmt.Sprintf("chunk_%03d_", i%17), 8))
	}
	b.Rows = rows

	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedExecScratch
	if err := openStripeOnce(&sc, stripe); err != nil {
		t.Fatalf("openStripeOnce: %v", err)
	}
	defer sc.releaseStripe()
	vs := &sc.verified

	for col := 1; col <= 7; col++ {
		t.Logf("col %d (%s) encoding=%s", col, b.Cols[col].Name, vs.ColEncoding(col))
	}

	boundsByCol := map[int][]string{
		1: {
			"",
			"https://api.example.com/v2/items/",
			"https://api.example.com/v2/items/-1/detail",
			"https://api.example.com/v2/items/-9223372036854775808/detail",
			"https://api.example.com/v2/items/0",
			"https://api.example.com/v2/items/000000/detail",
			"https://api.example.com/v2/items/1000000/detail",
			"https://api.example.com/v2/items/999999/detail",
			"https://api.example.com/v2/items/9/detail",
			"https://api.example.com/v2/items/10/detail",
			"https://api.example.com/v2/items/foo",
			"https://api.example.com/v2/items/!",
		},
		2: {
			"pfx-a/", "pfx-a/0/b", "pfx-a/10/b", "pfx-a/9/b",
			"pfx-a0/", "pfx-a0/0/b", "pfx-a0/10/b", "pfx-a0/foo", "pfx-a0/-1",
		},
		3: {
			"https://svc.io/r/",
			"https://svc.io/r/1-end",
			"https://svc.io/r/10-end",
			"https://svc.io/r/100-end",
			"https://svc.io/r/1000-end",
			"https://svc.io/r/-x",
			"https://svc.io/r/zzz",
		},
		4: {
			"https://svc.io/r/",
			"https://svc.io/r/1zend",
			"https://svc.io/r/10zend",
			"https://svc.io/r/100zend",
			"https://svc.io/r/1000zend",
			"https://svc.io/r/!x",
			"https://svc.io/r/zzz",
		},
		5: {
			"https://big.io/id/",
			"https://big.io/id//",
			"https://big.io/id/a",
			"https://big.io/id/foo",
			"https://big.io/id/-1/ok",
			"https://big.io/id/0/ok",
			"https://big.io/id/1/ok",
			"https://big.io/id/10/ok",
			"https://big.io/id/9/ok",
			"https://big.io/id/999999/ok",
			"https://big.io/id/1000000/ok",
			"https://big.io/id/999999999999999999/ok",
			"https://big.io/id/1000000000000000000/ok",
			"https://big.io/id/9223372036854775807/ok",
			"https://big.io/id/9223372036854775808/ok",
			"https://big.io/id/9999999999999999999/ok",
		},
	}

	for col := 1; col <= 5; col++ {
		vals, nulls := decodeAllBytesCol(t, vs, col, rows)
		enc := vs.ColEncoding(col)

		// 1. Check MinMaxEncodedBytes parity.
		gotMin, gotMax, gotFound, okMM, err := vs.MinMaxEncodedBytes(col, nil, nil, &sc.opScratch)
		if err != nil {
			t.Fatalf("col %d (%s) MinMaxEncodedBytes err: %v", col, enc, err)
		}
		if okMM {
			var wantMin, wantMax string
			wantFound := false
			for r := range rows {
				if nulls[r] {
					continue
				}
				if !wantFound || vals[r] < wantMin {
					wantMin = vals[r]
				}
				if !wantFound || vals[r] > wantMax {
					wantMax = vals[r]
				}
				wantFound = true
			}
			if gotFound != wantFound || string(gotMin) != wantMin || string(gotMax) != wantMax {
				t.Errorf("col %d (%s) MinMax mismatch: got=(%q,%q,%v) want=(%q,%q,%v)",
					col, enc, gotMin, gotMax, gotFound, wantMin, wantMax, wantFound)
			}
		}

		// 2. Check FilterEncodedBytesRangeStrict for every boundary string & strictness.
		bounds := boundsByCol[col]
		for _, target := range bounds {
			for _, tc := range []struct {
				name   string
				hasLo  bool
				hasHi  bool
				sLo    bool
				sHi    bool
				lo, hi string
			}{
				{"gt", true, false, true, false, target, ""},
				{"ge", true, false, false, false, target, ""},
				{"lt", false, true, false, true, "", target},
				{"le", false, true, false, false, "", target},
				{"eq_range", true, true, false, false, target, target},
			} {
				t.Run(fmt.Sprintf("col%d_%s/%s/%q", col, enc, tc.name, target), func(t *testing.T) {
					var selBuf []uint32
					got, handled, err := columnbatch.FilterEncodedBytesRangeStrict(
						vs, col, []byte(tc.lo), []byte(tc.hi), tc.hasLo, tc.hasHi, tc.sLo, tc.sHi, selBuf, &sc.opScratch,
					)
					if err != nil {
						t.Fatalf("FilterEncodedBytesRangeStrict err: %v", err)
					}
					if !handled {
						return
					}
					var want []uint32
					for r := range rows {
						if nulls[r] {
							continue
						}
						v := vals[r]
						if tc.hasLo {
							if v < tc.lo || (tc.sLo && v == tc.lo) {
								continue
							}
						}
						if tc.hasHi {
							if v > tc.hi || (tc.sHi && v == tc.hi) {
								continue
							}
						}
						want = append(want, uint32(r))
					}
					if !slices.Equal(got, want) {
						t.Fatalf("got %d rows %v, want %d rows %v", len(got), got[:min(8, len(got))], len(want), want[:min(8, len(want))])
					}
				})
			}
		}
	}
}

func TestAdversarialEncUUIDMixedCaseAndDigitsOnly(t *testing.T) {
	const rows = 512
	modes := []struct {
		name string
		gen  func(i int) (string, bool)
	}{
		{
			name: "mixed_with_digits_only",
			gen: func(i int) (string, bool) {
				if i%17 == 0 {
					return "", true
				}
				if i%5 == 0 {
					return "00000000-0000-0000-0000-000000000000", false
				}
				if i%5 == 1 {
					return "12345678-1234-4123-8123-123456789012", false
				}
				if i == 2 {
					return "550e8400-e29b-41d4-a716-446655440000", false
				}
				if i == 3 {
					return "550E8400-E29B-41D4-A716-446655440000", false
				}
				u := makeTestRFUUID(int64(i))
				if i%2 == 0 {
					u = strings.ToUpper(u)
				}
				return u, false
			},
		},
		{
			name: "all_upper_with_digits_only",
			gen: func(i int) (string, bool) {
				if i%13 == 0 {
					return "", true
				}
				if i%16 == 0 {
					return "00000000-0000-0000-0000-000000000000", false
				}
				if i%16 == 1 {
					return "99999999-9999-4999-8999-999999999999", false
				}
				return strings.ToUpper(makeTestRFUUID(int64(i))), false
			},
		},
		{
			name: "intra_row_mixed_case",
			gen: func(i int) (string, bool) {
				if i%11 == 0 {
					return "", true
				}
				if i%3 == 0 {
					return "550e8400-E29B-41d4-A716-446655440000", false
				}
				return makeTestRFUUID(int64(i)), false
			},
		},
	}

	needles := []string{
		"00000000-0000-0000-0000-000000000000",
		"12345678-1234-4123-8123-123456789012",
		"99999999-9999-4999-8999-999999999999",
		"550e8400-e29b-41d4-a716-446655440000",
		"550E8400-E29B-41D4-A716-446655440000",
		"550e8400-E29B-41d4-A716-446655440000",
		"550G8400-0000-0000-0000-000000000000",
		"550e8400",
		"550E8400",
		"550e8400-e29b-41d4-a716-446655440000-extra",
		"",
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			b := columnbatch.GetBatch()
			defer columnbatch.PutBatch(b)
			b.ResetSchema(columnbatch.ColSpec{Name: "u", Type: columnbatch.TypeBytes})
			vals := make([]string, rows)
			nulls := make([]bool, rows)
			for i := range rows {
				v, isNull := m.gen(i)
				vals[i], nulls[i] = v, isNull
				if isNull {
					b.Cols[0].AppendNull()
				} else {
					b.Cols[0].AppendString(v)
				}
			}
			b.Rows = rows
			stripe, err := columnbatch.EncodeBatch(nil, b)
			if err != nil {
				t.Fatalf("EncodeBatch: %v", err)
			}
			var sc CompressedExecScratch
			if err := openStripeOnce(&sc, stripe); err != nil {
				t.Fatalf("openStripeOnce: %v", err)
			}
			defer sc.releaseStripe()
			vs := &sc.verified
			t.Logf("mode=%s encoding=%s", m.name, vs.ColEncoding(0))

			// MinMax
			gotMin, gotMax, gotFound, okMM, err := vs.MinMaxEncodedBytes(0, nil, nil, &sc.opScratch)
			if err != nil {
				t.Fatalf("MinMaxEncodedBytes err: %v", err)
			}
			if okMM {
				var wantMin, wantMax string
				wantFound := false
				for r := range rows {
					if nulls[r] {
						continue
					}
					if !wantFound || vals[r] < wantMin {
						wantMin = vals[r]
					}
					if !wantFound || vals[r] > wantMax {
						wantMax = vals[r]
					}
					wantFound = true
				}
				if gotFound != wantFound || string(gotMin) != wantMin || string(gotMax) != wantMax {
					t.Fatalf("MinMax got=(%q,%q,%v) want=(%q,%q,%v)", gotMin, gotMax, gotFound, wantMin, wantMax, wantFound)
				}
			}

			// Eq + Range
			for _, target := range needles {
				gotEq, okEq, err := vs.MatchTextEq(0, []byte(target), nil, &sc.opScratch)
				if err != nil {
					t.Fatalf("MatchTextEq(%q) err: %v", target, err)
				}
				if okEq {
					var want []uint32
					for r := range rows {
						if !nulls[r] && vals[r] == target {
							want = append(want, uint32(r))
						}
					}
					if !slices.Equal(gotEq, want) {
						t.Fatalf("MatchTextEq(%q) got=%d want=%d", target, len(gotEq), len(want))
					}
				}
				for _, strict := range []bool{false, true} {
					for _, isLo := range []bool{false, true} {
						gotR, okR, err := columnbatch.FilterEncodedBytesRangeStrict(
							vs, 0, []byte(target), []byte(target), isLo, !isLo, strict, strict, nil, &sc.opScratch,
						)
						if err != nil {
							t.Fatalf("range(%q, lo=%v, strict=%v) err: %v", target, isLo, strict, err)
						}
						if !okR {
							continue
						}
						var want []uint32
						for r := range rows {
							if nulls[r] {
								continue
							}
							v := vals[r]
							if isLo {
								if v < target || (strict && v == target) {
									continue
								}
							} else {
								if v > target || (strict && v == target) {
									continue
								}
							}
							want = append(want, uint32(r))
						}
						if !slices.Equal(gotR, want) {
							t.Fatalf("range(%q, lo=%v, strict=%v) got %d want %d", target, isLo, strict, len(gotR), len(want))
						}
					}
				}
			}
		})
	}
}

func TestAdversarialLikePatternsDifferential(t *testing.T) {
	corpus := []string{
		"",
		"a",
		"%",
		"_",
		`\%`,
		`\_`,
		`\`,
		`\\`,
		"a%b_c\\d",
		"ababab",
		"prefix_middle_suffix",
		"100% done",
		"100X done",
		"café",
		"CAFÉ",
		"日本語テスト",
		"Straße",
		"STRASSE",
		"https://api.example.com/v2/items/42/detail?a=1&b=2",
		"https://api.example.com/v2/items/100/detail?a=1&b=2",
		"a_b",
		"axb",
		"a%b",
	}
	patterns := []string{
		"",
		"%",
		"%%",
		"_",
		"__",
		"%_",
		"_%",
		`\%`,
		`\_`,
		`\\`,
		`100\% done`,
		`100\_done`,
		`a\_b`,
		`a\%b`,
		`%a%b%`,
		`%ab%ab%`,
		`prefix%`,
		`%suffix`,
		`%middle%`,
		`prefix%suffix`,
		`caf_`,
		`café`,
		`%本語%`,
		`https://api.example.com/v2/items/%/detail%`,
		`https://api.example.com/v2/items/__/detail%`,
		`%42%`,
		`%100%`,
		`%a=1&b=2`,
		`a%b_c\\d`,
		`%missing_xyz%`,
	}

	// 1. Direct query.likeMatch / likeMatchBytes vs independent DP reference.
	for _, insens := range []bool{false, true} {
		for _, pat := range patterns {
			for _, txt := range corpus {
				want := refSQLLike(pat, txt, insens)
				if got := likeMatch(pat, txt, insens); got != want {
					t.Errorf("likeMatch(%q, %q, %v) = %v, want %v", pat, txt, insens, got, want)
				}
				if got := likeMatchBytes(pat, []byte(txt), insens); got != want {
					t.Errorf("likeMatchBytes(%q, %q, %v) = %v, want %v", pat, txt, insens, got, want)
				}
			}
		}
	}

	// 2. vibecodec MatchTextLikeRange across EncDict, EncConst, EncRLE, EncTemplate, EncFSST.
	const rows = 512
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "dict", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "rle", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "cnst", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "tpl", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "fsst", Type: columnbatch.TypeBytes},
	)
	for i := range rows {
		if i%23 == 0 {
			for c := range 5 {
				b.Cols[c].AppendNull()
			}
			continue
		}
		b.Cols[0].AppendString(corpus[i%len(corpus)])
		b.Cols[1].AppendString(corpus[(i/64)%len(corpus)])
		b.Cols[2].AppendString("100% done")
		b.Cols[3].AppendString(fmt.Sprintf("https://api.example.com/v2/items/%d/detail?a=1&b=2", i%200))
		const syms = "ab:cd/ef=gh-ij_kl.mn;op,qr+st#uv!wx?yz&01~23^45*67(89)AB|CD<EF>GH"
		var fbuf [30]byte
		h := uint64(i)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
		for k := range 10 {
			si := int((h >> (k * 5)) % 21)
			copy(fbuf[k*3:k*3+3], syms[si*3:si*3+3])
		}
		if i%7 == 0 {
			copy(fbuf[:8], "100%_a\\b")
		}
		b.Cols[4].AppendString(string(fbuf[:]))
	}
	b.Rows = rows
	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedExecScratch
	if err := openStripeOnce(&sc, stripe); err != nil {
		t.Fatalf("openStripeOnce: %v", err)
	}
	defer sc.releaseStripe()
	vs := &sc.verified

	for col := range 5 {
		vals, nulls := decodeAllBytesCol(t, vs, col, rows)
		enc := vs.ColEncoding(col)
		for _, insens := range []bool{false, true} {
			for _, pat := range patterns {
				for _, span := range [][2]int{{0, rows}, {0, 64}, {63, 193}, {450, rows}} {
					got, handled, err := vs.MatchTextLikeRange(col, pat, insens, span[0], span[1], nil, &sc.opScratch)
					if err != nil {
						t.Fatalf("col %d (%s) pat=%q insens=%v span=%v err=%v", col, enc, pat, insens, span, err)
					}
					if !handled {
						continue
					}
					var want []uint32
					for r := span[0]; r < span[1]; r++ {
						if !nulls[r] && refSQLLike(pat, vals[r], insens) {
							want = append(want, uint32(r))
						}
					}
					if !slices.Equal(got, want) {
						t.Fatalf("col %d (%s) pat=%q insens=%v span=%v got %d rows %v, want %d rows %v",
							col, enc, pat, insens, span, len(got), got[:min(8, len(got))], len(want), want[:min(8, len(want))])
					}
				}
			}
		}
	}
}

func TestAdversarialProjectedOverflowWSK1AfterMutations(t *testing.T) {
	tbl, cleanup := openTestColumnarTable(t, "proj_wsk1_mut.vjc")
	defer cleanup()

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "tag", Type: columnbatch.TypeBytes},
		{Name: "body", Type: columnbatch.TypeBytes},
	}

	const totalRows = 4096
	const chunk = 1024
	tags := []string{"alpha", "beta", "gamma", "delta"}

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	expected := make(map[int64]struct {
		val     int64
		valNull bool
		tag     string
		body    string
	}, totalRows)

	for start := 0; start < totalRows; start += chunk {
		b.ResetSchema(specs...)
		for i := range chunk {
			id := int64(start + i)
			val := id * 10
			tag := tags[int(id)%len(tags)]
			// Make rows wide enough to force overflow stripes.
			body := fmt.Sprintf("rec_%05d_%s_%s", id, tag, strings.Repeat("abcdefghij", 12))
			b.Cols[0].AppendInt64(id)
			b.Cols[1].AppendInt64(val)
			b.Cols[2].AppendString(tag)
			b.Cols[3].AppendString(body)
			expected[id] = struct {
				val     int64
				valNull bool
				tag     string
				body    string
			}{val: val, tag: tag, body: body}
		}
		b.Rows = chunk
		if err := tbl.PutColumnarBatch(makeTestKeys(start, chunk), b); err != nil {
			t.Fatalf("PutColumnarBatch %d: %v", start, err)
		}
	}

	// Mutate: delete old min & max rows, insert updated rows with extreme values outside old WSK1 bounds,
	// and null out a few rows.
	mutations := []struct {
		id     int64
		delete bool
		val    int64
		isNull bool
		tag    string
	}{
		{id: 0, delete: true},
		{id: 1, delete: true},
		{id: totalRows - 1, delete: true},
		{id: 500, val: -999999, tag: "omega"},
		{id: 1500, val: 99999999, tag: "zeta"},
		{id: 2500, isNull: true, tag: "nullrow"},
		{id: 3500, val: 42, tag: "alpha"},
	}
	for _, m := range mutations {
		key := makeTestKeys(int(m.id), 1)[0]
		if m.delete {
			if _, err := tbl.DeleteColumnarKeys([][]byte{key}); err != nil {
				t.Fatalf("Delete %d: %v", m.id, err)
			}
			delete(expected, m.id)
			continue
		}
		body := fmt.Sprintf("upd_%05d_%s_%s", m.id, m.tag, strings.Repeat("zyxwvutsrq", 12))
		b.ResetSchema(specs...)
		b.Cols[0].AppendInt64(m.id)
		if m.isNull {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendInt64(m.val)
		}
		b.Cols[2].AppendString(m.tag)
		b.Cols[3].AppendString(body)
		b.Rows = 1
		if err := tbl.PutColumnarBatch([][]byte{key}, b); err != nil {
			t.Fatalf("PutColumnarBatch update %d: %v", m.id, err)
		}
		expected[m.id] = struct {
			val     int64
			valNull bool
			tag     string
			body    string
		}{val: m.val, valNull: m.isNull, tag: m.tag, body: body}
	}

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	// Verify projected overflow + WSK1 skip soundness across predicates covering updated extremes.
	queries := []struct {
		name  string
		preds []CompressedPredicate
		match func(id, val int64, valNull bool, tag string) bool
	}{
		{
			name:  "neg_extreme",
			preds: []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: -1000000, HiI64: -1, HasLo: true, HasHi: true}},
			match: func(_, val int64, valNull bool, _ string) bool { return !valNull && val < 0 },
		},
		{
			name:  "pos_extreme",
			preds: []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 50000000, HiI64: 100000000, HasLo: true, HasHi: true}},
			match: func(_, val int64, valNull bool, _ string) bool { return !valNull && val >= 50000000 },
		},
		{
			name:  "new_tag_omega",
			preds: []CompressedPredicate{{Kind: PredBytesEq, Col: 2, BytesVal: []byte("omega")}},
			match: func(_, _ int64, _ bool, tag string) bool { return tag == "omega" },
		},
		{
			name:  "is_null_val",
			preds: []CompressedPredicate{{Kind: PredIsNull, Col: 1}},
			match: func(_, _ int64, valNull bool, _ string) bool { return valNull },
		},
		{
			name:  "deleted_id_0",
			preds: []CompressedPredicate{{Kind: PredInt64Range, Col: 0, LoI64: 0, HiI64: 1, HasLo: true, HasHi: true}},
			match: func(id, _ int64, _ bool, _ string) bool { return id <= 1 },
		},
		{
			name:  "updated_val_42",
			preds: []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 42, HiI64: 42, HasLo: true, HasHi: true}},
			match: func(_, val int64, valNull bool, _ string) bool { return !valNull && val == 42 },
		},
		{
			name:  "all_rows_count",
			preds: nil,
			match: func(_, _ int64, _ bool, _ string) bool { return true },
		},
	}

	var sc CompressedExecScratch
	defer sc.Release()
	for _, q := range queries {
		var want int64
		for id, row := range expected {
			if q.match(id, row.val, row.valNull, row.tag) {
				want++
			}
		}
		sc.setVerifyCols(q.preds, nil)
		var got int64
		var usedFallback bool
		st, err := scanOneWideSnapshot(0, &sc, snap, q.preds, func(_ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if len(residual) == 0 {
				if hasSel {
					got += int64(len(sel))
				} else {
					got += int64(v.Rows())
				}
				return nil
			}
			usedFallback = true
			b := columnbatch.GetBatch()
			defer columnbatch.PutBatch(b)
			if err := vs.DecodeWideChunkWithScratchInto(b, 0, v.Rows(), []int{0, 1, 2, 3}, &sc.opScratch); err != nil {
				return err
			}
			if hasSel {
				for _, r := range sel {
					if evalResidualRow(b, int(r), []int{0, 1, 2, 3}, residual) {
						got++
					}
				}
				return nil
			}
			for r := range v.Rows() {
				if evalResidualRow(b, r, []int{0, 1, 2, 3}, residual) {
					got++
				}
			}
			return nil
		})
		sc.clearVerifyCols()
		if err != nil {
			t.Fatalf("query %s err: %v", q.name, err)
		}
		t.Logf("query %s: got=%d want=%d skippedMinMax=%d scanned=%d fallback=%v",
			q.name, got, want, st.BlocksSkippedMinMax, st.BlocksScanned, usedFallback)
		if got != want {
			t.Errorf("query %s: got count=%d, want %d", q.name, got, want)
		}
	}
}
