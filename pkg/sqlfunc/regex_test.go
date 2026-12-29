package sqlfunc

import (
	"regexp"
	"strings"
	"testing"
)

func TestPikeVMMatchesStdRegexp(t *testing.T) {
	cases := []struct {
		pattern string
		flags   string
		src     string
		repl    string
	}{
		{`\s+`, "g", "  a   b\t\nc  ", " "},
		{`[^a-z0-9]+`, "g", "decreto-lei n.º 42/2024!", "_"},
		{`^(NO\.?|N\.?[º°]?)\s*`, "i", "n.º 42/2024", ""},
		{`^(NO\.?|N\.?[º°]?)\s*`, "i", "NO.   12/2025", ""},
		{`(dl|decreto[- ]?lei)\s+([0-9]+/[0-9]+)`, "i", "Ref: Decreto-Lei 10/2024 ok", `[\1:\2]`},
		{`([a-z]+)([0-9]+)`, "g", "ab12 cd34 ef56", `\2-\1`},
		{`a|ab`, "", "ab", `[\&]`},
		{`ab|a`, "", "ab", `[\&]`},
		{`a+?b`, "g", "aaab aab ab", `X`},
		{`a*`, "g", "ab", "X"},
		{`^`, "g", "abc", ">"},
		{`$`, "g", "abc", "<"},
		{`\b[a-z]{2}\b`, "gi", "a bb CCC dd e", `(\&)`},
		{`^foo`, "m", "bar\nfoo\nbaz", "FOO"},
		{`a.b`, "s", "a\nb", "MATCH"},
		{`a.b`, "", "a\nb", "MATCH"},
		{`([áéíóúç]+)`, "g", "Acórdão ação", `<\&>`},
		{`(a+)+b`, "", strings.Repeat("a", 40) + "c", "X"}, // ReDoS resistance check!
	}

	var ps pikeScratch
	var dst []byte

	for _, tc := range cases {
		re, err := compilePGRegex(tc.pattern, tc.flags, false)
		if err != nil {
			t.Fatalf("compilePGRegex(%q, %q): %v", tc.pattern, tc.flags, err)
		}
		src := []byte(tc.src)

		// 1) Match parity
		gotMatch := re.Match(src, &ps)
		wantMatch := re.StdRegexp().Match(src)
		if gotMatch != wantMatch {
			t.Fatalf("match(%q, %q, %q) = %v, stdlib = %v", tc.pattern, tc.flags, tc.src, gotMatch, wantMatch)
		}

		// 2) First submatch indices parity
		gotFound := re.FindSubmatch(src, 0, &ps, true)
		wantIdx := re.StdRegexp().FindSubmatchIndex(src)
		if gotFound != (wantIdx != nil) {
			t.Fatalf("findSubmatch(%q, %q) found=%v, stdlib=%v", tc.pattern, tc.src, gotFound, wantIdx)
		}
		if gotFound {
			gotCaps := ps.BestCap()[:re.NumCap()]
			if len(gotCaps) != len(wantIdx) {
				t.Fatalf("cap len mismatch: got %v, want %v", gotCaps, wantIdx)
			}
			for i := range wantIdx {
				if gotCaps[i] != wantIdx[i] {
					t.Fatalf("submatch(%q, %q) cap[%d]=%d, stdlib=%d (got=%v want=%v)",
						tc.pattern, tc.src, i, gotCaps[i], wantIdx[i], gotCaps, wantIdx)
				}
			}
		}

		// 3) Replacement parity (translating PG \1..\9 / \& -> Go ${1}..${9} / ${0})
		dst, err = re.AppendReplacePG(dst[:0], src, []byte(tc.repl), &ps)
		if err != nil {
			t.Fatalf("appendReplacePG(%q, %q): %v", tc.pattern, tc.src, err)
		}
		goRepl := pgReplToGoRepl(tc.repl)
		var wantRepl string
		if re.Global() {
			wantRepl = re.StdRegexp().ReplaceAllString(tc.src, goRepl)
		} else {
			if loc := re.StdRegexp().FindStringSubmatchIndex(tc.src); loc != nil {
				expanded := re.StdRegexp().ExpandString(nil, goRepl, tc.src, loc)
				wantRepl = tc.src[:loc[0]] + string(expanded) + tc.src[loc[1]:]
			} else {
				wantRepl = tc.src
			}
		}
		if string(dst) != wantRepl {
			t.Fatalf("replace(%q, %q, %q, %q) = %q, stdlib = %q",
				tc.pattern, tc.flags, tc.src, tc.repl, string(dst), wantRepl)
		}
	}

	// Verify stdRe is populated on compiledRegex.
	re, err := compilePGRegex(`^[0-9]+$`, "", false)
	if err != nil || re.StdRegexp() == nil || !re.StdRegexp().MatchString("12345") {
		t.Fatalf("cached *regexp.Regexp check failed: %v", err)
	}
	_ = regexp.MustCompile
}

func pgReplToGoRepl(pg string) string {
	var b strings.Builder
	for i := 0; i < len(pg); i++ {
		if pg[i] == '$' {
			b.WriteString("$$")
			continue
		}
		if pg[i] == '\\' && i+1 < len(pg) {
			c := pg[i+1]
			switch {
			case c == '&':
				b.WriteString("${0}")
				i++
				continue
			case c == '\\':
				b.WriteByte('\\')
				i++
				continue
			case c >= '1' && c <= '9':
				b.WriteString("${")
				b.WriteByte(c)
				b.WriteByte('}')
				i++
				continue
			}
		}
		b.WriteByte(pg[i])
	}
	return b.String()
}
