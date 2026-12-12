package ext

import (
	"bytes"
	"math/rand"
	"testing"
	"time"
)

func TestUnaccentExtension(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 256)

	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"Decreto-Lei n. 10/2024", "Decreto-Lei n. 10/2024"},
		{"áàâãäéèêëíìîïóòôõöúùûüçñýÿ", "aaaaaeeeeiiiiooooouuuucnyy"},
		{"ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑÝŸ", "AAAAAEEEEIIIIOOOOOUUUUCNYY"},
		{"Constituição da República Portuguesa — execução específica", "Constituicao da Republica Portuguesa — execucao especifica"},
		{"Acórdão do STJ: procuração, ação, revogação, férias", "Acordao do STJ: procuracao, acao, revogacao, ferias"},
		{"Æther æon Œuvre œuvre Straße ẞ Þorn þorn", "AEther aeon OEuvre oeuvre Strasse SS THorn thorn"},
		{"Łódź Đakovo Šibenik Žilina Ștefan Țepeș", "Lodz Dakovo Sibenik Zilina Stefan Tepes"},
		{"cafe\u0301 ac\u0327a\u0303o", "cafe acao"}, // NFD decomposed combining marks
		{"ﬁle ﬂow ﬀ ﬃ ﬄ", "file flow ff ffi ffl"},
		{"2 × 3 ÷ 2 = 3; Artigo 1.º €", "2 × 3 ÷ 2 = 3; Artigo 1.º €"},
	}
	for _, tc := range cases {
		out, kind, isNull, err := m.EvalScalar("unaccent", buf[:0], []Arg{TextArg([]byte(tc.in))})
		if err != nil || isNull || kind != KindText || string(out) != tc.want {
			t.Fatalf("unaccent(%q) = %q (kind=%v null=%v err=%v), want %q", tc.in, out, kind, isNull, err, tc.want)
		}
	}

	// 2-argument PostgreSQL overload: unaccent('public.unaccent', text).
	out, kind, isNull, err := m.EvalScalar("unaccent", buf[:0], []Arg{
		TextArg([]byte("public.unaccent")), TextArg([]byte("Acórdão — Execução")),
	})
	if err != nil || isNull || kind != KindText || string(out) != "Acordao — Execucao" {
		t.Fatalf("unaccent(dict, text) = %q (err=%v)", out, err)
	}

	// AppendUnaccentLower helper.
	low := AppendUnaccentLower(nil, []byte("CONSTITUIÇÃO & AÇÃO"))
	if string(low) != "constituicao & acao" {
		t.Fatalf("AppendUnaccentLower = %q, want %q", low, "constituicao & acao")
	}

	// Batch unaccent with NULL handling.
	col := buildTestTextBatchColumn([]string{"Constituição", "ignored", "Ação"})
	col.Nulls = []bool{false, true, false}
	var bout BatchOutput
	if err := m.EvalBatch("unaccent", 3, []BatchColumn{col}, &bout); err != nil {
		t.Fatalf("batch unaccent: %v", err)
	}
	if bout.Nulls[0] || !bout.Nulls[1] || bout.Nulls[2] {
		t.Fatalf("batch unaccent nulls = %v", bout.Nulls)
	}
	if got := string(bout.Bytes[bout.Offsets[0]:bout.Offsets[1]]); got != "Constituicao" {
		t.Fatalf("batch[0] = %q, want Constituicao", got)
	}
	if got := string(bout.Bytes[bout.Offsets[2]:bout.Offsets[3]]); got != "Acao" {
		t.Fatalf("batch[2] = %q, want Acao", got)
	}
}

func TestFuzzyStrMatchExtension(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 64)

	// Exact Levenshtein cases (ASCII, UTF-8 runes, weighted, long pooled).
	levCases := []struct {
		a, b string
		want int64
	}{
		{"", "", 0},
		{"abc", "", 3},
		{"", "abc", 3},
		{"kitten", "sitting", 3},
		{"procuracao", "procurcao", 1},
		{"ação", "acao", 2}, // rune-level, not byte-level
		{"constituição", "constituicao", 2},
		{"gumbo", "gambol", 2},
		{string(bytes.Repeat([]byte("a"), 300)), string(bytes.Repeat([]byte("a"), 297)) + "xyz", 3},
		{string(bytes.Repeat([]byte("é"), 260)), string(bytes.Repeat([]byte("e"), 260)), 260},
	}
	for _, tc := range levCases {
		out, kind, isNull, err := m.EvalScalar("levenshtein", buf[:0], []Arg{TextArg([]byte(tc.a)), TextArg([]byte(tc.b))})
		if err != nil || isNull || kind != KindInt64 || DecodeInt64(out) != tc.want {
			t.Fatalf("levenshtein(%q, %q) = %d (err=%v), want %d", tc.a, tc.b, DecodeInt64(out), err, tc.want)
		}
		// Symmetry check.
		outRev, _, _, err := m.EvalScalar("levenshtein", buf[:0], []Arg{TextArg([]byte(tc.b)), TextArg([]byte(tc.a))})
		if err != nil || DecodeInt64(outRev) != tc.want {
			t.Fatalf("levenshtein symmetry(%q, %q) = %d, want %d", tc.b, tc.a, DecodeInt64(outRev), tc.want)
		}
	}

	// Weighted 5-arg levenshtein (ins=1, del=2, sub=3).
	out, _, _, err := m.EvalScalar("levenshtein", buf[:0], []Arg{
		TextArg([]byte("abc")), TextArg([]byte("axc")), Int64Arg(1), Int64Arg(2), Int64Arg(3),
	})
	if err != nil || DecodeInt64(out) != 3 {
		t.Fatalf("weighted levenshtein = %d err=%v, want 3", DecodeInt64(out), err)
	}
	// Asymmetric ins vs del: "a" -> "ab" costs 1 ins (5), "ab" -> "a" costs 1 del (2).
	out, _, _, err = m.EvalScalar("levenshtein", buf[:0], []Arg{
		TextArg([]byte("a")), TextArg([]byte("ab")), Int64Arg(5), Int64Arg(2), Int64Arg(10),
	})
	if err != nil || DecodeInt64(out) != 5 {
		t.Fatalf("asymmetric weighted levenshtein(ins) = %d err=%v, want 5", DecodeInt64(out), err)
	}
	out, _, _, err = m.EvalScalar("levenshtein", buf[:0], []Arg{
		TextArg([]byte("ab")), TextArg([]byte("a")), Int64Arg(5), Int64Arg(2), Int64Arg(10),
	})
	if err != nil || DecodeInt64(out) != 2 {
		t.Fatalf("asymmetric weighted levenshtein(del) = %d err=%v, want 2", DecodeInt64(out), err)
	}

	// Differential test: LevenshteinLessEqual MUST match min(Levenshtein, maxD+1)
	// across random ASCII, UTF-8, and long inputs for all maxD values.
	rng := rand.New(rand.NewSource(42))
	asciiAlpha := "abcde"
	utf8Alpha := []rune{'a', 'á', 'ç', 'é', 'õ', 'x'}
	for iter := 0; iter < 400; iter++ {
		var a, b []byte
		if iter%2 == 0 {
			la, lb := rng.Intn(20), rng.Intn(20)
			a = make([]byte, la)
			b = make([]byte, lb)
			for i := range a {
				a[i] = asciiAlpha[rng.Intn(len(asciiAlpha))]
			}
			for i := range b {
				b[i] = asciiAlpha[rng.Intn(len(asciiAlpha))]
			}
		} else {
			la, lb := rng.Intn(16), rng.Intn(16)
			var ra, rb []rune
			for i := 0; i < la; i++ {
				ra = append(ra, utf8Alpha[rng.Intn(len(utf8Alpha))])
			}
			for i := 0; i < lb; i++ {
				rb = append(rb, utf8Alpha[rng.Intn(len(utf8Alpha))])
			}
			a, b = []byte(string(ra)), []byte(string(rb))
		}
		exact := Levenshtein(a, b)
		for _, maxD := range []int{-1, 0, 1, 2, 3, 5, 12} {
			got := LevenshteinLessEqual(a, b, maxD)
			if exact <= maxD {
				if got != exact {
					t.Fatalf("LevenshteinLessEqual(%q, %q, %d) = %d, want exact %d", a, b, maxD, got, exact)
				}
			} else if got <= maxD {
				t.Fatalf("LevenshteinLessEqual(%q, %q, %d) = %d, want > %d (exact=%d)", a, b, maxD, got, maxD, exact)
			}
		}
	}

	// Soundex test vectors.
	soundexCases := []struct {
		in   string
		want string
	}{
		{"Anne", "A500"},
		{"Ann", "A500"},
		{"Robert", "R163"},
		{"Rupert", "R163"},
		{"Rubin", "R150"},
		{"Ashcraft", "A261"},
		{"Ashcroft", "A261"},
		{"Tymczak", "T522"},
		{"Pfister", "P236"},
		{"Honeyman", "H555"},
		{"Washington", "W252"},
		{"Lee", "L000"},
		{"O'Brien", "O165"},
		{"", ""},
		{"12345", ""},
	}
	for _, tc := range soundexCases {
		out, kind, isNull, err := m.EvalScalar("soundex", buf[:0], []Arg{TextArg([]byte(tc.in))})
		if err != nil || isNull || kind != KindText || string(out) != tc.want {
			t.Fatalf("soundex(%q) = %q (err=%v), want %q", tc.in, out, err, tc.want)
		}
	}

	// Double Metaphone primary & alternate test vectors.
	dmCases := []struct {
		in      string
		wantPri string
		wantAlt string
	}{
		{"Smith", "SM0", "XMT"},
		{"Schmidt", "XMT", "SMT"},
		{"gnostic", "NSTK", "NSTK"},
		{"knight", "NT", "NT"},
		{"pneumonia", "NMN", "NMN"},
		{"wright", "RT", "RT"},
		{"phone", "FN", "FN"},
		{"caution", "KXN", "KXN"},
		{"edge", "AJ", "AJ"},
		{"ação", "AS", "AS"},
		{"", "", ""},
	}
	for _, tc := range dmCases {
		pri, _, _, err := m.EvalScalar("dmetaphone", buf[:0], []Arg{TextArg([]byte(tc.in))})
		if err != nil || string(pri) != tc.wantPri {
			t.Fatalf("dmetaphone(%q) = %q (err=%v), want %q", tc.in, pri, err, tc.wantPri)
		}
		alt, _, _, err := m.EvalScalar("dmetaphone_alt", buf[:0], []Arg{TextArg([]byte(tc.in))})
		if err != nil || string(alt) != tc.wantAlt {
			t.Fatalf("dmetaphone_alt(%q) = %q (err=%v), want %q", tc.in, alt, err, tc.wantAlt)
		}
	}

	// Batch levenshtein & soundex.
	colA := buildTestTextBatchColumn([]string{"kitten", "procuracao", "abc"})
	colB := buildTestTextBatchColumn([]string{"sitting", "procurcao", "abc"})
	var bout BatchOutput
	if err := m.EvalBatch("levenshtein", 3, []BatchColumn{colA, colB}, &bout); err != nil {
		t.Fatalf("batch levenshtein: %v", err)
	}
	if bout.Int64[0] != 3 || bout.Int64[1] != 1 || bout.Int64[2] != 0 {
		t.Fatalf("batch levenshtein = %v, want [3 1 0]", bout.Int64)
	}
	if err := m.EvalBatch("soundex", 3, []BatchColumn{buildTestTextBatchColumn([]string{"Robert", "Rupert", "Anne"})}, &bout); err != nil {
		t.Fatalf("batch soundex: %v", err)
	}
	if string(bout.Bytes[bout.Offsets[0]:bout.Offsets[1]]) != "R163" ||
		string(bout.Bytes[bout.Offsets[1]:bout.Offsets[2]]) != "R163" ||
		string(bout.Bytes[bout.Offsets[2]:bout.Offsets[3]]) != "A500" {
		t.Fatalf("batch soundex unexpected bytes: %q", bout.Bytes)
	}
}

func TestDateRangeExtension(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 64)

	// Canonicalization via daterange() constructor (including NULL unbounded args).
	ctorCases := []struct {
		args     []Arg
		want     string
		wantNull bool
	}{
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2021-01-01"))}, "[2020-01-01,2021-01-01)", false},
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2020-01-01")), TextArg([]byte("[]"))}, "[2020-01-01,2020-01-02)", false},
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2020-01-01")), TextArg([]byte("[)"))}, "empty", false},
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2020-01-02")), TextArg([]byte("()"))}, "empty", false},
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2020-01-05")), TextArg([]byte("(]"))}, "[2020-01-02,2020-01-06)", false},
		{[]Arg{TextArg([]byte("2020-01-01")), NullArg()}, "[2020-01-01,)", false},
		{[]Arg{NullArg(), TextArg([]byte("2021-01-01"))}, "(,2021-01-01)", false},
		{[]Arg{NullArg(), NullArg()}, "(,)", false},
		{[]Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2021-01-01")), NullArg()}, "", true},
		// Leap year day increment: 2024-02-28 inclusive upper -> 2024-02-29; 2024-02-29 -> 2024-03-01.
		{[]Arg{TextArg([]byte("2024-02-28")), TextArg([]byte("2024-02-29")), TextArg([]byte("[]"))}, "[2024-02-28,2024-03-01)", false},
		// Pre-epoch date (Portuguese Civil Code: 1966-11-25).
		{[]Arg{TextArg([]byte("1966-11-25")), NullArg()}, "[1966-11-25,)", false},
	}
	for i, tc := range ctorCases {
		out, _, isNull, err := m.EvalScalar("daterange", buf[:0], tc.args)
		if err != nil {
			t.Fatalf("ctor[%d]: unexpected err %v", i, err)
		}
		if isNull != tc.wantNull || (!isNull && string(out) != tc.want) {
			t.Fatalf("ctor[%d] = (%q, null=%v), want (%q, null=%v)", i, out, isNull, tc.want, tc.wantNull)
		}
	}

	// Inverted bounds -> SQLSTATE 22000; invalid date -> SQLSTATE 22P02.
	_, _, _, err := m.EvalScalar("daterange", buf[:0], []Arg{TextArg([]byte("2022-01-01")), TextArg([]byte("2020-01-01"))})
	requireSQLState(t, err, SQLStateDataException, ErrInvalidArgument)
	_, _, _, err = m.EvalScalar("daterange", buf[:0], []Arg{TextArg([]byte("2023-02-29")), TextArg([]byte("2024-01-01"))})
	requireSQLState(t, err, SQLStateInvalidTextRepr, ErrInvalidArgument)

	// lower, upper, lower_inf, upper_inf, isempty.
	inspectCases := []struct {
		r        string
		lower    string
		lowerNil bool
		upper    string
		upperNil bool
		loInf    bool
		hiInf    bool
		empty    bool
	}{
		{"[2020-01-01,2021-01-01)", "2020-01-01", false, "2021-01-01", false, false, false, false},
		{"[2020-01-01,2020-12-31]", "2020-01-01", false, "2021-01-01", false, false, false, false},
		{"[2020-01-01,)", "2020-01-01", false, "", true, false, true, false},
		{"(,2021-01-01)", "", true, "2021-01-01", false, true, false, false},
		{"(,)", "", true, "", true, true, true, false},
		{"empty", "", true, "", true, false, false, true},
		{"(2020-01-01,2020-01-01)", "", true, "", true, false, false, true},
		{`["2020-01-01","2020-06-01")`, "2020-01-01", false, "2020-06-01", false, false, false, false},
	}
	for _, tc := range inspectCases {
		arg := []Arg{TextArg([]byte(tc.r))}
		lo, _, loNull, err := m.EvalScalar("lower", buf[:0], arg)
		if err != nil || loNull != tc.lowerNil || (!loNull && string(lo) != tc.lower) {
			t.Fatalf("lower(%q) = (%q, null=%v, err=%v), want (%q, null=%v)", tc.r, lo, loNull, err, tc.lower, tc.lowerNil)
		}
		hi, _, hiNull, err := m.EvalScalar("upper", buf[:0], arg)
		if err != nil || hiNull != tc.upperNil || (!hiNull && string(hi) != tc.upper) {
			t.Fatalf("upper(%q) = (%q, null=%v, err=%v), want (%q, null=%v)", tc.r, hi, hiNull, err, tc.upper, tc.upperNil)
		}
		li, _, _, err := m.EvalScalar("lower_inf", buf[:0], arg)
		if err != nil || DecodeBool(li) != tc.loInf {
			t.Fatalf("lower_inf(%q) = %v (err=%v), want %v", tc.r, DecodeBool(li), err, tc.loInf)
		}
		ui, _, _, err := m.EvalScalar("upper_inf", buf[:0], arg)
		if err != nil || DecodeBool(ui) != tc.hiInf {
			t.Fatalf("upper_inf(%q) = %v (err=%v), want %v", tc.r, DecodeBool(ui), err, tc.hiInf)
		}
		em, _, _, err := m.EvalScalar("isempty", buf[:0], arg)
		if err != nil || DecodeBool(em) != tc.empty {
			t.Fatalf("isempty(%q) = %v (err=%v), want %v", tc.r, DecodeBool(em), err, tc.empty)
		}
	}

	// daterange_contains_date.
	containsDateCases := []struct {
		r, d string
		want bool
	}{
		{"[2018-01-01,2020-01-01)", "2018-01-01", true},
		{"[2018-01-01,2020-01-01)", "2019-12-31", true},
		{"[2018-01-01,2020-01-01)", "2020-01-01", false},
		{"[2018-01-01,2020-01-01]", "2020-01-01", true},
		{"[2018-01-01,)", "2099-12-31", true},
		{"[2018-01-01,)", "2017-12-31", false},
		{"(,2020-01-01)", "1900-01-01", true},
		{"(,)", "2020-06-15", true},
		{"empty", "2020-06-15", false},
	}
	for _, tc := range containsDateCases {
		out, _, _, err := m.EvalScalar("daterange_contains_date", buf[:0], []Arg{TextArg([]byte(tc.r)), TextArg([]byte(tc.d))})
		if err != nil || DecodeBool(out) != tc.want {
			t.Fatalf("daterange_contains_date(%q, %q) = %v (err=%v), want %v", tc.r, tc.d, DecodeBool(out), err, tc.want)
		}
	}

	// daterange_overlaps and daterange_contains_range.
	pairCases := []struct {
		a, b         string
		wantOverlaps bool
		wantContains bool
	}{
		{"[2020-01-01,2021-01-01)", "[2021-01-01,2022-01-01)", false, false}, // adjacent half-open ranges do NOT overlap
		{"[2020-01-01,2021-01-01]", "[2021-01-01,2022-01-01)", true, false},  // 1-day overlap on 2021-01-01
		{"[2020-01-01,2025-01-01)", "[2021-01-01,2022-01-01)", true, true},
		{"[2020-01-01,)", "[2022-01-01,)", true, true},
		{"[2022-01-01,)", "[2020-01-01,)", true, false},
		{"(,)", "[2020-01-01,2021-01-01)", true, true},
		{"[2020-01-01,2021-01-01)", "empty", false, true},
		{"empty", "empty", false, true},
		{"empty", "[2020-01-01,2021-01-01)", false, false},
	}
	for _, tc := range pairCases {
		ov, _, _, err := m.EvalScalar("daterange_overlaps", buf[:0], []Arg{TextArg([]byte(tc.a)), TextArg([]byte(tc.b))})
		if err != nil || DecodeBool(ov) != tc.wantOverlaps {
			t.Fatalf("daterange_overlaps(%q, %q) = %v (err=%v), want %v", tc.a, tc.b, DecodeBool(ov), err, tc.wantOverlaps)
		}
		cr, _, _, err := m.EvalScalar("daterange_contains_range", buf[:0], []Arg{TextArg([]byte(tc.a)), TextArg([]byte(tc.b))})
		if err != nil || DecodeBool(cr) != tc.wantContains {
			t.Fatalf("daterange_contains_range(%q, %q) = %v (err=%v), want %v", tc.a, tc.b, DecodeBool(cr), err, tc.wantContains)
		}
	}

	// Batch daterange_contains_date & daterange_overlaps.
	ranges := buildTestTextBatchColumn([]string{
		"[2010-01-01,2018-01-01)",
		"[2018-01-01,2020-01-01)",
		"[2018-06-15,)",
		"empty",
	})
	var bout BatchOutput
	if err := m.EvalBatch("daterange_contains_date", 4, []BatchColumn{
		ranges, {Kind: KindText, Bytes: []byte("2018-06-15"), Broadcast: true},
	}, &bout); err != nil {
		t.Fatal(err)
	}
	wantHits := []bool{false, true, true, false}
	for i, w := range wantHits {
		if bout.Bool[i] != w {
			t.Fatalf("batch daterange_contains_date[%d] = %v, want %v", i, bout.Bool[i], w)
		}
	}
	if err := m.EvalBatch("daterange_overlaps", 4, []BatchColumn{
		ranges, {Kind: KindText, Bytes: []byte("[2018-06-01,2018-07-01)"), Broadcast: true},
	}, &bout); err != nil {
		t.Fatal(err)
	}
	for i, w := range wantHits {
		if bout.Bool[i] != w {
			t.Fatalf("batch daterange_overlaps[%d] = %v, want %v", i, bout.Bool[i], w)
		}
	}
}

func TestToCharExtension(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 128)

	cases := []struct {
		in   string
		fmt  string
		want string
	}{
		{"2024-03-15", "YYYY-MM-DD", "2024-03-15"},
		{"2024-03-05", "DD/MM/YY", "05/03/24"},
		{"2024-03-05", "FMDD/FMMM/YYYY", "5/3/2024"},
		{"2026-12-12T15:04:05Z", "YYYY-MM-DD HH24:MI:SS TZ", "2026-12-12 15:04:05 UTC"},
		{"2026-12-12T15:04:05.007890+01:00", "HH12:MI:SS.MS PM TZ", "03:04:05.007 PM +01:00"},
		{"2026-12-12T00:05:09Z", "HH12:MI:SS AM", "12:05:09 AM"},
		{"2026-12-12T12:30:00Z", "HH12:MI pm tz", "12:30 pm utc"},
		{"2024-03-15", "Day, DD Month YYYY", "Friday   , 15 March     2024"},
		{"2024-03-15", "FMDay, DD FMMonth YYYY", "Friday, 15 March 2024"},
		{"2024-03-15", "Dy, DD Mon YYYY", "Fri, 15 Mar 2024"},
		{"2024-09-04", "DAY / MONTH / DY / MON", "WEDNESDAY / SEPTEMBER / WED / SEP"},
		{"2024-09-04", "day / month / dy / mon", "wednesday / september / wed / sep"},
		{"2024-03-15T09:08:07.123456-05:00", `"Date:" YYYY-MM-DD "US:" US TZ`, "Date: 2024-03-15 US: 123456 -05:00"},
		{"2024-03-15", "YYYY-MM-DD TZ", "2024-03-15 "},
	}
	for _, tc := range cases {
		out, kind, isNull, err := m.EvalScalar("to_char", buf[:0], []Arg{TextArg([]byte(tc.in)), TextArg([]byte(tc.fmt))})
		if err != nil || isNull || kind != KindText || string(out) != tc.want {
			t.Fatalf("to_char(%q, %q) = %q (err=%v), want %q", tc.in, tc.fmt, out, err, tc.want)
		}
	}

	// Cross-verify calendar & weekday calculations against stdlib time.Date from 1900 to 2100.
	for y := 1900; y <= 2100; y += 7 {
		for mo := 1; mo <= 12; mo += 3 {
			d := 1 + (y+mo)%28
			tm := time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC)
			iso := tm.Format("2006-01-02")
			dt, err := ParseDateTime([]byte(iso))
			if err != nil {
				t.Fatalf("ParseDateTime(%q): %v", iso, err)
			}
			if dt.Weekday != int(tm.Weekday()) {
				t.Fatalf("weekday(%q) = %d, stdlib want %d", iso, dt.Weekday, tm.Weekday())
			}
			got, err := AppendToChar(buf[:0], []byte(iso), []byte("Dy Mon DD YYYY"))
			want := tm.Format("Mon Jan 02 2006")
			if err != nil || string(got) != want {
				t.Fatalf("to_char(%q) = %q (err=%v), want %q", iso, got, err, want)
			}
		}
	}

	// Invalid timestamp input -> SQLSTATE 22P02.
	for _, bad := range []string{"not-a-date", "2023-02-29", "2024-01-01T25:00:00Z", "2024-01-01T10:00:00+25:00"} {
		_, _, _, err := m.EvalScalar("to_char", buf[:0], []Arg{TextArg([]byte(bad)), TextArg([]byte("YYYY-MM-DD"))})
		requireSQLState(t, err, SQLStateInvalidTextRepr, ErrInvalidArgument)
	}
}
