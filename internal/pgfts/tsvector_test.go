package pgfts

import (
	"strings"
	"testing"
)

func TestParseConfigAliases(t *testing.T) {
	cases := []struct {
		in   string
		want Config
	}{
		{"portuguese", ConfigPortuguese},
		{"PORTUGUESE", ConfigPortuguese},
		{"'portuguese'", ConfigPortuguese},
		{"pg_catalog.portuguese", ConfigPortuguese},
		{"'pg_catalog.portuguese'", ConfigPortuguese},
		{"  PG_CATALOG.Portuguese  ", ConfigPortuguese},
		{"simple", ConfigSimple},
		{"pg_catalog.simple", ConfigSimple},
		{"\"pg_catalog.simple\"", ConfigSimple},
		{"english", ConfigEnglish},
		{"pg_catalog.english", ConfigEnglish},
		{"'pg_catalog.english'", ConfigEnglish},
	}
	for _, tc := range cases {
		got, err := ParseConfig(tc.in)
		if err != nil {
			t.Errorf("ParseConfig(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseConfig(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, bad := range []string{"", "french", "pg_catalog.german", "public.english"} {
		if _, err := ParseConfig(bad); err == nil {
			t.Errorf("ParseConfig(%q) expected error, got nil", bad)
		}
	}
}

func TestEnglishStopwordsSortedAndPorterStemming(t *testing.T) {
	for i := 1; i < enStopCount; i++ {
		prev := enStopDataStr[enStopOff[i-1]:enStopOff[i]]
		cur := enStopDataStr[enStopOff[i]:enStopOff[i+1]]
		if prev >= cur {
			t.Fatalf("enStopDataStr not strictly sorted at %d: %q >= %q", i, prev, cur)
		}
	}
	for i := 0; i < enStopCount; i++ {
		w := enStopDataStr[enStopOff[i]:enStopOff[i+1]]
		if !IsEnglishStopword([]byte(w)) {
			t.Fatalf("packed English stopword %q did not match IsEnglishStopword", w)
		}
	}
	for i := 0; i < ptStopCount; i++ {
		w := ptStopDataStr[ptStopOff[i]:ptStopOff[i+1]]
		if i > 0 {
			prev := ptStopDataStr[ptStopOff[i-1]:ptStopOff[i]]
			if prev >= w {
				t.Fatalf("ptStopDataStr not strictly sorted at %d: %q >= %q", i, prev, w)
			}
		}
		if !IsStopword(ConfigPortuguese, []byte(w)) {
			t.Fatalf("ptStopDataStr[%d] = %q is not a tin Portuguese stopword", i, w)
		}
		if !hasPortugueseStopwordWithPrefix([]byte(w)) {
			t.Fatalf("hasPortugueseStopwordWithPrefix(%q) = false", w)
		}
	}
	for _, sw := range []string{"the", "and", "of", "to", "in", "is", "are", "with", "that", "for"} {
		if !IsEnglishStopword([]byte(sw)) {
			t.Errorf("expected %q to be an English stopword", sw)
		}
	}
	for _, w := range []string{"cat", "database", "contract", "running", "483"} {
		if IsEnglishStopword([]byte(w)) {
			t.Errorf("expected %q NOT to be an English stopword", w)
		}
	}

	// Standard Porter1 stem pairs.
	stemCases := [][2]string{
		{"caresses", "caress"},
		{"ponies", "poni"},
		{"cats", "cat"},
		{"feed", "feed"},
		{"agreed", "agre"},
		{"plastered", "plaster"},
		{"motoring", "motor"},
		{"sing", "sing"},
		{"conflated", "conflat"},
		{"troubled", "troubl"},
		{"hopping", "hop"},
		{"running", "run"},
		{"happy", "happi"},
		{"relational", "relat"},
		{"conditional", "condit"},
		{"rational", "ration"},
		{"digitizer", "digit"},
		{"vietnamization", "vietnam"},
		{"predication", "predic"},
		{"operator", "oper"},
		{"feudalism", "feudal"},
		{"decisiveness", "decis"},
		{"hopefulness", "hope"},
		{"electriciti", "electr"},
		{"electrical", "electr"},
		{"hopeful", "hope"},
		{"goodness", "good"},
		{"revival", "reviv"},
		{"allowance", "allow"},
		{"inference", "infer"},
		{"adjustable", "adjust"},
		{"replacement", "replac"},
		{"dependent", "depend"},
		{"adoption", "adopt"},
		{"communism", "commun"},
		{"activate", "activ"},
		{"effective", "effect"},
		{"probate", "probat"},
		{"rate", "rate"},
		{"controll", "control"},
		{"roll", "roll"},
	}
	for _, tc := range stemCases {
		buf := []byte(tc[0])
		got := string(stemEnglishInPlace(buf))
		if got != tc[1] {
			t.Errorf("stemEnglishInPlace(%q) = %q, want %q", tc[0], got, tc[1])
		}
	}
}

func TestToTSVectorConfigsAndPositions(t *testing.T) {
	var v TSVector

	// Simple: lowercased/folded, no stemming, no stopwords.
	ToTSVectorInto(&v, ConfigSimple, "A fat cat sat on a mat and ate a fat rat")
	if got := v.String(); got != "'a':1,6,10 'and':8 'ate':9 'cat':3 'fat':2,11 'mat':7 'on':5 'rat':12 'sat':4" {
		t.Fatalf("ConfigSimple = %q", got)
	}
	if Length(&v) != 9 {
		t.Fatalf("Length = %d, want 9", Length(&v))
	}

	// English: drops stopwords ('a', 'on', 'and') while preserving original positions!
	ToTSVectorInto(&v, ConfigEnglish, "A fat cat sat on a mat and ate a fat rat")
	if got := v.String(); got != "'ate':9 'cat':3 'fat':2,11 'mat':7 'rat':12 'sat':4" {
		t.Fatalf("ConfigEnglish = %q", got)
	}

	// Bytes twin agrees identically.
	var vb TSVector
	ToTSVectorBytesInto(&vb, ConfigEnglish, []byte("A fat cat sat on a mat and ate a fat rat"))
	if vb.String() != v.String() {
		t.Fatalf("ToTSVectorBytesInto = %q, want %q", vb.String(), v.String())
	}

	// Portuguese: unaccents, drops Portuguese stopwords ('de', 'do'), stems legal inflections.
	ToTSVectorInto(&v, ConfigPortuguese, "Resolução de contratos de arrendamento e indemnizações do artigo 483.º")
	if got := v.String(); !strings.Contains(got, "'resol':1") ||
		!strings.Contains(got, "'contrat':3") ||
		!strings.Contains(got, "'arrend':5") ||
		!strings.Contains(got, "'indemniz':7") ||
		!strings.Contains(got, "'artig':9") ||
		!strings.Contains(got, "'483':10") {
		t.Fatalf("ConfigPortuguese unexpected vector: %q", got)
	}
	// Bytes twin agrees on Portuguese too.
	ToTSVectorBytesInto(&vb, ConfigPortuguese, []byte("Resolução de contratos de arrendamento e indemnizações do artigo 483.º"))
	if vb.String() != v.String() {
		t.Fatalf("ConfigPortuguese bytes mismatch: %q vs %q", vb.String(), v.String())
	}

	// Empty / punctuation-only input.
	ToTSVectorInto(&v, ConfigPortuguese, "   --- !!! ")
	if Length(&v) != 0 || v.String() != "" {
		t.Fatalf("empty input = %q (len %d)", v.String(), Length(&v))
	}
}

func TestTSVectorSetWeightConcatStripAndAliasing(t *testing.T) {
	var title, body, combined, weighted TSVector
	ToTSVectorInto(&title, ConfigSimple, "fat cat")
	ToTSVectorInto(&body, ConfigSimple, "cat rat")

	// SetWeight into separate dst and in-place aliasing dst == src.
	SetWeightInto(&weighted, &title, WeightA)
	if got := weighted.String(); got != "'cat':2A 'fat':1A" {
		t.Fatalf("SetWeightInto(A) = %q, want %q", got, "'cat':2A 'fat':1A")
	}
	SetWeightInto(&body, &body, WeightB)
	if got := body.String(); got != "'cat':1B 'rat':2B" {
		t.Fatalf("SetWeightInto(in-place B) = %q, want %q", got, "'cat':1B 'rat':2B")
	}

	// ConcatInto (||): b's positions shifted by maxPos(a) = 2 -> 1+2=3, 2+2=4.
	ConcatInto(&combined, &weighted, &body)
	if got := combined.String(); got != "'cat':2A,3B 'fat':1A 'rat':4B" {
		t.Fatalf("ConcatInto = %q, want %q", got, "'cat':2A,3B 'fat':1A 'rat':4B")
	}

	// PostgreSQL documentation canonical example:
	// SELECT 'a:1 b:2'::tsvector || 'c:1 d:2 b:3'::tsvector -> 'a':1 'b':2,5 'c':3 'd':4
	var va, vb, vc TSVector
	if err := ParseTSVectorInto(&va, "'a':1 'b':2"); err != nil {
		t.Fatal(err)
	}
	if err := ParseTSVectorInto(&vb, "'c':1 'd':2 'b':3"); err != nil {
		t.Fatal(err)
	}
	ConcatInto(&vc, &va, &vb)
	if got := vc.String(); got != "'a':1 'b':2,5 'c':3 'd':4" {
		t.Fatalf("PG doc concat = %q, want %q", got, "'a':1 'b':2,5 'c':3 'd':4")
	}

	// Aliasing dst == a and dst == b must produce identical results.
	var aliasA, aliasB TSVector
	if err := ParseTSVectorInto(&aliasA, "'a':1 'b':2"); err != nil {
		t.Fatal(err)
	}
	ConcatInto(&aliasA, &aliasA, &vb)
	if aliasA.String() != "'a':1 'b':2,5 'c':3 'd':4" {
		t.Fatalf("ConcatInto dst==a = %q", aliasA.String())
	}
	if err := ParseTSVectorInto(&aliasB, "'c':1 'd':2 'b':3"); err != nil {
		t.Fatal(err)
	}
	ConcatInto(&aliasB, &va, &aliasB)
	if aliasB.String() != "'a':1 'b':2,5 'c':3 'd':4" {
		t.Fatalf("ConcatInto dst==b = %q", aliasB.String())
	}

	// StripInto removes all positions & weights; SetWeight on stripped keeps it stripped.
	var stripped TSVector
	StripInto(&stripped, &combined)
	if got := stripped.String(); got != "'cat' 'fat' 'rat'" {
		t.Fatalf("StripInto = %q, want %q", got, "'cat' 'fat' 'rat'")
	}
	SetWeightInto(&stripped, &stripped, WeightA)
	if got := stripped.String(); got != "'cat' 'fat' 'rat'" {
		t.Fatalf("SetWeight on stripped = %q, want %q", got, "'cat' 'fat' 'rat'")
	}
	// In-place StripInto.
	StripInto(&combined, &combined)
	if got := combined.String(); got != "'cat' 'fat' 'rat'" {
		t.Fatalf("StripInto in-place = %q", got)
	}
}

func TestParseAndFormatTSVectorRoundTripAndLimits(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"'cat':1A,3B 'fat':2", "'cat':1A,3B 'fat':2"},
		{"cat:1a,3b fat:2d", "'cat':1A,3B 'fat':2"},
		{"'fat':2 'cat':3B,1A", "'cat':1A,3B 'fat':2"},
		{"'cat':1D,1A 'cat':2C", "'cat':1A,2C"}, // collision at pos 1 keeps highest weight A
		{"'can''t':1 'a\\\\b':2", "'a\\\\b':2 'can''t':1"},
		{"'cat' 'fat'", "'cat' 'fat'"},
		{"'clamp':20000A", "'clamp':16383A"}, // clamped to MaxPosition = 16383
		{"", ""},
	}
	var v TSVector
	var buf []byte
	for _, tc := range cases {
		if err := ParseTSVectorInto(&v, tc.in); err != nil {
			t.Errorf("ParseTSVectorInto(%q) error: %v", tc.in, err)
			continue
		}
		buf = FormatTSVectorAppend(buf[:0], &v)
		if string(buf) != tc.want {
			t.Errorf("Parse+Format(%q) = %q, want %q", tc.in, string(buf), tc.want)
		}
	}

	// Position clamping on huge document (> 16383 words).
	huge := strings.Repeat("x ", 16400) + "tail"
	ToTSVectorInto(&v, ConfigSimple, huge)
	idx := v.FindLexeme([]byte("tail"))
	if idx < 0 {
		t.Fatal("missing 'tail' lexeme in huge doc")
	}
	positions := v.LexemePositions(idx)
	if len(positions) != 1 || positions[0].Pos() != MaxPosition {
		t.Fatalf("tail pos = %v, want [%d]", positions, MaxPosition)
	}

	// Concat clamping at MaxPosition.
	var tail TSVector
	ToTSVectorInto(&tail, ConfigSimple, "after")
	var merged TSVector
	ConcatInto(&merged, &v, &tail)
	ai := merged.FindLexeme([]byte("after"))
	if ai < 0 || merged.LexemePositions(ai)[0].Pos() != MaxPosition {
		t.Fatalf("clamped concat pos failed: %v", merged.LexemePositions(ai))
	}

	// Syntax errors.
	for _, bad := range []string{"'unclosed", "''", "cat:0", "cat:1Z", "cat:1,", "cat:", "cat\\"} {
		if err := ParseTSVectorInto(&v, bad); err == nil {
			t.Errorf("ParseTSVectorInto(%q) expected error, got nil", bad)
		}
	}
}
