package pgfts

import "testing"

func TestToTSQueryPrecedenceAndModifiers(t *testing.T) {
	cases := []struct {
		cfg  Config
		expr string
		want string
	}{
		{ConfigSimple, "cat & fat", "'cat' & 'fat'"},
		{ConfigSimple, "cat | fat & rat", "'cat' | 'fat' & 'rat'"},
		{ConfigSimple, "(cat | fat) & rat", "('cat' | 'fat') & 'rat'"},
		{ConfigSimple, "!cat & fat", "!'cat' & 'fat'"},
		{ConfigSimple, "!(cat | fat)", "!('cat' | 'fat')"},
		{ConfigSimple, "!!cat", "!!'cat'"},
		{ConfigSimple, "fat <-> cat", "'fat' <-> 'cat'"},
		{ConfigSimple, "fat <2> cat", "'fat' <2> 'cat'"},
		{ConfigSimple, "fat <0> cat", "'fat' <0> 'cat'"},
		{ConfigSimple, "a <-> b <-> c", "'a' <-> 'b' <-> 'c'"},
		{ConfigSimple, "a <-> (b <-> c)", "'a' <-> ('b' <-> 'c')"},
		{ConfigSimple, "!a <-> b & c | d", "!'a' <-> 'b' & 'c' | 'd'"},
		{ConfigSimple, "cat:*", "'cat':*"},
		{ConfigSimple, "cat:A", "'cat':A"},
		{ConfigSimple, "cat:ab*", "'cat':*AB"},
		{ConfigSimple, "cat:*dB", "'cat':*BD"},
		{ConfigEnglish, "the & cats & running", "'cat' & 'run'"},
		{ConfigEnglish, "fat <-> the <-> cat", "'fat' <2> 'cat'"},
		{ConfigEnglish, "a:* & cats", "'a':* & 'cat'"}, // prefix skips stopword removal
		{ConfigEnglish, "the & of", ""},                // all stopwords -> empty query
		{ConfigPortuguese, "indemnizações & contratos & !penal", "'indemniz' & 'contrat' & !'penal'"},
		{ConfigPortuguese, "resolução <-> de <-> contrato", "'resol' <2> 'contrat'"},
		{ConfigPortuguese, "indemniz:* & tribunal:AB", "'indemniz':* & 'tribunal':AB"},
		{ConfigSimple, "", ""},
		{ConfigSimple, "   ", ""},
	}

	var q TSQuery
	var buf []byte
	for _, tc := range cases {
		if err := ToTSQueryInto(&q, tc.cfg, tc.expr); err != nil {
			t.Errorf("ToTSQueryInto(%v, %q) unexpected error: %v", tc.cfg, tc.expr, err)
			continue
		}
		buf = FormatTSQueryAppend(buf[:0], &q)
		if string(buf) != tc.want {
			t.Errorf("ToTSQueryInto(%v, %q) = %q, want %q", tc.cfg, tc.expr, string(buf), tc.want)
		}
	}

	// Syntax errors must be rejected cleanly.
	badExprs := []string{
		"cat dog",
		"& cat",
		"cat &",
		"cat |",
		"!",
		"()",
		"(cat & fat",
		"cat & fat)",
		"'unclosed",
		"''",
		"cat:",
		"cat:Z",
		"cat <->",
		"<-> cat",
		"cat <abc> dog",
		"cat <16385> dog",
		"cat <-1> dog",
		"cat <2",
	}
	for _, bad := range badExprs {
		if err := ToTSQueryInto(&q, ConfigSimple, bad); err == nil {
			t.Errorf("ToTSQueryInto(%q) expected syntax error, got %q", bad, q.String())
		}
	}
}

func TestParseTSQueryLiteral(t *testing.T) {
	var q TSQuery
	// ParseTSQueryInto preserves lexemes verbatim without stemming or stopword removal.
	if err := ParseTSQueryInto(&q, "'running':*A & ('the' <2> 'cats')"); err != nil {
		t.Fatalf("ParseTSQueryInto: %v", err)
	}
	if got := q.String(); got != "'running':*A & 'the' <2> 'cats'" {
		t.Fatalf("ParseTSQueryInto = %q", got)
	}
}

func TestPlainAndPhraseToTSQuery(t *testing.T) {
	var q TSQuery

	PlainToTSQueryInto(&q, ConfigEnglish, "The Fat Rats & Cats!")
	if got := q.String(); got != "'fat' & 'rat' & 'cat'" {
		t.Fatalf("PlainToTSQueryInto(english) = %q", got)
	}

	PlainToTSQueryInto(&q, ConfigPortuguese, "Resolução de contratos de arrendamento!")
	if got := q.String(); got != "'resol' & 'contrat' & 'arrend'" {
		t.Fatalf("PlainToTSQueryInto(portuguese) = %q", got)
	}

	PlainToTSQueryInto(&q, ConfigPortuguese, "de da do que")
	if !q.Empty() {
		t.Fatalf("all-stopword plain query should be empty, got %q", q.String())
	}

	PhraseToTSQueryInto(&q, ConfigEnglish, "the fat and happy cat")
	// fat@2, and@3(stop), happy@4 -> gap 2; cat@5 -> gap 1
	if got := q.String(); got != "'fat' <2> 'happi' <-> 'cat'" {
		t.Fatalf("PhraseToTSQueryInto(english) = %q", got)
	}

	PhraseToTSQueryInto(&q, ConfigPortuguese, "resolução de contrato de arrendamento")
	if got := q.String(); got != "'resol' <2> 'contrat' <2> 'arrend'" {
		t.Fatalf("PhraseToTSQueryInto(portuguese) = %q", got)
	}
}

func TestWebsearchToTSQueryExactPG11Semantics(t *testing.T) {
	cases := []struct {
		cfg  Config
		text string
		want string
	}{
		{ConfigEnglish, `"sad cat" or "fat rat"`, `'sad' <-> 'cat' | 'fat' <-> 'rat'`},
		{ConfigEnglish, `signal -"segmentation fault"`, `'signal' & !('segment' <-> 'fault')`},
		{ConfigEnglish, `supernovae stars -crab`, `'supernova' & 'star' & !'crab'`},
		{ConfigEnglish, `"supernovae stars" -crab`, `'supernova' <-> 'star' & !'crab'`},
		{ConfigEnglish, `"the fat and happy cat"`, `'fat' <2> 'happi' <-> 'cat'`},
		{ConfigEnglish, `cat OR dog AND bird`, `'cat' | 'dog' & 'bird'`}, // 'AND' is an English stopword
		{ConfigSimple, `a b OR c d`, `'a' & 'b' | 'c' & 'd'`},
		{ConfigSimple, `OR cat OR OR dog OR`, `'cat' | 'dog'`},
		{ConfigSimple, `-cat`, `!'cat'`},
		{ConfigSimple, `cat - dog`, `'cat' & 'dog'`},                            // standalone '-' ignored
		{ConfigSimple, `well-known fact`, `'well' <-> 'known' & 'fact'`},        // internal hyphen is NOT negation
		{ConfigEnglish, `cat -the dog`, `'cat' & 'dog'`},                        // negated stopword ignored
		{ConfigEnglish, `"" "the" cat`, `'cat'`},                                // empty / all-stopword phrases ignored
		{ConfigEnglish, `"unclosed phrase cats`, `'unclos' & 'phrase' & 'cat'`}, // unmatched quote -> NO error!
		{ConfigEnglish, `apple "banana cherry`, `'appl' & 'banana' & 'cherri'`},
		{ConfigEnglish, `a & b | !c (d)`, `'b' & 'c' & 'd'`}, // raw tsquery operators ignored safely
		{ConfigPortuguese, `"resolução de contrato" indemnização -penal`, `'resol' <2> 'contrat' & 'indemniz' & !'penal'`},
		{ConfigPortuguese, `"direito civil" OR "código civil" -trabalho`, `'direit' <-> 'civil' | 'codig' <-> 'civil' & !'trabalh'`},
		{ConfigPortuguese, `"arrendamento urbano`, `'arrend' & 'urban'`}, // unmatched quote in Portuguese
		{ConfigPortuguese, `de da do "" -de`, ``},
	}

	var q TSQuery
	for _, tc := range cases {
		WebsearchToTSQueryInto(&q, tc.cfg, tc.text)
		if got := q.String(); got != tc.want {
			t.Errorf("WebsearchToTSQueryInto(%v, %q) = %q, want %q", tc.cfg, tc.text, got, tc.want)
		}
	}
}
