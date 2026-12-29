package sqlfunc

import (
	"strings"
	"testing"
)

func TestPikeNarrowReplacementAfterWide(t *testing.T) {
	wide, err := compilePGRegex("(a)(b)(c)", "", false)
	if err != nil {
		t.Fatal(err)
	}
	var s pikeScratch
	for _, flags := range []string{"", "g"} {
		narrow, err := compilePGRegex("(a)", flags, false)
		if err != nil {
			t.Fatal(err)
		}
		if !wide.FindSubmatch([]byte("abc"), 0, &s, true) {
			t.Fatal("missing captures")
		}
		got, err := narrow.AppendReplacePG(nil, []byte("abc"), []byte(`\1-\3`), &s)
		if err != nil || string(got) != "a-bc" {
			t.Fatalf("stale capture %q %v", got, err)
		}
	}
}

func BenchmarkPikeArena(b *testing.B) {
	re, err := compilePGRegex("([a-z]+)([0-9]+)", "", false)
	if err != nil {
		b.Fatal(err)
	}
	src := []byte("item1234")
	for _, name := range []string{"cold", "warm"} {
		b.Run(name, func(b *testing.B) {
			var s pikeScratch
			b.ReportAllocs()
			for b.Loop() {
				if name == "cold" {
					s = pikeScratch{}
				}
				if !re.FindSubmatch(src, 0, &s, true) {
					b.Fatal("no match")
				}
			}
		})
	}
}

func TestPikeFrameRelease(t *testing.T) {
	var s EvalScratch
	narrow, err := compilePGRegex("(a)(b)", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.runRegex(narrow, TextValue([]byte("ab")), nil, false); err != nil {
		t.Fatal(err)
	}
	s.ReleaseFrame()
	if s.regexMaxCap == 0 {
		t.Fatal("discarded ordinary scratch")
	}

	wide, err := compilePGRegex(strings.Repeat("(a)", 10), "", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.runRegex(wide, TextValue([]byte(strings.Repeat("a", 10))), nil, false); err != nil {
		t.Fatal(err)
	}
	s.ReleaseFrame()
	if s.regexMaxCap != 0 || s.regex.BestCap() != nil {
		t.Fatal("retained large regex frame")
	}
}
