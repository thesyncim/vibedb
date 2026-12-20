package sqlfunc

import "testing"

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
		if !wide.findSubmatch([]byte("abc"), 0, &s, true) {
			t.Fatal("missing captures")
		}
		got, err := narrow.appendReplacePG(nil, []byte("abc"), []byte(`\1-\3`), &s)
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
				if !re.findSubmatch(src, 0, &s, true) {
					b.Fatal("no match")
				}
			}
		})
	}
}

func TestPikeGenerationWrapClearsWideProgram(t *testing.T) {
	var s pikeScratch
	s.ensure(128, 12)
	s.visited[127] = 1
	s.ensure(3, 2)
	s.gen = ^uint32(0)
	if s.nextGen() != 1 || s.visited[127] != 0 {
		t.Fatal("old generation survived wrap")
	}
}

func TestPikeFrameRelease(t *testing.T) {
	var s EvalScratch
	s.regex.ensure(12, 4)
	s.ReleaseFrame()
	if len(s.regex.caps) == 0 {
		t.Fatal("discarded ordinary scratch")
	}
	s.regex.ensure(256, 32)
	s.ReleaseFrame()
	if s.regex.caps != nil || s.regex.bestCap != nil || s.regex.visited != nil || s.regex.dfs != nil {
		t.Fatal("retained large regex frame")
	}
}
