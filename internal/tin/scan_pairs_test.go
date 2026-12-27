package tin

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// TestScanPairsAgreesWithScanString locks scanPairsBytes to scanString over
// ASCII, folding, punctuation, digits, Latin-1, CJK, emoji, and malformed
// input. The specialized scanner must agree with the token stream used
// for indexing.
func TestScanPairsAgreesWithScanString(t *testing.T) {
	corpus := []string{
		"",
		"   ",
		"...,,,",
		"hello world",
		"Hello WORLD MiXeD",
		"a b c d e f g",
		"well-known co-op re-entry",
		"price $19.99 (sale!) 100%",
		"under_score trailing- 123 45abc abc45",
		"caf\u00e9 na\u00efve r\u00e9sum\u00e9 \u00c5ngstr\u00f6m",
		"\u00df \u00e6 \u0153 \u00f1",
		"\u4e2d\u6587\u6d4b\u8bd5 \u65e5\u672c\u8a9e \ud55c\uad6d\uc5b4",
		"emoji \U0001F600 test \U0001F50D query",
		"mixed caf\u00e9 \u4e2d\u6587 hello123",
		"\xff\xfe invalid \x80 bytes",
		"tab\tseparated\nnewline\rcarriage",
		strings.Repeat("ab ", 500),
		strings.Repeat("\u00e9", 100),
	}
	for _, text := range corpus {
		var want []tokPos
		scanString(text, func(h uint64, p uint32) {
			want = append(want, tokPos{hash: h, pos: p})
		})
		got := scanPairsBytes([]byte(text), nil)
		if len(got) != len(want) {
			t.Fatalf("text %q: pairs %d, want %d", text, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("text %q pair %d: got %+v, want %+v", text, i, got[i], want[i])
			}
		}
		// Warmed reuse must append onto the same backing without drift.
		reused := scanPairsBytes([]byte(text), got[:0])
		if len(reused) != len(want) {
			t.Fatalf("text %q: reused pairs %d, want %d", text, len(reused), len(want))
		}
		for i := range want {
			if reused[i] != want[i] {
				t.Fatalf("text %q reused pair %d: got %+v, want %+v", text, i, reused[i], want[i])
			}
		}
	}
}

// Keep an independent string implementation for the byte scanner parity
// tests, including their checks of the exact early-exit point.
func scanPairs(text string, out []tokPos) []tokPos {
	s := pairScanner{out: out, h: fnvOffset}
	i, n := 0, len(text)
	for i < n {
		c := text[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(text[i:])
			s.feed(r, size)
			i += size
			continue
		}
		b := scanTab[c]
		if b == 0 {
			s.flush()
			i++
			continue
		}
		// ASCII word run: peel the first byte, hoist inWord, and flush
		// directly on an ASCII separator to avoid bouncing through the
		// outer loop.
		if !s.inWord {
			s.h = fnvOffset
			s.inWord = true
		}
		h := mix(s.h, b)
		i++
		for i < n {
			c := text[i]
			if c >= utf8.RuneSelf {
				s.h = h
				goto nextStrOuter
			}
			b := scanTab[c]
			if b == 0 {
				s.out = append(s.out, tokPos{hash: h, pos: s.pos})
				s.pos++
				s.inWord = false
				s.h = fnvOffset
				i++
				goto nextStrOuter
			}
			h = mix(h, b)
			i++
		}
		s.h = h
	nextStrOuter:
	}
	s.flush()
	return s.out
}

func scanPairsUntil(text string, out []tokPos, q Query, needed []uint64, found []tokPos) ([]tokPos, []tokPos, bool, bool) {
	s := pairScanner{out: out, h: fnvOffset}
	i, n, base := 0, len(text), len(out)
	for i < n {
		if len(s.out) > base {
			base = len(s.out)
			h := s.out[base-1].hash
			member := len(needed) == 1 && needed[0] == h
			if !member {
				for _, t := range needed {
					if t == h {
						member = true
						break
					}
				}
			}
			if member {
				dup := false
				for _, tp := range found {
					if tp.hash == h {
						dup = true
						break
					}
				}
				if !dup {
					found = append(found, tokPos{hash: h})
					if d, v := decideUnsorted(q, found); d {
						return s.out, found, true, v
					}
				}
			}
		}
		c := text[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(text[i:])
			s.feed(r, size)
			i += size
			continue
		}
		if b := scanTab[c]; b == 0 {
			s.flush()
			i++
			continue
		}
		if !s.inWord {
			s.h = fnvOffset
			s.inWord = true
		}
		h := s.h
		for i < n {
			c := text[i]
			if c >= utf8.RuneSelf {
				break
			}
			b := scanTab[c]
			if b == 0 {
				break
			}
			h = mix(h, b)
			i++
		}
		s.h = h
	}
	s.flush()
	if len(s.out) > base {
		h := s.out[len(s.out)-1].hash
		member := len(needed) == 1 && needed[0] == h
		if !member {
			for _, t := range needed {
				if t == h {
					member = true
					break
				}
			}
		}
		if member {
			dup := false
			for _, tp := range found {
				if tp.hash == h {
					dup = true
					break
				}
			}
			if !dup {
				found = append(found, tokPos{hash: h})
				if d, v := decideUnsorted(q, found); d {
					return s.out, found, true, v
				}
			}
		}
	}
	return s.out, found, false, false
}
