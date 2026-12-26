package tin

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// HighlightOptions configures full-text hit highlighting and snippet
// extraction over raw document text.
type HighlightOptions struct {
	// OpenTag wraps the start of each matched token (default "<mark>").
	OpenTag string
	// CloseTag wraps the end of each matched token (default "</mark>").
	CloseTag string
	// MaxBytes caps the length of each extracted snippet window (default 160).
	MaxBytes int
	// ContextBytes controls leading/trailing context around a match (default 40).
	ContextBytes int
	// MaxSnippets bounds how many snippets ExtractSnippets returns (default 3).
	MaxSnippets int
	// Ellipsis marks truncated snippet boundaries (default "...").
	Ellipsis string
}

func (o HighlightOptions) withDefaults() HighlightOptions {
	if o.OpenTag == "" {
		o.OpenTag = "<mark>"
	}
	if o.CloseTag == "" {
		o.CloseTag = "</mark>"
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = 160
	}
	if o.ContextBytes <= 0 {
		o.ContextBytes = 40
	}
	if o.MaxSnippets <= 0 {
		o.MaxSnippets = 3
	}
	if o.Ellipsis == "" {
		o.Ellipsis = "..."
	}
	return o
}

// Snippet is one highlighted text window extracted from a document.
type Snippet struct {
	Text      string
	StartByte int
	EndByte   int
	MatchHits int
}

type tokenByteSpan struct {
	hash  uint64
	pos   uint32
	start int
	end   int
}

// scanStringSpans mirrors scanString's exact folding and tokenization rules
// while recording each token's original UTF-8 byte range [start, end) in text.
func scanStringSpans(text string, emit func(span tokenByteSpan)) {
	var h uint64 = fnvOffset
	var pos uint32
	inWord := false
	wordStart := 0
	wordEnd := 0
	flush := func() {
		if !inWord {
			return
		}
		emit(tokenByteSpan{hash: h, pos: pos, start: wordStart, end: wordEnd})
		pos++
		inWord = false
		h = fnvOffset
	}
	i, n := 0, len(text)
	for i < n {
		c := text[i]
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRuneInString(text[i:])
			if r < 256 && latinFold[byte(r)] != 0 {
				if !inWord {
					h = fnvOffset
					inWord = true
					wordStart = i
				}
				h = mix(h, latinFold[byte(r)])
				wordEnd = i + size
			} else if r == utf8.RuneError && size <= 1 {
				flush()
			} else {
				l := unicode.ToLower(r)
				if unicode.IsLetter(l) || unicode.IsDigit(l) {
					var enc [utf8.UTFMax]byte
					en := utf8.EncodeRune(enc[:], l)
					if !inWord {
						h = fnvOffset
						inWord = true
						wordStart = i
					}
					for _, b := range enc[:en] {
						h = mix(h, b)
					}
					wordEnd = i + size
				} else {
					flush()
				}
			}
			i += size
			continue
		}
		b := scanTab[c]
		if b == 0 {
			flush()
			i++
			continue
		}
		if !inWord {
			h = fnvOffset
			inWord = true
			wordStart = i
		}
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
			wordEnd = i
		}
	}
	flush()
}

// highlightTermSet avoids allocating a map for typical queries (<= 8 positive
// terms stay inline on the stack).
type highlightTermSet struct {
	inline [8]uint64
	n      int
	m      map[uint64]struct{}
}

func (s *highlightTermSet) add(h uint64) {
	if s.m != nil {
		s.m[h] = struct{}{}
		return
	}
	for i := 0; i < s.n; i++ {
		if s.inline[i] == h {
			return
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = h
		s.n++
		return
	}
	m := make(map[uint64]struct{}, len(s.inline)+4)
	for i := 0; i < s.n; i++ {
		m[s.inline[i]] = struct{}{}
	}
	m[h] = struct{}{}
	s.m = m
	s.n++
}

func (s *highlightTermSet) has(h uint64) bool {
	if s.m != nil {
		_, ok := s.m[h]
		return ok
	}
	for i := 0; i < s.n; i++ {
		if s.inline[i] == h {
			return true
		}
	}
	return false
}

// collectPositiveQueryTerms extracts positive matched term hashes (ignoring
// negated right-hand branches of OpAndNot) and phrase sequences from q.
func collectPositiveQueryTerms(q Query, terms *highlightTermSet) {
	switch q.Op {
	case OpTerm:
		terms.add(q.Term)
	case OpPhrase:
		for _, slot := range q.Phrase {
			for _, h := range slot.Alts {
				terms.add(h)
			}
		}
	case OpAndNot:
		if len(q.Kids) > 0 {
			collectPositiveQueryTerms(q.Kids[0], terms)
		}
	default:
		for _, kid := range q.Kids {
			collectPositiveQueryTerms(kid, terms)
		}
	}
}

func matchedByteRanges(text string, q Query, dst []tokenByteSpan) []tokenByteSpan {
	var terms highlightTermSet
	collectPositiveQueryTerms(q, &terms)
	if terms.n == 0 {
		return dst
	}
	hits := dst
	scanStringSpans(text, func(sp tokenByteSpan) {
		if terms.has(sp.hash) {
			hits = append(hits, sp)
		}
	})
	return hits
}

// Highlight wraps every token in text that matches a positive term in q with
// opts.OpenTag and opts.CloseTag, preserving original UTF-8 text and casing.
func Highlight(text string, q Query, opts HighlightOptions) string {
	opts = opts.withDefaults()
	var stackHits [64]tokenByteSpan
	hits := matchedByteRanges(text, q, stackHits[:0])
	if len(hits) == 0 {
		return text
	}
	var b strings.Builder
	b.Grow(len(text) + len(hits)*(len(opts.OpenTag)+len(opts.CloseTag)))
	cursor := 0
	for _, h := range hits {
		if h.start < cursor {
			continue
		}
		b.WriteString(text[cursor:h.start])
		b.WriteString(opts.OpenTag)
		b.WriteString(text[h.start:h.end])
		b.WriteString(opts.CloseTag)
		cursor = h.end
	}
	b.WriteString(text[cursor:])
	return b.String()
}

// ExtractSnippets returns up to opts.MaxSnippets high-density highlighted
// context windows around matched query terms, snapped to valid UTF-8 rune
// boundaries.
func ExtractSnippets(text string, q Query, opts HighlightOptions) []Snippet {
	opts = opts.withDefaults()
	var stackHits [64]tokenByteSpan
	hits := matchedByteRanges(text, q, stackHits[:0])
	if len(hits) == 0 {
		return nil
	}
	type window struct {
		start    int
		end      int
		hitStart int
		hitEnd   int
	}
	var stackWins [16]window
	windows := stackWins[:0]
	for hi, h := range hits {
		if len(windows) > 0 {
			last := &windows[len(windows)-1]
			if h.end-last.start <= opts.MaxBytes {
				last.end = max(last.end, min(len(text), h.end+opts.ContextBytes))
				last.hitEnd = hi + 1
				continue
			}
		}
		winStart := snapUTF8Start(text, max(0, h.start-opts.ContextBytes))
		winEnd := snapUTF8End(text, min(len(text), max(h.end+opts.ContextBytes, winStart+opts.MaxBytes)))
		if winEnd-winStart > opts.MaxBytes {
			winEnd = snapUTF8End(text, min(len(text), winStart+opts.MaxBytes))
			if winEnd < h.end {
				winEnd = h.end
			}
		}
		windows = append(windows, window{
			start:    winStart,
			end:      winEnd,
			hitStart: hi,
			hitEnd:   hi + 1,
		})
	}
	// Rank windows by hit count descending only when truncation is needed;
	// otherwise all windows survive and are sorted by document order below.
	if len(windows) > opts.MaxSnippets {
		slices.SortStableFunc(windows, func(a, b window) int {
			na := a.hitEnd - a.hitStart
			nb := b.hitEnd - b.hitStart
			if na != nb {
				if na > nb {
					return -1
				}
				return 1
			}
			if a.start < b.start {
				return -1
			}
			if a.start > b.start {
				return 1
			}
			return 0
		})
		windows = windows[:opts.MaxSnippets]
	}
	// Present selected snippets in document order.
	if len(windows) > 1 {
		slices.SortFunc(windows, func(a, b window) int {
			if a.start < b.start {
				return -1
			}
			if a.start > b.start {
				return 1
			}
			return 0
		})
	}
	tagBytes := len(opts.OpenTag) + len(opts.CloseTag)
	out := make([]Snippet, 0, len(windows))
	for _, w := range windows {
		nHits := w.hitEnd - w.hitStart
		var b strings.Builder
		b.Grow((w.end - w.start) + nHits*tagBytes + 2*len(opts.Ellipsis))
		if w.start > 0 {
			b.WriteString(opts.Ellipsis)
		}
		cursor := w.start
		for _, h := range hits[w.hitStart:w.hitEnd] {
			if h.start < cursor || h.end > w.end {
				continue
			}
			b.WriteString(text[cursor:h.start])
			b.WriteString(opts.OpenTag)
			b.WriteString(text[h.start:h.end])
			b.WriteString(opts.CloseTag)
			cursor = h.end
		}
		b.WriteString(text[cursor:w.end])
		if w.end < len(text) {
			b.WriteString(opts.Ellipsis)
		}
		out = append(out, Snippet{
			Text:      b.String(),
			StartByte: w.start,
			EndByte:   w.end,
			MatchHits: nHits,
		})
	}
	return out
}

func snapUTF8Start(s string, pos int) int {
	if pos <= 0 {
		return 0
	}
	if pos >= len(s) {
		return len(s)
	}
	for pos < len(s) && !utf8.RuneStart(s[pos]) {
		pos++
	}
	return pos
}

func snapUTF8End(s string, pos int) int {
	if pos <= 0 {
		return 0
	}
	if pos >= len(s) {
		return len(s)
	}
	for pos > 0 && !utf8.RuneStart(s[pos]) {
		pos--
	}
	return pos
}
