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

// collectPositiveQueryTerms extracts positive matched term hashes (ignoring
// negated right-hand branches of OpAndNot) and phrase sequences from q.
func collectPositiveQueryTerms(q Query, terms map[uint64]struct{}) {
	switch q.Op {
	case OpTerm:
		terms[q.Term] = struct{}{}
	case OpPhrase:
		for _, slot := range q.Phrase {
			for _, h := range slot.Alts {
				terms[h] = struct{}{}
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

func matchedByteRanges(text string, q Query) []tokenByteSpan {
	terms := make(map[uint64]struct{}, 8)
	collectPositiveQueryTerms(q, terms)
	if len(terms) == 0 {
		return nil
	}
	var hits []tokenByteSpan
	scanStringSpans(text, func(sp tokenByteSpan) {
		if _, ok := terms[sp.hash]; ok {
			hits = append(hits, sp)
		}
	})
	return hits
}

// Highlight wraps every token in text that matches a positive term in q with
// opts.OpenTag and opts.CloseTag, preserving original UTF-8 text and casing.
func Highlight(text string, q Query, opts HighlightOptions) string {
	opts = opts.withDefaults()
	hits := matchedByteRanges(text, q)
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
	hits := matchedByteRanges(text, q)
	if len(hits) == 0 {
		return nil
	}
	type window struct {
		start int
		end   int
		hits  []tokenByteSpan
	}
	var windows []window
	for _, h := range hits {
		if len(windows) > 0 {
			last := &windows[len(windows)-1]
			if h.end-last.start <= opts.MaxBytes {
				last.end = max(last.end, min(len(text), h.end+opts.ContextBytes))
				last.hits = append(last.hits, h)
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
			start: winStart,
			end:   winEnd,
			hits:  []tokenByteSpan{h},
		})
	}
	// Rank windows by hit count descending, tie-breaking by earliest byte offset.
	slices.SortStableFunc(windows, func(a, b window) int {
		if len(a.hits) != len(b.hits) {
			if len(a.hits) > len(b.hits) {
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
	if len(windows) > opts.MaxSnippets {
		windows = windows[:opts.MaxSnippets]
	}
	// Present selected snippets in document order.
	slices.SortFunc(windows, func(a, b window) int {
		if a.start < b.start {
			return -1
		}
		if a.start > b.start {
			return 1
		}
		return 0
	})
	out := make([]Snippet, 0, len(windows))
	for _, w := range windows {
		var b strings.Builder
		if w.start > 0 {
			b.WriteString(opts.Ellipsis)
		}
		cursor := w.start
		for _, h := range w.hits {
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
			MatchHits: len(w.hits),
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
