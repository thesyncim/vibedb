package pgfts

import (
	"bytes"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/tin"
)

// ParseHeadlineOptions parses a PostgreSQL ts_headline option string such as
// "StartSel=<mark>, StopSel=</mark>, MaxWords=35, MinWords=15, MaxFragments=2, FragmentDelimiter= ... ".
func ParseHeadlineOptions(optStr string) (HeadlineOptions, error) {
	opts := DefaultHeadlineOptions()
	s := trimASCIIWS(optStr)
	if len(s) == 0 {
		return opts, nil
	}

	// Split on commas outside quotes.
	i, n := 0, len(s)
	for i < n {
		for i < n && (isASCIIWS(s[i]) || s[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		eq := -1
		for j := i; j < n && s[j] != ','; j++ {
			if s[j] == '=' {
				eq = j
				break
			}
		}
		if eq < 0 {
			return opts, fmt.Errorf("pgfts: malformed headline option at byte %d", i)
		}
		key := trimASCIIWS(s[i:eq])
		valStart := eq + 1
		// Consume value (supporting quoted values that may contain commas/spaces).
		for valStart < n && isASCIIWS(s[valStart]) {
			valStart++
		}
		var val string
		if valStart < n && (s[valStart] == '"' || s[valStart] == '\'') {
			qch := s[valStart]
			valStart++
			valEnd := valStart
			for valEnd < n && s[valEnd] != qch {
				valEnd++
			}
			if valEnd >= n {
				return opts, fmt.Errorf("pgfts: unclosed quote in headline option %q", key)
			}
			val = s[valStart:valEnd]
			i = valEnd + 1
			for i < n && s[i] != ',' {
				i++
			}
		} else {
			valEnd := valStart
			for valEnd < n && s[valEnd] != ',' {
				valEnd++
			}
			val = trimASCIIWS(s[valStart:valEnd])
			i = valEnd
		}

		switch {
		case eqFoldASCII(key, "StartSel"):
			opts.StartSel = val
		case eqFoldASCII(key, "StopSel"):
			opts.StopSel = val
		case eqFoldASCII(key, "FragmentDelimiter"):
			opts.FragmentDelimiter = val
		case eqFoldASCII(key, "MaxWords"):
			v, err := strconv.Atoi(val)
			if err != nil || v <= 0 {
				return opts, fmt.Errorf("pgfts: invalid MaxWords %q", val)
			}
			opts.MaxWords = v
		case eqFoldASCII(key, "MinWords"):
			v, err := strconv.Atoi(val)
			if err != nil || v <= 0 {
				return opts, fmt.Errorf("pgfts: invalid MinWords %q", val)
			}
			opts.MinWords = v
		case eqFoldASCII(key, "ShortWord"):
			v, err := strconv.Atoi(val)
			if err != nil || v < 0 {
				return opts, fmt.Errorf("pgfts: invalid ShortWord %q", val)
			}
			opts.ShortWord = v
		case eqFoldASCII(key, "MaxFragments"):
			v, err := strconv.Atoi(val)
			if err != nil || v < 0 {
				return opts, fmt.Errorf("pgfts: invalid MaxFragments %q", val)
			}
			opts.MaxFragments = v
		case eqFoldASCII(key, "HighlightAll"):
			b, err := parsePGBool(val)
			if err != nil {
				return opts, fmt.Errorf("pgfts: invalid HighlightAll %q", val)
			}
			opts.HighlightAll = b
		default:
			return opts, fmt.Errorf("pgfts: unknown headline option %q", key)
		}
	}
	return opts, nil
}

func parsePGBool(s string) (bool, error) {
	switch strings.ToLower(trimASCIIWS(s)) {
	case "true", "t", "yes", "y", "on", "1":
		return true, nil
	case "false", "f", "no", "n", "off", "0":
		return false, nil
	default:
		return false, fmt.Errorf("not a boolean")
	}
}

func normalizeHeadlineOptions(opts HeadlineOptions) HeadlineOptions {
	def := DefaultHeadlineOptions()
	if opts.StartSel == "" {
		opts.StartSel = def.StartSel
	}
	if opts.StopSel == "" {
		opts.StopSel = def.StopSel
	}
	if opts.MaxWords <= 0 {
		opts.MaxWords = def.MaxWords
	}
	if opts.MinWords <= 0 {
		opts.MinWords = def.MinWords
	}
	if opts.MinWords > opts.MaxWords {
		opts.MinWords = opts.MaxWords
	}
	if opts.ShortWord < 0 {
		opts.ShortWord = def.ShortWord
	}
	if opts.FragmentDelimiter == "" {
		opts.FragmentDelimiter = def.FragmentDelimiter
	}
	return opts
}

// hlWord records one word span in doc during HeadlineAppend.
type hlWord struct {
	byteStart int
	byteEnd   int
	runeLen   int
	pos       uint32 // 1-based token position
	leafMask  uint64 // bitmask of matched positive query leaves (0 if unmatched)
	matched   bool
}

type hlSpan struct {
	startIdx int // inclusive index in words
	endIdx   int // inclusive index in words
	distinct int
	matches  int
}

// HeadlineAppend implements PostgreSQL ts_headline, selecting the best matching
// window (or up to opts.MaxFragments non-overlapping fragments joined by
// opts.FragmentDelimiter) from doc and wrapping matched terms with
// opts.StartSel / opts.StopSel.
func HeadlineAppend(dst []byte, cfg Config, doc string, q *TSQuery, opts HeadlineOptions) []byte {
	if len(doc) == 0 {
		return dst
	}
	opts = normalizeHeadlineOptions(opts)

	// Collect positive query lexemes for matching.
	var qLeaves [64]int32
	nLeaves := 0
	hasPhrase := false
	if q != nil && !q.Empty() {
		nLeaves, hasPhrase = collectHeadlineLeaves(q, q.Root, qLeaves[:], 0)
	}

	// Scan doc into word tokens preserving exact UTF-8 byte offsets.
	var wordsBuf [64]hlWord
	words := scanHeadlineWords(cfg, doc, q, qLeaves[:nLeaves], wordsBuf[:0])
	if len(words) == 0 {
		return append(dst, doc...)
	}

	// If query contains phrase operators, refine matched flags so phrase-only
	// queries highlight occurrences that participate in matching phrases (falling
	// back to lexical matches if the query didn't match as a phrase).
	if hasPhrase && q != nil && !q.Empty() {
		refineHeadlinePhraseMatches(q, qLeaves[:nLeaves], words)
	}

	// Mode 1: HighlightAll emits the complete document with matches wrapped.
	if opts.HighlightAll {
		return renderHeadlineRange(dst, doc, words, 0, len(words)-1, true, opts)
	}

	// Count total matched words.
	totalMatched := 0
	for i := range words {
		if words[i].matched {
			totalMatched++
		}
	}

	// No matches: per PostgreSQL ts_headline, return the leading MinWords words.
	if totalMatched == 0 {
		end := opts.MinWords - 1
		if end >= len(words) {
			end = len(words) - 1
		}
		return renderHeadlineRange(dst, doc, words, 0, end, false, opts)
	}

	// Mode 2: Single best headline window (MaxFragments == 0).
	if opts.MaxFragments == 0 {
		span := selectBestHeadlineSpan(words, opts, 0, len(words)-1)
		return renderHeadlineRange(dst, doc, words, span.startIdx, span.endIdx, false, opts)
	}

	// Mode 3: Multi-fragment cover selection (MaxFragments > 0).
	var fragsBuf [16]hlSpan
	frags := selectHeadlineFragments(words, opts, fragsBuf[:0])
	for i, fr := range frags {
		if i > 0 {
			dst = append(dst, opts.FragmentDelimiter...)
		}
		dst = renderHeadlineRange(dst, doc, words, fr.startIdx, fr.endIdx, false, opts)
	}
	return dst
}

func collectHeadlineLeaves(q *TSQuery, idx int32, dst []int32, n int) (int, bool) {
	node := q.Nodes[idx]
	switch node.Op {
	case OpLexeme:
		if n < len(dst) {
			dst[n] = idx
			n++
		}
		return n, false
	case OpNot:
		return n, false
	case OpAnd, OpOr:
		n, pL := collectHeadlineLeaves(q, node.Left, dst, n)
		n, pR := collectHeadlineLeaves(q, node.Right, dst, n)
		return n, pL || pR
	case OpPhrase:
		n, _ = collectHeadlineLeaves(q, node.Left, dst, n)
		n, _ = collectHeadlineLeaves(q, node.Right, dst, n)
		return n, true
	default:
		return n, false
	}
}

func scanHeadlineWords(cfg Config, doc string, q *TSQuery, leafNodes []int32, words []hlWord) []hlWord {
	var foldedBuf [128]byte
	var pToksBuf [8]tin.PortToken
	var pArenaBuf [128]byte
	pToks := pToksBuf[:0]
	pArena := pArenaBuf[:0]
	var pos uint32

	i, n := 0, len(doc)
	for i < n {
		// Advance past non-word characters.
		wordStart := -1
		folded := foldedBuf[:0]
		runeLen := 0

		for i < n {
			c := doc[i]
			if c < utf8.RuneSelf {
				if b := scanTab[c]; b != 0 {
					if wordStart < 0 {
						wordStart = i
					}
					folded = append(folded, b)
					runeLen++
					i++
					continue
				}
				if wordStart >= 0 {
					break
				}
				i++
				continue
			}
			r, size := utf8.DecodeRuneInString(doc[i:])
			if isCombiningMark(r) {
				if wordStart >= 0 {
					i += size
					continue
				}
				i += size
				continue
			}
			if f := foldRune(r); f != 0 {
				if wordStart < 0 {
					wordStart = i
				}
				folded = append(folded, f)
				runeLen++
				i += size
				continue
			}
			if r == utf8.RuneError && size <= 1 {
				if wordStart >= 0 {
					break
				}
				i += size
				continue
			}
			l := unicode.ToLower(r)
			if unicode.IsLetter(l) || unicode.IsDigit(l) {
				if wordStart < 0 {
					wordStart = i
				}
				var enc [utf8.UTFMax]byte
				en := utf8.EncodeRune(enc[:], l)
				folded = append(folded, enc[:en]...)
				runeLen++
				i += size
				continue
			}
			if wordStart >= 0 {
				break
			}
			i += size
		}

		if wordStart < 0 {
			break
		}
		wordEnd := i
		pos++

		var leafMask uint64
		matched := false
		if len(leafNodes) > 0 && len(folded) > 0 {
			isStop := IsStopword(cfg, folded)
			// Compute stem (for prefix matches, stopwords may still match 'a':*).
			var stem []byte
			switch cfg {
			case ConfigPortuguese:
				pToks, pArena = (tin.PortugueseAnalyzer{RemoveStopwords: false}).TokenizeBytesInto(folded, pToks, pArena)
				if len(pToks) > 0 {
					pt := pToks[0]
					stem = pArena[pt.ArenaOff : pt.ArenaOff+pt.ArenaLen]
				} else {
					stem = folded
				}
			case ConfigEnglish:
				var tmp [128]byte
				s := append(tmp[:0], folded...)
				stem = stemEnglishInPlace(s)
			default:
				stem = folded
			}

			for li, nodeIdx := range leafNodes {
				qn := q.Nodes[nodeIdx]
				if isStop && !qn.Prefix {
					continue
				}
				qLex := q.Arena[qn.LexOff : qn.LexOff+qn.LexLen]
				var hit bool
				if qn.Prefix {
					hit = bytes.HasPrefix(stem, qLex)
				} else {
					hit = bytes.Equal(stem, qLex)
				}
				if hit {
					matched = true
					if li < 64 {
						leafMask |= uint64(1) << uint(li)
					}
				}
			}
		}

		words = append(words, hlWord{
			byteStart: wordStart,
			byteEnd:   wordEnd,
			runeLen:   runeLen,
			pos:       pos,
			leafMask:  leafMask,
			matched:   matched,
		})
	}
	return words
}

// refineHeadlinePhraseMatches keeps lexical matches active while preferring
// exact phrase occurrences when the query root is an OpPhrase.
func refineHeadlinePhraseMatches(q *TSQuery, qLeaves []int32, words []hlWord) {
	if q.Nodes[q.Root].Op != OpPhrase {
		return
	}
	// Check if any exact phrase sequence occurs; if so, highlight only the words
	// participating in actual phrase hits.
	var inPhraseBuf [64]bool
	inPhrase := inPhraseBuf[:0]
	if len(words) <= len(inPhraseBuf) {
		inPhrase = inPhraseBuf[:len(words)]
	} else {
		inPhrase = make([]bool, len(words))
	}
	anyPhrase := false

	for wi := range words {
		if markHeadlinePhrase(q, qLeaves, words, q.Root, wi) {
			anyPhrase = true
			applyHeadlinePhraseMark(q, qLeaves, words, inPhrase, q.Root, wi)
		}
	}
	if anyPhrase {
		for i := range words {
			words[i].matched = inPhrase[i]
		}
	}
}

func headlineLeafBit(qLeaves []int32, idx int32) uint64 {
	for i, leaf := range qLeaves {
		if leaf == idx {
			return uint64(1) << uint(i)
		}
	}
	return 0
}

func markHeadlinePhrase(q *TSQuery, qLeaves []int32, words []hlWord, idx int32, endWordIdx int) bool {
	if endWordIdx < 0 || endWordIdx >= len(words) {
		return false
	}
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		bit := headlineLeafBit(qLeaves, idx)
		return bit != 0 && (words[endWordIdx].leafMask&bit) != 0
	case OpNot:
		return !markHeadlinePhrase(q, qLeaves, words, n.Left, endWordIdx)
	case OpAnd:
		return markHeadlinePhrase(q, qLeaves, words, n.Left, endWordIdx) &&
			markHeadlinePhrase(q, qLeaves, words, n.Right, endWordIdx)
	case OpOr:
		return markHeadlinePhrase(q, qLeaves, words, n.Left, endWordIdx) ||
			markHeadlinePhrase(q, qLeaves, words, n.Right, endWordIdx)
	case OpPhrase:
		wR, _ := phraseNodeWidth(q, n.Right)
		leftIdx := endWordIdx - int(n.Dist) - int(wR)
		return markHeadlinePhrase(q, qLeaves, words, n.Right, endWordIdx) &&
			markHeadlinePhrase(q, qLeaves, words, n.Left, leftIdx)
	default:
		return false
	}
}

func applyHeadlinePhraseMark(q *TSQuery, qLeaves []int32, words []hlWord, inPhrase []bool, idx int32, endWordIdx int) {
	if endWordIdx < 0 || endWordIdx >= len(words) {
		return
	}
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		bit := headlineLeafBit(qLeaves, idx)
		if bit != 0 && (words[endWordIdx].leafMask&bit) != 0 {
			inPhrase[endWordIdx] = true
		}
	case OpPhrase:
		wR, _ := phraseNodeWidth(q, n.Right)
		applyHeadlinePhraseMark(q, qLeaves, words, inPhrase, n.Right, endWordIdx)
		applyHeadlinePhraseMark(q, qLeaves, words, inPhrase, n.Left, endWordIdx-int(n.Dist)-int(wR))
	case OpAnd, OpOr:
		if markHeadlinePhrase(q, qLeaves, words, n.Left, endWordIdx) {
			applyHeadlinePhraseMark(q, qLeaves, words, inPhrase, n.Left, endWordIdx)
		}
		if markHeadlinePhrase(q, qLeaves, words, n.Right, endWordIdx) {
			applyHeadlinePhraseMark(q, qLeaves, words, inPhrase, n.Right, endWordIdx)
		}
	}
}

func popcount64(x uint64) int {
	return bits.OnesCount64(x)
}

func selectBestHeadlineSpan(words []hlWord, opts HeadlineOptions, loBound, hiBound int) hlSpan {
	best := hlSpan{startIdx: loBound, endIdx: loBound}
	bestFound := false

	maxW := opts.MaxWords
	for s := loBound; s <= hiBound; s++ {
		if !words[s].matched {
			continue
		}
		limit := s + maxW - 1
		if limit > hiBound {
			limit = hiBound
		}
		var mask uint64
		matches := 0
		lastMatch := s
		for e := s; e <= limit; e++ {
			if words[e].matched {
				mask |= words[e].leafMask
				matches++
				lastMatch = e
			}
		}
		dist := popcount64(mask)
		if dist == 0 {
			dist = 1
		}
		cand := hlSpan{
			startIdx: s,
			endIdx:   lastMatch,
			distinct: dist,
			matches:  matches,
		}
		if !bestFound || betterSpan(cand, best) {
			best = cand
			bestFound = true
		}
	}

	if !bestFound {
		end := loBound + opts.MinWords - 1
		if end > hiBound {
			end = hiBound
		}
		return hlSpan{startIdx: loBound, endIdx: end}
	}

	// Expand [best.startIdx, best.endIdx] symmetrically with context up to
	// MinWords (and gently toward MaxWords) within [loBound, hiBound].
	return expandHeadlineSpan(words, best, opts, loBound, hiBound)
}

func betterSpan(a, b hlSpan) bool {
	if a.distinct != b.distinct {
		return a.distinct > b.distinct
	}
	if a.matches != b.matches {
		return a.matches > b.matches
	}
	lenA := a.endIdx - a.startIdx
	lenB := b.endIdx - b.startIdx
	if lenA != lenB {
		return lenA < lenB
	}
	return a.startIdx < b.startIdx
}

func expandHeadlineSpan(words []hlWord, span hlSpan, opts HeadlineOptions, loBound, hiBound int) hlSpan {
	target := opts.MinWords
	if span.endIdx-span.startIdx+1 > target {
		target = span.endIdx - span.startIdx + 1
	}
	if target > opts.MaxWords {
		target = opts.MaxWords
	}

	// Expand evenly left and right until reaching target words (or bounds).
	for span.endIdx-span.startIdx+1 < target {
		progressed := false
		if span.startIdx > loBound && span.endIdx-span.startIdx+1 < target {
			span.startIdx--
			progressed = true
		}
		if span.endIdx < hiBound && span.endIdx-span.startIdx+1 < target {
			span.endIdx++
			progressed = true
		}
		if !progressed {
			break
		}
	}

	// Trim leading/trailing non-matched short words (<= ShortWord) when window
	// exceeds MinWords (PostgreSQL prsd_headline short-word trim rule).
	for span.endIdx-span.startIdx+1 > opts.MinWords &&
		!words[span.startIdx].matched &&
		words[span.startIdx].runeLen <= opts.ShortWord {
		span.startIdx++
	}
	for span.endIdx-span.startIdx+1 > opts.MinWords &&
		!words[span.endIdx].matched &&
		words[span.endIdx].runeLen <= opts.ShortWord {
		span.endIdx--
	}

	return span
}

func selectHeadlineFragments(words []hlWord, opts HeadlineOptions, selected []hlSpan) []hlSpan {
	maxFrags := opts.MaxFragments
	n := len(words)
	var usedBuf [64]bool
	var used []bool
	if n <= len(usedBuf) {
		used = usedBuf[:n]
	} else {
		used = make([]bool, n)
	}
	if maxFrags > cap(selected) {
		selected = make([]hlSpan, 0, maxFrags)
	} else {
		selected = selected[:0]
	}

	for len(selected) < maxFrags {
		var best hlSpan
		bestFound := false

		// Find highest-scoring non-overlapping window across unused segments.
		for s := 0; s < n; s++ {
			if used[s] || !words[s].matched {
				continue
			}
			limit := s + opts.MaxWords - 1
			if limit >= n {
				limit = n - 1
			}
			var mask uint64
			matches := 0
			lastMatch := s
			for e := s; e <= limit && !used[e]; e++ {
				if words[e].matched {
					mask |= words[e].leafMask
					matches++
					lastMatch = e
				}
			}
			dist := popcount64(mask)
			if dist == 0 {
				dist = 1
			}
			cand := hlSpan{
				startIdx: s,
				endIdx:   lastMatch,
				distinct: dist,
				matches:  matches,
			}
			if !bestFound || betterSpan(cand, best) {
				best = cand
				bestFound = true
			}
		}
		if !bestFound {
			break
		}

		// Determine free bounds around best without overlapping selected fragments.
		loBound := best.startIdx
		for loBound > 0 && !used[loBound-1] {
			loBound--
		}
		hiBound := best.endIdx
		for hiBound+1 < n && !used[hiBound+1] {
			hiBound++
		}
		best = expandHeadlineSpan(words, best, opts, loBound, hiBound)
		for k := best.startIdx; k <= best.endIdx; k++ {
			used[k] = true
		}
		selected = append(selected, best)
	}

	// Sort selected fragments in document order.
	for i := 1; i < len(selected); i++ {
		key := selected[i]
		j := i - 1
		for j >= 0 && selected[j].startIdx > key.startIdx {
			selected[j+1] = selected[j]
			j--
		}
		selected[j+1] = key
	}
	return selected
}

func renderHeadlineRange(dst []byte, doc string, words []hlWord, startIdx, endIdx int, fullDoc bool, opts HeadlineOptions) []byte {
	var cur, endByte int
	if fullDoc {
		cur = 0
		endByte = len(doc)
	} else {
		cur = words[startIdx].byteStart
		endByte = words[endIdx].byteEnd
	}
	for i := startIdx; i <= endIdx; i++ {
		w := words[i]
		if !w.matched {
			continue
		}
		if w.byteStart > cur {
			dst = append(dst, doc[cur:w.byteStart]...)
		}
		dst = append(dst, opts.StartSel...)
		dst = append(dst, doc[w.byteStart:w.byteEnd]...)
		dst = append(dst, opts.StopSel...)
		cur = w.byteEnd
	}
	if cur < endByte {
		dst = append(dst, doc[cur:endByte]...)
	}
	return dst
}
