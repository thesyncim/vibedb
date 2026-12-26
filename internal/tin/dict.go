package tin

import (
	"bytes"
	"errors"
	"regexp"
	"slices"
	"sort"
	"unicode"
	"unicode/utf8"
)

// Term dictionary and query-time expansion. The dictionary maps folded term
// hashes to spellings for wildcard, fuzzy, range, and regex matching. All
// expansion runs at parse time (see ParseTINQL): it allocates per query
// shape, while evaluation over the expanded hashes stays steady-state.

// learnLocked records hash's spelling on first sight into ix.spellArena with
// zero string allocations and one append to the vocabulary table. Steady-state
// indexing (known terms) does neither.
//
// The new entry joins the table's unordered tail. Placing it at its ordered
// slot here would move every later entry, which makes building a vocabulary
// of n terms cost n*n/4 entry moves; orderVocabulary pays for the order once
// per batch of new terms instead.
func (ix *Index) learnLocked(hash uint64, spelling []byte) {
	if _, ok := ix.dict[hash]; ok {
		return
	}
	off := uint32(len(ix.spellArena))
	length := uint32(len(spelling))
	ix.spellArena = append(ix.spellArena, spelling...)
	ix.dict[hash] = spellSpan{off: off, length: length}
	ix.spellIdx = append(ix.spellIdx, spellEntry{off: off, length: length, hash: hash})
	ix.spellTail++
	if len(spelling) > ix.maxSpell {
		ix.maxSpell = len(spelling)
	}
}

// orderVocabulary merges the terms learned since the table was last ordered
// into spelling order. The caller holds the write lock. A term's hash is a
// function of its spelling, so spellings are unique and the result is the
// same table a sorted insert per term would have built.
//
// The tail sorts on its own and then merges backward into the ordered
// prefix, so t new terms over a table of n cost O(t log t + n) rather than
// a full sort. The merge's copy of the tail is released when it returns.
func (ix *Index) orderVocabulary() {
	tail := ix.spellTail
	if tail == 0 {
		return
	}
	ix.spellTail = 0
	arena := ix.spellArena
	less := func(a, b spellEntry) int {
		return bytes.Compare(
			arena[a.off:a.off+a.length], arena[b.off:b.off+b.length],
		)
	}
	ordered := len(ix.spellIdx) - tail
	fresh := ix.spellIdx[ordered:]
	slices.SortFunc(fresh, less)
	if ordered == 0 || less(ix.spellIdx[ordered-1], fresh[0]) < 0 {
		return
	}
	pending := append([]spellEntry(nil), fresh...)
	at, from := len(ix.spellIdx)-1, ordered-1
	for next := tail - 1; next >= 0; at-- {
		if from >= 0 && less(ix.spellIdx[from], pending[next]) > 0 {
			ix.spellIdx[at] = ix.spellIdx[from]
			from--
			continue
		}
		ix.spellIdx[at] = pending[next]
		next--
	}
}

// spellOf folds raw (unescaped) term text to its first token's spelling,
// reporting the token count exactly like FoldTerm.
func spellOf(raw string) (spell []byte, n int) {
	var stack [64]byte
	buf := stack[:0]
	var first []byte
	scanStringRec(raw, &buf, func(_ uint64, _ uint32, spelling []byte) {
		if n == 0 {
			first = append(first[:0], spelling...)
		}
		n++
	})
	return first, n
}

// foldPattern folds an (already unescaped) wildcard, fuzzy, or regex pattern
// the way index spellings are folded, without tokenizing: every rune passes
// through, so `*`, `?`, and regex metacharacters survive. Pure ASCII inputs
// with no uppercase letters return pat directly with zero allocations.
func foldPattern(pat string) string {
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c >= utf8.RuneSelf || (c >= 'A' && c <= 'Z') {
			out := make([]byte, 0, len(pat))
			out = append(out, pat[:i]...)
			for _, r := range pat[i:] {
				switch {
				case r < utf8.RuneSelf:
					out = append(out, foldByte(byte(r)))
				case r < 256:
					if f := latinFold[byte(r)]; f != 0 {
						out = append(out, f)
					} else {
						out = utf8.AppendRune(out, r)
					}
				default:
					out = utf8.AppendRune(out, unicode.ToLower(r))
				}
			}
			return string(out)
		}
	}
	return pat
}

// MaxPatternExpansionTerms caps the number of distinct vocabulary terms a
// single wildcard or regex query may expand into, preventing unbounded CPU and
// heap usage on high-cardinality vocabularies.
const MaxPatternExpansionTerms = 4096

// ErrPatternExpansionLimit is returned when a wildcard or regex query matches
// more than MaxPatternExpansionTerms posted terms.
var ErrPatternExpansionLimit = errors.New("tin: wildcard/regex pattern exceeds maximum term expansion limit")

// dictExpander abstracts the read-only dictionary lookup and expansion surface
// needed by ParseTINQL so both in-memory Index and on-disk SealedReader share
// the exact same TINQL parser.
type dictExpander interface {
	dictLookup(term uint64) (string, bool)
	expandWildcard(folded string) ([]uint64, error)
	expandFuzzy(spell string, prefix, dist int) []uint64
	expandRange(lo, hi *string) []uint64
	expandRegexp(re *regexp.Regexp) ([]uint64, error)
}

// dictLookup returns term's spelling only while term is posted: spellings
// outlive Remove, but a fresh index over the same documents would not know
// a term no document holds, and fuzzy expansion anchors on this lookup.
func (ix *Index) dictLookup(term uint64) (string, bool) {
	sp, ok := ix.dict[term]
	if !ok || !ix.posted(term) {
		return "", false
	}
	return string(ix.spellArena[sp.off : sp.off+sp.length]), true
}

// posted reports whether hash has a live posting list.
func (ix *Index) posted(hash uint64) bool {
	p := ix.postingsOf(hash)
	return p != nil && p.docCount() > 0
}

// expandWildcard returns hashes of posted terms matching a folded `*`/`?`
// pattern. The pattern compiles once per call; matching is a full-term
// anchored match over spellings.
func (ix *Index) expandWildcard(folded string) ([]uint64, error) {
	re, err := globToRegexp(folded)
	if err != nil {
		return nil, err
	}
	return ix.expandRegexp(re)
}

// globToRegexp translates a folded glob to an anchored regular expression.
// The pattern is already folded, so literal bytes match spellings exactly;
// regex metacharacters in literals are quoted.
func globToRegexp(folded string) (*regexp.Regexp, error) {
	var stack [64]byte
	var sb []byte
	if len(folded)+2 <= len(stack) {
		sb = stack[:0]
	} else {
		sb = make([]byte, 0, len(folded)+2)
	}
	sb = append(sb, '^')
	for i := 0; i < len(folded); {
		switch c := folded[i]; c {
		case '*':
			sb = append(sb, '.', '*')
			i++
		case '?':
			sb = append(sb, '.')
			i++
		case '\\', '.', '+', '(', ')', '|', '^', '$', '[', ']', '{', '}':
			sb = append(sb, '\\', c)
			i++
		default:
			_, size := utf8.DecodeRuneInString(folded[i:])
			sb = append(sb, folded[i:i+size]...)
			i += size
		}
	}
	sb = append(sb, '$')
	return regexp.Compile(string(sb))
}

// expandRegexp returns hashes of posted terms fully matched by re.
func (ix *Index) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	var out []uint64
	for _, e := range ix.spellIdx {
		sp := ix.spellArena[e.off : e.off+e.length]
		if re.Match(sp) && ix.posted(e.hash) {
			if len(out) >= MaxPatternExpansionTerms {
				return nil, ErrPatternExpansionLimit
			}
			out = append(out, e.hash)
		}
	}
	return out, nil
}

// expandFuzzy returns hashes of posted terms within edit distance dist of
// spell, sharing its first prefix bytes (the stable prefix, default 1).
// Because spellIdx is maintained in sorted spelling order, we binary-search
// the contiguous prefix range instead of scanning the entire vocabulary.
func (ix *Index) expandFuzzy(spell string, prefix, dist int) []uint64 {
	if prefix > len(spell) {
		prefix = len(spell)
	}
	var dpBuf [128]int
	var prev, cur []int
	need := len(spell) + 1
	if need*2 <= len(dpBuf) {
		prev = dpBuf[:need]
		cur = dpBuf[need : need*2]
	} else {
		prev = make([]int, need)
		cur = make([]int, need)
	}
	spellPrefix := spell[:prefix]
	start := 0
	if prefix > 0 {
		start = sort.Search(len(ix.spellIdx), func(i int) bool {
			e := ix.spellIdx[i]
			return compareBytesString(ix.spellArena[e.off:e.off+e.length], spellPrefix) >= 0
		})
	}
	var out []uint64
	for i := start; i < len(ix.spellIdx); i++ {
		e := ix.spellIdx[i]
		sp := ix.spellArena[e.off : e.off+e.length]
		if prefix > 0 {
			if len(sp) < prefix {
				if compareBytesString(sp, spellPrefix) > 0 {
					break
				}
				continue
			}
			if !equalBytesString(sp[:prefix], spellPrefix) {
				break
			}
		}
		if d := len(sp) - len(spell); d < -dist || d > dist {
			continue
		}
		if levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist && ix.posted(e.hash) {
			out = append(out, e.hash)
		}
	}
	return out
}

func equalBytesString(b []byte, s string) bool {
	return string(b) == s
}

func compareBytesString(b []byte, s string) int {
	n := min(len(b), len(s))
	for i := 0; i < n; i++ {
		if b[i] != s[i] {
			if b[i] < s[i] {
				return -1
			}
			return 1
		}
	}
	if len(b) < len(s) {
		return -1
	}
	if len(b) > len(s) {
		return 1
	}
	return 0
}

// levenshteinBoundedBytes is byte-wise Levenshtein capped at max over a string
// pattern and a []byte candidate without converting b to a string.
func levenshteinBoundedBytes(a string, b []byte, max int, prev, cur []int) int {
	for i := range prev[:len(a)+1] {
		prev[i] = i
	}
	for j := 1; j <= len(b); j++ {
		cur[0] = j
		rowMin := j
		for i := 1; i <= len(a); i++ {
			cost := 0
			if a[i-1] != b[j-1] {
				cost = 1
			}
			del := prev[i] + 1
			ins := cur[i-1] + 1
			sub := prev[i-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			cur[i] = m
			if m < rowMin {
				rowMin = m
			}
		}
		if rowMin > max {
			return max + 1
		}
		prev, cur = cur, prev
	}
	return prev[len(a)]
}

// expandRange returns hashes of posted terms with lo <= spell <= hi in
// spelling order; either bound may be open (nil).
func (ix *Index) expandRange(lo, hi *string) []uint64 {
	start := 0
	if lo != nil {
		start = sort.Search(len(ix.spellIdx), func(i int) bool {
			e := ix.spellIdx[i]
			return compareBytesString(ix.spellArena[e.off:e.off+e.length], *lo) >= 0
		})
	}
	end := len(ix.spellIdx)
	if hi != nil {
		end = sort.Search(len(ix.spellIdx), func(i int) bool {
			e := ix.spellIdx[i]
			return compareBytesString(ix.spellArena[e.off:e.off+e.length], *hi) > 0
		})
	}
	var out []uint64
	for _, e := range ix.spellIdx[start:end] {
		if ix.posted(e.hash) {
			out = append(out, e.hash)
		}
	}
	return out
}
