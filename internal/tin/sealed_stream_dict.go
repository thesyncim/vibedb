package tin

import (
	"bytes"
	"regexp"
	"slices"
)

func (sr *SealedReader) dictLookup(term uint64) (string, bool) {
	if sr.dictSharedHashes {
		i, ok := sr.findTermIndex(term)
		if !ok || sr.termMeta[i].docFreq == 0 {
			return "", false
		}
		return string(sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]), true
	}
	b := sr.dict.Lookup(term)
	if b == nil || !sr.posted(term) {
		return "", false
	}
	return string(b), true
}

func (sr *SealedReader) dictPostedAt(i int, hash uint64) bool {
	if sr.dictSharedHashes {
		return sr.termMeta[i].docFreq > 0
	}
	return sr.posted(hash)
}

func (sr *SealedReader) posted(hash uint64) bool {
	e, ok := sr.findTerm(hash)
	return ok && e.docFreq > 0
}

func (sr *SealedReader) expandWildcard(folded string) ([]uint64, error) {
	re, err := globToRegexp(folded)
	if err != nil {
		return nil, err
	}
	return sr.expandRegexp(re)
}

type dictMatch struct {
	idx  uint32
	hash uint64
}

func (sr *SealedReader) sortAndExtractDictHashes(hits []dictMatch) []uint64 {
	slices.SortFunc(hits, func(a, b dictMatch) int {
		sa := sr.dict.Arena[sr.dict.Offsets[a.idx]:sr.dict.Offsets[a.idx+1]]
		sb := sr.dict.Arena[sr.dict.Offsets[b.idx]:sr.dict.Offsets[b.idx+1]]
		return bytes.Compare(sa, sb)
	})
	out := make([]uint64, len(hits))
	for i, m := range hits {
		out[i] = m.hash
	}
	return out
}

func (sr *SealedReader) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	var hitsBuf [16]dictMatch
	hits := hitsBuf[:0]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if re.Match(sp) && sr.dictPostedAt(i, h) {
			if len(hits) >= MaxPatternExpansionTerms {
				return nil, ErrPatternExpansionLimit
			}
			hits = append(hits, dictMatch{idx: uint32(i), hash: h})
		}
	}
	return sr.sortAndExtractDictHashes(hits), nil
}

func (sr *SealedReader) expandFuzzy(spell string, prefix, dist int) []uint64 {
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
	var hitsBuf [16]dictMatch
	hits := hitsBuf[:0]
	spellPrefix := spell[:prefix]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if len(sp) < prefix || !equalBytesString(sp[:prefix], spellPrefix) {
			continue
		}
		if d := len(sp) - len(spell); d < -dist || d > dist {
			continue
		}
		if levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist && sr.dictPostedAt(i, h) {
			hits = append(hits, dictMatch{idx: uint32(i), hash: h})
		}
	}
	return sr.sortAndExtractDictHashes(hits)
}

func (sr *SealedReader) expandRange(lo, hi *string) []uint64 {
	var hitsBuf [16]dictMatch
	hits := hitsBuf[:0]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if lo != nil && compareBytesString(sp, *lo) < 0 {
			continue
		}
		if hi != nil && compareBytesString(sp, *hi) > 0 {
			continue
		}
		if sr.dictPostedAt(i, h) {
			hits = append(hits, dictMatch{idx: uint32(i), hash: h})
		}
	}
	return sr.sortAndExtractDictHashes(hits)
}
