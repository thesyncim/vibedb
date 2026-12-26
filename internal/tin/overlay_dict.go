package tin

import "regexp"

// unionDict merges a base dictionary expander with an extra in-memory overlay
// Index (such as a transaction's staged writes). It is used only on the
// staged-write overlay path so parse-time wildcard, fuzzy, range, and regex
// expansions see terms added by uncommitted transaction writes.
type unionDict struct {
	base  dictExpander
	extra *Index
}

var _ dictExpander = (*unionDict)(nil)

func (u *unionDict) dictLookup(term uint64) (string, bool) {
	if u.extra != nil {
		if sp, ok := u.extra.dictLookup(term); ok {
			return sp, true
		}
	}
	if u.base != nil {
		return u.base.dictLookup(term)
	}
	return "", false
}

func mergeTermSets(a, b []uint64) []uint64 {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	total := len(a) + len(b)
	if total <= 16 {
		out := make([]uint64, 0, total)
		for _, h := range a {
			dup := false
			for _, x := range out {
				if x == h {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, h)
			}
		}
		for _, h := range b {
			dup := false
			for _, x := range out {
				if x == h {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, h)
			}
		}
		return out
	}
	if total <= 256 {
		// Stack-allocated open-addressed set with bitset occupancy (zero map
		// heap allocations, O(n) time, handles hash 0 cleanly).
		var keys [512]uint64
		var used [8]uint64
		out := make([]uint64, 0, total)
		insert := func(h uint64) {
			idx := (h ^ (h >> 17) ^ (h >> 34)) & 511
			for {
				word := idx >> 6
				bit := uint64(1) << (idx & 63)
				if used[word]&bit == 0 {
					used[word] |= bit
					keys[idx] = h
					out = append(out, h)
					return
				}
				if keys[idx] == h {
					return
				}
				idx = (idx + 1) & 511
			}
		}
		for _, h := range a {
			insert(h)
		}
		for _, h := range b {
			insert(h)
		}
		return out
	}
	seen := make(map[uint64]struct{}, total)
	out := make([]uint64, 0, total)
	for _, h := range a {
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			out = append(out, h)
		}
	}
	for _, h := range b {
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			out = append(out, h)
		}
	}
	return out
}

func (u *unionDict) expandWildcard(folded string) ([]uint64, error) {
	var a, b []uint64
	var err error
	if u.base != nil {
		a, err = u.base.expandWildcard(folded)
		if err != nil {
			return nil, err
		}
	}
	if u.extra != nil {
		b, err = u.extra.expandWildcard(folded)
		if err != nil {
			return nil, err
		}
	}
	out := mergeTermSets(a, b)
	if len(out) > MaxPatternExpansionTerms {
		return nil, ErrPatternExpansionLimit
	}
	return out, nil
}

func (u *unionDict) expandFuzzy(spell string, prefix, dist int) []uint64 {
	var a, b []uint64
	if u.base != nil {
		a = u.base.expandFuzzy(spell, prefix, dist)
	}
	if u.extra != nil {
		b = u.extra.expandFuzzy(spell, prefix, dist)
	}
	return mergeTermSets(a, b)
}

func (u *unionDict) expandRange(lo, hi *string) []uint64 {
	var a, b []uint64
	if u.base != nil {
		a = u.base.expandRange(lo, hi)
	}
	if u.extra != nil {
		b = u.extra.expandRange(lo, hi)
	}
	return mergeTermSets(a, b)
}

func (u *unionDict) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	var a, b []uint64
	var err error
	if u.base != nil {
		a, err = u.base.expandRegexp(re)
		if err != nil {
			return nil, err
		}
	}
	if u.extra != nil {
		b, err = u.extra.expandRegexp(re)
		if err != nil {
			return nil, err
		}
	}
	out := mergeTermSets(a, b)
	if len(out) > MaxPatternExpansionTerms {
		return nil, ErrPatternExpansionLimit
	}
	return out, nil
}

// ParseTINQLWithOverlay compiles input against the union of ix and extra's
// vocabularies. When extra is nil or empty, it delegates directly to ParseTINQL.
func (ix *Index) ParseTINQLWithOverlay(input string, extra *Index) (Query, error) {
	if extra == nil || extra.nDocs == 0 {
		return ix.ParseTINQL(input)
	}
	ix.rlockVocab()
	defer ix.mu.RUnlock()
	extra.rlockVocab()
	defer extra.mu.RUnlock()
	return parseTINQLWithDict(&unionDict{base: ix, extra: extra}, input)
}

// ParseTINQLWithOverlay compiles input against the union of sr and extra's
// vocabularies. When extra is nil or empty, it delegates directly to ParseTINQL.
func (sr *SealedReader) ParseTINQLWithOverlay(input string, extra *Index) (Query, error) {
	if extra == nil || extra.nDocs == 0 {
		return sr.ParseTINQL(input)
	}
	extra.rlockVocab()
	defer extra.mu.RUnlock()
	return parseTINQLWithDict(&unionDict{base: sr, extra: extra}, input)
}

// ParseTINQLWithOverlay compiles input against the union of l and extra's
// vocabularies. When extra is nil or empty, it delegates directly to ParseTINQL.
func (l *Layered) ParseTINQLWithOverlay(input string, extra *Index) (Query, error) {
	if extra == nil || extra.nDocs == 0 {
		return l.ParseTINQL(input)
	}
	extra.rlockVocab()
	defer extra.mu.RUnlock()
	if l.plain() {
		return parseTINQLWithDict(&unionDict{base: l.base, extra: extra}, input)
	}
	rs, pooled := borrowScratch(nil)
	defer releaseScratch(rs, pooled)
	ld := &layeredDict{l: l, rs: rs}
	q, err := parseTINQLWithDict(&unionDict{base: ld, extra: extra}, input)
	if err == nil {
		err = ld.err
	}
	return q, err
}
