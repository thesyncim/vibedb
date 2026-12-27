package tin

import (
	"bytes"
	"regexp"
	"slices"
)

// ParseTINQL compiles input against the live view's dictionary: the union
// of the base and delta vocabularies, deduplicated by hash, keeping only
// terms some live document holds — exactly the vocabulary a fresh build
// over the live documents knows, in the same spelling order.
func (l *Layered) ParseTINQL(input string) (Query, error) {
	if l.plain() {
		return l.base.ParseTINQL(input)
	}
	rs, pooled := borrowScratch(nil)
	defer releaseScratch(rs, pooled)
	d := layeredDict{l: l, rs: rs}
	q, err := parseTINQLWithDict(&d, input)
	if err == nil {
		err = d.err
	}
	return q, err
}

// layeredDict is the parse-time dictionary of one live view; it latches the
// first I/O error a live-frequency probe hits.
type layeredDict struct {
	l   *Layered
	rs  *SealedReadScratch
	err error
}

var _ dictExpander = (*layeredDict)(nil)

func (d *layeredDict) posted(term uint64) bool {
	if d.err != nil {
		return false
	}
	ok, err := d.l.livePosted(term, d.rs)
	if err != nil {
		d.err = err
		return false
	}
	return ok
}

func (d *layeredDict) dictLookup(term uint64) (string, bool) {
	if !d.posted(term) {
		return "", false
	}
	if dx := d.l.delta; dx != nil {
		if sp, ok := dx.dict[term]; ok {
			return string(dx.spellArena[sp.off : sp.off+sp.length]), true
		}
	}
	if b := d.l.base.dict.Lookup(term); b != nil {
		return string(b), true
	}
	return "", false
}

// layeredSpelling is one expansion candidate: a spelling and its hash.
type layeredSpelling struct {
	sp   []byte
	hash uint64
}

// expand returns the live terms whose spelling satisfies keep, in spelling
// order with duplicates (the same term in both vocabularies) collapsed.
func (d *layeredDict) expand(keep func(sp []byte) bool) []uint64 {
	var cands []layeredSpelling
	bd := &d.l.base.dict
	for i, h := range bd.Hashes {
		if sp := bd.Arena[bd.Offsets[i]:bd.Offsets[i+1]]; keep(sp) {
			cands = append(cands, layeredSpelling{sp: sp, hash: h})
		}
	}
	if dx := d.l.delta; dx != nil {
		for _, e := range dx.spellIdx {
			if sp := dx.spellArena[e.off : e.off+e.length]; keep(sp) {
				cands = append(cands, layeredSpelling{sp: sp, hash: e.hash})
			}
		}
	}
	slices.SortFunc(cands, func(a, b layeredSpelling) int {
		if c := bytes.Compare(a.sp, b.sp); c != 0 {
			return c
		}
		if a.hash < b.hash {
			return -1
		}
		if a.hash > b.hash {
			return 1
		}
		return 0
	})
	var out []uint64
	for i, c := range cands {
		if i > 0 && cands[i-1].hash == c.hash && bytes.Equal(cands[i-1].sp, c.sp) {
			continue
		}
		if d.posted(c.hash) {
			out = append(out, c.hash)
		}
	}
	return out
}

func (d *layeredDict) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	out := d.expand(re.Match)
	if len(out) > MaxPatternExpansionTerms {
		return nil, ErrPatternExpansionLimit
	}
	return out, nil
}

func (d *layeredDict) expandWildcard(folded string) ([]uint64, error) {
	re, err := globToRegexp(folded)
	if err != nil {
		return nil, err
	}
	return d.expandRegexp(re)
}

func (d *layeredDict) expandFuzzy(spell string, prefix, dist int) []uint64 {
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
	return d.expand(func(sp []byte) bool {
		if len(sp) < prefix || !equalBytesString(sp[:prefix], spellPrefix) {
			return false
		}
		if n := len(sp) - len(spell); n < -dist || n > dist {
			return false
		}
		return levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist
	})
}

func (d *layeredDict) expandRange(lo, hi *string) []uint64 {
	return d.expand(func(sp []byte) bool {
		return (lo == nil || compareBytesString(sp, *lo) >= 0) && (hi == nil || compareBytesString(sp, *hi) <= 0)
	})
}
