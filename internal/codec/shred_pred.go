package codec

import (
	"bytes"
	"unicode/utf8"
)

// TemplateMatchState classifies whether a predicate can match rows belonging to
// a given grammar template without reconstructing row strings.
type TemplateMatchState uint8

const (
	// TemplateNever guarantees zero rows of this template can match.
	TemplateNever TemplateMatchState = iota
	// TemplateAlways guarantees every row of this template matches.
	TemplateAlways
	// TemplateMaybe requires per-row decode and exact predicate evaluation.
	TemplateMaybe
)

type shredPredKind uint8

const (
	shredPredPrefix shredPredKind = iota
	shredPredEq
	shredPredLike
)

// CompiledShredPred holds a compiled 3-state ({Never, Always, Maybe}) template
// bitmask bound to a ShredFrame's epoch template set. Safe for concurrent reads.
type CompiledShredPred struct {
	kind          shredPredKind
	lit           []byte
	pattern       string
	states        []TemplateMatchState
	fallbackMaybe bool
	neverCount    int
	alwaysCount   int
	maybeCount    int
}

// StateStats returns (never, always, maybe) counts across the frame templates.
func (p *CompiledShredPred) StateStats() (never, always, maybe int) {
	return p.neverCount, p.alwaysCount, p.maybeCount
}

// CompilePrefix compiles a byte-prefix predicate against f's template table.
func (f *ShredFrame) CompilePrefix(prefix []byte) *CompiledShredPred {
	p := &CompiledShredPred{
		kind:          shredPredPrefix,
		lit:           append([]byte(nil), prefix...),
		fallbackMaybe: f.mode != shredModeShred || f.fbCount > 0,
	}
	if f.mode != shredModeShred {
		return p
	}
	p.states = make([]TemplateMatchState, f.tplCount)
	for tid := range int(f.tplCount) {
		st := classifyPrefix(f, tid, prefix)
		p.states[tid] = st
		p.countState(st)
	}
	return p
}

// CompileEq compiles an exact byte-equality predicate against f's template table.
func (f *ShredFrame) CompileEq(needle []byte) *CompiledShredPred {
	p := &CompiledShredPred{
		kind:          shredPredEq,
		lit:           append([]byte(nil), needle...),
		fallbackMaybe: f.mode != shredModeShred || f.fbCount > 0,
	}
	if f.mode != shredModeShred {
		return p
	}
	p.states = make([]TemplateMatchState, f.tplCount)
	for tid := range int(f.tplCount) {
		st := classifyEq(f, tid, needle)
		p.states[tid] = st
		p.countState(st)
	}
	return p
}

// CompileLike compiles a PostgreSQL case-sensitive LIKE pattern ('%', '_', '\')
// against f's template table into a guaranteed-sound {Never, Always, Maybe} mask.
func (f *ShredFrame) CompileLike(pattern string) *CompiledShredPred {
	p := &CompiledShredPred{
		kind:          shredPredLike,
		pattern:       pattern,
		fallbackMaybe: f.mode != shredModeShred || f.fbCount > 0,
	}
	// Trailing unescaped backslash never matches any string.
	if hasTrailingUnescapedBackslash(pattern) {
		p.fallbackMaybe = false
		if f.mode == shredModeShred {
			p.states = make([]TemplateMatchState, f.tplCount)
			p.neverCount = int(f.tplCount)
		}
		return p
	}
	if f.mode != shredModeShred {
		return p
	}
	p.states = make([]TemplateMatchState, f.tplCount)
	for tid := range int(f.tplCount) {
		st := classifyLike(f, tid, pattern)
		p.states[tid] = st
		p.countState(st)
	}
	return p
}

func (p *CompiledShredPred) countState(st TemplateMatchState) {
	switch st {
	case TemplateNever:
		p.neverCount++
	case TemplateAlways:
		p.alwaysCount++
	default:
		p.maybeCount++
	}
}

func classifyPrefix(f *ShredFrame, tid int, prefix []byte) TemplateMatchState {
	if len(prefix) == 0 {
		return TemplateAlways
	}
	tm := &f.templates[tid]
	segs := f.segs[tm.segOff : tm.segOff+uint32(tm.segCount)]
	pos := 0
	for _, sd := range segs {
		if sd.kind != segLit {
			// A variable segment can absorb characters matching its class;
			// check whether the next required byte violates that class.
			if sd.kind == segVarInt && !isDigit(prefix[pos]) {
				return TemplateNever
			}
			if sd.kind == segVarHex && !isLowerHex(prefix[pos]) {
				return TemplateNever
			}
			return TemplateMaybe
		}
		lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
		rem := len(prefix) - pos
		if len(lit) >= rem {
			if bytes.Equal(lit[:rem], prefix[pos:]) {
				return TemplateAlways
			}
			return TemplateNever
		}
		if !bytes.Equal(lit, prefix[pos:pos+len(lit)]) {
			return TemplateNever
		}
		pos += len(lit)
	}
	return TemplateNever
}

func classifyEq(f *ShredFrame, tid int, needle []byte) TemplateMatchState {
	tm := &f.templates[tid]
	segs := f.segs[tm.segOff : tm.segOff+uint32(tm.segCount)]
	if tm.varCount == 0 {
		pos := 0
		for _, sd := range segs {
			lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
			if pos+len(lit) > len(needle) || !bytes.Equal(lit, needle[pos:pos+len(lit)]) {
				return TemplateNever
			}
			pos += len(lit)
		}
		if pos == len(needle) {
			return TemplateAlways
		}
		return TemplateNever
	}
	// Check leading literal prefix against needle.
	pos := 0
	for _, sd := range segs {
		if sd.kind != segLit {
			break
		}
		lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
		if pos+len(lit) > len(needle) || !bytes.Equal(lit, needle[pos:pos+len(lit)]) {
			return TemplateNever
		}
		pos += len(lit)
	}
	// Check trailing literal suffix against needle.
	endPos := len(needle)
	for i := len(segs) - 1; i >= 0; i-- {
		sd := segs[i]
		if sd.kind != segLit {
			break
		}
		lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
		if endPos-len(lit) < pos || !bytes.Equal(lit, needle[endPos-len(lit):endPos]) {
			return TemplateNever
		}
		endPos -= len(lit)
	}
	return TemplateMaybe
}

func classifyLike(f *ShredFrame, tid int, pattern string) TemplateMatchState {
	// Parse tokens (collapsing consecutive '%').
	type tok struct {
		kind byte
		r    rune
	}
	var toks []tok
	for pos := 0; pos < len(pattern); {
		k, r, next, ok := shredLikeToken(pattern, pos)
		if !ok {
			return TemplateNever
		}
		if k == '%' && len(toks) > 0 && toks[len(toks)-1].kind == '%' {
			pos = next
			continue
		}
		toks = append(toks, tok{kind: k, r: r})
		pos = next
	}
	if len(toks) == 1 && toks[0].kind == '%' {
		return TemplateAlways
	}
	if len(toks) == 0 {
		tm := &f.templates[tid]
		if tm.segCount == 0 {
			return TemplateAlways
		}
		return TemplateNever
	}
	hasUnderscore := false
	wildCount := 0
	for _, tk := range toks {
		if tk.kind == '_' {
			hasUnderscore = true
		} else if tk.kind == '%' {
			wildCount++
		}
	}
	if !hasUnderscore {
		litBytes := make([]byte, 0, len(pattern))
		var utfBuf [utf8.UTFMax]byte
		extractLit := func(sl []tok) []byte {
			litBytes = litBytes[:0]
			for _, tk := range sl {
				n := utf8.EncodeRune(utfBuf[:], tk.r)
				litBytes = append(litBytes, utfBuf[:n]...)
			}
			return litBytes
		}
		switch {
		case wildCount == 0:
			return classifyEq(f, tid, extractLit(toks))
		case wildCount == 1 && toks[len(toks)-1].kind == '%':
			return classifyPrefix(f, tid, extractLit(toks[:len(toks)-1]))
		case wildCount == 1 && toks[0].kind == '%':
			return classifySuffix(f, tid, extractLit(toks[1:]))
		case wildCount == 2 && toks[0].kind == '%' && toks[len(toks)-1].kind == '%':
			return classifyContains(f, tid, extractLit(toks[1:len(toks)-1]))
		}
	}
	// General wildcard pattern: prune if any literal run cannot appear in template.
	var run []byte
	var utfBuf [utf8.UTFMax]byte
	for _, tk := range toks {
		if tk.kind != 'c' {
			if len(run) > 0 && classifyContains(f, tid, run) == TemplateNever {
				return TemplateNever
			}
			run = run[:0]
			continue
		}
		n := utf8.EncodeRune(utfBuf[:], tk.r)
		run = append(run, utfBuf[:n]...)
	}
	if len(run) > 0 && classifyContains(f, tid, run) == TemplateNever {
		return TemplateNever
	}
	return TemplateMaybe
}

func classifySuffix(f *ShredFrame, tid int, suffix []byte) TemplateMatchState {
	if len(suffix) == 0 {
		return TemplateAlways
	}
	tm := &f.templates[tid]
	segs := f.segs[tm.segOff : tm.segOff+uint32(tm.segCount)]
	endPos := len(suffix)
	for i := len(segs) - 1; i >= 0; i-- {
		sd := segs[i]
		if sd.kind != segLit {
			if sd.kind == segVarInt && !isDigit(suffix[endPos-1]) {
				return TemplateNever
			}
			if sd.kind == segVarHex && !isLowerHex(suffix[endPos-1]) {
				return TemplateNever
			}
			return TemplateMaybe
		}
		lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
		if len(lit) >= endPos {
			if bytes.Equal(lit[len(lit)-endPos:], suffix[:endPos]) {
				return TemplateAlways
			}
			return TemplateNever
		}
		if !bytes.Equal(lit, suffix[endPos-len(lit):endPos]) {
			return TemplateNever
		}
		endPos -= len(lit)
	}
	return TemplateNever
}

// classifyContains checks whether needle is guaranteed present in a literal
// segment (Always), provably impossible across literals + variable character
// classes (Never), or potentially spanning a variable boundary (Maybe).
func classifyContains(f *ShredFrame, tid int, needle []byte) TemplateMatchState {
	if len(needle) == 0 {
		return TemplateAlways
	}
	tm := &f.templates[tid]
	segs := f.segs[tm.segOff : tm.segOff+uint32(tm.segCount)]
	for _, sd := range segs {
		if sd.kind == segLit && bytes.Contains(f.litArena[sd.litOff:sd.litOff+sd.litLen], needle) {
			return TemplateAlways
		}
	}
	// If needle cannot appear in any literal and contains a byte forbidden by
	// every variable segment's alphabet, check if it can start at any offset in
	// any literal/variable boundary.
	for i := range segs {
		sd := segs[i]
		switch sd.kind {
		case segLit:
			lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
			for s := range lit {
				if canMatchFromSeg(f, segs, i, s, needle) {
					return TemplateMaybe
				}
			}
		default:
			if canMatchFromSeg(f, segs, i, 0, needle) {
				return TemplateMaybe
			}
		}
	}
	return TemplateNever
}

func canMatchFromSeg(f *ShredFrame, segs []shredSegDesc, segIdx, litStart int, needle []byte) bool {
	ni := 0
	for i := segIdx; i < len(segs) && ni < len(needle); i++ {
		sd := segs[i]
		switch sd.kind {
		case segLit:
			lit := f.litArena[sd.litOff : sd.litOff+sd.litLen]
			if i == segIdx {
				lit = lit[litStart:]
			}
			take := min(len(lit), len(needle)-ni)
			if !bytes.Equal(lit[:take], needle[ni:ni+take]) {
				return false
			}
			ni += take
		case segVarInt:
			for ni < len(needle) && isDigit(needle[ni]) {
				ni++
			}
		case segVarHex:
			for ni < len(needle) && isLowerHex(needle[ni]) {
				ni++
			}
		default:
			return true
		}
	}
	return ni == len(needle)
}

// EvalPrefixInto appends matching row indices into dst[:0], skipping Never
// templates and accepting Always templates with zero string reconstruction.
func (f *ShredFrame) EvalPrefixInto(dst []uint32, p *CompiledShredPred, rowBuf *[]byte) ([]uint32, error) {
	return f.evalInto(dst, p, rowBuf)
}

// EvalEqInto appends matching row indices into dst[:0] with zero allocs warm.
func (f *ShredFrame) EvalEqInto(dst []uint32, p *CompiledShredPred, rowBuf *[]byte) ([]uint32, error) {
	return f.evalInto(dst, p, rowBuf)
}

// EvalLikeInto appends matching row indices into dst[:0] with zero allocs warm.
func (f *ShredFrame) EvalLikeInto(dst []uint32, p *CompiledShredPred, rowBuf *[]byte) ([]uint32, error) {
	return f.evalInto(dst, p, rowBuf)
}

func (f *ShredFrame) evalInto(dst []uint32, p *CompiledShredPred, rowBuf *[]byte) ([]uint32, error) {
	out := dst[:0]
	var scratch []byte
	if rowBuf != nil {
		scratch = *rowBuf
	}
	for r := range int(f.rowCount) {
		if f.mode == shredModeShred {
			tid := uint32(readPackedU64(f.body[f.tidOff:], uint64(r), f.tidBits))
			if tid == f.tplCount {
				if !p.fallbackMaybe {
					continue
				}
			} else if tid < f.tplCount {
				st := p.states[tid]
				if st == TemplateNever {
					continue
				}
				if st == TemplateAlways {
					out = append(out, uint32(r))
					continue
				}
			} else {
				return out[:0], ErrShredCorrupt
			}
		} else if !p.fallbackMaybe {
			continue
		}
		var err error
		scratch, err = f.DecodeAtInto(scratch, r)
		if err != nil {
			return out[:0], err
		}
		var ok bool
		switch p.kind {
		case shredPredPrefix:
			ok = bytes.HasPrefix(scratch, p.lit)
		case shredPredEq:
			ok = bytes.Equal(scratch, p.lit)
		default:
			ok = shredLikeMatch(p.pattern, scratch)
		}
		if ok {
			out = append(out, uint32(r))
		}
	}
	if rowBuf != nil {
		*rowBuf = scratch
	}
	return out, nil
}

func hasTrailingUnescapedBackslash(pattern string) bool {
	for pos := 0; pos < len(pattern); {
		_, _, next, ok := shredLikeToken(pattern, pos)
		if !ok {
			return true
		}
		pos = next
	}
	return false
}

func shredLikeToken(pattern string, pos int) (kind byte, r rune, next int, ok bool) {
	if pos >= len(pattern) {
		return 0, 0, pos, false
	}
	rv, n := utf8.DecodeRuneInString(pattern[pos:])
	if rv == '%' || rv == '_' {
		return byte(rv), 0, pos + n, true
	}
	if rv == '\\' {
		if pos+n >= len(pattern) {
			return 0, 0, pos, false
		}
		lit, m := utf8.DecodeRuneInString(pattern[pos+n:])
		return 'c', lit, pos + n + m, true
	}
	return 'c', rv, pos + n, true
}

func shredLikeMatch(pattern string, text []byte) bool {
	pi, ti, star, starText := 0, 0, -1, -1
	for ti < len(text) {
		kind, r, next, ok := shredLikeToken(pattern, pi)
		tr, tsz := utf8.DecodeRune(text[ti:])
		switch {
		case ok && kind == '%':
			star, starText, pi = next, ti, next
		case ok && (kind == '_' || (kind == 'c' && r == tr)):
			pi, ti = next, ti+tsz
		case star >= 0:
			_, ssz := utf8.DecodeRune(text[starText:])
			starText += ssz
			ti, pi = starText, star
		default:
			return false
		}
	}
	for pi < len(pattern) {
		kind, _, next, ok := shredLikeToken(pattern, pi)
		if !ok || kind != '%' {
			return false
		}
		pi = next
	}
	return true
}
