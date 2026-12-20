package sqlfunc

import (
	"bytes"
	"fmt"
	"regexp"
	"regexp/syntax"
	"unicode/utf8"
)

// compiledRegex holds a regex pre-compiled at function compile time.
// stdRe validates and exposes standard Go regexp compatibility; prog drives
// the allocation-free PikeVM execution over caller-owned EvalScratch buffers.
type compiledRegex struct {
	pattern       string
	flags         string
	stdRe         *regexp.Regexp
	prog          *syntax.Prog
	prefix        []byte
	startBOF      bool // true if match can only begin at byte offset 0
	hasEmptyWidth bool // true if prog contains any InstEmptyWidth instruction
	global        bool // PostgreSQL 'g' flag
	foldCase      bool // PostgreSQL 'i' flag
	numCap        int

	// Fast-path for greedy single-character-class runs like \s+ or [^a-z0-9]+.
	fastClassPlus   bool
	fastASCIIMask   [2]uint64
	fastClassInst   syntax.Inst // used for non-ASCII rune matching in fast path
	fastAnyNonASCII bool        // true if any rune >= 0x80 could match fastClassInst
}

func compilePGRegex(pattern, flags string, forceFoldCase bool) (*compiledRegex, error) {
	synFlags := syntax.Perl
	global := false
	foldCase := forceFoldCase
	multiLine := false
	dotNL := false

	for i := 0; i < len(flags); i++ {
		switch flags[i] {
		case 'g':
			global = true
		case 'i':
			foldCase = true
		case 'c':
			foldCase = false
		case 'm', 'n':
			multiLine = true
			dotNL = false
		case 's':
			dotNL = true
			multiLine = false
		case 'p':
			multiLine = false
			dotNL = false
		case 'w':
			multiLine = true
			dotNL = true
		default:
			return nil, fmt.Errorf("%w: invalid regexp flag %q", ErrCompile, flags[i])
		}
	}

	if foldCase {
		synFlags |= syntax.FoldCase
	}
	if multiLine {
		synFlags &^= syntax.OneLine
	}
	if dotNL {
		synFlags |= syntax.DotNL
	}

	reAST, err := syntax.Parse(pattern, synFlags)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid regexp %q: %v", ErrCompile, pattern, err)
	}
	simplified := reAST.Simplify()
	prog, err := syntax.Compile(simplified)
	if err != nil {
		return nil, fmt.Errorf("%w: compile regexp %q: %v", ErrCompile, pattern, err)
	}

	// Build equivalent standard Go *regexp.Regexp (cached at compile time).
	stdPattern := pattern
	if foldCase || multiLine || dotNL {
		var hdr [8]byte
		n := 0
		hdr[n] = '('
		n++
		hdr[n] = '?'
		n++
		if foldCase {
			hdr[n] = 'i'
			n++
		}
		if multiLine {
			hdr[n] = 'm'
			n++
		}
		if dotNL {
			hdr[n] = 's'
			n++
		}
		hdr[n] = ')'
		n++
		stdPattern = string(hdr[:n]) + pattern
	}
	stdRe, err := regexp.Compile(stdPattern)
	if err != nil {
		return nil, fmt.Errorf("%w: compile regexp %q: %v", ErrCompile, pattern, err)
	}

	prefixStr, _ := prog.Prefix()
	var prefixBytes []byte
	if len(prefixStr) > 0 && !foldCase {
		prefixBytes = []byte(prefixStr)
	}

	numCap := prog.NumCap
	if numCap < 2 {
		numCap = 2
	}

	hasEmptyWidth := false
	for i := range prog.Inst {
		if prog.Inst[i].Op == syntax.InstEmptyWidth {
			hasEmptyWidth = true
			break
		}
	}

	cre := &compiledRegex{
		pattern:       pattern,
		flags:         flags,
		stdRe:         stdRe,
		prog:          prog,
		prefix:        prefixBytes,
		startBOF:      prog.StartCond()&syntax.EmptyBeginText != 0,
		hasEmptyWidth: hasEmptyWidth,
		global:        global,
		foldCase:      foldCase,
		numCap:        numCap,
	}
	initFastClassPlus(cre, reAST)
	return cre, nil
}

// initFastClassPlus detects greedy single-class runs (e.g. `\s+`, `[^a-z0-9]+`,
// `[0-9]+`) on the unsimplified AST and precomputes a 128-bit ASCII bitmap +
// syntax.Inst fallback for non-ASCII runes so regexp_replace executes in a
// single linear scan at ~20-40 ns and 0 allocs/op.
func initFastClassPlus(cre *compiledRegex, ast *syntax.Regexp) {
	if ast.Op != syntax.OpPlus || ast.Flags&syntax.NonGreedy != 0 || len(ast.Sub) != 1 {
		return
	}
	sub := ast.Sub[0]
	var inst syntax.Inst
	switch sub.Op {
	case syntax.OpCharClass:
		if len(sub.Rune) == 0 || len(sub.Rune)%2 != 0 {
			return
		}
		inst = syntax.Inst{
			Op:   syntax.InstRune,
			Rune: sub.Rune,
			Arg:  uint32(sub.Flags & syntax.FoldCase),
		}
	case syntax.OpLiteral:
		if len(sub.Rune) != 1 {
			return
		}
		inst = syntax.Inst{
			Op:   syntax.InstRune1,
			Rune: sub.Rune,
			Arg:  uint32(sub.Flags & syntax.FoldCase),
		}
	default:
		return
	}

	var mask [2]uint64
	for r := rune(0); r < utf8.RuneSelf; r++ {
		if inst.MatchRune(r) {
			mask[r>>6] |= 1 << (uint(r) & 63)
		}
	}
	anyNonASCII := false
	if sub.Op == syntax.OpLiteral {
		anyNonASCII = sub.Rune[0] >= utf8.RuneSelf
	} else {
		for i := 0; i < len(sub.Rune); i += 2 {
			if sub.Rune[i+1] >= utf8.RuneSelf {
				anyNonASCII = true
				break
			}
		}
	}

	cre.fastClassPlus = true
	cre.fastASCIIMask = mask
	cre.fastClassInst = inst
	cre.fastAnyNonASCII = anyNonASCII
}

func (re *compiledRegex) matchFastRune(b []byte) (matched bool, width int) {
	c := b[0]
	if c < utf8.RuneSelf {
		return re.fastASCIIMask[c>>6]&(1<<(uint(c)&63)) != 0, 1
	}
	r, w := utf8.DecodeRune(b)
	if !re.fastAnyNonASCII {
		return false, w
	}
	return re.fastClassInst.MatchRune(r), w
}

func (re *compiledRegex) appendReplaceFastClassPlus(dst, src, repl []byte, startLen int) ([]byte, error) {
	i := 0
	copyPos := 0
	replacedOne := false
	for i < len(src) {
		ok, w := re.matchFastRune(src[i:])
		if !ok {
			i += w
			continue
		}
		runStart := i
		i += w
		for i < len(src) {
			ok2, w2 := re.matchFastRune(src[i:])
			if !ok2 {
				break
			}
			i += w2
		}
		if len(dst)-startLen+(runStart-copyPos)+len(repl) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src[copyPos:runStart]...)
		dst = append(dst, repl...)
		copyPos = i
		replacedOne = true
		if !re.global {
			break
		}
	}
	if !replacedOne {
		if len(src) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, src...), nil
	}
	if len(dst)-startLen+(len(src)-copyPos) > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	return append(dst, src[copyPos:]...), nil
}

type pikeDFSFrame struct {
	pc      uint32
	undoCap int32 // >= 0 means restore tmpCap[undoCap] = undoVal
	undoVal int
}

// pikeScratch holds reusable zero-alloc buffers for PikeVM regex execution.
type pikeScratch struct {
	// Keep the visited prefix at its high-water length. The two queues
	// follow it, so switching to a smaller program never writes queue
	// entries into generation tags needed by a later, larger program.
	visited []uint32
	// Capture storage contains best, temporary, initial and two thread
	// vectors. Only bestCap is visible to the replacement interpreter.
	caps    []int
	bestCap []int
	dfs     []pikeDFSFrame
	gen     uint32
}

func (s *pikeScratch) ensure(numInst, numCap int) {
	if len(s.visited) < numInst {
		s.visited = make([]uint32, numInst, 3*numInst)
		s.gen = 0
	}
	need := (3 + 2*numInst) * numCap
	if len(s.caps) < need {
		s.caps = make([]int, need)
	}
	s.bestCap = s.caps[:numCap:numCap]
	// Start with one frame. Each unvisited instruction pops one frame
	// and pushes at most two. Repeats and undo frames only pop.
	if cap(s.dfs) < numInst+1 {
		s.dfs = make([]pikeDFSFrame, 0, numInst+1)
	}
}

func (s *pikeScratch) nextGen() uint32 {
	s.gen++
	if s.gen == 0 {
		clear(s.visited)
		s.gen = 1
	}
	return s.gen
}

func (s *pikeScratch) addThread(
	prog *syntax.Prog,
	q []uint32,
	qCaps []int,
	gen uint32,
	pc uint32,
	srcCap []int,
	numCap int,
	pos int,
	emptyCtx syntax.EmptyOp,
) []uint32 {
	tmpCap := s.caps[numCap : 2*numCap]
	copy(tmpCap, srcCap[:numCap])

	dfs := s.dfs[:0]
	dfs = append(dfs, pikeDFSFrame{pc: pc, undoCap: -1})
	insts := prog.Inst
	visited := s.visited

	for len(dfs) > 0 {
		top := dfs[len(dfs)-1]
		dfs = dfs[:len(dfs)-1]

		if top.undoCap >= 0 {
			tmpCap[top.undoCap] = top.undoVal
			continue
		}

		if visited[top.pc] == gen {
			continue
		}
		visited[top.pc] = gen

		inst := &insts[top.pc]
		switch inst.Op {
		case syntax.InstFail:
			continue
		case syntax.InstNop:
			dfs = append(dfs, pikeDFSFrame{pc: inst.Out, undoCap: -1})
		case syntax.InstEmptyWidth:
			req := syntax.EmptyOp(inst.Arg)
			if (emptyCtx & req) == req {
				dfs = append(dfs, pikeDFSFrame{pc: inst.Out, undoCap: -1})
			}
		case syntax.InstAlt, syntax.InstAltMatch:
			// Push lower-priority branch first so LIFO explores inst.Out first.
			dfs = append(dfs, pikeDFSFrame{pc: inst.Arg, undoCap: -1})
			dfs = append(dfs, pikeDFSFrame{pc: inst.Out, undoCap: -1})
		case syntax.InstCapture:
			slot := int(inst.Arg)
			if slot < numCap {
				dfs = append(dfs, pikeDFSFrame{undoCap: int32(slot), undoVal: tmpCap[slot]})
				tmpCap[slot] = pos
			}
			dfs = append(dfs, pikeDFSFrame{pc: inst.Out, undoCap: -1})
		case syntax.InstMatch, syntax.InstRune, syntax.InstRune1, syntax.InstRuneAny, syntax.InstRuneAnyNotNL:
			idx := len(q)
			q = append(q, top.pc)
			copy(qCaps[idx*numCap:(idx+1)*numCap], tmpCap)
		}
	}
	s.dfs = dfs[:0]
	return q
}

// findSubmatch finds the leftmost-first match of re in src starting at or after
// searchStart. On match, returns true and populates scratch.bestCap[:re.numCap].
// Zero allocations on warm calls.
func (re *compiledRegex) findSubmatch(src []byte, searchStart int, s *pikeScratch, needCaps bool) bool {
	if searchStart > len(src) {
		return false
	}
	if re.startBOF && searchStart > 0 {
		return false
	}

	prog := re.prog
	numInst := len(prog.Inst)
	numCap := 2
	if needCaps {
		numCap = re.numCap
	}
	s.ensure(numInst, numCap)

	pos := searchStart
	if len(re.prefix) > 0 && !re.startBOF {
		idx := bytes.Index(src[pos:], re.prefix)
		if idx < 0 {
			return false
		}
		pos += idx
	}

	prevRune := rune(-1)
	if pos > 0 {
		if src[pos-1] < utf8.RuneSelf {
			prevRune = rune(src[pos-1])
		} else {
			prevRune, _ = utf8.DecodeLastRune(src[:pos])
		}
	}

	queues := s.visited[len(s.visited):cap(s.visited)]
	currQ := queues[:0:numInst]
	nextQ := queues[numInst : numInst : 2*numInst]
	startCap := s.caps[2*numCap : 3*numCap]
	threads := s.caps[3*numCap:]
	n := numInst * numCap
	currCaps, nextCaps := threads[:n:n], threads[n:2*n:2*n]
	bestCap := s.bestCap
	insts := prog.Inst
	startPC := uint32(prog.Start)

	currGen := s.nextGen()
	matched := false

	for {
		// Jump directly to prefix when no active threads exist.
		if len(currQ) == 0 && !matched && len(re.prefix) > 0 && !re.startBOF && pos < len(src) {
			idx := bytes.Index(src[pos:], re.prefix)
			if idx < 0 {
				break
			}
			if idx > 0 {
				pos += idx
				if src[pos-1] < utf8.RuneSelf {
					prevRune = rune(src[pos-1])
				} else {
					prevRune, _ = utf8.DecodeLastRune(src[:pos])
				}
			}
		}

		r := rune(-1)
		width := 0
		if pos < len(src) {
			if b := src[pos]; b < utf8.RuneSelf {
				r = rune(b)
				width = 1
			} else {
				r, width = utf8.DecodeRune(src[pos:])
			}
		}

		var currEmpty syntax.EmptyOp
		if re.hasEmptyWidth {
			currEmpty = syntax.EmptyOpContext(prevRune, r)
		}

		// Add a new leftmost start thread if we haven't matched yet.
		if !matched && (!re.startBOF || pos == 0) {
			for i := 1; i < numCap; i++ {
				startCap[i] = -1
			}
			startCap[0] = pos
			currQ = s.addThread(prog, currQ, currCaps, currGen, startPC, startCap, numCap, pos, currEmpty)
		}

		if len(currQ) == 0 {
			if matched || re.startBOF || pos >= len(src) {
				break
			}
			prevRune = r
			pos += width
			currGen = s.nextGen()
			continue
		}

		nextPos := pos + width
		var nextEmpty syntax.EmptyOp
		if re.hasEmptyWidth {
			nextRune := rune(-1)
			if nextPos < len(src) {
				if b := src[nextPos]; b < utf8.RuneSelf {
					nextRune = rune(b)
				} else {
					nextRune, _ = utf8.DecodeRune(src[nextPos:])
				}
			}
			nextEmpty = syntax.EmptyOpContext(r, nextRune)
		}
		nextGen := s.nextGen()
		nextQ = nextQ[:0]

		for ti, pc := range currQ {
			inst := &insts[pc]
			tCap := currCaps[ti*numCap : (ti+1)*numCap]
			switch inst.Op {
			case syntax.InstMatch:
				copy(bestCap, tCap)
				bestCap[1] = pos
				matched = true
				// Leftmost-first: cut off all lower-priority threads in currQ.
				goto stepDone
			case syntax.InstRune1:
				if r >= 0 {
					if syntax.Flags(inst.Arg)&syntax.FoldCase == 0 {
						if r == inst.Rune[0] {
							nextQ = s.addThread(prog, nextQ, nextCaps, nextGen, inst.Out, tCap, numCap, nextPos, nextEmpty)
						}
					} else if inst.MatchRune(r) {
						nextQ = s.addThread(prog, nextQ, nextCaps, nextGen, inst.Out, tCap, numCap, nextPos, nextEmpty)
					}
				}
			case syntax.InstRune:
				if r >= 0 && inst.MatchRune(r) {
					nextQ = s.addThread(prog, nextQ, nextCaps, nextGen, inst.Out, tCap, numCap, nextPos, nextEmpty)
				}
			case syntax.InstRuneAny:
				if r >= 0 {
					nextQ = s.addThread(prog, nextQ, nextCaps, nextGen, inst.Out, tCap, numCap, nextPos, nextEmpty)
				}
			case syntax.InstRuneAnyNotNL:
				if r >= 0 && r != '\n' {
					nextQ = s.addThread(prog, nextQ, nextCaps, nextGen, inst.Out, tCap, numCap, nextPos, nextEmpty)
				}
			}
		}

	stepDone:
		currQ, nextQ = nextQ, currQ[:0]
		currCaps, nextCaps = nextCaps, currCaps
		currGen = nextGen

		if pos >= len(src) {
			break
		}
		if matched && len(currQ) == 0 {
			break
		}
		prevRune = r
		pos = nextPos
	}

	return matched
}

// match reports whether re matches anywhere in src at 0 allocs/op.
func (re *compiledRegex) match(src []byte, s *pikeScratch) bool {
	return re.findSubmatch(src, 0, s, false)
}

// appendReplacePG executes PostgreSQL regexp_replace(src, re, repl) directly
// into dst at 0 B/op, 0 allocs/op.
func (re *compiledRegex) appendReplacePG(dst, src, repl []byte, s *pikeScratch) ([]byte, error) {
	startLen := len(dst)
	needCaps := bytes.IndexByte(repl, '\\') >= 0
	if re.fastClassPlus && !needCaps {
		return re.appendReplaceFastClassPlus(dst, src, repl, startLen)
	}

	if !re.global {
		if !re.findSubmatch(src, 0, s, needCaps) {
			if len(src) > MaxOutputBytes {
				return dst, ErrOutputLimit
			}
			return append(dst, src...), nil
		}
		caps := s.bestCap
		m0, m1 := caps[0], caps[1]
		if m0 > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src[:m0]...)
		var err error
		dst, err = appendPGReplacement(dst, src, repl, caps, startLen)
		if err != nil {
			return dst, err
		}
		if len(dst)-startLen+(len(src)-m1) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src[m1:]...)
		return dst, nil
	}

	// Global replacement ('g').
	copyPos := 0
	searchPos := 0
	lastMatchEnd := -1

	for searchPos <= len(src) {
		if !re.findSubmatch(src, searchPos, s, needCaps) {
			break
		}
		caps := s.bestCap
		m0, m1 := caps[0], caps[1]

		// Guard against repeating an empty match right at the previous match end.
		if m0 == m1 && m0 == lastMatchEnd {
			if m0 >= len(src) {
				break
			}
			_, w := utf8.DecodeRune(src[m0:])
			searchPos = m0 + w
			continue
		}

		if len(dst)-startLen+(m0-copyPos) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src[copyPos:m0]...)
		var err error
		dst, err = appendPGReplacement(dst, src, repl, caps, startLen)
		if err != nil {
			return dst, err
		}

		copyPos = m1
		lastMatchEnd = m1
		if m0 == m1 {
			if m1 >= len(src) {
				break
			}
			_, w := utf8.DecodeRune(src[m1:])
			if len(dst)-startLen+w > MaxOutputBytes {
				return dst, ErrOutputLimit
			}
			dst = append(dst, src[m1:m1+w]...)
			copyPos = m1 + w
			searchPos = m1 + w
		} else {
			searchPos = m1
		}
	}

	if len(dst)-startLen+(len(src)-copyPos) > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	dst = append(dst, src[copyPos:]...)
	return dst, nil
}

// appendPGReplacement expands PostgreSQL replacement escapes:
//   - \& : full match
//   - \1..\9 : capturing groups 1..9
//   - \\ : literal backslash
func appendPGReplacement(dst, src, repl []byte, caps []int, startLen int) ([]byte, error) {
	if bytes.IndexByte(repl, '\\') < 0 {
		if len(dst)-startLen+len(repl) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, repl...), nil
	}

	i := 0
	for i < len(repl) {
		if repl[i] == '\\' && i+1 < len(repl) {
			c := repl[i+1]
			switch {
			case c == '&':
				seg := src[caps[0]:caps[1]]
				if len(dst)-startLen+len(seg) > MaxOutputBytes {
					return dst, ErrOutputLimit
				}
				dst = append(dst, seg...)
				i += 2
				continue
			case c == '\\':
				if len(dst)-startLen+1 > MaxOutputBytes {
					return dst, ErrOutputLimit
				}
				dst = append(dst, '\\')
				i += 2
				continue
			case c >= '1' && c <= '9':
				g := int(c - '0')
				if 2*g+1 < len(caps) && caps[2*g] >= 0 && caps[2*g+1] >= 0 {
					seg := src[caps[2*g]:caps[2*g+1]]
					if len(dst)-startLen+len(seg) > MaxOutputBytes {
						return dst, ErrOutputLimit
					}
					dst = append(dst, seg...)
				}
				i += 2
				continue
			}
		}
		if len(dst)-startLen+1 > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, repl[i])
		i++
	}
	return dst, nil
}

// appendMatchJSON executes PostgreSQL regexp_match(src, re) directly into dst
// as a JSON array of matched substrings (returning matched=false if no match,
// corresponding to SQL NULL).
// Per PostgreSQL: if the pattern contains capturing parentheses, returns the
// captured groups [g1, g2, ...] (with JSON null for unmatched optional groups);
// otherwise returns a 1-element array containing the full match [m0].
func (re *compiledRegex) appendMatchJSON(dst, src []byte, s *pikeScratch) ([]byte, bool, error) {
	if !re.findSubmatch(src, 0, s, true) {
		return dst, false, nil
	}
	caps := s.bestCap[:re.numCap]
	startLen := len(dst)
	dst = append(dst, '[')
	if re.numCap > 2 {
		for g := 1; 2*g+1 < re.numCap; g++ {
			if g > 1 {
				dst = append(dst, ',')
			}
			c0, c1 := caps[2*g], caps[2*g+1]
			if c0 < 0 || c1 < 0 {
				dst = append(dst, "null"...)
			} else {
				var err error
				dst, err = appendJSONQuotedBytes(dst, src[c0:c1], startLen)
				if err != nil {
					return dst, false, err
				}
			}
		}
	} else {
		var err error
		dst, err = appendJSONQuotedBytes(dst, src[caps[0]:caps[1]], startLen)
		if err != nil {
			return dst, false, err
		}
	}
	dst = append(dst, ']')
	return dst, true, nil
}
