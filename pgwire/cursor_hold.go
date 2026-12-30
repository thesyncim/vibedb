package pgwire

import (
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"strconv"
	"strings"
)

type cursorDirection uint8

const (
	cursorDirNext cursorDirection = iota
	cursorDirPrior
	cursorDirFirst
	cursorDirLast
	cursorDirAbsolute
	cursorDirRelative
	cursorDirForward
	cursorDirBackward
	cursorDirForwardAll
	cursorDirBackwardAll
)

type cursorCommand struct {
	name       string
	query      string
	dir        cursorDirection
	count      int64
	binary     bool
	scrollable bool
	hold       bool
	isMove     bool
	all        bool
	inner      *prepared
}

type holdCursor struct {
	name          string
	serial        uint64
	cols          []column
	binary        bool
	scrollable    bool
	hold          bool
	committed     bool
	pos           int // 1-based: 0 before first, 1..nrows on row, nrows+1 after last
	nrows         int
	ncols         int
	colCells      [][]query.Cell // column-major detached cells when fixed == nil
	arena         []byte
	fixed         *fixedResult
	retainedBytes int
}

type cursorSavepoint struct {
	name string
	mark uint64
}

var singleBinaryFormat = []int16{formatBinary}

func (p *prepared) cursorFormats() []int16 {
	if p != nil && p.cursor != nil && p.cursor.binary {
		return singleBinaryFormat
	}
	return nil
}

func (s *session) getHoldCursor(name string) *holdCursor {
	if s == nil || s.holdCursors == nil {
		return nil
	}
	c, ok := s.holdCursors.Get(byteview.Bytes(name))
	if !ok {
		return nil
	}
	return c
}

func (s *session) setHoldCursor(c *holdCursor) {
	if s.holdCursors == nil {
		s.holdCursors = bytemap.NewTable[*holdCursor](4)
	}
	s.holdCursorSerial++
	c.serial = s.holdCursorSerial
	s.holdCursors.PutString(c.name, c)
	s.portalBytes += c.retainedBytes
}

func (s *session) deleteHoldCursor(name string) (*holdCursor, bool) {
	if s.holdCursors == nil {
		return nil, false
	}
	c, ok := s.holdCursors.Get(byteview.Bytes(name))
	if !ok {
		return nil, false
	}
	s.holdCursors.Delete(byteview.Bytes(name))
	s.portalBytes -= c.retainedBytes
	c.release()
	if s.holdCursors.Len() == 0 && s.holdCursors.ArenaBytes() > retainedBuffer {
		s.holdCursors = nil
	}
	return c, true
}

func (c *holdCursor) release() {
	for i := range c.colCells {
		clear(c.colCells[i])
		c.colCells[i] = nil
	}
	c.colCells = nil
	c.arena = nil
	c.fixed = nil
	c.cols = nil
	c.nrows = 0
	c.retainedBytes = 0
}

func (s *session) pruneHoldCursors(dropSavepoints, resetTable bool, fn func(*holdCursor) (drop, changed bool)) {
	if s.holdCursors == nil {
		if dropSavepoints {
			s.holdCursorSavepoints = nil
		}
		return
	}
	changed := false
	s.holdCursors.Iterate(func(key []byte, c *holdCursor) bool {
		drop, did := fn(c)
		if drop {
			s.holdCursors.Delete(key)
			s.portalBytes -= c.retainedBytes
			c.release()
		}
		changed = changed || drop || did
		return true
	})
	if resetTable {
		s.holdCursors.Reset()
		if s.holdCursors.ArenaBytes() > retainedBuffer {
			s.holdCursors = nil
		}
	}
	if dropSavepoints {
		s.holdCursorSavepoints = nil
	}
	if changed {
		_ = s.syncConnMem()
	}
}

func (s *session) closeAllHoldCursors() {
	s.pruneHoldCursors(true, true, func(c *holdCursor) (bool, bool) {
		s.portalBytes -= c.retainedBytes
		c.release()
		return false, true
	})
}

func (s *session) commitHoldCursors() {
	s.pruneHoldCursors(true, false, func(c *holdCursor) (bool, bool) {
		if !c.hold {
			return true, false
		}
		if !c.committed {
			c.committed = true
			if !c.scrollable && c.pos > c.nrows && c.retainedBytes > 0 {
				s.portalBytes -= c.retainedBytes
				c.release()
				c.pos = 1
				return false, true
			}
		}
		return false, false
	})
}

func (s *session) rollbackHoldCursors() {
	s.pruneHoldCursors(true, false, func(c *holdCursor) (bool, bool) {
		return !c.hold || !c.committed, false
	})
}

func (s *session) recordHoldCursorSavepoint(name string) {
	s.holdCursorSavepoints = append(s.holdCursorSavepoints, cursorSavepoint{
		name: name,
		mark: s.holdCursorSerial,
	})
}

func (s *session) releaseHoldCursorSavepoint(name string) {
	for i := len(s.holdCursorSavepoints) - 1; i >= 0; i-- {
		if s.holdCursorSavepoints[i].name == name {
			s.holdCursorSavepoints = s.holdCursorSavepoints[:i]
			return
		}
	}
}

func (s *session) rollbackHoldCursorSavepoint(name string) {
	mark := uint64(0)
	found := -1
	for i := len(s.holdCursorSavepoints) - 1; i >= 0; i-- {
		if s.holdCursorSavepoints[i].name == name {
			mark, found = s.holdCursorSavepoints[i].mark, i
			break
		}
	}
	if found < 0 {
		return
	}
	s.holdCursorSavepoints = s.holdCursorSavepoints[:found+1]
	s.pruneHoldCursors(false, false, func(c *holdCursor) (bool, bool) {
		return c.serial > mark && !c.committed, false
	})
}

// --- Parsing ----------------------------------------------------------------

func (sc *scanner) cursorName() (name string, quoted bool, ok bool) {
	sc.skip()
	if sc.cancelErr != nil || sc.pos >= len(sc.src) {
		return "", false, false
	}
	if sc.src[sc.pos] == '"' {
		name, ok := sc.readDoubleQuoted()
		if !ok || len(name) == 0 {
			return "", true, false
		}
		return name, true, true
	}
	start := sc.pos
	for sc.pos < len(sc.src) {
		if sc.canceledAt(sc.pos) {
			return "", false, false
		}
		c := sc.src[sc.pos]
		valid := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(sc.pos > start && ((c >= '0' && c <= '9') || c == '$')) || c >= 0x80
		if !valid {
			break
		}
		sc.pos++
	}
	if sc.pos == start {
		return "", false, false
	}
	return toLowerASCIIIfNeeded(sc.src[start:sc.pos]), false, true
}

func (sc *scanner) signedInt64() (int64, bool, error) {
	sc.skip()
	if sc.cancelErr != nil || sc.pos >= len(sc.src) {
		return 0, false, nil
	}
	start := sc.pos
	if sc.src[sc.pos] == '-' || sc.src[sc.pos] == '+' {
		sc.pos++
	}
	digits := sc.pos
	for sc.pos < len(sc.src) && sc.src[sc.pos] >= '0' && sc.src[sc.pos] <= '9' {
		if sc.canceledAt(sc.pos) {
			return 0, false, sc.cancelErr
		}
		sc.pos++
	}
	if sc.pos == digits {
		sc.pos = start
		return 0, false, nil
	}
	n, err := strconv.ParseInt(sc.src[start:sc.pos], 10, 64)
	if err != nil {
		return 0, true, newError(sqlstateNumericValueOutOfRange, "bigint out of range")
	}
	return n, true, nil
}

func (sc *scanner) peekSignedInt64Start() bool {
	save := sc.pos
	saveNext := sc.nextCheck
	sc.skip()
	res := false
	if sc.pos < len(sc.src) {
		c := sc.src[sc.pos]
		if c >= '0' && c <= '9' {
			res = true
		} else if (c == '-' || c == '+') && sc.pos+1 < len(sc.src) && sc.src[sc.pos+1] >= '0' && sc.src[sc.pos+1] <= '9' {
			res = true
		}
	}
	sc.pos = save
	if sc.cancelErr == nil {
		sc.nextCheck = saveNext
	}
	return res
}

func parseDeclareCancelable(src string, check func() error) (*cursorCommand, error) {
	sc := newScanner(src, check)
	if !eqUpperASCII(sc.word(), "DECLARE") {
		return nil, newError(sqlstateSyntaxError, "expected DECLARE")
	}
	name, _, ok := sc.cursorName()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	if !ok {
		return nil, newError(sqlstateSyntaxError, "DECLARE requires a cursor name")
	}
	cmd := &cursorCommand{
		name:       name,
		scrollable: true,
	}
	seenScroll, seenNoScroll := false, false
	for {
		w := sc.word()
		if sc.cancelErr != nil {
			return nil, sc.cancelErr
		}
		switch {
		case eqUpperASCII(w, "CURSOR"):
			goto afterCursor
		case eqUpperASCII(w, "BINARY"):
			cmd.binary = true
		case eqUpperASCII(w, "INSENSITIVE"), eqUpperASCII(w, "ASENSITIVE"):
			// Materialized cursors are naturally insensitive.
		case eqUpperASCII(w, "SCROLL"):
			if seenNoScroll {
				return nil, newError(sqlstateSyntaxError, "conflicting SCROLL and NO SCROLL options")
			}
			seenScroll = true
			cmd.scrollable = true
		case eqUpperASCII(w, "NO"):
			if !eqUpperASCII(sc.word(), "SCROLL") {
				return nil, newError(sqlstateSyntaxError, "NO must be followed by SCROLL")
			}
			if seenScroll {
				return nil, newError(sqlstateSyntaxError, "conflicting SCROLL and NO SCROLL options")
			}
			seenNoScroll = true
			cmd.scrollable = false
		default:
			return nil, newError(sqlstateSyntaxError, "expected CURSOR in DECLARE statement")
		}
	}
afterCursor:
	next := sc.peekWord()
	if eqUpperASCII(next, "WITH") || eqUpperASCII(next, "WITHOUT") {
		withWord := sc.word()
		if !eqUpperASCII(sc.word(), "HOLD") {
			return nil, newError(sqlstateSyntaxError, "WITH/WITHOUT must be followed by HOLD")
		}
		cmd.hold = eqUpperASCII(withWord, "WITH")
	}
	if !eqUpperASCII(sc.word(), "FOR") {
		return nil, newError(sqlstateSyntaxError, "expected FOR in DECLARE CURSOR statement")
	}
	sc.skip()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	if sc.malformed {
		return nil, newError(sqlstateSyntaxError, "unterminated block comment")
	}
	queryText := strings.TrimSpace(sc.src[sc.pos:])
	if queryText == "" || queryText == ";" {
		return nil, newError(sqlstateSyntaxError, "DECLARE CURSOR requires a query")
	}
	cmd.query = queryText
	return cmd, nil
}

func parseFetchOrMoveCancelable(src string, isMove bool, check func() error) (*cursorCommand, error) {
	sc := newScanner(src, check)
	lead := sc.word()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	want := "FETCH"
	if isMove {
		want = "MOVE"
	}
	if !eqUpperASCII(lead, want) {
		return nil, newError(sqlstateSyntaxError, "expected "+want)
	}
	cmd := &cursorCommand{
		dir:    cursorDirNext,
		count:  1,
		isMove: isMove,
	}

	// Parse optional direction.
	if sc.peekSignedInt64Start() {
		n, _, err := sc.signedInt64()
		if err != nil {
			return nil, err
		}
		cmd.dir = cursorDirForward
		cmd.count = n
	} else {
		savePos := sc.pos
		saveNext := sc.nextCheck
		w := sc.word()
		if sc.cancelErr != nil {
			return nil, sc.cancelErr
		}
		switch {
		case eqUpperASCII(w, "NEXT"):
			cmd.dir, cmd.count = cursorDirNext, 1
		case eqUpperASCII(w, "PRIOR"):
			cmd.dir, cmd.count = cursorDirPrior, 1
		case eqUpperASCII(w, "FIRST"):
			cmd.dir, cmd.count = cursorDirFirst, 1
		case eqUpperASCII(w, "LAST"):
			cmd.dir, cmd.count = cursorDirLast, 1
		case eqUpperASCII(w, "ABSOLUTE"), eqUpperASCII(w, "RELATIVE"):
			n, ok, err := sc.signedInt64()
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, newError(sqlstateSyntaxError, strings.ToUpper(w)+" requires an integer count")
			}
			cmd.dir, cmd.count = cursorDirAbsolute, n
			if eqUpperASCII(w, "RELATIVE") {
				cmd.dir = cursorDirRelative
			}
		case eqUpperASCII(w, "ALL"):
			cmd.dir = cursorDirForwardAll
		case eqUpperASCII(w, "FORWARD"), eqUpperASCII(w, "BACKWARD"):
			fwd := eqUpperASCII(w, "FORWARD")
			if eqUpperASCII(sc.peekWord(), "ALL") {
				sc.word()
				if fwd {
					cmd.dir = cursorDirForwardAll
				} else {
					cmd.dir = cursorDirBackwardAll
				}
			} else if sc.peekSignedInt64Start() {
				n, _, err := sc.signedInt64()
				if err != nil {
					return nil, err
				}
				cmd.count = n
				if fwd {
					cmd.dir = cursorDirForward
				} else {
					cmd.dir = cursorDirBackward
				}
			} else {
				cmd.count = 1
				if fwd {
					cmd.dir = cursorDirForward
				} else {
					cmd.dir = cursorDirBackward
				}
			}
		default:
			// Not a direction keyword; rewind so it is parsed as FROM/IN or cursor name.
			sc.pos = savePos
			sc.nextCheck = saveNext
		}
	}

	// Handle optional FROM / IN only when a cursor name follows.
	savePos := sc.pos
	saveNext := sc.nextCheck
	prep := sc.word()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	if !eqUpperASCII(prep, "FROM") && !eqUpperASCII(prep, "IN") {
		sc.pos = savePos
		sc.nextCheck = saveNext
	}
	name, _, ok := sc.cursorName()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	if !ok {
		return nil, newError(sqlstateSyntaxError, want+" requires a cursor name")
	}
	if !sc.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed "+want+" command")
	}
	cmd.name = name
	return cmd, nil
}

func parseCloseCancelable(src string, check func() error) (*cursorCommand, error) {
	sc := newScanner(src, check)
	if !eqUpperASCII(sc.word(), "CLOSE") {
		return nil, newError(sqlstateSyntaxError, "expected CLOSE")
	}
	name, quoted, ok := sc.cursorName()
	if sc.cancelErr != nil {
		return nil, sc.cancelErr
	}
	if !ok {
		return nil, newError(sqlstateSyntaxError, "CLOSE requires a cursor name or ALL")
	}
	if !sc.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed CLOSE command")
	}
	return &cursorCommand{
		name: name,
		all:  !quoted && name == "all",
	}, nil
}
