package pgwire

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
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
	if sc.CancelErr != nil || sc.Pos >= len(sc.Src) {
		return "", false, false
	}
	if sc.Src[sc.Pos] == '"' {
		name, ok := sc.readDoubleQuoted()
		if !ok || len(name) == 0 {
			return "", true, false
		}
		return name, true, true
	}
	start := sc.Pos
	for sc.Pos < len(sc.Src) {
		if sc.canceledAt(sc.Pos) {
			return "", false, false
		}
		c := sc.Src[sc.Pos]
		valid := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(sc.Pos > start && ((c >= '0' && c <= '9') || c == '$')) || c >= 0x80
		if !valid {
			break
		}
		sc.Pos++
	}
	if sc.Pos == start {
		return "", false, false
	}
	return toLowerASCIIIfNeeded(sc.Src[start:sc.Pos]), false, true
}

func (sc *scanner) signedInt64() (int64, bool, error) {
	sc.skip()
	if sc.CancelErr != nil || sc.Pos >= len(sc.Src) {
		return 0, false, nil
	}
	start := sc.Pos
	if sc.Src[sc.Pos] == '-' || sc.Src[sc.Pos] == '+' {
		sc.Pos++
	}
	digits := sc.Pos
	for sc.Pos < len(sc.Src) && sc.Src[sc.Pos] >= '0' && sc.Src[sc.Pos] <= '9' {
		if sc.canceledAt(sc.Pos) {
			return 0, false, sc.CancelErr
		}
		sc.Pos++
	}
	if sc.Pos == digits {
		sc.Pos = start
		return 0, false, nil
	}
	n, err := strconv.ParseInt(sc.Src[start:sc.Pos], 10, 64)
	if err != nil {
		return 0, true, newError(sqlstateNumericValueOutOfRange, "bigint out of range")
	}
	return n, true, nil
}

func (sc *scanner) peekSignedInt64Start() bool {
	save := sc.Pos
	saveNext := sc.nextCheck
	sc.skip()
	res := false
	if sc.Pos < len(sc.Src) {
		c := sc.Src[sc.Pos]
		if c >= '0' && c <= '9' {
			res = true
		} else if (c == '-' || c == '+') && sc.Pos+1 < len(sc.Src) && sc.Src[sc.Pos+1] >= '0' && sc.Src[sc.Pos+1] <= '9' {
			res = true
		}
	}
	sc.Pos = save
	if sc.CancelErr == nil {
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
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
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
		if sc.CancelErr != nil {
			return nil, sc.CancelErr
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
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
	}
	if sc.Malformed {
		return nil, newError(sqlstateSyntaxError, "unterminated block comment")
	}
	queryText := strings.TrimSpace(sc.Src[sc.Pos:])
	if queryText == "" || queryText == ";" {
		return nil, newError(sqlstateSyntaxError, "DECLARE CURSOR requires a query")
	}
	cmd.query = queryText
	return cmd, nil
}

func parseFetchOrMoveCancelable(src string, isMove bool, check func() error) (*cursorCommand, error) {
	sc := newScanner(src, check)
	lead := sc.word()
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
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
		savePos := sc.Pos
		saveNext := sc.nextCheck
		w := sc.word()
		if sc.CancelErr != nil {
			return nil, sc.CancelErr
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
			sc.Pos = savePos
			sc.nextCheck = saveNext
		}
	}

	// Handle optional FROM / IN only when a cursor name follows.
	savePos := sc.Pos
	saveNext := sc.nextCheck
	prep := sc.word()
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
	}
	if !eqUpperASCII(prep, "FROM") && !eqUpperASCII(prep, "IN") {
		sc.Pos = savePos
		sc.nextCheck = saveNext
	}
	name, _, ok := sc.cursorName()
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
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
	if sc.CancelErr != nil {
		return nil, sc.CancelErr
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

// --- Execution --------------------------------------------------------------

func (s *session) executeDeclare(p *portal, cmd *cursorCommand) error {
	if !cmd.hold && (s.sql == nil || s.sql.State() != sqldriver.SessionInTransaction || s.implicitExtended) {
		return newError(sqlstateNoActiveTransaction,
			"DECLARE CURSOR can only be used in transaction blocks")
	}
	if s.getHoldCursor(cmd.name) != nil {
		return newError(sqlstateDuplicateCursor,
			fmt.Sprintf("cursor %q already exists", cmd.name))
	}
	if s.holdCursors != nil && s.holdCursors.Len() >= maxPortals {
		return newError(sqlstateProgramLimitExceeded,
			fmt.Sprintf("this connection already holds %d cursors", maxPortals))
	}
	inner := cmd.inner
	if inner == nil {
		return newError(sqlstateInternalError, "DECLARE cursor has no prepared query")
	}
	s.invalidateRuntimePortals(p)

	cur := &holdCursor{
		name:       strings.Clone(cmd.name),
		cols:       inner.cols,
		binary:     cmd.binary,
		scrollable: cmd.scrollable,
		hold:       cmd.hold,
		committed:  cmd.hold && (s.sql == nil || s.sql.State() == sqldriver.SessionIdle),
		ncols:      len(inner.cols),
	}

	if err := s.materializeCursor(cur, inner, p.args); err != nil {
		cur.release()
		return err
	}
	if cur.retainedBytes > maxPortalBytes-s.portalBytes {
		cur.release()
		return newError(sqlstateProgramLimitExceeded,
			fmt.Sprintf("cursor %q exceeds the session portal memory limit (%d bytes)", cmd.name, maxPortalBytes))
	}
	s.setHoldCursor(cur)
	_ = s.syncConnMem()
	_ = s.takeCancel()
	s.w.commandComplete("DECLARE CURSOR")
	return nil
}

func (s *session) materializeCursor(cur *holdCursor, inner *prepared, args []any) error {
	rowLimit := tighterResultLimit(int64(s.server.opts.MaxResultRows), s.resultRows)
	byteLimit := tighterResultLimit(s.server.opts.MaxResultBytes, s.resultBytes)
	portalAvail := int64(maxPortalBytes - s.portalBytes)
	if byteLimit == UnlimitedResults || portalAvail < byteLimit {
		byteLimit = portalAvail
	}

	if inner.fixed != nil {
		fixed := inner.fixed
		if fixed.eval != nil {
			fixed = &fixedResult{cols: fixed.cols, rows: fixed.eval(), tag: fixed.tag}
		} else if fixed.discovery != nil || fixed.liveJobs != nil {
			var res *fixedResult
			var err error
			if fixed.liveJobs != nil {
				var ok bool
				res, ok, err = s.virtualCatalogRows(*fixed.liveJobs, false)
				if err == nil && !ok {
					return newError(sqlstateInternalError, "job directory unavailable")
				}
			} else {
				res, err = s.executeDiscovery(fixed.discovery, args)
			}
			if err != nil {
				return err
			}
			fixed = res
		}
		if rowLimit > 0 && int64(fixed.rows.nrows) > rowLimit {
			return newError(sqlstateProgramLimitExceeded,
				fmt.Sprintf("cursor result exceeds row limit (%d)", rowLimit))
		}
		charge := int64(len(cur.name)) + int64(16*cap(fixed.rows.vals)+8*cap(fixed.rows.valid))
		for i, v := range fixed.rows.vals {
			if fixed.rows.isValid(i) {
				charge += int64(len(v))
			}
		}
		if byteLimit >= 0 && charge > byteLimit {
			return newError(sqlstateProgramLimitExceeded,
				fmt.Sprintf("cursor result exceeds byte limit (%d)", byteLimit))
		}
		cur.fixed = fixed
		cur.nrows = fixed.rows.nrows
		cur.ncols = len(fixed.cols)
		cur.cols = fixed.cols
		cur.retainedBytes = int(charge)
		return nil
	}

	if inner.runtime == nil || !inner.runtime.ReturnsRows() {
		return newError(sqlstateSyntaxError, "DECLARE CURSOR query must return rows")
	}
	if len(inner.cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}

	var rows BackendRows
	rows.AllowStreaming(true)
	rows.AllowWireDirect(false)
	if err := inner.runtime.QueryInto(s.operationContext(), args, &rows); err != nil {
		_ = s.takeCancel()
		return s.backendError(err, inner.sql)
	}
	defer func() { _ = rows.Close() }()

	ncols := len(inner.cols)
	cur.ncols = ncols
	cur.colCells = make([][]query.Cell, ncols)
	usedBytes := int64(len(cur.name)) + int64(ncols)*64

	for rows.Next() {
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if rowLimit > 0 && int64(cur.nrows) >= rowLimit {
			return newError(sqlstateProgramLimitExceeded,
				fmt.Sprintf("cursor result exceeds row limit (%d)", rowLimit))
		}
		rowCharge := int64(ncols) * 56
		if byteLimit >= 0 && usedBytes+rowCharge > byteLimit {
			return newError(sqlstateProgramLimitExceeded,
				fmt.Sprintf("cursor result exceeds byte limit (%d)", byteLimit))
		}
		for col := 0; col < ncols; col++ {
			cell := rows.Cell(col)
			cb := query.OwnedCellBytes(cell)
			if byteLimit >= 0 && usedBytes+rowCharge+cb > byteLimit {
				return newError(sqlstateProgramLimitExceeded,
					fmt.Sprintf("cursor result exceeds byte limit (%d)", byteLimit))
			}
			rowCharge += cb
			owned, nextArena := query.OwnCellInto(cur.arena, cell)
			cur.arena = nextArena
			cur.colCells[col] = append(cur.colCells[col], owned)
		}
		usedBytes += rowCharge
		cur.nrows++
	}
	if err := rows.Close(); err != nil {
		return s.backendError(err, inner.sql)
	}
	if usedBytes > math.MaxInt {
		return newError(sqlstateProgramLimitExceeded, "cursor result exceeds memory limit")
	}
	cur.retainedBytes = int(usedBytes)
	return nil
}

// computeFetchPlan resolves PostgreSQL cursor positioning semantics.
// It returns:
//   - start: 1-based row index of the first row to deliver (valid when count > 0)
//   - step: +1 for forward, -1 for backward
//   - count: number of rows to deliver
//   - newPos: cursor position after the operation (1-based in [0, nrows+1])
func computeFetchPlan(cur *holdCursor, dir cursorDirection, rawCount int64) (start, step, count, newPos int, err error) {
	n := cur.nrows
	pos := cur.pos
	if !cur.scrollable {
		switch dir {
		case cursorDirPrior, cursorDirFirst, cursorDirLast, cursorDirAbsolute,
			cursorDirBackward, cursorDirBackwardAll:
			return 0, 0, 0, pos, newError(sqlstateObjectNotInPrereqState, "cursor can only scan forward")
		case cursorDirRelative:
			if rawCount < 0 {
				return 0, 0, 0, pos, newError(sqlstateObjectNotInPrereqState, "cursor can only scan forward")
			}
		case cursorDirForward:
			if rawCount < 0 {
				return 0, 0, 0, pos, newError(sqlstateObjectNotInPrereqState, "cursor can only scan forward")
			}
		}
	}

	clampTarget := func(target int64) (int, int, int, int, error) {
		tp := min(max(target, 0), int64(n)+1)
		if tp == 0 || int(tp) > n {
			return 0, 1, 0, int(tp), nil
		}
		return int(tp), 1, 1, int(tp), nil
	}
	planDir := func(fwd bool) (int, int, int, int, error) {
		step := 1
		if !fwd {
			step = -1
		}
		if rawCount == 0 {
			return 0, step, 0, pos, nil
		}
		if rawCount < 0 {
			fwd = !fwd
			if rawCount == math.MinInt64 {
				rawCount = int64(n) + 1
			} else {
				rawCount = -rawCount
			}
		}
		if fwd {
			return planForward(pos, n, rawCount)
		}
		return planBackward(pos, n, rawCount)
	}

	switch dir {
	case cursorDirNext:
		return planForward(pos, n, 1)
	case cursorDirPrior:
		return planBackward(pos, n, 1)
	case cursorDirFirst:
		if n == 0 {
			return 0, 1, 0, 1, nil
		}
		return 1, 1, 1, 1, nil
	case cursorDirLast:
		if n == 0 {
			return 0, 1, 0, 0, nil
		}
		return n, 1, 1, n, nil
	case cursorDirAbsolute:
		if rawCount == 0 {
			return 0, 1, 0, 0, nil
		}
		if rawCount > 0 {
			return clampTarget(rawCount)
		}
		if rawCount < -int64(n)-1 {
			return clampTarget(0)
		}
		return clampTarget(int64(n) + 1 + rawCount)
	case cursorDirRelative:
		if rawCount == 0 {
			if pos >= 1 && pos <= n {
				return pos, 1, 1, pos, nil
			}
			return 0, 1, 0, pos, nil
		}
		var target int64
		if rawCount > 0 {
			target = int64(pos) + min(rawCount, int64(n)+1-int64(pos))
		} else {
			target = int64(pos) + max(rawCount, -int64(pos))
		}
		return clampTarget(target)
	case cursorDirForwardAll:
		return planForward(pos, n, int64(n)+1)
	case cursorDirBackwardAll:
		return planBackward(pos, n, int64(n)+1)
	case cursorDirForward:
		return planDir(true)
	case cursorDirBackward:
		return planDir(false)
	default:
		return 0, 1, 0, pos, nil
	}
}

func planForward(pos, n int, req int64) (start, step, count, newPos int, err error) {
	if pos > n {
		return 0, 1, 0, n + 1, nil
	}
	s := pos + 1
	avail := int64(n - s + 1)
	if req > avail {
		return s, 1, int(avail), n + 1, nil
	}
	return s, 1, int(req), s + int(req) - 1, nil
}

func planBackward(pos, n int, req int64) (start, step, count, newPos int, err error) {
	if pos <= 0 {
		return 0, -1, 0, 0, nil
	}
	s := pos - 1
	avail := int64(s)
	if req > avail {
		return s, -1, int(avail), 0, nil
	}
	return s, -1, int(req), s - int(req) + 1, nil
}

func (s *session) executeFetchOrMove(p *portal, cmd *cursorCommand) error {
	cur := s.getHoldCursor(cmd.name)
	if cur == nil {
		return newError(sqlstateInvalidCursorName,
			fmt.Sprintf("cursor %q does not exist", cmd.name))
	}
	start, step, count, newPos, err := computeFetchPlan(cur, cmd.dir, cmd.count)
	if err != nil {
		return err
	}
	if cmd.isMove {
		cur.pos = newPos
		_ = s.takeCancel()
		var buf [32]byte
		s.w.commandComplete(string(strconv.AppendInt(append(buf[:0], "MOVE "...), int64(count), 10)))
		return nil
	}

	formats := p.formats
	if cur.binary && len(formats) == 0 {
		formats = singleBinaryFormat
	}
	if p == s.simplePortal && len(cur.cols) != 0 {
		frame, err := encodeRowDescriptionFrame(nil, cur.cols, formats)
		if err != nil {
			return err
		}
		s.w.write(frame)
	}

	if cur.fixed != nil {
		ncols := cur.fixed.rows.ncols
		for i := 0; i < count; i++ {
			if s.takeCancel() {
				return s.queryCanceledError()
			}
			rowIdx := start - 1 + i*step
			off := rowIdx * ncols
			if err := s.w.fixedRow(cur.fixed.cols, cur.fixed.rows.vals[off:off+ncols], cur.fixed.rows.valid, off, formats); err != nil {
				return err
			}
		}
	} else if count > 0 {
		e := &s.rows
		e.reset(cur.cols, formats)
		defer e.release()
		if step == 1 {
			fromRow := start - 1
			for col := range cur.cols {
				e.cols[col].cells = cur.colCells[col][fromRow : fromRow+count]
			}
			for at := 0; at < count; {
				if s.takeCancel() {
					return s.queryCanceledError()
				}
				var encErr error
				nextAt := at
				s.w.out, nextAt, encErr = e.appendRows(s.w.out, at, count, retainedBuffer)
				if encErr != nil {
					return encErr
				}
				if nextAt == at {
					if err := s.w.flush(); err != nil {
						return err
					}
					continue
				}
				at = nextAt
			}
		} else {
			for i := 0; i < count; i++ {
				if s.takeCancel() {
					return s.queryCanceledError()
				}
				rowIdx := start - 1 - i
				for col := range cur.cols {
					e.cols[col].cells = cur.colCells[col][rowIdx : rowIdx+1]
				}
				var encErr error
				nextAt := 0
				s.w.out, nextAt, encErr = e.appendRows(s.w.out, 0, 1, retainedBuffer)
				if encErr != nil {
					return encErr
				}
				if nextAt == 0 {
					if err := s.w.flush(); err != nil {
						return err
					}
					s.w.out, nextAt, encErr = e.appendRows(s.w.out, 0, 1, retainedBuffer)
					if encErr != nil {
						return encErr
					}
				}
			}
		}
	}

	cur.pos = newPos
	_ = s.takeCancel()
	var buf [32]byte
	s.w.commandComplete(string(strconv.AppendInt(append(buf[:0], "FETCH "...), int64(count), 10)))
	return nil
}

func (s *session) executeClose(cmd *cursorCommand) error {
	if cmd.all {
		s.closeAllHoldCursors()
		// Also close any procedure-exported refcursors inside an active transaction.
		if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
			if rt, err := s.sql.Prepare(s.operationContext(), "CLOSE ALL"); err == nil {
				_, _ = rt.Exec(s.operationContext(), nil)
				_ = rt.Close()
			}
		}
		_ = s.takeCancel()
		s.w.commandComplete("CLOSE CURSOR")
		return nil
	}
	if _, ok := s.deleteHoldCursor(cmd.name); ok {
		_ = s.syncConnMem()
		_ = s.takeCancel()
		s.w.commandComplete("CLOSE CURSOR")
		return nil
	}
	// Check procedure-exported refcursors.
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		if rt, err := s.sql.Prepare(s.operationContext(), "CLOSE "+quoteIdentPG(cmd.name)); err == nil {
			_, execErr := rt.Exec(s.operationContext(), nil)
			_ = rt.Close()
			if execErr == nil {
				_ = s.takeCancel()
				s.w.commandComplete("CLOSE CURSOR")
				return nil
			}
		}
	}
	return newError(sqlstateInvalidCursorName,
		fmt.Sprintf("cursor %q does not exist", cmd.name))
}

func quoteIdentPG(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
