package pgwire

import (
	"fmt"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"math"
	"strconv"
	"strings"
)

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
