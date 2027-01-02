package pgwire

import (
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// tryFusedBindExecuteSyncRaw fuses a raw Bind body + buffered
// (Describe(P)+)Execute(0)+Sync — and any consecutive eligible frames already
// sitting in the session read buffer up to pipeReadMaxBatch — straight into one
// coalesced reply buffer with one cancel window, minimal atomic cancel checks,
// statement-pointer reuse, and zero heap allocations.
//
// Returns handled=false with zero bytes emitted and reader state unchanged on
// any malformed frame or ineligible first statement.
func (s *session) tryFusedBindExecuteSyncRaw(body []byte) (bool, error) {
	if !s.fusedIdle(false, false) {
		return false, nil
	}
	tail, ok := s.peekFusedTail()
	if !ok {
		return false, nil
	}
	tailLen, describe := fusedSelectTail(tail)
	if tailLen == 0 {
		return false, nil
	}
	var view pgBindView
	name, stmt, params, nParams, resultFormats, ok := s.resolveFusedSelectStmt(body, &view, nil, nil)
	if ok {
		return s.execFusedReadBurst(tail, tailLen, describe, name, stmt, params, nParams, resultFormats)
	}
	// Text and binary params may borrow the receive buffer, including
	// on a partial decode. Release them before handing the buffer back.
	defer clear(s.fusedFlusher.wireParams[:])
	name, stmt, nArgs, resultFormats, ok := s.resolveFusedParamsSelectStmt(body, &view, nil, nil, &s.fusedFlusher.wireParams)
	if !ok {
		return false, nil
	}
	return s.execFusedParamsReadBurst(tail, tailLen, describe, name, stmt, nArgs, resultFormats)
}

func (s *session) execFusedReadBurst(
	tail []byte,
	firstTailLen int,
	describe bool,
	name []byte,
	stmt *prepared,
	params [2]int64,
	nParams int,
	resultFormats []int16,
) (bool, error) {
	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return false, nil
	}
	stats, burstStart := s.stmtStatsStart()
	var statStmts [pipeReadMaxBatch]*prepared
	var statRows [pipeReadMaxBatch]int64

	f := &s.fusedFlusher
	if f.fn == nil {
		f.fn = f.flush
	}
	f.s = s
	f.sent = false

	w := s.w
	base := len(w.out)
	consumed := 0
	executed := 0
	sentAny := false
	frameUsed := firstTailLen
	var view pgBindView

	for {
		if executed > 0 {
			if executed >= pipeReadMaxBatch || s.queryCancel.Canceled() || s.notifyPending.Load() || w.available() < 256 {
				break
			}
			nextBody, nextRest, ok := sliceBindFrame(tail[consumed:])
			if !ok {
				break
			}
			nextTail, nextDescribe := fusedSelectTail(nextRest)
			if nextTail == 0 {
				break
			}
			nextName, nextStmt, nextParams, nextNParams, nextFormats, ok := s.resolveFusedSelectStmt(
				nextBody, &view, name, stmt,
			)
			if !ok {
				break
			}
			name, stmt = nextName, nextStmt
			params, nParams, resultFormats, describe = nextParams, nextNParams, nextFormats, nextDescribe
			frameUsed = 5 + len(nextBody) + nextTail
		}

		var desc []byte
		if describe {
			var derr error
			desc, derr = stmt.rowDescription(resultFormats)
			if derr != nil {
				if executed == 0 {
					return s.abortFusedReadBurst(f, false)
				}
				break
			}
		}

		frameStart := len(w.out)
		// Pre-place BindComplete (and RowDescription when Describe(P) was sent)
		// right before DataRows so every frame stays contiguous in w.out.
		dst := append(w.out, pipelineBindComplete[:]...)
		if len(desc) != 0 {
			dst = append(dst, desc...)
		}
		written, rows, handled, werr := stmt.directWriter.WriteDirectPGv3Int64(
			s.operationContext(),
			dst,
			stmt.directColOIDs,
			resultFormats,
			params,
			nParams,
			f.fn,
		)
		sentAny = f.sent
		w.out = written
		if !handled {
			if sentAny {
				return s.finishFusedPartialError(f, consumed+frameUsed, newError(sqlstateInternalError, "direct wire encoding aborted after partial flush"), stmt.sql)
			}
			w.out = w.out[:frameStart]
			if executed == 0 {
				return s.abortFusedReadBurst(f, false)
			}
			break
		}
		if werr != nil && !sentAny {
			w.out = w.out[:frameStart]
			if executed == 0 {
				return s.abortFusedReadBurst(f, true)
			}
			break
		}
		if werr != nil && sentAny {
			return s.finishFusedPartialError(f, consumed+frameUsed, werr, stmt.sql)
		}

		w.out = appendFusedCommandCompleteSelect(w.out, rows)
		w.out = append(w.out, frameReadyIdle[:]...)
		consumed += frameUsed
		if stats != nil {
			statStmts[executed] = stmt
			statRows[executed] = rows
		}
		executed++
		if sentAny {
			break
		}
	}

	f.reset()

	// Replace any lingering unnamed portal cleanly, matching PostgreSQL Bind.
	s.replaceUnnamedPortal()
	s.r.advancePending(consumed)
	_ = s.takeCancel()

	if stats != nil {
		each := time.Since(burstStart) / time.Duration(executed)
		for i := range executed {
			stats.recordForPreparedShard(statStmts[i], s.database, s.user, uint64(s.pid), each, statRows[i])
		}
	}

	return s.flushFusedReadBurst(base, sentAny)
}

func (s *session) execFusedParamsReadBurst(
	tail []byte,
	firstTailLen int,
	describe bool,
	name []byte,
	stmt *prepared,
	nArgs int,
	resultFormats []int16,
) (bool, error) {
	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return false, nil
	}
	stats, burstStart := s.stmtStatsStart()
	var statStmts [pipeReadMaxBatch]*prepared
	var statRows [pipeReadMaxBatch]int64

	f := &s.fusedFlusher
	if f.fn == nil {
		f.fn = f.flush
	}
	f.s = s
	f.sent = false

	w := s.w
	base := len(w.out)
	consumed := 0
	executed := 0
	sentAny := false
	frameUsed := firstTailLen
	var view pgBindView

	for {
		if executed > 0 {
			if executed >= pipeReadMaxBatch || s.queryCancel.Canceled() || s.notifyPending.Load() || w.available() < 256 {
				break
			}
			nextBody, nextRest, ok := sliceBindFrame(tail[consumed:])
			if !ok {
				break
			}
			nextTail, nextDescribe := fusedSelectTail(nextRest)
			if nextTail == 0 {
				break
			}
			nextName, nextStmt, nextArgs, nextFormats, ok := s.resolveFusedParamsSelectStmt(
				nextBody, &view, name, stmt, &f.wireParams,
			)
			if !ok {
				break
			}
			name, stmt = nextName, nextStmt
			nArgs, resultFormats, describe = nextArgs, nextFormats, nextDescribe
			frameUsed = 5 + len(nextBody) + nextTail
		}

		var desc []byte
		if describe {
			var derr error
			desc, derr = stmt.rowDescription(resultFormats)
			if derr != nil {
				if executed == 0 {
					return s.abortFusedReadBurst(f, false)
				}
				break
			}
		}

		frameStart := len(w.out)
		dst := append(w.out, pipelineBindComplete[:]...)
		if len(desc) != 0 {
			dst = append(dst, desc...)
		}
		written, rows, handled, werr := stmt.paramsWriter.WriteDirectPGv3Params(
			s.operationContext(),
			dst,
			stmt.directColOIDs,
			resultFormats,
			&f.wireParams,
			nArgs,
			f.fn,
		)
		sentAny = f.sent
		w.out = written
		if !handled {
			if sentAny {
				return s.finishFusedPartialError(f, consumed+frameUsed, newError(sqlstateInternalError, "direct wire encoding aborted after partial flush"), stmt.sql)
			}
			w.out = w.out[:frameStart]
			if executed == 0 {
				return s.abortFusedReadBurst(f, false)
			}
			break
		}
		if werr != nil && !sentAny {
			w.out = w.out[:frameStart]
			if executed == 0 {
				return s.abortFusedReadBurst(f, true)
			}
			break
		}
		if werr != nil && sentAny {
			return s.finishFusedPartialError(f, consumed+frameUsed, werr, stmt.sql)
		}

		w.out = appendFusedCommandCompleteSelect(w.out, rows)
		w.out = append(w.out, frameReadyIdle[:]...)
		consumed += frameUsed
		if stats != nil {
			statStmts[executed] = stmt
			statRows[executed] = rows
		}
		executed++
		if sentAny {
			break
		}
	}

	f.reset()
	s.replaceUnnamedPortal()
	s.r.advancePending(consumed)
	_ = s.takeCancel()

	if stats != nil {
		each := time.Since(burstStart) / time.Duration(executed)
		for i := range executed {
			stats.recordForPreparedShard(statStmts[i], s.database, s.user, uint64(s.pid), each, statRows[i])
		}
	}
	return s.flushFusedReadBurst(base, sentAny)
}

func (s *session) finishFusedPartialError(f *fusedBESFlusher, consumed int, err error, sql string) (bool, error) {
	f.reset()
	s.w.out = s.w.out[:0]
	_ = s.takeCancel()
	pg := s.backendError(err, sql)
	s.r.advancePending(consumed)
	s.replaceUnnamedPortal()
	s.w.errorResponse(pg)
	if pg.severity == "FATAL" {
		_ = s.flush()
		s.endCancelable()
		return true, pg
	}
	s.writeReadyForQuery()
	ferr := s.flush()
	s.endCancelable()
	return true, ferr
}

func (s *session) abortFusedReadBurst(f *fusedBESFlusher, takeCancel bool) (bool, error) {
	f.reset()
	if takeCancel {
		_ = s.takeCancel()
	}
	s.endCancelable()
	return false, nil
}

func (s *session) flushFusedReadBurst(base int, sentAny bool) (bool, error) {
	w := s.w
	flushBase := base
	if sentAny {
		flushBase = 0
	}
	if len(w.out) > flushBase {
		w.sent += int64(len(w.out) - flushBase)
	}

	s.endCancelable()
	pipelineWait := !sentAny && s.r.hasBufferedSyncOrFlush() && w.available() >= 256 && !s.failed
	if pipelineWait {
		return true, nil
	}
	if !s.notifyPending.Load() {
		return true, w.flush()
	}
	return true, s.flush()
}

// tryFusedBindExecuteSyncInline executes one complete fused
// Bind+Execute(0)+Sync read-only SELECT directly against raw bindBody into dst
// without touching bufio.Reader or bufio.Writer.
//
// It strictly declines (returning dst unchanged and handled=false) for any
// write DML, non-idle state, pending notifications, active error state,
// malformed frame, missing statement, non-scalar/NULL param, or result set
// requiring a streaming flush.
func (s *session) tryFusedBindExecuteSyncInline(bindBody, dst []byte, describe bool) ([]byte, bool) {
	if !s.fusedIdle(false, true) {
		return dst, false
	}
	var view pgBindView
	_, stmt, params, nParams, resultFormats, ok := s.resolveFusedSelectStmt(bindBody, &view, nil, nil)
	if ok {
		out, ok := s.appendDirectRows(append(dst, pipelineBindComplete[:]...), stmt, params, nParams, resultFormats, describe)
		if !ok {
			return dst, false
		}
		// Match PostgreSQL Bind: replace any lingering unnamed portal.
		s.replaceUnnamedPortal()
		return out, true
	}
	// Text and binary params may borrow the receive buffer, including
	// on a partial decode. Release them before handing the buffer back.
	defer clear(s.fusedFlusher.wireParams[:])
	_, stmt, nArgs, resultFormats, ok := s.resolveFusedParamsSelectStmt(bindBody, &view, nil, nil, &s.fusedFlusher.wireParams)
	if !ok {
		return dst, false
	}
	out, ok := s.appendDirectParamsRows(append(dst, pipelineBindComplete[:]...), stmt, &s.fusedFlusher.wireParams, nArgs, resultFormats, describe)
	if !ok {
		return dst, false
	}
	s.replaceUnnamedPortal()
	return out, true
}

// appendDirectRows runs stmt if the backend can answer it at once, and appends
// its rows, with their description if describe is set, CommandComplete and
// ReadyForQuery to dst.
func (s *session) appendDirectRows(dst []byte, stmt *prepared, params [2]int64, nParams int, formats []int16, describe bool) ([]byte, bool) {
	if stmt.directWriter == nil || len(stmt.directColOIDs) == 0 {
		return dst, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, false
	}
	stats, execStart := s.stmtStatsStart()
	out := dst
	if describe {
		description, err := stmt.rowDescription(formats)
		if err != nil {
			return dst, false
		}
		out = append(out, description...)
	}
	out, rows, handled, err := stmt.directWriter.WriteDirectPGv3Int64(
		s.operationContext(), out, stmt.directColOIDs, formats, params, nParams, inlineRejectFlush,
	)
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, false
	}
	if stats != nil {
		s.server.recordStatementStatForPrepared(stmt, s.database, s.user, time.Since(execStart), rows)
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return appendReadyForQuery(out, s.transactionStatus()), true
}

func (s *session) appendDirectParamsRows(
	dst []byte,
	stmt *prepared,
	params *[sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam,
	nArgs int,
	formats []int16,
	describe bool,
) ([]byte, bool) {
	if len(stmt.directColOIDs) == 0 {
		return dst, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, false
	}
	stats, execStart := s.stmtStatsStart()
	out := dst
	if describe {
		description, err := stmt.rowDescription(formats)
		if err != nil {
			return dst, false
		}
		out = append(out, description...)
	}
	out, rows, handled, err := stmt.paramsWriter.WriteDirectPGv3Params(
		s.operationContext(), out, stmt.directColOIDs, formats, params, nArgs, inlineRejectFlush,
	)
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, false
	}
	if stats != nil {
		s.server.recordStatementStatForPrepared(stmt, s.database, s.user, time.Since(execStart), rows)
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return appendReadyForQuery(out, s.transactionStatus()), true
}
