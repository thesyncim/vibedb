package pgwire

import (
	"bytes"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// fusedNoData answers the Describe of a portal that returns no rows.
var fusedNoData = [5]byte{msgNoData, 0, 0, 0, 4}

// writeRun is a run of writes by one prepared statement that the backend made
// durable together. s.fusedFlusher has what became of each of them.
type writeRun struct {
	stmt     *prepared
	kind     sqlast.Kind
	n        int  // how many
	used     int  // bytes of the messages after the first Bind
	parsed   bool // each has its own Parse
	describe bool // the client asked for the description of each portal
}

// configureDirectWrites resolves optional capabilities before the statement
// is published. Repeated type assertions can allocate runtime cache entries
// on a later write even after thousands of allocation-free executions.
func (p *prepared) configureDirectWrites() {
	switch p.runtime.Kind() {
	case sqlast.KindInsert:
		p.insertBatch, _ = p.runtime.(BackendDirectPGv3InsertBatch)
	case sqlast.KindUpdate, sqlast.KindDelete:
		p.execBatch, _ = p.runtime.(BackendDirectPGv3ExecInt64Batch)
	}
}

// writesDirectly reports whether p may run without a portal when it is given n
// parameters.
func (p *prepared) writesDirectly(n int) bool {
	if p.runtime == nil || p.runtime.ReturnsRows() || n != p.wireParams {
		return false
	}
	args := p.directArgs()
	insert := false
	switch p.runtime.Kind() {
	case sqlast.KindInsert:
		if p.insertBatch == nil || args > sqldriver.DirectInsertMaxParams {
			return false
		}
		insert = true
	case sqlast.KindUpdate, sqlast.KindDelete:
		if p.execBatch == nil || args > len(fusedBESFlusher{}.dmlParams[0]) {
			return false
		}
	default:
		return false
	}
	for i := range n {
		if p.paramKind(i) != sqldriver.ParamScalar {
			return false
		}
		if t := p.paramType(i); !insert && t != sqldriver.ParamTypeUnspecified && !t.Unlike() {
			return false
		}
	}
	return true
}

// directArgs is how often the text of p names a parameter. The backend takes a
// value for each of them, in the order of the text.
func (p *prepared) directArgs() int {
	if p.paramOrder != nil {
		return len(p.paramOrder)
	}
	return p.wireParams
}

// directParam is the parameter that argument i stands for.
func (p *prepared) directParam(i int) int {
	if p.paramOrder != nil {
		return p.paramOrder[i] - 1
	}
	return i
}

// writesInOrder is writesDirectly for a client whose parameters are the
// arguments.
func (p *prepared) writesInOrder(n int) bool {
	if !p.writesDirectly(n) || p.directArgs() != n {
		return false
	}
	for i := range n {
		if p.directParam(i) != i {
			return false
		}
	}
	return true
}

// runWrites runs the first k writes in s.fusedFlusher. It reports false, with
// nothing done, if they need the executor.
func (s *session) runWrites(stmt *prepared, k int) bool {
	f := &s.fusedFlusher
	stats, start := s.stmtStatsStart()
	affected, errs := f.dmlAffected[:k], f.dmlErrs[:k]
	ok := false
	if stmt.runtime.Kind() == sqlast.KindInsert {
		// The backend may coerce argument slots in place. Drop every
		// reference to borrowed Bind or binary input at the handoff's end.
		defer clear(f.insRows[:k])
		ok = stmt.insertBatch.ExecDirectPGv3InsertBatch(
			s.operationContext(), f.insRows[:k:k], stmt.directArgs(), affected, errs)
	} else {
		ok = stmt.execBatch.ExecDirectPGv3Int64Batch(
			s.operationContext(), f.dmlParams[:k], stmt.directArgs(), affected, errs)
	}
	if !ok {
		clear(errs)
		return false
	}
	if stats != nil {
		each := time.Since(start) / time.Duration(k)
		for i := range k {
			if errs[i] == nil {
				stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), each, affected[i])
			}
		}
	}
	return true
}

// runFusedWrites runs the write that the body of a Bind message is for, and
// those of the same statement that follow it in rest, if each of them is
// executed at once. It leaves everything to the caller if ok is false.
//
// parse is the Parse message before that Bind, if any, which has been
// answered from the unnamed statement; the others then need the same one.
func (s *session) fusedIdleWrite() bool {
	return s.fusedIdle(true, true) && s.defaultTransactionMode().autocommits()
}

func (s *session) runFusedWrites(parse, body, rest []byte) (run writeRun, ok bool) {
	if !s.fusedIdleWrite() {
		return run, false
	}
	tail, describe := fusedSelectTail(rest)
	var view pgBindView
	if tail == 0 || !parseBindZeroCopy(body, &view) || view.PortalLen != 0 {
		return run, false
	}
	name := view.StmtName(body)
	stmt, _ := s.statements.getBytes(name)
	if stmt == nil || !stmt.writesDirectly(int(view.ParamCount)) || !s.bindWrite(stmt, &view, body, 0) {
		return run, false
	}
	run = writeRun{stmt: stmt, kind: stmt.runtime.Kind(), n: 1, used: tail, parsed: len(parse) != 0, describe: describe}
	for run.n < pipeDMLMaxBatch {
		next, again := bytes.CutPrefix(rest[run.used:], parse)
		if !again {
			break
		}
		nextBody, nextRest, ok := sliceBindFrame(next)
		if !ok {
			break
		}
		if n, d := fusedSelectTail(nextRest); n == 0 || d != describe {
			break
		}
		if !parseBindZeroCopy(nextBody, &view) || view.PortalLen != 0 || int(view.ParamCount) != stmt.wireParams ||
			!bytes.Equal(view.StmtName(nextBody), name) || !s.bindWrite(stmt, &view, nextBody, run.n) {
			break
		}
		run.n++
		run.used += len(parse) + 5 + len(nextBody) + tail
	}
	s.beginCancelable()
	defer s.endCancelable()
	for {
		if s.takeCancel() {
			if run.kind == sqlast.KindInsert {
				clear(s.fusedFlusher.insRows[:run.n])
			}
			return run, false
		}
		if s.runWrites(stmt, run.n) {
			break
		}
		if run.n == 1 {
			return run, false
		}
		// A declined insert has already released or coerced its input.
		// Rebind row zero from the original frame for the single retry.
		if run.kind == sqlast.KindInsert && (!parseBindZeroCopy(body, &view) || !s.bindWrite(stmt, &view, body, 0)) {
			return run, false
		}
		run.n, run.used = 1, tail
	}
	_ = s.takeCancel()
	s.replaceUnnamedPortal()
	return run, true
}

// bindWrite makes the parameters of a Bind message those of write i.
func (s *session) bindWrite(stmt *prepared, view *pgBindView, body []byte, i int) bool {
	f := &s.fusedFlusher
	if stmt.runtime.Kind() == sqlast.KindInsert {
		for arg := range stmt.directArgs() {
			p := stmt.directParam(arg)
			if !decodeFusedInsertArg(view, body, p, stmt.parameterOID(p), &f.insRows[i].Args[arg]) {
				f.insRows[i] = sqldriver.DirectInsertRow{}
				return false
			}
		}
		return true
	}
	for arg := range stmt.directArgs() {
		p := stmt.directParam(arg)
		v, null, ok := decodeFusedInt64Strict(view, body, p, stmt.parameterOID(p))
		if null || !ok {
			return false
		}
		f.dmlParams[i][arg] = v
	}
	return true
}

// appendDMLComplete appends a length-prefixed CommandComplete frame for a DML
// statement directly to s.w.out and accounts for it in s.w.sent.
func (s *session) appendDMLComplete(kind sqlast.Kind, affected int64) {
	w := s.w
	if w.err != nil {
		return
	}
	start := len(w.out)
	w.out = appendFusedCommandCompleteDML(w.out, kind, affected)
	w.sent += int64(len(w.out) - start)
}

// writeDMLError emits an ErrorResponse for err, optionally remapping error
// positions for shaped statements. When the error is FATAL it flushes and
// returns it so the caller terminates the session; otherwise it returns nil.
func (s *session) writeDMLError(err error, sql string, remapShape bool) *pgError {
	pg := s.backendError(err, sql)
	if remapShape {
		_ = s.shapeError(pg, sql)
	}
	s.w.errorResponse(pg)
	if pg.severity == "FATAL" {
		_ = s.flush()
		return pg
	}
	return nil
}

// replyWrites answers every write of run. hold leaves the answers in the
// buffer for those of the messages that are already here.
func (s *session) replyWrites(run *writeRun, hold bool) error {
	f, w := &s.fusedFlusher, s.w
	status := s.transactionStatus()
	start := len(w.out)
	for i := range run.n {
		if w.err != nil {
			clear(f.dmlErrs[i:run.n])
			return w.err
		}
		if run.parsed {
			w.out = append(w.out, frameParseComplete[:]...)
		}
		w.out = append(w.out, pipelineBindComplete[:]...)
		if run.describe {
			w.out = append(w.out, fusedNoData[:]...)
		}
		if err := f.dmlErrs[i]; err != nil {
			f.dmlErrs[i] = nil
			w.sent += int64(len(w.out) - start)
			if pg := s.writeDMLError(err, run.stmt.sql, false); pg != nil {
				clear(f.dmlErrs[i+1 : run.n])
				return pg
			}
			s.writeReadyForQuery()
			if w.err != nil {
				clear(f.dmlErrs[i+1 : run.n])
				return w.err
			}
			start = len(w.out)
			continue
		}
		w.out = appendFusedCommandCompleteDML(w.out, run.kind, f.dmlAffected[i])
		w.out = appendReadyForQuery(w.out, status)
	}
	w.sent += int64(len(w.out) - start)
	if hold {
		return w.err
	}
	return s.flush()
}

// execSimpleFastInsert tries the single-row and multi-row literal autocommit
// INSERT fast hooks in order. execStart is non-zero when stmtStats timing is
// active and a hook ran.
func (s *session) execSimpleFastInsert(
	fast simpleInsertFastExecutor, okSingle bool,
	multi simpleMultiInsertFastExecutor, okMulti bool,
	sql string,
) (rows int64, execStart time.Time, handled bool, err error) {
	_, execStart = s.stmtStatsStart()
	if okSingle {
		rows, handled, err = fast.TryExecSimpleInsert(s.operationContext(), sql)
	}
	if !handled && okMulti {
		rows, handled, err = multi.TryExecSimpleMultiInsert(s.operationContext(), sql)
	}
	return rows, execStart, handled, err
}

func (s *session) runShapedWriteInline(text string, end int) (int, bool, bool) {
	stmt := s.shaped(text)
	if stmt == nil {
		return 0, false, true
	}
	handled, err := s.execShapedWrite(stmt, text, true)
	if !handled {
		return 0, false, true
	}
	if err != nil {
		s.endErr = err
		return end, true, false
	}
	return end, true, s.w.err == nil
}

// trySimpleDMLInline executes a single literal autocommit INSERT (or
// multi-row INSERT via simpleMultiInsertFastExecutor), or a cached shaped
// INSERT/UPDATE/DELETE (including string parameters and composite PKs),
// directly from a simple-protocol 'Q' frame inside stickyWaitOrInline,
// avoiding the rxRing copy, bufio reader/writer round-trips, and
// runOneReactorTurn bounce.
func (s *session) trySimpleDMLInline(data []byte) (consumed int, handled, alive bool) {
	if !s.fusedIdleWrite() || len(data) < 12 {
		return 0, false, true
	}
	size := int(uint32(data[1])<<24 | uint32(data[2])<<16 | uint32(data[3])<<8 | uint32(data[4]))
	end := 1 + size
	if size < 5 || end > len(data) {
		return 0, false, true
	}
	raw := data[5:end]
	last := len(raw) - 1
	if last <= 6 || bytes.IndexByte(raw, 0) != last {
		return 0, false, true
	}
	lead := raw[0] | 0x20
	if lead == 'i' {
		fast, okSingle := s.sql.(simpleInsertFastExecutor)
		multi, okMulti := s.sql.(simpleMultiInsertFastExecutor)
		hasShapeCache := s.simpleCacheLen() != 0
		if !okSingle && !okMulti && !hasShapeCache {
			return 0, false, true
		}
		s.beginCancelable()
		defer s.endCancelable()
		if s.takeCancel() {
			return 0, false, true
		}
		text := byteview.String(raw[:last])
		if okSingle || okMulti {
			rows, execStart, ok, err := s.execSimpleFastInsert(fast, okSingle, multi, okMulti, text)
			if ok {
				_ = s.takeCancel()
				s.destroyUnnamed()
				if err == nil && !execStart.IsZero() {
					s.server.recordBorrowedStatementStat(s.database, s.user, text, time.Since(execStart), rows)
				}
				if ferr := s.finishDMLReply(sqlast.KindInsert, rows, err, text, false, true); ferr != nil {
					s.endErr = ferr
					return end, true, false
				}
				return end, true, true
			}
		}
		if !hasShapeCache {
			return 0, false, true
		}
		return s.runShapedWriteInline(text, end)
	}
	if (lead != 'u' && lead != 'd') || s.simpleCacheLen() == 0 {
		return 0, false, true
	}
	s.beginCancelable()
	defer s.endCancelable()
	return s.runShapedWriteInline(byteview.String(raw[:last]), end)
}

func (s *session) tryFusedWritesInline(data []byte) (consumed int, handled, alive bool) {
	if s == nil || s.w == nil || s.w.buffered() != 0 || s.r == nil || s.r.buffered() != 0 {
		return 0, false, true
	}
	if len(data) > 0 && data[0] == msgQuery {
		return s.trySimpleDMLInline(data)
	}
	var parse []byte
	if len(data) > 0 && data[0] == msgParse {
		parse = data[:s.parseAgain(data)]
		if len(parse) == 0 {
			return 0, false, true
		}
		data = data[len(parse):]
	}
	body, rest, ok := sliceBindFrame(data)
	if !ok {
		return 0, false, true
	}
	run, ok := s.runFusedWrites(parse, body, rest)
	if !ok {
		return 0, false, true
	}
	s.endImplicitTransaction()
	end := len(parse) + 5 + len(body) + run.used
	if err := s.replyWrites(&run, false); err != nil {
		s.endErr = err
		return end, true, false
	}
	return end, true, true
}

func (s *session) tryFusedWrites(body []byte) (bool, error) {
	tail, ok := s.peekFusedTail()
	if !ok {
		return false, nil
	}
	run, ok := s.runFusedWrites(nil, body, tail)
	if !ok {
		return false, nil
	}
	s.r.advancePending(run.used)
	return true, s.replyWrites(&run, s.r.hasBufferedSyncOrFlush() && s.w.available() >= 256)
}

func (s *session) tryShapedWrite(text string) (bool, error) {
	if s.simpleCacheLen() == 0 || !s.fusedIdleWrite() || len(text) == 0 {
		return false, nil
	}
	lead := text[0] | 0x20
	if lead != 'i' && lead != 'u' && lead != 'd' {
		return false, nil
	}
	stmt := s.shaped(text)
	if stmt == nil {
		return false, nil
	}
	return s.execShapedWrite(stmt, text, false)
}

func (s *session) finishDMLReply(kind sqlast.Kind, affected int64, err error, sql string, remapShape, resetOut bool) error {
	if err != nil {
		if pg := s.writeDMLError(err, sql, remapShape); pg != nil {
			return pg
		}
	} else if resetOut {
		w := s.w
		w.out = appendFusedCommandCompleteDML(w.out[:0], kind, affected)
		w.out = appendReadyForQuery(w.out, s.transactionStatus())
		w.sent += int64(len(w.out))
		return s.flush()
	} else {
		s.appendDMLComplete(kind, affected)
	}
	s.writeReadyForQuery()
	return s.flush()
}

func (s *session) execShapedWrite(stmt *prepared, text string, destroyUnnamed bool) (bool, error) {
	if stmt.runtime == nil || stmt.runtime.ReturnsRows() {
		return false, nil
	}
	kind := stmt.runtime.Kind()
	if kind != sqlast.KindInsert && kind != sqlast.KindUpdate && kind != sqlast.KindDelete {
		return false, nil
	}
	if stmt.writesDirectly(len(s.shape.values)) {
		f := &s.fusedFlusher
		insert := kind == sqlast.KindInsert
		raws := s.shape.bind(text)
		directOK := true
		for i := range stmt.directArgs() {
			p := stmt.directParam(i)
			v := s.shape.values[p]
			switch {
			case v.kind == shapeString && !insert:
				directOK = false
			case v.kind == shapeString:
				f.insRows[0].Args[i] = sqldriver.DirectInsertArg{TextVal: raws[p], IsText: true}
			case insert:
				f.insRows[0].Args[i] = sqldriver.DirectInsertArg{IntVal: v.number}
			default:
				f.dmlParams[0][i] = v.number
			}
			if !directOK {
				break
			}
		}
		if directOK {
			if s.takeCancel() {
				if insert {
					f.insRows[0] = sqldriver.DirectInsertRow{}
				}
				return false, nil
			}
			if s.runWrites(stmt, 1) {
				_ = s.takeCancel()
				if destroyUnnamed {
					s.destroyUnnamed()
				}
				err := f.dmlErrs[0]
				f.dmlErrs[0] = nil
				return true, s.finishDMLReply(kind, f.dmlAffected[0], err, text, false, false)
			}
		}
	}
	// Shaped INSERT/UPDATE/DELETE fallback for string parameters, composite PKs,
	// >2 parameters, DELETE, expressions, or statements the direct batch path declined.
	if s.takeCancel() {
		return false, nil
	}
	p := s.sparePortal
	s.sparePortal = nil
	if p == nil {
		p = new(portal)
	}
	defer s.recyclePortal(p)
	if !s.bindShapeFast(p, stmt, text) && s.bindShape(p, stmt, text) != nil {
		return false, nil
	}
	if destroyUnnamed {
		s.destroyUnnamed()
	}
	if s.portals.namedLen() != 0 {
		s.invalidateRuntimePortals(p)
	}
	stats, execStart := s.stmtStatsStart()
	res, err := stmt.runtime.Exec(s.operationContext(), p.args)
	_ = s.takeCancel()
	if err == nil && stats != nil {
		stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), time.Since(execStart), res.RowsAffected)
	}
	return true, s.finishDMLReply(kind, res.RowsAffected, err, text, false, false)
}
