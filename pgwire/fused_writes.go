package pgwire

import (
	"bytes"
	"encoding/binary"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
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
	describe bool // the client asked for the description of each portal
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
		if _, ok := p.runtime.(BackendDirectPGv3InsertBatch); !ok || args > sqldriver.DirectInsertMaxParams {
			return false
		}
		insert = true
	case sqlast.KindUpdate, sqlast.KindDelete:
		if _, ok := p.runtime.(BackendDirectPGv3ExecInt64Batch); !ok || args > len(fusedBESFlusher{}.dmlParams[0]) {
			return false
		}
	default:
		return false
	}
	for i := range n {
		if p.paramKind(i) != sqldriver.ParamScalar {
			return false
		}
		if t := p.paramType(i); !insert && t != sqldriver.ParamTypeUnspecified && t != sqldriver.ParamTypeOther {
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
	var start time.Time
	var stats *stmtStatsRegistry
	if s.server != nil {
		if stats = s.server.stmtStats; stats != nil {
			start = time.Now()
		}
	}
	affected, errs := f.dmlAffected[:k], f.dmlErrs[:k]
	ok := false
	if stmt.runtime.Kind() == sqlast.KindInsert {
		ok = stmt.runtime.(BackendDirectPGv3InsertBatch).ExecDirectPGv3InsertBatch(
			s.operationContext(), f.insRows[:k], stmt.directArgs(), affected, errs)
	} else {
		ok = stmt.runtime.(BackendDirectPGv3ExecInt64Batch).ExecDirectPGv3Int64Batch(
			s.operationContext(), f.dmlParams[:k], stmt.directArgs(), affected, errs)
	}
	if !ok {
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
func (s *session) runFusedWrites(body, rest []byte) (run writeRun, ok bool) {
	if s.rate != nil || len(s.directPending) != 0 || s.failed ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange ||
		s.notifyPending.Load() || s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return run, false
	}
	tail, describe := fusedSelectTail(rest)
	var view pgBindView
	if tail == 0 || !parseBindZeroCopy(body, &view) || view.portalLen != 0 {
		return run, false
	}
	name := view.stmtName(body)
	stmt := s.unnamedStmt
	if len(name) != 0 {
		stmt = s.statements[string(name)]
	}
	if stmt == nil || !stmt.writesDirectly(int(view.paramCount)) || !s.bindWrite(stmt, &view, body, 0) {
		return run, false
	}
	run = writeRun{stmt: stmt, kind: stmt.runtime.Kind(), n: 1, used: tail, describe: describe}
	for run.n < pipeDMLMaxBatch {
		next := rest[run.used:]
		if len(next) < 5 || next[0] != msgBind {
			break
		}
		size := int(binary.BigEndian.Uint32(next[1:5]))
		if size < 4 || size >= len(next) {
			break
		}
		if n, d := fusedSelectTail(next[1+size:]); n == 0 || d != describe {
			break
		}
		body := next[5 : 1+size]
		if !parseBindZeroCopy(body, &view) || view.portalLen != 0 || int(view.paramCount) != stmt.wireParams ||
			!bytes.Equal(view.stmtName(body), name) || !s.bindWrite(stmt, &view, body, run.n) {
			break
		}
		run.n++
		run.used += 1 + size + tail
	}
	s.beginCancelable()
	defer s.endCancelable()
	for {
		if s.takeCancel() {
			return run, false
		}
		if s.runWrites(stmt, run.n) {
			break
		}
		if run.n == 1 {
			return run, false
		}
		run.n, run.used = 1, tail
	}
	_ = s.takeCancel()
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	return run, true
}

// bindWrite makes the parameters of a Bind message those of write i.
func (s *session) bindWrite(stmt *prepared, view *pgBindView, body []byte, i int) bool {
	f := &s.fusedFlusher
	if stmt.runtime.Kind() == sqlast.KindInsert {
		for arg := range stmt.directArgs() {
			p := stmt.directParam(arg)
			if !decodeFusedInsertArg(view, body, p, stmt.parameterOID(p), &f.insRows[i].Args[arg]) {
				return false
			}
		}
		return true
	}
	for arg := range stmt.directArgs() {
		p := stmt.directParam(arg)
		v, null, ok := view.decodeInt64(body, p, stmt.parameterOID(p))
		if null || !ok {
			return false
		}
		f.dmlParams[i][arg] = v
	}
	return true
}

// replyWrites answers every write of run. hold leaves the answers in the
// buffer for those of the messages that are already here.
func (s *session) replyWrites(run *writeRun, hold bool) error {
	f, w := &s.fusedFlusher, s.w
	status := s.transactionStatus()
	out := w.buf[:0]
	for i := range run.n {
		out = append(out, fusedBindCompleteBytes[:]...)
		if run.describe {
			out = append(out, fusedNoData[:]...)
		}
		if err := f.dmlErrs[i]; err != nil {
			f.dmlErrs[i] = nil
			w.write(out)
			w.buf = out[:0]
			pg := s.backendError(err, run.stmt.sql)
			w.errorResponse(pg)
			if pg.severity == "FATAL" {
				_ = s.flush()
				return pg
			}
			s.writeReadyForQuery()
			out = w.buf[:0]
			continue
		}
		out = appendFusedCommandCompleteDML(out, run.kind, f.dmlAffected[i])
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
	}
	var err error
	if !hold && w.bw.Buffered() == 0 && s.conn != nil {
		err = w.writeDirect(s.conn, out)
	} else {
		w.write(out)
	}
	w.buf = out[:0]
	if hold || err != nil {
		return err
	}
	return s.flush()
}

// trySimpleInsertInline executes a single literal autocommit INSERT from a
// simple-protocol 'Q' frame directly inside stickyWaitOrInline, avoiding the
// rxRing copy, bufio reader/writer round-trips, and runOneReactorTurn bounce.
func (s *session) trySimpleInsertInline(data []byte) (consumed int, handled, alive bool) {
	if s.rate != nil || len(s.directPending) != 0 || s.failed ||
		s.notifyPending.Load() || s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return 0, false, true
	}
	if len(data) < 12 {
		return 0, false, true
	}
	size := int(binary.BigEndian.Uint32(data[1:5]))
	end := 1 + size
	if size < 5 || end > len(data) {
		return 0, false, true
	}
	raw := data[5:end]
	last := len(raw) - 1
	if last <= 6 || (raw[0]|0x20) != 'i' || bytes.IndexByte(raw, 0) != last {
		return 0, false, true
	}
	fast, ok := s.sql.(simpleInsertFastExecutor)
	if !ok {
		return 0, false, true
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return 0, false, true
	}
	var execStart time.Time
	hasStats := s.server != nil && s.server.stmtStats != nil
	if hasStats {
		execStart = time.Now()
	}
	text := byteview.String(raw[:last])
	rows, ok, err := fast.TryExecSimpleInsert(s.operationContext(), text)
	if !ok {
		return 0, false, true
	}
	_ = s.takeCancel()
	s.destroyUnnamed()
	w := s.w
	if err != nil {
		pg := s.backendError(err, text)
		w.errorResponse(pg)
		if pg.severity == "FATAL" {
			_ = s.flush()
			return end, true, false
		}
		s.writeReadyForQuery()
		return end, true, s.flush() == nil
	}
	if hasStats {
		s.server.recordBorrowedStatementStat(s.database, s.user, text, time.Since(execStart), rows)
	}
	out := appendFusedCommandCompleteDML(w.buf[:0], sqlast.KindInsert, rows)
	out = append(out, msgReadyForQuery, 0, 0, 0, 5, s.transactionStatus())
	var werr error
	if s.conn != nil {
		werr = w.writeDirect(s.conn, out)
	} else {
		w.write(out)
	}
	w.buf = out[:0]
	if werr != nil {
		return end, true, false
	}
	return end, true, s.flush() == nil
}

// tryFusedWritesInline runs the writes at the start of data, which has come
// from rc past the reader of the session. It must not run on the event loop,
// since it waits for the disk.
func (s *session) tryFusedWritesInline(data []byte) (consumed int, handled, alive bool) {
	if s == nil || s.w == nil || s.w.bw.Buffered() != 0 || s.r == nil || s.r.buffered() != 0 {
		return 0, false, true
	}
	if len(data) > 0 && data[0] == msgQuery {
		return s.trySimpleInsertInline(data)
	}
	if len(data) < 5+fusedExecuteSyncLen || data[0] != msgBind {
		return 0, false, true
	}
	end := 1 + int(binary.BigEndian.Uint32(data[1:5]))
	if end < 5 || end > len(data) {
		return 0, false, true
	}
	run, ok := s.runFusedWrites(data[5:end], data[end:])
	if !ok {
		return 0, false, true
	}
	s.endImplicitTransaction()
	return end + run.used, true, s.replyWrites(&run, false) == nil
}

// tryFusedWrites runs the writes at the start of what the session has read,
// which begins with a Bind message of the given body.
func (s *session) tryFusedWrites(body []byte) (bool, error) {
	if s.r == nil || s.r.br == nil || s.r.buffered() < fusedExecuteSyncLen {
		return false, nil
	}
	peek, err := s.r.br.Peek(s.r.br.Buffered())
	if err != nil || len(peek) < s.r.pending {
		return false, nil
	}
	run, ok := s.runFusedWrites(body, peek[s.r.pending:])
	if !ok {
		return false, nil
	}
	s.r.pending += run.used
	s.r.received += int64(run.used)
	return true, s.replyWrites(&run, s.r.hasCompleteMessage() && s.w.bw.Available() >= 256)
}

// tryShapedWrite answers the simple Query text if a plan of its shape writes
// its row without the executor.
func (s *session) tryShapedWrite(text string) (bool, error) {
	if len(s.simpleCache) == 0 || s.sql.State() != sqldriver.SessionIdle || len(text) == 0 || text[0]|0x20 == 's' {
		return false, nil
	}
	stmt := s.shaped(text)
	if stmt == nil || !stmt.writesDirectly(len(s.shape.values)) {
		return false, nil
	}
	f := &s.fusedFlusher
	insert := stmt.runtime.Kind() == sqlast.KindInsert
	raws := s.shape.bind(text)
	for i := range stmt.directArgs() {
		p := stmt.directParam(i)
		v := s.shape.values[p]
		switch {
		case v.kind == shapeString && !insert:
			return false, nil
		case v.kind == shapeString:
			f.insRows[0].Args[i] = sqldriver.DirectInsertArg{TextVal: raws[p], IsText: true}
		case insert:
			f.insRows[0].Args[i] = sqldriver.DirectInsertArg{IntVal: v.number}
		default:
			f.dmlParams[0][i] = v.number
		}
	}
	if s.takeCancel() || !s.runWrites(stmt, 1) {
		return false, nil
	}
	_ = s.takeCancel()
	if err := f.dmlErrs[0]; err != nil {
		f.dmlErrs[0] = nil
		pg := s.backendError(err, stmt.sql)
		_ = s.shapeError(pg)
		s.w.errorResponse(pg)
		if pg.severity == "FATAL" {
			_ = s.flush()
			return true, pg
		}
	} else {
		s.w.buf = appendFusedCommandCompleteDML(s.w.buf[:0], stmt.runtime.Kind(), f.dmlAffected[0])
		s.w.write(s.w.buf)
		s.w.buf = s.w.buf[:0]
	}
	s.writeReadyForQuery()
	return true, s.flush()
}
