package pgwire

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Exact wire bytes for consecutive Execute(portal="", maxRows=0) + Sync.
const (
	fusedExecuteSyncLen        = 15
	fusedTailLo         uint64 = uint64(msgExecute)<<56 | 9<<24
	fusedTailHi         uint64 = uint64(msgSync)<<32 | 4
	pipeDMLMaxBatch            = 16
)

var (
	fusedExecuteSyncBytes = [fusedExecuteSyncLen]byte{
		msgExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0,
		msgSync, 0, 0, 0, 4,
	}
	fusedBindCompleteBytes = [5]byte{msgBindComplete, 0, 0, 0, 4}
	fusedSelect1Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', 0}
	fusedSelect0Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '0', 0}
	fusedUpdate1Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '1', 0}
	fusedUpdate0Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '0', 0}
	fusedDelete1Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '1', 0}
	fusedDelete0Bytes      = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '0', 0}
	fusedInsert1Bytes      = [16]byte{msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '1', 0}
)

type fusedBESFlusher struct {
	s           *session
	sent        bool
	fn          func([]byte) error
	resultFmts  [pgMaxBindParamSpans]int16
	dmlParams   [pipeDMLMaxBatch][2]int64
	dmlAffected [pipeDMLMaxBatch]int64
	dmlErrs     [pipeDMLMaxBatch]error
	insRows     [pipeDMLMaxBatch]sqldriver.DirectInsertRow
	binHdr      [23]byte
}

func (f *fusedBESFlusher) flush(buf []byte) error {
	if len(buf) == 0 {
		return nil
	}
	if f.s.takeCancel() {
		return f.s.queryCanceledError()
	}
	f.sent = true
	f.s.w.write(buf)
	return f.s.w.err
}

func fusedTailMatches(tail []byte) bool {
	if len(tail) < fusedExecuteSyncLen {
		return false
	}
	return binary.BigEndian.Uint64(tail[:8]) == fusedTailLo &&
		binary.BigEndian.Uint64(tail[7:15]) == fusedTailHi
}

// fusedDescribe is the Describe of the unnamed portal that libpq sends between
// Bind and Execute.
var fusedDescribe = []byte{msgDescribe, 0, 0, 0, 6, targetPortal, 0}

// fusedSelectTail is the length of what follows a Bind when it executes the
// portal to its end, or 0, and whether it asks for the description of the rows.
func fusedSelectTail(tail []byte) (n int, describe bool) {
	if describe = bytes.HasPrefix(tail, fusedDescribe); describe {
		n = len(fusedDescribe)
	}
	if !fusedTailMatches(tail[n:]) {
		return 0, false
	}
	return n + fusedExecuteSyncLen, describe
}

func appendFusedCommandCompleteSelect(dst []byte, rows int64) []byte {
	switch rows {
	case 1:
		return append(dst, fusedSelect1Bytes[:]...)
	case 0:
		return append(dst, fusedSelect0Bytes[:]...)
	default:
		start := len(dst)
		dst = append(dst, msgCommandComplete, 0, 0, 0, 0, 'S', 'E', 'L', 'E', 'C', 'T', ' ')
		dst = strconv.AppendInt(dst, rows, 10)
		dst = append(dst, 0)
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst
	}
}

func (w *writer) writeDirect(conn interface{ Write([]byte) (int, error) }, buf []byte) error {
	if w.err != nil {
		return w.err
	}
	if w.beforeWrite != nil {
		w.beforeWrite()
	}
	w.sent += int64(len(buf))
	for len(buf) > 0 {
		n, err := conn.Write(buf)
		buf = buf[n:]
		if err != nil {
			w.err = err
			return err
		}
	}
	return nil
}

// tryFusedBindExecuteSyncRaw fuses a raw Bind body + buffered Execute(0) + Sync
// straight from the session read buffer using a fixed [16]pgParamSpan table and
// inline int64 decoding with zero [][]byte or []int16 slice allocations.
//
// Returns handled=false with zero bytes emitted and reader state unchanged on
// any malformed frame or ineligible statement.
func (s *session) tryFusedBindExecuteSyncRaw(body []byte) (bool, error) {
	if len(s.directPending) != 0 || s.failed ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange {
		return false, nil
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return false, nil
	}
	if s.r == nil || s.r.br == nil || s.r.buffered() < fusedExecuteSyncLen {
		return false, nil
	}
	peek, err := s.r.br.Peek(s.r.pending + fusedExecuteSyncLen)
	if err != nil || len(peek) < s.r.pending+fusedExecuteSyncLen {
		return false, nil
	}
	if !fusedTailMatches(peek[s.r.pending:]) {
		return false, nil
	}
	var view pgBindView
	if !parseBindZeroCopy(body, &view) {
		return false, nil
	}
	if view.portalLen != 0 {
		return false, nil
	}
	var stmt *prepared
	var ok bool
	if view.stmtLen == 0 {
		stmt, ok = s.unnamedStmt, s.unnamedStmt != nil
	} else {
		stmt, ok = s.statements[string(view.stmtName(body))]
	}
	if !ok || stmt == nil || stmt.runtime == nil {
		return false, nil
	}
	if len(stmt.directColOIDs) == 0 || !stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindSelect {
		return false, nil
	}
	dw, ok := stmt.runtime.(BackendDirectPGv3Int64Writer)
	if !ok {
		return false, nil
	}
	nParams := int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return false, nil
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return false, nil
	}
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) != nParams {
			return false, nil
		}
		for i := range nParams {
			if stmt.paramOrder[i] != i+1 {
				return false, nil
			}
		}
	}
	var params [2]int64
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return false, nil
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			stmt.paramTypes[i] != sqldriver.ParamTypeOther {
			return false, nil
		}
		var declaredOID int32
		if i < len(stmt.paramOIDs) {
			declaredOID = stmt.paramOIDs[i]
		}
		v, isNull, parsed := view.decodeInt64(body, i, declaredOID)
		if !parsed || isNull {
			return false, nil
		}
		params[i] = v
	}
	resultFormats, ok := view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok {
		return false, nil
	}
	return s.execFusedDirect(stmt, dw, params, nParams, resultFormats)
}

func inlineRejectFlush(_ []byte) error {
	return errInlineFlushNeeded
}

var errInlineFlushNeeded = errInlineFlush{}

type errInlineFlush struct{}

func (errInlineFlush) Error() string { return "pgwire: inline fused reply requires flush" }

// tryFusedBindExecuteSyncInline executes one complete fused
// Bind+Execute(0)+Sync read-only SELECT directly against raw bindBody into dst
// without touching bufio.Reader or bufio.Writer.
//
// It strictly declines (returning dst unchanged and handled=false) for any
// write DML, non-idle state, pending notifications, active error state,
// malformed frame, missing statement, non-scalar/NULL param, or result set
// requiring a streaming flush.
func (s *session) tryFusedBindExecuteSyncInline(bindBody, dst []byte, describe bool) ([]byte, bool) {
	if s == nil || len(s.directPending) != 0 || s.failed ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange ||
		s.notifyPending.Load() {
		return dst, false
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return dst, false
	}
	var view pgBindView
	if !parseBindZeroCopy(bindBody, &view) || view.portalLen != 0 {
		return dst, false
	}
	var stmt *prepared
	var ok bool
	if view.stmtLen == 0 {
		stmt, ok = s.unnamedStmt, s.unnamedStmt != nil
	} else {
		stmt, ok = s.statements[string(view.stmtName(bindBody))]
	}
	if !ok || stmt == nil || stmt.runtime == nil || len(stmt.directColOIDs) == 0 ||
		!stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindSelect {
		return dst, false
	}
	nParams := int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return dst, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return dst, false
	}
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) != nParams {
			return dst, false
		}
		for i := range nParams {
			if stmt.paramOrder[i] != i+1 {
				return dst, false
			}
		}
	}
	var params [2]int64
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return dst, false
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			stmt.paramTypes[i] != sqldriver.ParamTypeOther {
			return dst, false
		}
		var declaredOID int32
		if i < len(stmt.paramOIDs) {
			declaredOID = stmt.paramOIDs[i]
		}
		v, isNull, parsed := view.decodeInt64(bindBody, i, declaredOID)
		if !parsed || isNull {
			return dst, false
		}
		params[i] = v
	}
	resultFormats, ok := view.copyResultFormats(s.fusedFlusher.resultFmts[:], bindBody)
	if !ok {
		return dst, false
	}

	out, ok := s.appendDirectRows(append(dst, fusedBindCompleteBytes[:]...), stmt, params, nParams, resultFormats, describe)
	if !ok {
		return dst, false
	}
	// Match PostgreSQL Bind: replace any lingering unnamed portal.
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	return out, true
}

// appendDirectRows runs stmt if the backend can answer it at once, and appends
// its rows, with their description if describe is set, CommandComplete and
// ReadyForQuery to dst.
func (s *session) appendDirectRows(dst []byte, stmt *prepared, params [2]int64, nParams int, formats []int16, describe bool) ([]byte, bool) {
	dw, ok := stmt.runtime.(BackendDirectPGv3Int64Writer)
	if !ok || len(stmt.directColOIDs) == 0 {
		return dst, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, false
	}
	var execStart time.Time
	hasStats := s.server != nil && s.server.stmtStats != nil
	if hasStats {
		execStart = time.Now()
	}
	out := dst
	if describe {
		description, err := stmt.rowDescription(formats)
		if err != nil {
			return dst, false
		}
		out = append(out, description...)
	}
	out, rows, handled, err := dw.WriteDirectPGv3Int64(
		s.operationContext(), out, stmt.directColOIDs, formats, params, nParams, inlineRejectFlush,
	)
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, false
	}
	if hasStats {
		s.server.recordStatementStatForPrepared(stmt, s.database, s.user, time.Since(execStart), rows)
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return append(out, msgReadyForQuery, 0, 0, 0, 5, s.transactionStatus()), true
}

func appendFusedCommandCompleteDML(dst []byte, kind sqlast.Kind, affected int64) []byte {
	if kind == sqlast.KindInsert {
		if affected == 1 {
			return append(dst, fusedInsert1Bytes[:]...)
		}
		return append(dst, msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '0'+byte(affected), 0)
	}
	switch kind {
	case sqlast.KindUpdate:
		switch affected {
		case 1:
			return append(dst, fusedUpdate1Bytes[:]...)
		case 0:
			return append(dst, fusedUpdate0Bytes[:]...)
		}
		start := len(dst)
		dst = append(dst, msgCommandComplete, 0, 0, 0, 0, 'U', 'P', 'D', 'A', 'T', 'E', ' ')
		dst = strconv.AppendInt(dst, affected, 10)
		dst = append(dst, 0)
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst
	default:
		switch affected {
		case 1:
			return append(dst, fusedDelete1Bytes[:]...)
		case 0:
			return append(dst, fusedDelete0Bytes[:]...)
		}
		start := len(dst)
		dst = append(dst, msgCommandComplete, 0, 0, 0, 0, 'D', 'E', 'L', 'E', 'T', 'E', ' ')
		dst = strconv.AppendInt(dst, affected, 10)
		dst = append(dst, 0)
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst
	}
}

func decodeFusedInsertArg(view *pgBindView, body []byte, i int, declaredOID int32, out *sqldriver.DirectInsertArg) bool {
	if i < 0 || i >= int(view.paramCount) {
		return false
	}
	sp := view.params[i]
	if sp.isNull {
		return false
	}
	fmtCode := view.paramFormat(body, i)
	if declaredOID == oidInt2 || declaredOID == oidInt4 || declaredOID == oidInt8 {
		v, ok := decodeFusedInt64Span(body, sp, fmtCode, declaredOID)
		if !ok {
			return false
		}
		out.IntVal = v
		out.TextVal = nil
		out.IsText = false
		return true
	}
	if declaredOID == oidText || declaredOID == oidVarchar || declaredOID == 0 {
		out.IntVal = 0
		out.TextVal = body[sp.off : sp.off+sp.len]
		out.IsText = true
		return true
	}
	return false
}

func (s *session) execFusedDirect(
	stmt *prepared,
	dw BackendDirectPGv3Int64Writer,
	params [2]int64,
	nParams int,
	resultFormats []int16,
) (bool, error) {
	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return false, nil
	}
	var stats *stmtStatsRegistry
	var execStart time.Time
	if s.server != nil {
		if stats = s.server.stmtStats; stats != nil {
			execStart = time.Now()
		}
	}

	f := &s.fusedFlusher
	if f.fn == nil {
		f.fn = f.flush
	}
	f.s = s
	f.sent = false

	w := s.w
	// Pre-place BindComplete right before the DataRows so the entire
	// BindComplete + DataRows + CommandComplete + ReadyForQuery reply stays
	// contiguous in w.buf for one direct write.
	dst := append(w.buf[:0], fusedBindCompleteBytes[:]...)
	written, rows, handled, werr := dw.WriteDirectPGv3Int64(
		s.operationContext(),
		dst,
		stmt.directColOIDs,
		resultFormats,
		params,
		nParams,
		f.fn,
	)
	sentAny := f.sent
	f.s = nil
	f.sent = false

	w.buf = written
	if !handled {
		w.buf = w.buf[:0]
		s.endCancelable()
		return false, nil
	}
	if werr != nil && !sentAny {
		w.buf = w.buf[:0]
		_ = s.takeCancel()
		s.endCancelable()
		return false, nil
	}

	// Replace any lingering unnamed portal cleanly, matching PostgreSQL Bind.
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	// Consume the fused Execute(0) + Sync bytes right behind the borrowed Bind.
	s.r.pending += fusedExecuteSyncLen
	s.r.received += fusedExecuteSyncLen
	_ = s.takeCancel()

	if werr != nil {
		w.buf = w.buf[:0]
		s.endCancelable()
		return true, asPGErrorIn(werr, stmt.sql)
	}
	if stats != nil {
		stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), time.Since(execStart), rows)
	}

	// Fast single-packet reply: keep BindComplete + DataRows + CommandComplete
	// + ReadyForQuery contiguous in w.buf and bypass bufio.Writer copies.
	pipelineWait := s.r.hasCompleteMessage() && w.bw.Available() >= 256 && !s.failed
	if !pipelineWait && w.bw.Buffered() == 0 && !s.notifyPending.Load() && s.conn != nil {
		s.endCancelable()
		status := s.transactionStatus()
		out := appendFusedCommandCompleteSelect(w.buf, rows)
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
		w.buf = out
		derr := w.writeDirect(s.conn, out)
		if cap(w.buf) > retainedBuffer {
			w.buf = nil
		} else {
			w.buf = w.buf[:0]
		}
		return true, derr
	}

	if len(w.buf) != 0 {
		w.write(w.buf)
		w.buf = w.buf[:0]
	}
	w.commandCompleteSelect(int(rows))
	s.writeReadyForQuery()
	if pipelineWait {
		return true, nil
	}
	return true, s.flush()
}
