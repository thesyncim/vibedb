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
	pipeDMLReplyLen            = 25 // BindComplete(5) + CommandComplete("UPDATE 1")(14) + ReadyForQuery('I')(6)
	pipeInsertReplyLen         = 27 // BindComplete(5) + CommandComplete("INSERT 0 1")(16) + ReadyForQuery('I')(6)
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
	fusedReadyIdleBytes    = [6]byte{msgReadyForQuery, 0, 0, 0, 5, statusIdle}

	pipeUpdate1Replies [pipeDMLMaxBatch * pipeDMLReplyLen]byte
	pipeUpdate0Replies [pipeDMLMaxBatch * pipeDMLReplyLen]byte
	pipeDelete1Replies [pipeDMLMaxBatch * pipeDMLReplyLen]byte
	pipeDelete0Replies [pipeDMLMaxBatch * pipeDMLReplyLen]byte
	pipeInsert1Replies [pipeDMLMaxBatch * pipeInsertReplyLen]byte
)

func init() {
	fillPipeReplyTable := func(dst *[pipeDMLMaxBatch * pipeDMLReplyLen]byte, cmd [14]byte) {
		var one [pipeDMLReplyLen]byte
		copy(one[0:5], fusedBindCompleteBytes[:])
		copy(one[5:19], cmd[:])
		copy(one[19:25], fusedReadyIdleBytes[:])
		for i := range pipeDMLMaxBatch {
			copy(dst[i*pipeDMLReplyLen:], one[:])
		}
	}
	fillPipeReplyTable(&pipeUpdate1Replies, fusedUpdate1Bytes)
	fillPipeReplyTable(&pipeUpdate0Replies, fusedUpdate0Bytes)
	fillPipeReplyTable(&pipeDelete1Replies, fusedDelete1Bytes)
	fillPipeReplyTable(&pipeDelete0Replies, fusedDelete0Bytes)
	var oneIns [pipeInsertReplyLen]byte
	copy(oneIns[0:5], fusedBindCompleteBytes[:])
	copy(oneIns[5:21], fusedInsert1Bytes[:])
	copy(oneIns[21:27], fusedReadyIdleBytes[:])
	for i := range pipeDMLMaxBatch {
		copy(pipeInsert1Replies[i*pipeInsertReplyLen:], oneIns[:])
	}
}

type fusedBESFlusher struct {
	s           *session
	sent        bool
	fn          func([]byte) error
	resultFmts  [pgMaxBindParamSpans]int16
	dmlParams   [pipeDMLMaxBatch][2]int64
	dmlAffected [pipeDMLMaxBatch]int64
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

// tryFusedBindExecuteSync fuses consecutive Bind + Execute(portal="",
// maxRows=0) + Sync already buffered in s.r into a single direct VRS1 wire
// emission with zero []any allocations, zero portal map/struct churn, zero
// bufio copy overhead, and one cancellation window.
//
// Returns handled=false with zero bytes emitted and reader state unchanged
// whenever any eligibility guard declines, falling back seamlessly to the
// standard Bind -> Execute -> Sync path.
func (s *session) tryFusedBindExecuteSync() (bool, error) {
	m := &s.msg
	if m.portal != "" || len(s.directPending) != 0 || s.failed ||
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
	stmt, ok := s.getStmt(m.name)
	if !ok || stmt == nil || stmt.runtime == nil {
		return false, nil
	}
	kind := stmt.runtime.Kind()
	returnsRows := stmt.runtime.ReturnsRows()
	var dw BackendDirectPGv3Int64Writer
	var de BackendDirectPGv3ExecInt64
	if returnsRows && kind == sqlast.KindSelect && len(stmt.directColOIDs) != 0 {
		dw, ok = stmt.runtime.(BackendDirectPGv3Int64Writer)
		if !ok {
			return false, nil
		}
	} else if !returnsRows && (kind == sqlast.KindUpdate || kind == sqlast.KindDelete) {
		de, ok = stmt.runtime.(BackendDirectPGv3ExecInt64)
		if !ok {
			return false, nil
		}
	} else {
		return false, nil
	}
	nParams := len(m.params)
	if nParams != stmt.wireParams || nParams > 2 {
		return false, nil
	}
	if len(m.paramFormats) != 0 && checkFormats("parameter", m.paramFormats, nParams) != nil {
		return false, nil
	}
	if returnsRows && len(m.resultFormats) != 0 && checkFormats("result", m.resultFormats, len(stmt.cols)) != nil {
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
		pf := formatFor(m.paramFormats, i)
		v, parsed := parseFusedInt64Param(m.params[i], pf, declaredOID)
		if !parsed {
			return false, nil
		}
		params[i] = v
	}

	if de != nil {
		return s.execFusedDirectDML(stmt, de, kind, params, nParams)
	}
	return s.execFusedDirect(stmt, dw, params, nParams, m.resultFormats)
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
	kind := stmt.runtime.Kind()
	returnsRows := stmt.runtime.ReturnsRows()
	var dw BackendDirectPGv3Int64Writer
	var de BackendDirectPGv3ExecInt64
	if returnsRows && kind == sqlast.KindSelect && len(stmt.directColOIDs) != 0 {
		dw, ok = stmt.runtime.(BackendDirectPGv3Int64Writer)
		if !ok {
			return false, nil
		}
	} else if !returnsRows && (kind == sqlast.KindUpdate || kind == sqlast.KindDelete) {
		de, ok = stmt.runtime.(BackendDirectPGv3ExecInt64)
		if !ok {
			return false, nil
		}
	} else if !returnsRows && kind == sqlast.KindInsert && !s.notifyPending.Load() {
		ib, iok := stmt.runtime.(BackendDirectPGv3InsertBatch)
		if !iok {
			return false, nil
		}
		return s.tryFusedInsertBatch(body, &view, stmt, ib)
	} else {
		return false, nil
	}
	nParams := int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return false, nil
	}
	if returnsRows && !view.resultFormatsValidFor(len(stmt.cols)) {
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
	if de != nil {
		if !s.notifyPending.Load() {
			if be, hasBatch := stmt.runtime.(BackendDirectPGv3ExecInt64Batch); hasBatch {
				if batchK, tailBytes := s.scanFusedDMLBatch(stmt, view.stmtName(body), params, nParams); batchK >= 2 {
					if handled, berr := s.execFusedDirectDMLBatch(stmt, be, kind, batchK, nParams, tailBytes); handled {
						return true, berr
					}
				}
			}
		}
		return s.execFusedDirectDML(stmt, de, kind, params, nParams)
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

func prebakedPipeDMLReplies(kind sqlast.Kind, affected []int64) []byte {
	k := len(affected)
	if k == 0 || k > pipeDMLMaxBatch {
		return nil
	}
	first := affected[0]
	if first != 0 && first != 1 {
		return nil
	}
	for i := 1; i < k; i++ {
		if affected[i] != first {
			return nil
		}
	}
	n := k * pipeDMLReplyLen
	if kind == sqlast.KindUpdate {
		if first == 1 {
			return pipeUpdate1Replies[:n]
		}
		return pipeUpdate0Replies[:n]
	}
	if first == 1 {
		return pipeDelete1Replies[:n]
	}
	return pipeDelete0Replies[:n]
}

func stampPipeDMLReplies(dst []byte, kind sqlast.Kind, affected []int64, status byte) []byte {
	if status == statusIdle {
		if pre := prebakedPipeDMLReplies(kind, affected); pre != nil {
			need := len(pre)
			if cap(dst) < need {
				dst = make([]byte, need)
			} else {
				dst = dst[:need]
			}
			copy(dst, pre)
			return dst
		}
	}
	out := dst[:0]
	for _, aff := range affected {
		out = append(out, fusedBindCompleteBytes[:]...)
		out = appendFusedCommandCompleteDML(out, kind, aff)
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
	}
	return out
}

func prebakedPipeDMLReply1(kind sqlast.Kind, affected int64) []byte {
	if affected != 0 && affected != 1 {
		return nil
	}
	if kind == sqlast.KindUpdate {
		if affected == 1 {
			return pipeUpdate1Replies[:pipeDMLReplyLen]
		}
		return pipeUpdate0Replies[:pipeDMLReplyLen]
	}
	if affected == 1 {
		return pipeDelete1Replies[:pipeDMLReplyLen]
	}
	return pipeDelete0Replies[:pipeDMLReplyLen]
}

// tryFusedDMLInline executes one complete fused Bind+Execute(0)+Sync DML
// statement (or coalesced batch of up to pipeDMLMaxBatch matching frames)
// directly from raw socket bytes into rc with zero rxRing, bufio.Reader,
// message-parser, or bufio.Writer overhead.
//
// Strictly runs on a detached sticky worker goroutine (never on the shared
// reactor event loop). Returns (consumed, handled, alive).
func (s *session) tryFusedDMLInline(data []byte, rc *reactorConn) (consumed int, handled bool, alive bool) {
	if s == nil || len(s.directPending) != 0 || s.failed ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange ||
		s.notifyPending.Load() {
		return 0, false, true
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return 0, false, true
	}
	if s.w == nil || s.w.bw.Buffered() != 0 || s.r == nil || s.r.buffered() != 0 {
		return 0, false, true
	}
	if len(data) < 5+fusedExecuteSyncLen || data[0] != msgBind {
		return 0, false, true
	}
	msgLen := int(binary.BigEndian.Uint32(data[1:5]))
	if msgLen < 4 {
		return 0, false, true
	}
	bindEnd := 1 + msgLen
	if bindEnd+fusedExecuteSyncLen > len(data) || !fusedTailMatches(data[bindEnd:]) {
		return 0, false, true
	}
	body := data[5:bindEnd]
	var view pgBindView
	if !parseBindZeroCopy(body, &view) || view.portalLen != 0 {
		return 0, false, true
	}
	var stmt *prepared
	var ok bool
	if view.stmtLen == 0 {
		stmt, ok = s.unnamedStmt, s.unnamedStmt != nil
	} else {
		stmt, ok = s.statements[string(view.stmtName(body))]
	}
	if !ok || stmt == nil || stmt.runtime == nil || stmt.runtime.ReturnsRows() {
		return 0, false, true
	}
	kind := stmt.runtime.Kind()
	firstEnd := bindEnd + fusedExecuteSyncLen
	if kind == sqlast.KindInsert {
		ib, iok := stmt.runtime.(BackendDirectPGv3InsertBatch)
		if !iok {
			return 0, false, true
		}
		return s.execInlineInsertBatch(data, body, &view, stmt, ib, firstEnd, rc)
	}
	if kind != sqlast.KindUpdate && kind != sqlast.KindDelete {
		return 0, false, true
	}
	de, dok := stmt.runtime.(BackendDirectPGv3ExecInt64)
	if !dok {
		return 0, false, true
	}
	nParams := int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return 0, false, true
	}
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) != nParams {
			return 0, false, true
		}
		for i := range nParams {
			if stmt.paramOrder[i] != i+1 {
				return 0, false, true
			}
		}
	}
	var declaredOIDs [2]int32
	var params [2]int64
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return 0, false, true
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			stmt.paramTypes[i] != sqldriver.ParamTypeOther {
			return 0, false, true
		}
		if i < len(stmt.paramOIDs) {
			declaredOIDs[i] = stmt.paramOIDs[i]
		}
		v, isNull, parsed := view.decodeInt64(body, i, declaredOIDs[i])
		if !parsed || isNull {
			return 0, false, true
		}
		params[i] = v
	}

	firstStmtName := view.stmtName(body)
	var batchK int
	var totalConsumed int
	var be BackendDirectPGv3ExecInt64Batch
	if be, ok = stmt.runtime.(BackendDirectPGv3ExecInt64Batch); ok {
		batchK, totalConsumed = s.scanFusedDMLBatchFrom(data, firstEnd, firstStmtName, params, nParams, declaredOIDs)
	} else {
		batchK, totalConsumed = 1, firstEnd
	}

	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return 0, false, true
	}
	var stats *stmtStatsRegistry
	var execStart time.Time
	if s.server != nil {
		if stats = s.server.stmtStats; stats != nil {
			execStart = time.Now()
		}
	}
	var derr error
	var singleAff int64
	var affSlice []int64
	if batchK >= 2 {
		affSlice = s.fusedFlusher.dmlAffected[:batchK]
		var bHandled bool
		bHandled, derr = be.ExecDirectPGv3Int64Batch(s.operationContext(), s.fusedFlusher.dmlParams[:batchK], nParams, affSlice)
		if !bHandled && derr == nil {
			_ = s.takeCancel()
			s.endCancelable()
			return 0, false, true
		}
	} else {
		var sHandled bool
		singleAff, sHandled, derr = de.ExecDirectPGv3Int64(s.operationContext(), params, nParams)
		if !sHandled {
			_ = s.takeCancel()
			s.endCancelable()
			return 0, false, true
		}
	}
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	_ = s.takeCancel()
	if derr != nil {
		s.endCancelable()
		s.endImplicitTransaction()
		pgErr := asPGErrorIn(derr, stmt.sql)
		s.w.errorResponse(pgErr)
		if pgErr.severity == "FATAL" {
			_ = s.flush()
			return totalConsumed, true, false
		}
		s.writeReadyForQuery()
		return totalConsumed, true, s.flush() == nil
	}
	if stats != nil {
		if batchK >= 2 {
			perOp := time.Since(execStart) / time.Duration(batchK)
			for i := range batchK {
				stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), perOp, affSlice[i])
			}
		} else {
			stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), time.Since(execStart), singleAff)
		}
	}
	s.endCancelable()
	s.endImplicitTransaction()
	if s.replyWaiter != nil {
		s.replyWaiter.AwaitReply()
	}
	if s.server != nil && s.server.opts.WriteTimeout > 0 {
		s.refreshWriteDeadline(rc, s.server.opts.WriteTimeout)
	}
	status := s.transactionStatus()
	var reply []byte
	if status == statusIdle {
		if batchK >= 2 {
			reply = prebakedPipeDMLReplies(kind, affSlice)
		} else {
			reply = prebakedPipeDMLReply1(kind, singleAff)
		}
	}
	if reply != nil {
		s.w.sent += int64(len(reply))
		_, werr := rc.Write(reply)
		return totalConsumed, true, werr == nil
	}
	var out []byte
	if batchK >= 2 {
		out = stampPipeDMLReplies(s.w.buf[:0], kind, affSlice, status)
	} else {
		out = append(s.w.buf[:0], fusedBindCompleteBytes[:]...)
		out = appendFusedCommandCompleteDML(out, kind, singleAff)
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
	}
	s.w.buf = out
	s.w.sent += int64(len(out))
	_, werr := rc.Write(out)
	s.w.buf = out[:0]
	return totalConsumed, true, werr == nil
}

func (s *session) execInlineInsertBatch(
	data, firstBody []byte,
	firstView *pgBindView,
	stmt *prepared,
	ib BackendDirectPGv3InsertBatch,
	firstEnd int,
	rc *reactorConn,
) (consumed int, handled bool, alive bool) {
	nParams := int(firstView.paramCount)
	if nParams < 1 || nParams > sqldriver.DirectInsertMaxParams || nParams != stmt.wireParams {
		return 0, false, true
	}
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) != nParams {
			return 0, false, true
		}
		for i := range nParams {
			if stmt.paramOrder[i] != i+1 {
				return 0, false, true
			}
		}
	}
	var declaredOIDs [sqldriver.DirectInsertMaxParams]int32
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return 0, false, true
		}
		if i < len(stmt.paramOIDs) {
			declaredOIDs[i] = stmt.paramOIDs[i]
		}
	}
	insRows := &s.fusedFlusher.insRows
	for i := range nParams {
		if !decodeFusedInsertArg(firstView, firstBody, i, declaredOIDs[i], &insRows[0].Args[i]) {
			return 0, false, true
		}
	}
	firstStmtName := firstView.stmtName(firstBody)
	k, totalConsumed := s.scanFusedInsertBatchFrom(data, firstEnd, firstStmtName, nParams, declaredOIDs)
	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return 0, false, true
	}
	var stats *stmtStatsRegistry
	var execStart time.Time
	if s.server != nil {
		if stats = s.server.stmtStats; stats != nil {
			execStart = time.Now()
		}
	}
	affected := s.fusedFlusher.dmlAffected[:k]
	iHandled, derr := ib.ExecDirectPGv3InsertBatch(s.operationContext(), insRows[:k], nParams, affected)
	if !iHandled && derr == nil {
		_ = s.takeCancel()
		s.endCancelable()
		return 0, false, true
	}
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	_ = s.takeCancel()
	if derr != nil {
		s.endCancelable()
		s.endImplicitTransaction()
		pgErr := asPGErrorIn(derr, stmt.sql)
		s.w.errorResponse(pgErr)
		if pgErr.severity == "FATAL" {
			_ = s.flush()
			return totalConsumed, true, false
		}
		s.writeReadyForQuery()
		return totalConsumed, true, s.flush() == nil
	}
	if stats != nil {
		perOp := time.Since(execStart) / time.Duration(k)
		for i := range k {
			stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), perOp, affected[i])
		}
	}
	s.endCancelable()
	s.endImplicitTransaction()
	if s.replyWaiter != nil {
		s.replyWaiter.AwaitReply()
	}
	if s.server != nil && s.server.opts.WriteTimeout > 0 {
		s.refreshWriteDeadline(rc, s.server.opts.WriteTimeout)
	}
	status := s.transactionStatus()
	if status == statusIdle {
		pre := pipeInsert1Replies[:k*pipeInsertReplyLen]
		s.w.sent += int64(len(pre))
		_, werr := rc.Write(pre)
		return totalConsumed, true, werr == nil
	}
	out := s.w.buf[:0]
	for range k {
		out = append(out, fusedBindCompleteBytes[:]...)
		out = append(out, fusedInsert1Bytes[:]...)
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
	}
	s.w.buf = out
	s.w.sent += int64(len(out))
	_, werr := rc.Write(out)
	s.w.buf = out[:0]
	return totalConsumed, true, werr == nil
}

func (s *session) scanFusedDMLBatchFrom(
	peek []byte,
	remStart int,
	firstStmtName []byte,
	firstParams [2]int64,
	nParams int,
	declaredOIDs [2]int32,
) (batchK int, endOff int) {
	paramsBuf := &s.fusedFlusher.dmlParams
	paramsBuf[0] = firstParams
	k := 1
	off := remStart
	for k < pipeDMLMaxBatch && off+5 <= len(peek) && peek[off] == msgBind {
		msgLen := int(binary.BigEndian.Uint32(peek[off+1 : off+5]))
		if msgLen < 4 {
			break
		}
		bindEnd := off + 1 + msgLen
		if bindEnd+fusedExecuteSyncLen > len(peek) || !fusedTailMatches(peek[bindEnd:]) {
			break
		}
		bindBody := peek[off+5 : bindEnd]
		var view pgBindView
		if !parseBindZeroCopy(bindBody, &view) || view.portalLen != 0 || int(view.paramCount) != nParams {
			break
		}
		if !bytes.Equal(view.stmtName(bindBody), firstStmtName) {
			break
		}
		var opParams [2]int64
		ok := true
		for i := range nParams {
			v, isNull, parsed := view.decodeInt64(bindBody, i, declaredOIDs[i])
			if !parsed || isNull {
				ok = false
				break
			}
			opParams[i] = v
		}
		if !ok {
			break
		}
		paramsBuf[k] = opParams
		k++
		off = bindEnd + fusedExecuteSyncLen
	}
	return k, off
}

func (s *session) scanFusedInsertBatchFrom(
	peek []byte,
	remStart int,
	firstStmtName []byte,
	nParams int,
	declaredOIDs [sqldriver.DirectInsertMaxParams]int32,
) (batchK int, endOff int) {
	insRows := &s.fusedFlusher.insRows
	k := 1
	off := remStart
	for k < pipeDMLMaxBatch && off+5 <= len(peek) && peek[off] == msgBind {
		msgLen := int(binary.BigEndian.Uint32(peek[off+1 : off+5]))
		if msgLen < 4 {
			break
		}
		bindEnd := off + 1 + msgLen
		if bindEnd+fusedExecuteSyncLen > len(peek) || !fusedTailMatches(peek[bindEnd:]) {
			break
		}
		bindBody := peek[off+5 : bindEnd]
		var view pgBindView
		if !parseBindZeroCopy(bindBody, &view) || view.portalLen != 0 || int(view.paramCount) != nParams {
			break
		}
		if !bytes.Equal(view.stmtName(bindBody), firstStmtName) {
			break
		}
		ok := true
		for i := range nParams {
			if !decodeFusedInsertArg(&view, bindBody, i, declaredOIDs[i], &insRows[k].Args[i]) {
				ok = false
				break
			}
		}
		if !ok {
			break
		}
		k++
		off = bindEnd + fusedExecuteSyncLen
	}
	return k, off
}

// scanFusedDMLBatch peeks ahead in s.r.br for up to pipeDMLMaxBatch-1
// additional back-to-back Bind + Execute(0) + Sync frames targeting the exact
// same prepared statement and parameter count.
//
// It performs zero allocations and never mutates reader state. Returns batchK
// (total ops including firstParams) and totalTailBytes covering the first
// frame's Execute+Sync plus all coalesced subsequent frames.
func (s *session) scanFusedDMLBatch(
	stmt *prepared,
	firstStmtName []byte,
	firstParams [2]int64,
	nParams int,
) (batchK int, totalTailBytes int) {
	avail := s.r.br.Buffered()
	remStart := s.r.pending + fusedExecuteSyncLen
	if avail-remStart < 5+fusedExecuteSyncLen {
		return 1, fusedExecuteSyncLen
	}
	peek, err := s.r.br.Peek(avail)
	if err != nil || len(peek) < remStart+5+fusedExecuteSyncLen {
		return 1, fusedExecuteSyncLen
	}
	var declaredOIDs [2]int32
	for i := range nParams {
		if i < len(stmt.paramOIDs) {
			declaredOIDs[i] = stmt.paramOIDs[i]
		}
	}
	k, off := s.scanFusedDMLBatchFrom(peek, remStart, firstStmtName, firstParams, nParams, declaredOIDs)
	return k, off - s.r.pending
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

func (s *session) tryFusedInsertBatch(
	firstBody []byte,
	firstView *pgBindView,
	stmt *prepared,
	ib BackendDirectPGv3InsertBatch,
) (bool, error) {
	nParams := int(firstView.paramCount)
	if nParams < 1 || nParams > sqldriver.DirectInsertMaxParams || nParams != stmt.wireParams {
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
	var declaredOIDs [sqldriver.DirectInsertMaxParams]int32
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return false, nil
		}
		if i < len(stmt.paramOIDs) {
			declaredOIDs[i] = stmt.paramOIDs[i]
		}
	}
	insRows := &s.fusedFlusher.insRows
	for i := range nParams {
		if !decodeFusedInsertArg(firstView, firstBody, i, declaredOIDs[i], &insRows[0].Args[i]) {
			return false, nil
		}
	}
	firstStmtName := firstView.stmtName(firstBody)
	k := 1
	totalTailBytes := fusedExecuteSyncLen
	avail := s.r.br.Buffered()
	remStart := s.r.pending + fusedExecuteSyncLen
	if avail-remStart >= 5+fusedExecuteSyncLen {
		if peek, err := s.r.br.Peek(avail); err == nil && len(peek) >= remStart+5+fusedExecuteSyncLen {
			off := remStart
			for k < pipeDMLMaxBatch && off+5 <= len(peek) && peek[off] == msgBind {
				msgLen := int(binary.BigEndian.Uint32(peek[off+1 : off+5]))
				if msgLen < 4 {
					break
				}
				bindEnd := off + 1 + msgLen
				if bindEnd+fusedExecuteSyncLen > len(peek) || !fusedTailMatches(peek[bindEnd:]) {
					break
				}
				bindBody := peek[off+5 : bindEnd]
				var view pgBindView
				if !parseBindZeroCopy(bindBody, &view) || view.portalLen != 0 || int(view.paramCount) != nParams {
					break
				}
				if !bytes.Equal(view.stmtName(bindBody), firstStmtName) {
					break
				}
				ok := true
				for i := range nParams {
					if !decodeFusedInsertArg(&view, bindBody, i, declaredOIDs[i], &insRows[k].Args[i]) {
						ok = false
						break
					}
				}
				if !ok {
					break
				}
				k++
				off = bindEnd + fusedExecuteSyncLen
			}
			totalTailBytes = off - s.r.pending
		}
	}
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
	affected := s.fusedFlusher.dmlAffected[:k]
	handled, derr := ib.ExecDirectPGv3InsertBatch(s.operationContext(), insRows[:k], nParams, affected)
	if !handled && derr == nil {
		_ = s.takeCancel()
		s.endCancelable()
		return false, nil
	}
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	s.r.pending += totalTailBytes
	s.r.received += int64(totalTailBytes)
	_ = s.takeCancel()
	if derr != nil {
		s.endCancelable()
		return true, asPGErrorIn(derr, stmt.sql)
	}
	if stats != nil {
		perOp := time.Since(execStart) / time.Duration(k)
		for i := range k {
			stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), perOp, affected[i])
		}
	}
	// Pre-baked INSERT 0 1 reply stamp emitted only after DataSync succeeded.
	pre := pipeInsert1Replies[:k*pipeInsertReplyLen]
	w := s.w
	pipelineWait := s.r.hasCompleteMessage() && w.bw.Available() >= 256 && !s.failed
	if !pipelineWait && w.bw.Buffered() == 0 && !s.notifyPending.Load() && s.conn != nil && s.transactionStatus() == statusIdle {
		s.endCancelable()
		return true, w.writeDirect(s.conn, pre)
	}
	s.endCancelable()
	status := s.transactionStatus()
	if status == statusIdle {
		w.write(pre)
	} else {
		out := w.buf[:0]
		for range k {
			out = append(out, fusedBindCompleteBytes[:]...)
			out = append(out, fusedInsert1Bytes[:]...)
			out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
		}
		w.buf = out
		w.write(out)
		w.buf = out[:0]
	}
	if pipelineWait {
		return true, nil
	}
	return true, s.flush()
}

func (s *session) execFusedDirectDMLBatch(
	stmt *prepared,
	be BackendDirectPGv3ExecInt64Batch,
	kind sqlast.Kind,
	batchK int,
	nParams int,
	totalTailBytes int,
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
	params := s.fusedFlusher.dmlParams[:batchK]
	affected := s.fusedFlusher.dmlAffected[:batchK]
	handled, derr := be.ExecDirectPGv3Int64Batch(s.operationContext(), params, nParams, affected)
	if !handled && derr == nil {
		_ = s.takeCancel()
		s.endCancelable()
		return false, nil
	}
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	s.r.pending += totalTailBytes
	s.r.received += int64(totalTailBytes)
	_ = s.takeCancel()
	if derr != nil {
		s.endCancelable()
		return true, asPGErrorIn(derr, stmt.sql)
	}
	if stats != nil {
		perOp := time.Since(execStart) / time.Duration(batchK)
		for i := range batchK {
			stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), perOp, affected[i])
		}
	}
	w := s.w
	pipelineWait := s.r.hasCompleteMessage() && w.bw.Available() >= 256 && !s.failed
	if !pipelineWait && w.bw.Buffered() == 0 && !s.notifyPending.Load() && s.conn != nil {
		s.endCancelable()
		status := s.transactionStatus()
		if status == statusIdle {
			if pre := prebakedPipeDMLReplies(kind, affected); pre != nil {
				return true, w.writeDirect(s.conn, pre)
			}
		}
		out := stampPipeDMLReplies(w.buf[:0], kind, affected, status)
		w.buf = out
		werr := w.writeDirect(s.conn, out)
		w.buf = w.buf[:0]
		return true, werr
	}
	s.endCancelable()
	status := s.transactionStatus()
	if status == statusIdle {
		if pre := prebakedPipeDMLReplies(kind, affected); pre != nil {
			w.write(pre)
		} else {
			out := stampPipeDMLReplies(w.buf[:0], kind, affected, status)
			w.buf = out
			w.write(out)
			w.buf = out[:0]
		}
	} else {
		out := stampPipeDMLReplies(w.buf[:0], kind, affected, status)
		w.buf = out
		w.write(out)
		w.buf = out[:0]
	}
	if pipelineWait {
		return true, nil
	}
	return true, s.flush()
}

func (s *session) execFusedDirectDML(
	stmt *prepared,
	de BackendDirectPGv3ExecInt64,
	kind sqlast.Kind,
	params [2]int64,
	nParams int,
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

	affected, handled, derr := de.ExecDirectPGv3Int64(s.operationContext(), params, nParams)
	if !handled {
		_ = s.takeCancel()
		s.endCancelable()
		return false, nil
	}

	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	s.r.pending += fusedExecuteSyncLen
	s.r.received += fusedExecuteSyncLen
	_ = s.takeCancel()

	if derr != nil {
		s.endCancelable()
		return true, asPGErrorIn(derr, stmt.sql)
	}
	if stats != nil {
		stats.recordForPreparedShard(stmt, s.database, s.user, uint64(s.pid), time.Since(execStart), affected)
	}

	w := s.w
	pipelineWait := s.r.hasCompleteMessage() && w.bw.Available() >= 256 && !s.failed
	if !pipelineWait && w.bw.Buffered() == 0 && !s.notifyPending.Load() && s.conn != nil {
		s.endCancelable()
		status := s.transactionStatus()
		if status == statusIdle {
			if pre := prebakedPipeDMLReply1(kind, affected); pre != nil {
				return true, w.writeDirect(s.conn, pre)
			}
		}
		out := append(w.buf[:0], fusedBindCompleteBytes[:]...)
		out = appendFusedCommandCompleteDML(out, kind, affected)
		out = append(out, msgReadyForQuery, 0, 0, 0, 5, status)
		w.buf = out
		derr := w.writeDirect(s.conn, out)
		w.buf = w.buf[:0]
		return true, derr
	}

	out := append(w.buf[:0], fusedBindCompleteBytes[:]...)
	out = appendFusedCommandCompleteDML(out, kind, affected)
	w.write(out)
	w.buf = out[:0]
	s.writeReadyForQuery()
	if pipelineWait {
		return true, nil
	}
	return true, s.flush()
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
