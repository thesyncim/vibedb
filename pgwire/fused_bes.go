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
	pipeReadMaxBatch           = 32
)

var (
	fusedExecuteSyncBytes = [fusedExecuteSyncLen]byte{
		msgExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0,
		msgSync, 0, 0, 0, 4,
	}
	fusedParseCompleteBytes = [5]byte{msgParseComplete, 0, 0, 0, 4}
	fusedBindCompleteBytes  = [5]byte{msgBindComplete, 0, 0, 0, 4}
	fusedSelect1Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', 0}
	fusedSelect0Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '0', 0}
	fusedUpdate1Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '1', 0}
	fusedUpdate0Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '0', 0}
	fusedDelete1Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '1', 0}
	fusedDelete0Bytes       = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '0', 0}
	fusedInsert1Bytes       = [16]byte{msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '1', 0}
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
	f.s.w.out = f.s.w.out[:0]
	return f.s.w.writeRaw(buf)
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

// resolveFusedSelectStmt parses a raw Bind body, resolves its prepared SELECT
// statement (reusing cachedStmt when the statement name matches cachedName),
// and decodes up to 2 non-NULL int64 parameters and result formats with zero
// heap allocations.
func (s *session) resolveFusedSelectStmt(
	body []byte,
	view *pgBindView,
	cachedName []byte,
	cachedStmt *prepared,
	cachedDW BackendDirectPGv3Int64Writer,
) (name []byte, stmt *prepared, dw BackendDirectPGv3Int64Writer, params [2]int64, nParams int, resultFormats []int16, ok bool) {
	if !parseBindZeroCopy(body, view) || view.portalLen != 0 {
		return nil, nil, nil, params, 0, nil, false
	}
	name = view.stmtName(body)
	if cachedStmt != nil && bytes.Equal(name, cachedName) {
		stmt, dw = cachedStmt, cachedDW
	} else {
		var found bool
		if view.stmtLen == 0 {
			stmt, found = s.unnamedStmt, s.unnamedStmt != nil
		} else {
			stmt, found = s.statements[string(name)]
		}
		if !found || stmt == nil || stmt.runtime == nil ||
			len(stmt.directColOIDs) == 0 || !stmt.runtime.ReturnsRows() ||
			stmt.runtime.Kind() != sqlast.KindSelect {
			return nil, nil, nil, params, 0, nil, false
		}
		dw, found = stmt.runtime.(BackendDirectPGv3Int64Writer)
		if !found {
			return nil, nil, nil, params, 0, nil, false
		}
	}
	nParams = int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return nil, nil, nil, params, 0, nil, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return nil, nil, nil, params, 0, nil, false
	}
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) != nParams {
			return nil, nil, nil, params, 0, nil, false
		}
		for i := range nParams {
			if stmt.paramOrder[i] != i+1 {
				return nil, nil, nil, params, 0, nil, false
			}
		}
	}
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return nil, nil, nil, params, 0, nil, false
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			!stmt.paramTypes[i].Unlike() {
			return nil, nil, nil, params, 0, nil, false
		}
		var declaredOID int32
		if i < len(stmt.paramOIDs) {
			declaredOID = stmt.paramOIDs[i]
		}
		v, isNull, parsed := view.decodeInt64(body, i, declaredOID)
		if !parsed || isNull {
			return nil, nil, nil, params, 0, nil, false
		}
		params[i] = v
	}
	resultFormats, ok = view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok {
		return nil, nil, nil, params, 0, nil, false
	}
	return name, stmt, dw, params, nParams, resultFormats, true
}

// tryFusedBindExecuteSyncRaw fuses a raw Bind body + buffered
// (Describe(P)+)Execute(0)+Sync — and any consecutive eligible frames already
// sitting in the session read buffer up to pipeReadMaxBatch — straight into one
// coalesced reply buffer with one cancel window, minimal atomic cancel checks,
// statement-pointer reuse, and zero heap allocations.
//
// Returns handled=false with zero bytes emitted and reader state unchanged on
// any malformed frame or ineligible first statement.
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
	peek, err := s.r.br.Peek(s.r.br.Buffered())
	if err != nil || len(peek) < s.r.pending+fusedExecuteSyncLen {
		return false, nil
	}
	tailLen, describe := fusedSelectTail(peek[s.r.pending:])
	if tailLen == 0 {
		return false, nil
	}
	var view pgBindView
	name, stmt, dw, params, nParams, resultFormats, ok := s.resolveFusedSelectStmt(body, &view, nil, nil, nil)
	if !ok {
		return false, nil
	}
	return s.execFusedReadBurst(peek[s.r.pending:], tailLen, describe, name, stmt, dw, params, nParams, resultFormats)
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
	_, stmt, _, params, nParams, resultFormats, ok := s.resolveFusedSelectStmt(bindBody, &view, nil, nil, nil)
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
		if affected >= 0 && affected <= 9 {
			return append(dst, msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '0'+byte(affected), 0)
		}
		start := len(dst)
		dst = append(dst, msgCommandComplete, 0, 0, 0, 0, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ')
		dst = strconv.AppendInt(dst, affected, 10)
		dst = append(dst, 0)
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst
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

func (s *session) execFusedReadBurst(
	tail []byte,
	firstTailLen int,
	describe bool,
	name []byte,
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
	var burstStart time.Time
	var statStmts [pipeReadMaxBatch]*prepared
	var statRows [pipeReadMaxBatch]int64
	if s.server != nil {
		if stats = s.server.stmtStats; stats != nil {
			burstStart = time.Now()
		}
	}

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
			next := tail[consumed:]
			if len(next) < 5+fusedExecuteSyncLen || next[0] != msgBind {
				break
			}
			size := int(binary.BigEndian.Uint32(next[1:5]))
			if size < 4 || 1+size > len(next) {
				break
			}
			nextTail, nextDescribe := fusedSelectTail(next[1+size:])
			if nextTail == 0 {
				break
			}
			nextName, nextStmt, nextDW, nextParams, nextNParams, nextFormats, ok := s.resolveFusedSelectStmt(
				next[5:1+size], &view, name, stmt, dw,
			)
			if !ok {
				break
			}
			name, stmt, dw = nextName, nextStmt, nextDW
			params, nParams, resultFormats, describe = nextParams, nextNParams, nextFormats, nextDescribe
			frameUsed = 1 + size + nextTail
		}

		var desc []byte
		if describe {
			var derr error
			desc, derr = stmt.rowDescription(resultFormats)
			if derr != nil {
				if executed == 0 {
					f.s = nil
					f.sent = false
					s.endCancelable()
					return false, nil
				}
				break
			}
		}

		frameStart := len(w.out)
		// Pre-place BindComplete (and RowDescription when Describe(P) was sent)
		// right before DataRows so every frame stays contiguous in w.out.
		dst := append(w.out, fusedBindCompleteBytes[:]...)
		if len(desc) != 0 {
			dst = append(dst, desc...)
		}
		written, rows, handled, werr := dw.WriteDirectPGv3Int64(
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
			w.out = w.out[:frameStart]
			if executed == 0 {
				f.s = nil
				f.sent = false
				s.endCancelable()
				return false, nil
			}
			break
		}
		if werr != nil && !sentAny {
			w.out = w.out[:frameStart]
			if executed == 0 {
				f.s = nil
				f.sent = false
				_ = s.takeCancel()
				s.endCancelable()
				return false, nil
			}
			break
		}
		if werr != nil && sentAny {
			f.s = nil
			f.sent = false
			w.out = w.out[:0]
			_ = s.takeCancel()
			s.endCancelable()
			return true, asPGErrorIn(werr, stmt.sql)
		}

		w.out = appendFusedCommandCompleteSelect(w.out, rows)
		w.out = append(w.out, fusedReadyIdle[:]...)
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

	f.s = nil
	f.sent = false

	// Replace any lingering unnamed portal cleanly, matching PostgreSQL Bind.
	if old := s.unnamedPortal; old != nil {
		s.deletePortal("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
	s.r.pending += consumed
	s.r.received += int64(consumed)
	_ = s.takeCancel()

	if stats != nil {
		each := time.Since(burstStart) / time.Duration(executed)
		for i := range executed {
			stats.recordForPreparedShard(statStmts[i], s.database, s.user, uint64(s.pid), each, statRows[i])
		}
	}

	flushBase := base
	if sentAny {
		flushBase = 0
	}
	if len(w.out) > flushBase {
		w.sent += int64(len(w.out) - flushBase)
	}

	pipelineWait := !sentAny && s.r.hasCompleteMessage() && w.available() >= 256 && !s.failed
	if !pipelineWait && !s.notifyPending.Load() {
		s.endCancelable()
		return true, w.flush()
	}
	if pipelineWait {
		return true, nil
	}
	return true, s.flush()
}
