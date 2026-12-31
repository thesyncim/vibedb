package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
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
	fusedSelect1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', 0}
	fusedSelect0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '0', 0}
	fusedUpdate1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '1', 0}
	fusedUpdate0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '0', 0}
	fusedDelete1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '1', 0}
	fusedDelete0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '0', 0}
	fusedInsert1Bytes = [16]byte{msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '1', 0}
)

type fusedBESFlusher struct {
	s           *session
	fn          func([]byte) error
	resultFmts  [pgMaxBindParamSpans]int16
	dmlParams   [pipeDMLMaxBatch][2]int64
	dmlAffected [pipeDMLMaxBatch]int64
	dmlErrs     [pipeDMLMaxBatch]error
	insRows     [pipeDMLMaxBatch]sqldriver.DirectInsertRow
	wireParams  [sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam
	// The session processes one binary turn at a time. Header reads,
	// arguments and replies use this scratch in sequence. Write consumes
	// the bytes synchronously before another frame can overwrite them.
	binHdr [max(binExecReq2Len, pipeDMLMaxBatch*binReplyHdrLen)]byte
	sent   bool
}

func (f *fusedBESFlusher) reset() {
	f.s = nil
	f.sent = false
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

func appendFusedCommandCompleteCount(dst []byte, prefix string, count int64) []byte {
	start := len(dst)
	dst = append(dst, msgCommandComplete, 0, 0, 0, 0)
	dst = append(dst, prefix...)
	dst = strconv.AppendInt(dst, count, 10)
	dst = append(dst, 0)
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func (s *session) replaceUnnamedPortal() {
	if old := s.portals.unnamed; old != nil {
		s.portals.delete("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
}

func (s *session) fusedIdle(checkRate, checkNotify bool) bool {
	return s != nil && len(s.directPending) == 0 && !s.failed &&
		!s.implicitExtended && !s.extendedStandalone && !s.extendedSessionChange &&
		(!checkRate || s.rate == nil) && (!checkNotify || !s.notifyPending.Load()) &&
		s.sql != nil && s.sql.State() == sqldriver.SessionIdle
}

func (s *session) peekFusedTail() ([]byte, bool) {
	if s.r == nil || s.r.br == nil || s.r.buffered() < fusedExecuteSyncLen {
		return nil, false
	}
	pending := s.r.pendingBytes()
	peek, err := s.r.br.Peek(s.r.br.Buffered())
	if err != nil || len(peek) < pending {
		return nil, false
	}
	return peek[pending:], true
}

func (s *session) stmtStatsStart() (*stmtStatsRegistry, time.Time) {
	if s.server != nil && s.server.stmtStats != nil {
		return s.server.stmtStats, time.Now()
	}
	return nil, time.Time{}
}

func sliceBindFrame(data []byte) (body, rest []byte, ok bool) {
	if len(data) < 5+fusedExecuteSyncLen || data[0] != msgBind {
		return nil, nil, false
	}
	end := 1 + int(binary.BigEndian.Uint32(data[1:5]))
	if end < 5 || end > len(data) {
		return nil, nil, false
	}
	return data[5:end], data[end:], true
}

func appendFusedCommandCompletePair(dst []byte, prefix string, one, zero []byte, count int64) []byte {
	switch count {
	case 1:
		return append(dst, one...)
	case 0:
		return append(dst, zero...)
	default:
		return appendFusedCommandCompleteCount(dst, prefix, count)
	}
}

func appendFusedCommandCompleteSelect(dst []byte, rows int64) []byte {
	return appendFusedCommandCompletePair(dst, "SELECT ", fusedSelect1Bytes[:], fusedSelect0Bytes[:], rows)
}

// fusedSelect resolves the unnamed portal against the prepared statement.
// A burst may reuse its preceding statement only for an identical name.
func (s *session) fusedSelect(body []byte, view *pgBindView, cachedName []byte, cached *prepared) ([]byte, *prepared) {
	if !parseBindZeroCopy(body, view) || view.portalLen != 0 {
		return nil, nil
	}
	name := view.stmtName(body)
	if cached != nil && bytes.Equal(name, cachedName) {
		return name, cached
	}
	stmt, ok := s.statements.getBytes(name)
	if !ok || stmt == nil || stmt.runtime == nil || len(stmt.directColOIDs) == 0 ||
		!stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindSelect {
		return nil, nil
	}
	return name, stmt
}

func (s *session) resolveFusedSelectStmt(
	body []byte, view *pgBindView, cachedName []byte, cachedStmt *prepared,
) (name []byte, stmt *prepared, params [2]int64, nParams int, resultFormats []int16, ok bool) {
	name, stmt = s.fusedSelect(body, view, cachedName, cachedStmt)
	if stmt == nil || stmt.directWriter == nil {
		return nil, nil, params, 0, nil, false
	}
	nParams = int(view.paramCount)
	if nParams != stmt.wireParams || nParams > 2 {
		return nil, nil, params, 0, nil, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return nil, nil, params, 0, nil, false
	}
	args := stmt.directArgs()
	if args > len(params) {
		return nil, nil, params, 0, nil, false
	}
	var values [2]int64
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return nil, nil, params, 0, nil, false
		}
		if i < len(stmt.paramTypes) &&
			stmt.paramTypes[i] != sqldriver.ParamTypeUnspecified &&
			!stmt.paramTypes[i].Unlike() {
			return nil, nil, params, 0, nil, false
		}
		declaredOID := stmt.parameterOID(i)
		v, isNull, parsed := view.decodeFusedInt64Strict(body, i, declaredOID)
		if !parsed || isNull {
			return nil, nil, params, 0, nil, false
		}
		values[i] = v
	}
	for i := range args {
		params[i] = values[stmt.directParam(i)]
	}
	resultFormats, ok = view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok || !validResultFormats(resultFormats) {
		return nil, nil, params, 0, nil, false
	}
	return name, stmt, params, args, resultFormats, true
}

func (s *session) resolveFusedParamsSelectStmt(
	body []byte, view *pgBindView, cachedName []byte, cachedStmt *prepared,
	outParams *[sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam,
) (name []byte, stmt *prepared, nArgs int, resultFormats []int16, ok bool) {
	name, stmt = s.fusedSelect(body, view, cachedName, cachedStmt)
	if stmt == nil || stmt.paramsWriter == nil {
		return nil, nil, 0, nil, false
	}
	nParams := int(view.paramCount)
	if nParams == 0 || nParams != stmt.wireParams || nParams > sqldriver.DirectWireMaxParams {
		return nil, nil, 0, nil, false
	}
	if !view.resultFormatsValidFor(len(stmt.cols)) {
		return nil, nil, 0, nil, false
	}
	nArgs = stmt.directArgs()
	if nArgs <= 0 || nArgs > sqldriver.DirectWireMaxParams {
		return nil, nil, 0, nil, false
	}
	for i := range nParams {
		if i < len(stmt.paramKinds) && stmt.paramKinds[i] != sqldriver.ParamScalar {
			return nil, nil, 0, nil, false
		}
	}
	for i := range nArgs {
		pIdx := stmt.directParam(i)
		if pIdx < 0 || pIdx >= nParams {
			return nil, nil, 0, nil, false
		}
		sp := view.params[pIdx]
		declaredOID := stmt.parameterOID(pIdx)
		fmtCode := view.paramFormat(body, pIdx)
		if fmtCode != formatText && (fmtCode != formatBinary || declaredOID == 0) {
			return nil, nil, 0, nil, false
		}
		var raw []byte
		if !sp.IsNull {
			raw = body[sp.Off : sp.Off+sp.Len : sp.Off+sp.Len]
			if fmtCode == formatText && !isValidPGUTF8(raw) {
				return nil, nil, 0, nil, false
			}
		}
		outParams[i] = sqldriver.DirectWireParam{
			OID:    declaredOID,
			Format: fmtCode,
			IsNull: sp.IsNull,
			Raw:    raw,
		}
	}
	resultFormats, ok = view.copyResultFormats(s.fusedFlusher.resultFmts[:], body)
	if !ok || !validResultFormats(resultFormats) {
		return nil, nil, 0, nil, false
	}
	return name, stmt, nArgs, resultFormats, true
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

func validResultFormats(fmts []int16) bool {
	for _, f := range fmts {
		if f != formatText && f != formatBinary {
			return false
		}
	}
	return true
}

func (view *pgBindView) decodeFusedInt64Strict(body []byte, i int, declaredOID int32) (int64, bool, bool) {
	fmtCode := view.paramFormat(body, i)
	switch fmtCode {
	case formatBinary:
		if declaredOID == 0 {
			return 0, false, false
		}
	case formatText:
		switch declaredOID {
		case 0, oidUnknown, oidInt2, oidInt4, oidInt8:
		default:
			return 0, false, false
		}
	default:
		return 0, false, false
	}
	v, isNull, parsed := view.decodeInt64(body, i, declaredOID)
	if !parsed || isNull {
		return 0, isNull, false
	}
	if fmtCode == formatText {
		switch declaredOID {
		case oidInt2:
			if v != int64(int16(v)) {
				return 0, false, false
			}
		case oidInt4:
			if v != int64(int32(v)) {
				return 0, false, false
			}
		}
	}
	return v, false, true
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

func inlineRejectFlush(_ []byte) error {
	return errInlineFlushNeeded
}

var errInlineFlushNeeded = errInlineFlush{}

type errInlineFlush struct{}

func (errInlineFlush) Error() string { return "pgwire: inline fused reply requires flush" }

// tryInlineSharedParseBindExec handles an unnamed Parse("")+Bind("")+[Describe]+
// Execute(0)+Sync burst on an L1 parseAgain miss by resolving the immutable plan
// metadata from Server.wireMeta and executing its SharedPointPlan directly into
// dst with 0 heap allocations.
func (s *session) tryInlineSharedParseBindExec(data, dst []byte) ([]byte, int, bool) {
	if !s.fusedIdle(false, true) || len(data) < 5 || data[0] != msgParse {
		return dst, 0, false
	}
	pubEpoch := s.publishedCatalogEpoch()
	if pubEpoch == 0 {
		return dst, 0, false
	}
	exec, ok := s.sql.(BackendSharedPointExecutor)
	if !ok {
		return dst, 0, false
	}
	pSize := int(binary.BigEndian.Uint32(data[1:5]))
	if pSize < 4+1+1+2 || 1+pSize >= len(data) {
		return dst, 0, false
	}
	pBody := data[5 : 1+pSize]
	if pBody[0] != 0 {
		return dst, 0, false
	}
	qEnd := bytes.IndexByte(pBody[1:], 0)
	if qEnd < 0 {
		return dst, 0, false
	}
	queryText := byteview.String(pBody[1 : 1+qEnd])
	wireTypes := pBody[2+qEnd:]
	if len(wireTypes) < 2 || len(wireTypes) != 2+4*int(binary.BigEndian.Uint16(wireTypes)) {
		return dst, 0, false
	}
	pos := 1 + pSize
	if pos+5 > len(data) || data[pos] != msgBind {
		return dst, 0, false
	}
	bSize := int(binary.BigEndian.Uint32(data[pos+1 : pos+5]))
	if bSize < 4 || pos+1+bSize > len(data) {
		return dst, 0, false
	}
	bindBody := data[pos+5 : pos+1+bSize]
	bindEnd := pos + 1 + bSize
	tailLen, describe := fusedSelectTail(data[bindEnd:])
	if tailLen == 0 {
		return dst, 0, false
	}
	meta := s.server.wireMeta.getWire(s.database, pubEpoch, s.typedResults, false, queryText, wireTypes)
	if meta == nil || meta.sharedPoint == nil || len(meta.directColOIDs) == 0 {
		return dst, 0, false
	}
	var view pgBindView
	if !parseBindZeroCopy(bindBody, &view) || view.stmtLen != 0 || view.portalLen != 0 {
		return dst, 0, false
	}
	nParams := int(view.paramCount)
	if nParams != meta.wireParams || nParams > sqldriver.DirectWireMaxParams {
		return dst, 0, false
	}
	if !view.resultFormatsValidFor(len(meta.cols)) {
		return dst, 0, false
	}
	resultFormats, ok := view.copyResultFormats(s.fusedFlusher.resultFmts[:], bindBody)
	if !ok {
		return dst, 0, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, 0, false
	}
	out := append(dst, frameParseComplete[:]...)
	out = append(out, pipelineBindComplete[:]...)
	if describe {
		desc, derr := meta.rowDescription(resultFormats)
		if derr != nil {
			_ = s.takeCancel()
			return dst, 0, false
		}
		out = append(out, desc...)
	}
	stats, execStart := s.stmtStatsStart()
	var (
		rows    int64
		handled bool
		err     error
	)
	if nParams <= 2 && (meta.directSeqParamCount == -1 || int(meta.directSeqParamCount) == nParams) {
		var ip [2]int64
		allInt := true
		for i := range nParams {
			if i < len(meta.paramKinds) && meta.paramKinds[i] != sqldriver.ParamScalar {
				allInt = false
				break
			}
			if i < len(meta.paramTypes) && meta.paramTypes[i] != sqldriver.ParamTypeUnspecified && !meta.paramTypes[i].Unlike() {
				allInt = false
				break
			}
			var declaredOID int32
			if i < len(meta.paramOIDs) {
				declaredOID = meta.paramOIDs[i]
			}
			v, isNull, parsed := view.decodeFusedInt64Strict(bindBody, i, declaredOID)
			if !parsed || isNull {
				allInt = false
				break
			}
			if declaredOID == 0 {
				var pt sqldriver.ParamType
				if i < len(meta.paramTypes) {
					pt = meta.paramTypes[i]
				}
				var colOID int32
				if i < len(meta.colParamOIDs) {
					colOID = meta.colParamOIDs[i]
				}
				if (pt == sqldriver.ParamTypeInt2 || colOID == oidInt2) && (v < math.MinInt16 || v > math.MaxInt16) {
					_ = s.takeCancel()
					return dst, 0, false
				}
				if (pt == sqldriver.ParamTypeInt4 || colOID == oidInt4) && (v < math.MinInt32 || v > math.MaxInt32) {
					_ = s.takeCancel()
					return dst, 0, false
				}
			}
			ip[i] = v
		}
		if allInt {
			out, rows, handled, err = exec.ExecSharedPointPGv3Int64(
				s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, resultFormats, ip, nParams,
			)
		}
	}
	if !handled && err == nil {
		nArgs := nParams
		if meta.paramOrder != nil {
			nArgs = len(meta.paramOrder)
			if nArgs > sqldriver.DirectWireMaxParams {
				_ = s.takeCancel()
				return dst, 0, false
			}
		}
		wireParams := &s.fusedFlusher.wireParams
		defer clear(wireParams[:nArgs])
		for a := range nArgs {
			wi := a
			if meta.paramOrder != nil {
				wi = meta.paramOrder[a] - 1
				if wi < 0 || wi >= nParams {
					_ = s.takeCancel()
					return dst, 0, false
				}
			}
			if wi < len(meta.paramKinds) && meta.paramKinds[wi] != sqldriver.ParamScalar {
				_ = s.takeCancel()
				return dst, 0, false
			}
			sp := view.params[wi]
			var declaredOID int32
			if wi < len(meta.paramOIDs) {
				declaredOID = meta.paramOIDs[wi]
			} else if wi < len(meta.colParamOIDs) {
				declaredOID = meta.colParamOIDs[wi]
			}
			fmtCode := view.paramFormat(bindBody, wi)
			var raw []byte
			if !sp.IsNull {
				raw = bindBody[sp.Off : sp.Off+sp.Len]
			}
			wireParams[a] = sqldriver.DirectWireParam{
				OID:    declaredOID,
				Format: fmtCode,
				IsNull: sp.IsNull,
				Raw:    raw,
			}
		}
		out, rows, handled, err = exec.ExecSharedPointPGv3Params(
			s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, resultFormats, wireParams, nArgs,
		)
	}
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, 0, false
	}
	if !s.setSharedUnnamed(meta) {
		return dst, 0, false
	}
	s.replaceUnnamedPortal()
	if stats != nil {
		s.server.recordStatementStatForSharedMeta(meta, s.database, s.user, uint64(s.pid), time.Since(execStart), rows)
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return appendReadyForQuery(out, s.transactionStatus()), bindEnd + tailLen, true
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

func appendFusedCommandCompleteDML(dst []byte, kind sqlast.Kind, affected int64) []byte {
	switch kind {
	case sqlast.KindInsert:
		if affected == 1 {
			return append(dst, fusedInsert1Bytes[:]...)
		}
		if affected >= 0 && affected <= 9 {
			return append(dst, msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '0'+byte(affected), 0)
		}
		return appendFusedCommandCompleteCount(dst, "INSERT 0 ", affected)
	case sqlast.KindUpdate:
		return appendFusedCommandCompletePair(dst, "UPDATE ", fusedUpdate1Bytes[:], fusedUpdate0Bytes[:], affected)
	default:
		return appendFusedCommandCompletePair(dst, "DELETE ", fusedDelete1Bytes[:], fusedDelete0Bytes[:], affected)
	}
}

func (view *pgBindView) decodeFusedInsertArg(body []byte, i int, declaredOID int32, out *sqldriver.DirectInsertArg) bool {
	if i < 0 || i >= int(view.paramCount) {
		return false
	}
	sp := view.params[i]
	if sp.IsNull {
		return false
	}
	fmtCode := view.paramFormat(body, i)
	if fmtCode != formatText && (fmtCode != formatBinary || declaredOID == 0) {
		return false
	}
	if declaredOID == oidInt2 || declaredOID == oidInt4 || declaredOID == oidInt8 {
		v, ok := decodeFusedInt64Span(body, sp, fmtCode, declaredOID)
		if !ok {
			return false
		}
		if fmtCode == formatText && ((declaredOID == oidInt2 && v != int64(int16(v))) || (declaredOID == oidInt4 && v != int64(int32(v)))) {
			return false
		}
		out.IntVal = v
		out.TextVal = nil
		out.IsText = false
		return true
	}
	if declaredOID == oidText || declaredOID == oidVarchar || declaredOID == 0 {
		raw := body[sp.Off : sp.Off+sp.Len : sp.Off+sp.Len]
		if !isValidPGUTF8(raw) {
			return false
		}
		out.IntVal = 0
		out.TextVal = raw
		out.IsText = true
		return true
	}
	return false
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
