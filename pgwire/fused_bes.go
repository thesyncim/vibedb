package pgwire

import (
	"encoding/binary"
	"math"
	"sync"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Exact wire bytes for consecutive Execute(portal="", maxRows=0) + Sync.
const (
	fusedExecuteSyncLen = 15
)

var fusedExecuteSyncBytes = [fusedExecuteSyncLen]byte{
	msgExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0,
	msgSync, 0, 0, 0, 4,
}

type fusedBESFlusher struct {
	s    *session
	sent bool
	fn   func([]byte) error
}

var fusedBESFlusherPool = sync.Pool{
	New: func() any {
		f := new(fusedBESFlusher)
		f.fn = f.flush
		return f
	},
}

func (f *fusedBESFlusher) flush(buf []byte) error {
	if len(buf) == 0 {
		return nil
	}
	if f.s.takeCancel() {
		return f.s.queryCanceledError()
	}
	if !f.sent {
		f.s.w.bindComplete()
		f.sent = true
	}
	f.s.w.write(buf)
	return f.s.w.err
}

func parseFusedInt64Param(raw []byte, format int16, declaredOID int32) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if format == formatBinary {
		switch len(raw) {
		case 8:
			if declaredOID != 0 && declaredOID != oidInt8 {
				return 0, false
			}
			return int64(binary.BigEndian.Uint64(raw)), true
		case 4:
			if declaredOID != oidInt4 {
				return 0, false
			}
			return int64(int32(binary.BigEndian.Uint32(raw))), true
		case 2:
			if declaredOID != oidInt2 {
				return 0, false
			}
			return int64(int16(binary.BigEndian.Uint16(raw))), true
		default:
			return 0, false
		}
	}
	if format != formatText {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
		if len(raw) == 1 {
			return 0, false
		}
	}
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	var u uint64
	for ; i < len(raw); i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (limit-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		return -int64(u), true
	}
	return int64(u), true
}

func fusedTailMatches(tail []byte) bool {
	if len(tail) < fusedExecuteSyncLen {
		return false
	}
	for i := range fusedExecuteSyncLen {
		if tail[i] != fusedExecuteSyncBytes[i] {
			return false
		}
	}
	return true
}

// tryFusedBindExecuteSync fuses consecutive Bind + Execute(portal="",
// maxRows=0) + Sync already buffered in s.r into a single direct VRS1 wire
// emission with zero []any allocations, zero portal map/struct churn, and one
// cancellation window.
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
	if !ok || stmt == nil || stmt.runtime == nil || len(stmt.directColOIDs) == 0 ||
		!stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindSelect {
		return false, nil
	}
	dw, ok := stmt.runtime.(BackendDirectPGv3Int64Writer)
	if !ok {
		return false, nil
	}
	nParams := len(m.params)
	if nParams != stmt.wireParams || nParams > 2 {
		return false, nil
	}
	if checkFormats("parameter", m.paramFormats, nParams) != nil ||
		checkFormats("result", m.resultFormats, len(stmt.cols)) != nil {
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

	s.beginCancelable()
	if s.takeCancel() {
		s.endCancelable()
		return false, nil
	}
	var execStart time.Time
	if s.server != nil && s.server.stmtStats != nil {
		execStart = time.Now()
	}

	f := fusedBESFlusherPool.Get().(*fusedBESFlusher)
	f.s = s
	f.sent = false

	w := s.w
	written, rows, handled, werr := dw.WriteDirectPGv3Int64(
		s.operationContext(),
		w.buf[:0],
		stmt.directColOIDs,
		m.resultFormats,
		params,
		nParams,
		f.fn,
	)
	sentAny := f.sent
	f.s = nil
	f.sent = false
	fusedBESFlusherPool.Put(f)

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
	if !sentAny {
		w.bindComplete()
	}
	if len(w.buf) != 0 {
		w.write(w.buf)
		w.buf = w.buf[:0]
	}
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(stmt, s.database, s.user, time.Since(execStart), rows)
	}
	w.commandCompleteSelect(int(rows))
	s.writeReadyForQuery()
	if s.r.hasCompleteMessage() && s.w.bw.Available() >= 256 && !s.failed {
		return true, nil
	}
	return true, s.flush()
}
