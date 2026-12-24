package pgwire

import (
	"sync"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type directPGv3Flusher struct {
	s    *session
	p    *portal
	sent bool
	fn   func([]byte) error
}

var directPGv3FlusherPool = sync.Pool{
	New: func() any {
		f := new(directPGv3Flusher)
		f.fn = f.flush
		return f
	},
}

func (f *directPGv3Flusher) flush(buf []byte) error {
	if len(buf) == 0 {
		return nil
	}
	if f.s.takeCancel() {
		return f.s.queryCanceledError()
	}
	f.p.rowsVerified = true
	f.sent = true
	f.s.w.write(buf)
	return f.s.w.err
}

// tryExecuteDirectPGv3 attempts to serve an eligible idle VRS1 SELECT directly
// into s.w.buf as PG v3 DataRow ('D') frames, bypassing query.Cell
// materialization and cursor iteration. Returns handled=false when the query
// should take the standard runtime cursor path.
func (s *session) tryExecuteDirectPGv3(p *portal, kind sqlast.Kind, limit int32) (bool, error) {
	if limit != 0 || kind != sqlast.KindSelect || p.stmt.runtime == nil || len(p.stmt.directColOIDs) == 0 {
		return false, nil
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return false, nil
	}
	dw, ok := p.stmt.runtime.(BackendDirectPGv3Writer)
	if !ok {
		return false, nil
	}
	s.invalidateRuntimePortals(p)

	f := directPGv3FlusherPool.Get().(*directPGv3Flusher)
	f.s = s
	f.p = p
	f.sent = false

	w := s.w
	written, rows, handled, err := dw.WriteDirectPGv3(
		p.operationContext(),
		w.buf[:0],
		p.stmt.directColOIDs,
		p.formats,
		p.args,
		f.fn,
	)
	sentAny := f.sent
	f.s = nil
	f.p = nil
	f.sent = false
	directPGv3FlusherPool.Put(f)

	w.buf = written
	if !handled {
		w.buf = w.buf[:0]
		return false, nil
	}
	if err != nil {
		if sentAny {
			w.buf = w.buf[:0]
			return true, asPGErrorIn(err, p.stmt.sql)
		}
		w.buf = w.buf[:0]
		_ = s.takeCancel()
		return true, s.backendError(err, p.stmt.sql)
	}
	if !sentAny && s.takeCancel() {
		w.buf = w.buf[:0]
		return true, s.queryCanceledError()
	}
	p.rowsVerified = true
	p.row = int(rows)
	p.state = portalExhausted
	if len(w.buf) != 0 {
		w.write(w.buf)
		w.buf = w.buf[:0]
	}
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(p.execStart), rows)
	}
	w.commandCompleteSelect(p.row)
	return true, nil
}
