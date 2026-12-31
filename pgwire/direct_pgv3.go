package pgwire

import (
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/memlife"
)

type directPGv3Flusher struct {
	s    *session
	p    *portal
	sent bool
	fn   func([]byte) error
}

var directPGv3FlusherPool = memlife.NewPool(func() *directPGv3Flusher {
	f := new(directPGv3Flusher)
	f.fn = f.flush
	return f
}, (*directPGv3Flusher).resetForPool)

func (f *directPGv3Flusher) resetForPool() bool {
	*f = directPGv3Flusher{fn: f.fn}
	return true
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
	f.s.w.out = f.s.w.out[:0]
	return f.s.w.writeRaw(buf)
}

// tryExecuteDirectPGv3 attempts to serve an eligible idle SELECT directly into
// s.w.out as PG v3 DataRow ('D') frames, bypassing query.Cell materialization
// and cursor iteration. Returns handled=false when the query should take the
// standard runtime cursor path.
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

	f := directPGv3FlusherPool.Get()
	f.s = s
	f.p = p

	w := s.w
	base := len(w.out)
	written, rows, handled, err := dw.WriteDirectPGv3(
		p.operationContext(),
		w.out,
		p.stmt.directColOIDs,
		p.formats,
		p.args,
		f.fn,
	)
	sentAny := f.sent
	directPGv3FlusherPool.Put(f)

	w.out = written
	if !handled {
		if sentAny {
			w.out = w.out[:0]
			_ = s.takeCancel()
			return true, newError(sqlstateInternalError, "direct wire encoding aborted after partial flush")
		}
		w.out = w.out[:base]
		return false, nil
	}
	if err != nil {
		if sentAny {
			w.out = w.out[:0]
		} else {
			w.out = w.out[:base]
		}
		_ = s.takeCancel()
		return true, s.backendError(err, p.stmt.sql)
	}
	if !sentAny && s.takeCancel() {
		w.out = w.out[:base]
		return true, s.queryCanceledError()
	}
	p.rowsVerified = true
	p.row = int(rows)
	p.state = portalExhausted
	flushBase := base
	if sentAny {
		flushBase = 0
	}
	if len(w.out) > flushBase {
		w.sent += int64(len(w.out) - flushBase)
		w.maybeFlush()
	}
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(p.execStart), rows)
	}
	w.commandCompleteSelect(p.row)
	return true, nil
}
