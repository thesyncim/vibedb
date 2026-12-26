package pgwire

import (
	"github.com/thesyncim/vibedb/internal/ratelimit"
	"github.com/thesyncim/vibedb/internal/settings"
)

// roleRate is the pair of GCRA buckets every session of one role shares on
// this server while it has vibedb.max_statements_per_second or
// vibedb.max_bytes_per_second set. The server holds an entry only while a
// session references it, so roles without a rate cost no memory.
type roleRate struct {
	refs  int
	stmts ratelimit.Limiter
	bytes ratelimit.Limiter
}

func (srv *Server) acquireRate(role string) *roleRate {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	r, ok := srv.roleRates.GetString(role)
	if !ok || r == nil {
		r = new(roleRate)
		srv.roleRates.PutString(role, r)
	}
	r.refs++
	return r
}

func (srv *Server) releaseRate(role string, r *roleRate) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if r.refs--; r.refs == 0 {
		if cur, ok := srv.roleRates.GetString(role); ok && cur == r {
			srv.roleRates.DeleteString(role)
		}
	}
}

// bindRate attaches the session to its role's buckets when a rate is set and
// detaches it when both are cleared. It runs when a setting changes, never
// per statement.
func (s *session) bindRate() {
	if s.sql == nil {
		// Startup-packet values arrive before the user is known and the
		// backend session exists; negotiate binds once both are.
		return
	}
	if (s.stmtRate == 0 && s.byteRate == 0) || s.isSuperuser() {
		// A superuser is never throttled, as with CONNECTION LIMIT, so a
		// cluster-wide rate cannot lock out the role that would lift it.
		s.unbindRate()
		return
	}
	if s.rate == nil && s.server != nil {
		s.rate = s.server.acquireRate(s.user)
		s.rateMark = s.w.sent + s.r.received
	}
}

func (s *session) unbindRate() {
	if s.rate != nil {
		s.server.releaseRate(s.user, s.rate)
		s.rate = nil
	}
}

// admitStatement charges the protocol bytes moved since the last statement to
// the role's byte bucket and takes one statement from its statement bucket.
// A statement over either rate is refused with 53400 before it runs; nothing
// waits, so the caller decides how to back off. Callers check s.rate != nil
// first, so an unlimited session pays one nil test per statement.
func (s *session) admitStatement() *pgError {
	now := ratelimit.Now()
	if s.byteRate > 0 {
		total := s.w.sent + s.r.received
		s.rate.bytes.Charge(now, total-s.rateMark, s.byteRate)
		s.rateMark = total
		if !s.rate.bytes.Ready(now) {
			return rateError(settings.MaxBytesPerSecond, "protocol byte rate", s.byteRate)
		}
	}
	if s.stmtRate > 0 && !s.rate.stmts.Take(now, 1, s.stmtRate) {
		return rateError(settings.MaxStatementsPerSecond, "statement rate", s.stmtRate)
	}
	return nil
}

func rateError(name, what string, limit int64) *pgError {
	def, _ := settings.Lookup(name)
	return asPGError(def.Exceeded(what, limit))
}
