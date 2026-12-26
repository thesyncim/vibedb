package pgwire

import "strings"

// simpleCacheMaxEntries bounds the simple-query preparation cache. Entries
// retain one cloned SQL key plus a lowered plan each, so the table stays
// small while covering an application's repeated fixed-text statements
// (health checks, polls, dashboard refreshes).
const simpleCacheMaxEntries = 16

// simpleCacheMaxSQLBytes bounds the SQL length eligible for the simple-query
// preparation cache. Larger statements (such as unique multi-row INSERT ...
// VALUES batches) are rarely repeated verbatim and would otherwise clone the
// full SQL text, pin up to simpleCacheMaxEntries parsed trees open, and starve
// parser arena reuse.
const simpleCacheMaxSQLBytes = 4 << 10

// cachedSimple returns the reusable simple preparation for text, or nil.
// A stored statement has wire parameters only when text is a shape, see
// simpleShape. A hit skips protocol classification, parameter rewriting, semantic compilation,
// and RowDescription construction exactly like the unnamed-Parse fast path.
// The text may alias the reused message buffer; it is only compared here.
func (s *session) cachedSimple(text string, shape bool) *prepared {
	stmt, ok := s.simpleCache[text]
	if !ok || stmt == nil || stmt.runtime == nil || (stmt.wireParams != 0) != shape {
		return nil
	}
	if s.cancelCheck != nil && s.cancelCheck() != nil {
		return nil
	}
	reuser, ok := stmt.runtime.(BackendStatementParseReuser)
	if !ok || !reuser.ReusableForParse() || !s.catalogEpochCurrent(stmt) {
		return nil
	}
	return stmt
}

// prepareSimple prepares one simple statement, borrowing the session's
// cached preparation on an exact reusable hit. The release must run when the
// statement finishes: it is a no-op for a cache hit and releases a freshly
// prepared statement otherwise. A borrowed hit must never be released.
func (s *session) prepareSimple(text string) (stmt *prepared, release func(), err error) {
	if hit := s.cachedSimple(text, false); hit != nil {
		return hit, func() {}, nil
	}
	ownedText, ownsText := simpleCacheInput(text)
	prepared, err := s.prepare("", ownedText, nil)
	if err != nil {
		return nil, nil, err
	}
	if prepared.runtime == nil || prepared.wireParams != 0 || !ownsText {
		return prepared, prepared.release, nil
	}
	reuser, ok := prepared.runtime.(BackendStatementParseReuser)
	if !ok || !reuser.ReusableForParse() {
		return prepared, prepared.release, nil
	}
	if s.storeSimple(ownedText, prepared) {
		return prepared, func() {}, nil
	}
	return prepared, prepared.release, nil
}

// simpleCacheInput owns a bounded source before handing it to any backend
// compiler. Whether the preparation is a runtime statement, has wire
// parameters, and is reusable is known only after compilation; those checks
// decide whether this owned source enters the cache. Inputs above
// simpleCacheMaxSQLBytes or too large for the prepared-input budget stay on
// the ordinary borrowed path without cloning.
func simpleCacheInput(text string) (string, bool) {
	if len(text) > simpleCacheMaxSQLBytes || preparedInputCharge("", text, 0) > maxPreparedInputBytes {
		return text, false
	}
	return strings.Clone(text), true
}

// storeSimple records a freshly prepared simple statement, evicting the
// oldest entries to fit the shared prepared-input bound. It reports whether
// the statement was stored; over-budget statements simply run uncached, so
// caching can never fail a query that would otherwise succeed.
func (s *session) storeSimple(text string, stmt *prepared) bool {
	if len(text) > simpleCacheMaxSQLBytes {
		return false
	}
	evicted := false
	if old, ok := s.simpleCache[text]; ok {
		// A generation boundary retired this entry; drop it before the
		// fresh preparation replaces the slot, keeping the byte budget
		// and the FIFO order exact.
		old.release()
		s.statementBytes -= old.retainedBytes
		evicted = true
		delete(s.simpleCache, text)
		for i, key := range s.simpleOrder {
			if key == text {
				s.simpleOrder = append(s.simpleOrder[:i], s.simpleOrder[i+1:]...)
				break
			}
		}
	}
	charge := preparedInputCharge("", text, 0) + preparedDerivedCharge(stmt)
	if charge > maxPreparedInputBytes {
		if evicted {
			_ = s.syncConnMem()
		}
		return false
	}
	if s.statementBytes+charge > maxPreparedInputBytes {
		s.dropParked()
	}
	if s.simpleCache == nil {
		s.simpleCache = make(map[string]*prepared, simpleCacheMaxEntries)
	}
	for (len(s.simpleOrder) >= simpleCacheMaxEntries ||
		s.statementBytes+charge > maxPreparedInputBytes) && len(s.simpleOrder) > 0 {
		victim := s.simpleOrder[0]
		if old, ok := s.simpleCache[victim]; ok {
			old.release()
			s.statementBytes -= old.retainedBytes
			evicted = true
		}
		delete(s.simpleCache, victim)
		s.simpleOrder = append(s.simpleOrder[:0], s.simpleOrder[1:]...)
	}
	if len(s.simpleOrder) >= simpleCacheMaxEntries ||
		s.statementBytes+charge > maxPreparedInputBytes {
		if evicted {
			_ = s.syncConnMem()
		}
		return false
	}
	prevStatementBytes := s.statementBytes
	s.statementBytes += charge
	if err := s.syncConnMem(); err != nil {
		// Node connection share is full: run this query uncached rather than
		// failing a query that would otherwise succeed, while keeping
		// statementBytes and ShareConnections exactly synchronized.
		s.statementBytes = prevStatementBytes
		if evicted {
			_ = s.syncConnMem()
		}
		return false
	}
	// prepareSimple owns text before compiling and passes this same allocation
	// here, so the map key and every backend compiler that retained SQL share one
	// stable source rather than borrowing the reader's message buffer.
	key := text
	stmt.sql = text
	stmt.retainedBytes = charge
	s.simpleCache[key] = stmt
	s.simpleOrder = append(s.simpleOrder, key)
	return true
}

// clearSimpleCache releases every cached simple preparation and every parked
// unnamed statement, and returns its
// retained-byte charge to statementBytes and the node connection memory share.
// Both SET vibedb.typed_results toggles and DISCARD ALL rely on this keeping
// statementBytes and ShareConnections free of drift.
func (s *session) clearSimpleCache() {
	dropped := s.dropParked()
	if len(s.simpleCache) == 0 && len(s.simpleOrder) == 0 {
		if dropped {
			_ = s.syncConnMem()
		}
		return
	}
	for _, stmt := range s.simpleCache {
		if stmt != nil {
			s.statementBytes -= stmt.retainedBytes
			stmt.release()
		}
	}
	if s.statementBytes < 0 {
		s.statementBytes = 0
	}
	s.simpleCache = nil
	s.simpleOrder = nil
	_ = s.syncConnMem()
}
