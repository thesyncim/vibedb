package pgwire

import (
	"strings"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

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

func (s *session) simpleCacheLen() int {
	if s.simpleCache == nil {
		return 0
	}
	return s.simpleCache.Len()
}

// cachedSimpleBytes returns the reusable simple preparation for raw UTF-8 SQL
// bytes, or nil, without allocating a string copy for the lookup. A stored
// statement has wire parameters only when text is a shape (see simpleShape).
// The slice may alias the reused message or stack buffer; it is only compared
// here.
func (s *session) cachedSimpleBytes(text []byte, shape bool) *prepared {
	if s.simpleCache == nil {
		return nil
	}
	stmt, ok := s.simpleCache.Get(text)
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
	// Promote hit to MRU tail so hot queries survive cyclic bursts.
	n := len(s.simpleOrder)
	if n > 1 && s.simpleOrder[n-1] != stmt {
		for i := n - 2; i >= 0; i-- {
			if s.simpleOrder[i] == stmt {
				copy(s.simpleOrder[i:], s.simpleOrder[i+1:])
				s.simpleOrder[n-1] = stmt
				break
			}
		}
	}
	return stmt
}

// cachedSimple returns the reusable simple preparation for text, or nil.
// A stored statement has wire parameters only when text is a shape, see
// simpleShape. A hit skips protocol classification, parameter rewriting, semantic compilation,
// and RowDescription construction exactly like the unnamed-Parse fast path.
// The text may alias the reused message buffer; it is only compared here.
func (s *session) cachedSimple(text string, shape bool) *prepared {
	return s.cachedSimpleBytes(byteview.Bytes(text), shape)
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
	key := byteview.Bytes(text)
	evicted := false
	removeAt := func(i int) {
		copy(s.simpleOrder[i:], s.simpleOrder[i+1:])
		s.simpleOrder[len(s.simpleOrder)-1] = nil
		s.simpleOrder = s.simpleOrder[:len(s.simpleOrder)-1]
	}
	if s.simpleCache != nil {
		if old, ok := s.simpleCache.Get(key); ok {
			old.release()
			s.statementBytes -= old.retainedBytes
			evicted = true
			s.simpleCache.Delete(key)
			for i, entry := range s.simpleOrder {
				if entry == old {
					removeAt(i)
					break
				}
			}
		}
	}
	charge := preparedInputCharge("", text, 0) + stmt.derivedCharge()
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
		s.simpleCache = bytemap.NewTable[*prepared](simpleCacheMaxEntries)
	}
	for (len(s.simpleOrder) >= simpleCacheMaxEntries ||
		s.statementBytes+charge > maxPreparedInputBytes) && len(s.simpleOrder) > 0 {
		victim := s.simpleOrder[0]
		if victim != nil {
			s.simpleCache.Delete(byteview.Bytes(victim.sql))
			s.statementBytes -= victim.retainedBytes
			victim.release()
			evicted = true
		}
		removeAt(0)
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
	// here, so the cache entry and every backend compiler that retained SQL share
	// one stable source rather than borrowing the reader's message buffer.
	// The bytemap copies key bytes into its pointer-free arena.
	stmt.sql = text
	stmt.retainedBytes = charge
	s.simpleCache.Put(key, stmt)
	s.simpleOrder = append(s.simpleOrder, stmt)
	return true
}

// clearSimpleCache releases every cached simple preparation and every parked
// unnamed statement, and returns its
// retained-byte charge to statementBytes and the node connection memory share.
// Both SET vibedb.typed_results toggles and DISCARD ALL rely on this keeping
// statementBytes and ShareConnections free of drift.
func (s *session) clearSimpleCache() {
	dropped := s.dropParked()
	if s.simpleCacheLen() == 0 && len(s.simpleOrder) == 0 {
		if dropped {
			_ = s.syncConnMem()
		}
		return
	}
	if s.simpleCache != nil {
		s.simpleCache.Iterate(func(_ []byte, stmt *prepared) bool {
			if stmt != nil {
				s.statementBytes -= stmt.retainedBytes
				stmt.release()
			}
			return true
		})
		_ = s.simpleCache.Close()
		s.simpleCache = nil
	}
	if s.statementBytes < 0 {
		s.statementBytes = 0
	}
	clear(s.simpleOrder)
	s.simpleOrder = nil
	_ = s.syncConnMem()
}
