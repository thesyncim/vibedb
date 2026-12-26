package pgwire

import (
	"bytes"
	"encoding/binary"
	"slices"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// maxParkedStatements is how many replaced unnamed statements a session keeps,
// as many as it keeps for simple queries.
const maxParkedStatements = simpleCacheMaxEntries

// A client that does not name its statements parses the same few texts again
// and again. The session parks an unnamed statement that is replaced or
// destroyed, out of the client's reach, and takes it back when the same Parse
// comes. Parked statements give way whenever their memory is needed.

// reusableFor reports whether p is what a Parse of query with these parameter
// types would prepare now.
func (p *prepared) reusableFor(s *session, query string) bool {
	if p.runtime == nil || p.sql != query || p.typedResults != s.typedResults {
		return false
	}
	reuser, ok := p.runtime.(BackendStatementParseReuser)
	return ok && reuser.ReusableForParse() && s.catalogEpochCurrent(p)
}

// parkStatement takes an unnamed statement that the client can no longer
// reach, and whose memory is no longer counted.
func (s *session) parkStatement(stmt *prepared) {
	reuser, ok := stmt.runtime.(BackendStatementParseReuser)
	if !ok || stmt.sql == "" || !reuser.ReusableForParse() ||
		stmt.retainedBytes > maxPreparedInputBytes-s.statementBytes {
		stmt.release()
		return
	}
	stmt.bindBytes = 0
	if len(s.parked) == maxParkedStatements {
		oldest := s.parked[0]
		s.statementBytes -= oldest.retainedBytes
		oldest.release()
		s.parked = s.parked[:copy(s.parked, s.parked[1:])]
	}
	s.parked = append(s.parked, stmt)
	s.statementBytes += stmt.retainedBytes
}

// unparkStatement makes the parked statement for a Parse the unnamed one.
func (s *session) unparkStatement(query string, same func(*prepared) bool) bool {
	for i, stmt := range s.parked {
		if stmt.sql != query || !same(stmt) {
			continue
		}
		s.parked = append(s.parked[:i], s.parked[i+1:]...)
		s.statementBytes -= stmt.retainedBytes
		if !stmt.reusableFor(s, query) {
			stmt.release()
			_ = s.syncConnMem()
			return false
		}
		s.replaceUnnamed(stmt)
		s.statementBytes += stmt.retainedBytes
		_ = s.syncConnMem()
		return true
	}
	return false
}

// replaceUnnamed parks the unnamed statement, if there is one, and puts stmt,
// which may be nil, in its place.
func (s *session) replaceUnnamed(stmt *prepared) {
	old := s.unnamedStmt
	s.unnamedStmt = stmt
	if old == nil {
		return
	}
	s.closePortalsOf(old)
	s.statementBytes -= old.retainedBytes
	s.statementBindBytes -= old.bindBytes
	s.parkStatement(old)
}

// dropParked releases the parked statements. It reports whether there were any.
func (s *session) dropParked() bool {
	if len(s.parked) == 0 {
		return false
	}
	for _, stmt := range s.parked {
		s.statementBytes -= stmt.retainedBytes
		stmt.release()
	}
	clear(s.parked)
	s.parked = s.parked[:0]
	return true
}

// parseAgain is the length of the Parse message at the start of data if it
// prepares an unnamed statement that the session still has. That statement is
// then the unnamed one.
func (s *session) parseAgain(data []byte) int {
	if s.unnamedStmt == nil && len(s.parked) == 0 {
		return 0
	}
	if len(data) < 5 || len(s.directPending) != 0 || s.failed ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange ||
		s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return 0
	}
	size := int(binary.BigEndian.Uint32(data[1:5]))
	if size < 4+1+1+2 || size >= len(data) {
		return 0
	}
	body := data[5 : 1+size]
	if body[0] != 0 {
		return 0
	}
	end := bytes.IndexByte(body[1:], 0)
	if end < 0 {
		return 0
	}
	query, types := byteview.String(body[1:1+end]), body[2+end:]
	if len(types) < 2 || len(types) != 2+4*int(binary.BigEndian.Uint16(types)) {
		return 0
	}
	same := func(stmt *prepared) bool {
		if len(types) != 2+4*len(stmt.paramOIDs) {
			return false
		}
		for i, oid := range stmt.paramOIDs {
			if int32(binary.BigEndian.Uint32(types[2+4*i:])) != oid {
				return false
			}
		}
		return true
	}
	if old := s.unnamedStmt; old != nil && same(old) && old.reusableFor(s, query) {
		s.closePortalsOf(old)
		return 1 + size
	}
	if !s.unparkStatement(query, same) {
		return 0
	}
	return 1 + size
}

// unparkFor is unparkStatement for a decoded Parse message.
func (s *session) unparkFor(m *frontendMessage) bool {
	return len(s.parked) != 0 && s.unparkStatement(m.query, func(stmt *prepared) bool {
		return slices.Equal(stmt.paramOIDs, m.paramOIDs)
	})
}
