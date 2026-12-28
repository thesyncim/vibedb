//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

// unnamedFrames is a statement sent without a name: Parse, Bind, Describe,
// Execute and Sync.
func unnamedFrames(query string, oids []int32, params ...string) []byte {
	body := append([]byte{0}, query...)
	body = binary.BigEndian.AppendUint16(append(body, 0), uint16(len(oids)))
	for _, oid := range oids {
		body = binary.BigEndian.AppendUint32(body, uint32(oid))
	}
	bind := []byte{0, 0, 0, 0}
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(params)))
	for _, p := range params {
		bind = append(binary.BigEndian.AppendUint32(bind, uint32(len(p))), p...)
	}
	out := appendPGMsg(nil, msgParse, body)
	out = appendPGMsg(out, msgBind, append(bind, 0, 0))
	out = appendPGMsg(out, msgDescribe, []byte{targetPortal, 0})
	out = appendPGMsg(out, msgExecute, []byte{0, 0, 0, 0, 0})
	return appendPGMsg(out, msgSync, nil)
}

const (
	unnamedByKey = "SELECT id, val FROM items WHERE id = $1"
	unnamedRange = "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id"
	unnamedWrite = "UPDATE items SET val = val + 1 WHERE id = $1"
)

// checkStatementBytes compares what the session counts with what it holds.
func checkStatementBytes(t *testing.T, s *session) {
	t.Helper()
	held := 0
	if s.statements.unnamed != nil {
		held += s.statements.unnamed.retainedBytes
	}
	for _, stmt := range s.parked {
		held += stmt.retainedBytes
	}
	if s.simpleCache != nil {
		s.simpleCache.Iterate(func(_ []byte, stmt *prepared) bool {
			held += stmt.retainedBytes
			return true
		})
	}
	for _, stmt := range s.statements.eachNamed {
		held += stmt.retainedBytes
	}
	if held != s.statementBytes {
		t.Fatalf("the session counts %d bytes of statements and holds %d", s.statementBytes, held)
	}
}

// Statements sent again without a name, in turn, get the answers of the
// executor without being prepared, and without allocating.
func TestUnnamedStatementsAgain(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	requests := [][]byte{
		unnamedFrames(unnamedByKey, nil, "42"),
		unnamedFrames(unnamedRange, nil, "20", "30"),
		unnamedFrames(unnamedByKey, []int32{oidInt8}, "43"),
		unnamedFrames(unnamedByKey, nil, "44"),
	}
	want := make([][]byte, len(requests))
	for i, request := range requests {
		if _, used := s.drainInlineFrames(request, nil); used != 0 && i != 3 {
			t.Fatalf("request %d was answered before it was prepared", i)
		}
		want[i] = bytes.Clone(runSessionBytes(t, s, conn, request))
	}
	checkStatementBytes(t, s)
	for i, request := range requests {
		if got, used := s.drainInlineFrames(request, nil); used != len(request) || !bytes.Equal(got, want[i]) {
			t.Fatalf("request %d, %d of %d bytes used\n got %q\nwant %q", i, used, len(request), got, want[i])
		}
	}
	all := bytes.Join(requests, nil)
	out := make([]byte, 0, 8192)
	if got, used := s.drainInlineFrames(all, out); used != len(all) || !bytes.Equal(got, bytes.Join(want, nil)) {
		t.Fatalf("pipelined: %d of %d bytes used\n got %q", used, len(all), got)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, used := s.drainInlineFrames(all, out); used != len(all) {
			t.Fatal("took the executor")
		}
	}); allocs != 0 {
		t.Errorf("%v allocations", allocs)
	}
	checkStatementBytes(t, s)

	// A message that has not all come stays where it is.
	for n := range len(requests[0]) {
		if got, used := s.drainInlineFrames(requests[0][:n], nil); used != 0 || len(got) != 0 {
			t.Fatalf("%d of %d bytes: used %d, answered %q", n, len(requests[0]), used, got)
		}
	}
	runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, []byte("ALTER TABLE items ADD COLUMN more BIGINT\x00")))
	if got, used := s.drainInlineFrames(requests[0], nil); used != 0 || len(got) != 0 {
		t.Fatalf("a statement from before ALTER TABLE answered %q", got)
	}
	runSessionBytes(t, s, conn, requests[1])
	s.discardAll()
	if len(s.parked) != 0 {
		t.Fatalf("%d statements left after DISCARD ALL", len(s.parked))
	}
	checkStatementBytes(t, s)
}

// Unnamed writes sent again are made durable together, and each is answered
// for its Parse too.
func TestUnnamedWritesAgain(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	write := unnamedFrames(unnamedWrite, nil, "7")
	want := bytes.Clone(runSessionBytes(t, s, conn, write))
	runSessionBytes(t, s, conn, unnamedFrames(unnamedByKey, nil, "7"))
	var sink bytes.Buffer
	conn.out = &sink
	used, ok, alive := s.tryFusedWritesInline(bytes.Repeat(write, 3))
	if !ok || !alive || used != 3*len(write) || !bytes.Equal(sink.Bytes(), bytes.Repeat(want, 3)) {
		t.Fatalf("handled %v, alive %v, %d of %d bytes\n got %q\nwant 3 of %q", ok, alive, used, 3*len(write), sink.Bytes(), want)
	}
	// Another statement ends the run.
	sink.Reset()
	mixed := append(bytes.Clone(write), unnamedFrames(unnamedByKey, nil, "7")...)
	if used, ok, _ := s.tryFusedWritesInline(mixed); !ok || used != len(write) || !bytes.Equal(sink.Bytes(), want) {
		t.Fatalf("handled %v, %d bytes, %q", ok, used, sink.Bytes())
	}
	if got, _ := s.drainInlineFrames(mixed[len(write):], nil); !bytes.Contains(got, []byte("75")) {
		t.Fatalf("after 5 updates of 70: %q", got)
	}
	checkStatementBytes(t, s)
}

// A statement that is parked cannot be reached, and gives way to others.
func TestParkedStatements(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	for i := range 3 * maxParkedStatements {
		runSessionBytes(t, s, conn, unnamedFrames(fmt.Sprintf("SELECT val + %d FROM items WHERE id = $1", i), nil, "1"))
		if len(s.parked) > maxParkedStatements {
			t.Fatalf("%d statements parked", len(s.parked))
		}
		checkStatementBytes(t, s)
	}
	runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, []byte("SELECT 1\x00")))
	if s.statements.unnamed != nil {
		t.Fatal("a simple query left the unnamed statement")
	}
	checkStatementBytes(t, s)
	got := runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgBind, make([]byte, 8)), msgSync, nil))
	if !bytes.Contains(got, []byte(sqlstateInvalidStatementName)) {
		t.Fatalf("Bind of the destroyed statement: %q", got)
	}
	s.statementBytes += maxPreparedInputBytes - s.statementBytes - 100
	runSessionBytes(t, s, conn, unnamedFrames(unnamedByKey, nil, "1"))
	if len(s.parked) != 0 {
		t.Fatalf("%d statements still parked when their memory was needed", len(s.parked))
	}
}
