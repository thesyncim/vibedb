//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Autocommit INSERTs that start together on a new table commit as groups. No
// connection may drop, and every acknowledged row must be there.
func TestConcurrentInsertKeepsConnections(t *testing.T) {
	const conns, perConn, rounds = 16, 20, 12
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "concurrent.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv, err := NewServer(db, Options{Auth: Trust(), DefaultTypedResults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	clients := make([]net.Conn, conns)
	for i := range clients {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(60 * time.Second))
		pgTrustHandshake(t, conn)
		clients[i] = conn
	}
	for _, shape := range []struct{ name, column, index string }{
		{"pk", "", ""},
		{"gin", ", tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED", "USING gin (tsv)"},
	} {
		t.Run(shape.name, func(t *testing.T) {
			for round := range rounds {
				table := fmt.Sprintf("%s_%d", shape.name, round)
				mustWireSimple(t, clients[0], "CREATE TABLE "+table+" (id INT PRIMARY KEY, grp INT NOT NULL, body TEXT NOT NULL"+shape.column+")")
				if shape.index != "" {
					mustWireSimple(t, clients[0], "CREATE INDEX "+table+"_ix ON "+table+" "+shape.index)
				}
				start := make(chan struct{})
				errs := make([]error, conns)
				var wg sync.WaitGroup
				for w, conn := range clients {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						for i := range perConn {
							id := w*perConn + i
							if _, errs[w] = wireSimple(conn, fmt.Sprintf("INSERT INTO %s (id, grp, body) VALUES (%d, %d, 'raft consensus log')", table, id, id%7)); errs[w] != nil {
								return
							}
						}
					}()
				}
				close(start)
				wg.Wait()
				for w, err := range errs {
					if err != nil {
						t.Fatalf("round %d connection %d: %v", round, w, err)
					}
				}
				got, err := wireSimple(clients[0], "SELECT COUNT(*) FROM "+table)
				if want := fmt.Sprint(conns * perConn); err != nil || got != want {
					t.Fatalf("round %d: COUNT(*) = %q err=%v, acknowledged %s", round, got, err, want)
				}
			}
		})
	}
}

// eachTransport runs fn on a client served by the reactor (TCP) and on one
// served by its own goroutine (net.Pipe). ended yields the OnError report.
func eachTransport(t *testing.T, fn func(t *testing.T, conn net.Conn, ended <-chan error)) {
	for _, reactor := range []bool{true, false} {
		t.Run(fmt.Sprintf("reactor=%v", reactor), func(t *testing.T) {
			ended := make(chan error, 1)
			srv, err := NewServer(testDatabase(t, "items", nil), Options{
				Auth: Trust(), OnError: func(err error) { ended <- err },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			client, server := net.Pipe()
			if reactor {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				go func() { _ = srv.Serve(ln) }()
				if client, err = net.Dial("tcp", ln.Addr().String()); err != nil {
					t.Fatal(err)
				}
			} else {
				go srv.ServeConn(server)
			}
			defer client.Close()
			_ = client.SetDeadline(time.Now().Add(20 * time.Second))
			pgTrustHandshake(t, client)
			fn(t, client, ended)
		})
	}
}

// A failed INSERT is an ordinary statement error: the session goes on.
func TestSimpleInsertErrorKeepsSession(t *testing.T) {
	eachTransport(t, func(t *testing.T, conn net.Conn, ended <-chan error) {
		mustWireSimple(t, conn, "CREATE TABLE dup (id INT PRIMARY KEY, body TEXT NOT NULL)")
		mustWireSimple(t, conn, "INSERT INTO dup (id, body) VALUES (1, 'a')")
		if _, err := wireSimple(conn, "INSERT INTO dup (id, body) VALUES (1, 'b')"); err == nil || err.Error() != "ERROR 23505" {
			t.Fatalf("duplicate INSERT: %v, want ERROR 23505", err)
		}
		mustWireSimple(t, conn, "INSERT INTO dup (id, body) VALUES (2, 'b')")
		if got, err := wireSimple(conn, "SELECT COUNT(*) FROM dup"); err != nil || got != "2" {
			t.Fatalf("COUNT(*) = %q err=%v, want 2", got, err)
		}
	})
}

// A session the server ends tells its client why, and reports it to OnError.
func TestSessionEndSendsFatal(t *testing.T) {
	eachTransport(t, func(t *testing.T, conn net.Conn, ended <-chan error) {
		mustWireSimple(t, conn, "SELECT 1")
		if _, err := conn.Write([]byte{msgQuery, 0, 0, 0, 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := readReply(conn); err == nil || err.Error() != "FATAL 08P01" {
			t.Fatalf("invalid message length: %v, want FATAL 08P01", err)
		}
		select {
		case err := <-ended:
			if !strings.Contains(err.Error(), "length") {
				t.Fatalf("OnError = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("OnError was not called")
		}
	})
}

func TestEndWithSendsOneFatal(t *testing.T) {
	cause := errors.New("engine failure")
	for _, tc := range []struct {
		name  string
		setup func(*session)
		want  int
	}{
		{"unclassified", func(*session) {}, 1},
		{"already told", func(s *session) { _ = s.die(fatal(sqlstateInternalError, "x")) }, 1},
		{"read failed", func(s *session) { s.readFailed = true }, 0},
		{"write failed", func(s *session) { s.w.err = io.ErrClosedPipe }, 0},
		{"terminated", func(s *session) { s.terminated = true }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			s := &session{w: newWriter(&out, 1024)}
			tc.setup(s)
			if err := s.endWith(cause); err != cause {
				t.Fatalf("endWith = %v, want the cause", err)
			}
			if got := bytes.Count(out.Bytes(), []byte("SFATAL\x00VFATAL\x00CXX000\x00")); got != tc.want {
				t.Fatalf("%d FATAL responses, want %d: %q", got, tc.want, out.Bytes())
			}
		})
	}
}

// A worker that returns its connection after the pool closed must finalize it:
// the shard that would have done so is gone.
func TestReactorRequeueAfterCloseFinalizes(t *testing.T) {
	pool := newReactorPool(1, false, false)
	if pool == nil {
		t.Skip("no reactor on this system")
	}
	pool.close()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	rc := &reactorConn{fd: fds[0], shard: pool.shards[0]}
	rc.shard.requeue(rc)
	if !rc.fdClosed {
		t.Fatal("connection was left in the queue of a stopped shard")
	}
}

// wireSimple runs one simple Query and returns the last row's first column. An
// ErrorResponse is returned as "SEVERITY SQLSTATE"; a socket error as itself.
func wireSimple(conn net.Conn, sql string) (value string, err error) {
	if _, err := conn.Write(appendPGMsg(nil, msgQuery, append([]byte(sql), 0))); err != nil {
		return "", err
	}
	return readReply(conn)
}

func readReply(conn net.Conn) (value string, err error) {
	var failure error
	for {
		var hdr [5]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			if failure != nil {
				return "", failure
			}
			return "", err
		}
		body := make([]byte, binary.BigEndian.Uint32(hdr[1:])-4)
		if _, err := io.ReadFull(conn, body); err != nil {
			return "", err
		}
		switch hdr[0] {
		case msgDataRow:
			value = string(body[6 : 6+binary.BigEndian.Uint32(body[2:])])
		case msgErrorResponse:
			var severity, code string
			for len(body) > 1 {
				field, rest, _ := strings.Cut(string(body[1:]), "\x00")
				switch body[0] {
				case 'S':
					severity = field
				case 'C':
					code = field
				}
				body = []byte(rest)
			}
			failure = fmt.Errorf("%s %s", severity, code)
		case msgReadyForQuery:
			return value, failure
		}
	}
}

func mustWireSimple(t *testing.T, conn net.Conn, sql string) {
	t.Helper()
	if _, err := wireSimple(conn, sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}
