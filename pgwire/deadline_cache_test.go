package pgwire

import (
	"net"
	"testing"
	"time"
)

type deadlineCountingConn struct {
	net.Conn
	readCalls  int
	writeCalls int
	lastRead   time.Time
	lastWrite  time.Time
}

func (c *deadlineCountingConn) SetReadDeadline(t time.Time) error {
	c.readCalls++
	c.lastRead = t
	return nil
}

func (c *deadlineCountingConn) SetWriteDeadline(t time.Time) error {
	c.writeCalls++
	c.lastWrite = t
	return nil
}

func TestDeadlineHorizonCaching(t *testing.T) {
	conn := &deadlineCountingConn{}
	s := &session{conn: conn}

	// Write deadline: repeated calls with 30s timeout issue only 1 syscall.
	for range 100 {
		s.refreshWriteDeadline(conn, 30*time.Second)
	}
	if conn.writeCalls != 1 {
		t.Fatalf("write deadline calls = %d, want 1", conn.writeCalls)
	}
	if conn.lastWrite.IsZero() {
		t.Fatal("expected non-zero write deadline")
	}

	// Refresh triggers once elapsed time reaches margin (min(wt/4, 1s)).
	s.writeDeadlineSetAt = time.Now().Add(-1100 * time.Millisecond)
	s.refreshWriteDeadline(conn, 30*time.Second)
	if conn.writeCalls != 2 {
		t.Fatalf("write deadline calls after margin = %d, want 2", conn.writeCalls)
	}

	// Duration change refreshes immediately.
	s.refreshWriteDeadline(conn, 10*time.Second)
	if conn.writeCalls != 3 {
		t.Fatalf("write deadline calls after duration change = %d, want 3", conn.writeCalls)
	}

	// Sub-threshold timeout (< 200ms) always refreshes.
	s.refreshWriteDeadline(conn, 50*time.Millisecond)
	s.refreshWriteDeadline(conn, 50*time.Millisecond)
	if conn.writeCalls != 5 {
		t.Fatalf("write deadline calls for short timeout = %d, want 5", conn.writeCalls)
	}

	// Zero clears immediately once, then skips.
	s.refreshWriteDeadline(conn, 0)
	s.refreshWriteDeadline(conn, 0)
	if conn.writeCalls != 6 {
		t.Fatalf("write deadline calls after clear = %d, want 6", conn.writeCalls)
	}
	if !conn.lastWrite.IsZero() {
		t.Fatalf("expected cleared write deadline, got %v", conn.lastWrite)
	}

	// Read deadline: same horizon semantics.
	for range 100 {
		s.refreshReadDeadline(30 * time.Second)
	}
	if conn.readCalls != 1 {
		t.Fatalf("read deadline calls = %d, want 1", conn.readCalls)
	}
	if conn.lastRead.IsZero() {
		t.Fatal("expected non-zero read deadline")
	}

	// Margin elapsed triggers refresh.
	s.readDeadlineSetAt = time.Now().Add(-1100 * time.Millisecond)
	s.refreshReadDeadline(30 * time.Second)
	if conn.readCalls != 2 {
		t.Fatalf("read deadline calls after margin = %d, want 2", conn.readCalls)
	}

	// Duration change triggers refresh.
	s.refreshReadDeadline(5 * time.Second)
	if conn.readCalls != 3 {
		t.Fatalf("read deadline calls after duration change = %d, want 3", conn.readCalls)
	}

	// Short timeout always refreshes.
	s.refreshReadDeadline(50 * time.Millisecond)
	s.refreshReadDeadline(50 * time.Millisecond)
	if conn.readCalls != 5 {
		t.Fatalf("read deadline calls for short timeout = %d, want 5", conn.readCalls)
	}

	// Explicit invalidation (zeroed setAt/dur) forces refresh on next call.
	s.refreshReadDeadline(30 * time.Second)
	if conn.readCalls != 6 {
		t.Fatalf("read deadline calls after switching back to 30s = %d, want 6", conn.readCalls)
	}
	s.readDeadlineSetAt = time.Time{}
	s.readDeadlineDur = 0
	s.refreshReadDeadline(30 * time.Second)
	if conn.readCalls != 7 {
		t.Fatalf("read deadline calls after explicit invalidation = %d, want 7", conn.readCalls)
	}

	// Zero clears immediately once, then skips.
	s.refreshReadDeadline(0)
	s.refreshReadDeadline(0)
	if conn.readCalls != 8 {
		t.Fatalf("read deadline calls after clear = %d, want 8", conn.readCalls)
	}
	if !conn.lastRead.IsZero() {
		t.Fatalf("expected cleared read deadline, got %v", conn.lastRead)
	}
}
