package pgwire

import (
	"net"
	"sync"
	"testing"
)

func TestTerminateBackendByPIDUsesConnSlots(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "lifecycle", nil), Options{Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	client, serverConn := net.Pipe()
	defer client.Close()

	slot, ok := srv.admitConnection(serverConn)
	if !ok {
		t.Fatal("admitConnection returned false")
	}
	sess := srv.newSession(serverConn)
	sess.connSlot = slot
	sess.pid = 77
	sess.user = "postgres"
	srv.mu.Lock()
	srv.sessions.set(sess.pid, sess)
	srv.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// Concurrently mutate sess.conn to simulate reactor handoff;
		// terminateBackendByPID must read s.connSlots under s.mu instead.
		otherClient, otherServer := net.Pipe()
		defer otherClient.Close()
		defer otherServer.Close()
		sess.conn = otherServer
	}()
	go func() {
		defer wg.Done()
		if !srv.terminateBackendByPID("postgres", sess.pid) {
			t.Errorf("terminateBackendByPID returned false")
		}
	}()
	wg.Wait()

	// Original connection placed in connSlots must be closed.
	var buf [1]byte
	if _, err := client.Read(buf[:]); err == nil {
		t.Fatal("expected terminated connection to be closed")
	}

	srv.mu.Lock()
	srv.sessions.delete(sess.pid)
	srv.mu.Unlock()
	srv.releaseConnection(slot)
	srv.wg.Done()
}
