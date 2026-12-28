package pgwire

import "testing"

type blockedReply struct {
	waiting, release chan struct{}
	done             bool
}

func (*blockedReply) DeferReplies() {}

func (r *blockedReply) AwaitReply() {
	if !r.done {
		r.done = true
		close(r.waiting)
		<-r.release
	}
}

// A statement whose reply is delayed has already committed. A cancel request
// during the delay must not report it as canceled, nor cancel the next one.
func TestCancelDuringDelayedReplyKeepsTheOutcome(t *testing.T) {
	c, server := connectSQLCatalogWithServer(t)
	server.mu.Lock()
	session := server.sessions.get(c.pid)
	server.mu.Unlock()
	reply := &blockedReply{waiting: make(chan struct{}), release: make(chan struct{})}
	session.replyWaiter = reply
	session.configureBeforeWrite(session.conn)

	c.send(msgQuery, append([]byte(`CREATE TABLE committed (id INTEGER PRIMARY KEY)`), 0))
	c.drainWrites()
	<-reply.waiting
	ddlSendWireCancelRequest(t, server, c.pid, c.secret)
	close(reply.release)
	if tag := commandTagOf(t, c.until(msgReadyForQuery)); tag != "CREATE TABLE" {
		t.Fatalf("the committed statement reported %q", tag)
	}
	if msgs := c.query(`SELECT id FROM committed`); has(msgs, msgErrorResponse) {
		t.Fatalf("the cancel request reached the next statement: %s", tags(msgs))
	}
}
