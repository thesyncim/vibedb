package pgwire

import (
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func decodeNotification(t *testing.T, msg backendMessage) (pid int32, channel, payload string) {
	t.Helper()
	if msg.tag != msgNotificationResponse {
		t.Fatalf("expected NotificationResponse ('A'), got %q", string(rune(msg.tag)))
	}
	f := fields{b: msg.body}
	pid = f.int32()
	channel = f.cstring()
	payload = f.cstring()
	if err := f.end(); err != nil {
		t.Fatalf("malformed NotificationResponse: %v", err)
	}
	return pid, channel, payload
}

func dialStarted(t *testing.T, srv *Server) *testClient {
	t.Helper()
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "app"})
	return c
}

func execSimpleExpectTag(t *testing.T, c *testClient, sql, wantTag string) []backendMessage {
	t.Helper()
	msgs := c.query(sql)
	var gotTag string
	for _, m := range msgs {
		switch m.tag {
		case msgCommandComplete:
			f := fields{b: m.body}
			gotTag = f.cstring()
		case msgErrorResponse:
			t.Fatalf("query %q failed unexpectedly: %s", sql, formatError(m.body))
		}
	}
	if wantTag != "" && gotTag != wantTag {
		t.Fatalf("query %q: CommandComplete = %q, want %q", sql, gotTag, wantTag)
	}
	return msgs
}

func execSimpleExpectError(t *testing.T, c *testClient, sql, wantSQLState string) {
	t.Helper()
	msgs := c.query(sql)
	var gotCode string
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			gotCode = errorFields(m.body)['C']
		}
	}
	if gotCode == "" {
		t.Fatalf("query %q succeeded, want SQLSTATE %s", sql, wantSQLState)
	}
	if gotCode != wantSQLState {
		t.Fatalf("query %q: SQLSTATE = %q, want %q", sql, gotCode, wantSQLState)
	}
}

func expectNoAsyncMessage(t *testing.T, c *testClient, wait time.Duration) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(wait))
	_, err := c.br.Peek(1)
	_ = c.conn.SetReadDeadline(time.Time{})
	if err == nil {
		m := c.recv()
		t.Fatalf("expected no async message, but received %q (%x)", string(rune(m.tag)), m.body)
	}
	ne, ok := err.(net.Error)
	if !ok || !ne.Timeout() {
		t.Fatalf("unexpected read error while asserting silence: %v", err)
	}
}

func TestListenNotifyCrossSession(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	// Subscribe on sub.
	execSimpleExpectTag(t, sub, "LISTEN orders", "LISTEN")

	// 1. NOTIFY without payload -> async delivery to idle subscriber.
	execSimpleExpectTag(t, pub, "NOTIFY orders", "NOTIFY")
	pid, ch, payload := decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "orders" || payload != "" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "orders", "")
	}

	// 2. NOTIFY with payload including escaped single quote.
	execSimpleExpectTag(t, pub, "NOTIFY orders, 'order#42 it''s ready'", "NOTIFY")
	pid, ch, payload = decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "orders" || payload != "order#42 it's ready" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "orders", "order#42 it's ready")
	}

	// 3. SELECT pg_notify('orders', 'from-func') in simple query protocol.
	msgs := pub.query("SELECT pg_notify('orders', 'from-func')")
	var sawRowDesc, sawDataRow, sawCmdComplete bool
	for _, m := range msgs {
		switch m.tag {
		case msgRowDescription:
			sawRowDesc = true
			cols := decodeRowDescription(t, m.body)
			if len(cols) != 1 || cols[0].name != "pg_notify" || cols[0].oid != oidVoid {
				t.Fatalf("pg_notify RowDescription = %+v, want [{name:pg_notify oid:%d}]", cols, oidVoid)
			}
		case msgDataRow:
			sawDataRow = true
			f := fields{b: m.body}
			if n := f.int16(); n != 1 {
				t.Fatalf("pg_notify DataRow field count = %d, want 1", n)
			}
			if sz := f.int32(); sz != 0 {
				t.Fatalf("pg_notify DataRow field len = %d, want 0 (non-NULL empty void)", sz)
			}
			if err := f.end(); err != nil {
				t.Fatalf("malformed pg_notify DataRow: %v", err)
			}
		case msgCommandComplete:
			sawCmdComplete = true
			f := fields{b: m.body}
			if tag := f.cstring(); tag != "SELECT 1" {
				t.Fatalf("pg_notify CommandComplete = %q, want SELECT 1", tag)
			}
		case msgErrorResponse:
			t.Fatalf("pg_notify simple query failed: %s", formatError(m.body))
		}
	}
	if !sawRowDesc || !sawDataRow || !sawCmdComplete {
		t.Fatalf("missing pg_notify frames: rowDesc=%v dataRow=%v cmdComplete=%v", sawRowDesc, sawDataRow, sawCmdComplete)
	}
	pid, ch, payload = decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "orders" || payload != "from-func" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "orders", "from-func")
	}

	// 4. Extended query protocol: Parse + Describe + Bind + Execute + Sync for SELECT pg_notify($1, $2).
	pub.send(msgParse, parseMsg("p1", "SELECT pg_notify($1, $2)"))
	pub.send(msgDescribe, describeMsg(targetStatement, "p1"))
	pub.send(msgBind, bindMsg("", "p1", nil, [][]byte{[]byte("orders"), []byte("from-extended")}, nil))
	pub.send(msgExecute, executeMsg("", 0))
	pub.send(msgSync, nil)

	var paramOIDs []int32
	for _, m := range pub.until(msgReadyForQuery) {
		switch m.tag {
		case msgParameterDesc:
			paramOIDs = decodeParameterDescription(t, m.body)
		case msgErrorResponse:
			t.Fatalf("extended pg_notify failed: %s", formatError(m.body))
		}
	}
	if len(paramOIDs) != 2 || paramOIDs[0] != oidText || paramOIDs[1] != oidText {
		t.Fatalf("pg_notify ParameterDescription OIDs = %v, want [%d %d]", paramOIDs, oidText, oidText)
	}
	pid, ch, payload = decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "orders" || payload != "from-extended" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "orders", "from-extended")
	}

	// 5. Extended query protocol: pg_notify($1, $2) with NULL payload -> empty string.
	pub.send(msgBind, bindMsg("", "p1", nil, [][]byte{[]byte("orders"), nil}, nil))
	pub.send(msgExecute, executeMsg("", 0))
	pub.send(msgSync, nil)
	for _, m := range pub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			t.Fatalf("extended pg_notify NULL payload failed: %s", formatError(m.body))
		}
	}
	pid, ch, payload = decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "orders" || payload != "" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "orders", "")
	}

	// 6. Extended query protocol for LISTEN / NOTIFY / UNLISTEN.
	sub.send(msgParse, parseMsg("", "LISTEN ext_ch"))
	sub.send(msgBind, bindMsg("", "", nil, nil, nil))
	sub.send(msgExecute, executeMsg("", 0))
	sub.send(msgSync, nil)
	for _, m := range sub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			t.Fatalf("extended LISTEN failed: %s", formatError(m.body))
		}
	}

	pub.send(msgParse, parseMsg("", "NOTIFY ext_ch, 'via-ext'"))
	pub.send(msgBind, bindMsg("", "", nil, nil, nil))
	pub.send(msgExecute, executeMsg("", 0))
	pub.send(msgSync, nil)
	for _, m := range pub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			t.Fatalf("extended NOTIFY failed: %s", formatError(m.body))
		}
	}
	pid, ch, payload = decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "ext_ch" || payload != "via-ext" {
		t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)", pid, ch, payload, pub.pid, "ext_ch", "via-ext")
	}
}

func TestListenUnlisten(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	// Duplicate LISTEN is idempotent.
	execSimpleExpectTag(t, sub, "LISTEN ch1", "LISTEN")
	execSimpleExpectTag(t, sub, "LISTEN ch1", "LISTEN")
	execSimpleExpectTag(t, sub, "LISTEN ch2", "LISTEN")

	execSimpleExpectTag(t, pub, "NOTIFY ch1, 'once'", "NOTIFY")
	_, ch, payload := decodeNotification(t, sub.recv())
	if ch != "ch1" || payload != "once" {
		t.Fatalf("got (%q, %q), want (ch1, once)", ch, payload)
	}
	// Ensure duplicate LISTEN did not produce a second notification.
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)

	// UNLISTEN ch1 stops ch1, keeps ch2.
	execSimpleExpectTag(t, sub, "UNLISTEN ch1", "UNLISTEN")
	execSimpleExpectTag(t, sub, "UNLISTEN ch1", "UNLISTEN") // idempotent

	execSimpleExpectTag(t, pub, "NOTIFY ch1, 'dropped'", "NOTIFY")
	execSimpleExpectTag(t, pub, "NOTIFY ch2, 'still-here'", "NOTIFY")
	_, ch, payload = decodeNotification(t, sub.recv())
	if ch != "ch2" || payload != "still-here" {
		t.Fatalf("got (%q, %q), want (ch2, still-here)", ch, payload)
	}

	// UNLISTEN * unsubscribes all remaining channels.
	execSimpleExpectTag(t, sub, "UNLISTEN *", "UNLISTEN")
	execSimpleExpectTag(t, pub, "NOTIFY ch2, 'gone'", "NOTIFY")
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)

	// DISCARD ALL also unsubscribes all channels.
	execSimpleExpectTag(t, sub, "LISTEN ch3", "LISTEN")
	execSimpleExpectTag(t, sub, "DISCARD ALL", "DISCARD")
	execSimpleExpectTag(t, pub, "NOTIFY ch3, 'after-discard'", "NOTIFY")
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)
}

func TestNotifyTransactionalSemantics(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	execSimpleExpectTag(t, sub, "LISTEN txch", "LISTEN")

	// 1. Inside transaction: invisible before COMMIT, deduplicated on COMMIT.
	execSimpleExpectTag(t, pub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'first'", "NOTIFY")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'second'", "NOTIFY")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'first'", "NOTIFY") // duplicate in same tx
	execSimpleExpectTag(t, pub, "SELECT pg_notify('txch', 'second')", "SELECT 1")

	// Nothing delivered yet!
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)

	// COMMIT delivers deduplicated notifications in first-seen order.
	execSimpleExpectTag(t, pub, "COMMIT", "COMMIT")
	_, ch1, p1 := decodeNotification(t, sub.recv())
	_, ch2, p2 := decodeNotification(t, sub.recv())
	if ch1 != "txch" || p1 != "first" || ch2 != "txch" || p2 != "second" {
		t.Fatalf("got (%q,%q) then (%q,%q), want (txch,first) then (txch,second)", ch1, p1, ch2, p2)
	}
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)

	// 2. ROLLBACK discards all queued notifications.
	execSimpleExpectTag(t, pub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'rolled-back'", "NOTIFY")
	execSimpleExpectTag(t, pub, "SELECT pg_notify('txch', 'rolled-back-fn')", "SELECT 1")
	execSimpleExpectTag(t, pub, "ROLLBACK", "ROLLBACK")
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)

	// 3. Savepoint ROLLBACK TO discards notifications after savepoint, keeps earlier ones.
	execSimpleExpectTag(t, pub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'before-sp'", "NOTIFY")
	execSimpleExpectTag(t, pub, "SAVEPOINT sp1", "SAVEPOINT")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'discarded-sp'", "NOTIFY")
	execSimpleExpectTag(t, pub, "ROLLBACK TO SAVEPOINT sp1", "ROLLBACK")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'after-sp'", "NOTIFY")
	execSimpleExpectTag(t, pub, "COMMIT", "COMMIT")

	_, ch1, p1 = decodeNotification(t, sub.recv())
	_, ch2, p2 = decodeNotification(t, sub.recv())
	if ch1 != "txch" || p1 != "before-sp" || ch2 != "txch" || p2 != "after-sp" {
		t.Fatalf("savepoint commit got (%q,%q) then (%q,%q), want (txch,before-sp) then (txch,after-sp)", ch1, p1, ch2, p2)
	}
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)

	// 4. RELEASE SAVEPOINT keeps notifications queued inside savepoint.
	execSimpleExpectTag(t, pub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "SAVEPOINT sp2", "SAVEPOINT")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'released-sp'", "NOTIFY")
	execSimpleExpectTag(t, pub, "RELEASE SAVEPOINT sp2", "RELEASE")
	execSimpleExpectTag(t, pub, "COMMIT", "COMMIT")
	_, ch1, p1 = decodeNotification(t, sub.recv())
	if ch1 != "txch" || p1 != "released-sp" {
		t.Fatalf("release savepoint got (%q,%q), want (txch,released-sp)", ch1, p1)
	}

	// 5. Aborted transaction COMMIT acts as ROLLBACK and discards notifications.
	execSimpleExpectTag(t, pub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "NOTIFY txch, 'aborted-tx'", "NOTIFY")
	execSimpleExpectError(t, pub, "SELECT * FROM no_such_table_for_notify", sqlstateUndefinedTable)
	execSimpleExpectTag(t, pub, "COMMIT", "ROLLBACK")
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)
}

func TestNotifySelfDeliveryAndQuoting(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dialStarted(t, srv)

	// Self-notification: CommandComplete -> NotificationResponse -> ReadyForQuery.
	execSimpleExpectTag(t, c, "LISTEN self_ch", "LISTEN")
	msgs := execSimpleExpectTag(t, c, "NOTIFY self_ch, 'hello-self'", "NOTIFY")
	if len(msgs) != 3 ||
		msgs[0].tag != msgCommandComplete ||
		msgs[1].tag != msgNotificationResponse ||
		msgs[2].tag != msgReadyForQuery {
		t.Fatalf("self-notify message sequence = %v, want [C, A, Z]", msgTags(msgs))
	}
	pid, ch, payload := decodeNotification(t, msgs[1])
	if pid != c.pid || ch != "self_ch" || payload != "hello-self" {
		t.Fatalf("self-notify got (%d, %q, %q), want (%d, self_ch, hello-self)", pid, ch, payload, c.pid)
	}

	// Unquoted case folding: LISTEN MyChannel matches NOTIFY mychannel / MYCHANNEL.
	execSimpleExpectTag(t, c, "LISTEN MyChannel", "LISTEN")
	msgs = execSimpleExpectTag(t, c, "NOTIFY MYCHANNEL, 'folded'", "NOTIFY")
	if len(msgs) != 3 || msgs[1].tag != msgNotificationResponse {
		t.Fatalf("unquoted fold failed: got %v", msgTags(msgs))
	}
	_, ch, payload = decodeNotification(t, msgs[1])
	if ch != "mychannel" || payload != "folded" {
		t.Fatalf("folded got (%q, %q), want (mychannel, folded)", ch, payload)
	}

	// Quoted case preservation: "MixedCase" != mixedcase.
	execSimpleExpectTag(t, c, `LISTEN "MixedCase"`, "LISTEN")
	msgs = execSimpleExpectTag(t, c, `NOTIFY mixedcase, 'wrong-case'`, "NOTIFY")
	if len(msgs) != 2 || msgs[0].tag != msgCommandComplete || msgs[1].tag != msgReadyForQuery {
		t.Fatalf("lowercase NOTIFY unexpectedly matched quoted MixedCase: %v", msgTags(msgs))
	}

	msgs = execSimpleExpectTag(t, c, `NOTIFY "MixedCase", 'exact-case'`, "NOTIFY")
	if len(msgs) != 3 || msgs[1].tag != msgNotificationResponse {
		t.Fatalf("quoted NOTIFY failed: %v", msgTags(msgs))
	}
	_, ch, payload = decodeNotification(t, msgs[1])
	if ch != "MixedCase" || payload != "exact-case" {
		t.Fatalf("quoted got (%q, %q), want (MixedCase, exact-case)", ch, payload)
	}

	// pg_notify preserves exact channel case.
	msgs = execSimpleExpectTag(t, c, `SELECT pg_notify('MixedCase', 'fn-exact')`, "SELECT 1")
	var found bool
	for _, m := range msgs {
		if m.tag == msgNotificationResponse {
			_, ch, payload = decodeNotification(t, m)
			if ch == "MixedCase" && payload == "fn-exact" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("pg_notify('MixedCase', ...) did not self-deliver: %v", msgTags(msgs))
	}

	// Doubled quote inside quoted channel name.
	execSimpleExpectTag(t, c, `LISTEN "a""b"`, "LISTEN")
	msgs = execSimpleExpectTag(t, c, `NOTIFY "a""b", 'dq'`, "NOTIFY")
	if len(msgs) != 3 || msgs[1].tag != msgNotificationResponse {
		t.Fatalf("escaped quote channel failed: %v", msgTags(msgs))
	}
	_, ch, payload = decodeNotification(t, msgs[1])
	if ch != `a"b` || payload != "dq" {
		t.Fatalf("escaped quote got (%q, %q), want (%q, dq)", ch, payload, `a"b`)
	}
}

func TestNotifyValidationAndLimits(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dialStarted(t, srv)

	// Exact 8,000-byte payload succeeds.
	exact := strings.Repeat("x", maxNotifyPayloadBytes)
	execSimpleExpectTag(t, c, "NOTIFY lim, '"+exact+"'", "NOTIFY")
	execSimpleExpectTag(t, c, "SELECT pg_notify('lim', '"+exact+"')", "SELECT 1")

	// 8,001-byte payload rejected with SQLSTATE 22023.
	tooLong := strings.Repeat("x", maxNotifyPayloadBytes+1)
	execSimpleExpectError(t, c, "NOTIFY lim, '"+tooLong+"'", sqlstateInvalidParameterValue)
	execSimpleExpectError(t, c, "SELECT pg_notify('lim', '"+tooLong+"')", sqlstateInvalidParameterValue)

	// Parameterized pg_notify with 8,001-byte payload rejected with SQLSTATE 22023.
	c.send(msgParse, parseMsg("pn", "SELECT pg_notify($1, $2)"))
	c.send(msgBind, bindMsg("", "pn", nil, [][]byte{[]byte("lim"), []byte(tooLong)}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	var gotCode string
	for _, m := range c.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			gotCode = errorFields(m.body)['C']
		}
	}
	if gotCode != sqlstateInvalidParameterValue {
		t.Fatalf("extended pg_notify >8000 bytes: SQLSTATE = %q, want %q", gotCode, sqlstateInvalidParameterValue)
	}

	// Empty channel errors.
	execSimpleExpectError(t, c, `LISTEN ""`, sqlstateSyntaxError)
	execSimpleExpectError(t, c, `SELECT pg_notify('', 'x')`, sqlstateInvalidParameterValue)
	execSimpleExpectError(t, c, `SELECT pg_notify(NULL, 'x')`, sqlstateInvalidParameterValue)

	// Syntax errors.
	execSimpleExpectError(t, c, "LISTEN", sqlstateSyntaxError)
	execSimpleExpectError(t, c, "UNLISTEN", sqlstateSyntaxError)
	execSimpleExpectError(t, c, "NOTIFY", sqlstateSyntaxError)
	execSimpleExpectError(t, c, "NOTIFY ch, 123", sqlstateSyntaxError)
	execSimpleExpectError(t, c, "LISTEN a b", sqlstateSyntaxError)
	execSimpleExpectError(t, c, "SELECT pg_notify($1, $2)", sqlstateSyntaxError)
}

func TestNotifySlowAndDisconnectedListener(t *testing.T) {
	srv := newTestServer(t, Options{WriteTimeout: 200 * time.Millisecond})
	pub := dialStarted(t, srv)

	// Create a slow/stalled listener that subscribes and then stops reading.
	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(serverConn)
	}()
	slow := newTestClient(t, clientConn)
	slow.startup(map[string]string{"user": "tester", "database": "app"})
	execSimpleExpectTag(t, slow, "LISTEN flood", "LISTEN")

	// Flood more than maxSessionNotifyQueue notifications while slow never reads.
	// Publisher must NEVER block!
	start := time.Now()
	const total = maxSessionNotifyQueue + 200
	for i := range total {
		execSimpleExpectTag(t, pub, fmt.Sprintf("NOTIFY flood, 'msg-%d'", i), "NOTIFY")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("publisher blocked on slow listener: took %v", elapsed)
	}

	// Disconnect slow listener and verify clean teardown + zero leaked hub entries.
	close(slow.outbox)
	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("slow listener session goroutine did not exit after disconnect")
	}

	srv.notifyHub.mu.RLock()
	chCount := srv.notifyHub.channels.Len()
	sessCount := srv.notifyHub.bySess.len()
	srv.notifyHub.mu.RUnlock()
	if chCount != 0 || sessCount != 0 {
		t.Fatalf("notifyHub leaked entries after disconnect: channels=%d sessions=%d", chCount, sessCount)
	}
}

func TestNotifyConcurrentPubSubRace(t *testing.T) {
	srv := newTestServer(t, Options{})

	const (
		numSubs = 4
		numPubs = 4
		perPub  = 40
	)

	var wg sync.WaitGroup
	stopSubs := make(chan struct{})

	// Start subscriber sessions that subscribe and drain notifications.
	subReady := make(chan struct{}, numSubs)
	for i := range numSubs {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			clientConn, serverConn := net.Pipe()
			sessDone := make(chan struct{})
			go func() {
				defer close(sessDone)
				srv.ServeConn(serverConn)
			}()
			c := newTestClient(t, clientConn)
			c.startup(map[string]string{"user": "tester", "database": "app"})
			chName := fmt.Sprintf("chan_%d", id%2)
			execSimpleExpectTag(t, c, "LISTEN "+chName, "LISTEN")
			subReady <- struct{}{}

			// Drain incoming notifications until stopSubs is closed.
			for {
				select {
				case <-stopSubs:
					close(c.outbox)
					_ = clientConn.Close()
					<-sessDone
					return
				default:
				}
				_ = c.conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
				var head [5]byte
				_, err := c.br.Read(head[:1])
				if err != nil {
					if ne, ok := err.(net.Error); ok && ne.Timeout() {
						continue
					}
					close(c.outbox)
					_ = clientConn.Close()
					<-sessDone
					return
				}
				_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				if _, err := readFull(c.br, head[1:]); err != nil {
					close(c.outbox)
					_ = clientConn.Close()
					<-sessDone
					return
				}
				n := int(binary.BigEndian.Uint32(head[1:])) - 4
				body := make([]byte, n)
				if _, err := readFull(c.br, body); err != nil {
					close(c.outbox)
					_ = clientConn.Close()
					<-sessDone
					return
				}
			}
		}(i)
	}

	for range numSubs {
		<-subReady
	}

	// Start concurrent publishers.
	var pubWG sync.WaitGroup
	for p := range numPubs {
		pubWG.Add(1)
		go func(id int) {
			defer pubWG.Done()
			c := dialStarted(t, srv)
			for i := range perPub {
				ch := fmt.Sprintf("chan_%d", (id+i)%2)
				if i%3 == 0 {
					execSimpleExpectTag(t, c, fmt.Sprintf("SELECT pg_notify('%s', 'p%d-%d')", ch, id, i), "SELECT 1")
				} else {
					execSimpleExpectTag(t, c, fmt.Sprintf("NOTIFY %s, 'p%d-%d'", ch, id, i), "NOTIFY")
				}
			}
		}(p)
	}

	pubWG.Wait()
	close(stopSubs)
	wg.Wait()
}

func TestPGNotifyVariantsAndListenerInTx(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	execSimpleExpectTag(t, sub, "LISTEN vch", "LISTEN")

	// 1. pg_catalog.pg_notify with alias.
	msgs := pub.query("SELECT pg_catalog.pg_notify('vch', 'cat') AS res")
	for _, m := range msgs {
		if m.tag == msgRowDescription {
			cols := decodeRowDescription(t, m.body)
			if len(cols) != 1 || cols[0].name != "res" || cols[0].oid != oidVoid {
				t.Fatalf("alias RowDescription = %+v, want [{name:res oid:%d}]", cols, oidVoid)
			}
		}
		if m.tag == msgErrorResponse {
			t.Fatalf("pg_catalog.pg_notify failed: %s", formatError(m.body))
		}
	}
	_, ch, payload := decodeNotification(t, sub.recv())
	if ch != "vch" || payload != "cat" {
		t.Fatalf("got (%q, %q), want (vch, cat)", ch, payload)
	}

	// 2. Mixed literal + parameter and binary result format.
	pub.send(msgParse, parseMsg("mix1", "SELECT pg_notify('vch', $1)"))
	pub.send(msgBind, bindMsg("", "mix1", nil, [][]byte{[]byte("mixed-param")}, []int16{formatBinary}))
	pub.send(msgExecute, executeMsg("", 0))
	pub.send(msgSync, nil)
	for _, m := range pub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			t.Fatalf("mixed pg_notify failed: %s", formatError(m.body))
		}
	}
	_, ch, payload = decodeNotification(t, sub.recv())
	if ch != "vch" || payload != "mixed-param" {
		t.Fatalf("got (%q, %q), want (vch, mixed-param)", ch, payload)
	}

	// 3. Listener inside a transaction does not receive notifications until
	// its transaction finishes, then receives them before ReadyForQuery('I').
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pub, "NOTIFY vch, 'during-sub-tx'", "NOTIFY")
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)

	// Finishing sub's transaction delivers the queued notification before ReadyForQuery('I').
	commitMsgs := execSimpleExpectTag(t, sub, "COMMIT", "COMMIT")
	if len(commitMsgs) != 3 ||
		commitMsgs[0].tag != msgCommandComplete ||
		commitMsgs[1].tag != msgNotificationResponse ||
		commitMsgs[2].tag != msgReadyForQuery {
		t.Fatalf("sub COMMIT messages = %v, want [C, A, Z]", msgTags(commitMsgs))
	}
	_, ch, payload = decodeNotification(t, commitMsgs[1])
	if ch != "vch" || payload != "during-sub-tx" {
		t.Fatalf("got (%q, %q), want (vch, during-sub-tx)", ch, payload)
	}
}

func TestListenUnlistenTransactionalSemantics(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	// 1. LISTEN inside a rolled-back transaction must NOT subscribe.
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, sub, "LISTEN tx_listen", "LISTEN")
	execSimpleExpectTag(t, sub, "ROLLBACK", "ROLLBACK")
	execSimpleExpectTag(t, pub, "NOTIFY tx_listen, 'should-not-deliver'", "NOTIFY")
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)

	// 2. BEGIN; LISTEN tx_listen; NOTIFY tx_listen, 'self-commit'; COMMIT;
	// subscribes BEFORE publishing, so self receives the notification before ReadyForQuery('I').
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, sub, "LISTEN tx_listen", "LISTEN")
	execSimpleExpectTag(t, sub, "NOTIFY tx_listen, 'self-commit'", "NOTIFY")
	commitMsgs := execSimpleExpectTag(t, sub, "COMMIT", "COMMIT")
	if len(commitMsgs) != 3 ||
		commitMsgs[0].tag != msgCommandComplete ||
		commitMsgs[1].tag != msgNotificationResponse ||
		commitMsgs[2].tag != msgReadyForQuery {
		t.Fatalf("tx LISTEN+NOTIFY COMMIT messages = %v, want [C, A, Z]", msgTags(commitMsgs))
	}
	_, ch, payload := decodeNotification(t, commitMsgs[1])
	if ch != "tx_listen" || payload != "self-commit" {
		t.Fatalf("got (%q, %q), want (tx_listen, self-commit)", ch, payload)
	}

	// 3. UNLISTEN inside a rolled-back transaction must keep the subscription active.
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, sub, "UNLISTEN tx_listen", "UNLISTEN")
	execSimpleExpectTag(t, sub, "ROLLBACK", "ROLLBACK")
	execSimpleExpectTag(t, pub, "NOTIFY tx_listen, 'still-listening'", "NOTIFY")
	_, ch, payload = decodeNotification(t, sub.recv())
	if ch != "tx_listen" || payload != "still-listening" {
		t.Fatalf("got (%q, %q), want (tx_listen, still-listening)", ch, payload)
	}

	// 4. BEGIN; UNLISTEN tx_listen; NOTIFY tx_listen, 'after-unlisten'; COMMIT;
	// unsubscribes BEFORE publishing, so self does NOT receive it.
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, sub, "UNLISTEN tx_listen", "UNLISTEN")
	execSimpleExpectTag(t, sub, "NOTIFY tx_listen, 'after-unlisten'", "NOTIFY")
	commitMsgs = execSimpleExpectTag(t, sub, "COMMIT", "COMMIT")
	if len(commitMsgs) != 2 || commitMsgs[0].tag != msgCommandComplete || commitMsgs[1].tag != msgReadyForQuery {
		t.Fatalf("tx UNLISTEN+NOTIFY COMMIT messages = %v, want [C, Z]", msgTags(commitMsgs))
	}

	// 5. Savepoint rollback undoes LISTEN added after the savepoint.
	execSimpleExpectTag(t, sub, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, sub, "SAVEPOINT sp1", "SAVEPOINT")
	execSimpleExpectTag(t, sub, "LISTEN sp_ch", "LISTEN")
	execSimpleExpectTag(t, sub, "ROLLBACK TO SAVEPOINT sp1", "ROLLBACK")
	execSimpleExpectTag(t, sub, "COMMIT", "COMMIT")
	execSimpleExpectTag(t, pub, "NOTIFY sp_ch, 'rolled-back-sp'", "NOTIFY")
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)
}

func TestNotifyMultiStatementImplicitTx(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	execSimpleExpectTag(t, sub, "LISTEN ms_ch", "LISTEN")

	// 1. Multi-statement NOTIFY runs in an implicit tx and deduplicates identical (channel, payload).
	execSimpleExpectTag(t, pub, "NOTIFY ms_ch, 'dup'; NOTIFY ms_ch, 'dup'; NOTIFY ms_ch, 'second'", "NOTIFY")
	_, ch1, p1 := decodeNotification(t, sub.recv())
	_, ch2, p2 := decodeNotification(t, sub.recv())
	if ch1 != "ms_ch" || p1 != "dup" || ch2 != "ms_ch" || p2 != "second" {
		t.Fatalf("multi-stmt dedup got (%q,%q) then (%q,%q), want (ms_ch,dup) then (ms_ch,second)", ch1, p1, ch2, p2)
	}
	expectNoAsyncMessage(t, sub, 30*time.Millisecond)

	// 2. Later error in the same multi-statement simple query rolls back earlier NOTIFY.
	execSimpleExpectError(t, pub, "NOTIFY ms_ch, 'rolled-back'; SELECT * FROM nonexistent_notify_tbl", sqlstateUndefinedTable)
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)

	// 3. Multi-statement NOTIFY + syntax error rolls back earlier NOTIFY even without SELECT/DML.
	execSimpleExpectError(t, pub, "NOTIFY ms_ch, 'syntax-aborted'; NOTIFY", sqlstateSyntaxError)
	expectNoAsyncMessage(t, sub, 40*time.Millisecond)
}

func TestPGNotifyCastsAndMalformedParams(t *testing.T) {
	srv := newTestServer(t, Options{})
	pub := dialStarted(t, srv)
	sub := dialStarted(t, srv)

	execSimpleExpectTag(t, sub, "LISTEN cast_ch", "LISTEN")

	// 1. Extended query with ::text and ::varchar casts on parameters.
	pub.send(msgParse, parseMsg("cast1", "SELECT pg_notify($1::text, $2::varchar)"))
	pub.send(msgBind, bindMsg("", "cast1", nil, [][]byte{[]byte("cast_ch"), []byte("cast-param")}, nil))
	pub.send(msgExecute, executeMsg("", 0))
	pub.send(msgSync, nil)
	for _, m := range pub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			t.Fatalf("pg_notify with ::text/::varchar casts failed: %s", formatError(m.body))
		}
	}
	_, ch, payload := decodeNotification(t, sub.recv())
	if ch != "cast_ch" || payload != "cast-param" {
		t.Fatalf("got (%q, %q), want (cast_ch, cast-param)", ch, payload)
	}

	// 2. Simple query with pg_catalog.text and character varying casts.
	execSimpleExpectTag(t, pub, "SELECT pg_notify('cast_ch'::pg_catalog.text, 'cast-lit'::character varying)", "SELECT 1")
	_, ch, payload = decodeNotification(t, sub.recv())
	if ch != "cast_ch" || payload != "cast-lit" {
		t.Fatalf("got (%q, %q), want (cast_ch, cast-lit)", ch, payload)
	}

	// 3. Whitespace between $ and parameter number must be rejected.
	pub.send(msgParse, parseMsg("bad1", "SELECT pg_notify($ 1, $ 2)"))
	pub.send(msgSync, nil)
	var gotCode string
	for _, m := range pub.until(msgReadyForQuery) {
		if m.tag == msgErrorResponse {
			gotCode = errorFields(m.body)['C']
		}
	}
	if gotCode != sqlstateSyntaxError {
		t.Fatalf("pg_notify($ 1, $ 2): SQLSTATE = %q, want %q", gotCode, sqlstateSyntaxError)
	}

	// 4. Non-text cast must be rejected with datatype mismatch (42804).
	execSimpleExpectError(t, pub, "SELECT pg_notify('cast_ch'::int4, 'x')", sqlstateDatatypeMismatch)
}

func readFull(r interface{ Read([]byte) (int, error) }, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func msgTags(msgs []backendMessage) string {
	b := make([]byte, len(msgs))
	for i, m := range msgs {
		b[i] = m.tag
	}
	return string(b)
}

func BenchmarkNotifyHubPublish(b *testing.B) {
	hub := newNotifyHub()
	const subscribers = 8
	sessions := make([]*session, subscribers)
	for i := range sessions {
		s := &session{
			pid:                  int32(i + 1),
			sessionNotifications: sessionNotifications{notifyQueue: make([]notification, 0, maxSessionNotifyQueue)},
		}
		hub.subscribe(s, "events")
		sessions[i] = s
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.publish(42, "events", "payload-data")
		if (i+1)%512 == 0 {
			for _, s := range sessions {
				s.notifyMu.Lock()
				s.notifyQueue = s.notifyQueue[:0]
				s.notifyPending.Store(false)
				s.notifyMu.Unlock()
			}
		}
	}
}

func BenchmarkEmitNotificationNoListener(b *testing.B) {
	srv := &Server{notifyHub: newNotifyHub()}
	s := &session{server: srv, pid: 1}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := s.emitNotification("events", "payload-data"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkResolvePGNotifyArgBytesNoListener(b *testing.B) {
	srv := &Server{notifyHub: newNotifyHub()}
	s := &session{server: srv, pid: 1}
	chBuf := []byte("events")
	plBuf := []byte("payload-data")
	args := []any{chBuf, plBuf}
	chArg := pgNotifyArg{isParam: true, param: 1}
	plArg := pgNotifyArg{isParam: true, param: 2}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ch, _, err := resolvePGNotifyArg(chArg, args)
		if err != nil {
			b.Fatal(err)
		}
		pl, _, err := resolvePGNotifyArg(plArg, args)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.emitNotification(ch, pl); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSubscribeRepeatChannel(b *testing.B) {
	hub := newNotifyHub()
	s := &session{pid: 1, w: &writer{flushAt: defaultWriteBufSize, out: make([]byte, 0, 256)}}
	cmd := &notifyCommand{channel: "events"}
	srv := &Server{notifyHub: hub}
	s.server = srv
	if err := s.executeListen(cmd); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		s.w.out = s.w.out[:0]
		if err := s.executeListen(cmd); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNotifyHubPublishManyChannels(b *testing.B) {
	hub := newNotifyHub()
	const numChannels = 64
	channels := make([]string, numChannels)
	s := &session{
		pid:                  1,
		sessionNotifications: sessionNotifications{notifyQueue: make([]notification, 0, maxSessionNotifyQueue)},
	}
	for i := range numChannels {
		ch := fmt.Sprintf("channel_%03d", i)
		channels[i] = ch
		hub.subscribe(s, ch)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.publish(42, channels[i%numChannels], "payload")
		if (i+1)%512 == 0 {
			s.notifyMu.Lock()
			s.notifyQueue = s.notifyQueue[:0]
			s.notifyPending.Store(false)
			s.notifyMu.Unlock()
		}
	}
}

func BenchmarkDeliverExternalNotificationMiss(b *testing.B) {
	srv := &Server{notifyHub: newNotifyHub(), notifyOrigin: "local"}
	ev := NotificationEvent{Origin: "remote", PID: 9, Channel: "nobody", Payload: "hello-world"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		srv.deliverExternalNotification(ev)
	}
}

func TestNotifyBytesBufferOverwriteNoAliasing(t *testing.T) {
	hub := newNotifyHub()
	srv := &Server{notifyHub: hub}
	listener := &session{
		server:               srv,
		pid:                  2,
		sessionNotifications: sessionNotifications{notifyQueue: make([]notification, 0, 8)},
	}
	hub.subscribe(listener, "chan_a")

	sender := &session{server: srv, pid: 1}
	chBuf := []byte("chan_a")
	plBuf := []byte("hello-payload")
	args := []any{chBuf, plBuf}

	// Out-of-tx delivery to subscriber.
	ch, _, err := resolvePGNotifyArg(pgNotifyArg{isParam: true, param: 1}, args)
	if err != nil {
		t.Fatal(err)
	}
	pl, _, err := resolvePGNotifyArg(pgNotifyArg{isParam: true, param: 2}, args)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.emitNotification(ch, pl); err != nil {
		t.Fatal(err)
	}
	// Overwrite caller byte slices immediately after emit.
	copy(chBuf, "XXXXXX")
	copy(plBuf, "YYYYYYYYYYYYY")

	listener.notifyMu.Lock()
	if len(listener.notifyQueue) != 1 {
		listener.notifyMu.Unlock()
		t.Fatalf("expected 1 queued notification, got %d", len(listener.notifyQueue))
	}
	got := listener.notifyQueue[0]
	listener.notifyMu.Unlock()
	if got.channel != "chan_a" || got.payload != "hello-payload" {
		t.Fatalf("queued notification aliased mutated buffer: %+v", got)
	}

	// In-tx staging must also clone before retaining.
	fullSrv := newTestServer(t, Options{})
	runtime, err := fullSrv.backend.NewSession(t.Context(), SessionIdentity{User: "tester", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runtime.Close() }()
	if err := runtime.Begin(t.Context(), sqldriver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	sender.sql = runtime
	txCh := []byte("chan_a")
	txPl := []byte("tx-payload-99")
	txArgs := []any{txCh, txPl}
	ch2, _, err := resolvePGNotifyArg(pgNotifyArg{isParam: true, param: 1}, txArgs)
	if err != nil {
		t.Fatal(err)
	}
	pl2, _, err := resolvePGNotifyArg(pgNotifyArg{isParam: true, param: 2}, txArgs)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.emitNotification(ch2, pl2); err != nil {
		t.Fatal(err)
	}
	copy(txCh, "ZZZZZZ")
	copy(txPl, "WWWWWWWWWWWWW")
	sender.commitTxNotifications()

	listener.notifyMu.Lock()
	if len(listener.notifyQueue) != 2 {
		listener.notifyMu.Unlock()
		t.Fatalf("expected 2 queued notifications, got %d", len(listener.notifyQueue))
	}
	got2 := listener.notifyQueue[1]
	listener.notifyMu.Unlock()
	if got2.channel != "chan_a" || got2.payload != "tx-payload-99" {
		t.Fatalf("tx notification aliased mutated buffer: %+v", got2)
	}
}
