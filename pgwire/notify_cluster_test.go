package pgwire

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testClusterBroker struct {
	mu        sync.Mutex
	async     bool
	nextID    uint64
	subs      map[uint64]func(NotificationEvent)
	published atomic.Int64
	unsubCnt  atomic.Int64
	wg        sync.WaitGroup
}

func newTestClusterBroker(async bool) *testClusterBroker {
	return &testClusterBroker{
		async: async,
		subs:  make(map[uint64]func(NotificationEvent)),
	}
}

func (b *testClusterBroker) Publish(_ context.Context, ev NotificationEvent) error {
	b.published.Add(1)
	b.fanout(ev)
	return nil
}

func (b *testClusterBroker) fanout(ev NotificationEvent) {
	b.mu.Lock()
	handlers := make([]func(NotificationEvent), 0, len(b.subs))
	for _, h := range b.subs {
		handlers = append(handlers, h)
	}
	b.mu.Unlock()

	if !b.async {
		for _, h := range handlers {
			h(ev)
		}
		return
	}
	for _, h := range handlers {
		b.wg.Add(1)
		go func(fn func(NotificationEvent)) {
			defer b.wg.Done()
			fn(ev)
		}(h)
	}
}

func (b *testClusterBroker) Subscribe(handler func(NotificationEvent)) func() {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.subs[id] = handler
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs, id)
			b.mu.Unlock()
			b.unsubCnt.Add(1)
		})
	}
}

func (b *testClusterBroker) subCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
}

func (b *testClusterBroker) wait() {
	b.wg.Wait()
}

type brokerProvidingBackend struct {
	Backend
	broker NotificationBroker
}

func (b brokerProvidingBackend) NotificationBroker() NotificationBroker {
	return b.broker
}

func TestClusterNotifyCrossServerDeliveryAndNoLocalDuplicates(t *testing.T) {
	for _, async := range []bool{false, true} {
		name := "sync-broker"
		if async {
			name = "async-broker"
		}
		t.Run(name, func(t *testing.T) {
			broker := newTestClusterBroker(async)
			t.Cleanup(broker.wait)

			srvA := newTestServer(t, Options{NotificationBroker: broker})
			srvB := newTestServer(t, Options{NotificationBroker: broker})

			pubA := dialStarted(t, srvA)
			localSubA := dialStarted(t, srvA)
			subB1 := dialStarted(t, srvB)
			subB2 := dialStarted(t, srvB)

			execSimpleExpectTag(t, localSubA, "LISTEN orders", "LISTEN")
			execSimpleExpectTag(t, subB1, "LISTEN orders", "LISTEN")
			execSimpleExpectTag(t, subB2, "LISTEN orders", "LISTEN")

			// 1. NOTIFY on Gateway A -> idle listeners on Gateway B receive it,
			// and local listener on Gateway A receives it exactly once (zero duplicates).
			execSimpleExpectTag(t, pubA, "NOTIFY orders, 'hello'", "NOTIFY")

			for _, tc := range []struct {
				name string
				c    *testClient
			}{
				{"localSubA", localSubA},
				{"subB1", subB1},
				{"subB2", subB2},
			} {
				pid, ch, payload := decodeNotification(t, tc.c.recv())
				if pid != pubA.pid || ch != "orders" || payload != "hello" {
					t.Fatalf("%s got (%d, %q, %q), want (%d, orders, hello)", tc.name, pid, ch, payload, pubA.pid)
				}
				expectNoAsyncMessage(t, tc.c, 40*time.Millisecond)
			}

			// 2. Self-delivery on Gateway A keeps exact synchronous [C, A, Z]
			// framing with zero broker duplicate, while Gateway B receives async.
			execSimpleExpectTag(t, pubA, "LISTEN orders", "LISTEN")
			msgs := execSimpleExpectTag(t, pubA, "NOTIFY orders, 'self-and-remote'", "NOTIFY")
			if len(msgs) != 3 ||
				msgs[0].tag != msgCommandComplete ||
				msgs[1].tag != msgNotificationResponse ||
				msgs[2].tag != msgReadyForQuery {
				t.Fatalf("pubA self-notify frames = %v, want [C, A, Z]", msgTags(msgs))
			}
			pid, ch, payload := decodeNotification(t, msgs[1])
			if pid != pubA.pid || ch != "orders" || payload != "self-and-remote" {
				t.Fatalf("pubA self-notify got (%d, %q, %q)", pid, ch, payload)
			}
			expectNoAsyncMessage(t, pubA, 40*time.Millisecond)
			for _, c := range []*testClient{localSubA, subB1, subB2} {
				pid, ch, payload := decodeNotification(t, c.recv())
				if pid != pubA.pid || ch != "orders" || payload != "self-and-remote" {
					t.Fatalf("listener got (%d, %q, %q), want (%d, orders, self-and-remote)", pid, ch, payload, pubA.pid)
				}
				expectNoAsyncMessage(t, c, 30*time.Millisecond)
			}
			execSimpleExpectTag(t, pubA, "UNLISTEN orders", "UNLISTEN")

			// 3. SELECT pg_notify() (simple & extended protocol, including NULL payload).
			execSimpleExpectTag(t, pubA, "SELECT pg_notify('orders', 'from-pg-notify')", "SELECT 1")
			for _, c := range []*testClient{localSubA, subB1, subB2} {
				pid, ch, payload := decodeNotification(t, c.recv())
				if pid != pubA.pid || ch != "orders" || payload != "from-pg-notify" {
					t.Fatalf("pg_notify got (%d, %q, %q)", pid, ch, payload)
				}
			}

			pubA.send(msgParse, parseMsg("pn_ext", "SELECT pg_notify($1, $2)"))
			pubA.send(msgBind, bindMsg("", "pn_ext", nil, [][]byte{[]byte("orders"), []byte("ext-payload")}, nil))
			pubA.send(msgExecute, executeMsg("", 0))
			pubA.send(msgSync, nil)
			for _, m := range pubA.until(msgReadyForQuery) {
				if m.tag == msgErrorResponse {
					t.Fatalf("extended pg_notify failed: %s", formatError(m.body))
				}
			}
			for _, c := range []*testClient{localSubA, subB1, subB2} {
				pid, ch, payload := decodeNotification(t, c.recv())
				if pid != pubA.pid || ch != "orders" || payload != "ext-payload" {
					t.Fatalf("extended pg_notify got (%d, %q, %q)", pid, ch, payload)
				}
			}

			// 4. Case folding & quoted identifier preservation across servers.
			execSimpleExpectTag(t, subB1, `LISTEN MyChannel`, "LISTEN")
			execSimpleExpectTag(t, subB1, `LISTEN "MixedCase"`, "LISTEN")
			execSimpleExpectTag(t, pubA, `NOTIFY MYCHANNEL, 'folded'`, "NOTIFY")
			_, ch, payload = decodeNotification(t, subB1.recv())
			if ch != "mychannel" || payload != "folded" {
				t.Fatalf("folded channel got (%q, %q), want (mychannel, folded)", ch, payload)
			}
			execSimpleExpectTag(t, pubA, `NOTIFY mixedcase, 'wrong-case'`, "NOTIFY")
			expectNoAsyncMessage(t, subB1, 30*time.Millisecond)
			execSimpleExpectTag(t, pubA, `NOTIFY "MixedCase", 'exact-case'`, "NOTIFY")
			_, ch, payload = decodeNotification(t, subB1.recv())
			if ch != "MixedCase" || payload != "exact-case" {
				t.Fatalf("quoted channel got (%q, %q), want (MixedCase, exact-case)", ch, payload)
			}
		})
	}
}

func TestClusterNotifyTransactionalSemantics(t *testing.T) {
	broker := newTestClusterBroker(true)
	t.Cleanup(broker.wait)

	srvA := newTestServer(t, Options{NotificationBroker: broker})
	srvB := newTestServer(t, Options{NotificationBroker: broker})

	pubA := dialStarted(t, srvA)
	subB := dialStarted(t, srvB)
	execSimpleExpectTag(t, subB, "LISTEN txch", "LISTEN")

	// 1. BEGIN; NOTIFY ...; ROLLBACK; delivers NOTHING to broker or Gateway B.
	execSimpleExpectTag(t, pubA, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'p1'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "SELECT pg_notify('txch', 'p1-fn')", "SELECT 1")
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)
	execSimpleExpectTag(t, pubA, "ROLLBACK", "ROLLBACK")
	expectNoAsyncMessage(t, subB, 50*time.Millisecond)
	if got := broker.published.Load(); got != 0 {
		t.Fatalf("broker published %d events on rolled-back tx, want 0", got)
	}

	// 2. BEGIN; NOTIFY ... (with duplicates); COMMIT; delivers deduplicated
	// notifications in first-seen order to Gateway B.
	execSimpleExpectTag(t, pubA, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'p2'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'p2'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "SELECT pg_notify('txch', 'p3')", "SELECT 1")
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)
	execSimpleExpectTag(t, pubA, "COMMIT", "COMMIT")

	gotPayloads := make(map[string]int, 2)
	for range 2 {
		pid, ch, payload := decodeNotification(t, subB.recv())
		if pid != pubA.pid || ch != "txch" {
			t.Fatalf("unexpected notification (%d, %q, %q)", pid, ch, payload)
		}
		gotPayloads[payload]++
	}
	if gotPayloads["p2"] != 1 || gotPayloads["p3"] != 1 {
		t.Fatalf("tx commit payloads = %v, want {p2:1 p3:1}", gotPayloads)
	}
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)

	// 3. SAVEPOINT / ROLLBACK TO SAVEPOINT discards post-savepoint notifications.
	execSimpleExpectTag(t, pubA, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'before-sp'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "SAVEPOINT sp1", "SAVEPOINT")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'rolled-sp'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "ROLLBACK TO SAVEPOINT sp1", "ROLLBACK")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'after-sp'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "COMMIT", "COMMIT")

	spPayloads := make(map[string]int, 2)
	for range 2 {
		_, ch, payload := decodeNotification(t, subB.recv())
		if ch != "txch" {
			t.Fatalf("savepoint notify ch = %q, want txch", ch)
		}
		spPayloads[payload]++
	}
	if spPayloads["before-sp"] != 1 || spPayloads["after-sp"] != 1 {
		t.Fatalf("savepoint payloads = %v, want {before-sp:1 after-sp:1}", spPayloads)
	}
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)

	// 4. Aborted tx COMMIT acts as ROLLBACK and publishes nothing.
	beforeAbort := broker.published.Load()
	execSimpleExpectTag(t, pubA, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'aborted-tx'", "NOTIFY")
	execSimpleExpectError(t, pubA, "SELECT * FROM no_such_table_cluster_notify", sqlstateUndefinedTable)
	execSimpleExpectTag(t, pubA, "COMMIT", "ROLLBACK")
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)
	if got := broker.published.Load(); got != beforeAbort {
		t.Fatalf("broker published %d events during aborted tx, want 0", got-beforeAbort)
	}

	// 5. Multi-statement implicit tx rollback publishes nothing.
	execSimpleExpectError(t, pubA, "NOTIFY txch, 'implicit-abort'; SELECT * FROM no_such_table_cluster_notify", sqlstateUndefinedTable)
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)
	if got := broker.published.Load(); got != beforeAbort {
		t.Fatalf("broker published %d events during implicit aborted tx, want 0", got-beforeAbort)
	}

	// 6. Remote listener inside a transaction buffers external notification until COMMIT.
	execSimpleExpectTag(t, subB, "BEGIN", "BEGIN")
	execSimpleExpectTag(t, pubA, "NOTIFY txch, 'while-sub-in-tx'", "NOTIFY")
	expectNoAsyncMessage(t, subB, 50*time.Millisecond)
	commitMsgs := execSimpleExpectTag(t, subB, "COMMIT", "COMMIT")
	if len(commitMsgs) != 3 ||
		commitMsgs[0].tag != msgCommandComplete ||
		commitMsgs[1].tag != msgNotificationResponse ||
		commitMsgs[2].tag != msgReadyForQuery {
		t.Fatalf("subB COMMIT messages = %v, want [C, A, Z]", msgTags(commitMsgs))
	}
	_, ch, payload := decodeNotification(t, commitMsgs[1])
	if ch != "txch" || payload != "while-sub-in-tx" {
		t.Fatalf("subB COMMIT notification = (%q, %q), want (txch, while-sub-in-tx)", ch, payload)
	}
}

func TestClusterNotifyUnlistenAndDiscardStopsDelivery(t *testing.T) {
	broker := newTestClusterBroker(false)
	srvA := newTestServer(t, Options{NotificationBroker: broker})
	srvB := newTestServer(t, Options{NotificationBroker: broker})

	pubA := dialStarted(t, srvA)
	subB := dialStarted(t, srvB)

	execSimpleExpectTag(t, subB, "LISTEN ch1", "LISTEN")
	execSimpleExpectTag(t, subB, "LISTEN ch2", "LISTEN")

	// UNLISTEN ch1 stops ch1 while ch2 still arrives across servers.
	execSimpleExpectTag(t, subB, "UNLISTEN ch1", "UNLISTEN")
	execSimpleExpectTag(t, pubA, "NOTIFY ch1, 'dropped'", "NOTIFY")
	execSimpleExpectTag(t, pubA, "NOTIFY ch2, 'kept'", "NOTIFY")
	_, ch, payload := decodeNotification(t, subB.recv())
	if ch != "ch2" || payload != "kept" {
		t.Fatalf("after UNLISTEN ch1 got (%q, %q), want (ch2, kept)", ch, payload)
	}
	expectNoAsyncMessage(t, subB, 30*time.Millisecond)

	// UNLISTEN * stops all remaining channels.
	execSimpleExpectTag(t, subB, "UNLISTEN *", "UNLISTEN")
	execSimpleExpectTag(t, pubA, "NOTIFY ch2, 'after-unlisten-all'", "NOTIFY")
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)

	// DISCARD ALL stops cross-server delivery.
	execSimpleExpectTag(t, subB, "LISTEN ch3", "LISTEN")
	execSimpleExpectTag(t, subB, "DISCARD ALL", "DISCARD")
	execSimpleExpectTag(t, pubA, "NOTIFY ch3, 'after-discard'", "NOTIFY")
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)
}

func TestClusterNotifyOversizedPayloadAndMalformedExternalRejected(t *testing.T) {
	broker := newTestClusterBroker(false)
	srvA := newTestServer(t, Options{NotificationBroker: broker})
	srvB := newTestServer(t, Options{NotificationBroker: broker})

	pubA := dialStarted(t, srvA)
	subB := dialStarted(t, srvB)
	execSimpleExpectTag(t, subB, "LISTEN lim", "LISTEN")

	// Exact 8000-byte payload succeeds across servers.
	exact := strings.Repeat("a", MaxNotifyPayloadBytes)
	execSimpleExpectTag(t, pubA, "NOTIFY lim, '"+exact+"'", "NOTIFY")
	_, ch, payload := decodeNotification(t, subB.recv())
	if ch != "lim" || payload != exact {
		t.Fatalf("8000-byte payload mismatch: ch=%q len=%d", ch, len(payload))
	}

	// 8001-byte payload is rejected with SQLSTATE 22023 and never published to broker.
	before := broker.published.Load()
	tooLong := strings.Repeat("b", MaxNotifyPayloadBytes+1)
	execSimpleExpectError(t, pubA, "NOTIFY lim, '"+tooLong+"'", sqlstateInvalidParameterValue)
	execSimpleExpectError(t, pubA, "SELECT pg_notify('lim', '"+tooLong+"')", sqlstateInvalidParameterValue)
	if got := broker.published.Load(); got != before {
		t.Fatalf("oversized payload was published to broker (%d -> %d)", before, got)
	}
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)

	// Defense in depth: malformed / oversized events injected externally by a
	// buggy broker are safely ignored by deliverExternalNotification.
	broker.fanout(NotificationEvent{Origin: "ext", PID: 99, Channel: "lim", Payload: tooLong})
	broker.fanout(NotificationEvent{Origin: "ext", PID: 99, Channel: "", Payload: "empty-ch"})
	broker.fanout(NotificationEvent{Origin: "ext", PID: 99, Channel: "lim", Payload: "nul\x00byte"})
	broker.fanout(NotificationEvent{Origin: "ext", PID: 99, Channel: "lim", Payload: string([]byte{0xff, 0xfe})})
	expectNoAsyncMessage(t, subB, 40*time.Millisecond)

	// Subsequent valid notifications still flow normally.
	execSimpleExpectTag(t, pubA, "NOTIFY lim, 'ok-after-bad'", "NOTIFY")
	_, ch, payload = decodeNotification(t, subB.recv())
	if ch != "lim" || payload != "ok-after-bad" {
		t.Fatalf("after malformed external got (%q, %q), want (lim, ok-after-bad)", ch, payload)
	}
}

func TestClusterNotifyBackendAutoDiscoveryAndCloseIdempotency(t *testing.T) {
	// 1. Standalone server (no broker) incurs zero broker overhead.
	standalone := newTestServer(t, Options{})
	if standalone.notifyBroker != nil || standalone.notifyOrigin != "" || standalone.notifyUnsubscribe != nil {
		t.Fatalf("standalone server unexpectedly initialized broker state: broker=%v origin=%q", standalone.notifyBroker, standalone.notifyOrigin)
	}

	// 2. Backend implementing BackendNotificationBroker auto-wires into Server.
	broker := newTestClusterBroker(false)
	dbA := testDatabase(t, "users", corpus)
	dbB := testDatabase(t, "users", corpus)
	srvA, err := NewServerWithBackend(brokerProvidingBackend{Backend: embeddedBackend{database: dbA}, broker: broker}, Options{Auth: Trust()})
	if err != nil {
		t.Fatalf("NewServerWithBackend A: %v", err)
	}
	srvB, err := NewServerWithBackend(brokerProvidingBackend{Backend: embeddedBackend{database: dbB}, broker: broker}, Options{Auth: Trust()})
	if err != nil {
		t.Fatalf("NewServerWithBackend B: %v", err)
	}
	if broker.subCount() != 2 {
		t.Fatalf("broker subscriber count = %d, want 2", broker.subCount())
	}

	// Explicit Options.NotificationBroker takes precedence over BackendNotificationBroker.
	overrideBroker := newTestClusterBroker(false)
	srvOverride, err := NewServerWithBackend(
		brokerProvidingBackend{Backend: embeddedBackend{database: testDatabase(t, "users", corpus)}, broker: broker},
		Options{Auth: Trust(), NotificationBroker: overrideBroker},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend override: %v", err)
	}
	if overrideBroker.subCount() != 1 || broker.subCount() != 2 {
		t.Fatalf("Options.NotificationBroker did not take precedence: override=%d backend=%d", overrideBroker.subCount(), broker.subCount())
	}
	_ = srvOverride.Close()
	if overrideBroker.subCount() != 0 {
		t.Fatalf("overrideBroker leaked subscriber after Close: %d", overrideBroker.subCount())
	}

	pubA := dialStarted(t, srvA)
	subB := dialStarted(t, srvB)
	execSimpleExpectTag(t, subB, "LISTEN auto_ch", "LISTEN")
	execSimpleExpectTag(t, pubA, "NOTIFY auto_ch, 'via-backend'", "NOTIFY")
	_, ch, payload := decodeNotification(t, subB.recv())
	if ch != "auto_ch" || payload != "via-backend" {
		t.Fatalf("auto-discovered broker got (%q, %q), want (auto_ch, via-backend)", ch, payload)
	}

	// 3. Concurrent Close calls unsubscribe cleanly exactly once.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = srvA.Close()
		}()
	}
	wg.Wait()
	_ = srvB.Close()
	if broker.subCount() != 0 {
		t.Fatalf("broker leaked subscribers after Close: %d", broker.subCount())
	}
	if broker.unsubCnt.Load() != 2 {
		t.Fatalf("unsubscribe call count = %d, want 2", broker.unsubCnt.Load())
	}
}
