//go:build !noext

package pgwire

import (
	"testing"
	"time"
)

func TestNotifyAsyncWakeupOverTLS(t *testing.T) {
	serverTLS, clientTLS := testTLSConfigs(t)
	srv := newTestServer(t, Options{TLSConfig: serverTLS})

	sub := dialTLS(t, srv, clientTLS)
	sub.startup(map[string]string{"user": "tester", "database": "app"})
	pub := dialTLS(t, srv, clientTLS)
	pub.startup(map[string]string{"user": "tester", "database": "app"})

	execSimpleExpectTag(t, sub, "LISTEN tls_ch", "LISTEN")

	// Give the TLS listener a moment to park in idle Peek(1), then notify.
	time.Sleep(15 * time.Millisecond)
	execSimpleExpectTag(t, pub, "NOTIFY tls_ch, 'hello-tls'", "NOTIFY")

	pid, ch, payload := decodeNotification(t, sub.recv())
	if pid != pub.pid || ch != "tls_ch" || payload != "hello-tls" {
		t.Fatalf("TLS async notify got (%d, %q, %q), want (%d, tls_ch, hello-tls)", pid, ch, payload, pub.pid)
	}

	// Verify the TLS session remains completely healthy for subsequent queries after deadline wakeup.
	execSimpleExpectTag(t, sub, "SELECT 1", "SELECT 1")
	execSimpleExpectTag(t, pub, "NOTIFY tls_ch, 'second-tls'", "NOTIFY")
	_, ch, payload = decodeNotification(t, sub.recv())
	if ch != "tls_ch" || payload != "second-tls" {
		t.Fatalf("second TLS async notify got (%q, %q), want (tls_ch, second-tls)", ch, payload)
	}
}
