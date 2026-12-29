//go:build !noext

package pgwire

import (
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"
)

func dialDirectTLS(t *testing.T, srv *Server, config *tls.Config) *testClient {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(server)
	}()

	cfg := config.Clone()
	tlsConn := tls.Client(client, cfg)
	if err := tlsConn.Handshake(); err != nil {
		_ = client.Close()
		<-done
		t.Fatalf("direct TLS handshake: %v", err)
	}
	_ = tlsConn.SetDeadline(time.Time{})
	c := newTestClient(t, tlsConn)
	t.Cleanup(func() {
		close(c.outbox)
		_ = tlsConn.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("direct TLS session did not exit after its client closed")
		}
	})
	return c
}

func TestDirectTLSStartupWithALPNPostgreSQL(t *testing.T) {
	serverTLS, clientTLS := testTLSConfigs(t)
	clientTLS.NextProtos = []string{alpnPostgreSQL}
	srv := newTestServer(t, Options{TLSConfig: serverTLS, RequireTLS: true})

	c := dialDirectTLS(t, srv, clientTLS)
	state := c.conn.(*tls.Conn).ConnectionState()
	if !state.HandshakeComplete || state.NegotiatedProtocol != alpnPostgreSQL {
		t.Fatalf("direct TLS state = (complete=%v, proto=%q), want (true, %q)",
			state.HandshakeComplete, state.NegotiatedProtocol, alpnPostgreSQL)
	}
	c.startup(map[string]string{"user": "tester", "database": "app"})
	if tag := commandTagOf(t, c.query(`SELECT 1 AS one`)); tag != "SELECT 1" {
		t.Fatalf("query over direct TLS returned command tag %q, want SELECT 1", tag)
	}
}

func TestDirectTLSWithGetConfigForClientAddsALPN(t *testing.T) {
	serverTLS, clientTLS := testTLSConfigs(t)
	base := serverTLS.Clone()
	dynamic := &tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return base, nil
		},
		MinVersion: tls.VersionTLS12,
	}
	clientTLS.NextProtos = []string{alpnPostgreSQL}
	srv := newTestServer(t, Options{TLSConfig: dynamic, RequireTLS: true})

	c := dialDirectTLS(t, srv, clientTLS)
	if proto := c.conn.(*tls.Conn).ConnectionState().NegotiatedProtocol; proto != alpnPostgreSQL {
		t.Fatalf("negotiated ALPN = %q, want %q", proto, alpnPostgreSQL)
	}
	c.startup(map[string]string{"user": "tester", "database": "app"})
}

func TestDirectTLSRejectsMissingOrWrongALPN(t *testing.T) {
	for _, tc := range []struct {
		name   string
		protos []string
	}{
		{name: "missing ALPN", protos: nil},
		{name: "wrong ALPN", protos: []string{"h2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverTLS, clientTLS := testTLSConfigs(t)
			clientTLS.NextProtos = tc.protos
			reported := make(chan error, 1)
			srv := newTestServer(t, Options{
				TLSConfig:  serverTLS,
				RequireTLS: true,
				OnError: func(err error) {
					reported <- err
				},
			})

			client, server := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				srv.ServeConn(server)
			}()
			t.Cleanup(func() { _ = client.Close() })

			tlsConn := tls.Client(client, clientTLS)
			err := tlsConn.Handshake()
			if err == nil {
				// Server rejects missing ALPN after handshake completes.
				_ = tlsConn.SetReadDeadline(time.Now().Add(time.Second))
				var buf [1]byte
				_, err = tlsConn.Read(buf[:])
				if err == nil {
					t.Fatal("direct TLS connection without ALPN postgresql remained open")
				}
			}
			_ = tlsConn.Close()
			select {
			case srvErr := <-reported:
				if srvErr == nil {
					t.Fatal("expected server error for invalid direct TLS ALPN")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("server did not report error for invalid direct TLS ALPN")
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("session did not exit after rejecting invalid ALPN")
			}
		})
	}
}

func TestDirectTLSAndSCRAMAndCancelRequest(t *testing.T) {
	serverTLS, clientTLS := testTLSConfigs(t)
	clientTLS.NextProtos = []string{alpnPostgreSQL}
	verifier, err := NewVerifier("caf\u00e9")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	srv := newTestServer(t, Options{
		TLSConfig:  serverTLS,
		RequireTLS: true,
		Auth: SCRAM(func(user string) (Verifier, bool, error) {
			return verifier, user == "alice", nil
		}),
	})

	c := dialDirectTLS(t, srv, clientTLS)
	scram := &scramClient{
		t: t, c: c, user: "alice", password: "caf\u00e9", gs2: "y",
	}
	m := scram.authenticate()
	if m.tag != msgAuthentication || int32(binary.BigEndian.Uint32(m.body)) != authOK {
		t.Fatalf("direct TLS+SCRAM returned %q: %s", string(rune(m.tag)), formatError(m.body))
	}
	for c.recv().tag != msgReadyForQuery {
	}

	// Verify CancelRequest is accepted over direct TLS when RequireTLS is set.
	cancelClient := dialDirectTLS(t, srv, clientTLS)
	if err := cancelClient.conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set cancel read deadline: %v", err)
	}
	cancelClient.sendRaw(cancelRequestPacket(c.pid, c.secret))
	cancelClient.drainWrites()
	if _, err := cancelClient.br.ReadByte(); err == nil {
		t.Fatal("direct TLS CancelRequest received a reply")
	}

	if has(c.query(`SELECT 1`), msgErrorResponse) {
		t.Fatal("direct TLS+SCRAM session failed to execute SELECT 1")
	}
}

func TestDirectTLSForbidsNestedEncryptionNegotiation(t *testing.T) {
	for _, code := range []int32{codeSSLRequest, codeGSSENCRequest} {
		name := "SSL"
		if code == codeGSSENCRequest {
			name = "GSS"
		}
		t.Run(name, func(t *testing.T) {
			serverTLS, clientTLS := testTLSConfigs(t)
			clientTLS.NextProtos = []string{alpnPostgreSQL}
			srv := newTestServer(t, Options{TLSConfig: serverTLS, RequireTLS: true})
			c := dialDirectTLS(t, srv, clientTLS)
			c.sendEncryptionRequest(code, nil)
			expectStartupProtocolViolation(t, c)
		})
	}
}

func TestDirectTLSHandshakeIsBoundedByReadTimeout(t *testing.T) {
	serverTLS, _ := testTLSConfigs(t)
	reported := make(chan error, 1)
	srv := newTestServer(t, Options{
		TLSConfig:   serverTLS,
		ReadTimeout: 25 * time.Millisecond,
		OnError: func(err error) {
			reported <- err
		},
	})
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(server)
	}()
	t.Cleanup(func() { _ = client.Close() })

	// Send only the TLS handshake record header byte and stall.
	if _, err := client.Write([]byte{tlsRecordHandshake}); err != nil {
		t.Fatalf("write stalled direct TLS byte: %v", err)
	}
	select {
	case err := <-reported:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("stalled direct TLS handshake reported %v, want a timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled direct TLS handshake did not reach ReadTimeout")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("session did not exit after direct TLS handshake timed out")
	}
}
