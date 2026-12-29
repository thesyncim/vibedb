//go:build !norepl

package serviceauthz_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

type frontendContextTestProvider struct {
	credential serviceauthz.FrontendContinuationCredential
}

func (provider frontendContextTestProvider) FrontendContinuationCredential(
	token serviceauthz.FrontendConnToken, scope serviceauthz.FrontendContinuationScope,
) (serviceauthz.FrontendContinuationCredential, bool) {
	credential := provider.credential
	return credential, credential.ConnToken == token && credential.Protocol == scope && credential.Valid()
}

type frontendContextTestConn struct {
	net.Conn
	context context.Context
}

var _ pgwire.FrontendConnectionContextCarrier = (*frontendContextTestConn)(nil)

func (conn *frontendContextTestConn) FrontendConnectionContext(context.Context) context.Context {
	return conn.context
}

var errStopAfterCapture = errors.New("stop after capturing context")

type frontendContextRecordingBackend struct {
	mu       sync.Mutex
	contexts []context.Context
	done     chan struct{}
	once     sync.Once
}

func (backend *frontendContextRecordingBackend) NewSession(ctx context.Context, _ pgwire.SessionIdentity) (pgwire.BackendSession, error) {
	backend.mu.Lock()
	backend.contexts = append(backend.contexts, ctx)
	backend.mu.Unlock()
	backend.once.Do(func() { close(backend.done) })
	return nil, errStopAfterCapture
}

func writePGStartup(t *testing.T, conn net.Conn, params map[string]string) {
	t.Helper()
	var body []byte
	body = binary.BigEndian.AppendUint32(body, 0x00030000) // protocol 3.0
	for k, v := range params {
		body = append(body, k...)
		body = append(body, 0)
		body = append(body, v...)
		body = append(body, 0)
	}
	body = append(body, 0)
	msg := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(msg[:4], uint32(len(msg)))
	copy(msg[4:], body)
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("write startup: %v", err)
	}
}

func TestExecutionBackendRetainsFrontendContinuationCredential(t *testing.T) {
	var token serviceauthz.FrontendConnToken
	token[0] = 3
	var digest [32]byte
	digest[0] = 4
	provider := frontendContextTestProvider{credential: serviceauthz.FrontendContinuationCredential{
		GrantDigest: digest, ConnToken: token, Protocol: serviceauthz.FrontendScopePostgreSQL,
	}}
	base, err := serviceauthz.WithFrontendConnection(context.Background(), token,
		serviceauthz.FrontendScopePostgreSQL, provider)
	if err != nil {
		t.Fatal(err)
	}
	backend := &frontendContextRecordingBackend{done: make(chan struct{})}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	serverConn, clientConn := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		server.ServeConn(&frontendContextTestConn{Conn: serverConn, context: base})
	}()
	go func() {
		_, _ = io.Copy(io.Discard, clientConn)
	}()
	writePGStartup(t, clientConn, map[string]string{"user": "tester", "database": "app"})
	<-backend.done
	_ = clientConn.Close()
	<-served
	backend.mu.Lock()
	if len(backend.contexts) != 1 {
		backend.mu.Unlock()
		t.Fatalf("backend contexts = %d, want one", len(backend.contexts))
	}
	credential, ok := serviceauthz.FrontendContinuationFromContext(backend.contexts[0])
	backend.mu.Unlock()
	if !ok || credential != provider.credential {
		t.Fatalf("backend credential = %+v, ok=%v; want %+v", credential, ok, provider.credential)
	}
}
