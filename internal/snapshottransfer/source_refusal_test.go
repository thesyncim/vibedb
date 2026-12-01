package snapshottransfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// refusalOpener serves each stream in memory and keeps the source's verdict.
type refusalOpener struct {
	serve          func(context.Context, rafttransport.PeerConnection) error
	source, target rafttransport.PeerIdentity
	wrapSource     func(rafttransport.PeerConnection) rafttransport.PeerConnection
	served         chan error
}

func (o *refusalOpener) OpenSnapshot(ctx context.Context, _ rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	client, server := net.Pipe()
	var sourceConn rafttransport.PeerConnection = &testPeerConn{Conn: server, identity: o.target, class: rafttransport.TrafficSnapshot}
	if o.wrapSource != nil {
		sourceConn = o.wrapSource(sourceConn)
	}
	go func() { o.served <- o.serve(ctx, sourceConn) }()
	return &testPeerConn{Conn: client, identity: o.source, class: rafttransport.TrafficSnapshot}, nil
}

// unendedSourceConn keeps the stream open after the source is done with it.
type unendedSourceConn struct{ rafttransport.PeerConnection }

func (unendedSourceConn) Close() error { return nil }

// chattySourceConn sends one byte past the response before ending the stream.
type chattySourceConn struct{ rafttransport.PeerConnection }

func (c chattySourceConn) Close() error {
	_, _ = c.PeerConnection.Write([]byte{0})
	return c.PeerConnection.Close()
}

// Every way a source can decline or drop a chunk stream reaches the caller of
// Receive as a class it can act on, never as a bare transport EOF.
func TestReceiveClassifiesHowASourceStreamFailed(t *testing.T) {
	payload := bytes.Repeat([]byte("classified-source-refusal"), 700)
	d := testDescriptor(payload)
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	authorized := true

	sourceRepo := openTestRepository(t, filepath.Join(t.TempDir(), "source"))
	appendAll(t, sourceRepo, d, payload, 0)
	registry, source, target := testRegistry(t)
	service, err := NewService(ServiceOptions{Repository: sourceRepo, Registry: registry,
		Authorize:    func(got Descriptor) bool { return authorized && got == d },
		ReadDeadline: deadline, WriteDeadline: deadline, MaxConnections: 1,
		MaxChunkBytes: MinChunkBytes, MaxInflightBytes: MinChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	router, err := NewGroupDataRegistry(GroupDataRegistryOptions{Registry: registry,
		Services:     []GroupDataService{{Group: d.Group, Service: service}},
		ReadDeadline: deadline, MaxConnections: 1, MaxInflightBytes: MinChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	newReceiver := func(t *testing.T, opener *refusalOpener) (*Receiver, *Repository) {
		opener.source, opener.target, opener.served = source, target, make(chan error, 16)
		targetRepo := openTestRepository(t, filepath.Join(t.TempDir(), "target"))
		return &Receiver{Repository: targetRepo, Opener: opener, ReadDeadline: deadline,
			WriteDeadline: deadline, Workspace: make([]byte, MinChunkBytes)}, targetRepo
	}
	t.Run("connection ceiling is busy and retryable", func(t *testing.T) {
		opener := &refusalOpener{serve: service.Serve}
		receiver, targetRepo := newReceiver(t, opener)
		slot := <-service.slots
		err := receiver.Receive(context.Background(), source.Node, d)
		service.slots <- slot
		if !errors.Is(err, ErrSourceBusy) || errors.Is(err, ErrSourceRefused) || errors.Is(err, io.EOF) {
			t.Fatalf("receive at the connection ceiling: %v", err)
		}
		if served := <-opener.served; !errors.Is(served, ErrBound) {
			t.Fatalf("source verdict: %v", served)
		}
		if err = receiver.Receive(context.Background(), source.Node, d); err != nil {
			t.Fatalf("retry after the ceiling cleared: %v", err)
		}
		if _, complete, err := targetRepo.Offset(d); err != nil || !complete {
			t.Fatalf("retry published complete=%t err=%v", complete, err)
		}
	})

	t.Run("inflight ceiling is busy", func(t *testing.T) {
		for name, hold := range map[string]func(int64){
			"service":        service.inflight.Store,
			"group registry": router.inflight.Store,
		} {
			opener := &refusalOpener{serve: router.Serve}
			receiver, _ := newReceiver(t, opener)
			hold(MinChunkBytes)
			err := receiver.Receive(context.Background(), source.Node, d)
			hold(0)
			if !errors.Is(err, ErrSourceBusy) {
				t.Fatalf("%s inflight ceiling: %v", name, err)
			}
			if served := <-opener.served; !errors.Is(served, ErrBound) {
				t.Fatalf("%s source verdict: %v", name, served)
			}
		}
	})

	t.Run("fence refusal is not retryable", func(t *testing.T) {
		opener := &refusalOpener{serve: router.Serve}
		receiver, _ := newReceiver(t, opener)
		authorized = false
		err := receiver.Receive(context.Background(), source.Node, d)
		served := <-opener.served
		authorized = true
		if !errors.Is(err, ErrSourceRefused) || errors.Is(err, ErrSourceBusy) || errors.Is(err, io.EOF) {
			t.Fatalf("receive of a fenced descriptor: %v", err)
		}
		if !errors.Is(served, ErrStaleFence) {
			t.Fatalf("source verdict: %v", served)
		}
	})

	t.Run("chunk size above the source limit is refused", func(t *testing.T) {
		opener := &refusalOpener{serve: service.Serve}
		receiver, _ := newReceiver(t, opener)
		wide := d
		wide.ChunkBytes = 2 * MinChunkBytes
		receiver.Workspace = make([]byte, wide.ChunkBytes)
		if err := receiver.Receive(context.Background(), source.Node, wide); !errors.Is(err, ErrSourceRefused) {
			t.Fatalf("receive of an oversized chunk descriptor: %v", err)
		}
		if served := <-opener.served; !errors.Is(served, ErrBound) {
			t.Fatalf("source verdict: %v", served)
		}
	})

	t.Run("stream dropped without a response names its phase", func(t *testing.T) {
		opener := &refusalOpener{serve: func(_ context.Context, conn rafttransport.PeerConnection) error {
			var request [requestBytes]byte
			_, err := io.ReadFull(conn, request[:])
			return errors.Join(err, conn.Close())
		}}
		receiver, _ := newReceiver(t, opener)
		// The receiver sees the drop either as the end of the stream or, on
		// an in-memory pipe, as a deadline it can no longer install.
		err := receiver.Receive(context.Background(), source.Node, d)
		if !errors.Is(err, ErrSourceStream) || !(errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe)) ||
			!strings.Contains(err.Error(), "response header at offset 0") {
			t.Fatalf("dropped stream: %v", err)
		}
		if served := <-opener.served; served != nil {
			t.Fatalf("source verdict: %v", served)
		}
	})

	t.Run("stream the source never ends is reported after its chunk is durable", func(t *testing.T) {
		var held []rafttransport.PeerConnection
		t.Cleanup(func() {
			for _, conn := range held {
				_ = conn.Close()
			}
		})
		opener := &refusalOpener{serve: service.Serve,
			wrapSource: func(conn rafttransport.PeerConnection) rafttransport.PeerConnection {
				held = append(held, conn)
				return unendedSourceConn{conn}
			}}
		receiver, targetRepo := newReceiver(t, opener)
		reads := 0
		receiver.ReadDeadline = func() time.Time {
			if reads++; reads == 1 {
				return deadline()
			}
			// The wait for the stream end starts with its deadline already past.
			return time.Now().Add(-time.Second)
		}
		err := receiver.Receive(context.Background(), source.Node, d)
		if !errors.Is(err, ErrSourceStream) || !errors.Is(err, os.ErrDeadlineExceeded) ||
			!strings.Contains(err.Error(), "stream end at offset 0") {
			t.Fatalf("unended stream: %v", err)
		}
		if served := <-opener.served; served != nil {
			t.Fatalf("source verdict: %v", served)
		}
		if offset, _, err := targetRepo.Offset(d); err != nil || offset != MinChunkBytes {
			t.Fatalf("durable offset=%d err=%v", offset, err)
		}
	})

	t.Run("bytes after the response are an invalid chunk", func(t *testing.T) {
		opener := &refusalOpener{serve: service.Serve,
			wrapSource: func(conn rafttransport.PeerConnection) rafttransport.PeerConnection {
				return chattySourceConn{conn}
			}}
		receiver, _ := newReceiver(t, opener)
		if err := receiver.Receive(context.Background(), source.Node, d); !errors.Is(err, ErrChunk) {
			t.Fatalf("trailing bytes: %v", err)
		}
		if served := <-opener.served; served != nil {
			t.Fatalf("source verdict: %v", served)
		}
	})
}
