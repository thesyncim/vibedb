package snapshottransfer

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// responseProgress tracks how much of one fixed header plus its declared chunk
// has crossed a connection in one direction.
type responseProgress struct {
	header [responseBytes]byte
	bytes  int
}

func (p *responseProgress) add(b []byte) {
	if p.bytes < responseBytes {
		copy(p.header[p.bytes:], b)
	}
	p.bytes += len(b)
}

func (p *responseProgress) complete() bool {
	return p.bytes >= responseBytes &&
		p.bytes == responseBytes+int(binary.BigEndian.Uint32(p.header[32:36]))
}

// parkedSourceConn stops the serving goroutine at the instant its last
// response byte has been delivered and before it can release anything. That
// is the point where a real serving goroutine loses the CPU to a receiver that
// already holds the whole chunk.
type parkedSourceConn struct {
	rafttransport.PeerConnection
	sent   responseProgress
	resume <-chan struct{}
	ending func()
}

// Close is where the source ends the stream; ending observes the source's
// admission at exactly that instant.
func (c *parkedSourceConn) Close() error {
	c.ending()
	return c.PeerConnection.Close()
}

func (c *parkedSourceConn) Write(b []byte) (int, error) {
	n, err := c.PeerConnection.Write(b)
	c.sent.add(b[:n])
	if c.sent.complete() {
		<-c.resume
	}
	return n, err
}

// awaitingReceiverConn resumes the parked source only when the receiver reads
// past the complete response, which is the receiver waiting for the stream to
// end. A receiver that opens its next stream without waiting never resumes it.
type awaitingReceiverConn struct {
	rafttransport.PeerConnection
	received responseProgress
	resume   func()
	ended    func()
}

func (c *awaitingReceiverConn) Read(b []byte) (int, error) {
	awaiting := c.received.complete()
	if awaiting {
		c.resume()
	}
	n, err := c.PeerConnection.Read(b)
	c.received.add(b[:n])
	if awaiting && n == 0 && err != nil {
		c.ended()
	}
	return n, err
}

func (c *awaitingReceiverConn) SetReadDeadline(deadline time.Time) error {
	awaiting := c.received.complete()
	if awaiting {
		c.resume()
	}
	err := c.PeerConnection.SetReadDeadline(deadline)
	if awaiting && err != nil {
		c.ended()
	}
	return err
}

// barrierOpener is an in-memory snapshot transport on which the source makes
// progress past its last response byte only while the receiver waits for it.
type barrierOpener struct {
	serve          func(context.Context, rafttransport.PeerConnection) error
	source, target rafttransport.PeerIdentity
	// held describes source admission still charged to a request, or is empty
	// when there is none.
	held func() string

	mu      sync.Mutex
	resumes []func()
	served  []error
	atEnd   []string
	streams int
	ended   int
	serving sync.WaitGroup
}

func (o *barrierOpener) OpenSnapshot(ctx context.Context, _ rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	client, server := net.Pipe()
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	o.mu.Lock()
	o.streams++
	o.resumes = append(o.resumes, release)
	o.mu.Unlock()
	o.serving.Go(func() {
		err := o.serve(ctx, &parkedSourceConn{
			PeerConnection: &testPeerConn{Conn: server, identity: o.target, class: rafttransport.TrafficSnapshot},
			resume:         resume,
			ending: sync.OnceFunc(func() {
				if held := o.held(); held != "" {
					o.mu.Lock()
					o.atEnd = append(o.atEnd, held)
					o.mu.Unlock()
				}
			}),
		})
		o.mu.Lock()
		o.served = append(o.served, err)
		o.mu.Unlock()
	})
	return &awaitingReceiverConn{
		PeerConnection: &testPeerConn{Conn: client, identity: o.source, class: rafttransport.TrafficSnapshot},
		resume:         release,
		ended: sync.OnceFunc(func() {
			o.mu.Lock()
			o.ended++
			o.mu.Unlock()
		}),
	}, nil
}

// finish resumes every still-parked source stream and waits for the serving
// goroutines, so a failing run reports instead of leaking them.
func (o *barrierOpener) finish() {
	o.mu.Lock()
	resumes := o.resumes
	o.mu.Unlock()
	for _, resume := range resumes {
		resume()
	}
	o.serving.Wait()
}

// A sequential receiver must never be refused because of its own finished
// requests. With one connection slot and one chunk of inflight budget, any
// admission still charged to stream N when the receiver opens stream N+1
// refuses it, so the source has to release before it ends a stream and the
// receiver has to wait for that end.
func TestSequentialReceiveIsNeverRefusedByItsOwnFinishedStream(t *testing.T) {
	payload := bytes.Repeat([]byte("stream-completion-barrier"), 700)
	d := testDescriptor(payload)
	wantStreams := (len(payload) + MinChunkBytes - 1) / MinChunkBytes
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }

	newSource := func(t *testing.T) (*Service, *rafttransport.StaticRegistry, rafttransport.PeerIdentity, rafttransport.PeerIdentity) {
		sourceRepo := openTestRepository(t, filepath.Join(t.TempDir(), "source"))
		appendAll(t, sourceRepo, d, payload, 0)
		registry, source, target := testRegistry(t)
		service, err := NewService(ServiceOptions{Repository: sourceRepo, Registry: registry,
			Authorize: func(got Descriptor) bool { return got == d }, ReadDeadline: deadline,
			WriteDeadline: deadline, MaxConnections: 1, MaxChunkBytes: MinChunkBytes,
			MaxInflightBytes: MinChunkBytes})
		if err != nil {
			t.Fatal(err)
		}
		return service, registry, source, target
	}
	serviceHeld := func(service *Service) string {
		if stats := service.Stats(); stats.Connections != 0 || stats.InflightBytes != 0 {
			return fmt.Sprintf("service connections=%d inflight=%d", stats.Connections, stats.InflightBytes)
		}
		return ""
	}
	receive := func(t *testing.T, opener *barrierOpener) {
		t.Cleanup(opener.finish)
		targetRepo := openTestRepository(t, filepath.Join(t.TempDir(), "target"))
		receiver := Receiver{Repository: targetRepo, Opener: opener, ReadDeadline: deadline,
			WriteDeadline: deadline, Workspace: make([]byte, MinChunkBytes)}
		err := receiver.Receive(context.Background(), opener.source.Node, d)
		opener.finish()
		if err != nil {
			t.Fatalf("sequential receive after %d of %d streams: %v (source: %v)",
				opener.streams, wantStreams, err, opener.served)
		}
		if len(opener.atEnd) != 0 {
			t.Fatalf("source ended a stream while still charging its request: %v", opener.atEnd)
		}
		if opener.streams != wantStreams || opener.ended != wantStreams {
			t.Fatalf("streams=%d awaited ends=%d want=%d", opener.streams, opener.ended, wantStreams)
		}
		for _, err := range opener.served {
			if err != nil {
				t.Fatalf("source stream: %v", err)
			}
		}
		if offset, complete, err := targetRepo.Offset(d); err != nil || !complete || offset != uint64(len(payload)) {
			t.Fatalf("published offset=%d complete=%t err=%v", offset, complete, err)
		}
	}

	t.Run("service", func(t *testing.T) {
		service, _, source, target := newSource(t)
		receive(t, &barrierOpener{serve: service.Serve, source: source, target: target,
			held: func() string { return serviceHeld(service) }})
	})
	t.Run("group-registry", func(t *testing.T) {
		service, registry, source, target := newSource(t)
		router, err := NewGroupDataRegistry(GroupDataRegistryOptions{Registry: registry,
			Services:     []GroupDataService{{Group: d.Group, Service: service}},
			ReadDeadline: deadline, MaxConnections: 1, MaxInflightBytes: MinChunkBytes})
		if err != nil {
			t.Fatal(err)
		}
		receive(t, &barrierOpener{serve: router.Serve, source: source, target: target,
			held: func() string {
				if held := serviceHeld(service); held != "" {
					return held
				}
				if len(router.slots) != 0 || router.inflight.Load() != 0 {
					return fmt.Sprintf("registry connections=%d inflight=%d", len(router.slots), router.inflight.Load())
				}
				return ""
			}})
	})
}
