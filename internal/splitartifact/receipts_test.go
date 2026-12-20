package splitartifact

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
)

type receiptSource struct {
	*testSource
	fail bool
}

func (s receiptSource) WriteSplitReceipts(_ context.Context, id Identity, w io.Writer) error {
	if id != s.identity {
		return ErrUnauthorized
	}
	for data := s.payload; len(data) > 0; {
		n := min(56, len(data))
		if _, err := w.Write(data[:n]); err != nil {
			return err
		}
		data = data[n:]
	}
	if s.fail {
		return ErrSource
	}
	return nil
}

func receiptOptions(t testing.TB, data []byte, fail bool) StreamOptions {
	t.Helper()
	id := Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: ReceiptStreamMarker}
	source := receiptSource{&testSource{identity: id, payload: data}, fail}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	target := rafttransport.PeerIdentity{Node: rafttransport.NodeID{22}}
	service, err := NewService(ServiceOptions{Source: source, Authorize: func(peer rafttransport.PeerIdentity, got Identity) bool { return peer == target && id == got },
		ReadDeadline: deadline, WriteDeadline: deadline, MaxConnections: 2, MaxChunkBytes: ReceiptChunkBytes, MaxInflightBytes: 2 * ReceiptChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	peer := rafttransport.PeerIdentity{Node: rafttransport.NodeID{11}}
	opener := &retryOpener{service: service, source: peer, target: target}
	return StreamOptions{Receipts: true, Opener: opener, SourceNode: peer.Node, Identity: id, ReadDeadline: deadline, WriteDeadline: deadline, ChunkBytes: ReceiptChunkBytes, Workspace: make([]byte, ReceiptChunkBytes)}
}

func TestReceiptTransfer(t *testing.T) {
	data := bytes.Repeat([]byte{27}, 56*2048)
	for _, tc := range []string{"success", "empty", "unauthorized", "dropped", "missing_terminal", "resume"} {
		t.Run(tc, func(t *testing.T) {
			payload := data
			if tc == "empty" {
				payload = nil
			}
			options := receiptOptions(t, payload, tc == "missing_terminal")
			switch tc {
			case "unauthorized":
				options.Identity.Child++
			case "dropped":
				options.Opener.(*retryOpener).failFirst = true
			case "resume":
				options.MaxReconnects = 1
			}
			s, err := OpenStream(t.Context(), options)
			if tc == "resume" {
				if err == nil {
					t.Fatal("mutable cut allowed resume")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			got, err := io.ReadAll(s)
			if tc == "success" || tc == "empty" {
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("bytes=%d err=%v", len(got), err)
				}
			} else if err == nil {
				t.Fatalf("accepted %d bytes", len(got))
			}
		})
	}
}

type receiptBenchOpener struct {
	*retryOpener
	done chan error
}

func (o receiptBenchOpener) OpenSnapshot(ctx context.Context, node rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	client, server := net.Pipe()
	go func() { o.done <- o.service.Serve(ctx, &testConnection{Conn: server, identity: o.target}) }()
	return &testConnection{Conn: client, identity: o.source}, nil
}

// Cold includes a fresh pipe, peer wrappers, cancellation registration and
// server goroutine per transfer. Only the server and chunk buffers persist.
func BenchmarkReceiptTransferColdPipe(b *testing.B) {
	data := bytes.Repeat([]byte{27}, 56*1024)
	options := receiptOptions(b, data, false)
	opener := receiptBenchOpener{options.Opener.(*retryOpener), make(chan error, 1)}
	options.Opener = opener
	b.SetBytes(int64(len(data)))
	var transfer ReceiptTransfer
	b.ReportAllocs()
	for b.Loop() {
		err := transfer.Copy(b.Context(), options, io.Discard)
		if serviceErr := <-opener.done; serviceErr != nil {
			b.Fatal(serviceErr)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

type reusedPeer struct{ *testConnection }

func (reusedPeer) Close() error { return nil }
func (c *reusedPeer) OpenSnapshot(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	return c, nil
}

// ReusedTCP isolates the protocol on an established loopback socket. It
// excludes authentication, dialing, connection teardown, context cancellation
// hooks and file publication. Both ends still set deadlines and verify frames.
func BenchmarkReceiptTransferReusedTCP(b *testing.B) {
	data := bytes.Repeat([]byte{27}, 56*1024)
	benchmarkReceiptTCP(b, receiptOptions(b, data, false), int64(len(data)))
}

func benchmarkReceiptTCP(b *testing.B, options StreamOptions, size int64) {
	opener := options.Opener.(*retryOpener)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		b.Fatal(err)
	}
	defer server.Close()
	options.Opener = &reusedPeer{&testConnection{Conn: client, identity: opener.source}}
	peer := &reusedPeer{&testConnection{Conn: server, identity: opener.target}}
	done := make(chan error)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			err := opener.service.Serve(context.Background(), peer)
			select {
			case done <- err:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	var transfer ReceiptTransfer
	// Prime both service slots, including their lazily allocated chunks.
	for range 2 {
		if err := transfer.Copy(context.Background(), options, io.Discard); err != nil {
			b.Fatal(err)
		}
		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(size)

	b.ReportAllocs()
	for b.Loop() {
		if err := transfer.Copy(context.Background(), options, io.Discard); err != nil {
			b.Fatal(err)
		}
		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
}

// ColdTCP includes dial, accept, both socket lifetimes and a fresh server
// goroutine. Peer credentials are supplied by the test wrapper without TLS.
func BenchmarkReceiptTransferColdTCP(b *testing.B) {
	data := bytes.Repeat([]byte{27}, 56*1024)
	options := receiptOptions(b, data, false)
	opener := options.Opener.(*retryOpener)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer listener.Close()
	mux, err := shardcontrol.NewForTraffic(rafttransport.TrafficSnapshot, shardcontrol.Route{Discriminator: RequestDiscriminator(), Handler: opener.service})
	if err != nil {
		b.Fatal(err)
	}
	address := listener.Addr().String()
	done := make(chan error, 1)
	ctx := b.Context()
	b.SetBytes(int64(len(data)))
	var transfer ReceiptTransfer
	b.ReportAllocs()
	for b.Loop() {
		client, err := net.Dial("tcp", address)
		if err != nil {
			b.Fatal(err)
		}
		server, err := listener.Accept()
		if err != nil {
			client.Close()
			b.Fatal(err)
		}
		go func() { done <- mux.Serve(ctx, &testConnection{Conn: server, identity: opener.target}) }()
		options.Opener = &reusedPeer{&testConnection{Conn: client, identity: opener.source}}
		err = transfer.Copy(ctx, options, io.Discard)
		client.Close()
		if err != nil {
			b.Fatal(err)
		}
		if err := <-done; err != nil {
			b.Fatal(err)
		}
	}
}

func TestReceiptTransferDispatchedCancellation(t *testing.T) {
	options := receiptOptions(t, nil, false)
	opener := options.Opener.(*retryOpener)
	mux, err := shardcontrol.NewForTraffic(rafttransport.TrafficSnapshot, shardcontrol.Route{Discriminator: RequestDiscriminator(), Handler: opener.service})
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- mux.Serve(ctx, &testConnection{Conn: server, identity: opener.target}) }()
	// Reading one byte beyond the discriminator proves the handler reached
	// its request read. No more bytes arrive until cancellation closes it.
	var partial [9]byte
	copy(partial[:], requestMagic[:])
	if _, err := client.Write(partial[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("incomplete request admitted")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the blocked request")
	}
}

// Generate a fixed-size batch repeatedly so the test itself cannot hide
// an archive-sized allocation in either endpoint.
type largeReceiptSource struct{ receiptSource }

const largeReceiptBytes = 56 * 1024 * 2400

func (s largeReceiptSource) WriteSplitReceipts(_ context.Context, id Identity, w io.Writer) error {
	if id != s.identity {
		return ErrUnauthorized
	}
	for i := 0; i < largeReceiptBytes; i += len(s.payload) {
		if _, err := w.Write(s.payload); err != nil {
			return err
		}
	}
	return nil
}

func largeReceiptStream(t testing.TB) StreamOptions {
	opts := receiptOptions(t, make([]byte, 56*1024), false)
	opener := opts.Opener.(*retryOpener)
	opener.service.source = largeReceiptSource{opener.service.source.(receiptSource)}
	return opts
}

func TestLargeReceiptStream(t *testing.T) {
	opts := largeReceiptStream(t)
	s, err := OpenStream(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, err := s.WriteTo(io.Discard); err != nil || n != largeReceiptBytes {
		t.Fatalf("copied %d: %v", n, err)
	}
}

func TestReceiptOffsetBound(t *testing.T) {
	w := receiptWriter{offset: maxReceiptOffset - 2, buf: make([]byte, 0, 8)}
	if _, err := w.Write([]byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	if n, err := w.Write([]byte{3}); err != ErrBound || n != 0 {
		t.Fatalf("overflow: %d %v", n, err)
	}
}

func BenchmarkLargeReceiptStream(b *testing.B) {
	benchmarkReceiptTCP(b, largeReceiptStream(b), largeReceiptBytes)
}
