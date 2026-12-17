package splitartifact

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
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
	id := Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: MaxReceiptBytes}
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

func BenchmarkReceiptTransfer(b *testing.B) {
	data := bytes.Repeat([]byte{27}, 56*1024)
	options := receiptOptions(b, data, false)
	opener := receiptBenchOpener{options.Opener.(*retryOpener), make(chan error, 1)}
	options.Opener = opener
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		s, err := OpenStream(b.Context(), options)
		if err != nil {
			b.Fatal(err)
		}
		n, err := io.Copy(io.Discard, s)
		s.Close()
		if serviceErr := <-opener.done; serviceErr != nil {
			b.Fatal(serviceErr)
		}
		if err != nil || n != int64(len(data)) {
			b.Fatalf("bytes=%d err=%v", n, err)
		}
	}
}
