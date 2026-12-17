package main

import (
	"bytes"
	"context"
	"encoding/asn1"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/splitartifact"
)

func TestRF3SplitReceiptArchiveAtomicReplacement(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	inv := &rf3AdoptedGroupInventory{root: root}
	group := raftmember.GroupKey{GroupID: [16]byte{1}, ShardIncarnation: [16]byte{2}, TopologyRecoveryEpoch: 3}
	publish := func(value string, fail bool) error {
		return inv.archiveSplitReceipts(group, func(w io.Writer) error {
			if _, err := io.WriteString(w, value); err != nil {
				return err
			}
			if fail {
				return io.ErrUnexpectedEOF
			}
			return nil
		})
	}
	verify := func(want string) {
		t.Helper()
		f, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		got, err := f.ReadFile(splitReceiptName(group))
		if err != nil || string(got) != want {
			t.Fatalf("reopened archive %q err=%v", got, err)
		}
		if _, err := f.Stat(splitReceiptName(group) + ".tmp"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary archive retained %v", err)
		}
	}
	if err := publish("first", false); err != nil {
		t.Fatal(err)
	}
	verify("first")
	if err := publish("partial", true); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	verify("first")
	if err := publish("next", false); err != nil {
		t.Fatal(err)
	}
	verify("next")
}

type splitReceiptTestConn struct {
	net.Conn
	node rafttransport.NodeID
}

func (c splitReceiptTestConn) PeerIdentity() rafttransport.PeerIdentity {
	return rafttransport.PeerIdentity{Node: c.node}
}
func (splitReceiptTestConn) PeerKeyDigest() [32]byte { return [32]byte{} }
func (splitReceiptTestConn) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficSnapshot
}

type splitReceiptTestOpener string

func (o splitReceiptTestOpener) OpenSnapshot(ctx context.Context, node rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", string(o))
	if err != nil {
		return nil, err
	}
	return splitReceiptTestConn{conn, node}, nil
}

type splitReceiptTestService struct {
	payload     []byte
	interrupted bool
}

func (s splitReceiptTestService) OpenSplitArtifact(context.Context, splitartifact.Identity) (splitartifact.Artifact, error) {
	return nil, splitartifact.ErrUnauthorized
}
func (s splitReceiptTestService) WriteSplitReceipts(_ context.Context, _ splitartifact.Identity, w io.Writer) error {
	if _, err := w.Write(s.payload); err != nil {
		return err
	}
	if s.interrupted {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestRF3SplitReceiptTransferRetriesSource(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	id := splitartifact.Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: splitartifact.MaxReceiptBytes}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	child := rafttransport.NodeID{3}
	payload := bytes.Repeat([]byte{27}, 56*2048)
	done := make(chan error, 2)
	ctx := t.Context()
	for i := range 2 {
		src := splitReceiptTestService{payload: payload}
		if i == 0 {
			src.payload = bytes.Repeat([]byte{7}, len(payload))
			src.interrupted = true
		}
		service, err := splitartifact.NewService(splitartifact.ServiceOptions{Source: src, Authorize: func(peer rafttransport.PeerIdentity, got splitartifact.Identity) bool {
			return peer.Node == child && got == id
		}, ReadDeadline: deadline, WriteDeadline: deadline, MaxConnections: 1, MaxChunkBytes: splitartifact.ReceiptChunkBytes, MaxInflightBytes: splitartifact.ReceiptChunkBytes})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			go func() {
				conn, err := listener.Accept()
				if err == nil {
					err = service.Serve(ctx, splitReceiptTestConn{conn, child})
				}
				done <- err
			}()
			// Accept in order so the first connection never sees the second service.
			continue
		}
		go func() {
			if err := <-done; !errors.Is(err, io.ErrUnexpectedEOF) {
				done <- fmt.Errorf("first source: %v", err)
				return
			}
			conn, err := listener.Accept()
			if err == nil {
				err = service.Serve(ctx, splitReceiptTestConn{conn, child})
			}
			done <- err
		}()
	}
	checkpoint := rf3SplitReceiptCheckpoint{inventory: &rf3AdoptedGroupInventory{root: root}, group: raftmember.GroupKey{GroupID: [16]byte{11}},
		sources: []rafttransport.NodeID{{1}, {2}},
		stream:  splitartifact.StreamOptions{Receipts: true, Opener: splitReceiptTestOpener(listener.Addr().String()), Identity: id, ReadDeadline: deadline, WriteDeadline: deadline, ChunkBytes: splitartifact.ReceiptChunkBytes, Workspace: make([]byte, splitartifact.ReceiptChunkBytes)}}
	if err := checkpoint.pullReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, splitReceiptName(checkpoint.group)))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("reopened %d bytes, err=%v", len(got), err)
	}
}

// Includes a fresh dial and mTLS handshake, authenticated snapshot mux,
// transfer, archive replacement and both file and directory Sync. The
// source holds precomputed records, so control export is excluded.
func BenchmarkRF3SplitReceiptColdArchive(b *testing.B) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{5}, ClusterIncarnation: [16]byte{6}}
	child, source := rafttransport.NodeID{1}, rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	creds, roots, err := rf3testfixture.WriteCredentials(b.TempDir(), oid, domain, []rafttransport.NodeID{child, source})
	if err != nil {
		b.Fatal(err)
	}
	profiles := [2]*rafttransport.PeerTLS{}
	for i := range profiles {
		profiles[i], err = servicetls.LoadProfile(creds[i].Certificate, creds[i].Key, roots, oid.String(), time.Now)
		if err != nil {
			b.Fatal(err)
		}
	}
	server, err := newRF3ServiceTLS(rf3Manifest{}, profiles[1], rafttransport.TrafficSnapshot, []rafttransport.NodeID{child}, func() *rafttransport.StaticRegistry { return nil })
	if err != nil {
		b.Fatal(err)
	}
	id := splitartifact.Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: splitartifact.MaxReceiptBytes}
	payload := bytes.Repeat([]byte{27}, 56*1024)
	deadline := servicetls.FixedDeadline(5 * time.Second)
	service, err := splitartifact.NewService(splitartifact.ServiceOptions{Source: splitReceiptTestService{payload: payload}, Authorize: func(peer rafttransport.PeerIdentity, got splitartifact.Identity) bool {
		return peer.Node == child && got == id
	}, ReadDeadline: deadline, WriteDeadline: deadline, MaxConnections: 2, MaxChunkBytes: splitartifact.ReceiptChunkBytes, MaxInflightBytes: 2 * splitartifact.ReceiptChunkBytes})
	if err != nil {
		b.Fatal(err)
	}
	mux, err := newRF3SnapshotMux(nil, service)
	if err != nil {
		b.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(ctx, listener, servicetls.Limits{MaxConnections: 4, MaxHandshakes: 2, HandshakeDeadline: deadline}, func(ctx context.Context, conn rafttransport.PeerConnection) { _ = mux.Serve(ctx, conn) })
	}()
	b.Cleanup(func() { cancel(); listener.Close(); <-done })
	opener := &rf3SplitStreamOpener{tls: profiles[0], deadline: deadline, slots: make(chan struct{}, 1), snapshot: map[rafttransport.NodeID]string{source: listener.Addr().String()}, dial: func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}}
	root, err := os.OpenRoot(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer root.Close()
	c := rf3SplitReceiptCheckpoint{inventory: &rf3AdoptedGroupInventory{root: root}, group: raftmember.GroupKey{GroupID: [16]byte{11}}, sources: []rafttransport.NodeID{source},
		stream: splitartifact.StreamOptions{Receipts: true, Opener: opener, Identity: id, ReadDeadline: deadline, WriteDeadline: deadline, ChunkBytes: splitartifact.ReceiptChunkBytes, Workspace: make([]byte, splitartifact.ReceiptChunkBytes)}}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.pullReceipts(ctx); err != nil {
			b.Fatal(err)
		}
	}
	raw, err := root.ReadFile(splitReceiptName(c.group))
	if err != nil || !bytes.Equal(raw, payload) {
		b.Fatalf("archive bytes=%d err=%v", len(raw), err)
	}
}
