package main

import (
	"bytes"
	"context"
	"encoding/asn1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/splitartifact"
)

func orderedTestReceipts(n int) []byte {
	p := make([]byte, n*56)
	for i := range n {
		binary.BigEndian.PutUint64(p[i*56:], uint64(i+1))
		p[i*56+24] = 1
	}
	return p
}

func TestRF3SplitReceiptArchiveAtomicReplacement(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	inv := &rf3AdoptedGroupInventory{root: root}
	group := raftmember.GroupKey{GroupID: [16]byte{1}, ShardIncarnation: [16]byte{2}, TopologyRecoveryEpoch: 3}
	publish := func(value []byte, fail bool) error {
		return inv.archiveSplitReceipts(group, func(w io.Writer) error {
			if _, err := w.Write(value); err != nil {
				return err
			}
			if fail {
				return io.ErrUnexpectedEOF
			}
			return nil
		})
	}
	verify := func(want []byte) {
		t.Helper()
		f, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		got, err := f.ReadFile(splitReceiptName(group))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopened archive %q err=%v", got, err)
		}
		if _, err := f.Stat(receiptStageName); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary archive retained %v", err)
		}
	}
	if err := publish(orderedTestReceipts(1), false); err != nil {
		t.Fatal(err)
	}
	verify(orderedTestReceipts(1))
	if err := publish(orderedTestReceipts(2)[:55], true); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	verify(orderedTestReceipts(1))
	for _, bad := range [][]byte{
		orderedTestReceipts(2)[:57],
		append(orderedTestReceipts(1), orderedTestReceipts(1)...),
		append(orderedTestReceipts(2), orderedTestReceipts(1)...),
		make([]byte, 56),
	} {
		if err := publish(bad, false); err == nil {
			t.Fatal("published malformed archive")
		}
		verify(orderedTestReceipts(1))
	}
	if err := publish(orderedTestReceipts(2), false); err != nil {
		t.Fatal(err)
	}
	verify(orderedTestReceipts(2))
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

type receiptBenchmarkGeneration struct {
	mu    sync.Mutex
	value uint64
}

type splitReceiptTestService struct {
	generation  *receiptBenchmarkGeneration
	batches     int
	payload     []byte
	interrupted bool
}

func (s splitReceiptTestService) OpenSplitArtifact(context.Context, splitartifact.Identity) (splitartifact.Artifact, error) {
	return nil, splitartifact.ErrUnauthorized
}
func (s splitReceiptTestService) WriteSplitReceipts(_ context.Context, _ splitartifact.Identity, w io.Writer) error {
	// Force real archive replacement on every cold transfer, including
	// benchmarks that would otherwise send identical synthetic rows.
	if s.generation != nil {
		s.generation.mu.Lock()
		defer s.generation.mu.Unlock()
		s.generation.value++
		binary.LittleEndian.PutUint64(s.payload[16:], s.generation.value)
	}
	for batch := range max(1, s.batches) {
		if s.batches > 1 {
			for i := range len(s.payload) / 56 {
				binary.BigEndian.PutUint64(s.payload[i*56:], uint64(batch*(len(s.payload)/56)+i+1))
			}
		}
		if _, err := w.Write(s.payload); err != nil {
			return err
		}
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
	id := splitartifact.Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: splitartifact.ReceiptStreamMarker}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	child := rafttransport.NodeID{3}
	payload := orderedTestReceipts(2048)
	done := make(chan error, 2)
	ctx := t.Context()
	for i := range 2 {
		src := splitReceiptTestService{payload: payload}
		if i == 0 {
			src.payload = orderedTestReceipts(2048)
			src.payload[24] = 2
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
	benchmarkReceiptArchive(b, 1)
}

// The generator reuses one 56 KiB batch. Include record numbering and
// verify the published file without loading it into memory.
func BenchmarkRF3LargeReceiptArchive(b *testing.B) {
	benchmarkReceiptArchive(b, 2400)
}

func benchmarkReceiptArchive(b *testing.B, batches int) {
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
	id := splitartifact.Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: splitartifact.ReceiptStreamMarker}
	payload := orderedTestReceipts(1024)
	var generation receiptBenchmarkGeneration
	deadline := servicetls.FixedDeadline(5 * time.Second)
	service, err := splitartifact.NewService(splitartifact.ServiceOptions{Source: splitReceiptTestService{payload: payload, batches: batches, generation: &generation}, Authorize: func(peer rafttransport.PeerIdentity, got splitartifact.Identity) bool {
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
	b.SetBytes(int64(len(payload) * batches))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.pullReceipts(ctx); err != nil {
			b.Fatal(err)
		}
	}
	f, size := c.inventory.openSplitReceipts(c.group)
	if f == nil {
		b.Fatal("missing archive")
	}
	defer f.Close()
	if size != int64(len(payload)*batches) {
		b.Fatalf("archive bytes=%d", size)
	}
	last := make([]byte, len(payload))
	if _, err := f.ReadAt(last, size-int64(len(last))); err != nil {
		b.Fatal(err)
	}
	want := orderedTestReceipts(1024)
	generation.mu.Lock()
	binary.LittleEndian.PutUint64(want[16:], generation.value)
	generation.mu.Unlock()
	for i := range 1024 {
		binary.BigEndian.PutUint64(want[i*56:], uint64((batches-1)*1024+i+1))
	}
	if !bytes.Equal(last, want) {
		b.Fatal("wrong last batch")
	}
}

func BenchmarkRF3ArchiveRewrite(b *testing.B) {
	for _, name := range []string{"same", "first", "last"} {
		b.Run(name, func(b *testing.B) {
			inv := receiptHistoryDisk(b, b.TempDir())
			g := raftmember.GroupKey{GroupID: [16]byte{1}}
			p := orderedTestReceipts(16384)
			write := func(w io.Writer) error { _, err := w.Write(p); return err }
			if err := inv.archiveSplitReceipts(g, write); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(p)))
			for b.Loop() {
				switch name {
				case "first":
					p[25] ^= 1
				case "last":
					p[len(p)-1] ^= 1
				}
				if err := inv.archiveSplitReceipts(g, write); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRF3ArchiveStageRestart(t *testing.T) {
	inv := testRF3AdoptedInventory(t)
	manifest := inv.manifest
	group := raftmember.GroupKey{GroupID: [16]byte{9}}
	name := splitReceiptName(group)
	committed := orderedTestReceipts(8)
	if err := inv.root.WriteFile(name, committed, 0600); err != nil {
		t.Fatal(err)
	}
	if err := inv.root.WriteFile(receiptStageName, orderedTestReceipts(8192), 0600); err != nil {
		t.Fatal(err)
	}
	if other, err := openRF3AdoptedGroupInventory(manifest); err == nil {
		other.Close()
		t.Fatal("second owner")
	}
	if _, err := inv.root.Stat(receiptStageName); err != nil {
		t.Fatal("second opener removed active stage", err)
	}
	if err := inv.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openRF3AdoptedGroupInventory(manifest)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.root.Stat(receiptStageName); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan stage", err)
	}
	if data, err := reopened.root.ReadFile(name); err != nil || !bytes.Equal(data, committed) {
		t.Fatal("lost published file", err)
	}
}

func TestRF3ArchiveRewritePreservesLinks(t *testing.T) {
	inv := testRF3AdoptedInventory(t)
	g := raftmember.GroupKey{GroupID: [16]byte{7}}
	name := splitReceiptName(g)
	alias := inheritedReceiptName([32]byte{8})
	publish := func(data []byte) {
		t.Helper()
		err := inv.archiveSplitReceipts(g, func(w io.Writer) error {
			for len(data) > 0 {
				n := min(4093, len(data))
				if _, err := w.Write(data[:n]); err != nil {
					return err
				}
				data = data[n:]
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(path string, want []byte) os.FileInfo {
		t.Helper()
		got, err := inv.root.ReadFile(path)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: got %d want %d err=%v", path, len(got), len(want), err)
		}
		st, err := inv.root.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	initial := orderedTestReceipts(8192)
	publish(initial)
	if err := inv.root.Link(name, alias); err != nil {
		t.Fatal(err)
	}
	original := check(alias, initial)
	publish(initial)
	if !os.SameFile(original, check(name, initial)) {
		t.Fatal("identical retry replaced linked archive")
	}
	changed := bytes.Clone(initial)
	changed[len(changed)-1] ^= 1
	err := inv.archiveSplitReceipts(g, func(w io.Writer) error {
		if _, err := w.Write(changed); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if _, err := inv.root.Stat(receiptStageName); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stage retained", err)
	}
	check(name, initial)
	for _, next := range [][]byte{changed, changed[:56*4000], initial, nil, nil, initial} {
		publish(next)
		check(name, next)
		check(alias, initial)
	}
}
