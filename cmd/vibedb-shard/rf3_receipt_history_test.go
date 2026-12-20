package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

type testReceiptHistorySource struct {
	splitReceiptTestService
	base    splitartifact.Identity
	history splitcontroller.ReceiptHistory
}

func (s testReceiptHistorySource) WriteSplitReceipts(ctx context.Context, id splitartifact.Identity, w io.Writer) error {
	return s.history(ctx, s.base, id, w)
}

func receiptHistoryDisk(t testing.TB, path string) *rf3AdoptedGroupInventory {
	t.Helper()
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	inv := &rf3AdoptedGroupInventory{root: root}
	t.Cleanup(func() {
		if inv.root != nil {
			_ = inv.Close()
		}
	})
	return inv
}

func TestRF3SplitReceiptHistoryRetiresTwoSources(t *testing.T) {
	q, record := testArchiveProof()
	group := raftmember.GroupKey{TopologyRecoveryEpoch: 1, GroupID: [16]byte{7}, ShardIncarnation: [16]byte{8}}
	a := gateway.SplitReceiptArchive{Parent: group, Digest: gateway.SplitReceiptArchiveDigest(group, q.Manifest)}
	source := receiptHistoryDisk(t, t.TempDir())
	if err := source.archiveSplitReceipts(group, func(w io.Writer) error { _, err := w.Write(record[:]); return err }); err != nil {
		t.Fatal(err)
	}
	base := splitartifact.Identity{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, Child: 1, ArtifactDigest: [32]byte{3}, ArtifactBytes: splitartifact.ReceiptStreamMarker}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	for hop := range 2 {
		base.Operation[0]++
		history := source.receiptHistory([]gateway.SplitReceiptArchive{a})
		if err := history(t.Context(), base, ancestorIdentity(base, [32]byte{9}), io.Discard); !errors.Is(err, splitartifact.ErrUnauthorized) {
			t.Fatal("unbound selector", err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		child := rafttransport.NodeID{4}
		service, err := splitartifact.NewService(splitartifact.ServiceOptions{Source: testReceiptHistorySource{base: base, history: history}, Authorize: func(peer rafttransport.PeerIdentity, id splitartifact.Identity) bool {
			return peer.Node == child && id == ancestorIdentity(base, a.Digest)
		}, ReadDeadline: deadline, WriteDeadline: deadline, MaxConnections: 1, MaxChunkBytes: splitartifact.ReceiptChunkBytes, MaxInflightBytes: splitartifact.ReceiptChunkBytes})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			c, err := listener.Accept()
			if err == nil {
				err = service.Serve(t.Context(), splitReceiptTestConn{c, child})
			}
			done <- err
		}()
		dir := t.TempDir()
		dst := receiptHistoryDisk(t, dir)
		checkpoint := rf3SplitReceiptCheckpoint{inventory: dst, ancestors: []gateway.SplitReceiptArchive{a}, sources: []rafttransport.NodeID{{2}}, stream: splitartifact.StreamOptions{Receipts: true, Opener: splitReceiptTestOpener(listener.Addr().String()), Identity: base, ReadDeadline: deadline, WriteDeadline: deadline, ChunkBytes: splitartifact.ReceiptChunkBytes, Workspace: make([]byte, splitartifact.ReceiptChunkBytes)}}
		if err := checkpoint.inheritReceipts(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		listener.Close()
		if err := errors.Join(source.Close(), dst.Close()); err != nil {
			t.Fatal(err)
		}
		source = receiptHistoryDisk(t, dir)
		checkpoint.inventory = source
		checkpoint.sources = nil
		if err := checkpoint.inheritReceipts(t.Context()); err != nil {
			t.Fatal("resume", err)
		}
		var got replicatedstate.SplitReceiptProof
		if n, ok := source.lookupReceipt(group, q, &got); !ok || n != 17 || got != record {
			t.Fatalf("hop %d receipt lost", hop)
		}
		bad := q
		bad.Manifest[1]++
		if _, ok := source.lookupReceipt(group, bad, &got); ok {
			t.Fatal("wrong manifest")
		}
		a.Parent = raftmember.GroupKey{}
	}
}

func TestRF3SplitReceiptLocalInheritance(t *testing.T) {
	inv := receiptHistoryDisk(t, t.TempDir())
	q, record := testArchiveProof()
	group := raftmember.GroupKey{GroupID: [16]byte{1}}
	a := gateway.SplitReceiptArchive{Parent: group, Digest: gateway.SplitReceiptArchiveDigest(group, q.Manifest)}
	c := rf3SplitReceiptCheckpoint{inventory: inv, ancestors: []gateway.SplitReceiptArchive{a}}
	if err := c.inheritReceipts(t.Context()); !errors.Is(err, splitartifact.ErrSource) {
		t.Fatal("accepted missing archive", err)
	}
	if err := inv.root.WriteFile(splitReceiptName(group), record[:], 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.inheritReceipts(t.Context()); err != nil {
		t.Fatal(err)
	}
	x, err := inv.root.Stat(splitReceiptName(group))
	if err != nil {
		t.Fatal(err)
	}
	y, err := inv.root.Stat(inheritedReceiptName(a.Digest))
	if err != nil || !os.SameFile(x, y) {
		t.Fatal("duplicated archive", err)
	}
}

func BenchmarkRF3InheritedReceiptLookup(b *testing.B) {
	inv := receiptHistoryDisk(b, b.TempDir())
	q, record := testArchiveProof()
	g := raftmember.GroupKey{GroupID: [16]byte{1}}
	if err := inv.root.WriteFile(inheritedReceiptName(gateway.SplitReceiptArchiveDigest(g, q.Manifest)), record[:], 0600); err != nil {
		b.Fatal(err)
	}
	var dst replicatedstate.SplitReceiptProof
	if _, ok := inv.lookupReceipt(g, q, &dst); !ok {
		b.Fatal("no proof")
	}
	b.ReportAllocs()
	for b.Loop() {
		if n, ok := inv.lookupReceipt(g, q, &dst); !ok || n != 17 {
			b.Fatal("lost proof")
		}
	}
}

func BenchmarkRF3AncestorExport(b *testing.B) {
	inv := receiptHistoryDisk(b, b.TempDir())
	a := gateway.SplitReceiptArchive{Digest: [32]byte{1}}
	payload := orderedTestReceipts(1024)
	if err := inv.root.WriteFile(inheritedReceiptName(a.Digest), payload, 0600); err != nil {
		b.Fatal(err)
	}
	history := inv.receiptHistory([]gateway.SplitReceiptArchive{a})
	base := splitartifact.Identity{ArtifactDigest: [32]byte{3}}
	id := ancestorIdentity(base, a.Digest)
	if err := history(b.Context(), base, id, io.Discard); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := history(b.Context(), base, id, io.Discard); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRF3ReceiptFallbackAfterReplacement(t *testing.T) {
	inv := receiptHistoryDisk(t, t.TempDir())
	q, record := testArchiveProof()
	g := raftmember.GroupKey{GroupID: [16]byte{19}}
	digest := gateway.SplitReceiptArchiveDigest(g, q.Manifest)
	if err := inv.root.WriteFile(inheritedReceiptName(digest), record[:], 0600); err != nil {
		t.Fatal(err)
	}
	different := record
	different[24] ^= 1
	for _, raw := range [][]byte{record[:17], different[:], orderedTestReceipts(1), nil} {
		if err := inv.archiveSplitReceipts(g, func(w io.Writer) error { _, err := w.Write(raw); return err }); err != nil {
			if len(raw) != 17 || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal(err)
			}
			// Simulate a torn file found after restart.
			if err := inv.root.WriteFile(splitReceiptName(g), raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
		var dst replicatedstate.SplitReceiptProof
		for range 2 {
			if n, ok := inv.lookupReceipt(g, q, &dst); !ok || n != 17 || dst != record {
				t.Fatalf("direct size %d hid inherited proof", len(raw))
			}
			bad := q
			bad.Command[1]++
			if _, ok := inv.lookupReceipt(g, bad, &dst); ok {
				t.Fatal("accepted different command")
			}
		}
	}
}

// Stall the first chunk while the direct archive is replaced. Reads
// beyond the first buffer must still come from the old file.
type blockedArchiveSink struct {
	entered, resume chan struct{}
	data            []byte
}

func (s *blockedArchiveSink) Write(p []byte) (int, error) {
	if len(s.data) == 0 {
		close(s.entered)
		<-s.resume
	}
	s.data = append(s.data, p...)
	return len(p), nil
}

func TestRF3ArchiveExportPinsOnlyItsGeneration(t *testing.T) {
	inv := receiptHistoryDisk(t, t.TempDir())
	a := gateway.SplitReceiptArchive{Parent: raftmember.GroupKey{GroupID: [16]byte{3}}, Digest: [32]byte{9}}
	write := func(data []byte) error {
		return inv.archiveSplitReceipts(a.Parent, func(w io.Writer) error { _, err := w.Write(data); return err })
	}
	old := orderedTestReceipts(4096)
	if err := write(old); err != nil {
		t.Fatal(err)
	}
	export := inv.receiptHistory([]gateway.SplitReceiptArchive{a})
	base := splitartifact.Identity{ArtifactDigest: [32]byte{3}}
	id := ancestorIdentity(base, a.Digest)
	sink := &blockedArchiveSink{entered: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- export(t.Context(), base, id, sink) }()
	select {
	case <-sink.entered:
	case err := <-done:
		t.Fatalf("early return: %v", err)
	case <-time.After(5 * time.Second):
		close(sink.resume)
		t.Fatal("export did not start")
	}
	prior := inv.reader(a.Parent).f
	next := orderedTestReceipts(4)
	replaced := make(chan error, 1)
	go func() { replaced <- write(next) }()
	select {
	case err := <-replaced:
		if err != nil {
			close(sink.resume)
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(sink.resume)
		t.Fatal("blocked receiver stalled archive publication")
	}
	var out bytes.Buffer
	err := export(t.Context(), base, id, &out)
	close(sink.resume)
	if first := <-done; first != nil || err != nil || !bytes.Equal(sink.data, old) || !bytes.Equal(out.Bytes(), next) {
		t.Fatalf("mixed generations: %v %v", first, err)
	}
	if _, err := prior.Stat(); err == nil {
		t.Fatal("old generation still open")
	}
}
