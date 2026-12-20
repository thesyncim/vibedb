package main

import (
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
