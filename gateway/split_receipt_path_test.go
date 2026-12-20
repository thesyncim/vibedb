package gateway

import (
	"encoding/binary"
	"path/filepath"
	"testing"
)

func splitReceiptPathFixture(t testing.TB, depth byte) (ReplicatedRoute, replicatedCatalogShard) {
	cfg, endpoints, d := testReplicatedCatalogInput(t)
	old := ReplicatedRoute{Group: d.Group, Command: d.Command, RangeIdentity: d.RangeIdentity, LineageDigest: d.LineageDigest, ForwardingRuleDigest: d.ForwardingRuleDigest}
	for i := byte(1); i <= depth; i++ {
		link := testReplicatedSplitOrigin(cfg, d)
		link.RootGroup, link.ParentGroup = old.Group, d.Group
		link.CutoverDigest[0], link.Operation[0] = i, i+1
		link.InheritReceipts(d)
		d.Group.GroupID[0]++
		d.SplitOrigin = &link
		d.RangeIdentity, d.LineageDigest, d.ForwardingRuleDigest = link.ChildAuthority(d.RangeIdentity, d.LineageDigest, d.ForwardingRuleDigest)
		if !validReplicatedSplitOrigin(&link, d) {
			t.Fatalf("invalid link %d", i)
		}
	}
	snapshot, err := NewSnapshotWithReplicatedMetadata(cfg, endpoints, 12, nil, nil, []ReplicatedShardDescriptor{d})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "nested.json")
	if err = SaveSnapshot(path, snapshot); err != nil {
		t.Fatal(err)
	}
	reopened, err := LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if !sameReplicatedSplitOrigin(d.SplitOrigin, reopened.replicatedShards[0].splitOrigin) {
		t.Fatal("lost proof after reopening")
	}
	return old, reopened.replicatedShards[0]
}

func TestSplitReceiptPath(t *testing.T) {
	old, leaf := splitReceiptPathFixture(t, 8)
	o := leaf.splitOrigin
	hints, ok := o.receiptAuthority(old, &leaf)
	if !ok || len(hints) != 7*receiptHopBytes {
		t.Fatal("missing route proof")
	}
	for _, idx := range []int{0, 32, 64, 96, receiptHopBytes + 32, 6*receiptHopBytes + 64} {
		o.receipts.raw[idx] ^= 1
		if _, ok := o.receiptAuthority(old, &leaf); ok {
			t.Fatalf("tamper at %d", idx)
		}
		o.receipts.raw[idx] ^= 1
	}
	for _, change := range []func(*ReplicatedRoute){
		func(r *ReplicatedRoute) { r.Group.TopologyRecoveryEpoch++ },
		func(r *ReplicatedRoute) { r.Group.ShardIncarnation[0]++ },
		func(r *ReplicatedRoute) { r.Command.RelationManifestDigest[0]++ },
		func(r *ReplicatedRoute) { r.RangeIdentity[0]++ },
		func(r *ReplicatedRoute) { r.LineageDigest[0]++ },
		func(r *ReplicatedRoute) { r.ForwardingRuleDigest[0]++ },
	} {
		r := old
		change(&r)
		if _, ok := o.receiptAuthority(r, &leaf); ok {
			t.Fatal("foreign authority")
		}
	}
	p := persistReplicatedSplitOrigin(o)
	p.Receipts = p.Receipts[:len(p.Receipts)-1]
	if openReplicatedSplitOrigin(p).receipts.valid() {
		t.Fatal("truncated path")
	}
	var s Snapshot
	s.replicatedReplicas = []ReplicatedEndpoint{{Node: [16]byte(hints[receiptVoterOffset:]), NodeIncarnation: 0}}
	if s.visitReceiptHolders(hints, func(ReplicatedEndpoint) bool { return true }) {
		t.Fatal("replaced voter incarnation")
	}
}

func BenchmarkSplitReceiptPath(b *testing.B) {
	for _, depth := range []byte{1, 4, 8} {
		b.Run(string('0'+depth), func(b *testing.B) {
			old, leaf := splitReceiptPathFixture(b, depth)
			b.ReportAllocs()
			for b.Loop() {
				if _, ok := leaf.splitOrigin.receiptAuthority(old, &leaf); !ok {
					b.Fatal("no receipt path")
				}
			}
			b.ReportMetric(float64(len(leaf.splitOrigin.receipts.bytes())), "path-B")
		})
	}
}

// Only an intermediate child had the surviving voter. The final leaf
// certifies the path but no longer runs on that node.
func intermediateReceiptHolder(t testing.TB) (ReplicatedRoute, replicatedCatalogShard, *Snapshot) {
	t.Helper()
	old, leaf := splitReceiptPathFixture(t, 8)
	s := new(Snapshot)
	peer := ReplicatedEndpoint{Node: [16]byte{0xfa, 0xab}, NodeIncarnation: 17}
	s.replicatedReplicas = []ReplicatedEndpoint{peer}
	at := 4*receiptHopBytes + receiptVoterOffset
	link := leaf.splitOrigin.receipts.raw[at:]
	copy(link[:16], peer.Node[:])
	binary.LittleEndian.PutUint64(link[16:], peer.NodeIncarnation)
	return old, leaf, s
}

func TestIntermediateReceiptHolder(t *testing.T) {
	old, leaf, s := intermediateReceiptHolder(t)
	path, ok := leaf.splitOrigin.receiptAuthority(old, &leaf)
	if !ok {
		t.Fatal("missing proof")
	}
	calls := 0
	visit := func(peer ReplicatedEndpoint) bool {
		calls++
		return peer == s.replicatedReplicas[0]
	}
	if !s.visitReceiptHolders(path, visit) || calls != 1 {
		t.Fatal("missed intermediate voter")
	}
	if s.visitReceiptHolders(path[5*receiptHopBytes:], visit) || calls != 1 {
		t.Fatal("searched before certified suffix")
	}
	s.replicatedReplicas[0].NodeIncarnation++
	if s.visitReceiptHolders(path, visit) || calls != 1 {
		t.Fatal("used replacement incarnation")
	}
}

func BenchmarkIntermediateReceiptHolder(b *testing.B) {
	old, leaf, s := intermediateReceiptHolder(b)
	b.ReportAllocs()
	for b.Loop() {
		path, ok := leaf.splitOrigin.receiptAuthority(old, &leaf)
		if !ok || !s.visitReceiptHolders(path, func(ReplicatedEndpoint) bool { return true }) {
			b.Fatal("missing holder")
		}
	}
}

func TestSplitReceiptArchives(t *testing.T) {
	old, leaf := splitReceiptPathFixture(t, 8)
	cfg, endpoints, d := testReplicatedCatalogInput(t)
	d.Group = leaf.group
	d.SplitOrigin = leaf.splitOrigin
	d.RangeIdentity, d.LineageDigest, d.ForwardingRuleDigest = leaf.rangeIdentity, leaf.lineageDigest, leaf.forwardingDigest
	s, err := NewSnapshotWithReplicatedMetadata(cfg, endpoints, 15, nil, nil, []ReplicatedShardDescriptor{d})
	if err != nil {
		t.Fatal(err)
	}
	route, ok := s.ResolveReplicatedRoute(d.Distribution, d.Shard, nil)
	if !ok {
		t.Fatal("missing route")
	}
	archives := s.SplitReceiptArchives(route)
	if len(archives) != 8 || archives[0].Parent != leaf.splitOrigin.ParentGroup || archives[1].Digest != SplitReceiptArchiveDigest(old.Group, old.Command.RelationManifestDigest) {
		t.Fatalf("lost ancestry: %v", archives)
	}
	route.AllocationGeneration++
	if s.SplitReceiptArchives(route) != nil {
		t.Fatal("foreign allocation")
	}
	route.AllocationGeneration--
	s.replicatedShards[0].command.ProtectionEpoch++
	route.Command.ProtectionEpoch++
	if s.SplitReceiptArchives(route) != nil {
		t.Fatal("inherited across security fence")
	}
}

func BenchmarkReceiptHolderRotation(b *testing.B) {
	_, leaf := splitReceiptPathFixture(b, 32)
	path := leaf.splitOrigin.receipts.raw
	// One rotating voter alternates between two placements. Most old
	// holders have left the directory.
	for i := 0; i < len(path)/receiptHopBytes; i++ {
		path[i*receiptHopBytes+receiptVoterOffset] = byte(i%2 + 1)
	}
	s := Snapshot{replicatedReplicas: make([]ReplicatedEndpoint, 2048)}
	b.ReportAllocs()
	for b.Loop() {
		if s.visitReceiptHolders(path, func(ReplicatedEndpoint) bool { return false }) {
			b.Fatal("unexpected proof")
		}
	}
}

func TestReceiptHolderRotation(t *testing.T) {
	var path [5 * receiptHopBytes]byte
	var s Snapshot
	for i, inc := range []uint64{1, 2, 1, 2, 3} {
		hint := path[i*receiptHopBytes+receiptVoterOffset:]
		hint[0] = 42
		binary.LittleEndian.PutUint64(hint[16:], inc)
	}
	for _, inc := range []uint64{2, 3} {
		s.replicatedReplicas = append(s.replicatedReplicas, ReplicatedEndpoint{Node: [16]byte{42}, NodeIncarnation: inc})
	}
	calls := 0
	ok := s.visitReceiptHolders(path[:], func(peer ReplicatedEndpoint) bool {
		calls++
		return peer.NodeIncarnation == 3
	})
	if !ok || calls != 2 {
		t.Fatalf("found=%v, probes=%d", ok, calls)
	}
}
