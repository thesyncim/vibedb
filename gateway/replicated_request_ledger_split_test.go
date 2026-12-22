package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func splitLedgerFixture(t testing.TB) (*Snapshot, RequestLedgerSplit) {
	t.Helper()
	cfg, endpoints, d := testReplicatedCatalogInput(t)
	parent, _ := cfg.Manifests[0].ShardInfo(0)
	left := parent
	left.ID = "80-c0"
	left.AllocationGeneration = 2
	left.Range = distribution.KeyRange{Start: point(0x80), End: distribution.KeyspaceEnd{Point: point(0xc0)}}
	right := parent
	right.ID = "c0-"
	right.AllocationGeneration = 3
	right.Range = distribution.KeyRange{Start: point(0xc0), End: distribution.KeyspaceEnd{Max: true}}
	m, err := distribution.NewManifest(d.Distribution, cfg.Manifests[0].Version(), []distribution.Shard{parent, left, right})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Manifests[0] = m
	ds := []ReplicatedShardDescriptor{d, d, d}
	for i, s := range []distribution.Shard{left, right} {
		v := &ds[i+1]
		v.Shard = s.ID
		v.AllocationGeneration = s.AllocationGeneration
		v.Group.GroupID[0] += byte(i + 1)
		v.Group.ShardIncarnation[0] += byte(i + 1)
		v.RangeIdentity[0] += byte(i + 1)
		v.RequestLedgerRanges = nil
	}
	base, err := NewSnapshotWithReplicatedMetadata(cfg, endpoints, 5, nil, nil, ds)
	if err != nil {
		t.Fatal(err)
	}
	base, err = initialCatalogState(base)
	if err != nil {
		t.Fatal(err)
	}
	var l, r [ServingReplicaCount]ReplicatedEndpoint
	lr, ok := base.ResolveReplicatedRoute(d.Distribution, left.ID, l[:0])
	if !ok {
		t.Fatal("left")
	}
	rr, ok := base.ResolveReplicatedRoute(d.Distribution, right.ID, r[:0])
	if !ok {
		t.Fatal("right")
	}
	mid := requestledger.LedgerHome{0x80}
	return base, RequestLedgerSplit{Parent: d.RequestLedgerRanges[0].Identity, Epoch: 1, Left: DurableRequestLedgerRange{Route: lr, Identity: replication.Digest{0xa1}, End: mid}, Right: DurableRequestLedgerRange{Route: rr, Identity: replication.Digest{0xa2}, Start: mid}}
}
func TestRequestLedgerSplitCatalogProofRequired(t *testing.T) {
	base, p := splitLedgerFixture(t)
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	if tr.next.Generation() != 6 || len(base.durableRequestLedgerTopology.Ranges) != 1 {
		t.Fatal("base changed")
	}
	if _, err = advanceCatalogState(base, tr.next); err == nil {
		t.Fatal("unwitnessed split accepted")
	}
	if tr.verifyRoots(p, nil) == nil || tr.verifyRoots(p, &RequestLedgerSplitRoots{}) == nil {
		t.Fatal("missing proof accepted")
	}
	doc, err := AppendSnapshotDocument(nil, tr.next)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSnapshotDocument(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err = validateCommittedCatalogAdvance(base, reopened); err != nil {
		t.Fatal(err)
	}
	ranges := reopened.durableRequestLedgerTopology.Ranges
	if len(ranges) != 2 || ranges[0].Identity != p.Left.Identity || ranges[1].Identity != p.Right.Identity {
		t.Fatal("child routes lost")
	}
	for i, mutate := range []func(*RequestLedgerSplit){
		func(q *RequestLedgerSplit) { q.Left.End[0]++ },
		func(q *RequestLedgerSplit) { q.Parent[1]++ },
		func(q *RequestLedgerSplit) { q.Right.Route = q.Left.Route },
		func(q *RequestLedgerSplit) { q.Left.Route = tr.parent.Route },
		func(q *RequestLedgerSplit) { q.Right.Identity = q.Parent },
		func(q *RequestLedgerSplit) { q.Right.Route.Command.SchemaGeneration++ },
		func(q *RequestLedgerSplit) { q.Epoch = 0 },
	} {
		q := p
		mutate(&q)
		if _, err = q.prepare(base); err == nil {
			t.Fatalf("invalid split %d", i)
		}
	}
}
func BenchmarkRequestLedgerSplitCatalogPlan(b *testing.B) {
	base, p := splitLedgerFixture(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.prepare(base); err != nil {
			b.Fatal(err)
		}
	}
}
