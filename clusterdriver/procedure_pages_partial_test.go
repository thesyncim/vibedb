package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Narrow the source without reclaiming transferred keys, so a physical
// scan would include rows that now belong to the child.
func partialCursorInput(t testing.TB, sql string) (*sqldriver.Prepared, int) {
	t.Helper()
	const rows = 256
	a, cut, _ := graphProbeFixture(t, rows)
	f := cut.Fence()
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ApplyConfiguration(raftmodel.ApplyMeta{Index: f.Applied + 1, Term: 2, Type: pb.EntryConfChange}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	b := f.Binding
	raw, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: b, ExpectedReplicaSetVersion: f.Applied + 1,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch: b.OwnershipEpoch + 1, ToRoutingVersion: b.RoutingVersion + 1,
		ToRouteGeneration: b.RouteGeneration + 1, ToOwnedRange: splitSourceRetained,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.ApplyNormal(testReplicatedApplyMeta(f.Applied+2), raw); err != nil {
		t.Fatal(err)
	}
	if err = a.DataReadCutInto(nil, f.Applied+2, cut); err != nil {
		t.Fatal(err)
	}
	snap, ok := cut.Relation(1)
	if !ok || cut.FullOwnership() {
		t.Fatal("missing partially owned physical rows")
	}
	if snap.Len() != rows {
		t.Fatal("physical", snap.Len())
	}
	owned := 0
	if err = snap.RangeRaw(func(k, v []byte) error {
		if cut.OwnsKey(1, k) {
			owned++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if owned < 72 || owned == rows {
		t.Fatal("owned", owned)
	}
	r, err := a.NewDataReadSession(t.Context(), cut, query.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	p, err := r.Prepare(t.Context(), sql)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p, owned
}

func TestProcedurePagedPartialOwnership(t *testing.T) {
	ctx := t.Context()
	p, _ := partialCursorInput(t, "SELECT id FROM docs ORDER BY id DESC LIMIT 65 OFFSET 7")
	var ordinary sqldriver.Cursor
	if err := p.QueryInto(ctx, nil, &ordinary); err != nil {
		t.Fatal(err)
	}
	var expected []int64
	for ordinary.Next() {
		id, _ := ordinary.Cell(0).Int64()
		expected = append(expected, id)
	}
	if err := ordinary.Close(); err != nil {
		t.Fatal(err)
	}
	if len(expected) != 65 {
		t.Fatal(len(expected))
	}
	var pages sqldriver.ReplicatedPages
	if err := p.OpenPages(ctx, nil, &pages); err != nil {
		t.Fatal(err)
	}
	defer pages.Close()
	var got []int64
	for {
		c, ok, err := pages.Next(ctx, 16)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		for c.Next() {
			id, _ := c.Cell(0).Int64()
			got = append(got, id)
		}
	}
	if len(got) != len(expected) {
		t.Fatal(len(got))
	}
	for i, id := range expected {
		if got[i] != id {
			t.Fatalf("row %d got %d want %d", i, got[i], id)
		}
	}
}

func BenchmarkProcedurePagedPartialOwnership(b *testing.B) {
	ctx := b.Context()
	p, owned := partialCursorInput(b, "SELECT id FROM docs")
	var pages sqldriver.ReplicatedPages
	b.ReportAllocs()
	for b.Loop() {
		if err := p.OpenPages(ctx, nil, &pages); err != nil {
			b.Fatal(err)
		}
		count := 0
		for {
			c, ok, err := pages.Next(ctx, 64)
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
				count++
			}
		}
		if count != owned {
			b.Fatal("wrong cursor")
		}
		_ = pages.Close()
	}
}
