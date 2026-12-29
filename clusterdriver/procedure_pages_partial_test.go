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
	var call procedureCall
	defer call.ResetCursors()
	if err := call.openLocal(ctx, 1, p.statement, nil); err != nil {
		t.Fatal(err)
	}
	if call.pages == nil {
		t.Fatal("partial cursor materialized")
	}
	result := &call.slots[0]
	if result.rowCount != len(expected) {
		t.Fatal(result.rowCount)
	}
	for i, id := range expected {
		if !result.Next() {
			t.Fatal("missing row", i)
		}
		if got, _ := result.Cell(0).Int64(); got != id {
			t.Fatalf("row %d got %d want %d", i, got, id)
		}
	}
}

func BenchmarkProcedurePagedPartialOwnership(b *testing.B) {
	ctx := b.Context()
	p, owned := partialCursorInput(b, "SELECT id FROM docs")
	var call procedureCall
	defer call.ResetCursors()
	b.ReportAllocs()
	for b.Loop() {
		if err := call.openLocal(ctx, 1, p.statement, nil); err != nil {
			b.Fatal(err)
		}
		if call.pages == nil || call.slots[0].rowCount != owned {
			b.Fatal("wrong cursor")
		}
		call.closePortal(&call.slots[0])
	}
}
