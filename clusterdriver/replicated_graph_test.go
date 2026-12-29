package clusterdriver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibegraph/graphprobe"
	"github.com/thesyncim/vibejson/x/byteview"
)

func graphProbeFixture(t testing.TB, n int) (*ReplicatedApply, *replicatedstate.DataReadCut, graphprobe.Probe) {
	t.Helper()
	_, db, binding, _ := prepareReplicatedTestRoot(t, "graph-probe", false)
	t.Cleanup(func() { db.Close() })
	session, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, ddl := range []string{"DROP TABLE docs", "CREATE TABLE docs (id INTEGER PRIMARY KEY, source_id INTEGER NOT NULL, target_id INTEGER NOT NULL)", "CREATE INDEX outgoing ON docs(source_id)"} {
		if err := testRuntimeExec(session, ddl, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	base := requireReplicatedShardStoreBind(t, db, binding, "docs")
	bootstrap := testReplicatedApplyBootstrap()
	a, _, err := db.OpenReplicatedApply(base, bootstrap, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	if _, err = a.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, a, base, 2)
	applied := uint64(2)
	for start := 0; start < n; start += 16 {
		var mutations []replication.Mutation
		for i := start; i < min(start+16, n); i++ {
			doc := fmt.Appendf(nil, "{\"id\":%d,\"source_id\":%d,\"target_id\":%d}", i, i%4, i+1)
			mutations = append(mutations, replication.Mutation{Kind: replication.MutationPut, Key: testReplicatedApplyKey(t, db, doc), Value: doc})
		}
		cmd := testReplicatedApplyCommand(base, epoch, applied, mutations...)
		applied++
		if _, err = a.ApplyNormal(testReplicatedApplyMeta(applied), cmd); err != nil {
			t.Fatal(err)
		}
	}
	cut := new(replicatedstate.DataReadCut)
	if err := a.DataReadCutInto(nil, applied, cut); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cut.Close() })
	core, _ := db.StoreOps()
	th, _ := core.LookupTableHost("docs")
	schema := th.Schema()
	src, _ := schema.FieldOrdinal("/source_id")
	dst, _ := schema.FieldOrdinal("/target_id")
	return a, cut, graphprobe.Probe{Relation: 1, SchemaHash: schema.Hash, Source: uint16(src + 1), Target: uint16(dst + 1), IDs: make([]byte, 4)}
}

func TestReplicatedGraphProbe(t *testing.T) {
	a, cut, probe := graphProbeFixture(t, 32)
	var work ReplicatedGraphProbe
	var buf [128]byte
	ctx := t.Context()
	run := func() {
		page, err := a.ReadGraphPageInto(ctx, cut, probe, &work, buf[:0], len(buf), 8<<20)
		data := page.IDs
		if err != nil || len(page.Next) != 0 || len(data) != 32 {
			t.Fatal(len(data), err)
		}
		var mask uint32
		for ; len(data) > 0; data = data[4:] {
			mask |= 1 << (binary.LittleEndian.Uint32(data) - 1)
		}
		if mask != 0x11111111 {
			t.Fatalf("targets %08x", mask)
		}
	}
	run()
	if got := testing.AllocsPerRun(100, run); got != 0 {
		t.Errorf("warm probe allocated %f", got)
	}
	bad := probe
	bad.SchemaHash++
	if _, err := a.ReadGraphPageInto(ctx, cut, bad, &work, nil, 128, 8<<20); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatal(err)
	}
	bad = probe
	bad.Source = bad.Target
	if _, err := a.ReadGraphPageInto(ctx, cut, bad, &work, nil, 128, 8<<20); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatal("unindexed probe", err)
	}
	// Exercise pages both inside a source and at a source boundary.
	for _, limit := range []int{4, 12, 32, 36} {
		req := probe
		req.IDs = binary.LittleEndian.AppendUint32(req.IDs, 1)
		var next [replication.MaxMutationKeyBytes]byte
		var seen uint32
		for pages := 0; ; pages++ {
			if pages > 16 {
				t.Fatal("no progress")
			}
			page, err := a.ReadGraphPageInto(ctx, cut, req, &work, buf[:0], limit, 8<<20)
			if err != nil || len(page.IDs) > limit {
				t.Fatalf("page %d: %v", pages, err)
			}
			for data := page.IDs; len(data) > 0; data = data[4:] {
				bit := uint32(1) << (binary.LittleEndian.Uint32(data) - 1)
				if seen&bit != 0 {
					t.Fatal("repeated edge")
				}
				seen |= bit
			}
			if len(page.Next) == 0 {
				break
			}
			req.Start = append(next[:0], page.Next...)
			req.IDs = req.IDs[4*int(page.Skip):]
		}
		if seen != 0x33333333 {
			t.Fatalf("lost edge: %08x", seen)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.ReadGraphPageInto(canceled, cut, probe, &work, nil, 128, 8<<20); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	run()
}

func BenchmarkReplicatedGraphProbe(b *testing.B) {
	a, cut, probe := graphProbeFixture(b, 256)
	ctx := b.Context()
	var work ReplicatedGraphProbe
	var buf [1024]byte
	for _, n := range []int{1, 4} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			probe.IDs = probe.IDs[:0]
			for i := 0; i < n; i++ {
				probe.IDs = binary.LittleEndian.AppendUint32(probe.IDs, uint32(i))
			}
			b.ReportAllocs()
			for b.Loop() {
				page, err := a.ReadGraphPageInto(ctx, cut, probe, &work, buf[:0], len(buf), 8<<20)
				data := page.IDs
				if err != nil || len(page.Next) != 0 || len(data) != 256*n {
					b.Fatal(len(data), err)
				}
			}
		})
	}
	b.Run("weighted", func(b *testing.B) {
		g := probe
		g.Weight = g.Target
		g.Blocks = true
		g.IDs = binary.LittleEndian.AppendUint32(g.IDs[:0], 0)
		b.ReportAllocs()
		for b.Loop() {
			page, err := a.ReadGraphPageInto(ctx, cut, g, &work, buf[:0], len(buf), 8<<20)
			if err != nil || len(page.IDs) != 64*12 || len(page.Next) != 0 {
				b.Fatal(len(page.IDs), err)
			}
		}
	})
	b.Run("paged", func(b *testing.B) {
		probe.IDs = binary.LittleEndian.AppendUint32(probe.IDs[:0], 0)
		var resume [replication.MaxMutationKeyBytes]byte
		b.ReportAllocs()
		for b.Loop() {
			req := probe
			total := 0
			for {
				page, err := a.ReadGraphPageInto(ctx, cut, req, &work, buf[:0], 64, 8<<20)
				if err != nil {
					b.Fatal(err)
				}
				total += len(page.IDs)
				if len(page.Next) == 0 {
					break
				}
				req.Start = append(resume[:0], page.Next...)
			}
			if total != 256 {
				b.Fatal(total)
			}
		}
	})
}

func TestSessionGraphDefinitionOwnsNames(t *testing.T) {
	raw := []byte("CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities (id) DESTINATION KEY (destination) REFERENCES cities (id))")
	tree, err := sqlast.ParseStatement(byteview.String(raw))
	if err != nil {
		t.Fatal(err)
	}
	d := tree.CreatePropertyGraph
	d.EdgeTables[0].Source.Key[0] = "a~/b"
	got, err := sqldriver.DescribeSessionGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	d.EdgeTables[0].Destination.Columns[0] = "other"
	if _, err := sqldriver.DescribeSessionGraph(d); !errors.Is(err, sqldriver.ErrInvalidForeignKey) {
		t.Fatal(err)
	}
	// The parser's input may be recycled as soon as the declaration has run.
	clear(raw)
	want := sqldriver.SessionGraphDefinition{Name: "rail", Vertices: "cities", Edges: "services", VertexKey: "/id", Source: "/a~0~1b", Target: "/destination"}
	if got != want {
		t.Fatalf("definition %+v, want %+v", got, want)
	}
}

func BenchmarkDescribeSessionGraph(b *testing.B) {
	tree, err := sqlast.ParseStatement("CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities KEY (id)) EDGE TABLES (services KEY (id) SOURCE KEY (origin) REFERENCES cities (id) DESTINATION KEY (destination) REFERENCES cities (id))")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		d, err := sqldriver.DescribeSessionGraph(tree.CreatePropertyGraph)
		if err != nil || d.Source != "/origin" || d.Target != "/destination" || d.VertexKey != "/id" {
			b.Fatal(d, err)
		}
	}
}

func TestWeightedProbePages(t *testing.T) {
	a, cut, g := graphProbeFixture(t, 32)
	g.Weight = g.Target
	var work ReplicatedGraphProbe
	var key [replication.MaxMutationKeyBytes]byte
	var buf [24]byte
	run := func() {
		g.Start = nil
		var mask uint32
		for i := 0; i < 4; i++ {
			page, err := a.ReadGraphPageInto(t.Context(), cut, g, &work, buf[:0], len(buf), 8<<20)
			if err != nil || len(page.IDs) != 24 || (len(page.Next) == 0) != (i == 3) {
				t.Fatal(page, err)
			}
			for d := page.IDs; len(d) > 0; d = d[12:] {
				id := binary.LittleEndian.Uint32(d)
				if binary.LittleEndian.Uint64(d[4:]) != uint64(id) {
					t.Fatal("misaligned weight")
				}
				mask |= 1 << (id - 1)
			}
			g.Start = append(key[:0], page.Next...)
		}
		if mask != 0x11111111 {
			t.Fatal(mask)
		}
	}
	if n := testing.AllocsPerRun(100, run); n != 0 {
		t.Fatalf("allocated %v", n)
	}
	g.Weight = 65535
	if _, err := a.ReadGraphPageInto(t.Context(), cut, g, &work, nil, 24, 8<<20); err == nil {
		t.Fatal("bad column")
	}
}

func TestWeightedBlockContinuation(t *testing.T) {
	a, cut, g := graphProbeFixture(t, 44)
	g.Weight, g.Blocks = g.Target, true
	var work ReplicatedGraphProbe
	var key [replication.MaxMutationKeyBytes]byte
	var buf [9 * 12]byte
	var mask uint64
	for _, count := range []int{9, 2} {
		page, err := a.ReadGraphPageInto(t.Context(), cut, g, &work, buf[:0], len(buf), 8<<20)
		if err != nil || len(page.IDs) != 12*count || (len(page.Next) == 0) != (count == 2) {
			t.Fatal(page, err)
		}
		for d := page.IDs; len(d) > 0; {
			n := min(8, len(d)/12)
			for i := range n {
				id := binary.LittleEndian.Uint32(d[n*8+4*i:])
				if binary.LittleEndian.Uint64(d[8*i:]) != uint64(id) {
					t.Fatal("weight mismatch", id)
				}
				mask |= 1 << (id - 1)
			}
			d = d[12*n:]
		}
		g.Start = append(key[:0], page.Next...)
	}
	if mask != 0x11111111111 {
		t.Fatalf("targets %x", mask)
	}
}
