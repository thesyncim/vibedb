package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func graphProbeFixture(t testing.TB, n int) (*ReplicatedApply, *replicatedstate.DataReadCut, graphwalk.Probe) {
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
	schema := db.connector.db.tables["docs"].schema
	src, _ := schema.FieldOrdinal("/source_id")
	dst, _ := schema.FieldOrdinal("/target_id")
	return a, cut, graphwalk.Probe{Relation: 1, SchemaHash: schema.Hash, Source: uint16(src + 1), Target: uint16(dst + 1), IDs: make([]byte, 4)}
}

func TestReplicatedGraphProbe(t *testing.T) {
	a, cut, probe := graphProbeFixture(t, 32)
	var work ReplicatedGraphProbe
	var buf [128]byte
	ctx := t.Context()
	run := func() {
		data, err := a.ReadGraphInto(ctx, cut, probe, &work, buf[:0], len(buf), 8<<20)
		if err != nil || len(data) != 32 {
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
	if _, err := a.ReadGraphInto(ctx, cut, bad, &work, nil, 128, 8<<20); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatal(err)
	}
	bad = probe
	bad.Source = bad.Target
	if _, err := a.ReadGraphInto(ctx, cut, bad, &work, nil, 128, 8<<20); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatal("unindexed probe", err)
	}
	if data, err := a.ReadGraphInto(ctx, cut, probe, &work, nil, 4, 8<<20); !errors.Is(err, query.ErrResultBudget) || data != nil {
		t.Fatal(data, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.ReadGraphInto(canceled, cut, probe, &work, nil, 128, 8<<20); !errors.Is(err, context.Canceled) {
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
				data, err := a.ReadGraphInto(ctx, cut, probe, &work, buf[:0], len(buf), 8<<20)
				if err != nil || len(data) != 256*n {
					b.Fatal(len(data), err)
				}
			}
		})
	}
}

func TestSessionGraphDefinitionOwnsNames(t *testing.T) {
	raw := []byte("CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities (id) DESTINATION KEY (destination) REFERENCES cities (id))")
	tree, err := sqlast.ParseStatement(byteview.String(raw))
	if err != nil {
		t.Fatal(err)
	}
	d := tree.CreatePropertyGraph
	d.EdgeTables[0].Source.Key[0] = "a~/b"
	got, err := DescribeSessionGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	d.EdgeTables[0].Destination.Columns[0] = "other"
	if _, err := DescribeSessionGraph(d); !errors.Is(err, ErrInvalidForeignKey) {
		t.Fatal(err)
	}
	// The parser's input may be recycled as soon as the declaration has run.
	clear(raw)
	want := SessionGraphDefinition{Name: "rail", Vertices: "cities", Edges: "services", VertexKey: "/id", Source: "/a~0~1b", Target: "/destination"}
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
		d, err := DescribeSessionGraph(tree.CreatePropertyGraph)
		if err != nil || d.Source != "/origin" || d.Target != "/destination" || d.VertexKey != "/id" {
			b.Fatal(d, err)
		}
	}
}
