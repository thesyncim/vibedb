//go:build !norepl

package driver

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func adjacencyEntry(t testing.TB, source, id, target, weight int) []byte {
	t.Helper()
	var key []byte
	for _, n := range []int{source, id, target, weight} {
		v, err := distribution.NewNumber(strconv.Itoa(n))
		if err != nil {
			t.Fatal(err)
		}
		if key, err = distribution.CurrentTupleCodec.AppendScalar(key, v); err != nil {
			t.Fatal(err)
		}
	}
	return key
}

// Edge i leaves source i%4 for i+1 with weight i%3. The adjacency holds the
// same edges as the row fixture, but placed by source in an index relation.
func adjacencyProbeFixture(t testing.TB, n int) (*ReplicatedApply, *replicatedstate.DataReadCut, graphprobe.Probe) {
	t.Helper()
	_, db, binding, _ := prepareReplicatedTestRoot(t, "graph-adjacency", false)
	t.Cleanup(func() { db.Close() })
	session, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, "CREATE TABLE edge_adjacency (PRIMARY KEY (key))", nil); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := db.BindReplicatedShardStoreBundle(binding, "docs", []ReplicatedGlobalIndexRelation{{
		Relation: 2, Table: "edge_adjacency", IndexID: 51, Incarnation: 3, LocatorCount: 3,
		KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		BucketBits: distribution.DefaultVirtualBucketBits,
	}})
	rejectReplicatedStrictAllocationUnsupported(t, db, base, err)
	if err != nil {
		t.Fatal(err)
	}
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
			mutations = append(mutations, replication.Mutation{
				Kind: replication.MutationPutAbsentOrEqual, Key: adjacencyEntry(t, i%4, i, i+1, i%3),
				Value: []byte("[" + strconv.Itoa(i) + "," + strconv.Itoa(i+1) + "," + strconv.Itoa(i%3) + "]"),
			})
		}
		value := testReplicatedApplyCommandValue(base, epoch, applied, nil)
		value.Fingerprint = sha256.Sum256([]byte{byte(applied), 0x5b})
		value.Batches = []replication.RelationMutationBatch{{Relation: 2, Mutations: mutations}}
		cmd, err := replication.AppendCommand(nil, value)
		if err != nil {
			t.Fatal(err)
		}
		applied++
		if _, err = a.ApplyNormal(testReplicatedApplyMeta(applied), cmd); err != nil {
			t.Fatal(err)
		}
		if tt, ok := t.(*testing.T); ok {
			if got := completionResultCode(tt, a, cmd); got != replicatedstate.ResultApplied {
				t.Fatalf("adjacency apply result = %d", got)
			}
		}
	}
	cut := new(replicatedstate.DataReadCut)
	if err := a.DataReadCutInto(nil, applied, cut); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cut.Close() })
	return a, cut, graphprobe.Probe{Relation: 2, SchemaHash: graphprobe.AdjacencyFence(51, 3), Source: 1, Target: 2, IDs: make([]byte, 4)}
}

func TestReplicatedAdjacencyProbe(t *testing.T) {
	a, cut, probe := adjacencyProbeFixture(t, 32)
	var work ReplicatedGraphProbe
	var buf [512]byte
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
		t.Errorf("warm adjacency probe allocated %f", got)
	}
	// Ten-digit sources take the longest key encoding.
	wide := probe
	wide.IDs = binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, 1), 4294967295)
	if got := testing.AllocsPerRun(100, func() {
		if page, err := a.ReadGraphPageInto(ctx, cut, wide, &work, buf[:0], len(buf), 8<<20); err != nil || len(page.IDs) != 32 {
			t.Fatal(len(page.IDs), err)
		}
	}); got != 0 {
		t.Errorf("wide adjacency probe allocated %f", got)
	}
	// Weights and edge IDs come from the locator, in edge-key order.
	weighted := probe
	weighted.IDs = binary.LittleEndian.AppendUint32(nil, 1)
	weighted.Weight, weighted.Edge = 3, 1
	page, err := a.ReadGraphPageInto(ctx, cut, weighted, &work, buf[:0], len(buf), 8<<20)
	if err != nil || len(page.IDs) != 8*20 {
		t.Fatal(len(page.IDs), err)
	}
	for i, data := 0, page.IDs; len(data) > 0; i, data = i+1, data[20:] {
		edge := 4*i + 1
		if binary.LittleEndian.Uint32(data) != uint32(edge+1) || binary.LittleEndian.Uint64(data[4:]) != uint64(edge%3) || binary.LittleEndian.Uint64(data[12:]) != uint64(edge) {
			t.Fatalf("record %d = %x", i, data[:20])
		}
	}
	weighted.Blocks = true
	if _, err := a.ReadGraphPageInto(ctx, cut, weighted, &work, buf[:0], len(buf), 8<<20); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []graphprobe.Probe{
		func() graphprobe.Probe { p := probe; p.SchemaHash++; return p }(),
		func() graphprobe.Probe { p := probe; p.Target = 4; return p }(),
		func() graphprobe.Probe { p := probe; p.Source = 2; return p }(),
		func() graphprobe.Probe { p := probe; p.Predicate = []byte("true"); return p }(),
	} {
		if _, err := a.ReadGraphPageInto(ctx, cut, bad, &work, nil, 128, 8<<20); !errors.Is(err, ErrReplicatedApplyMismatch) {
			t.Fatal("accepted a mismatched adjacency probe", err)
		}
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
}

// Mirrors BenchmarkReplicatedGraphProbe: the same 256 edges over four
// sources, read through the adjacency instead of the row index.
func BenchmarkReplicatedAdjacencyProbe(b *testing.B) {
	a, cut, probe := adjacencyProbeFixture(b, 256)
	var work ReplicatedGraphProbe
	var buf [1024]byte
	for _, n := range []int{1, 4} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			probe.IDs = probe.IDs[:0]
			for i := range n {
				probe.IDs = binary.LittleEndian.AppendUint32(probe.IDs, uint32(i))
			}
			b.ReportAllocs()
			for b.Loop() {
				page, err := a.ReadGraphPageInto(b.Context(), cut, probe, &work, buf[:0], len(buf), 8<<20)
				if err != nil || len(page.Next) != 0 || len(page.IDs) != 256*n {
					b.Fatal(len(page.IDs), err)
				}
			}
		})
	}
	b.Run("weighted", func(b *testing.B) {
		g := probe
		g.Weight, g.Blocks = 3, true
		g.IDs = binary.LittleEndian.AppendUint32(g.IDs[:0], 0)
		b.ReportAllocs()
		for b.Loop() {
			page, err := a.ReadGraphPageInto(b.Context(), cut, g, &work, buf[:0], len(buf), 8<<20)
			if err != nil || len(page.IDs) != 64*12 || len(page.Next) != 0 {
				b.Fatal(len(page.IDs), err)
			}
		}
	})
}
