package gateway

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/sql/driver"
)

var adjacencyLocator = []string{"/id", "/destination", "/minutes"}

// liveQueryRow renders every cell of the single result row.
func liveQueryRow(t testing.TB, db *SQLSession, sql string) string {
	t.Helper()
	var rows vibedb.Cursor
	if err := db.QueryInto(t.Context(), sql, nil, &rows); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("%s: no row", sql)
	}
	var b strings.Builder
	for i := range len(rows.Columns()) {
		if rows.Cell(i).IsNull() {
			b.WriteString("null|")
			continue
		}
		b.WriteString(rows.Cell(i).String())
		b.WriteByte('|')
	}
	return b.String()
}

// Every query must return identical rows through the source-partitioned
// adjacency and through the per-edge-shard fan-out, while the adjacency reads
// only one owner per expanded vertex.
func TestLiveRF3AdjacencyMatchesFanOut(t *testing.T) {
	t.Run("edges", func(t *testing.T) { testAdjacencyMatchesFanOut(t, false) })
	// Placed with the vertices, a stop and its departures share one group.
	t.Run("vertices", func(t *testing.T) { testAdjacencyMatchesFanOut(t, true) })
}

func testAdjacencyMatchesFanOut(t *testing.T, onVertices bool) {
	db, _ := openGraph(t, airportEdges, false, adjacencyLocator, onVertices)
	liveExec(t, db, liveRail)
	const cities = 24
	var b strings.Builder
	b.WriteString("INSERT INTO cities (id,label) VALUES ")
	for i := range cities {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,'c%d')", i, i)
	}
	liveExec(t, db, b.String())
	rng := rand.New(rand.NewPCG(7, 11))
	edge := 0
	insert := func(n int) {
		b.Reset()
		b.WriteString("INSERT INTO services (id,origin,destination,minutes,mode) VALUES ")
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			edge++
			// Few distinct weights and repeated pairs create equal-cost
			// paths and parallel edges, which stress tie-breaking.
			fmt.Fprintf(&b, "(%d,%d,%d,%d,'%s')", edge, rng.IntN(cities), rng.IntN(cities), 1+rng.IntN(3), []string{"metro", "bus"}[rng.IntN(2)])
		}
		liveExec(t, db, b.String())
	}
	for range 4 {
		insert(15)
	}
	g := db.session.liveGraphs
	compare := func(stage string) { t.Helper(); compareAdjacency(t, db, rng, cities, stage) }
	if base := g.plan.adjacency.base; onVertices != (base == 0) || onVertices == (base == g.plan.edgeBase) {
		t.Fatalf("adjacency groups start at %d, edges at %d", base, g.plan.edgeBase)
	}
	compare("insert")
	// Moving a destination or weight rewrites the entry in the same
	// transaction. Deleting an edge removes it.
	for i := 1; i <= edge; i += 7 {
		liveExec(t, db, fmt.Sprintf("UPDATE services SET destination=%d WHERE id=%d", rng.IntN(cities), i))
	}
	for i := 4; i <= edge; i += 11 {
		liveExec(t, db, fmt.Sprintf("UPDATE services SET origin=%d WHERE id=%d", rng.IntN(cities), i))
	}
	for i := 3; i <= edge; i += 5 {
		liveExec(t, db, fmt.Sprintf("UPDATE services SET minutes=%d WHERE id=%d", 1+rng.IntN(3), i))
	}
	for i := 2; i <= edge; i += 9 {
		liveExec(t, db, fmt.Sprintf("DELETE FROM services WHERE id=%d", i))
	}
	insert(10)
	compare("update")
	// Interactive transactions stage index entries with their rows. A
	// rolled-back write must leave no entry and a committed one every entry.
	ctx := t.Context()
	if err := db.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	insert(5)
	liveExec(t, db, fmt.Sprintf("UPDATE services SET destination=%d, minutes=1 WHERE id=%d", rng.IntN(cities), edge))
	liveExec(t, db, fmt.Sprintf("UPDATE services SET origin=%d WHERE id=%d", rng.IntN(cities), edge-1))
	liveExec(t, db, fmt.Sprintf("DELETE FROM services WHERE id=%d", edge-2))
	if err := db.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	insert(5)
	liveExec(t, db, "DELETE FROM services WHERE id=1")
	if err := db.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// edge-7 was committed above, so this takes the conflict branch.
	liveExec(t, db, fmt.Sprintf("INSERT INTO services (id,origin,destination,minutes,mode) VALUES (%d,%d,%d,1,'bus') ON CONFLICT (id) DO UPDATE SET destination=excluded.destination, minutes=excluded.minutes", edge-7, rng.IntN(cities), rng.IntN(cities)))
	compare("transaction")
}

// compareAdjacency runs random walks through the adjacency and again through
// the per-edge-shard fan-out. Both lanes must return identical rows, and the
// adjacency must read fewer edge pages.
func compareAdjacency(t *testing.T, db *SQLSession, rng *rand.Rand, cities int, stage string) {
	t.Helper()
	g := db.session.liveGraphs
	queries := func() []string {
		var out []string
		for i := 0; i < 40; i++ {
			s, d := rng.IntN(cities+1), rng.IntN(cities+1)
			out = append(out,
				fmt.Sprintf("SELECT graph_distance('rail',%d,%d),graph_reachable('rail',%d,%d)", s, d, s, d),
				fmt.Sprintf("SELECT graph_path('rail',%d,%d),graph_edges('rail',%d,%d)", s, d, s, d),
				fmt.Sprintf("SELECT graph_path('rail',%d,%d,'minutes'),graph_edges('rail',%d,%d,'minutes'),graph_cost('rail',%d,%d,'minutes')", s, d, s, d, s, d),
			)
		}
		// A filter is not covered by the locator and keeps the fan-out.
		return append(out, "SELECT graph_path('rail',0,5,'minutes','mode','metro'),graph_cost('rail',0,5,'minutes','mode','metro')")
	}
	original := g.data
	counted := &graphFault{ReplicatedRoundTripper: original.client}
	var err error
	if g.data, err = NewReplicatedExecutor(counted, 1, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	defer func() { g.data = original }()
	var adjacent, fanned int32
	reachable := 0
	for _, q := range queries() {
		g.answer = graphAnswer{}
		before := counted.strong.Load() + counted.floored.Load()
		got := liveQueryRow(t, db, q)
		adjacent += counted.strong.Load() + counted.floored.Load() - before
		if !g.plan.adjacency.ready {
			t.Fatal("adjacency was not planned")
		}
		saved := g.plan.adjacency
		g.plan.adjacency.ready = false
		g.answer = graphAnswer{}
		before = counted.strong.Load() + counted.floored.Load()
		want := liveQueryRow(t, db, q)
		fanned += counted.strong.Load() + counted.floored.Load() - before
		g.plan.adjacency = saved
		if got != want {
			t.Fatalf("%s: %s\nadjacency %s\nfan-out   %s", stage, q, got, want)
		}
		if !strings.HasPrefix(got, "null") {
			reachable++
		}
	}
	if reachable < 20 || adjacent >= fanned {
		t.Fatalf("%s: reachable=%d edge reads adjacency=%d fan-out=%d", stage, reachable, adjacent, fanned)
	}
	t.Logf("%s: %d reachable answers, edge reads adjacency=%d fan-out=%d", stage, reachable, adjacent, fanned)
}

// A ring with chords, walked from one end. Each settled vertex costs one
// owner read with the adjacency and one read per edge shard without it.
func BenchmarkLiveRF3Adjacency(b *testing.B) {
	db, _ := openGraph(b, airportEdges, false, adjacencyLocator, false)
	liveExec(b, db, liveRail)
	const n = 32
	var sb strings.Builder
	sb.WriteString("INSERT INTO cities (id,label) VALUES ")
	for i := range n {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,'c%d')", i, i)
	}
	liveExec(b, db, sb.String())
	for i := range n {
		liveExec(b, db, fmt.Sprintf("INSERT INTO services (id,origin,destination,minutes,mode) VALUES (%d,%d,%d,2,'metro'),(%d,%d,%d,5,'bus')",
			2*i+1, i, (i+1)%n, 2*i+2, i, (i+3)%n))
	}
	g := db.session.liveGraphs
	for _, q := range []struct{ name, sql, want string }{
		{"distance", fmt.Sprintf("SELECT graph_distance('rail',0,%d)", n-1), "11|"},
		{"route", fmt.Sprintf("SELECT graph_cost('rail',0,%d,'minutes')", n-1), "52|"},
	} {
		for _, mode := range []string{"adjacency", "fanout"} {
			b.Run(q.name+"/"+mode, func(b *testing.B) {
				if got := liveQueryRow(b, db, q.sql); got != q.want {
					b.Fatalf("%s = %s, want %s", q.sql, got, q.want)
				}
				saved := g.plan.adjacency
				if mode == "fanout" {
					g.plan.adjacency.ready = false
				}
				defer func() { g.plan.adjacency = saved }()
				p, err := db.Prepare(b.Context(), q.sql)
				if err != nil {
					b.Fatal(err)
				}
				defer p.Close()
				var rows vibedb.Cursor
				run := func() {
					g.answer = graphAnswer{}
					if err := p.QueryInto(b.Context(), nil, &rows); err != nil {
						b.Fatal(err)
					}
					if !rows.Next() || rows.Cell(0).IsNull() {
						b.Fatal("no route")
					}
					rows.Close()
				}
				// Count edge reads once through a decoding wrapper, then time
				// the unwrapped transport.
				original := g.data
				counted := &graphFault{ReplicatedRoundTripper: original.client}
				if g.data, err = NewReplicatedExecutor(counted, 1, 5*time.Second); err != nil {
					b.Fatal(err)
				}
				run()
				g.data = original
				reads := counted.strong.Load() + counted.floored.Load()
				run()
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					run()
				}
				b.ReportMetric(float64(reads), "reads/op")
			})
		}
	}
}

// The owner of a source must match the placement the writer used for its
// entries, and computing it must not allocate.
func TestAdjacencyOwnerMatchesPlacement(t *testing.T) {
	var shards []distribution.Shard
	starts := []distribution.KeyspacePoint{{}, {0x40}, {0x80}, {0xc0}}
	for i, start := range starts {
		end := distribution.KeyspaceEnd{Max: true}
		if i+1 < len(starts) {
			end = distribution.KeyspaceEnd{Point: starts[i+1]}
		}
		shards = append(shards, distribution.Shard{
			ID: distribution.ShardID(fmt.Sprint("s", i)), AllocationGeneration: distribution.ShardAllocationGeneration(i + 1),
			Range: distribution.KeyRange{Start: start, End: end}, Epoch: 1, Leaders: []distribution.EndpointID{"x"},
		})
	}
	manifest, err := distribution.NewManifest("adjacency", 1, shards)
	if err != nil {
		t.Fatal(err)
	}
	a := graphAdjacency{ready: true, manifest: manifest, bits: distribution.DefaultVirtualBucketBits, base: 3}
	mapper := distribution.NewNativeMapperWithBucketBits(1, a.bits)
	seen := make(map[int]bool)
	for _, n := range []uint32{0, 1, 2, 9, 10, 99, 100, 12345, 1 << 31, 4294967295} {
		v, err := distribution.NewNumber(fmt.Sprint(n))
		if err != nil {
			t.Fatal(err)
		}
		point, err := mapper.PointFor([]distribution.Scalar{v})
		if err != nil {
			t.Fatal(err)
		}
		want, ok := manifest.ResolvePointTarget(point)
		got, err := a.owner(n)
		if !ok || err != nil || got != a.base+want.ManifestOrdinal {
			t.Fatalf("owner(%d) = %d,%v want %d", n, got, err, a.base+want.ManifestOrdinal)
		}
		seen[got] = true
	}
	if len(seen) < 2 {
		t.Fatal("sources did not spread across owners")
	}
	if allocs := testing.AllocsPerRun(1000, func() { _, _ = a.owner(4294967295) }); allocs != 0 {
		t.Fatalf("owner allocated %.1f times", allocs)
	}
}
