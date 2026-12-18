package gateway

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

// An adjacency created over existing edges is filled by the online
// backfill while autocommit writes insert, move and delete edges. Walks
// must not use it while it builds, and must match the fan-out once ready.
func TestLiveRF3AdjacencyBackfillMatchesFanOut(t *testing.T) {
	db, holder, parts := openGraphCatalog(t, airportEdges, false, adjacencyLocator, false, false)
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
	rng := rand.New(rand.NewPCG(5, 13))
	var edge atomic.Int64
	insert := func(db *SQLSession, rng *rand.Rand, n int) {
		var b strings.Builder
		b.WriteString("INSERT INTO services (id,origin,destination,minutes,mode) VALUES ")
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,%d,%d,%d,'%s')", edge.Add(1), rng.IntN(cities), rng.IntN(cities), 1+rng.IntN(3), []string{"metro", "bus"}[rng.IntN(2)])
		}
		liveExec(t, db, b.String())
	}
	for range 4 {
		insert(db, rng, 15)
	}
	// Rows written before the index exists have no entries.
	before := liveQueryRow(t, db, "SELECT graph_distance('rail',0,5),graph_path('rail',0,5,'minutes')")

	building := adjacencyDescriptor(t, parts.snapshot(t, 5), IndexBuilding)
	if !holder.PublishNewer(parts.snapshot(t, 6, building)) {
		t.Fatal("publish building index")
	}
	// Writes now maintain the index, including edges that have no entry yet.
	for i := int64(1); i <= 20; i += 3 {
		liveExec(t, db, fmt.Sprintf("UPDATE services SET destination=%d, minutes=%d WHERE id=%d", rng.IntN(cities), 1+rng.IntN(3), i))
	}
	for i := int64(2); i <= 30; i += 7 {
		liveExec(t, db, fmt.Sprintf("DELETE FROM services WHERE id=%d", i))
	}
	insert(db, rng, 5)
	if got := liveQueryRow(t, db, "SELECT graph_distance('rail',0,5),graph_path('rail',0,5,'minutes')"); db.session.liveGraphs.plan.adjacency.ready {
		t.Fatalf("a building index was planned for walks (%s, before %s)", got, before)
	}

	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: rafttransport.NodeID{0x63}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	transport := db.session.backend.Executor.client.(*ReplicatedSQLTransport)
	// A second session writes while the backfill scans and commits pages.
	writer, err := db.session.backend.OpenSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var writes atomic.Int32
	wg.Add(1)
	go func() {
		defer wg.Done()
		wr := rand.New(rand.NewPCG(17, 19))
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			id := 1 + wr.Int64N(edge.Load())
			var sql string
			switch i % 4 {
			case 0:
				sql = fmt.Sprintf("UPDATE services SET destination=%d WHERE id=%d", wr.IntN(cities), id)
			case 1:
				sql = fmt.Sprintf("UPDATE services SET origin=%d, minutes=%d WHERE id=%d", wr.IntN(cities), 1+wr.IntN(3), id)
			case 2:
				sql = fmt.Sprintf("DELETE FROM services WHERE id=%d", id)
			default:
				sql = fmt.Sprintf("INSERT INTO services (id,origin,destination,minutes,mode) VALUES (%d,%d,%d,%d,'bus')", edge.Add(1), wr.IntN(cities), wr.IntN(cities), 1+wr.IntN(3))
			}
			if _, err := writer.Exec(context.Background(), sql); err != nil {
				// A write that loses a serialization race with a backfill page
				// is retried by the client, not by this loop.
				if !strings.Contains(err.Error(), "40001") && !strings.Contains(err.Error(), "conflict") {
					t.Errorf("%s: %v", sql, err)
					return
				}
				continue
			}
			writes.Add(1)
		}
	}()
	for writes.Load() < 3 {
		time.Sleep(time.Millisecond)
	}
	// Small pages interleave many backfill commits with the writer.
	backfillErr := ExecuteReplicatedGlobalIndexBackfill(ctx, holder.Current(), transport.Executor, "services", building.Name, Profile{PerShardRows: 4})
	close(stop)
	wg.Wait()
	if backfillErr != nil {
		t.Fatalf("backfill: %v", backfillErr)
	}
	t.Logf("%d writes ran during the backfill", writes.Load())
	ready, err := BuildGlobalIndexLifecycleTransition(holder.Current(), "services", building.Name, IndexReady)
	if err != nil {
		t.Fatal(err)
	}
	if !holder.PublishNewer(ready) {
		t.Fatal("publish ready index")
	}
	compareAdjacency(t, db, rng, cities, "backfill")
	insert(db, rng, 10)
	compareAdjacency(t, db, rng, cities, "after")

	// DROP INDEX returns walks to the fan-out with the same rows.
	probe := "SELECT graph_distance('rail',0,7),graph_path('rail',0,7,'minutes'),graph_edges('rail',3,9,'minutes')"
	db.session.liveGraphs.answer = graphAnswer{}
	with := liveQueryRow(t, db, probe)
	indexes, noOp, err := schemaDDLPlanIndexes(holder.Current(), "services", "DROP INDEX adjacency")
	if err != nil || noOp || slices.ContainsFunc(indexes, func(d IndexDescriptor) bool { return d.Name == "adjacency" }) {
		t.Fatalf("plan drop: %v noOp=%t err=%v", indexes, noOp, err)
	}
	if !holder.PublishNewer(parts.snapshot(t, holder.Current().Generation()+1)) {
		t.Fatal("publish dropped index")
	}
	db.session.liveGraphs.answer = graphAnswer{}
	if without := liveQueryRow(t, db, probe); without != with || db.session.liveGraphs.plan.adjacency.ready {
		t.Fatalf("after drop %s (adjacency planned %t), with the index %s", without, db.session.liveGraphs.plan.adjacency.ready, with)
	}
}

// adjacencyDDL creates the source-partitioned adjacency the walks use.
const adjacencyDDL = "CREATE INDEX adjacency ON services (origin) INCLUDE (destination, minutes)"

// adjacencyDescriptor is the catalog entry the online build publishes first,
// as planned from adjacencyDDL against snap.
func adjacencyDescriptor(t *testing.T, snap *Snapshot, lifecycle IndexLifecycle) IndexDescriptor {
	t.Helper()
	indexes, noOp, err := schemaDDLPlanIndexes(snap, "services", adjacencyDDL)
	if err != nil || noOp {
		t.Fatalf("plan %s: noOp=%t err=%v", adjacencyDDL, noOp, err)
	}
	for _, d := range indexes {
		if d.Name != "adjacency" {
			continue
		}
		// The live groups bundle relation 2 under this name and identity.
		if d.Relation != "services__adjacency" || d.IndexID != 302 || d.Incarnation != 1 || d.Lifecycle != IndexBuilding ||
			d.Flags != IndexGlobal|IndexOrdered || !slices.Equal(d.Paths, []string{"/origin"}) ||
			!slices.Equal(d.LocatorPaths, adjacencyLocator) || !slices.Equal(d.PrimaryPaths, []string{"/id"}) {
			t.Fatalf("planned adjacency %+v", d)
		}
		d.Lifecycle = lifecycle
		return d
	}
	t.Fatalf("plan %s has no adjacency", adjacencyDDL)
	return IndexDescriptor{}
}
