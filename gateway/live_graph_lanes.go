package gateway

import (
	"context"
	"encoding/binary"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/shardservice"
)

// Small first pages share the statement's existing page allowance. A
// continuation can use the other half. Large fan-outs stay serial.
const laneBytes = 2048

type graphReadLane struct {
	req    shardservice.ShardRequest
	direct shardservice.DirectSQLTarget
	result shardservice.GraphReadResult
	src    [4]byte
	floor  uint64
	buf    [laneBytes]byte
	n, end int
}

func (g *liveGraphCatalog) lanesFit() bool {
	count := g.plan.edge.manifest.ShardCount()
	const perOwner = int64(unsafe.Sizeof(graphReadLane{})) + laneBytes
	return count > 0 && len(g.applied) <= len(g.answer.lanes) && int64(count)*perOwner <= g.pageBytes/2
}

func (g *liveGraphCatalog) canFetchEdges() bool {
	// A covered adjacency reads only the source's owner.
	if g.projection.Weight == 0 || g.adjacent.Target != 0 || !g.lanesFit() {
		return false
	}
	for _, idx := range g.answer.applied[g.plan.edgeBase : g.plan.edgeBase+g.plan.edge.manifest.ShardCount()] {
		if idx == 0 {
			return false
		}
	}
	return true
}

func (g *liveGraphCatalog) setLane(task, i int, id uint32, floor uint64) {
	a := &g.answer
	if a.lanes[i] == nil {
		a.lanes[i] = new(graphReadLane)
	}
	l := a.lanes[i]
	binary.LittleEndian.PutUint32(l.src[:], id)
	l.floor = floor
	a.tasks[task].lane = l
}

func (l *graphReadLane) read(ctx context.Context, b *graphBarrier) error {
	g := b.owner
	probe := g.plan.edges
	probe.Projection = g.projection
	probe.IDs = l.src[:]
	l.direct.Graph = &l.result
	p, err := g.readPage(ctx, b.group, probe, l.floor, laneBytes, &l.req, &l.direct, &b.index)
	l.req.GraphRead = graphprobe.Probe{}
	if err != nil {
		return err
	}
	// The transport can reuse its reply as soon as the worker disarms.
	l.n = copy(l.buf[:], p.IDs)
	l.end = l.n + copy(l.buf[l.n:], p.Next)
	return nil
}

func (l *graphReadLane) page() graphprobe.Page {
	return graphprobe.Page{IDs: l.buf[:l.n], Next: l.buf[l.n:l.end]}
}

func (a *graphAnswer) dispatch(n int) {
	a.wg.Add(n)
	for i := 1; i < n; i++ {
		globalScatterWorkerPool.submit(&a.tasks[i])
	}
	a.tasks[0].run()
	a.wg.Wait()
}

func (g *liveGraphCatalog) fetchEdges(ctx context.Context, id uint32) error {
	a := &g.answer
	n := 0
	for i := g.plan.edgeBase; i < g.plan.edgeBase+g.plan.edge.manifest.ShardCount(); i++ {
		a.tasks[n] = graphBarrier{owner: g, ctx: ctx, group: i, worker: a.tasks[n].worker}
		g.setLane(n, i, id, g.applied[i])
		n++
	}
	a.dispatch(n)
	for i := range n {
		if err := a.tasks[i].err; err != nil {
			return err
		}
	}
	return ctx.Err()
}
