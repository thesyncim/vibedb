package gateway

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

type routeMemo struct {
	query    graphwalk.Route
	start, n int
	cost     int64
}

// Short answers share a fixed key and path arena and a single validated
// cut. Never retain rows, snapshots, or a read permit. Limits
// here only control reuse. Longer paths and larger clusters walk normally.
type graphAnswer struct {
	routeMemo
	older                  [3]routeMemo
	prior, keyEnd, pathEnd int
	key                    [192]byte
	path                   [32]uint32
	edges                  [32]int64
	applied                [8]uint64
	authority              serviceauthz.Authority
	ready, pending, used   bool
	confirmed              bool // all nonzero floors were revalidated together this statement
	tasks                  [8]graphBarrier
	wg                     sync.WaitGroup
	lanes                  [8]*graphReadLane
	parallel, first        bool
}

type graphBarrier struct {
	owner  *liveGraphCatalog
	worker *statementContext
	ctx    context.Context
	group  int
	lane   *graphReadLane
	index  uint64
	err    error
}

func (b *graphBarrier) run() {
	g := b.owner
	ctx := b.ctx
	if b != &g.answer.tasks[0] {
		if b.worker == nil {
			b.worker = new(statementContext)
		}
		ctx, b.err = b.worker.arm(ctx, g.answer.authority, nil)
	}
	if b.err == nil && b.lane != nil {
		b.err = b.lane.read(ctx, b)
	} else if b.err == nil {
		b.index, b.err = g.data.replicatedReadBarrier(ctx, g.plan.groups[b.group], g.answer.authority, false)
	}
	if b.worker != nil {
		b.worker = b.worker.disarm()
	}
	b.lane = nil
	b.ctx = nil
	g.answer.wg.Done()
}

func (g *liveGraphCatalog) remember(q graphwalk.Route, path []uint32, cost int64) {
	a := &g.answer
	// A path and its cost can use the same search in one projection.
	if a.pending && a.query == q {
		return
	}
	// Keep other answers only when this search ran on exactly the
	// previously validated cut. A newly visited group changes the cut.
	size := len(q.Weight) + len(q.Filter) + len(q.Value)
	if a.ready && a.confirmed && g.last < 0 && a.authority == g.req.Authority && a.prior < len(a.older) && size <= len(a.key)-a.keyEnd && len(path) <= len(a.path)-a.pathEnd {
		a.older[a.prior] = a.routeMemo
		a.prior++
	} else {
		a.prior, a.keyEnd, a.pathEnd = 0, 0, 0
	}
	a.ready, a.pending, a.used = false, false, false
	if len(path) > len(a.path) || len(g.applied) > len(a.applied) || size > len(a.key) || g.plan.definition.Predicate != "" {
		return
	}
	a.authority = g.req.Authority
	buf := a.key[a.keyEnd:]
	a.keyEnd += size
	for _, field := range []*string{&q.Weight, &q.Filter, &q.Value} {
		n := copy(buf, *field)
		*field = byteview.String(buf[:n])
		buf = buf[n:]
	}
	a.query = q
	a.start = a.pathEnd
	a.n = copy(a.path[a.start:], path)
	a.pathEnd += a.n
	if q.Edges {
		for i := 1; i < a.n; i++ {
			a.edges[a.start+i] = g.frontier.RouteEdge(i)
		}
	}
	a.cost = cost
	copy(a.applied[:], g.applied)
	a.pending = true
}

// A previously validated answer was true before this statement began.
// Fresh barriers at exactly those indexes prove that it was still true at
// statement start, even when the barriers complete in different orders.
func (g *liveGraphCatalog) repeat(ctx context.Context, q graphwalk.Route) (bool, error) {
	a := &g.answer
	if !a.ready {
		return false, nil
	}
	if g.s.flag.Canceled() {
		return false, query.ErrCanceled
	}
	if a.confirmed {
		return a.used && a.query == q, ctx.Err()
	}
	if g.last >= 0 {
		return false, nil
	}
	auth := g.s.authority
	if x, ok := serviceauthz.FromContext(ctx); ok {
		auth = x
	}
	if auth != a.authority {
		return false, nil
	}
	if err := g.charge(g.frontier.Bytes()); err != nil {
		return false, err
	}
	hit := a.query == q
	if !hit {
		for i := range a.prior {
			if a.older[i].query == q {
				a.routeMemo, a.older[i] = a.older[i], a.routeMemo
				hit = true
				break
			}
		}
	}
	// Never speculate on absent endpoints. Read each edge owner's first
	// page under its own strong read in place of its data-free barrier.
	parallel := !hit && a.n > 0 && q.Src == a.query.Src && q.Dst == a.query.Dst && q.Src != q.Dst && g.canFetchEdges()
	n := 0
	for i := range g.applied {
		if a.applied[i] == 0 {
			continue
		}
		a.tasks[n] = graphBarrier{owner: g, ctx: ctx, group: i, worker: a.tasks[n].worker}
		if parallel && i >= g.plan.edgeBase && i < g.plan.edgeBase+g.plan.edge.manifest.ShardCount() {
			g.setLane(n, i, q.Src, 0)
		}
		n++
	}
	if n == 0 {
		return false, nil
	}
	a.dispatch(n)
	changed := false
	for i := 0; i < n; i++ {
		b := &a.tasks[i]
		if b.err != nil {
			err := b.err
			b.err = nil
			return false, err
		}
		if b.index != a.applied[b.group] {
			changed = true
		}
	}
	if changed {
		a.ready = false
		return false, nil
	}
	copy(g.applied, a.applied[:])
	g.req.Authority = auth
	// A different route can use the same validated cut, but must fetch its
	// own pages. Each response must match the exact floor. A newly visited
	// group sets g.last, restoring normal end-of-statement validation.
	a.confirmed = true
	a.used = hit
	a.parallel, a.first = parallel, parallel
	return a.used, ctx.Err()
}

func (g *liveGraphCatalog) RouteEdge(i int) int64 {
	if g.answer.used {
		return g.answer.edges[g.answer.start+i]
	}
	return g.frontier.RouteEdge(i)
}

func (g *liveGraphCatalog) close() {
	if g == nil {
		return
	}
	for i := range g.answer.tasks {
		if c := g.answer.tasks[i].worker; c != nil {
			c.close()
		}
	}
	_ = g.nameIdx.Close()
	clear(g.names)
	g.names = nil
}
