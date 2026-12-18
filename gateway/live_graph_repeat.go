package gateway

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Cache one short answer, never rows, snapshots, or a read permit. Limits
// here only control reuse. Longer paths and larger clusters walk normally.
type graphAnswer struct {
	query                graphwalk.Route
	key                  [192]byte
	path                 [32]uint32
	edges                [32]int64
	n                    int
	cost                 int64
	applied              [8]uint64
	authority            serviceauthz.Authority
	ready, pending, used bool
	confirmed            bool // all nonzero floors were revalidated together this statement
	tasks                [8]graphBarrier
	wg                   sync.WaitGroup
}

type graphBarrier struct {
	owner  *liveGraphCatalog
	worker *statementContext
	ctx    context.Context
	group  int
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
	if b.err == nil {
		b.index, b.err = g.data.replicatedReadBarrier(ctx, g.plan.groups[b.group], g.answer.authority, false)
	}
	if b.worker != nil {
		b.worker = b.worker.disarm()
	}
	b.ctx = nil
	g.answer.wg.Done()
}

func (g *liveGraphCatalog) remember(q graphwalk.Route, path []uint32, cost int64) {
	a := &g.answer
	a.ready, a.pending, a.used = false, false, false
	if len(path) > len(a.path) || len(g.applied) > len(a.applied) || len(q.Weight)+len(q.Filter)+len(q.Value) > len(a.key) || g.plan.definition.Predicate != "" {
		return
	}
	a.authority = g.req.Authority
	buf := a.key[:]
	for _, field := range []*string{&q.Weight, &q.Filter, &q.Value} {
		n := copy(buf, *field)
		*field = byteview.String(buf[:n])
		buf = buf[n:]
	}
	a.query = q
	a.n = copy(a.path[:], path)
	if q.Edges {
		for i := 1; i < a.n; i++ {
			a.edges[i] = g.frontier.RouteEdge(i)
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
	n := 0
	for i := range g.applied {
		if a.applied[i] == 0 {
			continue
		}
		a.tasks[n] = graphBarrier{owner: g, ctx: ctx, group: i, worker: a.tasks[n].worker}
		n++
	}
	if n == 0 {
		return false, nil
	}
	a.wg.Add(n)
	for i := 1; i < n; i++ {
		globalScatterWorkerPool.submit(&a.tasks[i])
	}
	a.tasks[0].run()
	a.wg.Wait()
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
	a.used = a.query == q
	return a.used, ctx.Err()
}

func (g *liveGraphCatalog) RouteEdge(i int) int64 {
	if g.answer.used {
		return g.answer.edges[i]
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
}
