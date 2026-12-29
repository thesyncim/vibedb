package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// A page bounds one reply, regardless of vertex degree.
const graphPageBytes = 64 << 10

func (s *postgresSession) graphBudget() int64 {
	if s.intermediate == 0 {
		return query.DefaultIntermediateBytes
	}
	return s.intermediate
}

type liveGraphPlan struct {
	edgeKey         string
	definition      driver.SessionGraphDefinition
	vertices, edges graphprobe.Probe
	generation      uint64
	vertex, edge    replicatedTableResolvePrep
	groups          []ReplicatedRoute
	edgeBase        int
	routeBytes      int64
	adjacency       graphAdjacency
}

// One workspace per interested session, shared across statements and names.
// The cached plan contains routes and column paths only. No data snapshot or
// adjacency survives the statement.
type liveGraphCatalog struct {
	answer         graphAnswer
	s              *postgresSession
	data           *ReplicatedExecutor
	nameIdx        bytemap.Table[uint32]
	names          []driver.SessionGraphDefinition
	plan           liveGraphPlan
	lease          catalogLease
	active         string
	applied        []uint64
	last           int
	pageBytes      int64
	resume         [replication.MaxMutationKeyBytes]byte
	count          uint32
	counted        bool
	frontier       graphwalk.Frontier
	projection     graphwalk.Projection
	adjacent       graphprobe.Probe // the route's adjacency probe, if covered
	memoryMark     int64
	cached         bool
	src, dst, hops uint32
	found          bool
	rbacReqs       [2]driver.RBACRequirement
	req            shardservice.ShardRequest
	ids            [graphwalk.Batch * 4]byte
	direct         shardservice.DirectSQLTarget
	result         shardservice.GraphReadResult
}

func (g *liveGraphCatalog) check(ctx context.Context, d driver.SessionGraphDefinition) error {
	if err := g.s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return err
	}
	g.rbacReqs[0] = driver.RBACRequirement{Table: d.Vertices, Priv: uint8(sqlast.PrivSelect)}
	g.rbacReqs[1] = driver.RBACRequirement{Table: d.Edges, Priv: uint8(sqlast.PrivSelect)}
	return g.s.checkSelectRBAC(ctx, g.rbacReqs[:])
}

func graphColumn(t driver.TableInfo, path string) bool {
	for _, c := range t.Columns {
		if c.Path == path {
			return c.Types == sqlast.TypeInteger && (c.Required || path == t.PrimaryKey)
		}
	}
	return false
}

func (snap *Snapshot) planLiveGraph(d driver.SessionGraphDefinition, budget int64) (liveGraphPlan, error) {
	var p liveGraphPlan
	if snap == nil {
		return p, ErrNoCatalog
	}
	v, vok := snap.lookupDeclaration(d.Vertices)
	e, eok := snap.lookupDeclaration(d.Edges)
	if !vok || !eok {
		return p, driver.ErrTableNotFound
	}
	if len(v.PrimaryKeys) != 1 || len(e.PrimaryKeys) != 1 || d.VertexKey != "" && d.VertexKey != v.PrimaryKey || d.EdgeKey != "" && d.EdgeKey != e.PrimaryKey ||
		!graphColumn(v, v.PrimaryKey) || !graphColumn(e, d.Source) || !graphColumn(e, d.Target) {
		return p, errors.New("gateway: expected scalar primary keys and non-null integer graph endpoints")
	}
	var src, dst bool
	for _, fk := range e.ForeignKeys {
		if len(fk.Columns) == 1 && fk.RefTable == v.Name && (len(fk.RefColumns) == 0 || len(fk.RefColumns) == 1 && fk.RefColumns[0] == v.PrimaryKey) {
			src = src || fk.Columns[0] == d.Source
			dst = dst || fk.Columns[0] == d.Target
		}
	}
	if !src || !dst {
		return p, driver.ErrInvalidForeignKey
	}
	indexes := snap.Indexes(e.Name)
	indexed := false
	for i := 0; i < indexes.Len(); i++ {
		idx, _ := indexes.At(i)
		if idx.Ready() && idx.Flags&(IndexLocal|IndexTin) == IndexLocal && idx.PathCount == 1 && idx.Paths[0] == d.Source {
			indexed = true
			break
		}
	}
	if !indexed {
		return p, errors.New("gateway: a replicated graph needs a ready local exact index on the source column")
	}
	p.vertex, vok = snap.replicatedTableResolvePrepFor([]byte(v.Name))
	p.edge, eok = snap.replicatedTableResolvePrepFor([]byte(e.Name))
	if !vok || !eok {
		return p, ErrReplicatedRoute
	}
	vSchema, eSchema := snap.declaredTableSchema(d.Vertices), snap.declaredTableSchema(d.Edges)
	source, srcOK := eSchema.FieldOrdinal(d.Source)
	target, dstOK := eSchema.FieldOrdinal(d.Target)
	if vSchema == nil || !srcOK || !dstOK || max(source, target) >= math.MaxUint16 {
		return p, ErrStaleGeneration
	}
	p.vertices = graphprobe.Probe{Relation: uint16(p.vertex.profile.Relation), SchemaHash: vSchema.Hash}
	p.edges = graphprobe.Probe{Relation: uint16(p.edge.profile.Relation), SchemaHash: eSchema.Hash, Source: uint16(source + 1), Target: uint16(target + 1)}
	p.edgeKey = e.PrimaryKey
	p.edges.Predicate = byteview.Bytes(d.Predicate)
	p.definition, p.generation = d, snap.Generation()
	if p.vertex.manifest == nil || p.edge.manifest == nil {
		return p, ErrReplicatedRoute
	}
	n := p.vertex.manifest.ShardCount()
	if p.edge.specName != p.vertex.specName {
		n += p.edge.manifest.ShardCount()
	}
	adj, adjPrep := snap.planAdjacency(e, d)
	if adj.ready && adjPrep.specName != p.vertex.specName && adjPrep.specName != p.edge.specName {
		n += adjPrep.manifest.ShardCount()
	}
	const groupBytes = int64(unsafe.Sizeof(ReplicatedRoute{}) + ServingReplicaCount*unsafe.Sizeof(ReplicatedEndpoint{}) + 8)
	p.routeBytes = int64(n) * groupBytes
	if budget >= 0 && p.routeBytes >= budget {
		return p, driver.ErrGraphLimit
	}
	p.groups = make([]ReplicatedRoute, 0, n)
	preps := []*replicatedTableResolvePrep{&p.vertex, &p.edge, &adjPrep}
	if !adj.ready {
		preps = preps[:2]
	}
	for i, prep := range preps {
		switch {
		case i == 1 && prep.specName == p.vertex.specName:
			continue
		case i == 1:
			p.edgeBase = len(p.groups)
		case i == 2 && prep.specName == p.vertex.specName:
			adj.base = 0
			continue
		case i == 2 && prep.specName == p.edge.specName:
			adj.base = p.edgeBase
			continue
		case i == 2:
			adj.base = len(p.groups)
		}
		if prep.manifest == nil || prep.manifest.ShardCount() == 0 {
			return p, ErrReplicatedRoute
		}
		for j := 0; j < prep.manifest.ShardCount(); j++ {
			m, ok := prep.manifest.ShardMetadataAt(j)
			route, found := snap.ResolveReplicatedRoute(prep.specName, m.ID, nil)
			if !ok || !found || route.AllocationGeneration != uint64(m.AllocationGeneration) || route.Command.OwnershipEpoch != uint64(m.Epoch) || route.Command.SchemaGeneration != prep.profile.SchemaGeneration {
				return p, ErrStaleGeneration
			}
			p.groups = append(p.groups, route)
		}
	}
	p.adjacency = adj
	return p, nil
}

func (g *liveGraphCatalog) lookupName(name string) (driver.SessionGraphDefinition, bool) {
	if g == nil {
		return driver.SessionGraphDefinition{}, false
	}
	idx, ok := g.nameIdx.GetString(name)
	if !ok {
		return driver.SessionGraphDefinition{}, false
	}
	return g.names[idx], true
}

func (g *liveGraphCatalog) hasName(name string) bool {
	return g != nil && g.nameIdx.HasString(name)
}

func (g *liveGraphCatalog) putName(d driver.SessionGraphDefinition) {
	if idx, ok := g.nameIdx.GetString(d.Name); ok {
		g.names[idx] = d
		return
	}
	g.nameIdx.PutString(d.Name, uint32(len(g.names)))
	g.names = append(g.names, d)
}

func (g *liveGraphCatalog) deleteName(name string) bool {
	idx, ok := g.nameIdx.DeleteString(name)
	if !ok {
		return false
	}
	last := len(g.names) - 1
	if int(idx) != last {
		moved := g.names[last]
		g.names[idx] = moved
		g.nameIdx.PutString(moved.Name, idx)
	}
	g.names[last] = driver.SessionGraphDefinition{}
	g.names = g.names[:last]
	return true
}

func (g *liveGraphCatalog) LookupGraph(ctx context.Context, name string) (query.GraphReader, error) {
	if g.active != "" {
		if name != g.active {
			return nil, errors.New("gateway: use one live graph per statement")
		}
		return g, nil
	}
	d, isTemp := g.lookupName(name)
	if g.s.state != driver.SessionIdle || g.s.distTx != nil || g.s.readPolicy != shardservice.ReadStrong {
		if !isTemp {
			if g.s.backend != nil && g.s.backend.Executor != nil && g.s.backend.Executor.catalog != nil {
				if _, ok := g.s.backend.Executor.catalog.Current().PropertyGraph(name); !ok {
					return nil, nil
				}
			} else {
				return nil, nil
			}
		}
		return nil, errors.New("gateway: a live graph requires a strong autocommit read")
	}
	g.lease = g.s.backend.Executor.catalog.pinCurrent()
	snap := g.lease.snapshot
	if snap == nil {
		g.lease.release()
		g.lease = catalogLease{}
		return nil, ErrNoCatalog
	}
	if isTemp {
		if err := g.check(ctx, d); err != nil {
			g.lease.release()
			g.lease = catalogLease{}
			return nil, err
		}
		if g.plan.generation != snap.Generation() || g.plan.definition != d {
			p, err := snap.planLiveGraph(d, g.s.graphBudget())
			if err != nil {
				g.lease.release()
				g.lease = catalogLease{}
				return nil, err
			}
			g.answer.ready = false
			clear(g.answer.lanes[:])
			g.plan = p
		}
	} else {
		plan, found, err := snap.cachedLiveGraphPlan(name, g.s.graphBudget())
		if !found {
			g.lease.release()
			g.lease = catalogLease{}
			return nil, nil
		}
		if err != nil {
			g.lease.release()
			g.lease = catalogLease{}
			return nil, err
		}
		if err := g.check(ctx, plan.definition); err != nil {
			g.lease.release()
			g.lease = catalogLease{}
			return nil, err
		}
		if g.plan.generation != snap.Generation() || g.plan.definition != plan.definition {
			g.answer.ready = false
			clear(g.answer.lanes[:])
			g.plan = plan
		}
	}
	if cap(g.applied) < len(g.plan.groups) {
		g.applied = make([]uint64, len(g.plan.groups))
	}
	g.applied = g.applied[:len(g.plan.groups)]
	clear(g.applied)
	g.last, g.counted = -1, false
	g.pageBytes = graphPageBytes
	g.frontier.Limit = -1
	if limit := g.s.graphBudget(); limit >= 0 {
		available := limit - g.plan.routeBytes
		if available < 1024 {
			return nil, driver.ErrGraphLimit
		}
		g.pageBytes = min(g.pageBytes, available/2)
		g.frontier.Limit = available - g.pageBytes
	}
	if !g.lanesFit() {
		clear(g.answer.lanes[:])
	}
	g.frontier.Trim()
	if g.frontier.Charge == nil {
		g.frontier.Charge = g.charge
	}

	g.cached, g.count, g.memoryMark = false, 0, 0
	g.active = name
	return g, nil
}

func (g *liveGraphCatalog) charge(frontier int64) error {
	return g.s.statementMemory().RaiseOwned(&g.memoryMark, g.plan.routeBytes+g.pageBytes+frontier)
}

func (g *liveGraphCatalog) finish() {
	g.lease.release()
	g.lease = catalogLease{}
	g.answer.pending, g.answer.used, g.answer.confirmed = false, false, false
	g.active = ""
	g.result.Trim()
	g.frontier.Finish()
}

// The last first-time quorum probe supplies the common linearization point. All
// prior reads of its group returned that same applied index. Every other
// observed group must still have that index at a subsequent quorum barrier.
// A concurrent mutation (even an unrelated one) can force a retry. Never
// report a negative traversal or emit a partial scalar on a failed check.
func (g *liveGraphCatalog) validate(ctx context.Context) error {
	for i, old := range g.applied {
		if old == 0 || i == g.last || g.answer.confirmed && g.last < 0 {
			continue
		}
		now, err := g.data.replicatedReadBarrier(ctx, g.plan.groups[i], g.req.Authority, false)
		if err != nil {
			return err
		}
		if now != old {
			return driver.ErrTransactionConflict
		}
	}
	if g.s.backend.Executor.catalog.Current() != g.lease.snapshot {
		return ErrStaleGeneration
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.answer.pending {
		g.answer.ready = true
	}
	return nil
}

func (g *liveGraphCatalog) read(ctx context.Context, i int, probe graphprobe.Probe) (graphprobe.Page, error) {
	if g.answer.used {
		g.answer.used = false
		g.answer.ready = false
	}
	if g.s.flag.Canceled() {
		return graphprobe.Page{}, query.ErrCanceled
	}
	if err := ctx.Err(); err != nil {
		return graphprobe.Page{}, err
	}
	limit := g.pageBytes
	if probe.Source == 0 {
		limit = 128
	} else if g.answer.parallel {
		limit /= 2
	}
	if err := g.charge(g.frontier.Bytes()); err != nil {
		return graphprobe.Page{}, err
	}
	g.direct.Graph = &g.result
	var applied uint64
	page, err := g.readPage(ctx, i, probe, g.applied[i], limit, &g.req, &g.direct, &applied)
	if err != nil {
		return graphprobe.Page{}, err
	}
	if g.applied[i] == 0 {
		g.applied[i], g.last = applied, i
	}
	return page, nil
}

// readPage writes only to the caller's lane. A zero floor always
// requests a fresh linearizable read from the owner.
func (g *liveGraphCatalog) readPage(ctx context.Context, i int, probe graphprobe.Probe, floor uint64, limit int64, req *shardservice.ShardRequest, direct *shardservice.DirectSQLTarget, applied *uint64) (graphprobe.Page, error) {
	route := g.plan.groups[i]

	req.Authority = g.s.authority
	req.GraphRead = probe
	req.Distribution, req.Shard = route.Distribution, route.Shard
	req.AllocationGeneration = distribution.ShardAllocationGeneration(route.AllocationGeneration)
	req.RoutingVersion = distribution.RoutingVersion(route.Command.RoutingVersion)
	req.OwnershipEpoch = distribution.OwnershipEpoch(route.Command.OwnershipEpoch)
	req.ExecutionMode, req.ReadPolicy = shardservice.ExecutionReadOnly, shardservice.ReadStrong
	// Reuse a quorum result only within this statement. The floor stops a
	// lagging member, and the equality check below rejects newer cuts.
	req.ReadAppliedFloor = floor
	if req.ReadAppliedFloor != 0 {
		req.ReadPolicy = shardservice.ReadFollower
	}

	req.MaxRows, req.MaxResultBytes = 1, uint64(limit)
	resp, err := g.data.querySQLDirect(ctx, route, req, direct, applied)
	if err != nil {
		return graphprobe.Page{}, err
	}
	if *applied == 0 || floor != 0 && *applied != floor {
		return graphprobe.Page{}, driver.ErrTransactionConflict
	}
	page, err := resp.GraphPage()
	if err != nil {
		return graphprobe.Page{}, err
	}
	if len(page.IDs)+len(page.Next) > int(limit)-64 {
		return graphprobe.Page{}, graphprobe.ErrPage
	}
	if len(page.Next) > 0 {
		if probe.Source == 0 || 4*int(page.Skip) >= len(probe.IDs) || page.Skip == 0 && bytes.Compare(page.Next, probe.Start) <= 0 {
			return graphprobe.Page{}, graphprobe.ErrPage
		}
	}
	return page, nil
}

func (g *liveGraphCatalog) NodeCount() uint32 { return g.count }

func (g *liveGraphCatalog) NodeCountContext(ctx context.Context) (uint32, error) {
	if !g.counted {
		var n uint64
		for i := 0; i < g.plan.vertex.manifest.ShardCount(); i++ {
			page, err := g.read(ctx, i, g.plan.vertices)
			ids := page.IDs
			if err != nil {
				return 0, err
			}
			if len(ids) != 4 {
				return 0, ErrReplicatedRoute
			}
			n += uint64(binary.LittleEndian.Uint32(ids))
			if n > math.MaxUint32 {
				return 0, driver.ErrGraphLimit
			}
		}
		g.count, g.counted = uint32(n), true
	}
	return g.count, nil
}

// Route vertices by their primary key. Edge rows, in contrast, are usually
// placed by service ID, so every edge group may have matches for an origin.
func (g *liveGraphCatalog) owner(n uint32) (int, error) {
	v := &g.plan.vertex
	if v.manifest.ShardCount() == 1 {
		return 0, nil
	}
	var buf [10]byte
	value, err := distribution.NewNumber(byteview.String(strconv.AppendUint(buf[:0], uint64(n), 10)))
	if err != nil {
		return 0, err
	}
	point, err := v.mapper.PointFor([]distribution.Scalar{value})
	if err != nil {
		return 0, err
	}
	target, ok := v.manifest.ResolvePointTarget(point)
	if !ok {
		return 0, ErrReplicatedRoute
	}
	i, _ := manifestShardOrdinal(v.manifest, target.Shard)
	if i < 0 {
		return 0, ErrReplicatedRoute
	}
	return i, nil
}

func (g *liveGraphCatalog) Endpoints(ctx context.Context, a, b uint32) (bool, error) {
	// A successful route proves both endpoints existed. Only use that
	// proof after this statement has confirmed the exact same group cuts.
	// An empty path cannot distinguish a missing endpoint from no route.
	prior := &g.answer
	if prior.confirmed && prior.ready && prior.n > 0 &&
		((prior.query.Src == a && prior.query.Dst == b) || (prior.query.Src == b && prior.query.Dst == a)) {
		return true, ctx.Err()
	}
	first, err := g.owner(a)
	if err != nil {
		return false, err
	}
	last, err := g.owner(b)
	if err != nil {
		return false, err
	}
	ids := binary.LittleEndian.AppendUint32(g.ids[:0], a)
	if a != b {
		ids = binary.LittleEndian.AppendUint32(ids, b)
	}
	for len(ids) > 0 {
		n := len(ids)
		if first != last {
			n = 4
		}
		probe := g.plan.vertices
		probe.IDs = ids[:n]
		page, err := g.read(ctx, first, probe)
		got := page.IDs
		if err != nil {
			return false, err
		}
		if len(got) > n {
			return false, ErrReplicatedRoute
		}
		if len(got) < n {
			return false, nil
		}
		if !bytes.Equal(got, ids[:n]) {
			return false, ErrReplicatedRoute
		}
		ids = ids[n:]
		first = last
	}
	return true, nil
}

func (g *liveGraphCatalog) Distance(ctx context.Context, src, dst uint32) (uint32, bool, error) {
	// A projection can request distance and reachability for the same
	// pair. Share the completed walk only within this statement's cut.
	if g.cached && src == g.src && dst == g.dst {
		return g.hops, g.found, ctx.Err()
	}
	hops, found, err := g.walk(ctx, src, dst)
	if err == nil {
		g.cached, g.src, g.dst, g.hops, g.found = true, src, dst, hops, found
	}
	return hops, found, err
}

func (g *liveGraphCatalog) walk(ctx context.Context, src, dst uint32) (uint32, bool, error) {
	ok, err := g.Endpoints(ctx, src, dst)
	if err != nil || !ok || src == dst {
		return 0, ok, err
	}
	w := &g.frontier
	w.Reset()
	if err := w.Enqueue(src); err != nil {
		return 0, false, err
	}
	probe := g.plan.edges
	var depth uint32
	for head := 0; head < len(w.Queue); {
		depth++
		for end := len(w.Queue); head < end; {
			stop := min(head+graphwalk.Batch, end)
			if g.plan.adjacency.ready {
				found, err := g.expandOwners(ctx, w.Queue[head:stop], dst)
				if err != nil {
					return 0, false, err
				}
				if found {
					return depth, true, nil
				}
				head = stop
				continue
			}
			probe.IDs = g.ids[:0]
			for _, v := range w.Queue[head:stop] {
				probe.IDs = binary.LittleEndian.AppendUint32(probe.IDs, v)
			}
			head = stop
			for i := g.plan.edgeBase; i < g.plan.edgeBase+g.plan.edge.manifest.ShardCount(); i++ {
				found, err := g.expand(ctx, i, probe, dst)
				if err != nil {
					return 0, false, err
				}
				if found {
					return depth, true, nil
				}
			}
		}
	}
	return 0, false, nil
}

// A continuation is scoped to one owner and its applied index. The next
// request can overwrite its predecessor's receive arena, so retain just the
// bounded primary key and advance the slice of input IDs in place.
func (g *liveGraphCatalog) expand(ctx context.Context, i int, probe graphprobe.Probe, dst uint32) (bool, error) {
	for {
		page, err := g.read(ctx, i, probe)
		if err != nil {
			return false, err
		}
		if graphwalk.Contains(page.IDs, dst) {
			return true, nil
		}
		for ids := page.IDs; len(ids) > 0; ids = ids[4:] {
			if err := g.frontier.Enqueue(binary.LittleEndian.Uint32(ids)); err != nil {
				return false, err
			}
		}
		if len(page.Next) == 0 {
			return false, nil
		}
		probe.Start = append(g.resume[:0], page.Next...)
		probe.IDs = probe.IDs[4*int(page.Skip):]
	}
}

// Route uses the same ownership checks, quorum fences and page budget as
// Distance. Each probe expands one settled vertex, across all edge owners.
func (g *liveGraphCatalog) Route(ctx context.Context, q graphwalk.Route) ([]uint32, int64, bool, error) {
	schema := g.lease.snapshot.declaredTableSchema(g.plan.definition.Edges)
	p, err := driver.GraphProjection(schema, q, g.plan.edgeKey)
	if err != nil {
		return nil, 0, false, err
	}
	p.Blocks = p.Weight != 0
	p.Predicate = g.plan.edges.Predicate
	g.projection = p
	g.adjacent = g.plan.adjacency.project(schema, p)
	defer func() {
		g.answer.parallel = false
		g.answer.first = false
		g.projection = graphwalk.Projection{}
		g.adjacent = graphprobe.Probe{}
		g.req.GraphRead = graphprobe.Probe{}
	}()
	if hit, err := g.repeat(ctx, q); err != nil {
		return nil, 0, false, err
	} else if hit {
		a := &g.answer
		return a.path[a.start : a.start+a.n], a.cost, a.n != 0, nil
	}
	path, cost, found, err := g.frontier.Search(ctx, g, q)
	if err == nil {
		g.remember(q, path, cost)
	}
	return path, cost, found, err
}

func (g *liveGraphCatalog) ExpandRoute(ctx context.Context, id uint32) error {
	if g.adjacent.Target != 0 {
		return g.expandAdjacent(ctx, id)
	}
	a := &g.answer
	if a.parallel {
		if g.s.flag.Canceled() {
			return query.ErrCanceled
		}
		if !a.first {
			if err := g.fetchEdges(ctx, id); err != nil {
				return err
			}
		}
		a.first = false
	}
	for i := g.plan.edgeBase; i < g.plan.edgeBase+g.plan.edge.manifest.ShardCount(); i++ {
		probe := g.plan.edges
		probe.Projection = g.projection
		probe.IDs = binary.LittleEndian.AppendUint32(g.ids[:0], id)
		prefetched := a.parallel
		for {
			var page graphprobe.Page
			if prefetched {
				page = a.lanes[i].page()
				prefetched = false
			} else {
				var err error
				page, err = g.read(ctx, i, probe)
				if err != nil {
					return err
				}
			}
			done, err := g.frontier.RelaxPage(page.IDs, probe.Weight != 0)
			if done || err != nil {
				return err
			}
			if len(page.Next) == 0 {
				break
			}
			probe.Start = append(g.resume[:0], page.Next...)
		}
	}
	return nil
}
