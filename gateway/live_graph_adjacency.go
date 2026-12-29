package gateway

import (
	"context"
	"encoding/binary"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/orderedkey"
)

// graphAdjacency is a ready, non-unique global index on the edge source.
// Its entries are placed by the source vertex alone, so a vertex's outgoing
// edges live on exactly one owner. The locator must carry the destination and
// the edge key, and may carry weight columns. Writes maintain it in the same
// distributed transaction as the edge row.
//
// A walk reads only the source's owner instead of every edge shard. Routes
// whose weight or filter the locator cannot answer, and graphs with an edge
// predicate, keep the per-shard row lane.
type graphAdjacency struct {
	ready    bool
	probe    graphprobe.Probe // Relation, fence, Source = 1, Target
	edge     uint16           // one-based locator ordinal of the edge key
	locators [distribution.KeyspaceWidth]string
	count    uint8
	base     int // first ordinal of the index's groups in plan.groups
	manifest *distribution.Manifest
	bits     uint8
}

func locatorOrdinal(m IndexMetadata, path string) uint16 {
	for i := uint8(0); i < m.LocatorCount; i++ {
		if m.LocatorPaths[i] == path {
			return uint16(i) + 1
		}
	}
	return 0
}

// planAdjacency selects the first eligible adjacency index of the edge table.
// A missing or unusable index leaves the row lane in place.
func (snap *Snapshot) planAdjacency(e driver.TableInfo, d driver.SessionGraphDefinition) (graphAdjacency, replicatedTableResolvePrep) {
	if d.Predicate != "" {
		return graphAdjacency{}, replicatedTableResolvePrep{}
	}
	indexes := snap.Indexes(e.Name)
	for i := 0; i < indexes.Len(); i++ {
		idx, _ := indexes.At(i)
		if !idx.Ready() || !idx.Global() || idx.Flags&IndexUnique != 0 || idx.PathCount != 1 || idx.Paths[0] != d.Source {
			continue
		}
		target, edge := locatorOrdinal(idx, d.Target), locatorOrdinal(idx, e.PrimaryKey)
		if target == 0 || edge == 0 {
			continue
		}
		prep, ok := snap.replicatedTableResolvePrepFor([]byte(idx.Relation))
		if !ok || prep.manifest == nil || prep.manifest.ShardCount() == 0 || prep.mapper == nil ||
			prep.mapper.Arity() != 1 || prep.profile.Relation == 0 {
			continue
		}
		a := graphAdjacency{
			ready: true, edge: edge, count: idx.LocatorCount,
			locators: idx.LocatorPaths, manifest: prep.manifest, bits: prep.mapper.VirtualBucketBits(),
			probe: graphprobe.Probe{
				Relation: uint16(prep.profile.Relation), SchemaHash: graphprobe.AdjacencyFence(idx.IndexID, idx.Incarnation),
				Source: 1, Target: target,
			},
		}
		return a, prep
	}
	return graphAdjacency{}, replicatedTableResolvePrep{}
}

// project maps a row projection to locator ordinals. A zero Target means the
// locator cannot answer the projection exactly.
func (a *graphAdjacency) project(schema *store.Schema, p graphwalk.Projection) graphprobe.Probe {
	if !a.ready || p.Filter != 0 || len(p.Predicate) != 0 || len(p.Value) != 0 {
		return graphprobe.Probe{}
	}
	probe := a.probe
	if p.Edge != 0 {
		probe.Edge = a.edge
	}
	if p.Weight != 0 {
		f, ok := schema.FieldAt(int(p.Weight) - 1)
		if !ok {
			return graphprobe.Probe{}
		}
		for i := uint8(0); i < a.count; i++ {
			if a.locators[i] == f.Path {
				probe.Weight = uint16(i) + 1
			}
		}
		if probe.Weight == 0 {
			return graphprobe.Probe{}
		}
		probe.Blocks = p.Blocks
	}
	return probe
}

// owner maps a source vertex to the group that holds its adjacency without
// building scalars: the placement hash covers the canonical tuple bytes.
func (a *graphAdjacency) owner(n uint32) (int, error) {
	if a.manifest.ShardCount() == 1 {
		return a.base, nil
	}
	var digits [10]byte
	// The encoder reserves 12 bytes plus one per digit pair up front.
	var tuple [24]byte
	key, ok := orderedkey.AppendNumber(tuple[:0], strconv.AppendUint(digits[:0], uint64(n), 10), orderedkey.Ascending)
	if !ok {
		return 0, ErrReplicatedRoute
	}
	point, _, ok := distribution.NativePointForEncodedTuplePrefix(key, 1, a.bits)
	if !ok {
		return 0, ErrReplicatedRoute
	}
	target, ok := a.manifest.ResolvePointTarget(point)
	if !ok {
		return 0, ErrReplicatedRoute
	}
	return a.base + target.ManifestOrdinal, nil
}

// expandOwners groups one frontier batch by adjacency owner and sends each
// owner only its own sources, in first-seen owner order.
func (g *liveGraphCatalog) expandOwners(ctx context.Context, batch []uint32, dst uint32) (bool, error) {
	var owners [graphwalk.Batch]int32
	for i, v := range batch {
		o, err := g.plan.adjacency.owner(v)
		if err != nil {
			return false, err
		}
		owners[i] = int32(o)
	}
	probe := g.plan.adjacency.probe
	for i := range batch {
		o := owners[i]
		if o < 0 {
			continue
		}
		probe.IDs, probe.Start = g.ids[:0], nil
		for j := i; j < len(batch); j++ {
			if owners[j] == o {
				probe.IDs = binary.LittleEndian.AppendUint32(probe.IDs, batch[j])
				owners[j] = -1
			}
		}
		found, err := g.expand(ctx, int(o), probe, dst)
		if found || err != nil {
			return found, err
		}
	}
	return false, nil
}

// expandAdjacent relaxes one settled vertex from its single adjacency owner.
func (g *liveGraphCatalog) expandAdjacent(ctx context.Context, id uint32) error {
	i, err := g.plan.adjacency.owner(id)
	if err != nil {
		return err
	}
	probe := g.adjacent
	probe.IDs = binary.LittleEndian.AppendUint32(g.ids[:0], id)
	for {
		page, err := g.read(ctx, i, probe)
		if err != nil {
			return err
		}
		done, err := g.frontier.RelaxPage(page.IDs, probe.Weight != 0)
		if done || err != nil || len(page.Next) == 0 {
			return err
		}
		probe.Start = append(g.resume[:0], page.Next...)
	}
}
