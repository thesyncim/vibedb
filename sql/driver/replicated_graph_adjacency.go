//go:build !norepl

package driver

import (
	"context"
	"encoding/binary"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

// A source-partitioned adjacency is a non-unique global index on the edge
// source. Its entries are placed by the source alone and stored as
// tuple(source) || tuple(locator...), so every outgoing edge of a vertex lives
// in one contiguous key range on one owner. The locator carries the edge key,
// the destination and, optionally, a weight. A walk decodes them from the
// entry key itself and never decodes the edge row or the stored locator value.
//
// An adjacency probe uses the ordinary graph probe fields with locator
// ordinals instead of schema ordinals: Source is 1 (the single key column),
// Target, Edge and Weight are one-based locator positions, and SchemaHash is
// graphprobe.AdjacencyFence for the index incarnation.
type adjacencyLayout struct {
	locators             uint8
	target, weight, edge uint16
}

// graphAdjacency reports whether relation id is a global index relation that
// can serve g. It never falls back to another lane: a fence mismatch fails.
func (a *ReplicatedApply) graphAdjacency(cut *replicatedstate.DataReadCut, id replication.RelationID, g graphprobe.Probe) (adjacencyLayout, bool, error) {
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return adjacencyLayout{}, false, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return adjacencyLayout{}, false, err
	}
	base := a.database.catalog.getReplicatedShardStore()
	if base == nil || uint16(id) > base.RelationCount || cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return adjacencyLayout{}, false, ErrReplicatedApplyMismatch
	}
	rel := base.Relations[id-1]
	if rel.Kind != ReplicatedShardRelationGlobalIndex {
		return adjacencyLayout{}, false, nil
	}
	n := uint16(rel.LocatorCount)
	if rel.Unique || rel.KeyArity != 1 || rel.TupleVersion != distribution.CurrentTupleVersion ||
		g.SchemaHash != graphprobe.AdjacencyFence(rel.IndexID, rel.Incarnation) ||
		g.Source != 1 || g.Target == 0 || g.Target > n || g.Edge > n || g.Weight > n ||
		g.Filter != 0 || len(g.Value) != 0 || len(g.Predicate) != 0 || len(g.IDs) == 0 {
		return adjacencyLayout{}, false, ErrReplicatedApplyMismatch
	}
	return adjacencyLayout{locators: rel.LocatorCount, target: g.Target, weight: g.Weight, edge: g.Edge}, true, nil
}

// readAdjacency scans one key range per source. Entries are ordered by edge
// key within a source, and a continuation resumes at the first unread entry.
func (p *ReplicatedGraphProbe) readAdjacency(ctx context.Context, g graphprobe.Probe) (graphprobe.Page, error) {
	snap, ok := p.cut.Relation(p.relation)
	if !ok || snap == nil {
		return graphprobe.Page{}, ErrReplicatedApplyMismatch
	}
	if p.adjacent == nil {
		p.adjacent = p.acceptAdjacent
	}
	for ids := g.IDs; len(ids) > 0; ids = ids[4:] {
		if err := ctx.Err(); err != nil {
			return graphprobe.Page{}, err
		}
		raw := strconv.AppendUint(p.number[:0], uint64(binary.LittleEndian.Uint32(ids)), 10)
		prefix, valid := orderedkey.AppendNumber(p.prefix[:0], raw, orderedkey.Ascending)
		if !valid {
			return graphprobe.Page{}, errGraphID
		}
		// Ascending numbers end in a zero terminator, so the successor of
		// the prefix is the same bytes with the last one incremented.
		end := append(p.end[:0], prefix...)
		end[len(end)-1]++
		lower := prefix
		if len(g.Start) > 0 {
			if len(g.Start) <= len(prefix) || string(g.Start[:len(prefix)]) != string(prefix) {
				return graphprobe.Page{}, ErrReplicatedApplyMismatch
			}
			lower = g.Start
		}
		p.span = len(prefix)
		// Entries carry the locator in the key, so values are never decoded.
		err := snap.RangeBoundsKeysBuffer(lower, end, p.adjacent)
		if err == errPageFull {
			p.flushRecords()
			return graphprobe.Page{IDs: p.out, Next: p.key[:p.nextLen], Skip: uint16((len(g.IDs) - len(ids)) / 4)}, nil
		}
		if err != nil {
			return graphprobe.Page{}, err
		}
		g.Start = nil
	}
	p.flushRecords()
	return graphprobe.Page{IDs: p.out}, nil
}

func (p *ReplicatedGraphProbe) acceptAdjacent(key, _ []byte) error {
	p.probes++
	if p.probes&127 == 0 {
		if err := p.ctx.Err(); err != nil {
			return err
		}
	}
	if !p.cut.FullOwnership() && !p.cut.OwnsKey(p.relation, key) {
		return nil
	}
	if err := p.reserve(key); err != nil {
		return err
	}
	var target, weight uint64
	var edge int64
	rest := key[p.span:]
	for i := uint16(1); i <= uint16(p.layout.locators); i++ {
		n, ok := distribution.CanonicalTuplePrefixLen(rest, 1)
		if !ok {
			return ErrReplicatedApplyMismatch
		}
		frame := rest[:n]
		rest = rest[n:]
		var err error
		if i == p.layout.target {
			target, err = adjacencyUint(frame, 32, errGraphID)
		}
		if err == nil && i == p.layout.weight {
			weight, err = adjacencyUint(frame, 63, errGraphWeight)
		}
		if err == nil && i == p.layout.edge {
			edge, err = adjacencyInt(frame)
		}
		if err != nil {
			return err
		}
	}
	if len(rest) != 0 {
		return ErrReplicatedApplyMismatch
	}
	if p.layout.weight == 0 {
		weight = 1
	}
	p.emit(uint32(target), weight, edge)
	return nil
}

// Integers within 18 digits decode from their packed digit pairs. Wider
// values take the canonical decimal spelling, with the same range checks as
// the row lane.
func adjacencyUint(frame []byte, bits int, fail error) (uint64, error) {
	if v, ok := orderedkey.SmallInteger(byteview.String(frame)); ok {
		if v < 0 || uint64(v)>>bits != 0 {
			return 0, fail
		}
		return uint64(v), nil
	}
	var buf [48]byte
	c, text, _, err := orderedkey.DecodeComponent(buf[:0], frame, 0)
	if err != nil || c.Kind != orderedkey.KindNumber {
		return 0, fail
	}
	v, err := strconv.ParseUint(byteview.String(text[c.PayloadStart:c.PayloadEnd]), 10, bits)
	if err != nil {
		return 0, fail
	}
	return v, nil
}

func adjacencyInt(frame []byte) (int64, error) {
	if v, ok := orderedkey.SmallInteger(byteview.String(frame)); ok {
		return v, nil
	}
	var buf [48]byte
	c, text, _, err := orderedkey.DecodeComponent(buf[:0], frame, 0)
	if err != nil || c.Kind != orderedkey.KindNumber {
		return 0, errGraphEdgeID
	}
	v, err := strconv.ParseInt(byteview.String(text[c.PayloadStart:c.PayloadEnd]), 10, 64)
	if err != nil {
		return 0, errGraphEdgeID
	}
	return v, nil
}
