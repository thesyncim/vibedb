package replread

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

// AdjacencyLayout describes the locator positions inside a source-partitioned
// adjacency global index entry.
type AdjacencyLayout struct {
	Locators             uint8
	Target, Weight, Edge uint16
}

// validateGraphAdjacency reports whether relation id is a global index relation
// that can serve g. It never falls back to another lane: a fence mismatch fails.
func validateGraphAdjacency(host GraphHost, cut *replicatedstate.DataReadCut, id replication.RelationID, g graphprobe.Probe) (AdjacencyLayout, bool, error) {
	errs := host.Errors()
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return AdjacencyLayout{}, false, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return AdjacencyLayout{}, false, err
	}
	rel, schemaGen, count, ok := host.RelationDescriptorAt(uint16(id))
	if !ok || uint16(id) > count || cut.Fence().Binding.SchemaGeneration != schemaGen {
		return AdjacencyLayout{}, false, errs.Mismatch
	}
	if rel.Kind != RelationKindGlobalIndex {
		return AdjacencyLayout{}, false, nil
	}
	n := uint16(rel.LocatorCount)
	if rel.Unique || rel.KeyArity != 1 || rel.TupleVersion != distribution.CurrentTupleVersion ||
		g.SchemaHash != graphprobe.AdjacencyFence(rel.IndexID, rel.Incarnation) ||
		g.Source != 1 || g.Target == 0 || g.Target > n || g.Edge > n || g.Weight > n ||
		g.Filter != 0 || len(g.Value) != 0 || len(g.Predicate) != 0 || len(g.IDs) == 0 {
		return AdjacencyLayout{}, false, errs.Mismatch
	}
	return AdjacencyLayout{Locators: rel.LocatorCount, Target: g.Target, Weight: g.Weight, Edge: g.Edge}, true, nil
}

// readAdjacency scans one key range per source. Entries are ordered by edge
// key within a source, and a continuation resumes at the first unread entry.
func (p *GraphProbe) readAdjacency(ctx context.Context, g graphprobe.Probe) (graphprobe.Page, error) {
	errs := p.host.Errors()
	snap, ok := p.cut.Relation(p.relation)
	if !ok || snap == nil {
		return graphprobe.Page{}, errs.Mismatch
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
			return graphprobe.Page{}, errs.GraphID
		}
		end := append(p.end[:0], prefix...)
		end[len(end)-1]++
		lower := prefix
		if len(g.Start) > 0 {
			if len(g.Start) <= len(prefix) || string(g.Start[:len(prefix)]) != string(prefix) {
				return graphprobe.Page{}, errs.Mismatch
			}
			lower = g.Start
		}
		p.span = len(prefix)
		err := snap.RangeBoundsKeysBuffer(lower, end, p.adjacent)
		if err == ErrPageFull {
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

func (p *GraphProbe) acceptAdjacent(key, _ []byte) error {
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
	errs := p.host.Errors()
	var target, weight uint64
	var edge int64
	rest := key[p.span:]
	for i := uint16(1); i <= uint16(p.layout.Locators); i++ {
		n, ok := distribution.CanonicalTuplePrefixLen(rest, 1)
		if !ok {
			return errs.Mismatch
		}
		frame := rest[:n]
		rest = rest[n:]
		var err error
		if i == p.layout.Target {
			target, err = AdjacencyUint(frame, 32, errs.GraphID)
		}
		if err == nil && i == p.layout.Weight {
			weight, err = AdjacencyUint(frame, 63, errs.GraphWeight)
		}
		if err == nil && i == p.layout.Edge {
			edge, err = AdjacencyInt(frame, errs.GraphEdgeID)
		}
		if err != nil {
			return err
		}
	}
	if len(rest) != 0 {
		return errs.Mismatch
	}
	if p.layout.Weight == 0 {
		weight = 1
	}
	p.emit(uint32(target), weight, edge)
	return nil
}

// AdjacencyUint decodes an unsigned integer component from an orderedkey frame.
func AdjacencyUint(frame []byte, bits int, fail error) (uint64, error) {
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

// AdjacencyInt decodes a signed int64 component from an orderedkey frame.
func AdjacencyInt(frame []byte, fail error) (int64, error) {
	if v, ok := orderedkey.SmallInteger(byteview.String(frame)); ok {
		return v, nil
	}
	var buf [48]byte
	c, text, _, err := orderedkey.DecodeComponent(buf[:0], frame, 0)
	if err != nil || c.Kind != orderedkey.KindNumber {
		return 0, fail
	}
	v, err := strconv.ParseInt(byteview.String(text[c.PayloadStart:c.PayloadEnd]), 10, 64)
	if err != nil {
		return 0, fail
	}
	return v, nil
}
