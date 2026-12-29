//go:build !norepl

package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ReplicatedGraphProbe is single-owner workspace for one leased data cut.
// Only bounded scratch survives a call, never a snapshot or schema.
type ReplicatedGraphProbe struct {
	records       [8 * 12]byte
	pending       int
	filter        graphPredicate
	work          int64
	projection    graphwalk.Projection
	index         durable.IndexWorkspace
	masks         []store.Mask
	entry         [1]vibejson.IndexEntry
	number        [10]byte
	key           [replication.MaxMutationKeyBytes]byte
	nextLen       int
	schema        *store.Schema
	target        int
	visit         func([]byte, []byte) error
	row, out, doc []byte
	typed         *durable.TypedTupleSchema
	ctx           context.Context
	cut           *replicatedstate.DataReadCut
	relation      replication.RelationID
	limit, probes int
	count         uint32
	counting      bool
	// Adjacency lane scratch: the source key range and decoded layout.
	prefix, end [24]byte
	span        int
	layout      adjacencyLayout
	adjacent    func([]byte, []byte) error
}

var errPageFull = errors.New("vibedb: graph page full")

func (p *ReplicatedGraphProbe) accept(key, doc []byte) error {
	p.probes++
	if p.probes&127 == 0 {
		if err := p.ctx.Err(); err != nil {
			return err
		}
	}
	if !p.cut.FullOwnership() && !p.cut.OwnsKey(p.relation, key) {
		return nil
	}
	if p.counting {
		if p.count == math.MaxUint32 {
			return ErrGraphLimit
		}
		p.count++
		return nil
	}
	if durable.IsTypedTuple(doc) {
		var err error
		if p.doc, err = durable.AppendVRT1AsCanonicalJSON(p.doc[:0], p.typed, doc); err != nil {
			return err
		}
		doc = p.doc
	}
	if len(p.projection.Predicate) > 0 {
		if ok, err := p.filter.match(doc, p.work); err != nil || !ok {
			return err
		}
	}
	weight, match, err := projectEdge(p.schema, p.projection, doc)
	if err != nil || !match {
		return err
	}
	if err := p.reserve(key); err != nil {
		return err
	}
	raw, ok, err := p.schema.RawField(p.target, doc)
	if err != nil {
		return err
	}
	if !ok {
		return ErrInvalidForeignKey
	}
	id, err := parseGraphID(raw)
	if err != nil {
		return err
	}
	edge, err := graphEdgeID(p.schema, p.projection.Edge, doc)
	if err != nil {
		return err
	}
	p.emit(id, weight, edge)
	return nil
}

// reserve stops the page before an edge that does not fit. The resume key is
// the first unread key, inclusive. The storage iterator lends the key only
// until the callback returns.
func (p *ReplicatedGraphProbe) reserve(key []byte) error {
	if len(p.out)+p.pending+p.projection.Width() <= p.limit {
		return nil
	}
	if len(key) == 0 || len(key) > len(p.key) {
		return ErrReplicatedApplyMismatch
	}
	p.nextLen = copy(p.key[:], key)
	return errPageFull
}

// emit appends one projected edge in the packed page layout.
func (p *ReplicatedGraphProbe) emit(id uint32, weight uint64, edge int64) {
	if p.projection.Blocks {
		p.out = binary.LittleEndian.AppendUint64(p.out, weight)
		binary.LittleEndian.PutUint32(p.records[p.pending:], id)
		p.pending += 4
		if p.projection.Edge != 0 {
			binary.LittleEndian.PutUint64(p.records[p.pending:], uint64(edge))
			p.pending += 8
		}
		if p.pending == 8*(p.projection.Width()-8) {
			p.flushRecords()
		}
		return
	}
	p.out = binary.LittleEndian.AppendUint32(p.out, id)
	if p.projection.Weight != 0 {
		p.out = binary.LittleEndian.AppendUint64(p.out, weight)
	}
	if p.projection.Edge != 0 {
		p.out = binary.LittleEndian.AppendUint64(p.out, uint64(edge))
	}
}

// ReadGraphPageInto reads only the pinned publication. Vertex membership is a
// primary-key lookup. Adjacency has no table-scan fallback. Range transitions
// can leave physical rows behind, so ownership is tested against this cut.
func (a *ReplicatedApply) ReadGraphPageInto(ctx context.Context, cut *replicatedstate.DataReadCut, g graphprobe.Probe, p *ReplicatedGraphProbe, dst []byte, limit int, work int64) (graphprobe.Page, error) {
	if a == nil || a.database == nil || p == nil || ctx == nil || !g.Valid() || limit < g.Width() {
		return graphprobe.Page{}, ErrReplicatedApplyMismatch
	}
	if err := ctx.Err(); err != nil {
		return graphprobe.Page{}, err
	}
	id := replication.RelationID(g.Relation)
	snap, ok := cut.Relation(id)
	if !ok || snap == nil || !a.machine.OwnsDataReadCut(cut) {
		return graphprobe.Page{}, ErrReplicatedApplyMismatch
	}
	layout, adjacent, err := a.graphAdjacency(cut, id, g)
	if err != nil {
		return graphprobe.Page{}, err
	}
	if adjacent {
		p.pending, p.projection, p.layout = 0, g.Projection, layout
		p.ctx, p.cut, p.relation, p.limit = ctx, cut, id, limit
		p.counting, p.probes, p.out = false, 0, dst[:0]
		defer func() {
			p.projection = graphwalk.Projection{}
			p.ctx, p.cut, p.out = nil, nil, nil
			if cap(p.row) > 64<<10 {
				p.row = nil
			}
		}()
		return p.readAdjacency(ctx, g)
	}
	index, schema, err := a.graphIndex(cut, id, g)
	if err != nil {
		return graphprobe.Page{}, err
	}
	if !validProjection(schema, g.Projection) {
		return graphprobe.Page{}, errGraphProjection
	}
	if len(g.Predicate) > 0 {
		if err := p.filter.prepare(byteview.String(g.Predicate)); err != nil {
			return graphprobe.Page{}, err
		}
	}
	p.pending = 0
	p.work = work
	p.projection = g.Projection
	p.schema, p.target = schema, int(g.Target)-1
	p.typed = snap.TypedTupleSchema()
	p.ctx, p.cut, p.relation, p.limit = ctx, cut, id, limit
	p.counting, p.count, p.probes, p.out = len(g.IDs) == 0, 0, 0, dst[:0]
	if p.visit == nil {
		p.visit = p.accept
	}
	defer func() {
		p.projection = graphwalk.Projection{}
		p.ctx, p.cut, p.out, p.schema, p.typed = nil, nil, nil, nil, nil
		if cap(p.doc) > 64<<10 {
			p.doc = nil
		}
		if cap(p.row) > 64<<10 {
			p.row = nil
		}
		if cap(p.masks) > 1024 {
			p.masks = nil
		}
	}()
	if p.counting {
		if cut.FullOwnership() {
			if uint64(snap.Len()) > math.MaxUint32 {
				return graphprobe.Page{}, ErrGraphLimit
			}
			p.count = uint32(snap.Len())
		} else {
			p.row, err = snap.RangeRawBuffer(p.row, p.visit)
			if err != nil {
				return graphprobe.Page{}, err
			}
		}
		return graphprobe.Page{IDs: binary.LittleEndian.AppendUint32(p.out, p.count)}, nil
	}
	if index != "" {
		bound, err := snap.IndexProbeMemoryBound()
		if err != nil {
			return graphprobe.Page{}, err
		}
		if bound.ExactSingleWithMasksBytes() > work {
			return graphprobe.Page{}, query.ErrWorkBudget
		}
		if bound.ExactSingleWorkspaceBytes > 64<<10 {
			defer p.index.Release()
		}
	}
	for ids := g.IDs; len(ids) > 0; ids = ids[4:] {
		if err := ctx.Err(); err != nil {
			return graphprobe.Page{}, err
		}
		n := binary.LittleEndian.Uint32(ids)
		raw := strconv.AppendUint(p.number[:0], uint64(n), 10)
		if index == "" {
			key, valid := appendOrderedScalarFromRaw(p.key[:0], raw)
			if !valid {
				return graphprobe.Page{}, errGraphID
			}
			if !cut.FullOwnership() && !cut.OwnsKey(id, key) {
				continue
			}
			exists, err := snap.ContainsKey(key)
			if err != nil {
				return graphprobe.Page{}, err
			}
			if exists {
				if len(p.out)+4 > limit {
					return graphprobe.Page{}, query.ErrResultBudget
				}
				p.out = binary.LittleEndian.AppendUint32(p.out, n)
			}
			continue
		}
		probe, err := vibejson.BuildIndex(raw, p.entry[:])
		if err != nil {
			return graphprobe.Page{}, err
		}
		p.masks, err = snap.AppendIndexMasksInto(p.masks[:0], &p.index, index, probe)
		if err != nil {
			return graphprobe.Page{}, err
		}
		if len(p.masks) > 0 {
			p.row, err = snap.RangeMasksBoundsRawBuffer(p.masks, g.Start, nil, p.row, false, p.visit)
			if err == errPageFull {
				p.flushRecords()
				return graphprobe.Page{IDs: p.out, Next: p.key[:p.nextLen], Skip: uint16((len(g.IDs) - len(ids)) / 4)}, nil
			}
			if err != nil {
				return graphprobe.Page{}, err
			}
		}
		g.Start = nil
	}
	p.flushRecords()
	return graphprobe.Page{IDs: p.out}, nil
}

func (a *ReplicatedApply) graphIndex(cut *replicatedstate.DataReadCut, id replication.RelationID, g graphprobe.Probe) (string, *store.Schema, error) {
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return "", nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return "", nil, err
	}
	base := a.database.catalog.getReplicatedShardStore()
	if base == nil || uint16(id) > base.RelationCount || cut.Fence().Binding.SchemaGeneration != base.Binding.Authority.SchemaGeneration {
		return "", nil, ErrReplicatedApplyMismatch
	}
	t := a.database.tables.get(base.Relations[id-1].Table)
	if t == nil || t.isColumnar() || t.meta == nil {
		return "", nil, ErrReplicatedApplyMismatch
	}
	if t.schema == nil || t.schema.Hash != g.SchemaHash {
		return "", nil, ErrReplicatedApplyMismatch
	}
	if g.Source == 0 {
		if len(t.meta.primaryKeyPointers()) != 1 || !t.meta.graphInteger(t.meta.PrimaryKey) {
			return "", nil, ErrReplicatedApplyMismatch
		}
		return "", t.schema, nil
	}
	if g.Edge != 0 {
		f, ok := t.schema.FieldAt(int(g.Edge) - 1)
		if !ok || f.Path != t.meta.PrimaryKey {
			return "", nil, ErrReplicatedApplyMismatch
		}
	}
	from, ok := t.schema.FieldAt(int(g.Source) - 1)
	to, found := t.schema.FieldAt(int(g.Target) - 1)
	if ok && found && from.Required && to.Required && from.Types == store.SchemaInteger && to.Types == store.SchemaInteger {
		for _, idx := range t.meta.Indexes {
			if idx.Method == "" && len(idx.Paths) == 1 && idx.Paths[0] == from.Path && idx.Name != "" {
				return idx.Name, t.schema, nil
			}
		}
	}
	return "", nil, ErrReplicatedApplyMismatch
}

func (p *ReplicatedGraphProbe) flushRecords() {
	if p.pending != 0 {
		p.out = append(p.out, p.records[:p.pending]...)
		p.pending = 0
	}
}
