package driver

import (
	"context"
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrGraphLimit means the traversal could not finish within its byte budget.
// Never turn an incomplete search into a negative answer.
var ErrGraphLimit = graphwalk.ErrLimit

type graphWalk struct {
	edgeKey         string
	schema          *store.Schema
	projection      graphwalk.Projection
	routing         bool
	graph           *propertyGraph
	filter          graphPredicate
	count           uint32
	vertices, edges *tempTable
	indexes         graphIndexes
	incoming        bool
	export          []uint32
	exporting       bool
	exportBatch     func([]uint32) error
	exportStart     int
	budget          int64

	vertexSnapshot, edgeSnapshot durable.Snapshot
	vsnap, esnap                 *durable.Snapshot
	vtx, etx                     *txTable
	index                        durable.IndexWorkspace
	masks                        []store.Mask
	entry                        [1]vibejson.IndexEntry
	row, doc                     []byte
	typed                        *durable.TypedTupleSchema
	fromCol, toCol               int
	visit                        func([]byte, []byte) error

	ctx context.Context
	graphwalk.Frontier
	target uint32
	probes int
	number [10]byte
	key    [64]byte
}

func (w *graphWalk) NodeCount() uint32 { return w.count }

func (w *graphWalk) raw(id uint32) []byte {
	return strconv.AppendUint(w.number[:0], uint64(id), 10)
}
func (w *graphWalk) encoded(id uint32) []byte {
	b, _ := appendOrderedScalarFromRaw(w.key[:0], w.raw(id))
	return b
}
func (w *graphWalk) contains(id uint32) (bool, error) {
	key := w.encoded(id)
	if w.vertices != nil {
		return w.vertices.rows.contains(byteview.String(key)), nil
	}
	if w.vtx != nil {
		return w.vtx.contains(byteview.String(key))
	}
	if w.vsnap == nil {
		return false, nil
	}
	return w.vsnap.ContainsKey(key)
}

var errGraphFound = errors.New("vibedb: graph destination reached")
var errGraphID = errors.New("vibedb: session graph endpoint outside uint32")

func graphEndpoint(ptr *vibejson.CompiledPointer, doc []byte) (uint32, error) {
	v, ok, err := ptr.GetRaw(doc)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, ErrInvalidForeignKey
	}
	return parseGraphID(v.Bytes())
}

func parseGraphID(raw []byte) (uint32, error) {
	n, err := strconv.ParseUint(byteview.String(raw), 10, 32)
	if err != nil {
		return 0, errGraphID
	}
	return uint32(n), nil
}

func (w *graphWalk) step() error {
	w.probes++
	if w.probes&127 == 0 {
		return w.ctx.Err()
	}
	return nil
}

func (w *graphWalk) accept(doc []byte) error {
	if w.graph.Predicate != "" {
		if ok, err := w.filter.match(doc, w.budget); err != nil || !ok {
			return err
		}
	}
	if w.routing {
		weight, ok, err := projectEdge(w.schema, w.projection, doc)
		if err != nil || !ok {
			return err
		}
		id, err := graphEndpoint(&w.graph.to, doc)
		if err != nil {
			return err
		}
		edge, err := graphEdgeID(w.schema, w.projection.Edge, doc)
		if err != nil {
			return err
		}
		return w.Frontier.RelaxEdge(id, weight, edge)
	}
	target := &w.graph.to
	if w.incoming {
		target = &w.graph.from
	}
	id, err := graphEndpoint(target, doc)
	if err != nil {
		return err
	}
	return w.reach(id)
}

// acceptTyped follows one binary edge row. An unfiltered hop reads only the
// endpoint column. Predicates and routes run on the JSON form.
func (w *graphWalk) acceptTyped(row []byte) error {
	if w.graph.Predicate != "" || w.routing {
		var err error
		w.doc, err = durable.AppendVRT1AsCanonicalJSON(w.doc[:0], w.typed, row)
		if err != nil {
			return err
		}
		return w.accept(w.doc)
	}
	col := w.toCol
	if w.incoming {
		col = w.fromCol
	}
	n, null, err := durable.ReadTypedInt64(w.typed, row, col)
	if err != nil {
		return err
	}
	if null || n < 0 || n > math.MaxUint32 {
		return errGraphID
	}
	return w.reach(uint32(n))
}

// reach records one neighbor of the vertex being expanded.
func (w *graphWalk) reach(id uint32) error {
	if w.exporting {
		if w.Limit >= 0 && int64(len(w.export)-w.exportStart) >= w.Limit/4 {
			return ErrGraphLimit
		}
		w.export = append(w.export, id)
		if w.exportBatch != nil && len(w.export) == cap(w.export) {
			err := w.exportBatch(w.export)
			w.export = w.export[:0]
			return err
		}
		return nil
	}
	if id == w.target {
		return errGraphFound
	}
	return w.Enqueue(id)
}

// A committed match may have been deleted or moved by the transaction.
// Its replacement is visited exactly once via the ordered pending overlay.
func (w *graphWalk) visitEdge(key, doc []byte) error {
	if err := w.step(); err != nil {
		return err
	}
	if w.etx != nil && w.etx.writes.has(string(key)) {
		return nil
	}
	if durable.IsTypedTuple(doc) {
		return w.acceptTyped(doc)
	}
	return w.accept(doc)
}

// bindEdgeSnapshot resolves the endpoint columns of binary edge rows.
func (w *graphWalk) bindEdgeSnapshot() {
	w.typed = w.esnap.TypedTupleSchema()
	w.fromCol = w.typed.ColumnIndex(w.graph.Source[1:])
	w.toCol = w.typed.ColumnIndex(w.graph.Target[1:])
}

func (w *graphWalk) expand(id uint32) error {
	link, index, source := w.indexes.out, w.indexes.source, &w.graph.from
	if w.incoming {
		link, index, source = w.indexes.in, w.indexes.target, &w.graph.to
	}
	if w.edges != nil {
		f := &w.edges.fks[link]
		for i := f.heads[string(w.encoded(id))]; i != 0; {
			if err := w.step(); err != nil {
				return err
			}
			s := f.slot(i)
			if err := w.accept(w.edges.rows.get(s.child)); err != nil {
				return err
			}
			i = s.next
		}
		return nil
	}
	if w.esnap != nil {
		probe, err := vibejson.BuildIndex(w.raw(id), w.entry[:])
		if err != nil {
			return err
		}
		w.masks, err = w.esnap.AppendIndexMasksInto(w.masks[:0], &w.index, index, probe)
		if err != nil {
			return err
		}
		if len(w.masks) > 0 {
			if w.visit == nil {
				w.visit = w.visitEdge
			}
			w.row, err = w.esnap.RangeMasksRawBuffer(w.masks, w.row, w.visit)
			if err != nil {
				return err
			}
		}
	}
	if w.etx != nil {
		for wi := range w.etx.writes.count() {
			if err := w.step(); err != nil {
				return err
			}
			_, m := w.etx.writes.at(wi)
			if m.remove {
				continue
			}
			from, err := graphEndpoint(source, m.document())
			if err != nil {
				return err
			}
			if from == id {
				if err := w.accept(m.document()); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (w *graphWalk) Distance(ctx context.Context, src, dst uint32) (uint32, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if ok, err := w.contains(src); err != nil || !ok {
		return 0, false, err
	}
	if src == dst {
		return 0, true, nil
	}
	if ok, err := w.contains(dst); err != nil || !ok {
		return 0, false, err
	}
	if err := w.checkIndexBudget(); err != nil {
		return 0, false, err
	}
	w.ctx, w.target, w.probes = ctx, dst, 0
	w.Reset()
	if err := w.Enqueue(src); err != nil {
		return 0, false, err
	}
	var depth uint32
	for head := 0; head < len(w.Queue); {
		depth++
		for end := len(w.Queue); head < end; head++ {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
			if err := w.expand(w.Queue[head]); err != nil {
				if err == errGraphFound {
					return depth, true, nil
				}
				return 0, false, err
			}
		}
	}
	return 0, false, nil
}

func (w *graphWalk) checkIndexBudget() error {
	w.Limit = w.budget
	if w.esnap != nil && w.Limit >= 0 {
		b, err := w.esnap.IndexProbeMemoryBound()
		if err != nil {
			return err
		}
		need := b.ExactSingleWithMasksBytes()
		if need > w.Limit {
			return ErrGraphLimit
		}
		w.Limit -= need
	}
	return nil
}
