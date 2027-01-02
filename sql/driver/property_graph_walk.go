package driver

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb-ext/plan"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibegraph/graphwalk"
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
	common          []uint32
	export          []uint32
	exporting       bool
	exportBatch     func([]uint32) error
	exportStart     int
	budget          int64

	vertexSnapshot, edgeSnapshot durable.Snapshot
	vsnap, esnap                 *durable.Snapshot
	vtx, etx                     *txTable
	txAdjBuilt                   bool
	txAdjIncoming                bool
	txAdjBytes                   int64
	txAdjHeads                   map[uint32]int
	txAdjEntries                 []txGraphAdjEntry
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

type txGraphAdjEntry struct {
	writeIdx int
	next     int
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
		return w.vtx.containsRead(byteview.String(key))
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
	if w.etx != nil && w.etx.readWriteHasBytes(key) {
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
	w.fromCol, w.toCol = -1, -1
	if src, ok := unescapeTopLevelPointerKey(w.graph.Source); ok {
		w.fromCol = w.typed.ColumnIndex(src)
	}
	if dst, ok := unescapeTopLevelPointerKey(w.graph.Target); ok {
		w.toCol = w.typed.ColumnIndex(dst)
	}
}

func (w *graphWalk) expand(id uint32) error {
	link, index, source := w.indexes.out, w.indexes.source, &w.graph.from
	if w.incoming {
		link, index, source = w.indexes.in, w.indexes.target, &w.graph.to
	}
	if w.edges != nil {
		f := &w.edges.fks[link]
		for i, _ := f.heads.Get(w.encoded(id)); i != 0; {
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
	if w.etx != nil && w.etx.readWriteCount() != 0 {
		if err := w.ensureTxAdj(source); err != nil {
			return err
		}
		for i := w.txAdjHeads[id]; i != 0; {
			if err := w.step(); err != nil {
				return err
			}
			e := w.txAdjEntries[i-1]
			_, m := w.etx.readWriteAt(e.writeIdx)
			if err := w.accept(m.Document()); err != nil {
				return err
			}
			i = e.next
		}
	}
	return nil
}

func (w *graphWalk) ensureTxAdj(source *vibejson.CompiledPointer) error {
	if w.txAdjBuilt && w.txAdjIncoming == w.incoming {
		return nil
	}
	// If previously built for the opposite direction, refund nothing here
	// because checkIndexBudget resets w.Limit at the start of each search.
	clear(w.txAdjHeads)
	w.txAdjEntries = w.txAdjEntries[:0]
	w.txAdjBuilt = false
	w.txAdjBytes = 0
	if w.txAdjHeads == nil {
		w.txAdjHeads = make(map[uint32]int)
	}
	var used int64
	// Walk in reverse so prepended linked-list chains preserve ascending write order.
	for wi := w.etx.readWriteCount() - 1; wi >= 0; wi-- {
		if err := w.step(); err != nil {
			return err
		}
		_, m := w.etx.readWriteAt(wi)
		if m.Remove {
			continue
		}
		from, err := graphEndpoint(source, m.Document())
		if err != nil {
			return err
		}
		stepBytes := int64(16) // txGraphAdjEntry
		prev := w.txAdjHeads[from]
		if prev == 0 {
			stepBytes += 32 // map slot overhead estimate
		}
		if w.Limit >= 0 && used+stepBytes > w.Limit {
			clear(w.txAdjHeads)
			w.txAdjEntries = w.txAdjEntries[:0]
			return ErrGraphLimit
		}
		used += stepBytes
		w.txAdjEntries = append(w.txAdjEntries, txGraphAdjEntry{writeIdx: wi, next: prev})
		w.txAdjHeads[from] = len(w.txAdjEntries)
	}
	if w.Limit >= 0 {
		w.Limit -= used
	}
	w.txAdjBytes = used
	w.txAdjBuilt = true
	w.txAdjIncoming = w.incoming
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
	if w.txAdjBuilt && w.txAdjIncoming == w.incoming && w.Limit >= 0 {
		if w.txAdjBytes > w.Limit {
			return ErrGraphLimit
		}
		w.Limit -= w.txAdjBytes
	}
	return nil
}

// CommonIncoming uses the same indexed traversal and transaction overlay as
// graph_distance. Both adjacency lists share one statement memory budget.
func (w *graphWalk) CommonIncoming(ctx context.Context, a, b uint32, first bool) (int64, error) {
	w.ctx, w.incoming = ctx, true
	if err := w.checkIndexBudget(); err != nil {
		return 0, err
	}
	rows := GraphRows{walk: w}
	dst, err := rows.neighbors(w.common[:0], a, true, nil)
	if err != nil {
		return 0, err
	}
	n := len(dst)
	if a != b {
		if w.Limit >= 0 {
			w.Limit -= int64(n) * 4
		}
		dst, err = rows.neighbors(dst, b, true, nil)
		if err != nil {
			return 0, err
		}
	}
	w.common = dst
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	x, y := dst[:n], dst[n:]
	slices.Sort(x)
	if a == b {
		y = x
	} else {
		slices.Sort(y)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return plan.CommonSorted(x, y, first), nil
}
