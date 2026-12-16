package driver

import (
	"context"
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrGraphLimit means the traversal could not finish within its work budget.
// Never turn an incomplete search into a negative answer.
var ErrGraphLimit = errors.New("vibedb: session graph traversal limit exceeded")

const (
	maxGraphVertices   = 1 << 16
	maxGraphProbes     = 1 << 20
	maxGraphIndexBytes = 16 << 20
)

type graphWalk struct {
	graph           *propertyGraph
	count           uint32
	vertices, edges *tempTable
	indexes         graphIndexes
	incoming        bool
	export          []uint32
	exporting       bool

	vertexSnapshot, edgeSnapshot durable.Snapshot
	vsnap, esnap                 *durable.Snapshot
	vtx, etx                     *txTable
	index                        durable.IndexWorkspace
	masks                        []store.Mask
	entry                        [1]vibejson.IndexEntry
	row                          []byte
	visit                        func([]byte, []byte) error

	ctx         context.Context
	queue, seen []uint32
	target      uint32
	probes      int
	number      [10]byte
	key         [64]byte
}

func (w *graphWalk) NodeCount() uint32 { return w.count }

// The open-addressed table holds one-based offsets into the queue. Space
// depends on the number of reached vertices, even for sparse application IDs.
func (w *graphWalk) bucket(id uint32) uint32 {
	mask := uint32(len(w.seen) - 1)
	h := id
	h ^= h >> 16
	h *= 0x7feb352d
	h ^= h >> 15
	h *= 0x846ca68b
	h ^= h >> 16
	for i := h & mask; ; i = (i + 1) & mask {
		pos := w.seen[i]
		if pos == 0 || w.queue[pos-1] == id {
			return i
		}
	}
}

func (w *graphWalk) enqueue(id uint32) error {
	if len(w.seen) == 0 {
		w.seen = make([]uint32, 16)
	}
	i := w.bucket(id)
	if w.seen[i] != 0 {
		return nil
	}
	if len(w.queue) >= maxGraphVertices {
		return ErrGraphLimit
	}
	if len(w.queue)*2 >= len(w.seen) {
		w.seen = make([]uint32, len(w.seen)*2)
		for j, node := range w.queue {
			w.seen[w.bucket(node)] = uint32(j + 1)
		}
		i = w.bucket(id)
	}
	w.queue = append(w.queue, id)
	w.seen[i] = uint32(len(w.queue))
	return nil
}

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
		return w.vertices.docs[string(key)] != nil, nil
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
	n, err := strconv.ParseUint(byteview.String(v.Bytes()), 10, 32)
	if err != nil {
		return 0, errGraphID
	}
	return uint32(n), nil
}

func (w *graphWalk) step() error {
	if w.probes >= maxGraphProbes {
		return ErrGraphLimit
	}
	w.probes++
	if w.probes&127 == 0 {
		return w.ctx.Err()
	}
	return nil
}

func (w *graphWalk) accept(doc []byte) error {
	target := &w.graph.to
	if w.incoming {
		target = &w.graph.from
	}
	id, err := graphEndpoint(target, doc)
	if err != nil {
		return err
	}
	if w.exporting {
		w.export = append(w.export, id)
		return nil
	}
	if id == w.target {
		return errGraphFound
	}
	return w.enqueue(id)
}

// A committed match may have been deleted or moved by the transaction.
// Its replacement is visited exactly once via the ordered pending overlay.
func (w *graphWalk) visitEdge(key, doc []byte) error {
	if err := w.step(); err != nil {
		return err
	}
	if w.etx != nil && w.etx.pending[string(key)] != nil {
		return nil
	}
	return w.accept(doc)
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
			if err := w.accept(w.edges.docs[s.child]); err != nil {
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
		for _, k := range w.etx.order {
			if err := w.step(); err != nil {
				return err
			}
			m := w.etx.pending[k]
			if m.remove {
				continue
			}
			from, err := graphEndpoint(source, m.document)
			if err != nil {
				return err
			}
			if from == id {
				if err := w.accept(m.document); err != nil {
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
	w.queue = w.queue[:0]
	clear(w.seen)
	if err := w.enqueue(src); err != nil {
		return 0, false, err
	}
	var depth uint32
	for head := 0; head < len(w.queue); {
		depth++
		for end := len(w.queue); head < end; head++ {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
			if err := w.expand(w.queue[head]); err != nil {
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
	if w.esnap != nil {
		b, err := w.esnap.IndexProbeMemoryBound()
		if err != nil {
			return err
		}
		if b.ExactSingleWorkspaceBytes > maxGraphIndexBytes {
			return ErrGraphLimit
		}
	}

	return nil
}
