package graphwalk

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
)

// Route describes a single projected path. Column names and values borrow
// statement storage and must be released when the read cut ends.
type Route struct {
	Src, Dst              uint32
	Edges                 bool
	Weight, Filter, Value string
}

type label struct {
	cost                  uint64
	id, parent, hops, pos uint32
}

// routeState is a sparse indexed min-heap. Each vertex gets one label, even
// with parallel services. After the search the heap doubles as path storage.
type routeState struct {
	labels        []label
	edges         []int64
	slots, heap   []uint32
	current       uint32
	target        uint32 // one-based offset of best destination label
	last          Route
	cost          int64
	cached, found bool
	slotDirty     [dirtyCap]uint32
	slotDirtyN    uint8
}

func (r *routeState) recordSlotDirty(idx uint32) {
	if r.slotDirtyN < dirtyCap {
		r.slotDirty[r.slotDirtyN] = idx
		r.slotDirtyN++
		return
	}
	r.slotDirtyN = dirtyOverflow
}

func (r *routeState) resetSlots() {
	n := r.slotDirtyN
	if n == 0 {
		return
	}
	if n <= dirtyCap {
		for _, idx := range r.slotDirty[:n] {
			r.slots[idx] = 0
		}
	} else {
		clear(r.slots)
	}
	r.slotDirtyN = 0
}

func (r *routeState) bytes() int64 { return 36*int64(cap(r.labels)) + 8*int64(cap(r.edges)) }

// Finish releases borrowed inputs and oversized buffers at statement end.
func (w *Frontier) Finish() {
	w.routes.cached = false
	w.routes.last = Route{}
	if w.Bytes() > 1<<20 {
		*w = Frontier{}
	}
}

func (r *routeState) bucket(id uint32) uint32 {
	mask := uint32(len(r.slots) - 1)
	for i := hashID(id) & mask; ; i = (i + 1) & mask {
		n := r.slots[i]
		if n == 0 || r.labels[n-1].id == id {
			return i
		}
	}
}

func (w *Frontier) growRoutes() error {
	r := &w.routes
	n := max(8, len(r.labels)*2)
	if n <= 0 || n > int(^uint(0)>>1)/3 || uint64(n) > 1<<31 {
		return ErrLimit
	}
	peak := r.bytes() + 36*int64(n)
	if r.last.Edges {
		peak += 8 * int64(n)
	}

	if w.Limit >= 0 && peak > w.Limit {
		return ErrLimit
	}
	if w.Limit >= 0 && peak+w.bfsBytes() > w.Limit {
		w.Queue, w.seen = nil, nil
		w.seenDirtyN = 0
	}
	if w.Charge != nil {
		if err := w.Charge(peak + w.bfsBytes()); err != nil {
			return err
		}
	}
	labels := make([]label, len(r.labels), n)
	copy(labels, r.labels)
	r.labels = labels
	if r.last.Edges {
		edges := make([]int64, n)
		copy(edges, r.edges)
		r.edges = edges
	} else {
		r.edges = nil
	}
	block := make([]uint32, 3*n)
	copy(block, r.heap)
	r.heap = block[:len(r.heap):n]
	r.slots = block[n:]
	r.slotDirtyN = 0
	for i := range labels {
		b := r.bucket(labels[i].id)
		r.slots[b] = uint32(i + 1)
		r.recordSlotDirty(b)
	}
	return nil
}

func (r *routeState) less(i, j int) bool {
	a, b := &r.labels[r.heap[i]], &r.labels[r.heap[j]]
	if a.cost != b.cost {
		return a.cost < b.cost
	}
	if a.hops != b.hops {
		return a.hops < b.hops
	}
	return a.id < b.id
}

func (r *routeState) siftUp(i int) {
	for i > 0 && r.less(i, (i-1)/2) {
		r.swap(i, (i-1)/2)
		i = (i - 1) / 2
	}
}

func (r *routeState) swap(i, j int) {
	h := r.heap
	h[i], h[j] = h[j], h[i]
	r.labels[h[i]].pos, r.labels[h[j]].pos = uint32(i), uint32(j)
}

func (r *routeState) pop() uint32 {
	n := len(r.heap) - 1
	r.swap(0, n)
	v := r.heap[n]
	r.heap = r.heap[:n]
	for i := 0; 2*i+1 < n; {
		j := 2*i + 1
		if j+1 < n && r.less(j+1, j) {
			j++
		}
		if !r.less(j, i) {
			break
		}
		r.swap(i, j)
		i = j
	}
	return v
}

// Relax is called only while expanding a settled vertex. Nonnegative
// weights and hop ordering ensure its parent can never change again.
func (w *Frontier) Relax(id uint32, weight uint64) error { return w.RelaxEdge(id, weight, 0) }

// RouteEdge returns the incoming edge of a vertex in the last path.
func (w *Frontier) RouteEdge(i int) int64 {
	r := &w.routes
	return r.edges[r.slots[r.bucket(r.heap[i])]-1]
}

func (w *Frontier) RelaxEdge(id uint32, weight uint64, edge int64) error {
	r := &w.routes
	var hops uint32
	cost := weight
	if len(r.labels) > 0 {
		prev := &r.labels[r.current]
		hops = prev.hops + 1
		// Keep overflow as a reachable sentinel. An expensive detour must
		// not hide a cheaper representable path.
		if weight > math.MaxInt64 {
			return ErrPage
		}
		cost = min(cost+prev.cost, uint64(math.MaxInt64)+1)
		if r.target != 0 && cost > r.labels[r.target-1].cost {
			return nil
		}
	}
	var slot uint32
	if len(r.slots) > 0 {
		slot = r.slots[r.bucket(id)]
	}
	if slot == 0 {
		if len(r.labels) == cap(r.labels) {
			if err := w.growRoutes(); err != nil {
				return err
			}
		}
		r.heap = append(r.heap, uint32(len(r.labels)))
		r.labels = append(r.labels, label{id: id, pos: uint32(len(r.heap) - 1)})
		slot = uint32(len(r.labels))
		b := r.bucket(id)
		r.slots[b] = slot
		r.recordSlotDirty(b)
	} else {
		l := &r.labels[slot-1]
		if cost > l.cost || cost == l.cost && hops > l.hops {
			return nil
		}
		if cost == l.cost && hops == l.hops {
			if r.labels[r.current].id < r.labels[l.parent].id || r.last.Edges && r.current == l.parent && edge < r.edges[slot-1] {
				if r.last.Edges {
					r.edges[slot-1] = edge
				}
				l.parent = r.current
			}
			return nil
		}
	}
	if id == r.last.Dst {
		r.target = slot
	}
	if r.last.Edges {
		r.edges[slot-1] = edge
	}
	l := &r.labels[slot-1]
	l.cost, l.parent, l.hops = cost, r.current, hops
	r.siftUp(int(l.pos))
	return nil
}

func (w *Frontier) relaxUnit(id uint32, cost uint64, hops, prevID uint32) error {
	r := &w.routes
	var slot uint32
	if len(r.slots) > 0 {
		slot = r.slots[r.bucket(id)]
	}
	if slot == 0 {
		if len(r.labels) == cap(r.labels) {
			if err := w.growRoutes(); err != nil {
				return err
			}
		}
		r.heap = append(r.heap, uint32(len(r.labels)))
		r.labels = append(r.labels, label{id: id, pos: uint32(len(r.heap) - 1)})
		slot = uint32(len(r.labels))
		b := r.bucket(id)
		r.slots[b] = slot
		r.recordSlotDirty(b)
	} else {
		l := &r.labels[slot-1]
		if cost > l.cost || cost == l.cost && hops > l.hops {
			return nil
		}
		if cost == l.cost && hops == l.hops {
			if prevID < r.labels[l.parent].id {
				l.parent = r.current
			}
			return nil
		}
	}
	l := &r.labels[slot-1]
	l.cost, l.parent, l.hops = cost, r.current, hops
	r.siftUp(int(l.pos))
	return nil
}

// On a unit-cost page every candidate has the same distance and
// predecessor. A packed target hit makes all other entries unnecessary.
func (w *Frontier) RelaxPage(data []byte, weighted bool) (bool, error) {
	r := &w.routes
	width := 4
	if weighted {
		width = 12
	}
	if r.last.Edges {
		width += 8
	}
	if len(data)%width != 0 {
		return false, ErrPage
	}
	if !weighted && !r.last.Edges {
		if len(r.labels) > 0 {
			prev := &r.labels[r.current]
			cost := min(prev.cost+1, uint64(math.MaxInt64)+1)
			if r.target != 0 && cost > r.labels[r.target-1].cost {
				return false, nil
			}
			if Contains(data, r.last.Dst) {
				return true, w.Relax(r.last.Dst, 1)
			}
			hops := prev.hops + 1
			prevID := prev.id
			for len(data) >= 4 {
				id := binary.LittleEndian.Uint32(data)
				data = data[4:]
				if err := w.relaxUnit(id, cost, hops, prevID); err != nil {
					return false, err
				}
			}
			return false, nil
		}
		if Contains(data, r.last.Dst) {
			return true, w.Relax(r.last.Dst, 1)
		}
	}
	stride := 8 * width
	for len(data) > 0 {
		if weighted && r.target != 0 && len(data) >= stride {
			bound := r.labels[r.target-1].cost - r.labels[r.current].cost
			if bound < math.MaxInt64 {
				data = data[skipWeights(data, int64(bound), stride):]
				if len(data) == 0 {
					break
				}
			}
		}
		n := min(8, len(data)/width)
		var costs []byte
		if weighted {
			costs, data = data[:8*n], data[8*n:]
		}
		if !r.last.Edges {
			ids := data[:4*n]
			data = data[4*n:]
			for i := 0; i < n; i++ {
				weight := uint64(1)
				if weighted {
					weight = binary.LittleEndian.Uint64(costs[i*8:])
				}
				id := binary.LittleEndian.Uint32(ids[i*4:])
				if err := w.RelaxEdge(id, weight, 0); err != nil {
					return false, err
				}
			}
			continue
		}
		for i := 0; i < n; i++ {
			weight := uint64(1)
			if weighted {
				weight = binary.LittleEndian.Uint64(costs[i*8:])
			}
			id := binary.LittleEndian.Uint32(data)
			edge := int64(binary.LittleEndian.Uint64(data[4:]))
			data = data[12:]
			if err := w.RelaxEdge(id, weight, edge); err != nil {
				return false, err
			}
		}
	}
	return false, nil
}

type Source interface {
	Endpoints(context.Context, uint32, uint32) (bool, error)
	ExpandRoute(context.Context, uint32) error
}

// Search shares the last result between path and cost in one statement.
func (w *Frontier) Search(ctx context.Context, s Source, q Route) ([]uint32, int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	w.Trim()
	r := &w.routes
	if r.cached && r.last == q {
		return r.heap, r.cost, r.found, nil
	}

	if q.Edges && len(r.edges) < cap(r.labels) {
		// Rebuild lazily to honor even a reduced workspace limit.
		*r = routeState{}
	}
	r.cached = false
	r.last = q
	r.target = 0
	r.cost = 0

	r.labels, r.heap = r.labels[:0], r.heap[:0]
	r.resetSlots()
	r.current = 0
	ok, err := s.Endpoints(ctx, q.Src, q.Dst)
	if err != nil {
		return nil, 0, false, err
	}
	if ok {
		if err = w.Relax(q.Src, 0); err != nil {
			return nil, 0, false, err
		}
	}
	for len(r.heap) > 0 {
		if err = ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		// For unit costs the heap settles parents by (hops, ID). The
		// first one reaching dst is already the canonical predecessor.
		if q.Weight == "" && r.target != 0 {
			r.current = r.target - 1
		} else {
			r.current = r.pop()
		}
		v := &r.labels[r.current]
		if v.id == q.Dst {
			if v.cost > math.MaxInt64 {
				return nil, 0, false, errors.New("vibedb: graph cost exceeds int64")
			}
			r.cost = int64(v.cost)
			r.heap = r.heap[:0]
			for {
				r.heap = append(r.heap, v.id)
				if v.hops == 0 {
					break
				}
				v = &r.labels[v.parent]
			}
			slices.Reverse(r.heap)
			break
		}
		if err = s.ExpandRoute(ctx, v.id); err != nil {
			return nil, 0, false, err
		}
	}
	r.cached, r.found = true, len(r.heap) > 0
	return r.heap, r.cost, r.found, nil
}
