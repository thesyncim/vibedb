package graph

import (
	"context"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// DistanceReader evaluates directed, unweighted distances over one immutable
// generation. Calls share one serialized workspace. Use one reader per worker
// for parallel queries. The caller owns the view or traversal and its streams.
type DistanceReader struct {
	// Configure before the first traversal. BulkPages and ScanPages require
	// upgraded peers. ScanPages takes precedence for dense graphs.
	BulkPages, ScanPages bool
	mu                   sync.Mutex
	local                View
	remote               *DistributedTraversal
	pages                *AnalysisScratch
	count                uint32
	queue                []NodeID
	seen                 []uint64
	smallSeen            [distanceSmallCap]uint32 // node+1 open-addressing set for cold point queries
	smallCount           int
	release              func() error
	visit                func(Edge, []byte) bool
	target               NodeID
	found, closed        bool
	started              bool
}

const (
	distanceSmallCap   = 128
	distanceSmallMask  = distanceSmallCap - 1
	distanceSmallLimit = distanceSmallCap / 2
	// Above this node count, heap readers start in sparse inline mode and only
	// allocate the full bitset when a query actually visits > distanceSmallLimit nodes.
	distanceSmallThreshold = 4096
)

// NewDistanceReader reads local adjacency directly without copying it.
func NewDistanceReader(v View) *DistanceReader {
	r := &DistanceReader{local: v, count: v.NodeCount()}
	if _, ok := v.(*VGraphReader); !ok {
		r.visit = r.visitEdge
	}
	return r
}

// DistanceReader fetches adjacency pages from the traversal's shard routes.
func (d *DistributedTraversal) DistanceReader() *DistanceReader {
	return &DistanceReader{remote: d, count: d.NodeCount(), pages: new(AnalysisScratch)}
}

// NodeCount returns the number of nodes in the bound generation.
func (r *DistanceReader) NodeCount() uint32 { return r.count }

// UseFile puts the queue and bitmap in a temporary mapping. Call before
// Distance. Reserve four bytes per node plus one bit rounded to whole words.
func (r *DistanceReader) UseFile(dir string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.started || r.seen != nil {
		return ErrAnalysisCapacity
	}
	return r.initWorkspace(dir, true)
}

// Heap and mapped readers share the same pointer-free layout. Keep the
// initial heap queue to one page for point queries. Mapped readers reserve
// the full queue up front so traversal never falls back to the Go heap.
const distanceQueuePage = 4096 / 4

func (r *DistanceReader) initWorkspace(dir string, mapped bool) error {
	n := uint64(r.count)
	if n == 0 {
		return nil
	}
	words := (n + 63) / 64
	if 8*words+4*n > uint64(^uint(0)>>1) {
		return ErrAnalysisCapacity
	}
	capacity := n
	if !mapped {
		capacity = min(n, distanceQueuePage)
	}
	if mapped {
		size := int(8*words + 4*capacity)
		data, release, err := vgraph.MapGraphWork(dir, size)
		if err != nil {
			return err
		}
		r.release = release
		r.seen = unsafe.Slice((*uint64)(unsafe.Pointer(&data[0])), int(words))
		r.queue = unsafe.Slice((*NodeID)(unsafe.Pointer(&data[8*words])), int(capacity))[:0]
		r.started = true
		return nil
	}
	if n <= distanceSmallThreshold {
		r.seen = make([]uint64, words)
	}
	r.queue = make([]NodeID, 0, capacity)
	return nil
}

// Close releases workspace storage. It leaves the underlying generation open.
func (r *DistanceReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if release := r.release; release != nil {
		if err := release(); err != nil {
			return err
		}
		r.release = nil
	}
	r.closed = true
	r.started = false
	r.smallCount = 0
	r.queue, r.seen, r.pages, r.local, r.remote = nil, nil, nil, nil, nil
	return nil
}

//go:noinline
func (r *DistanceReader) growQueue() {
	nextCap := cap(r.queue) + min(cap(r.queue), int(r.count)-cap(r.queue))
	q := make([]NodeID, len(r.queue), nextCap)
	copy(q, r.queue)
	r.queue = q
}

//go:noinline
func (r *DistanceReader) promoteSeen(v NodeID) {
	words := (uint64(r.count) + 63) / 64
	seen := make([]uint64, words)
	for _, q := range r.queue {
		seen[q>>6] |= uint64(1) << (q & 63)
	}
	r.seen = seen
	r.smallCount = 0
	r.enqueue(v)
}

func (r *DistanceReader) enqueue(v NodeID) {
	if r.seen == nil {
		h := (uint32(v) * 2654435761) >> (32 - 7)
		key := uint32(v) + 1
		for {
			cur := r.smallSeen[h]
			if cur == key {
				return
			}
			if cur == 0 {
				if r.smallCount >= distanceSmallLimit {
					r.promoteSeen(v)
					return
				}
				r.smallSeen[h] = key
				r.smallCount++
				if len(r.queue) == cap(r.queue) {
					r.growQueue()
				}
				r.queue = append(r.queue, v)
				return
			}
			h = (h + 1) & distanceSmallMask
		}
	}
	w := &r.seen[v>>6]
	bit := uint64(1) << (v & 63)
	if *w&bit == 0 {
		*w |= bit
		if len(r.queue) == cap(r.queue) {
			r.growQueue()
		}
		r.queue = append(r.queue, v)
	}
}

func (r *DistanceReader) visitEdge(e Edge, _ []byte) bool {
	if e.Target == r.target {
		r.found = true
		return false
	}
	r.enqueue(e.Target)
	return true
}

// Distance returns the shortest outgoing hop count, or false for missing
// nodes and unreachable destinations. It never builds a predecessor array.
func (r *DistanceReader) Distance(ctx context.Context, src, dst uint32) (uint32, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if r.closed {
		return 0, false, ErrAnalysisCapacity
	}
	if src >= r.count || dst >= r.count {
		return 0, false, nil
	}
	if src == dst {
		return 0, true, nil
	}
	if !r.started {
		if err := r.initWorkspace("", false); err != nil {
			return 0, false, err
		}
		r.started = true
	}
	// Avoid scanning a graph-sized bitmap for short point queries.
	if r.seen == nil {
		clear(r.smallSeen[:])
		r.smallCount = 0
	} else if len(r.queue) < len(r.seen) {
		for _, v := range r.queue {
			r.seen[v>>6] = 0
		}
	} else {
		clear(r.seen)
	}
	r.queue = r.queue[:0]
	r.target, r.found = NodeID(dst), false
	r.enqueue(NodeID(src))
	if vr, ok := r.local.(*VGraphReader); ok && vr != nil && vr.inner != nil {
		if !vr.inner.Pin() {
			return 0, false, nil
		}
		defer vr.inner.Unpin()
		target := NodeID(dst)
		var depth uint32
		for start := 0; start < len(r.queue); {
			end := len(r.queue)
			depth++
			for i := start; i < end; i++ {
				if i&1023 == 0 && ctx.Err() != nil {
					return 0, false, ctx.Err()
				}
				edges := vr.inner.RawOutEdges(uint32(r.queue[i]))
				for j := range edges {
					v := NodeID(edges[j].Target)
					if v == target {
						return depth, true, nil
					}
					r.enqueue(v)
				}
			}
			start = end
		}
		return 0, false, nil
	}
	var run analysisRun
	if r.remote != nil {
		var err error
		r.pages.BulkPages, r.pages.ScanPages = r.BulkPages, r.ScanPages
		run, err = r.remote.begin(ctx, r.pages, DirOut, EdgeFilter{}, false, 0)
		if err != nil {
			return 0, false, err
		}
	}
	var depth uint32
	for start := 0; start < len(r.queue); {
		end := len(r.queue)
		depth++
		for i := start; i < end; i++ {
			u := r.queue[i]
			if r.local != nil {
				if i&1023 == 0 && ctx.Err() != nil {
					return 0, false, ctx.Err()
				}
				r.local.ForEachOutWithPayload(u, AllEdgeTypesMask(), UnknownDay, r.visit)
				if r.found {
					return depth, true, nil
				}
				continue
			}
			var skip uint64
			for {
				ids, next, err := run.row(u, skip)
				if err != nil {
					return 0, false, err
				}
				for _, v := range ids {
					if v == r.target {
						return depth, true, nil
					}
					r.enqueue(v)
				}
				if next == 0 {
					break
				}
				skip = next
			}
		}
		start = end
	}
	return 0, false, nil
}
