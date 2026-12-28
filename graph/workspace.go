package graph

import (
	"unsafe"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// FileWorkspace stores graph-wide arrays, the BFS bitmap and output buffers
// in a temporary shared file mapping. Each worker needs its own workspace.
// Do not copy it. All derived slices expire at Close.
type FileWorkspace struct {
	Analysis     AnalysisScratch
	Traversal    DistributedScratch
	Intersection IntersectScratch
	Nodes        []NodeID
	Offsets      []uint32
	release      func() error
}

// mappedSlice aliases n elements of T at the start of an aligned mmap- or
// heap-backed byte slice. Callers guarantee b is non-empty, suitably aligned,
// and at least n*sizeof(T) bytes long.
func mappedSlice[T any](b []byte, n int) []T {
	return unsafe.Slice((*T)(unsafe.Pointer(&b[0])), n)
}

// mappedSliceTake returns a typed slice view of n pointer-free elements from
// the front of b together with the remaining tail bytes.
func mappedSliceTake[T ~uint32 | ~uint64 | ~float64](b []byte, n int) ([]T, []byte) {
	var v T
	size := n * int(unsafe.Sizeof(v))
	return mappedSlice[T](b, n), b[size:]
}

const csrEdgeBytes = uint64(unsafe.Sizeof(vgraph.CSREdge{}))

// NewFileWorkspace provisions scratch for nodeCount nodes. Pass Nodes[:0]
// and Offsets[:0] to path, traversal and component calls to keep their outputs
// off the Go heap. For PPR use a positive TopK to bound caller-owned scores.
// File space is reserved at creation. Use a disk-backed directory, not tmpfs.
func NewFileWorkspace(dir string, nodeCount uint32) (*FileWorkspace, error) {
	n := uint64(nodeCount)
	words := (n + 63) / 64
	size := 32*n + 4 + 8*words
	if size > uint64(^uint(0)>>1) {
		return nil, ErrAnalysisCapacity
	}
	b, release, err := vgraph.MapGraphWork(dir, int(size))
	if err != nil {
		return nil, err
	}
	w := &FileWorkspace{release: release}
	if words != 0 {
		w.Traversal.visited = mappedSlice[uint64](b, int(words))
	}
	w.Traversal.fixed = true
	w.Traversal.limit, w.Analysis.limit = NodeID(nodeCount), NodeID(nodeCount)
	b = b[8*words:]
	w.Analysis.work = b[: 24*n : 24*n]
	w.Analysis.fixed = true
	// Intersection and BFS share the visited bitmap. The candidate list
	// borrows analysis space. Only one operation may use this workspace.
	g := &graphPages{seen: w.Traversal.visited}
	g.cache.fixed, g.cache.limit = true, NodeID(nodeCount)
	if n != 0 {
		g.candidates = mappedSlice[NodeID](b, int(n))[:0]
	}
	w.Intersection.remote = g
	b = b[24*n:]
	w.Nodes = mappedSlice[NodeID](b, int(n))[:0]
	w.Offsets = mappedSlice[uint32](b[4*n:], int(n)+1)[:0]
	return w, nil
}

// Close releases the mapping and its temporary storage. Stop all queries
// and finish reading their results before calling Close.
func (w *FileWorkspace) Close() error {
	if w == nil || w.release == nil {
		return nil
	}
	if err := w.release(); err != nil {
		return err
	}
	if w.Intersection.remote != nil {
		*w.Intersection.remote = graphPages{cache: AnalysisScratch{fixed: true}}
	}
	*w = FileWorkspace{Analysis: AnalysisScratch{fixed: true}, Traversal: DistributedScratch{fixed: true}, Intersection: IntersectScratch{remote: w.Intersection.remote}}
	return nil
}

// PageRankWorkspace reserves just the two global score vectors on disk.
// Use one per worker. Do not copy it or retain score slices after Close.
type PageRankWorkspace struct {
	Analysis AnalysisScratch
	release  func() error
}

// NewPageRankWorkspace reserves 16 bytes per node for local or distributed
// PageRank. Use NewFileWorkspace for a worker that also needs path outputs.
func NewPageRankWorkspace(dir string, nodeCount uint32) (*PageRankWorkspace, error) {
	size := uint64(nodeCount) * 16
	if size > uint64(^uint(0)>>1) {
		return nil, ErrAnalysisCapacity
	}
	w := &PageRankWorkspace{Analysis: AnalysisScratch{fixed: true, limit: NodeID(nodeCount)}}
	if size == 0 {
		return w, nil
	}
	b, release, err := vgraph.MapGraphWork(dir, int(size))
	if err != nil {
		return nil, err
	}
	w.Analysis.work, w.release = b, release
	return w, nil
}

// Close releases both vectors. Finish all reads before calling it.
func (w *PageRankWorkspace) Close() error {
	if w == nil || w.release == nil {
		return nil
	}
	if err := w.release(); err != nil {
		return err
	}
	*w = PageRankWorkspace{Analysis: AnalysisScratch{fixed: true}}
	return nil
}
