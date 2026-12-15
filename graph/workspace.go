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

// NewFileWorkspace provisions scratch for nodeCount nodes. Pass Nodes[:0]
// and Offsets[:0] to path, traversal and component calls to keep their outputs
// off the Go heap. For PPR use a positive TopK to bound caller-owned scores.
// File space is reserved at creation. Use a disk-backed directory, not tmpfs.
func NewFileWorkspace(dir string, nodeCount uint32) (*FileWorkspace, error) {
	n := uint64(nodeCount)
	words := (n + 63) / 64
	size := 36*n + 4 + 8*words
	if size > uint64(^uint(0)>>1) {
		return nil, ErrAnalysisCapacity
	}
	b, release, err := vgraph.MapGraphWork(dir, int(size))
	if err != nil {
		return nil, err
	}
	w := &FileWorkspace{release: release}
	if words != 0 {
		w.Traversal.visited = unsafe.Slice((*uint64)(unsafe.Pointer(&b[0])), int(words))
	}
	w.Traversal.fixed = true
	w.Traversal.limit, w.Analysis.limit = NodeID(nodeCount), NodeID(nodeCount)
	b = b[8*words:]
	w.Analysis.work = b[: 28*n : 28*n]
	w.Analysis.fixed = true
	// Intersection and BFS share the visited bitmap. The candidate list
	// borrows analysis space. Only one operation may use this workspace.
	g := &graphPages{seen: w.Traversal.visited}
	g.cache.fixed, g.cache.limit = true, NodeID(nodeCount)
	if n != 0 {
		g.candidates = unsafe.Slice((*NodeID)(unsafe.Pointer(&b[0])), int(n))[:0]
	}
	w.Intersection.remote = g
	b = b[28*n:]
	w.Nodes = unsafe.Slice((*NodeID)(unsafe.Pointer(&b[0])), int(n))[:0]
	w.Offsets = unsafe.Slice((*uint32)(unsafe.Pointer(&b[4*n])), int(n)+1)[:0]
	return w, nil
}

// Close releases the mapping and its temporary storage. Stop all queries
// and finish reading their results before calling Close.
func (w *FileWorkspace) Close() error {
	if w == nil || w.release == nil {
		return nil
	}
	release := w.release
	if w.Intersection.remote != nil {
		*w.Intersection.remote = graphPages{cache: AnalysisScratch{fixed: true}}
	}
	*w = FileWorkspace{Analysis: AnalysisScratch{fixed: true}, Traversal: DistributedScratch{fixed: true}, Intersection: IntersectScratch{remote: w.Intersection.remote}}
	return release()
}
