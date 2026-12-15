package graph

import (
	"context"
	"errors"
	"unsafe"
)

// AnalysisScratch belongs to one worker. The zero value grows on demand.
// Pages are invalidated between queries, including after transport errors.
type AnalysisScratch struct {
	// BulkPages trades additional page storage for fewer remote requests.
	// Enable only when every shard understands ReadBulkEdges.
	BulkPages bool
	// ScanPages uses 16 larger slots instead of 64 bulk slots for dense
	// graphs. It takes precedence over BulkPages. Upgrade all peers first.
	ScanPages     bool
	bulkNeighbors []NodeID
	work          []byte
	fixed         bool
	limit         NodeID
	initialized   []uint64
	pages         [64]analysisPage
	query         Expansion
	sources       [blockRows]NodeID
	neighbors     [expansionPage]NodeID
	stats         PPRStats
}

// ReservePages provisions all cache slots at the current page size.
// This is optional. Sequential algorithms such as global PageRank use only
// one slot, so a warm-up call uses less memory for those workloads.
func (s *AnalysisScratch) ReservePages() {
	q := Expansion{Operation: s.edgeOperation()}
	words := q.pageWords()
	for i := range s.pageSlots() {
		p := &s.pages[i].page
		if cap(p.IDs) < words+blockRows {
			p.IDs = make([]NodeID, 0, words+blockRows)
		}
	}
}

func (s *AnalysisScratch) edgeOperation() ReadOperation {
	if s.ScanPages {
		return ReadScanEdges
	}
	if s.BulkPages {
		return ReadBulkEdges
	}
	return readEdges
}

func (s *AnalysisScratch) pageSlots() []analysisPage {
	if s.ScanPages {
		return s.pages[:len(s.pages)*bulkPage/scanPage]
	}
	return s.pages[:]
}

// ReleasePages drops cached page buffers without discarding the worker's
// node arrays or invalidating a borrowed PageRank vector.
func (s *AnalysisScratch) ReleasePages() {
	s.pages = [64]analysisPage{}
	s.bulkNeighbors = nil
}

// LastStats reports mass accounting for the most recent distributed PPR run.
func (s *AnalysisScratch) LastStats() PPRStats { return s.stats }

// WorkingBytes counts retained algorithm arrays and page payloads, excluding
// caller outputs, fixed headers and transport buffers.
func (s *AnalysisScratch) WorkingBytes() int {
	n := cap(s.work) + 8*cap(s.initialized) + 4*cap(s.bulkNeighbors)
	for i := range s.pages {
		n += 4 * cap(s.pages[i].page.IDs)
	}
	return n
}

var ErrAnalysisCapacity = errors.New("graph: analysis exceeds workspace capacity")

const blockRows = 64

type analysisPage struct {
	dir        Direction
	first      NodeID
	rows       int
	skip, next uint64
	ends       [blockRows + 1]uint32
	page       ExpansionPage
}

type pageAccess uint8

const (
	randomPages pageAccess = iota
	replayPages
	sequentialPages
	weightedPages
	narrowWeightedPages
)

type analysisRun struct {
	d         DistributedTraversal
	s         *AnalysisScratch
	ctx       context.Context
	data      []byte
	stride    int
	access    pageAccess
	bulkWidth NodeID
}

func (d *DistributedTraversal) begin(ctx context.Context, s *AnalysisScratch, dir Direction, f EdgeFilter, details bool, width int) (analysisRun, error) {
	if err := ctx.Err(); err != nil {
		return analysisRun{}, err
	}
	if dir == 0 {
		dir = DirOut
	}
	if dir & ^DirBoth != 0 {
		return analysisRun{}, ErrExpansion
	}
	if s == nil {
		s = &AnalysisScratch{}
	}
	size := uint64(d.count) * uint64(width)
	if size > uint64(^uint(0)>>1) || s.fixed && (d.count > s.limit || size > uint64(len(s.work))) {
		return analysisRun{}, ErrAnalysisCapacity
	}
	if len(s.work) < int(size) {
		s.work = make([]byte, size)
	}
	for i := range s.pages {
		s.pages[i].rows = 0
	}
	s.query = Expansion{Direction: dir, Filter: f, Details: details}
	s.query.Operation = s.edgeOperation()
	stride := 1
	if details {
		stride = 4
	}
	return analysisRun{d: *d, s: s, ctx: ctx, data: s.work[:size], stride: stride, access: randomPages}, nil
}

// Take pointer-free arrays from the same aligned heap or mapped byte region.
// Each algorithm takes its 64-bit arrays first, followed by 32-bit arrays.
func takeArray[T ~uint32 | ~uint64 | ~float64](r *analysisRun) []T {
	n := int(r.d.count)
	if n == 0 {
		return nil
	}
	var v T
	size := n * int(unsafe.Sizeof(v))
	a := unsafe.Slice((*T)(unsafe.Pointer(&r.data[0])), n)
	r.data = r.data[size:]
	return a
}

// row fetches contiguous rows together. A row split by a batch boundary
// is refetched on its own so a DFS cursor can always replay the same page
// after eviction. Only the first row can have a continuation.
func (r *analysisRun) row(u NodeID, skip uint64) ([]NodeID, uint64, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, 0, err
	}
	pageWords := r.s.query.pageWords()
	width := NodeID(blockRows)
	if r.bulkWidth != 0 {
		width = r.bulkWidth
	}
	if r.access == narrowWeightedPages {
		width /= 2
	}
	block := u / width
	// Spread a hub's continuation pages across the existing cache so a
	// second pass can replay them. Adjacent shards can also share a block.
	// Probe at most four slots, evicting the home slot if all are busy.
	home := block
	probes := NodeID(1)
	if r.access == sequentialPages {
		home = 0
	} else if r.access == replayPages {
		probes = 4
		// An odd step visits every slot before wrapping on a power-of-two cache.
		home += NodeID(skip*uint64(r.stride)/uint64(pageWords)) * 17
	}
	slots := r.s.pageSlots()
	p := &slots[home%NodeID(len(slots))]
	startAtSource := r.access == sequentialPages
	for probe := range probes {
		slot := &slots[(home+probe)%NodeID(len(slots))]
		if slot.rows == 0 {
			p = slot
			break
		}
		if slot.dir == r.s.query.Direction && slot.skip == skip && u >= slot.first {
			i := u - slot.first
			if i < NodeID(slot.rows) {
				return slot.page.IDs[slot.ends[i] : slot.ends[i+1]-1], slot.next, nil
			}
			if slot.first/width == block {
				startAtSource = true
			}
		}
	}
	route := r.d.routes[r.d.owner(u)]
	first := max(route.Range.Start, block*width)
	// Do not repeatedly fetch a hub at the start of this block when
	// scanning the smaller rows after it.
	if startAtSource {
		first = u
	}
	n := min(width, route.Range.End-first, width-(first%width))
	if skip != 0 {
		first = u
		n = 1
	}
	for {
		p.rows = 0
		q := &r.s.query
		q.Range, q.Skip, q.Sources = route.Range, skip, r.s.sources[:n]
		for i := range q.Sources {
			q.Sources[i] = first + NodeID(i)
		}
		p.page.IDs, p.page.Next = p.page.IDs[:0], 0
		if err := route.Client.Expand(q, &p.page); err != nil {
			return nil, 0, err
		}
		if err := r.ctx.Err(); err != nil {
			return nil, 0, err
		}
		ids := p.page.IDs
		if len(ids) > pageWords+int(n) {
			return nil, 0, ErrExpansion
		}
		p.first, p.skip, p.next, p.dir = first, skip, 0, q.Direction
		for i := 0; i < len(ids); {
			if p.rows == int(n) {
				return nil, 0, ErrExpansion
			}
			if ids[i] == InvalidNodeID {
				i++
				p.rows++
				p.ends[p.rows] = uint32(i)
			} else {
				if ids[i] >= r.d.count || i+r.stride > len(ids) {
					return nil, 0, ErrExpansion
				}
				i += r.stride
			}
		}
		next := p.page.Next
		if len(ids)-p.rows > pageWords {
			return nil, 0, ErrExpansion
		}
		if next == 0 {
			if p.rows == 0 || int(p.ends[p.rows]) != len(ids) {
				return nil, 0, ErrExpansion
			}
		} else {
			if p.rows == int(n) || next <= skip || next-skip > uint64(pageWords/r.stride) {
				return nil, 0, ErrExpansion
			}
			if p.rows == 0 && first == u {
				p.rows, p.ends[1], p.next = 1, uint32(len(ids)+1), next
				return ids, next, nil
			}
		}
		// When several complete rows fill a bulk page, use the largest
		// power-of-two block that fits them. This avoids refetching a
		// split block on out-of-order heap pops. Ignore isolated hubs.
		if pageWords >= bulkPage && r.bulkWidth == 0 && n == blockRows && p.rows > 1 && p.rows < int(n) && (r.access == weightedPages || r.access == randomPages) {
			r.bulkWidth = blockRows
			for r.bulkWidth > NodeID(p.rows) {
				r.bulkWidth /= 2
			}
		} else if pageWords == expansionPage && r.access == weightedPages && p.rows >= blockRows/2 && p.rows < int(n) {
			r.access = narrowWeightedPages
		}
		if i := u - first; i < NodeID(p.rows) {
			return ids[p.ends[i] : p.ends[i+1]-1], 0, nil
		}
		if n == 1 {
			return nil, 0, ErrExpansion
		}
		n -= u - first
		first = u
	}
}

// lazyZero initializes 4 KiB runs only on first access. A small search over
// a large mapping should not dirty four bytes per node before its first hop.
type lazyZero struct {
	values []uint32
	bits   []uint64
}

func (r *analysisRun) lazy(values []uint32) lazyZero {
	n := int((uint64(len(values)) + 65535) / 65536)
	if len(r.s.initialized) < n {
		r.s.initialized = make([]uint64, n)
	} else {
		clear(r.s.initialized[:n])
	}
	return lazyZero{values, r.s.initialized[:n]}
}

func (z lazyZero) ensure(id NodeID) {
	word := &z.bits[id>>16]
	bit := uint64(1) << ((id >> 10) & 63)
	if *word&bit != 0 {
		return
	}
	*word |= bit
	start := int(id) &^ 1023
	clear(z.values[start:][:min(1024, len(z.values)-start)])
}
