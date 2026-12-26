package index

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	gcrMagic0     = 'G'
	gcrMagic1     = 'C'
	gcrMagic2     = 'R'
	gcrMagic3     = '1'
	gcrVersion    = 1
	gcrFlagUndir  = uint8(1)
	gcrHdrLen     = 24
	gcrCRCLen     = 4
	gcrAlpha      = 14 // Beamer top-down -> bottom-up switch: frontierEdges > unvisitedEdges/alpha
	gcrBeta       = 24 // Beamer bottom-up -> top-down switch: nextCount < numVertices/beta
	gcrGallopSkew = 8  // switch two-pointer merge to galloping when deg ratio >= 8x
)

var (
	// ErrGraphInvalid reports invalid vertices, arguments, or directed triangle calls.
	ErrGraphInvalid = errors.New("index: gcr1 invalid graph argument")
	// ErrGraphCorrupt reports any magic, version, CRC32C, bounds, or order violation.
	ErrGraphCorrupt = errors.New("index: gcr1 corrupt graph image")

	gcrCRCTable = crc32c.Table
)

// GraphScratch holds reusable caller-owned pointer-free buffers so warm BFS
// and K-hop queries execute with 0 B/op, 0 allocs/op.
type GraphScratch struct {
	visited      []uint64
	frontier     []uint64
	nextFrontier []uint64
	queue        []uint32
	nextQueue    []uint32
}

// Ensure grows scratch buffers once to accommodate g.
func (sc *GraphScratch) Ensure(g *GraphCSR) {
	v := int(g.numVertices)
	words := (v + 63) / 64
	if cap(sc.visited) < words {
		sc.visited = make([]uint64, words)
	} else {
		sc.visited = sc.visited[:words]
	}
	if cap(sc.frontier) < words {
		sc.frontier = make([]uint64, words)
	} else {
		sc.frontier = sc.frontier[:words]
	}
	if cap(sc.nextFrontier) < words {
		sc.nextFrontier = make([]uint64, words)
	} else {
		sc.nextFrontier = sc.nextFrontier[:words]
	}
	if cap(sc.queue) < v {
		sc.queue = make([]uint32, 0, v)
	} else {
		sc.queue = sc.queue[:0]
	}
	if cap(sc.nextQueue) < v {
		sc.nextQueue = make([]uint32, 0, v)
	} else {
		sc.nextQueue = sc.nextQueue[:0]
	}
}

// GraphCSR (GCR1) is a pointer-free Compressed Sparse Row graph supporting
// direction-optimizing Beamer bit-parallel BFS, K-hop reachability, sorted-CSR
// galloping triangle counting, and fail-closed Castagnoli CRC32C persistence.
//
// Zero goroutines, zero unsafe, zero CGO. Read-only queries are safe
// concurrently with distinct GraphScratch instances.
type GraphCSR struct {
	numVertices uint32
	undirected  bool
	offsets     []uint32
	edges       []uint32
	revOffsets  []uint32 // shares offsets when undirected
	revEdges    []uint32 // shares edges when undirected
}

// BuildGraphCSR builds a canonical deduplicated sorted CSR graph in O(V+E).
// When undirected is true, each edge (u, v) is stored in both directions with
// self-loops removed so CountTriangles and bidirectional BFS are exact.
func BuildGraphCSR(numVertices uint32, rawEdges [][2]uint32, undirected bool) (*GraphCSR, error) {
	v := int(numVertices)
	for _, e := range rawEdges {
		if int(e[0]) >= v || int(e[1]) >= v {
			return nil, ErrGraphInvalid
		}
	}

	offsets, edges := buildSortedCSR(numVertices, rawEdges, false, undirected)
	var revOff, revEdges []uint32
	if undirected {
		revOff, revEdges = offsets, edges
	} else {
		revOff, revEdges = buildSortedCSR(numVertices, rawEdges, true, false)
	}
	return &GraphCSR{
		numVertices: numVertices,
		undirected:  undirected,
		offsets:     offsets,
		edges:       edges,
		revOffsets:  revOff,
		revEdges:    revEdges,
	}, nil
}

func buildSortedCSR(numVertices uint32, rawEdges [][2]uint32, reverse, sym bool) ([]uint32, []uint32) {
	v := int(numVertices)
	counts := make([]uint32, v+1)
	for _, e := range rawEdges {
		src, dst := e[0], e[1]
		if sym {
			if src == dst {
				continue
			}
			counts[src+1]++
			counts[dst+1]++
		} else if reverse {
			counts[dst+1]++
		} else {
			counts[src+1]++
		}
	}
	for i := 1; i <= v; i++ {
		counts[i] += counts[i-1]
	}
	total := counts[v]
	edges := make([]uint32, total)
	cursor := make([]uint32, v)
	copy(cursor, counts[:v])
	for _, e := range rawEdges {
		src, dst := e[0], e[1]
		if sym {
			if src == dst {
				continue
			}
			edges[cursor[src]] = dst
			cursor[src]++
			edges[cursor[dst]] = src
			cursor[dst]++
		} else if reverse {
			edges[cursor[dst]] = src
			cursor[dst]++
		} else {
			edges[cursor[src]] = dst
			cursor[src]++
		}
	}

	// Sort and deduplicate each adjacency list in place.
	newOffsets := make([]uint32, v+1)
	write := uint32(0)
	for u := range v {
		adj := edges[counts[u]:counts[u+1]]
		if len(adj) > 1 {
			slices.Sort(adj)
			k := 1
			for i := 1; i < len(adj); i++ {
				if adj[i] != adj[k-1] {
					adj[k] = adj[i]
					k++
				}
			}
			adj = adj[:k]
		}
		if write != counts[u] {
			copy(edges[write:], adj)
		}
		write += uint32(len(adj))
		newOffsets[u+1] = write
	}
	return newOffsets, edges[:write]
}

// NumVertices returns the vertex count.
func (g *GraphCSR) NumVertices() uint32 { return g.numVertices }

// NumEdges returns the stored directed CSR edge count (2*|E| when undirected).
func (g *GraphCSR) NumEdges() uint32 { return uint32(len(g.edges)) }

// Undirected reports whether the graph is stored symmetrically.
func (g *GraphCSR) Undirected() bool { return g.undirected }

// Degree returns the out-degree (or degree for undirected graphs) of u.
func (g *GraphCSR) Degree(u uint32) uint32 {
	if u >= g.numVertices {
		return 0
	}
	return g.offsets[u+1] - g.offsets[u]
}

// Neighbors returns the sorted outgoing adjacency slice of u.
func (g *GraphCSR) Neighbors(u uint32) []uint32 {
	if u >= g.numVertices {
		return nil
	}
	return g.edges[g.offsets[u]:g.offsets[u+1]]
}

// SerializedSize returns the exact byte length of the GCR1 binary image.
func (g *GraphCSR) SerializedSize() int {
	n := gcrHdrLen + (int(g.numVertices)+1)*4 + len(g.edges)*4 + gcrCRCLen
	if !g.undirected {
		n += (int(g.numVertices)+1)*4 + len(g.revEdges)*4
	}
	return n
}

// BFSInto runs direction-optimizing Beamer push/pull BFS from src, writing
// exact shortest-path hop distances into dst[:V] (-1 if unreachable or > maxHops;
// maxHops < 0 means unbounded). Warm calls execute with 0 B/op, 0 allocs/op.
func (g *GraphCSR) BFSInto(src uint32, maxHops int, dst []int32, sc *GraphScratch) ([]int32, error) {
	if src >= g.numVertices {
		return dst, ErrGraphInvalid
	}
	v := int(g.numVertices)
	if cap(dst) < v {
		dst = make([]int32, v)
	} else {
		dst = dst[:v]
	}
	for i := range dst {
		dst[i] = -1
	}
	if _, err := g.runBFS(src, maxHops, dst, sc); err != nil {
		return dst, err
	}
	return dst, nil
}

// KHopCountInto returns the exact count of vertices reachable from src within
// k hops (inclusive of src at hop 0) at 0 B/op warm.
func (g *GraphCSR) KHopCountInto(src uint32, k int, sc *GraphScratch) (int, error) {
	if src >= g.numVertices {
		return 0, ErrGraphInvalid
	}
	if k < 0 {
		return 0, nil
	}
	return g.runBFS(src, k, nil, sc)
}

func (g *GraphCSR) runBFS(src uint32, maxHops int, dist []int32, sc *GraphScratch) (int, error) {
	sc.Ensure(g)
	clear(sc.visited)
	clear(sc.frontier)
	clear(sc.nextFrontier)

	vCount := int(g.numVertices)
	totalEdges := uint64(len(g.edges))
	unvisitedEdges := totalEdges
	if deg := uint64(g.offsets[src+1] - g.offsets[src]); deg <= unvisitedEdges {
		unvisitedEdges -= deg
	}

	sc.visited[src>>6] |= uint64(1) << uint(src&63)
	if dist != nil {
		dist[src] = 0
	}
	sc.queue = append(sc.queue[:0], src)
	reached := 1
	bottomUp := false
	frontierCount := 1
	frontierEdges := uint64(g.offsets[src+1] - g.offsets[src])
	depth := int32(0)

	// Compute tail mask so bottom-up bitset scans never inspect padding bits >= V.
	words := len(sc.visited)
	tailMask := ^uint64(0)
	if rem := vCount & 63; rem != 0 {
		tailMask = (uint64(1) << uint(rem)) - 1
	}

	for frontierCount > 0 {
		if maxHops >= 0 && int(depth) >= maxHops {
			break
		}
		nextDepth := depth + 1

		if !bottomUp && frontierEdges > unvisitedEdges/gcrAlpha {
			// Switch top-down -> bottom-up: materialize sparse queue into frontier bitset.
			clear(sc.frontier)
			for _, u := range sc.queue {
				sc.frontier[u>>6] |= uint64(1) << uint(u&63)
			}
			bottomUp = true
		}

		if bottomUp {
			clear(sc.nextFrontier)
			nextCount := 0
			var nextEdges uint64
			for w := range words {
				unv := ^sc.visited[w]
				if w == words-1 {
					unv &= tailMask
				}
				base := uint32(w << 6)
				for unv != 0 {
					tz := uint32(bits.TrailingZeros64(unv))
					unv &= unv - 1
					v := base + tz
					start, end := g.revOffsets[v], g.revOffsets[v+1]
					for ei := start; ei < end; ei++ {
						u := g.revEdges[ei]
						if sc.frontier[u>>6]&(uint64(1)<<uint(u&63)) != 0 {
							sc.nextFrontier[w] |= uint64(1) << tz
							if dist != nil {
								dist[v] = nextDepth
							}
							nextCount++
							nextEdges += uint64(g.offsets[v+1] - g.offsets[v])
							break // first matching parent suffices!
						}
					}
				}
			}
			for w := range words {
				sc.visited[w] |= sc.nextFrontier[w]
			}
			reached += nextCount
			if nextEdges <= unvisitedEdges {
				unvisitedEdges -= nextEdges
			} else {
				unvisitedEdges = 0
			}
			frontierCount = nextCount
			frontierEdges = nextEdges
			if nextCount > 0 && nextCount < vCount/gcrBeta {
				// Switch bottom-up -> top-down: materialize bitset back to sparse queue.
				sc.queue = sc.queue[:0]
				for w := range words {
					mw := sc.nextFrontier[w]
					base := uint32(w << 6)
					for mw != 0 {
						tz := uint32(bits.TrailingZeros64(mw))
						mw &= mw - 1
						sc.queue = append(sc.queue, base+tz)
					}
				}
				bottomUp = false
			} else {
				sc.frontier, sc.nextFrontier = sc.nextFrontier, sc.frontier
			}
		} else {
			sc.nextQueue = sc.nextQueue[:0]
			var nextEdges uint64
			for _, u := range sc.queue {
				start, end := g.offsets[u], g.offsets[u+1]
				for ei := start; ei < end; ei++ {
					v := g.edges[ei]
					wi := v >> 6
					bit := uint64(1) << uint(v&63)
					if sc.visited[wi]&bit != 0 {
						continue
					}
					sc.visited[wi] |= bit
					if dist != nil {
						dist[v] = nextDepth
					}
					sc.nextQueue = append(sc.nextQueue, v)
					nextEdges += uint64(g.offsets[v+1] - g.offsets[v])
				}
			}
			reached += len(sc.nextQueue)
			if nextEdges <= unvisitedEdges {
				unvisitedEdges -= nextEdges
			} else {
				unvisitedEdges = 0
			}
			frontierCount = len(sc.nextQueue)
			frontierEdges = nextEdges
			sc.queue, sc.nextQueue = sc.nextQueue, sc.queue
		}
		depth = nextDepth
	}
	return reached, nil
}

// CountTriangles returns the exact count of unordered triangles {u, v, w} with
// u < v < w in an undirected CSR graph using sorted-adjacency intersection
// with galloping search on high-degree skew. Zero allocations, zero goroutines.
func (g *GraphCSR) CountTriangles() (uint64, error) {
	if !g.undirected {
		return 0, ErrGraphInvalid
	}
	var total uint64
	edges := g.edges
	offsets := g.offsets
	for u := uint32(0); u < g.numVertices; u++ {
		uStart, uEnd := offsets[u], offsets[u+1]
		if uEnd-uStart < 2 {
			continue
		}
		adjU := edges[uStart:uEnd]
		// Advance to first neighbor strictly > u.
		i0 := upperBoundU32(adjU, u)
		for i := i0; i+1 < len(adjU); i++ {
			v := adjU[i]
			adjV := edges[offsets[v]:offsets[v+1]]
			j0 := upperBoundU32(adjV, v)
			if j0 >= len(adjV) {
				continue
			}
			total += intersectCountU32(adjU[i+1:], adjV[j0:])
		}
	}
	return total, nil
}

func upperBoundU32(s []uint32, x uint32) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] <= x {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func intersectCountU32(a, b []uint32) uint64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	var cnt uint64
	if len(a)*gcrGallopSkew <= len(b) {
		// Galloping search avoids scanning long hub adjacency lists.
		j := 0
		for _, x := range a {
			if j >= len(b) {
				break
			}
			if b[j] > x {
				continue
			}
			if b[j] == x {
				cnt++
				j++
				continue
			}
			step := 1
			hi := j + step
			for hi < len(b) && b[hi] < x {
				j = hi
				step <<= 1
				hi = j + step
			}
			if hi > len(b) {
				hi = len(b)
			}
			lo := j + 1
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if b[mid] < x {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < len(b) && b[lo] == x {
				cnt++
				j = lo + 1
			} else {
				j = lo
			}
		}
		return cnt
	}
	// Two-pointer merge when degrees are balanced.
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va == vb {
			cnt++
			i++
			j++
		} else if va < vb {
			i++
		} else {
			j++
		}
	}
	return cnt
}

// MarshalInto encodes g into canonical GCR1 wire format with Castagnoli CRC32C.
func (g *GraphCSR) MarshalInto(dst []byte) []byte {
	need := g.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	clear(dst[:gcrHdrLen])
	dst[0], dst[1], dst[2], dst[3] = gcrMagic0, gcrMagic1, gcrMagic2, gcrMagic3
	dst[4] = gcrVersion
	if g.undirected {
		dst[5] = gcrFlagUndir
	}
	binary.LittleEndian.PutUint32(dst[8:12], g.numVertices)
	binary.LittleEndian.PutUint32(dst[12:16], uint32(len(g.edges)))
	if !g.undirected {
		binary.LittleEndian.PutUint32(dst[16:20], uint32(len(g.revEdges)))
	}

	p := gcrHdrLen
	for _, x := range g.offsets {
		binary.LittleEndian.PutUint32(dst[p:p+4], x)
		p += 4
	}
	for _, x := range g.edges {
		binary.LittleEndian.PutUint32(dst[p:p+4], x)
		p += 4
	}
	if !g.undirected {
		for _, x := range g.revOffsets {
			binary.LittleEndian.PutUint32(dst[p:p+4], x)
			p += 4
		}
		for _, x := range g.revEdges {
			binary.LittleEndian.PutUint32(dst[p:p+4], x)
			p += 4
		}
	}
	binary.LittleEndian.PutUint32(dst[p:p+4], crc32.Checksum(dst[:p], gcrCRCTable))
	return dst
}

// OpenGCR1 decodes and strictly validates a GCR1 wire image, failing closed on
// any magic, version, flag, CRC32C, length, offset, bound, or ordering error.
func OpenGCR1(raw []byte) (*GraphCSR, error) {
	if len(raw) < gcrHdrLen+gcrCRCLen {
		return nil, ErrGraphCorrupt
	}
	if raw[0] != gcrMagic0 || raw[1] != gcrMagic1 || raw[2] != gcrMagic2 || raw[3] != gcrMagic3 {
		return nil, ErrGraphCorrupt
	}
	flags := raw[5]
	if raw[4] != gcrVersion || (flags&^gcrFlagUndir) != 0 ||
		raw[6] != 0 || raw[7] != 0 || binary.LittleEndian.Uint32(raw[20:24]) != 0 {
		return nil, ErrGraphCorrupt
	}
	undir := flags&gcrFlagUndir != 0
	nV := uint64(binary.LittleEndian.Uint32(raw[8:12]))
	nE := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	nRev := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	if undir && nRev != 0 {
		return nil, ErrGraphCorrupt
	}
	if !undir && nRev != nE {
		return nil, ErrGraphCorrupt
	}
	want := uint64(gcrHdrLen) + (nV+1)*4 + nE*4 + uint64(gcrCRCLen)
	if !undir {
		want += (nV+1)*4 + nRev*4
	}
	if want != uint64(len(raw)) {
		return nil, ErrGraphCorrupt
	}
	bodyEnd := len(raw) - gcrCRCLen
	if crc32.Checksum(raw[:bodyEnd], gcrCRCTable) != binary.LittleEndian.Uint32(raw[bodyEnd:]) {
		return nil, ErrGraphCorrupt
	}

	p := gcrHdrLen
	offsets, p, err := decodeValidatedCSR(raw, p, uint32(nV), uint32(nE))
	if err != nil {
		return nil, err
	}
	edges, p, err := decodeValidatedEdges(raw, p, nV, nE)
	if err != nil {
		return nil, err
	}
	if err := validateAdjacencyOrder(offsets, edges, undir); err != nil {
		return nil, err
	}

	revOff, revEdges := offsets, edges
	if !undir {
		revOff, p, err = decodeValidatedCSR(raw, p, uint32(nV), uint32(nRev))
		if err != nil {
			return nil, err
		}
		revEdges, p, err = decodeValidatedEdges(raw, p, nV, nRev)
		if err != nil {
			return nil, err
		}
		if err := validateAdjacencyOrder(revOff, revEdges, false); err != nil {
			return nil, err
		}
	}

	return &GraphCSR{
		numVertices: uint32(nV),
		undirected:  undir,
		offsets:     offsets,
		edges:       edges,
		revOffsets:  revOff,
		revEdges:    revEdges,
	}, nil
}

func decodeValidatedCSR(raw []byte, p int, nV, nE uint32) ([]uint32, int, error) {
	offsets := make([]uint32, int(nV)+1)
	for i := range offsets {
		x := binary.LittleEndian.Uint32(raw[p : p+4])
		p += 4
		if x > nE || (i > 0 && x < offsets[i-1]) {
			return nil, 0, ErrGraphCorrupt
		}
		offsets[i] = x
	}
	if offsets[0] != 0 || offsets[nV] != nE {
		return nil, 0, ErrGraphCorrupt
	}
	return offsets, p, nil
}

func decodeValidatedEdges(raw []byte, p int, nV, nE uint64) ([]uint32, int, error) {
	edges := make([]uint32, nE)
	for i := range int(nE) {
		e := binary.LittleEndian.Uint32(raw[p : p+4])
		p += 4
		if uint64(e) >= nV {
			return nil, 0, ErrGraphCorrupt
		}
		edges[i] = e
	}
	return edges, p, nil
}

func validateAdjacencyOrder(offsets, edges []uint32, noSelfLoops bool) error {
	for u := range len(offsets) - 1 {
		s, e := offsets[u], offsets[u+1]
		for i := s; i < e; i++ {
			v := edges[i]
			if noSelfLoops && int(v) == u {
				return ErrGraphCorrupt
			}
			if i > s && v <= edges[i-1] {
				return ErrGraphCorrupt
			}
		}
	}
	return nil
}
