package hnsw

import (
	"math/bits"
)

// FilteredSearchMode selects how predicate-filtered vector search executes.
type FilteredSearchMode uint8

const (
	// FilteredModeAuto adaptively chooses exact SIMD RaBitQ-ex bitmap scanning
	// when the predicate bitmap is small and ACORN 2-hop graph expansion otherwise.
	FilteredModeAuto FilteredSearchMode = iota
	// FilteredModeACORN forces ACORN-inspired 2-hop predicate-aware graph expansion.
	FilteredModeACORN
	// FilteredModeExactBitmap forces exact RaBitQ-ex SIMD bitset scanning.
	FilteredModeExactBitmap
)

// String returns the canonical name of the filtered search mode.
func (m FilteredSearchMode) String() string {
	switch m {
	case FilteredModeAuto:
		return "auto"
	case FilteredModeACORN:
		return "acorn_2hop"
	case FilteredModeExactBitmap:
		return "exact_rabitq_bitmap"
	default:
		return "unknown"
	}
}

// FilteredSearchOptions configures predicate-aware VVR1 search.
type FilteredSearchOptions struct {
	// Ef sets the beam width for ACORN graph expansion (default max(k*4, 64)).
	Ef int
	// ExactScanThreshold forces exact SIMD RaBitQ-ex bitmap scan when
	// allowedCount <= ExactScanThreshold (0 uses an adaptive default).
	ExactScanThreshold int
	// TwoHopGamma caps candidate admissions per expanded node during 2-hop
	// expansion (0 defaults to max(maxDegree*2, 64)).
	TwoHopGamma int
	// Rerank specifies how many top quantized candidates are reranked using
	// exact float32 vectors in SearchFilteredRerankInto (0 disables rerank).
	Rerank int
	// Mode overrides adaptive strategy selection (default FilteredModeAuto).
	Mode FilteredSearchMode
}

// FilteredSearchStats captures per-query execution telemetry.
type FilteredSearchStats struct {
	ModeUsed         FilteredSearchMode
	AllowedCount     int
	Selectivity      float64
	NodesExpanded    int
	CandidatesScored int
	TwoHopAdmitted   int
}

// FilteredVVRScratch holds caller-owned reusable buffers for zero-allocation
// filtered search over a VamanaRaBitQ index. Zero heap allocations warm.
type FilteredVVRScratch struct {
	vvr VamanaRaBitQScratch

	hopVisited []uint32
	hopGen     uint32
	exactIDs   []int
	exactDists []float32
	zcIDs      []uint32
	zcDists    []float32
	rerankBuf  []vvr1Cand
}

func (sc *FilteredVVRScratch) prepareFiltered(count, ef, maxDegree, twoHopCap int) {
	sc.vvr.prepare(count, ef, maxDegree)
	needNbr := max(twoHopCap, 12)
	if cap(sc.vvr.nbrIDs) < needNbr {
		sc.vvr.nbrIDs = make([]uint32, 0, needNbr)
	}
	if cap(sc.vvr.nbrDists) < needNbr {
		sc.vvr.nbrDists = make([]float32, 0, needNbr)
	}
	if cap(sc.hopVisited) < count {
		sc.hopVisited = make([]uint32, count)
		sc.hopGen = 1
	} else {
		sc.hopVisited = sc.hopVisited[:count]
		sc.hopGen++
		if sc.hopGen == 0 {
			clear(sc.hopVisited)
			sc.hopGen = 1
		}
	}
}

func (sc *FilteredVVRScratch) ensureExactBuffers(k int) {
	if cap(sc.exactIDs) < k {
		sc.exactIDs = make([]int, 0, k)
	} else {
		sc.exactIDs = sc.exactIDs[:0]
	}
	if cap(sc.exactDists) < k {
		sc.exactDists = make([]float32, 0, k)
	} else {
		sc.exactDists = sc.exactDists[:0]
	}
}

// bitsetContains reports whether id is set in bitset (fail-closed on bounds).
func bitsetContains(bitset []uint64, id int) bool {
	if id < 0 {
		return false
	}
	wi := id >> 6
	if wi >= len(bitset) {
		return false
	}
	return (bitset[wi] & (uint64(1) << (uint(id) & 63))) != 0
}

// CountBitset counts set bits in bitset covering vector IDs [0, limit).
func CountBitset(bitset []uint64, limit int) int {
	if limit <= 0 || len(bitset) == 0 {
		return 0
	}
	fullWords := limit >> 6
	if fullWords > len(bitset) {
		fullWords = len(bitset)
	}
	total := 0
	for i := range fullWords {
		total += bits.OnesCount64(bitset[i])
	}
	if rem := limit & 63; rem > 0 && fullWords < len(bitset) {
		mask := (uint64(1) << uint(rem)) - 1
		total += bits.OnesCount64(bitset[fullWords] & mask)
	}
	return total
}

func (v *VamanaRaBitQ) acornSeedBeam(
	bitset []uint64,
	targetSeeds int,
	sc *FilteredVVRScratch,
	stats *FilteredSearchStats,
) {
	visited := sc.vvr.visited
	gen := sc.vvr.gen
	nbrIDs := sc.vvr.nbrIDs[:0]
	maxDeg := v.maxDegree
	count := v.count
	ep := int(v.entryPoint)

	// Prefer predicate-matching nodes near the graph medoid (0-hop, 1-hop, 2-hop).
	if ep < count && bitsetContains(bitset, ep) {
		visited[ep] = gen
		nbrIDs = append(nbrIDs, uint32(ep))
	}
	if len(nbrIDs) < targetSeeds && ep < count {
		base := ep * maxDeg
		deg := v.degreeAt(ep)
		for j := range deg {
			n1 := int(v.neighborAt(base, j))
			if n1 >= count {
				continue
			}
			if bitsetContains(bitset, n1) && visited[n1] != gen {
				visited[n1] = gen
				nbrIDs = append(nbrIDs, uint32(n1))
				if len(nbrIDs) >= targetSeeds {
					break
				}
			}
		}
	}
	// If the medoid neighborhood has too few matching nodes, pull diverse seeds
	// directly from set bitset words so the beam cannot stall on an isolated island.
	if len(nbrIDs) < targetSeeds {
		numWords := len(bitset)
		stride := max(1, numWords/max(targetSeeds, 1))
		for start := 0; start < stride && len(nbrIDs) < targetSeeds; start++ {
			for wi := start; wi < numWords && len(nbrIDs) < targetSeeds; wi += stride {
				w := bitset[wi]
				for w != 0 && len(nbrIDs) < targetSeeds {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					id := (wi << 6) + bit
					if id >= count {
						break
					}
					if visited[id] != gen {
						visited[id] = gen
						nbrIDs = append(nbrIDs, uint32(id))
					}
				}
			}
		}
	}
	sc.vvr.nbrIDs = nbrIDs
	if len(nbrIDs) == 0 {
		return
	}
	if len(nbrIDs) > 1 {
		insertionSortUint32(nbrIDs)
	}
	if cap(sc.vvr.nbrDists) < len(nbrIDs) {
		sc.vvr.nbrDists = make([]float32, len(nbrIDs))
	}
	nbrDists := sc.vvr.nbrDists[:len(nbrIDs)]
	v.scoreBatchInto(&sc.vvr.rq, nbrIDs, nbrDists)
	sc.vvr.nbrDists = nbrDists
	stats.CandidatesScored += len(nbrIDs)

	beam := sc.vvr.beam
	expanded := sc.vvr.expanded
	for i, id := range nbrIDs {
		d := nbrDists[i]
		pos := len(beam)
		for pos > 0 && d < beam[pos-1].dist {
			pos--
		}
		beam = append(beam, vvr1Cand{})
		expanded = append(expanded, false)
		copy(beam[pos+1:], beam[pos:])
		copy(expanded[pos+1:], expanded[pos:])
		beam[pos] = vvr1Cand{id: id, dist: d}
		expanded[pos] = false
	}
	sc.vvr.beam = beam
	sc.vvr.expanded = expanded
}

// acornBeamSearch executes ACORN-inspired predicate-aware 2-hop graph expansion.
// Only predicate-matching nodes enter the beam and consume RaBitQ-ex distance
// evaluations; non-matching 1-hop neighbors act strictly as zero-score bridges
// to discover predicate-matching 2-hop neighbors. Zero heap allocations warm.
func (v *VamanaRaBitQ) acornBeamSearch(
	query []float32,
	bitset []uint64,
	ef int,
	twoHopCap int,
	sc *FilteredVVRScratch,
	stats *FilteredSearchStats,
) error {
	if err := v.prepareQuery(&sc.vvr.rq, query); err != nil {
		return err
	}
	sc.prepareFiltered(v.count, ef, v.maxDegree, twoHopCap)

	targetSeeds := min(ef, stats.AllowedCount, 12)
	v.acornSeedBeam(bitset, targetSeeds, sc, stats)

	beam := sc.vvr.beam
	expanded := sc.vvr.expanded
	visited := sc.vvr.visited
	gen := sc.vvr.gen
	hopVisited := sc.hopVisited
	hopGen := sc.hopGen
	nbrIDs := sc.vvr.nbrIDs
	nbrDists := sc.vvr.nbrDists
	maxDeg := v.maxDegree
	count := v.count

	for {
		cur := -1
		for i := range beam {
			if !expanded[i] {
				cur = i
				break
			}
		}
		if cur < 0 {
			break
		}
		expanded[cur] = true
		stats.NodesExpanded++

		u := int(beam[cur].id)
		base := u * maxDeg
		deg := v.degreeAt(u)
		nbrIDs = nbrIDs[:0]

		// Pass 1: admit all unvisited predicate-matching 1-hop neighbors.
		for j := range deg {
			n1 := int(v.neighborAt(base, j))
			if n1 >= count || visited[n1] == gen {
				continue
			}
			if bitsetContains(bitset, n1) {
				visited[n1] = gen
				nbrIDs = append(nbrIDs, uint32(n1))
				if len(nbrIDs) >= twoHopCap {
					break
				}
			}
		}

		// Pass 2 (ACORN 2-hop bridge expansion): traverse non-matching 1-hop
		// neighbors without scoring them to admit matching 2-hop neighbors.
		if len(nbrIDs) < twoHopCap {
			for j := range deg {
				n1 := int(v.neighborAt(base, j))
				if n1 >= count || bitsetContains(bitset, n1) || hopVisited[n1] == hopGen {
					continue
				}
				hopVisited[n1] = hopGen
				base2 := n1 * maxDeg
				deg2 := v.degreeAt(n1)
				for j2 := range deg2 {
					n2 := int(v.neighborAt(base2, j2))
					if n2 >= count || visited[n2] == gen {
						continue
					}
					if bitsetContains(bitset, n2) {
						visited[n2] = gen
						nbrIDs = append(nbrIDs, uint32(n2))
						stats.TwoHopAdmitted++
						if len(nbrIDs) >= twoHopCap {
							break
						}
					}
				}
				if len(nbrIDs) >= twoHopCap {
					break
				}
			}
		}

		if len(nbrIDs) == 0 {
			continue
		}
		if len(nbrIDs) > 1 {
			insertionSortUint32(nbrIDs)
		}
		nbrDists = nbrDists[:len(nbrIDs)]
		v.scoreBatchInto(&sc.vvr.rq, nbrIDs, nbrDists)
		stats.CandidatesScored += len(nbrIDs)

		for i, nid := range nbrIDs {
			d := nbrDists[i]
			if d != d {
				continue
			}
			if len(beam) == ef && d >= beam[ef-1].dist {
				continue
			}
			pos := len(beam)
			for pos > 0 && d < beam[pos-1].dist {
				pos--
			}
			if len(beam) < ef {
				beam = append(beam, vvr1Cand{})
				expanded = append(expanded, false)
			}
			copy(beam[pos+1:], beam[pos:])
			copy(expanded[pos+1:], expanded[pos:])
			beam[pos] = vvr1Cand{id: nid, dist: d}
			expanded[pos] = false
		}
	}

	sc.vvr.beam = beam
	sc.vvr.expanded = expanded
	sc.vvr.nbrIDs = nbrIDs
	sc.vvr.nbrDists = nbrDists
	return nil
}
