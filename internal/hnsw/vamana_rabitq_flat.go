package hnsw

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

const (
	vvr1Magic0    = 'V'
	vvr1Magic1    = 'V'
	vvr1Magic2    = 'R'
	vvr1Magic3    = '1'
	vvr1Version   = 1
	vvr1HdrLen    = 56
	vvr1CRCOffset = 52

	vvr1FlagHasCentroid = 1 << 0
	vvr1MaxDegreeCap    = 255 // fits in uint8 degrees slab (1 B/vec)
	vvr1DefaultDegree   = 32
	vvr1DefaultLBuild   = 100
	vvr1DefaultAlpha    = float32(1.2)
	vvr1DefaultBits     = 4
	vvr1MedoidSampleCap = 512
)

// ErrVVR1Corrupt reports a truncated, overflowed, out-of-bounds, or CRC-failed VVR1 buffer.
var ErrVVR1Corrupt = errors.New("hnsw: corrupt VVR1 Vamana RaBitQ index")

// VamanaRaBitQConfig configures construction of a flat single-layer Vamana graph
// paired with inline 4-bit (or 2-bit) RaBitQ-ex FastScan quantization (VVR1).
type VamanaRaBitQConfig struct {
	// Dim is the vector dimensionality (required, 1..65536).
	Dim int
	// Metric selects MetricCosine, MetricL2, or MetricInnerProduct.
	Metric Metric
	// Bits selects RaBitQ-ex width per coordinate (default 4; 2 or 4 supported).
	Bits int
	// MaxDegree is the fixed graph out-degree R (default 32, max 255).
	MaxDegree int
	// LBuild is the greedy search beam width during Vamana construction (default 100).
	LBuild int
	// Alpha is the DiskANN RobustPrune distance multiplier (default 1.2, must be >= 1.0).
	Alpha float32
	// Seed initializes deterministic rotation signs, initial random graph, and visit order.
	Seed uint64
}

func (c VamanaRaBitQConfig) normalize() (VamanaRaBitQConfig, error) {
	if c.Dim <= 0 || c.Dim > maxAllowedDim {
		return VamanaRaBitQConfig{}, fmt.Errorf("%w: dim %d out of range [1, %d]", ErrInvalidConfig, c.Dim, maxAllowedDim)
	}
	if !c.Metric.Valid() {
		return VamanaRaBitQConfig{}, fmt.Errorf("%w: unsupported metric %d", ErrInvalidConfig, c.Metric)
	}
	if c.Bits == 0 {
		c.Bits = vvr1DefaultBits
	}
	if c.Bits != 2 && c.Bits != 4 {
		return VamanaRaBitQConfig{}, fmt.Errorf("%w: bits %d must be 2 or 4", ErrInvalidConfig, c.Bits)
	}
	if c.MaxDegree == 0 {
		c.MaxDegree = vvr1DefaultDegree
	}
	if c.MaxDegree < 1 || c.MaxDegree > vvr1MaxDegreeCap {
		return VamanaRaBitQConfig{}, fmt.Errorf("%w: maxDegree %d out of range [1, %d]", ErrInvalidConfig, c.MaxDegree, vvr1MaxDegreeCap)
	}
	if c.LBuild == 0 {
		c.LBuild = vvr1DefaultLBuild
	}
	if c.LBuild < c.MaxDegree {
		c.LBuild = c.MaxDegree
	}
	if c.Alpha == 0 {
		c.Alpha = vvr1DefaultAlpha
	}
	if !isFiniteF64(float64(c.Alpha)) || c.Alpha < 1.0 {
		return VamanaRaBitQConfig{}, fmt.Errorf("%w: alpha %v must be finite and >= 1.0", ErrInvalidConfig, c.Alpha)
	}
	if c.Seed == 0 {
		c.Seed = DefaultSeed
	}
	return c, nil
}

type vvr1Cand struct {
	id   uint32
	dist float32
}

// VamanaRaBitQScratch holds caller-owned reusable state for strict zero-alloc
// SearchInto and SearchRerankInto queries.
type VamanaRaBitQScratch struct {
	rq        RaBitQExQuery
	visited   []uint32
	gen       uint32
	beam      []vvr1Cand
	expanded  []bool
	nbrIDs    []uint32
	nbrDists  []float32
	rerankBuf []vvr1Cand
}

func (sc *VamanaRaBitQScratch) prepare(count, ef, maxDegree int) {
	if cap(sc.visited) < count {
		sc.visited = make([]uint32, count)
		sc.gen = 1
	} else {
		sc.visited = sc.visited[:count]
		sc.gen++
		if sc.gen == 0 {
			clear(sc.visited)
			sc.gen = 1
		}
	}
	if cap(sc.beam) < ef {
		sc.beam = make([]vvr1Cand, 0, ef)
		sc.expanded = make([]bool, 0, ef)
	} else {
		sc.beam = sc.beam[:0]
		sc.expanded = sc.expanded[:0]
	}
	if cap(sc.nbrIDs) < maxDegree {
		sc.nbrIDs = make([]uint32, 0, maxDegree)
		sc.nbrDists = make([]float32, 0, maxDegree)
	} else {
		sc.nbrIDs = sc.nbrIDs[:0]
		sc.nbrDists = sc.nbrDists[:0]
	}
}

// VamanaRaBitQ is a flat, pointer-free single-layer Vamana ANN graph with inline
// 4-bit (or 2-bit) RaBitQ-ex 16-vector FastScan quantization (VVR1 format).
//
// In memory and when opened via OpenVamanaRaBitQZeroCopy, all adjacency, degree,
// code, and metadata storage consists strictly of flat pointer-free slices so
// Go's GC scans zero pointers regardless of vector count. Zero unsafe is used.
type VamanaRaBitQ struct {
	dim        int
	paddedDim  int
	bits       int
	byteGroups int
	maxDegree  int
	count      int
	entryPoint uint32
	metric     Metric
	seed       uint64
	alpha      float32

	// Owned flat storage (built in memory).
	degrees []uint8
	adj     []uint32
	quant   *RaBitQExStore

	// Zero-copy view storage (non-nil when opened via OpenVamanaRaBitQZeroCopy).
	zeroCopy   bool
	rawDegrees []byte
	rawAdj     []byte
	rawBlocks  []byte
	rawMeta    []byte
	centroid   []float32
	signs1     []float32
	signs2     []float32
}

// Len returns the number of indexed vectors.
func (v *VamanaRaBitQ) Len() int { return v.count }

// Dim returns the vector dimensionality.
func (v *VamanaRaBitQ) Dim() int { return v.dim }

// MaxDegree returns the fixed Vamana out-degree R.
func (v *VamanaRaBitQ) MaxDegree() int { return v.maxDegree }

// EntryPoint returns the graph medoid node ID.
func (v *VamanaRaBitQ) EntryPoint() uint32 { return v.entryPoint }

// Metric returns the distance metric.
func (v *VamanaRaBitQ) Metric() Metric { return v.metric }

// Bits returns the RaBitQ-ex bit width per coordinate (2 or 4).
func (v *VamanaRaBitQ) Bits() int { return v.bits }

// Bytes returns the serialized VVR1 byte size (header + degrees + adj + RaBitQ-ex payload).
func (v *VamanaRaBitQ) Bytes() int {
	degPad := (v.count + 3) &^ 3
	adjBytes := v.count * v.maxDegree * 4
	numBlocks := (v.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	blkBytes := numBlocks * v.byteGroups * rabitqExBlockVecs
	metaBytes := v.count * rabitqExMetaFloats * 4
	centBytes := 0
	if v.hasCentroid() {
		centBytes = v.dim * 4
	}
	return vvr1HdrLen + degPad + adjBytes + centBytes + blkBytes + metaBytes
}

func (v *VamanaRaBitQ) hasCentroid() bool {
	if v.zeroCopy {
		return len(v.centroid) != 0
	}
	return v.quant != nil && len(v.quant.centroid) != 0
}

type splitMix64 struct {
	s uint64
}

func (r *splitMix64) next() uint64 {
	r.s += 0x9e3779b97f4a7c15
	return idxutil.SplitMix64(r.s)
}

func vvr1ExactDist(metric Metric, a, b []float32) float32 {
	switch metric {
	case MetricL2:
		d2 := L2SqF32(a, b)
		if d2 <= 0 {
			return 0
		}
		return float32(math.Sqrt(float64(d2)))
	case MetricCosine:
		return CosineF32(a, b)
	default:
		return -DotF32(a, b)
	}
}

// BuildVamanaRaBitQ constructs a flat single-layer Vamana graph with inline
// RaBitQ-ex FastScan quantization over vecs (len = n * cfg.Dim, contiguous row-major).
func BuildVamanaRaBitQ(cfg VamanaRaBitQConfig, vecs []float32) (*VamanaRaBitQ, error) {
	nc, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	if len(vecs)%nc.Dim != 0 {
		return nil, fmt.Errorf("%w: vecs length %d not divisible by dim %d", ErrInvalidConfig, len(vecs), nc.Dim)
	}
	n := len(vecs) / nc.Dim
	paddedDim, byteGroups, ok := rabitqExGeometry(nc.Dim, nc.Bits)
	if !ok {
		return nil, ErrVVR1Corrupt
	}
	if n == 0 {
		q, err := NewRaBitQExStore(nc.Dim, nc.Bits, nc.Metric, nc.Seed, nil)
		if err != nil {
			return nil, err
		}
		return &VamanaRaBitQ{
			dim:        nc.Dim,
			paddedDim:  paddedDim,
			bits:       nc.Bits,
			byteGroups: byteGroups,
			maxDegree:  nc.MaxDegree,
			metric:     nc.Metric,
			seed:       nc.Seed,
			alpha:      nc.Alpha,
			quant:      q,
		}, nil
	}

	dim := nc.Dim
	vecAt := func(id int) []float32 {
		return vecs[id*dim : (id+1)*dim]
	}

	// 1. Compute centroid (float64 accumulation) for residual RaBitQ-ex quantization.
	var centroid []float32
	if n > 1 {
		sum := make([]float64, dim)
		for i := range n {
			v := vecAt(i)
			for d := range dim {
				sum[d] += float64(v[d])
			}
		}
		centroid = make([]float32, dim)
		invN := 1.0 / float64(n)
		for d := range dim {
			centroid[d] = float32(sum[d] * invN)
		}
	}

	// 2. Quantize all vectors into a 100% pointer-free RaBitQExStore.
	// Use centroid-centered residuals for MetricL2 (shift-invariant distance).
	// For MetricCosine and MetricInnerProduct, keep RaBitQ-ex origin-centered so
	// the estimated inner product matches <x, q> without missing cross terms.
	var quantCentroid []float32
	if nc.Metric == MetricL2 {
		quantCentroid = centroid
	}
	qStore, err := NewRaBitQExStore(dim, nc.Bits, nc.Metric, nc.Seed, quantCentroid)
	if err != nil {
		return nil, err
	}
	qStore.Reserve(n)
	var qScratch RaBitQExScratch
	for i := range n {
		if _, err := qStore.Add(vecAt(i), &qScratch); err != nil {
			return nil, err
		}
	}

	// 3. Find medoid (closest vector to centroid across deterministic sample).
	entryPoint := uint32(0)
	if n > 1 {
		bestDist := float32(math.Inf(1))
		step := 1
		if n > vvr1MedoidSampleCap {
			step = n / vvr1MedoidSampleCap
		}
		for i := 0; i < n; i += step {
			d2 := L2SqF32(vecAt(i), centroid)
			if d2 < bestDist {
				bestDist = d2
				entryPoint = uint32(i)
			}
		}
	}

	// 4. Allocate flat pointer-free adjacency slab & initialize deterministic random graph.
	R := nc.MaxDegree
	if R > n-1 {
		R = n - 1
	}
	degrees := make([]uint8, n)
	adj := make([]uint32, n*nc.MaxDegree)
	if n == 1 || R == 0 {
		return &VamanaRaBitQ{
			dim:        dim,
			paddedDim:  paddedDim,
			bits:       nc.Bits,
			byteGroups: byteGroups,
			maxDegree:  nc.MaxDegree,
			count:      n,
			entryPoint: entryPoint,
			metric:     nc.Metric,
			seed:       nc.Seed,
			alpha:      nc.Alpha,
			degrees:    degrees,
			adj:        adj,
			quant:      qStore,
		}, nil
	}

	rng := splitMix64{s: nc.Seed ^ 0x243f6a8885a308d3}
	for i := range n {
		base := i * nc.MaxDegree
		deg := 0
		for deg < R {
			cand := int(rng.next() % uint64(n))
			if cand == i {
				continue
			}
			dup := false
			for j := range deg {
				if adj[base+j] == uint32(cand) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			adj[base+deg] = uint32(cand)
			deg++
		}
		degrees[i] = uint8(deg)
	}

	// 5. Two-pass DiskANN Vamana refinement (pass 1: alpha=1.0, pass 2: cfg.Alpha).
	perm := make([]uint32, n)
	for i := range n {
		perm[i] = uint32(i)
	}
	visited := make([]uint32, n)
	gen := uint32(1)
	beam := make([]vvr1Cand, 0, nc.LBuild)
	expanded := make([]bool, 0, nc.LBuild)
	candPool := make([]vvr1Cand, 0, nc.LBuild+R+1)
	pruned := make([]uint32, 0, nc.MaxDegree)

	greedyExact := func(pID uint32, target []float32, ef int) []vvr1Cand {
		gen++
		if gen == 0 {
			clear(visited)
			gen = 1
		}
		beam = beam[:0]
		expanded = expanded[:0]
		candPool = candPool[:0]

		startDist := vvr1ExactDist(nc.Metric, target, vecAt(int(entryPoint)))
		visited[entryPoint] = gen
		beam = append(beam, vvr1Cand{id: entryPoint, dist: startDist})
		expanded = append(expanded, false)
		candPool = append(candPool, vvr1Cand{id: entryPoint, dist: startDist})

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
			u := int(beam[cur].id)
			base := u * nc.MaxDegree
			deg := int(degrees[u])
			for j := range deg {
				vID := adj[base+j]
				if visited[vID] == gen {
					continue
				}
				visited[vID] = gen
				d := vvr1ExactDist(nc.Metric, target, vecAt(int(vID)))
				if vID != pID {
					candPool = append(candPool, vvr1Cand{id: vID, dist: d})
				}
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
				beam[pos] = vvr1Cand{id: vID, dist: d}
				expanded[pos] = false
			}
		}
		return candPool
	}

	robustPrune := func(pID uint32, cands []vvr1Cand, alpha float32) {
		// Deduplicate and drop self.
		slices.SortFunc(cands, func(a, b vvr1Cand) int {
			if a.dist < b.dist {
				return -1
			}
			if a.dist > b.dist {
				return 1
			}
			if a.id < b.id {
				return -1
			}
			if a.id > b.id {
				return 1
			}
			return 0
		})
		// Cap candidate pool to LBuild after sorting (matches DiskANN RobustPrune
		// bound; avoids O(V^2) pruning when high-degree hubs yield large visit sets).
		if len(cands) > nc.LBuild {
			cands = cands[:nc.LBuild]
		}
		pruned = pruned[:0]
		for i := 0; i < len(cands) && len(pruned) < nc.MaxDegree; i++ {
			c := cands[i]
			if c.id == pID {
				continue
			}
			if i > 0 && cands[i-1].id == c.id {
				continue
			}
			keep := true
			cVec := vecAt(int(c.id))
			for _, selID := range pruned {
				dStar := vvr1ExactDist(nc.Metric, vecAt(int(selID)), cVec)
				if dStar >= 0 && alpha*dStar <= c.dist {
					keep = false
					break
				}
				if dStar < 0 && dStar < c.dist {
					keep = false
					break
				}
			}
			if keep {
				pruned = append(pruned, c.id)
			}
		}
		base := int(pID) * nc.MaxDegree
		copy(adj[base:base+len(pruned)], pruned)
		degrees[pID] = uint8(len(pruned))
	}

	revBuf := make([]vvr1Cand, 0, nc.MaxDegree+2)
	passes := [2]float32{1.0, nc.Alpha}
	for _, alpha := range passes {
		// Deterministic Fisher-Yates shuffle.
		for i := n - 1; i > 0; i-- {
			j := int(rng.next() % uint64(i+1))
			perm[i], perm[j] = perm[j], perm[i]
		}
		for _, pID := range perm {
			pVec := vecAt(int(pID))
			cands := greedyExact(pID, pVec, nc.LBuild)
			// Also retain existing out-neighbors as pruning candidates.
			pBase := int(pID) * nc.MaxDegree
			pDeg := int(degrees[pID])
			for j := range pDeg {
				nb := adj[pBase+j]
				cands = append(cands, vvr1Cand{id: nb, dist: vvr1ExactDist(nc.Metric, pVec, vecAt(int(nb)))})
			}
			robustPrune(pID, cands, alpha)

			// Add reverse edges with degree-cap pruning.
			pDeg = int(degrees[pID])
			for j := range pDeg {
				nb := adj[pBase+j]
				nbBase := int(nb) * nc.MaxDegree
				nbDeg := int(degrees[nb])
				exists := false
				for k := range nbDeg {
					if adj[nbBase+k] == pID {
						exists = true
						break
					}
				}
				if exists {
					continue
				}
				if nbDeg < nc.MaxDegree {
					adj[nbBase+nbDeg] = pID
					degrees[nb] = uint8(nbDeg + 1)
					continue
				}
				revBuf = revBuf[:0]
				nbVec := vecAt(int(nb))
				for k := range nbDeg {
					o := adj[nbBase+k]
					revBuf = append(revBuf, vvr1Cand{id: o, dist: vvr1ExactDist(nc.Metric, nbVec, vecAt(int(o)))})
				}
				revBuf = append(revBuf, vvr1Cand{id: pID, dist: vvr1ExactDist(nc.Metric, nbVec, pVec)})
				robustPrune(nb, revBuf, alpha)
			}
		}
	}

	return &VamanaRaBitQ{
		dim:        dim,
		paddedDim:  paddedDim,
		bits:       nc.Bits,
		byteGroups: byteGroups,
		maxDegree:  nc.MaxDegree,
		count:      n,
		entryPoint: entryPoint,
		metric:     nc.Metric,
		seed:       nc.Seed,
		alpha:      nc.Alpha,
		degrees:    degrees,
		adj:        adj,
		quant:      qStore,
	}, nil
}
