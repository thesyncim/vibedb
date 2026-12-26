package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"slices"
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
	if math.IsNaN(float64(c.Alpha)) || math.IsInf(float64(c.Alpha), 0) || c.Alpha < 1.0 {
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
	rq         RaBitQExQuery
	visited    []uint32
	gen        uint32
	beam       []vvr1Cand
	expanded   []bool
	nbrIDs     []uint32
	nbrDists   []float32
	rerankBuf  []vvr1Cand
	zeroCopyFn bool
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
	z := r.s
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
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

func (v *VamanaRaBitQ) prepareQuery(q *RaBitQExQuery, query []float32) error {
	if !v.zeroCopy {
		return v.quant.PrepareQueryInto(q, query)
	}
	if len(query) != v.dim {
		return ErrRaBitQExCorrupt
	}
	if cap(q.rot) < v.dim {
		q.rot = make([]float32, v.dim)
	}
	rot := q.rot[:v.dim]
	numTables := 2 * v.byteGroups
	needLUT := numTables * 16
	if cap(q.lut) < needLUT {
		q.lut = make([]uint8, needLUT)
	}
	lut := q.lut[:needLUT]

	var normSq, rawNormSq float64
	if len(v.centroid) != 0 {
		for i := range v.dim {
			val := float64(query[i])
			rawNormSq += val * val
			d := val - float64(v.centroid[i])
			rot[i] = float32(d)
			normSq += d * d
		}
	} else {
		for i := range v.dim {
			val := float64(query[i])
			rawNormSq += val * val
			rot[i] = query[i]
		}
		normSq = rawNormSq
	}
	rotateWithSigns(rot, v.signs1, v.signs2)

	qAt := func(d int) float64 {
		if d < v.dim {
			return float64(rot[d])
		}
		return 0
	}

	var lutMin, lutDelta float64
	if v.bits == 4 {
		var maxAbs float64
		for d := range v.dim {
			av := math.Abs(float64(rot[d]))
			if av > maxAbs {
				maxAbs = av
			}
		}
		bound := maxAbs * 15.0
		lutMin = -bound
		invDelta := 0.0
		if bound > 0 && !math.IsNaN(bound) && !math.IsInf(bound, 0) {
			lutDelta = (2.0 * bound) / 255.0
			invDelta = 255.0 / (2.0 * bound)
		}
		for d := range numTables {
			qv := qAt(d)
			tab := lut[d*16 : d*16+16]
			for val := range 16 {
				c := float64(2*val - 15)
				u := 0.0
				if invDelta > 0 {
					u = math.Round((qv*c - lutMin) * invDelta)
					if u < 0 {
						u = 0
					} else if u > 255 {
						u = 255
					}
				}
				tab[val] = uint8(u)
			}
		}
	} else {
		var maxPair float64
		for g := range numTables {
			p := (math.Abs(qAt(2*g)) + math.Abs(qAt(2*g+1))) * 3.0
			if p > maxPair {
				maxPair = p
			}
		}
		lutMin = -maxPair
		invDelta := 0.0
		if maxPair > 0 && !math.IsNaN(maxPair) && !math.IsInf(maxPair, 0) {
			lutDelta = (2.0 * maxPair) / 255.0
			invDelta = 255.0 / (2.0 * maxPair)
		}
		for g := range numTables {
			q0 := qAt(2 * g)
			q1 := qAt(2*g + 1)
			tab := lut[g*16 : g*16+16]
			for q1i := range 4 {
				c1 := float64(2*q1i - 3)
				for q0i := range 4 {
					c0 := float64(2*q0i - 3)
					u := 0.0
					if invDelta > 0 {
						u = math.Round((q0*c0 + q1*c1 - lutMin) * invDelta)
						if u < 0 {
							u = 0
						} else if u > 255 {
							u = 255
						}
					}
					tab[q0i|(q1i<<2)] = uint8(u)
				}
			}
		}
	}
	q.dim = v.dim
	q.bits = v.bits
	q.byteGroups = v.byteGroups
	q.numTables = numTables
	q.normSq = float32(normSq)
	q.rawNorm = float32(math.Sqrt(rawNormSq))
	q.lutDelta = float32(lutDelta)
	q.lutBias = float32(float64(numTables) * lutMin)
	q.rot = rot
	q.lut = lut
	return nil
}

func (v *VamanaRaBitQ) degreeAt(id int) int {
	if v.zeroCopy {
		return int(v.rawDegrees[id])
	}
	return int(v.degrees[id])
}

func (v *VamanaRaBitQ) neighborAt(base, j int) uint32 {
	if v.zeroCopy {
		off := (base + j) * 4
		return binary.LittleEndian.Uint32(v.rawAdj[off : off+4])
	}
	return v.adj[base+j]
}

func (v *VamanaRaBitQ) metaAt(id int) (factor, normSq, rawNorm float32) {
	if v.zeroCopy {
		off := id * rabitqExMetaFloats * 4
		factor = math.Float32frombits(binary.LittleEndian.Uint32(v.rawMeta[off : off+4]))
		normSq = math.Float32frombits(binary.LittleEndian.Uint32(v.rawMeta[off+4 : off+8]))
		rawNorm = math.Float32frombits(binary.LittleEndian.Uint32(v.rawMeta[off+8 : off+12]))
		return factor, normSq, rawNorm
	}
	mOff := id * rabitqExMetaFloats
	return v.quant.meta[mOff], v.quant.meta[mOff+1], v.quant.meta[mOff+2]
}

func (v *VamanaRaBitQ) scoreBatchInto(q *RaBitQExQuery, ids []uint32, dst []float32) []float32 {
	n := len(ids)
	dst = dst[:n]
	if n == 0 {
		return dst
	}
	byteGroups := v.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	out := &q.scanOut
	metric := v.metric
	var blocks []byte
	var qMeta []float32
	var rawMeta []byte
	zeroCopy := v.zeroCopy
	if zeroCopy {
		blocks = v.rawBlocks
		rawMeta = v.rawMeta
	} else {
		blocks = v.quant.blocks
		qMeta = v.quant.meta
	}
	lutLen := byteGroups * 32
	if len(lut) < lutLen {
		return dst
	}
	lut = lut[:lutLen:lutLen]

	// Score sorted ascending ids: for blocks with >= 3 active neighbors use the
	// 16-vector SIMD LUT FastScan kernel; for sparse 1–2 neighbor hits score
	// only the active lanes directly (fusing 2-lane hits to load LUT once per
	// byteGroup while producing bit-exact identical integer sums).
	for i := 0; i < n; {
		bi := int(ids[i] >> 4)
		end := i + 1
		for end < n && int(ids[end]>>4) == bi {
			end++
		}
		blk := blocks[bi*blkSize : (bi+1)*blkSize : (bi+1)*blkSize]
		runLen := end - i
		if runLen >= 3 {
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			for ; i < end; i++ {
				id := ids[i]
				lane := id & 15
				var factor, normSq, rawNorm float32
				if zeroCopy {
					off := int(id) * (rabitqExMetaFloats * 4)
					factor = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off : off+4]))
					normSq = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off+4 : off+8]))
					rawNorm = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off+8 : off+12]))
				} else {
					mOff := int(id) * rabitqExMetaFloats
					factor, normSq, rawNorm = qMeta[mOff], qMeta[mOff+1], qMeta[mOff+2]
				}
				estDot := factor * (lutDelta*float32(out[lane]) + lutBias)
				dst[i] = vvr1DistFromEstDot(metric, estDot, normSq, rawNorm, qNormSq, qRawNorm)
			}
			continue
		}
		if runLen == 2 {
			id0, id1 := ids[i], ids[i+1]
			lane0, lane1 := int(id0&15), int(id1&15)
			var acc0, acc1 uint32
			for g := range byteGroups {
				bOff := g * 16
				tOff := g * 32
				b0 := blk[bOff+lane0]
				b1 := blk[bOff+lane1]
				tabLo := lut[tOff : tOff+16 : tOff+16]
				tabHi := lut[tOff+16 : tOff+32 : tOff+32]
				acc0 += uint32(tabLo[b0&0x0f]) + uint32(tabHi[b0>>4])
				acc1 += uint32(tabLo[b1&0x0f]) + uint32(tabHi[b1>>4])
			}
			var f0, ns0, rn0, f1, ns1, rn1 float32
			if zeroCopy {
				o0 := int(id0) * (rabitqExMetaFloats * 4)
				f0 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o0 : o0+4]))
				ns0 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o0+4 : o0+8]))
				rn0 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o0+8 : o0+12]))
				o1 := int(id1) * (rabitqExMetaFloats * 4)
				f1 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o1 : o1+4]))
				ns1 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o1+4 : o1+8]))
				rn1 = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[o1+8 : o1+12]))
			} else {
				m0 := int(id0) * rabitqExMetaFloats
				f0, ns0, rn0 = qMeta[m0], qMeta[m0+1], qMeta[m0+2]
				m1 := int(id1) * rabitqExMetaFloats
				f1, ns1, rn1 = qMeta[m1], qMeta[m1+1], qMeta[m1+2]
			}
			dst[i] = vvr1DistFromEstDot(metric, f0*(lutDelta*float32(acc0)+lutBias), ns0, rn0, qNormSq, qRawNorm)
			dst[i+1] = vvr1DistFromEstDot(metric, f1*(lutDelta*float32(acc1)+lutBias), ns1, rn1, qNormSq, qRawNorm)
			i += 2
			continue
		}
		id := ids[i]
		lane := int(id & 15)
		var acc0, acc1, acc2, acc3 uint32
		g := 0
		for ; g+4 <= byteGroups; g += 4 {
			b0 := blk[g*16+lane]
			b1 := blk[(g+1)*16+lane]
			b2 := blk[(g+2)*16+lane]
			b3 := blk[(g+3)*16+lane]
			t0 := g * 32
			acc0 += uint32(lut[t0+int(b0&0x0f)]) + uint32(lut[t0+16+int(b0>>4)])
			acc1 += uint32(lut[t0+32+int(b1&0x0f)]) + uint32(lut[t0+48+int(b1>>4)])
			acc2 += uint32(lut[t0+64+int(b2&0x0f)]) + uint32(lut[t0+80+int(b2>>4)])
			acc3 += uint32(lut[t0+96+int(b3&0x0f)]) + uint32(lut[t0+112+int(b3>>4)])
		}
		acc := (acc0 + acc1) + (acc2 + acc3)
		for ; g < byteGroups; g++ {
			b := blk[g*16+lane]
			tabBase := g * 32
			acc += uint32(lut[tabBase+int(b&0x0f)]) + uint32(lut[tabBase+16+int(b>>4)])
		}
		var factor, normSq, rawNorm float32
		if zeroCopy {
			off := int(id) * (rabitqExMetaFloats * 4)
			factor = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off : off+4]))
			normSq = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off+4 : off+8]))
			rawNorm = math.Float32frombits(binary.LittleEndian.Uint32(rawMeta[off+8 : off+12]))
		} else {
			mOff := int(id) * rabitqExMetaFloats
			factor, normSq, rawNorm = qMeta[mOff], qMeta[mOff+1], qMeta[mOff+2]
		}
		estDot := factor * (lutDelta*float32(acc) + lutBias)
		dst[i] = vvr1DistFromEstDot(metric, estDot, normSq, rawNorm, qNormSq, qRawNorm)
		i++
	}
	return dst
}

func vvr1DistFromEstDot(metric Metric, estDot, normSq, rawNorm, qNormSq, qRawNorm float32) float32 {
	switch metric {
	case MetricL2:
		d := normSq + qNormSq - 2.0*estDot
		if d < 0 {
			return 0
		}
		return d
	case MetricCosine:
		denom := rawNorm * qRawNorm
		if denom <= 0 {
			return 1
		}
		return 1.0 - estDot/denom
	default:
		return -estDot
	}
}

func insertionSortUint32(a []uint32) {
	for i := 1; i < len(a); i++ {
		x := a[i]
		j := i - 1
		for j >= 0 && a[j] > x {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = x
	}
}

func (v *VamanaRaBitQ) beamSearchFastScan(query []float32, ef int, sc *VamanaRaBitQScratch) error {
	if err := v.prepareQuery(&sc.rq, query); err != nil {
		return err
	}
	sc.prepare(v.count, ef, v.maxDegree)

	// Score entry point via FastScan.
	sc.nbrIDs = append(sc.nbrIDs, v.entryPoint)
	sc.nbrDists = sc.nbrDists[:1]
	v.scoreBatchInto(&sc.rq, sc.nbrIDs, sc.nbrDists)
	sc.visited[v.entryPoint] = sc.gen
	sc.beam = append(sc.beam, vvr1Cand{id: v.entryPoint, dist: sc.nbrDists[0]})
	sc.expanded = append(sc.expanded, false)

	beam := sc.beam
	expanded := sc.expanded
	visited := sc.visited
	gen := sc.gen
	maxDeg := v.maxDegree
	nbrIDs := sc.nbrIDs
	nbrDists := sc.nbrDists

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
		base := u * maxDeg
		deg := v.degreeAt(u)

		nbrIDs = nbrIDs[:0]
		for j := range deg {
			nid := v.neighborAt(base, j)
			if visited[nid] == gen {
				continue
			}
			visited[nid] = gen
			nbrIDs = append(nbrIDs, nid)
		}
		if len(nbrIDs) == 0 {
			continue
		}
		if len(nbrIDs) > 1 {
			insertionSortUint32(nbrIDs)
		}
		nbrDists = nbrDists[:len(nbrIDs)]
		v.scoreBatchInto(&sc.rq, nbrIDs, nbrDists)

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
	sc.beam = beam
	sc.expanded = expanded
	sc.nbrIDs = nbrIDs
	sc.nbrDists = nbrDists
	return nil
}

// SearchInto executes single-pass RaBitQ-ex FastScan greedy beam search into
// caller-owned dstIDs and dstDists. Strictly zero allocations once sc, dstIDs,
// and dstDists are warmed.
func (v *VamanaRaBitQ) SearchInto(query []float32, k, ef int, sc *VamanaRaBitQScratch, dstIDs []uint32, dstDists []float32) ([]uint32, []float32, error) {
	if k <= 0 || v.count == 0 {
		return dstIDs[:0], dstDists[:0], nil
	}
	if len(query) != v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], ErrVVR1Corrupt
	}
	if k > v.count {
		k = v.count
	}
	if ef < k {
		ef = k
	}
	if err := v.beamSearchFastScan(query, ef, sc); err != nil {
		return dstIDs[:0], dstDists[:0], err
	}
	nOut := min(k, len(sc.beam))
	if cap(dstIDs) < nOut {
		dstIDs = make([]uint32, nOut)
	} else {
		dstIDs = dstIDs[:nOut]
	}
	if cap(dstDists) < nOut {
		dstDists = make([]float32, nOut)
	} else {
		dstDists = dstDists[:nOut]
	}
	for i := range nOut {
		dstIDs[i] = sc.beam[i].id
		d := sc.beam[i].dist
		if v.metric == MetricL2 {
			if d <= 0 {
				d = 0
			} else {
				d = float32(math.Sqrt(float64(d)))
			}
		}
		dstDists[i] = d
	}
	return dstIDs, dstDists, nil
}

// SearchRerankInto executes single-pass RaBitQ-ex FastScan beam search with beam
// width ef, then reranks the top min(rerank, ef) candidates using exact float32
// vectors (contiguous row-major len = v.Len()*v.Dim). Zero allocations warm.
func (v *VamanaRaBitQ) SearchRerankInto(query, exactVecs []float32, k, ef, rerank int, sc *VamanaRaBitQScratch, dstIDs []uint32, dstDists []float32) ([]uint32, []float32, error) {
	if k <= 0 || v.count == 0 {
		return dstIDs[:0], dstDists[:0], nil
	}
	if len(query) != v.dim || len(exactVecs) != v.count*v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], ErrVVR1Corrupt
	}
	if k > v.count {
		k = v.count
	}
	if ef < k {
		ef = k
	}
	if rerank < k {
		rerank = k
	}
	if rerank > ef {
		ef = rerank
	}
	if err := v.beamSearchFastScan(query, ef, sc); err != nil {
		return dstIDs[:0], dstDists[:0], err
	}
	nCand := min(rerank, len(sc.beam))
	if cap(sc.rerankBuf) < nCand {
		sc.rerankBuf = make([]vvr1Cand, nCand)
	} else {
		sc.rerankBuf = sc.rerankBuf[:nCand]
	}
	dim := v.dim
	for i := range nCand {
		id := sc.beam[i].id
		off := int(id) * dim
		d := vvr1ExactDist(v.metric, query, exactVecs[off:off+dim])
		sc.rerankBuf[i] = vvr1Cand{id: id, dist: d}
	}
	// Insertion sort / partial select top k.
	for i := 1; i < nCand; i++ {
		c := sc.rerankBuf[i]
		j := i - 1
		for j >= 0 && (c.dist < sc.rerankBuf[j].dist || (c.dist == sc.rerankBuf[j].dist && c.id < sc.rerankBuf[j].id)) {
			sc.rerankBuf[j+1] = sc.rerankBuf[j]
			j--
		}
		sc.rerankBuf[j+1] = c
	}
	nOut := min(k, nCand)
	if cap(dstIDs) < nOut {
		dstIDs = make([]uint32, nOut)
	} else {
		dstIDs = dstIDs[:nOut]
	}
	if cap(dstDists) < nOut {
		dstDists = make([]float32, nOut)
	} else {
		dstDists = dstDists[:nOut]
	}
	for i := range nOut {
		dstIDs[i] = sc.rerankBuf[i].id
		dstDists[i] = sc.rerankBuf[i].dist
	}
	return dstIDs, dstDists, nil
}

var vvr1CRC32CTable = crc32c.Table

func vvr1CRC32(hdrPrefix, payload []byte) uint32 {
	c := crc32.Update(0, vvr1CRC32CTable, hdrPrefix)
	return crc32.Update(c, vvr1CRC32CTable, payload)
}

// MarshalAppend serializes v into the self-describing, Castagnoli CRC32C-checked
// VVR1 binary format.
func (v *VamanaRaBitQ) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if v.hasCentroid() {
		flags = vvr1FlagHasCentroid
	}
	degPad := (v.count + 3) &^ 3
	adjBytes := v.count * v.maxDegree * 4
	numBlocks := (v.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	blkBytes := numBlocks * v.byteGroups * rabitqExBlockVecs
	metaBytes := v.count * rabitqExMetaFloats * 4
	centBytes := 0
	if flags&vvr1FlagHasCentroid != 0 {
		centBytes = v.dim * 4
	}
	payloadLen := degPad + adjBytes + centBytes + blkBytes + metaBytes
	start := len(dst)
	dst = slices.Grow(dst, vvr1HdrLen+payloadLen)[:start+vvr1HdrLen+payloadLen]
	hdr := dst[start : start+vvr1HdrLen]
	hdr[0] = vvr1Magic0
	hdr[1] = vvr1Magic1
	hdr[2] = vvr1Magic2
	hdr[3] = vvr1Magic3
	hdr[4] = vvr1Version
	hdr[5] = byte(v.metric)
	hdr[6] = byte(v.bits)
	hdr[7] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(v.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(v.maxDegree))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(v.count))
	binary.LittleEndian.PutUint32(hdr[20:24], v.entryPoint)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(v.byteGroups))
	binary.LittleEndian.PutUint32(hdr[28:32], 0)
	binary.LittleEndian.PutUint64(hdr[32:40], v.seed)
	binary.LittleEndian.PutUint32(hdr[40:44], math.Float32bits(v.alpha))
	binary.LittleEndian.PutUint32(hdr[44:48], uint32(centBytes+blkBytes+metaBytes))
	binary.LittleEndian.PutUint32(hdr[48:52], 0)

	pos := start + vvr1HdrLen
	if v.zeroCopy {
		pos += copy(dst[pos:pos+v.count], v.rawDegrees)
	} else {
		pos += copy(dst[pos:pos+v.count], v.degrees)
	}
	for range degPad - v.count {
		dst[pos] = 0
		pos++
	}
	if v.zeroCopy {
		pos += copy(dst[pos:pos+adjBytes], v.rawAdj)
	} else {
		for _, id := range v.adj {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], id)
			pos += 4
		}
	}
	if flags&vvr1FlagHasCentroid != 0 {
		var c []float32
		if v.zeroCopy {
			c = v.centroid
		} else {
			c = v.quant.centroid
		}
		for _, val := range c {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], math.Float32bits(val))
			pos += 4
		}
	}
	if v.zeroCopy {
		pos += copy(dst[pos:pos+blkBytes], v.rawBlocks)
		pos += copy(dst[pos:pos+metaBytes], v.rawMeta)
	} else {
		pos += copy(dst[pos:pos+blkBytes], v.quant.blocks[:blkBytes])
		for _, m := range v.quant.meta[:v.count*rabitqExMetaFloats] {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], math.Float32bits(m))
			pos += 4
		}
	}
	sum := vvr1CRC32(hdr[:vvr1CRCOffset], dst[start+vvr1HdrLen:pos])
	binary.LittleEndian.PutUint32(hdr[vvr1CRCOffset:vvr1HdrLen], sum)
	return dst
}

// OpenVamanaRaBitQZeroCopy strictly validates a VVR1 buffer (magic, version,
// reserved fields, geometry, overflow-safe sizes, Castagnoli CRC32C over header
// and payload, and every degree & neighbor ID bound) and returns a zero-copy
// read view borrowing src with zero unsafe usage.
func OpenVamanaRaBitQZeroCopy(src []byte) (*VamanaRaBitQ, error) {
	if len(src) < vvr1HdrLen ||
		src[0] != vvr1Magic0 || src[1] != vvr1Magic1 || src[2] != vvr1Magic2 || src[3] != vvr1Magic3 ||
		src[4] != vvr1Version {
		return nil, ErrVVR1Corrupt
	}
	metric := Metric(src[5])
	bits := int(src[6])
	flags := src[7]
	if !metric.Valid() || (bits != 2 && bits != 4) || flags&^vvr1FlagHasCentroid != 0 {
		return nil, ErrVVR1Corrupt
	}
	dim := uint64(binary.LittleEndian.Uint32(src[8:12]))
	maxDeg := uint64(binary.LittleEndian.Uint32(src[12:16]))
	count := uint64(binary.LittleEndian.Uint32(src[16:20]))
	entryPoint := binary.LittleEndian.Uint32(src[20:24])
	byteGroups := uint64(binary.LittleEndian.Uint32(src[24:28]))
	rsv0 := binary.LittleEndian.Uint32(src[28:32])
	seed := binary.LittleEndian.Uint64(src[32:40])
	alpha := math.Float32frombits(binary.LittleEndian.Uint32(src[40:44]))
	wantRBQLen := uint64(binary.LittleEndian.Uint32(src[44:48]))
	rsv1 := binary.LittleEndian.Uint32(src[48:52])
	wantCRC := binary.LittleEndian.Uint32(src[vvr1CRCOffset:vvr1HdrLen])

	if rsv0 != 0 || rsv1 != 0 || seed == 0 ||
		dim == 0 || dim > maxAllowedDim ||
		maxDeg == 0 || maxDeg > vvr1MaxDegreeCap ||
		math.IsNaN(float64(alpha)) || math.IsInf(float64(alpha), 0) || alpha < 1.0 {
		return nil, ErrVVR1Corrupt
	}
	if count == 0 {
		if entryPoint != 0 {
			return nil, ErrVVR1Corrupt
		}
	} else if uint64(entryPoint) >= count {
		return nil, ErrVVR1Corrupt
	}
	paddedDim, wantGroups, ok := rabitqExGeometry(int(dim), bits)
	if !ok || byteGroups != uint64(wantGroups) {
		return nil, ErrVVR1Corrupt
	}

	// Overflow-safe payload size accounting (fail-closed on truncation, trailing bytes, or overflow).
	rem := uint64(len(src) - vvr1HdrLen)
	degPad := (count + 3) &^ 3
	if degPad < count || degPad > rem {
		return nil, ErrVVR1Corrupt
	}
	if maxDeg > math.MaxUint64/4 {
		return nil, ErrVVR1Corrupt
	}
	adjStride := maxDeg * 4
	if count > 0 && adjStride > math.MaxUint64/count {
		return nil, ErrVVR1Corrupt
	}
	adjBytes := count * adjStride
	numBlocks := (count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	if byteGroups > math.MaxUint64/rabitqExBlockVecs {
		return nil, ErrVVR1Corrupt
	}
	blkStride := byteGroups * rabitqExBlockVecs
	if numBlocks > 0 && blkStride > math.MaxUint64/numBlocks {
		return nil, ErrVVR1Corrupt
	}
	blkBytes := numBlocks * blkStride
	if count > math.MaxUint64/(rabitqExMetaFloats*4) {
		return nil, ErrVVR1Corrupt
	}
	metaBytes := count * rabitqExMetaFloats * 4
	var centBytes uint64
	if flags&vvr1FlagHasCentroid != 0 {
		centBytes = dim * 4
	}
	rbqBytes := centBytes + blkBytes
	if rbqBytes < centBytes || math.MaxUint64-rbqBytes < metaBytes {
		return nil, ErrVVR1Corrupt
	}
	rbqBytes += metaBytes
	if rbqBytes != wantRBQLen {
		return nil, ErrVVR1Corrupt
	}
	total := degPad + adjBytes
	if total < degPad || math.MaxUint64-total < rbqBytes {
		return nil, ErrVVR1Corrupt
	}
	total += rbqBytes
	if total != rem {
		return nil, ErrVVR1Corrupt
	}

	// Verify Castagnoli CRC32C across header prefix + full payload.
	payload := src[vvr1HdrLen:]
	if vvr1CRC32(src[:vvr1CRCOffset], payload) != wantCRC {
		return nil, ErrVVR1Corrupt
	}

	// Verify degree padding bytes are zero.
	for i := count; i < degPad; i++ {
		if payload[i] != 0 {
			return nil, ErrVVR1Corrupt
		}
	}

	off := degPad
	rawDegrees := payload[:count]
	rawAdj := payload[off : off+adjBytes]
	off += adjBytes

	// Strict bounds check on every active degree and neighbor ID so SearchInto
	// can never panic or read out of bounds even on a forged CRC buffer.
	for u := range int(count) {
		deg := int(rawDegrees[u])
		if uint64(deg) > maxDeg {
			return nil, ErrVVR1Corrupt
		}
		base := u * int(maxDeg)
		for j := range deg {
			pos := (base + j) * 4
			nid := binary.LittleEndian.Uint32(rawAdj[pos : pos+4])
			if uint64(nid) >= count {
				return nil, ErrVVR1Corrupt
			}
		}
	}

	var centroid []float32
	if centBytes > 0 {
		centroid = make([]float32, dim)
		for i := range int(dim) {
			centroid[i] = math.Float32frombits(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
		}
	}
	rawBlocks := payload[off : off+blkBytes]
	off += blkBytes
	rawMeta := payload[off : off+metaBytes]

	return &VamanaRaBitQ{
		dim:        int(dim),
		paddedDim:  paddedDim,
		bits:       bits,
		byteGroups: int(byteGroups),
		maxDegree:  int(maxDeg),
		count:      int(count),
		entryPoint: entryPoint,
		metric:     metric,
		seed:       seed,
		alpha:      alpha,
		zeroCopy:   true,
		rawDegrees: rawDegrees,
		rawAdj:     rawAdj,
		rawBlocks:  rawBlocks,
		rawMeta:    rawMeta,
		centroid:   centroid,
		signs1:     buildRaBitQSigns(int(dim), seed^0x517cc1b727220a95),
		signs2:     buildRaBitQSigns(int(dim), seed^0x6c62272e07bb0142),
	}, nil
}

// UnmarshalVamanaRaBitQ decodes a VVR1 buffer into an owned copy (safe for
// caller mutation of src after return).
func UnmarshalVamanaRaBitQ(src []byte) (*VamanaRaBitQ, error) {
	cp := make([]byte, len(src))
	copy(cp, src)
	return OpenVamanaRaBitQZeroCopy(cp)
}
