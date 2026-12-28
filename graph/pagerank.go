package graph

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// PageRankConfig controls global PageRank over matching outgoing edges.
// Zero fields select damping 0.85, L1 tolerance 1e-10 and 100 iterations.
type PageRankConfig struct {
	Filter             EdgeFilter
	Damping, Tolerance float64
	MaxIterations      int
}

// PageRankStats reports completed iterations and the last L1 change.
type PageRankStats struct {
	Iterations int
	Delta      float64
	Converged  bool
}

var ErrPageRankConfig = errors.New("graph: invalid PageRank configuration")

// PageRank uses uniform teleportation and redistributes dangling mass
// uniformly. Parallel edges count separately. The returned vector is
// indexed by global node ID and borrows scratch until its next use or Close.
// An iteration limit returns the last vector with Converged false.
func (d *DistributedTraversal) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	return d.pageRank(ctx, cfg, s, nil, nil)
}

func (v *VGraphReader) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	if v == nil || v.inner == nil || !v.inner.Pin() {
		return nil, PageRankStats{}, vgraph.ErrClosed
	}
	defer v.inner.Unpin()
	d := DistributedTraversal{count: NodeID(v.NodeCount())}
	return d.pageRank(ctx, cfg, s, v.inner, nil)
}

func (v *DeltaOverlay) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	if v == nil || v.inner == nil || !v.inner.Pin() {
		return nil, PageRankStats{}, vgraph.ErrClosed
	}
	defer v.inner.Unpin()
	d := DistributedTraversal{count: NodeID(v.NodeCount())}
	return d.pageRank(ctx, cfg, s, v.inner.Base(), v.inner)
}

func (h *Handle) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	return h.effective().PageRank(ctx, cfg, s)
}

func (m *MemoryReader) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	v, err := m.analyzer()
	if err != nil {
		return nil, PageRankStats{}, err
	}
	return v.PageRank(ctx, cfg, s)
}

func (EmptyReader) PageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch) ([]float64, PageRankStats, error) {
	var d DistributedTraversal
	return d.PageRank(ctx, cfg, s)
}

func (d *DistributedTraversal) pageRank(ctx context.Context, cfg PageRankConfig, s *AnalysisScratch, reader *vgraph.Reader, delta *vgraph.DeltaOverlay) ([]float64, PageRankStats, error) {
	var stats PageRankStats
	if cfg.Damping == 0 {
		cfg.Damping = .85
	}
	if cfg.Tolerance == 0 {
		cfg.Tolerance = 1e-10
	}
	if cfg.MaxIterations == 0 {
		cfg.MaxIterations = 100
	}
	if !(cfg.Damping > 0 && cfg.Damping < 1 && cfg.Tolerance > 0) || math.IsInf(cfg.Tolerance, 0) || cfg.MaxIterations < 0 {
		return nil, stats, ErrPageRankConfig
	}
	r, err := d.begin(ctx, s, DirOut, cfg.Filter, false, 16)
	if err != nil {
		return nil, stats, err
	}
	if d.count == 0 {
		stats.Converged = true
		return nil, stats, nil
	}
	r.access = sequentialPages
	rank, next := takeArray[float64](&r), takeArray[float64](&r)
	inv := 1 / float64(d.count)
	for i := range rank {
		if i&4095 == 0 && ctx.Err() != nil {
			return nil, stats, ctx.Err()
		}
		rank[i] = inv
		next[i] = 0
	}
	for range cfg.MaxIterations {
		var dangling float64
		if reader != nil {
			dangling, err = reader.AccumulatePageRank(ctx, delta, toVGraphEdgeFilter(cfg.Filter), rank, next)
		} else {
			dangling, err = r.accumulatePageRank(rank, next)
		}
		if err != nil {
			return nil, stats, err
		}
		base := (1 - cfg.Damping + cfg.Damping*dangling) * inv
		var change float64
		for i, old := range rank {
			if i&4095 == 0 && ctx.Err() != nil {
				return nil, stats, ctx.Err()
			}
			v := base + cfg.Damping*next[i]
			change += math.Abs(v - old)
			next[i], rank[i] = v, 0
		}
		rank, next = next, rank
		stats.Iterations++
		stats.Delta = change
		if change <= cfg.Tolerance {
			stats.Converged = true
			break
		}
	}
	return rank, stats, nil
}

func (r *analysisRun) accumulatePageRank(rank, next []float64) (float64, error) {
	var dangling float64
	for u, mass := range rank {
		ids, skip, err := r.row(NodeID(u), 0)
		if err != nil {
			return 0, err
		}
		degree := uint64(len(ids))
		// Most rows fit one page. Count and replay only split rows to keep
		// storage independent of the largest degree and avoid a degree vector.
		if skip != 0 {
			for skip != 0 {
				ids, skip, err = r.row(NodeID(u), skip)
				if err != nil {
					return 0, err
				}
				degree += uint64(len(ids))
			}
			if degree != 0 {
				ids, skip, err = r.row(NodeID(u), 0)
				if err != nil {
					return 0, err
				}
			}
		}
		if degree == 0 {
			dangling += mass
			continue
		}
		share := mass / float64(degree)
		for {
			for _, v := range ids {
				next[v] += share
			}
			if skip == 0 {
				break
			}
			ids, skip, err = r.row(NodeID(u), skip)
			if err != nil {
				return 0, err
			}
		}
	}
	return dangling, nil
}

// PageRankScore is an owned copy of one entry in a global PageRank vector.
type PageRankScore struct {
	Node  NodeID
	Score float64
}

// TopPageRankInto appends at most k scores in descending order, breaking
// ties by ascending node ID. It leaves the score vector unchanged and uses
// only the appended output as working space. Nonpositive k appends nothing.
func TopPageRankInto(ctx context.Context, scores []float64, k int, dst []PageRankScore) ([]PageRankScore, error) {
	if k <= 0 || len(scores) == 0 {
		return dst, ctx.Err()
	}
	if uint64(len(scores)) > uint64(InvalidNodeID) {
		return dst, ErrAnalysisCapacity
	}
	base := len(dst)
	fill := min(k, len(scores))
	for i := range fill {
		if i&4095 == 0 && ctx.Err() != nil {
			return dst[:base], ctx.Err()
		}
		dst = appendTopRank(dst, base, k, PageRankScore{NodeID(i), scores[i]}, globalRankOrder)
	}
	if fill < len(scores) {
		h := dst[base:]
		threshold := h[0].Score
		for i := fill; i < len(scores); {
			if ctx.Err() != nil {
				return dst[:base], ctx.Err()
			}
			end := min(i+4096, len(scores))
			for j := i; j < end; j++ {
				s := scores[j]
				if s <= threshold {
					continue
				}
				e := PageRankScore{NodeID(j), s}
				pos := 0
				for pos < k/2 {
					c := 2*pos + 1
					if c+1 < k && (h[c].Score > h[c+1].Score || h[c].Score == h[c+1].Score && h[c].Node < h[c+1].Node) {
						c++
					}
					if h[c].Score > s || h[c].Score == s && h[c].Node < e.Node {
						break
					}
					h[pos] = h[c]
					pos = c
				}
				h[pos] = e
				threshold = h[0].Score
			}
			i = end
		}
	}
	slices.SortFunc(dst[base:], globalRankOrder)
	return dst, nil
}

func globalRankOrder(a, b PageRankScore) int {
	if c := cmp.Compare(b.Score, a.Score); c != 0 {
		return c
	}
	return cmp.Compare(a.Node, b.Node)
}
