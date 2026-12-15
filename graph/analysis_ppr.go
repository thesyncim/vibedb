package graph

import (
	"context"
	"slices"
)

// PPRInto reproduces Analyzer's deterministic fixed-point FIFO push order.
// Each mass is at most 1<<30, so bit 31 is available for queue membership.
// Positive TopK bounds the result heap to K entries.
func (d *DistributedTraversal) PPRInto(ctx context.Context, seeds []NodeID, cfg PPRConfig, s *AnalysisScratch, dst []PPRScore) ([]PPRScore, error) {
	if s != nil {
		s.stats = PPRStats{}
	}
	if len(seeds) == 0 || d.count == 0 {
		return dst, ctx.Err()
	}
	r, err := d.begin(ctx, s, cfg.Dir, cfg.Filter, false, 20)
	if err != nil {
		return dst, err
	}
	r.access = replayPages
	p, residual, degree := takeArray[uint32](&r), takeArray[uint32](&r), takeArray[uint32](&r)
	touched, queue := takeArray[NodeID](&r)[:0], takeArray[NodeID](&r)
	const queued = uint32(1 << 31)
	const unknown = uint32(1 << 31)
	// The high bit of the degree distinguishes touched nodes with unknown
	// degree from unseen nodes. Counts above unit mass cannot pass epsilon.
	seen := r.lazy(degree)
	touch := func(v NodeID) {
		seen.ensure(v)
		if degree[v] != 0 {
			return
		}
		degree[v] = unknown
		p[v], residual[v] = 0, 0
		touched = append(touched, v)
	}
	for i, v := range seeds {
		if i&4095 == 0 && ctx.Err() != nil {
			return dst, ctx.Err()
		}
		if v < d.count {
			touch(v)
		}
	}
	if len(touched) == 0 {
		return dst, nil
	}
	valid := touched
	alpha, eps, limit := min(cfg.Alpha, PPRScale), min(cfg.Epsilon, PPRScale), cfg.MaxPushes
	if alpha == 0 {
		alpha = DefaultPPRAlpha
	}
	if eps == 0 {
		eps = DefaultPPREpsilon
	}
	if limit <= 0 {
		limit = DefaultPPRMaxPushes
	}
	f := cfg.Filter
	early := r.s.query.Direction == DirOut && !f.HasType && !f.HasMaxFromDay && f.MinConfidence == 0
	count := func(v NodeID) (uint64, error) {
		if degree[v] != unknown {
			return uint64(degree[v] - 1), nil
		}
		var n, skip uint64
		for {
			ids, next, err := r.row(v, skip)
			if err != nil {
				return 0, err
			}
			n += uint64(len(ids))
			if n > PPRScale {
				n = PPRScale + 1
				break
			}
			if next == 0 {
				break
			}
			skip = next
		}
		degree[v] = uint32(n + 1)
		return n, nil
	}
	head, tail, size := 0, 0, 0
	add := func(v NodeID, mass uint64) error {
		touch(v)
		residual[v] += uint32(mass)
		if residual[v]&queued != 0 || uint64(residual[v]) < eps {
			return nil
		}
		if early {
			deg, err := count(v)
			if err != nil {
				return err
			}
			if deg != 0 && uint64(residual[v])/deg < eps {
				return nil
			}
		}
		residual[v] |= queued
		queue[tail] = v
		tail++
		if tail == len(queue) {
			tail = 0
		}
		size++
		return nil
	}
	spread := func(mass uint64) error {
		n := uint64(len(valid))
		for i, v := range valid {
			if i&4095 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			m := mass / n
			if uint64(i) < mass%n {
				m++
			}
			if m == 0 {
				break
			}
			if err := add(v, m); err != nil {
				return err
			}
		}
		return nil
	}
	if err := spread(PPRScale); err != nil {
		return dst, err
	}
	var stats PPRStats
	for size > 0 && stats.Pushes < limit {
		u := queue[head]
		head++
		if head == len(queue) {
			head = 0
		}
		size--
		residual[u] &^= queued
		ru := uint64(residual[u])
		deg, err := count(u)
		if err != nil {
			return dst, err
		}
		if deg != 0 && ru/deg < eps {
			continue
		}
		stay := max(uint64(1), ru*alpha/PPRScale)
		p[u] += uint32(stay)
		rem := ru - stay
		stats.Pushes++
		if deg == 0 {
			residual[u] = 0
			stats.DanglingLeak += rem
			if err := spread(rem); err != nil {
				return dst, err
			}
			continue
		}
		share := rem / deg
		residual[u] = uint32(rem % deg)
		if share == 0 {
			continue
		}
		// Enqueueing may fetch degrees and evict this page. Copy only one
		// page before entering that nested lookup.
		var skip uint64
		for {
			ids, next, err := r.row(u, skip)
			if err != nil {
				return dst, err
			}
			if early {
				if len(ids) > len(r.s.neighbors) {
					r.s.bulkNeighbors = append(r.s.bulkNeighbors[:0], ids...)
					ids = r.s.bulkNeighbors
				} else {
					ids = append(r.s.neighbors[:0], ids...)
				}
			}
			for _, v := range ids {
				if err := add(v, share); err != nil {
					return dst, err
				}
			}
			if next == 0 {
				break
			}
			skip = next
		}
	}
	base := len(dst)
	stats.Touched = len(touched)
	for i, v := range touched {
		if i&4095 == 0 && ctx.Err() != nil {
			return dst[:base], ctx.Err()
		}
		stats.MassP += uint64(p[v])
		stats.MassR += uint64(residual[v] &^ queued)
		if p[v] == 0 {
			continue
		}
		score := PPRScore{Node: v, Score: uint64(p[v])}
		dst = appendTopRank(dst, base, cfg.TopK, score, rankOrder)
	}
	slices.SortFunc(dst[base:], rankOrder)
	r.s.stats = stats
	return dst, nil
}

func rankOrder(a, b PPRScore) int {
	if a.Score > b.Score || a.Score == b.Score && a.Node < b.Node {
		return -1
	}
	if a == b {
		return 0
	}
	return 1
}

// Keep the lowest-priority score at the root. The prefix belongs to the
// caller and does not participate in selection.
func appendTopRank[T any](dst []T, base, k int, score T, order func(T, T) int) []T {
	if k <= 0 {
		return append(dst, score)
	}
	h := dst[base:]
	if len(h) < k {
		dst = append(dst, score)
		h = dst[base:]
		i := len(h) - 1
		for i > 0 {
			j := (i - 1) / 2
			if order(h[j], score) >= 0 {
				break
			}
			h[i] = h[j]
			i = j
		}
		h[i] = score
	} else if order(score, h[0]) < 0 {
		i := 0
		for i < len(h)/2 {
			j := 2*i + 1
			if j+1 < len(h) && order(h[j], h[j+1]) < 0 {
				j++
			}
			if order(h[j], score) <= 0 {
				break
			}
			h[i] = h[j]
			i = j
		}
		h[i] = score
	}
	return dst
}
