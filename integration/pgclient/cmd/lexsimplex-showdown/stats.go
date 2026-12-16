package main

import (
	"math"
	"slices"
	"time"
)

// latencyStats summarises one measured phase. Durations are nanoseconds so
// the JSON stays integral and unit-free.
type latencyStats struct {
	Ops        int     `json:"ops"`
	Errors     int     `json:"errors"`
	ElapsedNS  int64   `json:"elapsed_ns"`
	MinNS      int64   `json:"min_ns"`
	P50NS      int64   `json:"p50_ns"`
	P95NS      int64   `json:"p95_ns"`
	P99NS      int64   `json:"p99_ns"`
	MaxNS      int64   `json:"max_ns"`
	MeanNS     int64   `json:"mean_ns"`
	Throughput float64 `json:"ops_per_second"`
}

// percentile returns the nearest-rank percentile of an ascending slice:
// the smallest sample such that at least p percent of samples are <= it.
func percentile(sorted []time.Duration, p float64) time.Duration {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[n-1]
	}
	rank := int(math.Ceil(p / 100 * float64(n)))
	if rank < 1 {
		rank = 1
	}
	return sorted[rank-1]
}

// summarize computes order statistics over samples (which it sorts in place)
// and the throughput of ops completed in elapsed wall time.
func summarize(samples []time.Duration, errors int, elapsed time.Duration) latencyStats {
	s := latencyStats{Ops: len(samples), Errors: errors, ElapsedNS: int64(elapsed)}
	if len(samples) == 0 {
		return s
	}
	slices.Sort(samples)
	var total time.Duration
	for _, d := range samples {
		total += d
	}
	s.MinNS = int64(samples[0])
	s.MaxNS = int64(samples[len(samples)-1])
	s.P50NS = int64(percentile(samples, 50))
	s.P95NS = int64(percentile(samples, 95))
	s.P99NS = int64(percentile(samples, 99))
	s.MeanNS = int64(total / time.Duration(len(samples)))
	if elapsed > 0 {
		s.Throughput = float64(len(samples)) / elapsed.Seconds()
	}
	return s
}

// ratio returns a/b, or 0 when either side is missing.
func ratio(a, b int64) float64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	return float64(a) / float64(b)
}
