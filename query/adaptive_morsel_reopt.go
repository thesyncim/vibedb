package query

import (
	"errors"
	"math"
	"math/bits"
)

// DefaultPilotMorselRows is the default first-morsel sample size evaluated
// before committing remaining morsels to an execution strategy.
const DefaultPilotMorselRows = 4096

// ErrAdaptiveMorselInvalid indicates invalid input or scratch state.
var ErrAdaptiveMorselInvalid = errors.New("query: invalid adaptive morsel configuration")

// AdaptiveMorselStrategy selects the execution strategy applied to remaining
// morsels after pilot observation.
type AdaptiveMorselStrategy uint8

const (
	StrategyOriginal AdaptiveMorselStrategy = iota
	StrategyFlipBuildProbe
	StrategySemiJoinBitset
)

// String returns a concise human-readable strategy name.
func (s AdaptiveMorselStrategy) String() string {
	switch s {
	case StrategyOriginal:
		return "original"
	case StrategyFlipBuildProbe:
		return "flip_build_probe"
	case StrategySemiJoinBitset:
		return "semijoin_bitset"
	default:
		return "unknown"
	}
}

// AdaptiveMorselConfig configures closed-loop pilot observation and mid-flight
// strategy selection.
type AdaptiveMorselConfig struct {
	PilotRows            int     // 0 defaults to DefaultPilotMorselRows (4096)
	EstLeftCard          uint64  // planner-estimated probe/left cardinality
	EstRightCard         uint64  // planner-estimated build/right cardinality
	EstSelectivity       float64 // planner-estimated match rate in [0, 1]
	FlipRatioThreshold   float64 // 0 defaults to 4.0
	SemiJoinSelThreshold float64 // 0 defaults to 0.05
	MaxErrorRatio        float64 // 0 defaults to 4.0
}

func (c AdaptiveMorselConfig) normalized() AdaptiveMorselConfig {
	if c.PilotRows <= 0 {
		c.PilotRows = DefaultPilotMorselRows
	}
	if c.FlipRatioThreshold <= 0 {
		c.FlipRatioThreshold = 4.0
	}
	if c.SemiJoinSelThreshold <= 0 {
		c.SemiJoinSelThreshold = 0.05
	}
	if c.MaxErrorRatio <= 0 {
		c.MaxErrorRatio = 4.0
	}
	if c.EstSelectivity < 0 || math.IsNaN(c.EstSelectivity) {
		c.EstSelectivity = 0
	} else if c.EstSelectivity > 1 {
		c.EstSelectivity = 1
	}
	return c
}

// AdaptiveMorselStats reports pilot telemetry and final join execution counts.
type AdaptiveMorselStats struct {
	PilotRows           int
	RemainingRows       int
	TotalRows           int
	TotalMatches        uint64
	EstSelectivity      float64
	ObsPilotSelectivity float64
	ErrorRatio          float64
	Strategy            AdaptiveMorselStrategy
	Flipped             bool
}

// AdaptiveMorselScratch holds reusable, pointer-free working buffers so warm
// adaptive morsel execution runs at 0 B/op, 0 allocs/op with zero goroutines.
// Not safe for concurrent use.
type AdaptiveMorselScratch struct {
	keys     []uint64
	counts   []uint32
	gen      []uint32
	curGen   uint32
	mask     uint64
	bitset   []uint64
	bitMask  uint64
	obsRows  uint64
	obsMatch uint64
	chosen   AdaptiveMorselStrategy
	decided  bool
}

// Reset clears per-run counters and advances table generation in O(1) while
// retaining all backing slice capacities for zero-allocation warm reuse.
func (sc *AdaptiveMorselScratch) Reset() {
	sc.obsRows = 0
	sc.obsMatch = 0
	sc.chosen = StrategyOriginal
	sc.decided = false
	sc.bitMask = 0
}

func (sc *AdaptiveMorselScratch) ensureHashTable(n int) {
	need := 16
	for need < n*2 {
		need <<= 1
	}
	if cap(sc.keys) < need {
		sc.keys = make([]uint64, need)
		sc.counts = make([]uint32, need)
		sc.gen = make([]uint32, need)
		sc.curGen = 0
	} else {
		sc.keys = sc.keys[:need]
		sc.counts = sc.counts[:need]
		sc.gen = sc.gen[:need]
	}
	sc.mask = uint64(need - 1)
	sc.curGen++
	if sc.curGen == 0 {
		clear(sc.gen)
		sc.curGen = 1
	}
}

func (sc *AdaptiveMorselScratch) ensureBitset(numKeys int) {
	// 8 bits per distinct build key (rounded to power-of-two uint64 words).
	needBits := uint64(max(numKeys*8, 64))
	pow2Bits := uint64(1) << uint(bits.Len64(needBits-1))
	words := int(pow2Bits >> 6)
	if cap(sc.bitset) < words {
		sc.bitset = make([]uint64, words)
	} else {
		sc.bitset = sc.bitset[:words]
		clear(sc.bitset)
	}
	sc.bitMask = pow2Bits - 1
}

func mixMorselKey(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	return k ^ (k >> 31)
}

func (sc *AdaptiveMorselScratch) buildHash(keys []uint64) {
	sc.ensureHashTable(len(keys))
	gen := sc.curGen
	m := sc.mask
	for _, k := range keys {
		slot := mixMorselKey(k) & m
		for sc.gen[slot] == gen {
			if sc.keys[slot] == k {
				sc.counts[slot]++
				goto next
			}
			slot = (slot + 1) & m
		}
		sc.gen[slot] = gen
		sc.keys[slot] = k
		sc.counts[slot] = 1
	next:
	}
}

func (sc *AdaptiveMorselScratch) buildBitsetFromHash(numKeys int) {
	sc.ensureBitset(numKeys)
	gen := sc.curGen
	bm := sc.bitMask
	bs := sc.bitset
	for slot, g := range sc.gen {
		if g != gen {
			continue
		}
		h := mixMorselKey(sc.keys[slot])
		b1 := h & bm
		b2 := (h >> 32) & bm
		bs[b1>>6] |= uint64(1) << uint(b1&63)
		bs[b2>>6] |= uint64(1) << uint(b2&63)
	}
}

func (sc *AdaptiveMorselScratch) buildHashAndBitset(keys []uint64) {
	sc.ensureHashTable(len(keys))
	sc.ensureBitset(len(keys))
	gen := sc.curGen
	m := sc.mask
	bm := sc.bitMask
	for _, k := range keys {
		h := mixMorselKey(k)
		b1 := h & bm
		b2 := (h >> 32) & bm
		sc.bitset[b1>>6] |= uint64(1) << uint(b1&63)
		sc.bitset[b2>>6] |= uint64(1) << uint(b2&63)

		slot := h & m
		for sc.gen[slot] == gen {
			if sc.keys[slot] == k {
				sc.counts[slot]++
				goto next
			}
			slot = (slot + 1) & m
		}
		sc.gen[slot] = gen
		sc.keys[slot] = k
		sc.counts[slot] = 1
	next:
	}
}

func (sc *AdaptiveMorselScratch) probeHash(keys []uint64) uint64 {
	gen := sc.curGen
	m := sc.mask
	var matches uint64
	for _, k := range keys {
		slot := mixMorselKey(k) & m
		for sc.gen[slot] == gen {
			if sc.keys[slot] == k {
				matches += uint64(sc.counts[slot])
				break
			}
			slot = (slot + 1) & m
		}
	}
	return matches
}

func (sc *AdaptiveMorselScratch) probeBitsetThenHash(keys []uint64) uint64 {
	gen := sc.curGen
	m := sc.mask
	bm := sc.bitMask
	bs := sc.bitset
	var matches uint64
	for _, k := range keys {
		h := mixMorselKey(k)
		b1 := h & bm
		if bs[b1>>6]&(uint64(1)<<uint(b1&63)) == 0 {
			continue
		}
		b2 := (h >> 32) & bm
		if bs[b2>>6]&(uint64(1)<<uint(b2&63)) == 0 {
			continue
		}
		slot := h & m
		for sc.gen[slot] == gen {
			if sc.keys[slot] == k {
				matches += uint64(sc.counts[slot])
				break
			}
			slot = (slot + 1) & m
		}
	}
	return matches
}

// AdaptiveMorselExecutor performs closed-loop, deterministic, goroutine-free
// pilot observation on the first morsel and dynamically adapts the execution
// strategy for all remaining morsels.
type AdaptiveMorselExecutor struct{}

// ChooseStrategy compares observed pilot selectivity/matches against planner
// estimates and returns the optimal strategy for remaining morsels.
func (AdaptiveMorselExecutor) ChooseStrategy(
	cfg AdaptiveMorselConfig,
	obsPilotRows, obsPilotMatches uint64,
	actualRightRows int,
) (strategy AdaptiveMorselStrategy, obsSel, errRatio float64) {
	cfg = cfg.normalized()
	if obsPilotRows == 0 {
		return StrategyOriginal, 0, 1.0
	}
	obsSel = float64(obsPilotMatches) / float64(obsPilotRows)
	estSel := cfg.EstSelectivity
	if estSel <= 0 {
		estSel = 0.01
	}
	errRatio = 1.0
	if obsSel > 0 {
		errRatio = math.Max(obsSel/estSel, estSel/obsSel)
	} else if estSel > 0 {
		errRatio = math.Inf(1)
	}

	// 1. Much lower selectivity than estimated (or sparse probes against a large
	//    build side): switch to L1/L2-resident semi-join bitset pre-filtering.
	if obsSel <= cfg.SemiJoinSelThreshold &&
		(errRatio >= cfg.MaxErrorRatio || actualRightRows >= cfg.PilotRows) {
		return StrategySemiJoinBitset, obsSel, errRatio
	}

	// 2. Observed selectivity / cardinality blows past the planner's assumption
	//    such that the build/probe roles are inverted: flip build <-> probe.
	if errRatio >= cfg.MaxErrorRatio && cfg.EstRightCard > 0 && actualRightRows > 0 {
		if obsSel >= estSel*cfg.FlipRatioThreshold {
			return StrategyFlipBuildProbe, obsSel, errRatio
		}
		if cfg.EstLeftCard > 0 && float64(cfg.EstLeftCard)*obsSel > float64(cfg.EstRightCard)*cfg.FlipRatioThreshold {
			return StrategyFlipBuildProbe, obsSel, errRatio
		}
	}

	return StrategyOriginal, obsSel, errRatio
}

// ExecuteJoin runs a deterministic equi-join count across leftKeys and rightKeys:
// it processes the first pilot morsel (up to cfg.PilotRows), observes real
// selectivity with zero allocations, re-optimizes the strategy mid-flight, and
// processes all remaining morsels using the chosen strategy.
//
// All three strategies produce exact identical TotalMatches counts.
func (ex AdaptiveMorselExecutor) ExecuteJoin(
	leftKeys, rightKeys []uint64,
	cfg AdaptiveMorselConfig,
	sc *AdaptiveMorselScratch,
) (AdaptiveMorselStats, error) {
	if sc == nil {
		return AdaptiveMorselStats{}, ErrAdaptiveMorselInvalid
	}
	cfg = cfg.normalized()
	sc.Reset()

	totalRows := len(leftKeys)
	if totalRows == 0 || len(rightKeys) == 0 {
		return AdaptiveMorselStats{
			TotalRows:      totalRows,
			EstSelectivity: cfg.EstSelectivity,
			Strategy:       StrategyOriginal,
		}, nil
	}

	// Build initial hash table on rightKeys. When the build side is large enough
	// that low-selectivity probes could thrash DRAM, populate the compact
	// L2-resident semi-join bitset in the same pass (zero second scan).
	if len(rightKeys) >= cfg.PilotRows && len(leftKeys) > cfg.PilotRows {
		sc.buildHashAndBitset(rightKeys)
	} else {
		sc.buildHash(rightKeys)
	}

	// 1. Pilot morsel.
	pilotEnd := min(totalRows, cfg.PilotRows)
	pilotMatches := sc.probeHash(leftKeys[:pilotEnd])
	sc.obsRows = uint64(pilotEnd)
	sc.obsMatch = pilotMatches

	stats := AdaptiveMorselStats{
		PilotRows:      pilotEnd,
		RemainingRows:  totalRows - pilotEnd,
		TotalRows:      totalRows,
		TotalMatches:   pilotMatches,
		EstSelectivity: cfg.EstSelectivity,
		Strategy:       StrategyOriginal,
	}
	if pilotEnd >= totalRows {
		if pilotEnd > 0 {
			stats.ObsPilotSelectivity = float64(pilotMatches) / float64(pilotEnd)
		}
		return stats, nil
	}

	// 2. Closed-loop mid-flight re-optimization.
	strategy, obsSel, errRatio := ex.ChooseStrategy(cfg, sc.obsRows, sc.obsMatch, len(rightKeys))
	sc.chosen = strategy
	sc.decided = true
	stats.Strategy = strategy
	stats.ObsPilotSelectivity = obsSel
	stats.ErrorRatio = errRatio
	stats.Flipped = strategy != StrategyOriginal

	// 3. Remaining morsels under chosen strategy.
	rem := leftKeys[pilotEnd:]
	switch strategy {
	case StrategySemiJoinBitset:
		if len(sc.bitset) == 0 || sc.bitMask == 0 {
			sc.buildBitsetFromHash(len(rightKeys))
		}
		for off := 0; off < len(rem); off += cfg.PilotRows {
			end := min(off+cfg.PilotRows, len(rem))
			stats.TotalMatches += sc.probeBitsetThenHash(rem[off:end])
		}
	case StrategyFlipBuildProbe:
		// Build on the remaining probe slice and stream rightKeys (zero extra
		// overhead when rightKeys is smaller/re-probed against a smaller build).
		sc.buildHash(rem)
		for off := 0; off < len(rightKeys); off += cfg.PilotRows {
			end := min(off+cfg.PilotRows, len(rightKeys))
			stats.TotalMatches += sc.probeHash(rightKeys[off:end])
		}
	default:
		for off := 0; off < len(rem); off += cfg.PilotRows {
			end := min(off+cfg.PilotRows, len(rem))
			stats.TotalMatches += sc.probeHash(rem[off:end])
		}
	}
	return stats, nil
}

// ExecuteJoinFixedStrategy runs ExecuteJoin pinned to a single strategy (used
// for head-to-head parity and adaptive speedup benchmarks).
func (AdaptiveMorselExecutor) ExecuteJoinFixedStrategy(
	leftKeys, rightKeys []uint64,
	strategy AdaptiveMorselStrategy,
	morselRows int,
	sc *AdaptiveMorselScratch,
) (uint64, error) {
	if sc == nil {
		return 0, ErrAdaptiveMorselInvalid
	}
	if morselRows <= 0 {
		morselRows = DefaultPilotMorselRows
	}
	sc.Reset()
	if len(leftKeys) == 0 || len(rightKeys) == 0 {
		return 0, nil
	}
	var total uint64
	switch strategy {
	case StrategySemiJoinBitset:
		sc.buildHashAndBitset(rightKeys)
		for off := 0; off < len(leftKeys); off += morselRows {
			end := min(off+morselRows, len(leftKeys))
			total += sc.probeBitsetThenHash(leftKeys[off:end])
		}
	case StrategyFlipBuildProbe:
		sc.buildHash(leftKeys)
		for off := 0; off < len(rightKeys); off += morselRows {
			end := min(off+morselRows, len(rightKeys))
			total += sc.probeHash(rightKeys[off:end])
		}
	default:
		sc.buildHash(rightKeys)
		for off := 0; off < len(leftKeys); off += morselRows {
			end := min(off+morselRows, len(leftKeys))
			total += sc.probeHash(leftKeys[off:end])
		}
	}
	return total, nil
}
