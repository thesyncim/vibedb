package query

import (
	"hash/maphash"
	"math/bits"
)

const (
	// AdaptiveSwitchThreshold is the default build-side tuple budget (T = 256)
	// buffered before switching mid-flight from Direct/INLJ to Vectorized Hash
	// Join with blocked-Bloom semi-join filter pushdown.
	AdaptiveSwitchThreshold = 256

	adaptiveDirectMaxBuckets = 512
	adaptiveProbeBatchSize   = 1024
	adaptiveHashEmpty        = int32(-1)
)

// AdaptiveJoinMode identifies the physical execution regime selected for the
// current query execution.
type AdaptiveJoinMode uint8

const (
	// AdaptiveModeDirect executes direct/INLJ probes over the <= T buffered
	// build tuples with zero hash-table or Bloom-filter construction.
	AdaptiveModeDirect AdaptiveJoinMode = iota
	// AdaptiveModeHashBloom executes a vectorized open-addressed hash join
	// fronted by a SIMD blocked-Bloom semi-join filter.
	AdaptiveModeHashBloom
)

func (m AdaptiveJoinMode) String() string {
	switch m {
	case AdaptiveModeDirect:
		return "direct"
	case AdaptiveModeHashBloom:
		return "hash-bloom"
	default:
		return "unknown"
	}
}

// AdaptiveJoinTuple is a flat, pointer-free (noscan) join input row.
type AdaptiveJoinTuple struct {
	Key    int64
	RowID  uint64
	IsNull bool
}

// AdaptiveJoinPair records a single matched (buildRowID, probeRowID) join pair.
type AdaptiveJoinPair struct {
	BuildRowID uint64
	ProbeRowID uint64
}

// AdaptiveJoinStats captures execution telemetry from one completed run.
type AdaptiveJoinStats struct {
	Mode              AdaptiveJoinMode
	Switched          bool
	BuildRows         uint64
	BuildNonNull      uint64
	ProbeRows         uint64
	MatchedPairs      uint64
	BloomTested       uint64
	BloomAdmitted     uint64
	FeedbackRecorded  bool
	LastEstimatedRows float64
}

// AdaptiveJoinExec implements a mid-query adaptive join executor with zero
// heap allocations on warm runs.
//
// Execution protocol:
//  1. Call Reset (and optionally ConfigureFeedback) before each query.
//  2. Stream build tuples via AddBuild / AddBuildBatch. The first T tuples
//     (default AdaptiveSwitchThreshold = 256) are buffered inline in fixed
//     L1-resident scratch. If tuple T+1 arrives, all buffered tuples are
//     migrated seamlessly into the vectorized hash join without dropping or
//     duplicating a single row.
//  3. Call FinalizeBuild to lock in the regime (and construct the hash table
//     plus SIMD blocked-Bloom semi-join filter when switched).
//  4. Stream probe tuples via ProbeBatch (and optionally read SemiJoinFilter
//     for upstream pushdown; read-only after FinalizeBuild until next Reset).
//  5. Call Finish to record observed build cardinality into LEOFeedbackTable
//     (when configured) and obtain execution statistics.
//
// Thread-safety: an AdaptiveJoinExec instance is single-goroutine reusable and
// must not be mutated concurrently. After FinalizeBuild returns and before the
// next Reset, SemiJoinFilter is strictly read-only and safe to probe from
// multiple goroutines concurrently.
type AdaptiveJoinExec struct {
	threshold int
	seed      maphash.Seed
	mode      AdaptiveJoinMode
	switched  bool
	finalized bool

	buildRows    uint64
	buildNonNull int

	// Inline L1-resident buffer for build <= T (zero pointer chasing, zero allocs).
	directKeys    [AdaptiveSwitchThreshold]int64
	directRows    [AdaptiveSwitchThreshold]uint64
	directBuckets [adaptiveDirectMaxBuckets]int32
	directNext    [AdaptiveSwitchThreshold]int32
	directMask    uint32
	directHashed  bool

	// Reusable flat noscan buffers for build > T (Hash + SIMD blocked Bloom).
	hashKeys    []int64
	hashRows    []uint64
	hashHashes  []uint64
	hashBuckets []int32
	hashNext    []int32
	hashMask    uint32
	bloom       joinBloom

	// Reusable probe batch scratch (0 B/op, 0 allocs/op warm).
	probeHashes  []uint64
	probeRowIDs  []uint64
	probeKeys    []int64
	admittedIdx  []uint32
	probeTallies joinProbe

	// Optional cardinality feedback integration (LEOFeedbackTable).
	leo       *LEOFeedbackTable
	leoKey    LEOKey
	leoEpoch  uint64
	leoEst    float64
	leoActive bool

	stats AdaptiveJoinStats
}

// NewAdaptiveJoinExec constructs a reusable adaptive join executor using
// threshold (defaulting to AdaptiveSwitchThreshold = 256 when <= 0 or > 256).
func NewAdaptiveJoinExec(threshold int) *AdaptiveJoinExec {
	if threshold <= 0 || threshold > AdaptiveSwitchThreshold {
		threshold = AdaptiveSwitchThreshold
	}
	return &AdaptiveJoinExec{
		threshold:   threshold,
		seed:        maphash.MakeSeed(),
		probeHashes: make([]uint64, 0, adaptiveProbeBatchSize),
		probeRowIDs: make([]uint64, 0, adaptiveProbeBatchSize),
		probeKeys:   make([]int64, 0, adaptiveProbeBatchSize),
		admittedIdx: make([]uint32, 0, adaptiveProbeBatchSize),
	}
}

// Prewarm allocates reusable hash/Bloom backing storage sized for buildHint
// non-null tuples so even the first >T execution runs with 0 B/op.
func (e *AdaptiveJoinExec) Prewarm(buildHint int) {
	if buildHint <= e.threshold {
		return
	}
	e.ensureHashEntryCap(buildHint)
	bucketCount := adaptiveBucketCount(buildHint)
	if cap(e.hashBuckets) < bucketCount {
		e.hashBuckets = make([]int32, bucketCount)
	}
	if cap(e.hashNext) < buildHint {
		e.hashNext = make([]int32, buildHint)
	}
	e.bloom.reset(buildHint)
	e.bloom.disable()
}

// Reset clears per-query state while retaining all allocated backing buffers.
func (e *AdaptiveJoinExec) Reset() {
	e.mode = AdaptiveModeDirect
	e.switched = false
	e.finalized = false
	e.buildRows = 0
	e.buildNonNull = 0
	e.directMask = 0
	e.directHashed = false
	e.hashKeys = e.hashKeys[:0]
	e.hashRows = e.hashRows[:0]
	e.hashHashes = e.hashHashes[:0]
	e.bloom.disable()
	e.probeTallies = joinProbe{}
	e.stats = AdaptiveJoinStats{}
}

// ConfigureFeedback attaches a lock-free LEOFeedbackTable target that Finish
// will update with the actual observed build cardinality.
func (e *AdaptiveJoinExec) ConfigureFeedback(
	table *LEOFeedbackTable,
	key LEOKey,
	tableMutationEpoch uint64,
	estimatedBuildRows float64,
) {
	e.leo = table
	e.leoKey = key
	e.leoEpoch = tableMutationEpoch
	e.leoEst = estimatedBuildRows
	e.leoActive = table != nil
}

// Mode returns the current execution regime (Direct or HashBloom).
func (e *AdaptiveJoinExec) Mode() AdaptiveJoinMode { return e.mode }

// Switched reports whether this execution transitioned mid-flight from Direct
// to HashBloom after exceeding threshold build tuples.
func (e *AdaptiveJoinExec) Switched() bool { return e.switched }

// SemiJoinFilter returns the read-only blocked-Bloom semi-join filter after
// FinalizeBuild when running in HashBloom mode, or nil otherwise.
func (e *AdaptiveJoinExec) SemiJoinFilter() *joinBloom {
	if !e.finalized || !e.bloom.active {
		return nil
	}
	return &e.bloom
}

// AdmitsProbeKey reports whether key passes the active semi-join filter.
// Always returns true when no Bloom filter is active (one-sided error only).
func (e *AdaptiveJoinExec) AdmitsProbeKey(key int64) bool {
	if !e.bloom.active {
		return true
	}
	h := hashExactJoinInt64(e.seed, key)
	return e.bloom.admits(h, &e.probeTallies)
}

// AddBuild ingests a single build-side tuple. Tuples 1..threshold stay in the
// inline buffer; tuple threshold+1 triggers a lossless mid-flight switch to
// vectorized hash-join mode.
func (e *AdaptiveJoinExec) AddBuild(t AdaptiveJoinTuple) {
	e.buildRows++
	if t.IsNull {
		return
	}
	if !e.switched {
		if e.buildNonNull < e.threshold {
			idx := e.buildNonNull
			e.directKeys[idx] = t.Key
			e.directRows[idx] = t.RowID
			e.buildNonNull++
			return
		}
		e.switchToHashMode()
	}
	h := hashExactJoinInt64(e.seed, t.Key)
	e.hashKeys = append(e.hashKeys, t.Key)
	e.hashRows = append(e.hashRows, t.RowID)
	e.hashHashes = append(e.hashHashes, h)
	e.buildNonNull++
}

// AddBuildBatch ingests a slice of build-side tuples.
func (e *AdaptiveJoinExec) AddBuildBatch(tuples []AdaptiveJoinTuple) {
	for i := range tuples {
		e.AddBuild(tuples[i])
	}
}

func (e *AdaptiveJoinExec) ensureHashEntryCap(n int) {
	if cap(e.hashKeys) < n {
		newCap := max(n, cap(e.hashKeys)*2, e.threshold*2)
		keys := make([]int64, len(e.hashKeys), newCap)
		copy(keys, e.hashKeys)
		e.hashKeys = keys
		rows := make([]uint64, len(e.hashRows), newCap)
		copy(rows, e.hashRows)
		e.hashRows = rows
		hashes := make([]uint64, len(e.hashHashes), newCap)
		copy(hashes, e.hashHashes)
		e.hashHashes = hashes
	}
}

func (e *AdaptiveJoinExec) switchToHashMode() {
	n := e.buildNonNull
	e.ensureHashEntryCap(n * 2)
	e.hashKeys = e.hashKeys[:n]
	e.hashRows = e.hashRows[:n]
	e.hashHashes = e.hashHashes[:n]
	copy(e.hashKeys, e.directKeys[:n])
	copy(e.hashRows, e.directRows[:n])
	for i := range n {
		e.hashHashes[i] = hashExactJoinInt64(e.seed, e.directKeys[i])
	}
	e.mode = AdaptiveModeHashBloom
	e.switched = true
}

func adaptiveBucketCount(n int) int {
	need := max(n*2, 16)
	return 1 << uint(bits.Len(uint(need-1)))
}

// FinalizeBuild completes build-side preparation for whichever regime is active.
// Direct mode skips Bloom and large hash construction entirely; HashBloom mode
// builds the flat open-addressed hash table and SIMD blocked-Bloom filter.
func (e *AdaptiveJoinExec) FinalizeBuild() {
	if e.finalized {
		return
	}
	e.finalized = true
	e.stats.Mode = e.mode
	e.stats.Switched = e.switched
	e.stats.BuildRows = e.buildRows
	e.stats.BuildNonNull = uint64(e.buildNonNull)

	if !e.switched {
		// For tiny direct tables (<= 8 non-null rows), branchless L1 linear scan
		// beats even a minimal bucket clear. Above 8, build a compact inline
		// L1-resident hash index with zero heap allocations.
		if e.buildNonNull > 8 {
			bCount := min(adaptiveBucketCount(e.buildNonNull), adaptiveDirectMaxBuckets)
			e.directMask = uint32(bCount - 1)
			for i := range bCount {
				e.directBuckets[i] = adaptiveHashEmpty
			}
			// Reverse-insert so duplicate chains iterate in ascending build order.
			for i := e.buildNonNull - 1; i >= 0; i-- {
				h := hashExactJoinInt64(e.seed, e.directKeys[i])
				b := uint32(h) & e.directMask
				e.directNext[i] = e.directBuckets[b]
				e.directBuckets[b] = int32(i)
			}
			e.directHashed = true
		}
		return
	}

	n := len(e.hashKeys)
	bCount := adaptiveBucketCount(n)
	if cap(e.hashBuckets) < bCount {
		e.hashBuckets = make([]int32, bCount)
	} else {
		e.hashBuckets = e.hashBuckets[:bCount]
	}
	for i := range e.hashBuckets {
		e.hashBuckets[i] = adaptiveHashEmpty
	}
	if cap(e.hashNext) < n {
		e.hashNext = make([]int32, n)
	} else {
		e.hashNext = e.hashNext[:n]
	}
	e.hashMask = uint32(bCount - 1)

	// Reverse-insert so duplicate key chains preserve ascending build order.
	for i := n - 1; i >= 0; i-- {
		b := uint32(e.hashHashes[i]) & e.hashMask
		e.hashNext[i] = e.hashBuckets[b]
		e.hashBuckets[b] = int32(i)
	}
	e.bloom.reset(n)
	e.bloom.insertBatch(e.hashHashes)
}

// ProbeBatch probes every tuple in probes against the finalized build side,
// appending matched pairs to dst (0 B/op, 0 allocs/op when dst has capacity).
func (e *AdaptiveJoinExec) ProbeBatch(probes []AdaptiveJoinTuple, dst []AdaptiveJoinPair) []AdaptiveJoinPair {
	if !e.finalized {
		e.FinalizeBuild()
	}
	e.stats.ProbeRows += uint64(len(probes))
	if e.buildNonNull == 0 || len(probes) == 0 {
		return dst
	}
	before := len(dst)
	if !e.switched {
		dst = e.probeDirect(probes, dst)
	} else {
		dst = e.probeHashBloom(probes, dst)
	}
	e.stats.MatchedPairs += uint64(len(dst) - before)
	return dst
}

func (e *AdaptiveJoinExec) probeDirect(probes []AdaptiveJoinTuple, dst []AdaptiveJoinPair) []AdaptiveJoinPair {
	n := e.buildNonNull
	if !e.directHashed {
		keys := e.directKeys[:n]
		rows := e.directRows[:n]
		for i := range probes {
			p := probes[i]
			if p.IsNull {
				continue
			}
			for j := range n {
				if keys[j] == p.Key {
					dst = append(dst, AdaptiveJoinPair{BuildRowID: rows[j], ProbeRowID: p.RowID})
				}
			}
		}
		return dst
	}
	mask := e.directMask
	for i := range probes {
		p := probes[i]
		if p.IsNull {
			continue
		}
		b := uint32(hashExactJoinInt64(e.seed, p.Key)) & mask
		for idx := e.directBuckets[b]; idx != adaptiveHashEmpty; idx = e.directNext[idx] {
			if e.directKeys[idx] == p.Key {
				dst = append(dst, AdaptiveJoinPair{BuildRowID: e.directRows[idx], ProbeRowID: p.RowID})
			}
		}
	}
	return dst
}

func (e *AdaptiveJoinExec) probeHashBloom(probes []AdaptiveJoinTuple, dst []AdaptiveJoinPair) []AdaptiveJoinPair {
	mask := e.hashMask
	buckets := e.hashBuckets
	next := e.hashNext
	hKeys := e.hashKeys
	hRows := e.hashRows

	for base := 0; base < len(probes); base += adaptiveProbeBatchSize {
		end := min(base+adaptiveProbeBatchSize, len(probes))
		hashes := e.probeHashes[:0]
		rowIDs := e.probeRowIDs[:0]
		keys := e.probeKeys[:0]
		for i := base; i < end; i++ {
			p := probes[i]
			if p.IsNull {
				continue
			}
			hashes = append(hashes, hashExactJoinInt64(e.seed, p.Key))
			rowIDs = append(rowIDs, p.RowID)
			keys = append(keys, p.Key)
		}
		if len(hashes) == 0 {
			continue
		}
		admitted := e.bloom.selectAdmitted(hashes, e.admittedIdx[:len(hashes)], &e.probeTallies)
		for _, pos := range admitted {
			key := keys[pos]
			probeRowID := rowIDs[pos]
			b := uint32(hashes[pos]) & mask
			for idx := buckets[b]; idx != adaptiveHashEmpty; idx = next[idx] {
				if hKeys[idx] == key {
					dst = append(dst, AdaptiveJoinPair{BuildRowID: hRows[idx], ProbeRowID: probeRowID})
				}
			}
		}
		e.probeHashes = hashes[:0]
		e.probeRowIDs = rowIDs[:0]
		e.probeKeys = keys[:0]
	}
	return dst
}

// Finish finalizes telemetry and records actual observed build cardinality
// into the configured LEOFeedbackTable (if any) with zero heap allocations.
func (e *AdaptiveJoinExec) Finish() AdaptiveJoinStats {
	if !e.finalized {
		e.FinalizeBuild()
	}
	e.stats.BloomTested = e.probeTallies.tested
	e.stats.BloomAdmitted = e.probeTallies.admitted
	if e.leoActive && e.leo != nil && !e.stats.FeedbackRecorded {
		e.stats.LastEstimatedRows = e.leoEst
		e.stats.FeedbackRecorded = e.leo.Record(e.leoKey, e.leoEpoch, e.leoEst, e.stats.BuildRows)
	}
	return e.stats
}
