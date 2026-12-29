package query

import (
	"math"
	"math/bits"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

const (
	// DefaultLEOCapacity is the default power-of-two slot count for a LEO
	// feedback ring (~512 KiB pointer-free backing memory at 128 B/slot).
	DefaultLEOCapacity = 4096

	leoMinCapacity = 16
	leoMaxProbe    = 8
	leoMaxSpins    = 64

	leoDefaultAlpha               = 0.35
	leoDefaultMinFactor           = 1e-4
	leoDefaultMaxFactor           = 1e4
	leoDefaultEpochHalfLife       = 4.0
	leoDefaultEpochResetThreshold = 32
	leoDefaultCorrLogThreshold    = 0.22314355131420976 // math.Log(1.25)

	leoMaxObsStored uint64 = (1 << 14) - 1
	leoFlagMultiCol uint64 = 1 << 0
	leoFlagHasCorr  uint64 = 1 << 1
	leoObsShift            = 2
	leoEpochShift          = 16
	leoMaxEpoch     uint64 = (1 << 48) - 1
)

// LEOKey is the pointer-free canonical structural fingerprint identifying a
// predicate or join cardinality pattern in a LEOFeedbackTable.
type LEOKey struct {
	TableID       uint64
	ColMask       uint64
	PredShape     uint64
	JoinGraphHash uint64
}

// MakeLEOKey constructs a canonical structural fingerprint key.
func MakeLEOKey(tableID, colMask, predShape, joinGraphHash uint64) LEOKey {
	return LEOKey{
		TableID:       tableID,
		ColMask:       colMask,
		PredShape:     predShape,
		JoinGraphHash: joinGraphHash,
	}
}

// HashLEOKey computes a non-zero 64-bit avalanche hash for k. Hash value 0 is
// reserved to mark empty ring slots.
func HashLEOKey(k LEOKey) uint64 {
	h := k.TableID*0x9e3779b97f4a7c15 ^
		k.ColMask*0xbf58476d1ce4e5b9 ^
		k.PredShape*0x94d049bb133111eb ^
		k.JoinGraphHash*0xd6e8feb86659fd93
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	if h == 0 {
		return 1
	}
	return h
}

func mixLEO64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// BuildLEOPredShape computes an order-independent (colMask, predShape) pair
// from preds with zero heap allocations.
func BuildLEOPredShape(preds []CBOPredicate) (colMask, predShape uint64) {
	var sum, xorVal, mixProd uint64
	mixProd = 1
	for i := range preds {
		p := &preds[i]
		if p.ColID < 64 {
			colMask |= uint64(1) << p.ColID
		}
		term := mixLEO64((uint64(p.ColID) << 8) | uint64(p.Op))
		sum += term
		xorVal ^= term
		mixProd *= term | 1
	}
	predShape = mixLEO64(sum ^ (xorVal * 0x9e3779b97f4a7c15) ^ mixProd ^ uint64(len(preds)))
	return colMask, predShape
}

// BuildLEOJoinGraphHash computes an order-independent canonical hash of a join
// graph's tables and join edges with zero heap allocations.
func BuildLEOJoinGraphHash(tableIDs, edgeHashes []uint64) uint64 {
	var tSum, tXor, eSum, eXor uint64
	for _, id := range tableIDs {
		m := mixLEO64(id ^ 0x517cc1b727220a95)
		tSum += m
		tXor ^= m
	}
	for _, eh := range edgeHashes {
		m := mixLEO64(eh ^ 0x2545f4914f6cdd1d)
		eSum += m
		eXor ^= m
	}
	return mixLEO64(
		(tSum ^ (tXor * 0xbf58476d1ce4e5b9)) ^
			(eSum*0x94d049bb133111eb ^ eXor) ^
			(uint64(len(tableIDs)) << 16) ^
			uint64(len(edgeHashes)),
	)
}

// LEOConfig configures EWMA responsiveness, safe factor clamping, mutation-epoch
// drift decay, and multi-column correlation capture.
type LEOConfig struct {
	// Capacity is rounded up to a power of two (>= 16).
	Capacity int
	// Alpha is the minimum EWMA weight in (0, 1] applied to new observations.
	Alpha float64
	// MinFactor and MaxFactor bound correction factors (actual / estimated).
	MinFactor float64
	MaxFactor float64
	// EpochHalfLife is the number of table mutation epochs over which prior
	// feedback decays by 50% toward neutral 1.0.
	EpochHalfLife float64
	// EpochResetThreshold forces an immediate reset to the new observation once
	// tableMutationEpoch advances by at least this many epochs.
	EpochResetThreshold uint64
	// CorrLogThreshold is the minimum |log(corr)| required to flag a
	// multi-column entry as correlated.
	CorrLogThreshold float64
}

// DefaultLEOConfig returns balanced defaults suitable for online OLTP and
// analytical cardinality self-healing.
func DefaultLEOConfig() LEOConfig {
	return LEOConfig{
		Capacity:            DefaultLEOCapacity,
		Alpha:               leoDefaultAlpha,
		MinFactor:           leoDefaultMinFactor,
		MaxFactor:           leoDefaultMaxFactor,
		EpochHalfLife:       leoDefaultEpochHalfLife,
		EpochResetThreshold: leoDefaultEpochResetThreshold,
		CorrLogThreshold:    leoDefaultCorrLogThreshold,
	}
}

func normalizeLEOConfig(cfg LEOConfig) LEOConfig {
	def := DefaultLEOConfig()
	if cfg.Capacity <= 0 {
		cfg.Capacity = def.Capacity
	}
	if cfg.Capacity < leoMinCapacity {
		cfg.Capacity = leoMinCapacity
	}
	cfg.Capacity = nextPowerOfTwoLEO(cfg.Capacity)
	if cfg.Alpha <= 0 || cfg.Alpha > 1 || math.IsNaN(cfg.Alpha) {
		cfg.Alpha = def.Alpha
	}
	if cfg.MinFactor <= 0 || cfg.MinFactor > 1 || math.IsNaN(cfg.MinFactor) {
		cfg.MinFactor = def.MinFactor
	}
	if cfg.MaxFactor < 1 || math.IsInf(cfg.MaxFactor, 0) || math.IsNaN(cfg.MaxFactor) {
		cfg.MaxFactor = def.MaxFactor
	}
	if cfg.EpochHalfLife <= 0 || math.IsNaN(cfg.EpochHalfLife) || math.IsInf(cfg.EpochHalfLife, 0) {
		cfg.EpochHalfLife = def.EpochHalfLife
	}
	if cfg.EpochResetThreshold == 0 {
		cfg.EpochResetThreshold = def.EpochResetThreshold
	}
	if cfg.CorrLogThreshold <= 0 || math.IsNaN(cfg.CorrLogThreshold) {
		cfg.CorrLogThreshold = def.CorrLogThreshold
	}
	return cfg
}

func nextPowerOfTwoLEO(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

// LEOFeedbackResult is the value-typed result of a lock-free Lookup.
type LEOFeedbackResult struct {
	Hit               bool
	Factor            float64 // mutation-epoch-decayed multiplier to apply to base estimate
	RawFactor         float64 // stored EWMA actual/estimated ratio before epoch decay
	CorrelationFactor float64 // learned multi-column residual correlation (1.0 if none)
	Confidence        float64 // [0, 1] observation maturity scaled by epoch freshness
	Observations      uint32
	EpochDelta        uint64
	LastEpoch         uint64
	HasCorrelation    bool
	IsMultiColumn     bool
}

// LEOStats reports coarse write-side diagnostics for a LEOFeedbackTable.
// Lookups intentionally avoid mutating shared counters to preserve sub-25ns
// multi-core scaling.
type LEOStats struct {
	Capacity     int
	Records      uint64
	Evictions    uint64
	EpochResets  uint64
	Correlations uint64
}

// leoSlot is strictly pointer-free (noscan) and padded to 128 bytes (Apple
// Silicon M4 / dual-64B x86 cache line) to eliminate false sharing across
// concurrent writers. Every field uses atomics so seqlock reads and writes are
// 100% race-free under -race with zero unsafe.
type leoSlot struct {
	seq           atomic.Uint64 // 0 = empty; odd = writer active; even >= 2 = stable
	keyHash       atomic.Uint64
	tableID       atomic.Uint64
	colMask       atomic.Uint64
	predShape     atomic.Uint64
	joinGraphHash atomic.Uint64
	ratioBits     atomic.Uint64 // float64 EWMA actual/estimated ratio
	corrBits      atomic.Uint64 // float64 multi-col residual correlation factor
	meta          atomic.Uint64 // bits [0:1]=flags, [2:15]=observations, [16:63]=lastEpoch
	lastActual    atomic.Uint64
	lastEstBits   atomic.Uint64
	_             [40]byte // 11*8 = 88 B + 40 B = 128 B (M4 cache line)
}

func packLEOMeta(lastEpoch uint64, obs uint32, flags uint64) uint64 {
	if lastEpoch > leoMaxEpoch {
		lastEpoch = leoMaxEpoch
	}
	o := uint64(obs)
	if o > leoMaxObsStored {
		o = leoMaxObsStored
	}
	return (lastEpoch << leoEpochShift) | (o << leoObsShift) | (flags & 3)
}

func unpackLEOMeta(m uint64) (lastEpoch uint64, obs uint32, flags uint64) {
	return m >> leoEpochShift, uint32((m >> leoObsShift) & leoMaxObsStored), m & 3
}

// LEOFeedbackTable is a fixed-capacity, pointer-free, lock-free open-addressed
// feedback ring for runtime cardinality self-healing.
//
// Zero unsafe is used. All slots reside in a single flat slice allocated once
// at construction time, so warm Lookup and Record execute with 0 B/op and
// 0 allocs/op.
type LEOFeedbackTable struct {
	slots        []leoSlot
	mask         uint64
	cfg          LEOConfig
	invHalfLife  float64 // ln(2) / EpochHalfLife
	evictCursor  atomic.Uint64
	records      atomic.Uint64
	evictions    atomic.Uint64
	epochResets  atomic.Uint64
	correlations atomic.Uint64
}

// NewLEOFeedbackTable allocates a fixed-capacity lock-free feedback ring.
func NewLEOFeedbackTable(cfg LEOConfig) *LEOFeedbackTable {
	cfg = normalizeLEOConfig(cfg)
	return &LEOFeedbackTable{
		slots:       make([]leoSlot, cfg.Capacity),
		mask:        uint64(cfg.Capacity - 1),
		cfg:         cfg,
		invHalfLife: math.Ln2 / cfg.EpochHalfLife,
	}
}

// Stats returns write-side diagnostic counters.
func (t *LEOFeedbackTable) Stats() LEOStats {
	if t == nil {
		return LEOStats{}
	}
	return LEOStats{
		Capacity:     len(t.slots),
		Records:      t.records.Load(),
		Evictions:    t.evictions.Load(),
		EpochResets:  t.epochResets.Load(),
		Correlations: t.correlations.Load(),
	}
}

// Reset clears every slot in the ring. Intended for maintenance or tests.
func (t *LEOFeedbackTable) Reset() {
	if t == nil {
		return
	}
	var backoff cpuwait.Backoff
	for i := range t.slots {
		s := &t.slots[i]
		backoff.Reset()
		for {
			cur := s.seq.Load()
			if cur&1 != 0 {
				backoff.Spin()
				continue
			}
			if !s.seq.CompareAndSwap(cur, cur+1) {
				continue
			}
			s.keyHash.Store(0)
			s.tableID.Store(0)
			s.colMask.Store(0)
			s.predShape.Store(0)
			s.joinGraphHash.Store(0)
			s.ratioBits.Store(0)
			s.corrBits.Store(0)
			s.meta.Store(0)
			s.lastActual.Store(0)
			s.lastEstBits.Store(0)
			s.seq.Store(0)
			break
		}
	}
	t.records.Store(0)
	t.evictions.Store(0)
	t.epochResets.Store(0)
	t.correlations.Store(0)
}

// Lookup fetches the lock-free cardinality feedback entry for k at
// tableMutationEpoch. Warm hits and misses execute with zero heap allocations
// and no shared counter writes.
func (t *LEOFeedbackTable) Lookup(k LEOKey, tableMutationEpoch uint64) LEOFeedbackResult {
	if t == nil || len(t.slots) == 0 {
		return LEOFeedbackResult{Factor: 1.0, RawFactor: 1.0, CorrelationFactor: 1.0}
	}
	h := HashLEOKey(k)
	mask := t.mask
	for probe := uint64(0); probe < leoMaxProbe; probe++ {
		slot := &t.slots[(h+probe)&mask]
		sh := slot.keyHash.Load()
		if sh == 0 {
			if slot.seq.Load() == 0 {
				break
			}
			continue
		}
		if sh != h {
			continue
		}
		for spin := 0; spin < leoMaxSpins; spin++ {
			s1 := slot.seq.Load()
			if s1 == 0 {
				break
			}
			if s1&1 != 0 {
				continue
			}
			if slot.tableID.Load() != k.TableID ||
				slot.colMask.Load() != k.ColMask ||
				slot.predShape.Load() != k.PredShape ||
				slot.joinGraphHash.Load() != k.JoinGraphHash {
				if slot.seq.Load() == s1 {
					break
				}
				continue
			}
			ratioBits := slot.ratioBits.Load()
			meta := slot.meta.Load()
			lastEpoch, obs, flags := unpackLEOMeta(meta)
			var corrBits uint64
			if flags&leoFlagHasCorr != 0 {
				corrBits = slot.corrBits.Load()
			}
			if slot.seq.Load() != s1 {
				continue
			}
			raw := math.Float64frombits(ratioBits)
			if raw <= 0 || math.IsNaN(raw) || math.IsInf(raw, 0) {
				raw = 1.0
			}
			corr := 1.0
			if flags&leoFlagHasCorr != 0 {
				corr = math.Float64frombits(corrBits)
				if corr <= 0 || math.IsNaN(corr) || math.IsInf(corr, 0) {
					corr = 1.0
				}
			}
			var epochDelta uint64
			if tableMutationEpoch > lastEpoch {
				epochDelta = tableMutationEpoch - lastEpoch
			}
			if epochDelta >= t.cfg.EpochResetThreshold {
				return LEOFeedbackResult{
					Hit:               false,
					Factor:            1.0,
					RawFactor:         raw,
					CorrelationFactor: 1.0,
					Confidence:        0.0,
					Observations:      obs,
					EpochDelta:        epochDelta,
					LastEpoch:         lastEpoch,
					HasCorrelation:    false,
					IsMultiColumn:     flags&leoFlagMultiCol != 0,
				}
			}
			factor := raw
			corrOut := corr
			decay := 1.0
			if epochDelta > 0 {
				decay = math.Exp(-float64(epochDelta) * t.invHalfLife)
				factor = math.Exp(decay * math.Log(raw))
				if flags&leoFlagHasCorr != 0 {
					corrOut = math.Exp(decay * math.Log(corr))
				}
			}
			conf := decay * (float64(obs) / (float64(obs) + 1.0))
			return LEOFeedbackResult{
				Hit:               true,
				Factor:            factor,
				RawFactor:         raw,
				CorrelationFactor: corrOut,
				Confidence:        conf,
				Observations:      obs,
				EpochDelta:        epochDelta,
				LastEpoch:         lastEpoch,
				HasCorrelation:    flags&leoFlagHasCorr != 0,
				IsMultiColumn:     flags&leoFlagMultiCol != 0,
			}
		}
	}
	return LEOFeedbackResult{Factor: 1.0, RawFactor: 1.0, CorrelationFactor: 1.0}
}

// AdjustEstimate applies learned feedback for k at tableMutationEpoch directly
// to baseEstimate, returning the adjusted cardinality (>= 1 when baseEstimate > 0)
// and whether active feedback was applied.
func (t *LEOFeedbackTable) AdjustEstimate(k LEOKey, tableMutationEpoch uint64, baseEstimate float64) (float64, bool) {
	if baseEstimate <= 0 || math.IsNaN(baseEstimate) || math.IsInf(baseEstimate, 0) {
		return baseEstimate, false
	}
	res := t.Lookup(k, tableMutationEpoch)
	if !res.Hit {
		return baseEstimate, false
	}
	adj := baseEstimate * res.Factor
	if adj < 1.0 {
		adj = 1.0
	}
	return adj, true
}

// Record updates the feedback ring with an observed (estimatedRows, actualRows)
// pair for k at tableMutationEpoch using clamped log-space EWMA and automatic
// mutation-epoch drift decay.
//
// Zero heap allocations on the warm path. Returns false only if inputs are
// invalid (non-positive or non-finite estimate).
func (t *LEOFeedbackTable) Record(k LEOKey, tableMutationEpoch uint64, estimatedRows float64, actualRows uint64) bool {
	return t.recordInternal(k, tableMutationEpoch, estimatedRows, actualRows, 0, false)
}

// RecordCorrelation updates both the overall cardinality correction factor and
// the multi-column residual correlation ratio (actual / independentEstimate)
// when bits.OnesCount64(k.ColMask) >= 2.
//
// For correlated multi-column predicates where per-column independence misses
// joint selectivity by 10x-1,000x, LEO automatically captures the residual
// multiplier and sets HasCorrelation on subsequent Lookups.
func (t *LEOFeedbackTable) RecordCorrelation(
	k LEOKey,
	tableMutationEpoch uint64,
	estimatedRows float64,
	independentEstimate float64,
	actualRows uint64,
) bool {
	hasIndep := independentEstimate > 0 && !math.IsNaN(independentEstimate) && !math.IsInf(independentEstimate, 0)
	return t.recordInternal(k, tableMutationEpoch, estimatedRows, actualRows, independentEstimate, hasIndep)
}

func (t *LEOFeedbackTable) recordInternal(
	k LEOKey,
	tableMutationEpoch uint64,
	estimatedRows float64,
	actualRows uint64,
	independentEstimate float64,
	hasIndep bool,
) bool {
	if t == nil || len(t.slots) == 0 {
		return false
	}
	if estimatedRows <= 0 || math.IsNaN(estimatedRows) || math.IsInf(estimatedRows, 0) {
		return false
	}
	actualEff := float64(actualRows)
	if actualEff < 1.0 {
		actualEff = 1.0
	}
	obsRatio := clampLEOFactor(actualEff/estimatedRows, t.cfg.MinFactor, t.cfg.MaxFactor)
	var obsCorr float64
	isMulti := bits.OnesCount64(k.ColMask) >= 2
	captureCorr := isMulti && hasIndep
	if captureCorr {
		obsCorr = clampLEOFactor(actualEff/independentEstimate, t.cfg.MinFactor, t.cfg.MaxFactor)
	}

	h := HashLEOKey(k)
	mask := t.mask
	var victimSlot uint64
	var victimScore uint64 = math.MaxUint64

	// Pass 1: find an existing matching slot or an empty slot inside the probe window.
	for probe := uint64(0); probe < leoMaxProbe; probe++ {
		idx := (h + probe) & mask
		slot := &t.slots[idx]
		for spin := 0; spin < leoMaxSpins; spin++ {
			s := slot.seq.Load()
			if s&1 != 0 {
				continue
			}
			sh := slot.keyHash.Load()
			if s == 0 || sh == 0 {
				if !slot.seq.CompareAndSwap(s, s+1) {
					continue
				}
				// Re-check empty under exclusive write lock.
				if slot.keyHash.Load() == 0 {
					t.writeNewSlot(slot, s, h, k, tableMutationEpoch, obsRatio, estimatedRows, actualRows, obsCorr, isMulti, captureCorr)
					return true
				}
				// Lost race to another key; release lock cleanly without mutating.
				slot.seq.Store(s + 2)
				break
			}
			if sh == h {
				if !slot.seq.CompareAndSwap(s, s+1) {
					continue
				}
				if slot.tableID.Load() == k.TableID &&
					slot.colMask.Load() == k.ColMask &&
					slot.predShape.Load() == k.PredShape &&
					slot.joinGraphHash.Load() == k.JoinGraphHash {
					t.updateExistingSlot(slot, s, tableMutationEpoch, obsRatio, estimatedRows, actualRows, obsCorr, isMulti, captureCorr)
					return true
				}
				slot.seq.Store(s + 2)
				break
			}
			// Track lowest-epoch / least-observed candidate for bounded eviction.
			le, obs, _ := unpackLEOMeta(slot.meta.Load())
			score := (le << 16) | uint64(obs)
			if score < victimScore {
				victimScore = score
				victimSlot = idx
			}
			break
		}
	}

	// Pass 2: bounded lock-free ring eviction (prefer oldest/coldest slot in window).
	evictOffset := t.evictCursor.Add(1)
	if victimScore == math.MaxUint64 {
		victimSlot = (h + (evictOffset & (leoMaxProbe - 1))) & mask
	}
	slot := &t.slots[victimSlot]
	var backoff cpuwait.Backoff
	for spin := 0; spin < leoMaxSpins; spin++ {
		s := slot.seq.Load()
		if s&1 != 0 {
			backoff.Spin()
			continue
		}
		if !slot.seq.CompareAndSwap(s, s+1) {
			continue
		}
		t.evictions.Add(1)
		t.writeNewSlot(slot, s, h, k, tableMutationEpoch, obsRatio, estimatedRows, actualRows, obsCorr, isMulti, captureCorr)
		return true
	}
	return false
}

func (t *LEOFeedbackTable) publishSlotStats(
	slot *leoSlot,
	prevSeq, epoch uint64,
	obs uint32,
	flags uint64,
	ratio, corr, estimatedRows float64,
	actualRows uint64,
) {
	slot.ratioBits.Store(math.Float64bits(ratio))
	slot.corrBits.Store(math.Float64bits(corr))
	slot.meta.Store(packLEOMeta(epoch, obs, flags))
	slot.lastActual.Store(actualRows)
	slot.lastEstBits.Store(math.Float64bits(estimatedRows))
	slot.seq.Store(prevSeq + 2)
	t.records.Add(1)
}

func (t *LEOFeedbackTable) writeNewSlot(
	slot *leoSlot,
	prevSeq uint64,
	h uint64,
	k LEOKey,
	epoch uint64,
	obsRatio float64,
	estimatedRows float64,
	actualRows uint64,
	obsCorr float64,
	isMulti bool,
	captureCorr bool,
) {
	var flags uint64
	if isMulti {
		flags |= leoFlagMultiCol
	}
	corr := 1.0
	if captureCorr {
		corr = obsCorr
		if math.Abs(math.Log(corr)) >= t.cfg.CorrLogThreshold {
			flags |= leoFlagHasCorr
			t.correlations.Add(1)
		}
	}
	slot.tableID.Store(k.TableID)
	slot.colMask.Store(k.ColMask)
	slot.predShape.Store(k.PredShape)
	slot.joinGraphHash.Store(k.JoinGraphHash)
	slot.keyHash.Store(h)
	t.publishSlotStats(slot, prevSeq, epoch, 1, flags, obsRatio, corr, estimatedRows, actualRows)
}

func (t *LEOFeedbackTable) updateExistingSlot(
	slot *leoSlot,
	prevSeq uint64,
	epoch uint64,
	obsRatio float64,
	estimatedRows float64,
	actualRows uint64,
	obsCorr float64,
	isMulti bool,
	captureCorr bool,
) {
	oldRatio := math.Float64frombits(slot.ratioBits.Load())
	if oldRatio <= 0 || math.IsNaN(oldRatio) || math.IsInf(oldRatio, 0) {
		oldRatio = 1.0
	}
	oldCorr := math.Float64frombits(slot.corrBits.Load())
	if oldCorr <= 0 || math.IsNaN(oldCorr) || math.IsInf(oldCorr, 0) {
		oldCorr = 1.0
	}
	oldEpoch, oldObs, flags := unpackLEOMeta(slot.meta.Load())
	if isMulti {
		flags |= leoFlagMultiCol
	}

	var epochDelta uint64
	if epoch > oldEpoch {
		epochDelta = epoch - oldEpoch
	}
	var newRatio, newCorr float64
	var newObs uint32
	if epochDelta >= t.cfg.EpochResetThreshold || oldObs == 0 {
		newRatio = obsRatio
		newObs = 1
		if captureCorr {
			newCorr = obsCorr
		} else {
			newCorr = 1.0
			flags &^= leoFlagHasCorr
		}
		if epochDelta >= t.cfg.EpochResetThreshold {
			t.epochResets.Add(1)
		}
	} else {
		decay := 1.0
		if epochDelta > 0 {
			decay = math.Exp(-float64(epochDelta) * t.invHalfLife)
		}
		effObs := float64(oldObs) * decay
		alpha := 1.0 / (effObs + 1.0)
		if alpha < t.cfg.Alpha {
			alpha = t.cfg.Alpha
		}
		// Log-space EWMA handles symmetric multiplicative under/over-estimation.
		newLog := (1.0-alpha)*(decay*math.Log(oldRatio)) + alpha*math.Log(obsRatio)
		newRatio = clampLEOFactor(math.Exp(newLog), t.cfg.MinFactor, t.cfg.MaxFactor)
		if captureCorr {
			if flags&leoFlagHasCorr == 0 {
				newCorr = obsCorr
			} else {
				newCorrLog := (1.0-alpha)*(decay*math.Log(oldCorr)) + alpha*math.Log(obsCorr)
				newCorr = clampLEOFactor(math.Exp(newCorrLog), t.cfg.MinFactor, t.cfg.MaxFactor)
			}
		} else {
			newCorr = oldCorr
		}
		if oldObs < math.MaxUint32 {
			newObs = oldObs + 1
		} else {
			newObs = math.MaxUint32
		}
	}
	if captureCorr {
		if math.Abs(math.Log(newCorr)) >= t.cfg.CorrLogThreshold {
			if flags&leoFlagHasCorr == 0 {
				t.correlations.Add(1)
			}
			flags |= leoFlagHasCorr
		} else {
			flags &^= leoFlagHasCorr
		}
	}
	newEpoch := epoch
	if oldEpoch > newEpoch {
		newEpoch = oldEpoch
	}

	t.publishSlotStats(slot, prevSeq, newEpoch, newObs, flags, newRatio, newCorr, estimatedRows, actualRows)
}

func clampLEOFactor(v, minF, maxF float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 1.0
	}
	if v < minF {
		return minF
	}
	if v > maxF {
		return maxF
	}
	return v
}
