package planner

import (
	"math"
	"math/bits"
	"runtime"
	"sync/atomic"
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

type leoBackoff uint32

func (b *leoBackoff) reset() { *b = 0 }

func (b *leoBackoff) spin() {
	if *b < 6 {
		n := uint32(1) << *b
		*b++
		for range n {
		}
		return
	}
	runtime.Gosched()
}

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

// MixLEO64 applies a SplitMix64 finalizer for order-independent LEO fingerprints.
func MixLEO64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// BuildLEOJoinGraphHash computes an order-independent canonical hash of a join
// graph's tables and join edges with zero heap allocations.
func BuildLEOJoinGraphHash(tableIDs, edgeHashes []uint64) uint64 {
	var tSum, tXor, eSum, eXor uint64
	for _, id := range tableIDs {
		m := MixLEO64(id ^ 0x517cc1b727220a95)
		tSum += m
		tXor ^= m
	}
	for _, eh := range edgeHashes {
		m := MixLEO64(eh ^ 0x2545f4914f6cdd1d)
		eSum += m
		eXor ^= m
	}
	return MixLEO64(
		(tSum ^ (tXor * 0xbf58476d1ce4e5b9)) ^
			(eSum*0x94d049bb133111eb ^ eXor) ^
			(uint64(len(tableIDs)) << 16) ^
			uint64(len(edgeHashes)),
	)
}

// LEOConfig configures EWMA responsiveness, safe factor clamping, mutation-epoch
// drift decay, and multi-column correlation capture.
type LEOConfig struct {
	Capacity            int
	Alpha               float64
	MinFactor           float64
	MaxFactor           float64
	EpochHalfLife       float64
	EpochResetThreshold uint64
	CorrLogThreshold    float64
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
	cfg.Capacity = 1 << bits.Len(uint(cfg.Capacity-1))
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

// LEOFeedbackResult is the value-typed result of a lock-free Lookup.
type LEOFeedbackResult struct {
	Hit               bool
	Factor            float64
	RawFactor         float64
	CorrelationFactor float64
	Confidence        float64
	Observations      uint32
	EpochDelta        uint64
	LastEpoch         uint64
	HasCorrelation    bool
	IsMultiColumn     bool
}

// LEOStats reports coarse write-side diagnostics for a LEOFeedbackTable.
type LEOStats struct {
	Capacity     int
	Records      uint64
	Evictions    uint64
	EpochResets  uint64
	Correlations uint64
}

type leoSlot struct {
	seq           atomic.Uint64
	keyHash       atomic.Uint64
	tableID       atomic.Uint64
	colMask       atomic.Uint64
	predShape     atomic.Uint64
	joinGraphHash atomic.Uint64
	ratioBits     atomic.Uint64
	corrBits      atomic.Uint64
	meta          atomic.Uint64
	lastActual    atomic.Uint64
	lastEstBits   atomic.Uint64
	_             [40]byte // pad to 128 B cache line
}

func packLEOMeta(lastEpoch uint64, obs uint32, flags uint64) uint64 {
	if lastEpoch > leoMaxEpoch {
		lastEpoch = leoMaxEpoch
	}
	o := min(uint64(obs), leoMaxObsStored)
	return (lastEpoch << leoEpochShift) | (o << leoObsShift) | (flags & 3)
}

func unpackLEOMeta(m uint64) (lastEpoch uint64, obs uint32, flags uint64) {
	return m >> leoEpochShift, uint32((m >> leoObsShift) & leoMaxObsStored), m & 3
}

// LEOFeedbackTable is a fixed-capacity, pointer-free, lock-free open-addressed
// feedback ring for runtime cardinality self-healing.
type LEOFeedbackTable struct {
	slots        []leoSlot
	mask         uint64
	cfg          LEOConfig
	invHalfLife  float64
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

// Reset clears every slot in the ring.
func (t *LEOFeedbackTable) Reset() {
	if t == nil {
		return
	}
	var backoff leoBackoff
	for i := range t.slots {
		s := &t.slots[i]
		backoff.reset()
		for {
			cur := s.seq.Load()
			if cur&1 != 0 {
				backoff.spin()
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

func positiveOrOne(bitsVal uint64) float64 {
	v := math.Float64frombits(bitsVal)
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 1.0
	}
	return v
}

// Lookup fetches the lock-free cardinality feedback entry for k at
// tableMutationEpoch with zero allocations and no shared counter writes.
func (t *LEOFeedbackTable) Lookup(k LEOKey, tableMutationEpoch uint64) LEOFeedbackResult {
	neutral := LEOFeedbackResult{Factor: 1.0, RawFactor: 1.0, CorrelationFactor: 1.0}
	if t == nil || len(t.slots) == 0 {
		return neutral
	}
	h := HashLEOKey(k)
	for probe := range uint64(leoMaxProbe) {
		slot := &t.slots[(h+probe)&t.mask]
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
		for range leoMaxSpins {
			s1 := slot.seq.Load()
			if s1 == 0 {
				break
			}
			if s1&1 != 0 {
				continue
			}
			if slot.tableID.Load() != k.TableID || slot.colMask.Load() != k.ColMask ||
				slot.predShape.Load() != k.PredShape || slot.joinGraphHash.Load() != k.JoinGraphHash {
				if slot.seq.Load() == s1 {
					break
				}
				continue
			}
			ratioBits := slot.ratioBits.Load()
			lastEpoch, obs, flags := unpackLEOMeta(slot.meta.Load())
			var corrBits uint64
			hasCorr := flags&leoFlagHasCorr != 0
			if hasCorr {
				corrBits = slot.corrBits.Load()
			}
			if slot.seq.Load() != s1 {
				continue
			}
			raw := positiveOrOne(ratioBits)
			corr := 1.0
			if hasCorr {
				corr = positiveOrOne(corrBits)
			}
			var epochDelta uint64
			if tableMutationEpoch > lastEpoch {
				epochDelta = tableMutationEpoch - lastEpoch
			}
			if epochDelta >= t.cfg.EpochResetThreshold {
				return LEOFeedbackResult{
					Factor: 1.0, RawFactor: raw, CorrelationFactor: 1.0,
					Observations: obs, EpochDelta: epochDelta, LastEpoch: lastEpoch,
					IsMultiColumn: flags&leoFlagMultiCol != 0,
				}
			}
			factor, corrOut, decay := raw, corr, 1.0
			if epochDelta > 0 {
				decay = math.Exp(-float64(epochDelta) * t.invHalfLife)
				factor = math.Exp(decay * math.Log(raw))
				if hasCorr {
					corrOut = math.Exp(decay * math.Log(corr))
				}
			}
			return LEOFeedbackResult{
				Hit:               true,
				Factor:            factor,
				RawFactor:         raw,
				CorrelationFactor: corrOut,
				Confidence:        decay * (float64(obs) / (float64(obs) + 1.0)),
				Observations:      obs,
				EpochDelta:        epochDelta,
				LastEpoch:         lastEpoch,
				HasCorrelation:    hasCorr,
				IsMultiColumn:     flags&leoFlagMultiCol != 0,
			}
		}
	}
	return neutral
}

// AdjustEstimate applies learned feedback for k at tableMutationEpoch directly
// to baseEstimate.
func (t *LEOFeedbackTable) AdjustEstimate(k LEOKey, tableMutationEpoch uint64, baseEstimate float64) (float64, bool) {
	if baseEstimate <= 0 || math.IsNaN(baseEstimate) || math.IsInf(baseEstimate, 0) {
		return baseEstimate, false
	}
	res := t.Lookup(k, tableMutationEpoch)
	if !res.Hit {
		return baseEstimate, false
	}
	return max(1.0, baseEstimate*res.Factor), true
}

// Record updates the feedback ring with an observed (estimatedRows, actualRows) pair.
func (t *LEOFeedbackTable) Record(k LEOKey, tableMutationEpoch uint64, estimatedRows float64, actualRows uint64) bool {
	return t.recordInternal(k, tableMutationEpoch, estimatedRows, actualRows, 0, false)
}

// RecordJoinFeedback records observed join output cardinality for a DPsub
// partition (mask = sub | comp).
func (t *LEOFeedbackTable) RecordJoinFeedback(
	mask, sub, comp uint16,
	joinGraphKey, epoch uint64,
	estimatedRows float64,
	actualRows uint64,
) bool {
	if t == nil {
		return false
	}
	return t.Record(MakeLEOKey(uint64(mask), uint64(sub), uint64(comp), joinGraphKey), epoch, estimatedRows, actualRows)
}

// RecordCorrelation updates both the overall cardinality correction factor and
// the multi-column residual correlation ratio when bits.OnesCount64(k.ColMask) >= 2.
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
	if t == nil || len(t.slots) == 0 || estimatedRows <= 0 || math.IsNaN(estimatedRows) || math.IsInf(estimatedRows, 0) {
		return false
	}
	actualEff := max(1.0, float64(actualRows))
	obsRatio := clampLEOFactor(actualEff/estimatedRows, t.cfg.MinFactor, t.cfg.MaxFactor)
	isMulti := bits.OnesCount64(k.ColMask) >= 2
	captureCorr := isMulti && hasIndep
	var obsCorr float64
	if captureCorr {
		obsCorr = clampLEOFactor(actualEff/independentEstimate, t.cfg.MinFactor, t.cfg.MaxFactor)
	}

	h := HashLEOKey(k)
	var victimSlot uint64
	victimScore := uint64(math.MaxUint64)
	for probe := range uint64(leoMaxProbe) {
		idx := (h + probe) & t.mask
		slot := &t.slots[idx]
		for range leoMaxSpins {
			s := slot.seq.Load()
			if s&1 != 0 {
				continue
			}
			sh := slot.keyHash.Load()
			if s == 0 || sh == 0 {
				if !slot.seq.CompareAndSwap(s, s+1) {
					continue
				}
				if slot.keyHash.Load() == 0 {
					t.writeNewSlot(slot, s, h, k, tableMutationEpoch, obsRatio, estimatedRows, actualRows, obsCorr, isMulti, captureCorr)
					return true
				}
				slot.seq.Store(s + 2)
				break
			}
			if sh == h {
				if !slot.seq.CompareAndSwap(s, s+1) {
					continue
				}
				if slot.tableID.Load() == k.TableID && slot.colMask.Load() == k.ColMask &&
					slot.predShape.Load() == k.PredShape && slot.joinGraphHash.Load() == k.JoinGraphHash {
					t.updateExistingSlot(slot, s, tableMutationEpoch, obsRatio, estimatedRows, actualRows, obsCorr, isMulti, captureCorr)
					return true
				}
				slot.seq.Store(s + 2)
				break
			}
			le, obs, _ := unpackLEOMeta(slot.meta.Load())
			if score := (le << 16) | uint64(obs); score < victimScore {
				victimScore, victimSlot = score, idx
			}
			break
		}
	}

	evictOffset := t.evictCursor.Add(1)
	if victimScore == math.MaxUint64 {
		victimSlot = (h + (evictOffset & (leoMaxProbe - 1))) & t.mask
	}
	slot := &t.slots[victimSlot]
	var backoff leoBackoff
	for range leoMaxSpins {
		s := slot.seq.Load()
		if s&1 != 0 {
			backoff.spin()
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
	slot *leoSlot, prevSeq, epoch uint64, obs uint32, flags uint64,
	ratio, corr, estimatedRows float64, actualRows uint64,
) {
	slot.ratioBits.Store(math.Float64bits(ratio))
	slot.corrBits.Store(math.Float64bits(corr))
	slot.meta.Store(packLEOMeta(epoch, obs, flags))
	slot.lastActual.Store(actualRows)
	slot.lastEstBits.Store(math.Float64bits(estimatedRows))
	slot.seq.Store(prevSeq + 2)
	t.records.Add(1)
}

func (t *LEOFeedbackTable) applyCorrFlag(flags uint64, corr float64) uint64 {
	if math.Abs(math.Log(corr)) >= t.cfg.CorrLogThreshold {
		if flags&leoFlagHasCorr == 0 {
			t.correlations.Add(1)
		}
		return flags | leoFlagHasCorr
	}
	return flags &^ leoFlagHasCorr
}

func (t *LEOFeedbackTable) writeNewSlot(
	slot *leoSlot, prevSeq, h uint64, k LEOKey, epoch uint64,
	obsRatio, estimatedRows float64, actualRows uint64, obsCorr float64, isMulti, captureCorr bool,
) {
	var flags uint64
	if isMulti {
		flags |= leoFlagMultiCol
	}
	corr := 1.0
	if captureCorr {
		corr = obsCorr
		flags = t.applyCorrFlag(flags, corr)
	}
	slot.tableID.Store(k.TableID)
	slot.colMask.Store(k.ColMask)
	slot.predShape.Store(k.PredShape)
	slot.joinGraphHash.Store(k.JoinGraphHash)
	slot.keyHash.Store(h)
	t.publishSlotStats(slot, prevSeq, epoch, 1, flags, obsRatio, corr, estimatedRows, actualRows)
}

func (t *LEOFeedbackTable) updateExistingSlot(
	slot *leoSlot, prevSeq, epoch uint64, obsRatio, estimatedRows float64,
	actualRows uint64, obsCorr float64, isMulti, captureCorr bool,
) {
	oldRatio := positiveOrOne(slot.ratioBits.Load())
	oldCorr := positiveOrOne(slot.corrBits.Load())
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
		newRatio, newObs = obsRatio, 1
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
		alpha := max(1.0/(float64(oldObs)*decay+1.0), t.cfg.Alpha)
		newRatio = clampLEOFactor(math.Exp((1.0-alpha)*(decay*math.Log(oldRatio))+alpha*math.Log(obsRatio)), t.cfg.MinFactor, t.cfg.MaxFactor)
		if captureCorr {
			if flags&leoFlagHasCorr == 0 {
				newCorr = obsCorr
			} else {
				newCorr = clampLEOFactor(math.Exp((1.0-alpha)*(decay*math.Log(oldCorr))+alpha*math.Log(obsCorr)), t.cfg.MinFactor, t.cfg.MaxFactor)
			}
		} else {
			newCorr = oldCorr
		}
		newObs = min(oldObs, math.MaxUint32-1) + 1
	}
	if captureCorr {
		flags = t.applyCorrFlag(flags, newCorr)
	}
	t.publishSlotStats(slot, prevSeq, max(epoch, oldEpoch), newObs, flags, newRatio, newCorr, estimatedRows, actualRows)
}

func clampLEOFactor(v, minF, maxF float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 1.0
	}
	return max(minF, min(v, maxF))
}
