package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/alp"
	"github.com/thesyncim/vibecodec/bloom"
	"github.com/thesyncim/vibecodec/compactleaf"
)

// LeafPredicateOp aliases compactleaf.LeafPredicateOp.
type LeafPredicateOp = compactleaf.LeafPredicateOp

const (
	LeafPredEqInt          = compactleaf.LeafPredEqInt
	LeafPredRangeInt       = compactleaf.LeafPredRangeInt
	LeafPredEqDecimal      = compactleaf.LeafPredEqDecimal
	LeafPredRangeDecimal   = compactleaf.LeafPredRangeDecimal
	LeafPredEqString       = compactleaf.LeafPredEqString
	LeafPredPrefixString   = compactleaf.LeafPredPrefixString
	LeafPredInStrings      = compactleaf.LeafPredInStrings
	LeafPredEqTimestamp    = compactleaf.LeafPredEqTimestamp
	LeafPredRangeTimestamp = compactleaf.LeafPredRangeTimestamp
	LeafPredEqUUID         = compactleaf.LeafPredEqUUID
	LeafPredEqIPv4         = compactleaf.LeafPredEqIPv4
	LeafPredIsNull         = compactleaf.LeafPredIsNull
	LeafPredIsMissing      = compactleaf.LeafPredIsMissing
	LeafPredIsNotNull      = compactleaf.LeafPredIsNotNull
)

// LeafPredicate describes one scalar filter predicate over a top-level JSON key.
// String operands (Str, Strs) are unquoted UTF-8 bytes.
type LeafPredicate struct {
	Key    []byte
	Op     LeafPredicateOp
	IntLo  int64
	IntHi  int64
	LoIncl bool
	HiIncl bool
	DecLo  ALPDecimal
	DecHi  ALPDecimal
	Str    []byte
	Strs   [][]byte
	TSLo   int64
	TSHi   int64
	UUID   [16]byte
	IPv4   [4]byte
	Negate bool
}

// LeafQuery describes a filter + late-materialization projection over one
// CompactPrimaryStripeView.
type LeafQuery struct {
	Preds   []LeafPredicate
	OrPreds []LeafPredicate
	Project [][]byte
	Limit   int
}

// LateMatScratch holds reusable caller-owned buffers so ExecuteLateMat performs
// zero heap allocations when warm.
type LateMatScratch struct {
	inner             compactleaf.LateMatScratch
	predBuf           [32]compactleaf.LeafPredicate
	orBuf             [32]compactleaf.LeafPredicate
	SkippedByTemplate bool
	ShortCircuited    bool
}

// LeafAggOp aliases compactleaf.LeafAggOp.
type LeafAggOp = compactleaf.LeafAggOp

const (
	LeafAggCountStar  = compactleaf.LeafAggCountStar
	LeafAggCount      = compactleaf.LeafAggCount
	LeafAggSumInt     = compactleaf.LeafAggSumInt
	LeafAggMinInt     = compactleaf.LeafAggMinInt
	LeafAggMaxInt     = compactleaf.LeafAggMaxInt
	LeafAggSumDecimal = compactleaf.LeafAggSumDecimal
	LeafAggMinDecimal = compactleaf.LeafAggMinDecimal
	LeafAggMaxDecimal = compactleaf.LeafAggMaxDecimal
)

// LeafAggSpec aliases compactleaf.LeafAggSpec.
type LeafAggSpec = compactleaf.LeafAggSpec

// LeafAggAcc aliases compactleaf.LeafAggAcc.
type LeafAggAcc = compactleaf.LeafAggAcc

const (
	// MaxLateMatGroupCardinality bounds the flat hash-free per-leaf array.
	MaxLateMatGroupCardinality = 4096
	// MaxLateMatGroupAggs bounds inline pointer-free accumulators per group.
	MaxLateMatGroupAggs = 8
	// DenseDomainFilterMax bounds the zero-hash O(1) direct-array perfect-hash
	// bitset domain (65,536 keys = 1,024 uint64 words = 8 KiB L1-resident).
	DenseDomainFilterMax = bloom.DenseDomainFilterMax
)

// LeafGroupKey aliases compactleaf.LeafGroupKey.
type LeafGroupKey = compactleaf.LeafGroupKey

// LeafGroupRow aliases compactleaf.LeafGroupRow.
type LeafGroupRow = compactleaf.LeafGroupRow

// SplitBlockBloom64Block aliases bloom.SplitBlockBloom64Block.
type SplitBlockBloom64Block = bloom.SplitBlockBloom64Block

// SplitBlockBloom64 aliases bloom.SplitBlockBloom64.
type SplitBlockBloom64 = bloom.SplitBlockBloom64

// DenseDomainFilter aliases bloom.DenseDomainFilter.
type DenseDomainFilter = bloom.DenseDomainFilter

// JoinKeyFilter aliases bloom.JoinKeyFilter.
type JoinKeyFilter = bloom.JoinKeyFilter

// SplitBlockHashUint64 returns a well-mixed deterministic 64-bit hash for x.
func SplitBlockHashUint64(x uint64) uint64 { return bloom.SplitBlockHashUint64(x) }

// SplitBlockHashBytes returns a fast deterministic 64-bit hash for b.
func SplitBlockHashBytes(b []byte) uint64 { return bloom.SplitBlockHashBytes(b) }

// GroupByScratch holds reusable caller-owned, pointer-free flat arrays backed by
// github.com/thesyncim/vibecodec/compactleaf.
type GroupByScratch struct {
	inner   compactleaf.GroupByScratch
	Groups  []LeafGroupRow
	LateMat LateMatScratch
}

// Reset clears accumulated groups for a new query while retaining slice capacity.
func (g *GroupByScratch) Reset(aggCount int) {
	if g == nil {
		return
	}
	g.inner.Reset(aggCount)
	g.Groups = g.inner.Groups
	g.LateMat.SkippedByTemplate = false
	g.LateMat.ShortCircuited = false
}

// Close releases pooled/tracked backing storage held by g.
func (g *GroupByScratch) Close() error {
	if g == nil {
		return nil
	}
	err := g.inner.Close()
	g.Groups = nil
	return err
}

// Finalize populates KeyRaw slices backed by the internal key buffer and returns Groups.
func (g *GroupByScratch) Finalize() []LeafGroupRow {
	if g == nil {
		return nil
	}
	g.Groups = g.inner.Finalize()
	return g.Groups
}

func (v *CompactPrimaryStripeView) toCompactLeafView() compactleaf.StripeView {
	out := compactleaf.StripeView{
		Payload:      v.payload,
		Rows:         v.rows,
		ShapeCount:   v.shapeCount,
		ShapeWidth:   v.shapeWidth,
		ShapeCodes:   v.shapeCodes,
		RankTable:    v.rankTable,
		ShapeDir:     v.shapeDir,
		ShapeData:    v.shapeData,
		Overflow:     v.overflow,
		HasUnion:     v.hasUnion,
		HasTableDict: v.hasTableDict,
	}
	if v.dict != nil {
		out.Dict = &v.dict.inner
	}
	return out
}

func convertLeafPreds(dst *[32]compactleaf.LeafPredicate, src []LeafPredicate) ([]compactleaf.LeafPredicate, bool) {
	if len(src) == 0 {
		return nil, true
	}
	if len(src) > len(dst) {
		return nil, false
	}
	out := dst[:len(src)]
	for i := range src {
		p := &src[i]
		out[i] = compactleaf.LeafPredicate{
			Key:    p.Key,
			Op:     p.Op,
			IntLo:  p.IntLo,
			IntHi:  p.IntHi,
			LoIncl: p.LoIncl,
			HiIncl: p.HiIncl,
			DecLo:  alp.ALPDecimal{Mant: p.DecLo.Mant, Scale: p.DecLo.Scale},
			DecHi:  alp.ALPDecimal{Mant: p.DecHi.Mant, Scale: p.DecHi.Scale},
			Str:    p.Str,
			Strs:   p.Strs,
			TSLo:   p.TSLo,
			TSHi:   p.TSHi,
			UUID:   p.UUID,
			IPv4:   p.IPv4,
			Negate: p.Negate,
		}
	}
	return out, true
}

func convertLeafQuery(q *LeafQuery, sc *LateMatScratch) (compactleaf.LeafQuery, bool) {
	if q == nil {
		return compactleaf.LeafQuery{}, true
	}
	preds, ok := convertLeafPreds(&sc.predBuf, q.Preds)
	if !ok {
		return compactleaf.LeafQuery{}, false
	}
	orPreds, ok := convertLeafPreds(&sc.orBuf, q.OrPreds)
	if !ok {
		return compactleaf.LeafQuery{}, false
	}
	return compactleaf.LeafQuery{
		Preds:   preds,
		OrPreds: orPreds,
		Project: q.Project,
		Limit:   q.Limit,
	}, true
}

// WithTableDict returns a shallow copy of v bound to dict so callers holding an
// external TableDict can drive ExecuteLateMat and ExecuteLateMatAgg over
// VTD1/VFD1/VFC1 stripes.
func (v *CompactPrimaryStripeView) WithTableDict(dict *TableDict) CompactPrimaryStripeView {
	if v == nil {
		return CompactPrimaryStripeView{}
	}
	out := *v
	out.dict = dict
	return out
}

// ExecuteLateMat runs query directly over v in compressed space via compactleaf.
func (v *CompactPrimaryStripeView) ExecuteLateMat(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (matched int, supported bool, err error) {
	if v == nil || query == nil || sc == nil {
		return 0, false, nil
	}
	cq, ok := convertLeafQuery(query, sc)
	if !ok {
		return 0, false, nil
	}
	cv := v.toCompactLeafView()
	matched, supported, err = cv.ExecuteLateMat(&cq, &sc.inner, visit)
	sc.SkippedByTemplate = sc.inner.SkippedByTemplate
	sc.ShortCircuited = sc.inner.ShortCircuited
	return matched, supported, err
}

// ExecuteLateMatAgg evaluates query over v in compressed space and accumulates
// specs into acc via compactleaf.
func (v *CompactPrimaryStripeView) ExecuteLateMatAgg(
	query *LeafQuery,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	sc *LateMatScratch,
) (matched int, supported bool, err error) {
	if v == nil || sc == nil {
		return 0, false, nil
	}
	cq, ok := convertLeafQuery(query, sc)
	if !ok {
		return 0, false, nil
	}
	var cqp *compactleaf.LeafQuery
	if query != nil {
		cqp = &cq
	}
	cv := v.toCompactLeafView()
	matched, supported, err = cv.ExecuteLateMatAgg(cqp, specs, acc, &sc.inner)
	sc.SkippedByTemplate = sc.inner.SkippedByTemplate
	sc.ShortCircuited = sc.inner.ShortCircuited
	return matched, supported, err
}

// ExecuteLateMatGroupBy runs a compressed-domain GROUP BY over v via compactleaf.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupBy(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	return v.ExecuteLateMatGroupByWithJoinFilter(query, group, specs, nil, gs)
}

// ExecuteLateMatGroupByWithJoinFilter runs a compressed-domain GROUP BY with an
// optional pushed-down join key filter over v via compactleaf.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupByWithJoinFilter(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	filter *JoinKeyFilter,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	if v == nil || gs == nil {
		return 0, false, nil
	}
	cq, ok := convertLeafQuery(query, &gs.LateMat)
	if !ok {
		return 0, false, nil
	}
	var cqp *compactleaf.LeafQuery
	if query != nil {
		cqp = &cq
	}
	cv := v.toCompactLeafView()
	matched, supported, err = cv.ExecuteLateMatGroupByWithJoinFilter(cqp, group, specs, filter, &gs.inner)
	gs.Groups = gs.inner.Groups
	gs.LateMat.SkippedByTemplate = gs.inner.LateMat.SkippedByTemplate
	gs.LateMat.ShortCircuited = gs.inner.LateMat.ShortCircuited
	return matched, supported, err
}

func (v *CompactPrimaryStripeView) hasVCC1() bool {
	return v != nil && len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0
}

// loadVCC1RefStreams admits and strictly validates the first
// min(entry.template.holes, vccMaxRefHoles) streams of entry into refs so
// CrossDelta and CrossFD streams can resolve acyclic refHole chains with zero
// heap allocations.
func loadVCC1RefStreams(
	entry compactPrimaryShapeView,
	leafRows int,
	refs *[vccMaxRefHoles]compactStreamView,
	refCount *int,
) bool {
	n := entry.template.holes
	if n > vccMaxRefHoles {
		n = vccMaxRefHoles
	}
	raw := entry.streamRaw
	for h := range n {
		st, admitted := admittedCompactStreamWithDict(raw, entry.dict)
		if !admitted || !st.matchesShapeRows(entry.rows, leafRows) {
			*refCount = 0
			return false
		}
		if st.kind == compactStreamCrossDelta {
			if len(st.data) < vccCrossDeltaHdrBytes {
				*refCount = 0
				return false
			}
			refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
			if refHole >= h || refHole >= vccMaxRefHoles {
				*refCount = 0
				return false
			}
			ref := &refs[refHole]
			if st.data[3]&vccStreamFlagDate != 0 {
				if ref.kind != compactStreamDate {
					*refCount = 0
					return false
				}
			} else if !isVCCIntBaseKind(ref.kind) {
				*refCount = 0
				return false
			}
		} else if st.kind == compactStreamCrossFD {
			if len(st.data) < vccCrossFDHdrBytes || st.dictCount == 0 {
				*refCount = 0
				return false
			}
			refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
			refDictCount := int(binary.LittleEndian.Uint16(st.data[2:]))
			if refHole >= h || refHole >= vccMaxRefHoles {
				*refCount = 0
				return false
			}
			ref := &refs[refHole]
			if ref.kind != compactStreamDictionary || ref.dictCount != refDictCount {
				*refCount = 0
				return false
			}
		}
		refs[h] = st
		raw = raw[st.encoded:]
	}
	*refCount = n
	return true
}

func walkVCC1Chain(refs *[vccMaxRefHoles]compactStreamView, refCount, hole int, depKind uint8, minHdr int, chain *[vccMaxRefHoles]int) (base, depth int, ok bool) {
	if hole < 0 || hole >= refCount || hole >= vccMaxRefHoles {
		return 0, 0, false
	}
	cur := hole
	for {
		st := &refs[cur]
		if st.kind != depKind {
			return cur, depth, true
		}
		if depth >= vccMaxRefHoles || len(st.data) < minHdr {
			return 0, 0, false
		}
		refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
		if refHole >= cur || refHole >= refCount {
			return 0, 0, false
		}
		chain[depth] = cur
		depth++
		cur = refHole
	}
}

func resolveVCC1IntAt(refs *[vccMaxRefHoles]compactStreamView, refCount, hole, row int) (val int64, isDate, ok bool) {
	var chain [vccMaxRefHoles]int
	base, depth, ok := walkVCC1Chain(refs, refCount, hole, compactStreamCrossDelta, vccCrossDeltaHdrBytes, &chain)
	if !ok {
		return 0, false, false
	}
	val, ok = refs[base].vccIntAt(row)
	if !ok {
		return 0, false, false
	}
	isDate = refs[base].kind == compactStreamDate
	for i := depth - 1; i >= 0; i-- {
		if val, isDate, ok = refs[chain[i]].decodeCrossDeltaAt(row, val); !ok {
			return 0, false, false
		}
	}
	return val, isDate, true
}

func resolveVCC1DictIDAt(refs *[vccMaxRefHoles]compactStreamView, refCount, hole, row int) (uint32, bool) {
	var chain [vccMaxRefHoles]int
	base, depth, ok := walkVCC1Chain(refs, refCount, hole, compactStreamCrossFD, vccCrossFDHdrBytes, &chain)
	if !ok {
		return 0, false
	}
	refID, ok := refs[base].vccDictIDAt(row)
	if !ok {
		return 0, false
	}
	for i := depth - 1; i >= 0; i-- {
		bID, bOK := refs[chain[i]].crossFDIDAt(row, refID)
		if !bOK {
			return 0, false
		}
		refID = uint32(bID)
	}
	return refID, true
}

func (st *compactStreamView) decodeCrossDeltaValueAt(refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (val int64, isDate, ok bool) {
	if st.kind != compactStreamCrossDelta || len(st.data) < vccCrossDeltaHdrBytes {
		return 0, false, false
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refVal, _, refOK := resolveVCC1IntAt(refs, refCount, refHole, row)
	if !refOK {
		return 0, false, false
	}
	return st.decodeCrossDeltaAt(row, refVal)
}

func (st *compactStreamView) decodeCrossFDValueIDAt(refs *[vccMaxRefHoles]compactStreamView, refCount, row int) (int, bool) {
	if st.kind != compactStreamCrossFD || len(st.data) < vccCrossFDHdrBytes {
		return 0, false
	}
	refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
	refID, refOK := resolveVCC1DictIDAt(refs, refCount, refHole, row)
	if !refOK {
		return 0, false
	}
	return st.crossFDIDAt(row, refID)
}

func vcc1SeekRow(excData []byte, excCount, stride, targetRow int, curIdx *int) (int, bool) {
	idx := *curIdx
	for idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*stride:])) < targetRow {
		idx++
	}
	*curIdx = idx
	if idx < excCount && int(binary.LittleEndian.Uint16(excData[idx*stride:])) == targetRow {
		return idx * stride, true
	}
	return 0, false
}

func vcc1CrossFDExcSeek(excData []byte, excCount, stride, targetRow int, curIdx *int) (bID int, hit bool) {
	off, ok := vcc1SeekRow(excData, excCount, stride, targetRow, curIdx)
	if !ok {
		return 0, false
	}
	if stride == 3 {
		return int(excData[off+2]), true
	}
	return int(binary.LittleEndian.Uint16(excData[off+2:])), true
}
