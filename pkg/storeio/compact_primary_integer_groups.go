package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibemem/memlife"
)

// IntegerGroupShapeWorkspace is caller-owned per-shape scratch for one
// compact grouped scan. Its fields intentionally remain private; the type is
// exported only so durable Snapshot can retain and reuse the bounded table.
type IntegerGroupShapeWorkspace = compactprimary.IntegerGroupShapeWorkspace

// IntegerGroupScratchBytes reports the retained caller-owned bytes needed for
// shape-local ordinals and compact stream views. It intentionally excludes the
// page-backed byte slices those views point into: the durable cursor owns those
// frames, and clears every view before returning to avoid retaining them.
func IntegerGroupScratchBytes(shapeCount int) int64 {
	return compactprimary.IntegerGroupScratchBytes(shapeCount)
}

// IntegerGroupBatch holds caller-owned 32-row decode buffers for
// VisitResolvedIntegerGroupsBatch so slice arguments passed to the batch
// callback never force per-leaf heap allocations.
type IntegerGroupBatch = compactprimary.IntegerGroupBatch

func (v *CompactPrimaryStripeView) resolveIntegerGroupHoles(
	shape int,
	groupResolver, sumResolver *UnifiedHoleResolver,
	keyScratch []byte,
) (entry compactPrimaryShapeView, groupHole, sumHole int, ok bool) {
	entry, ok = v.shapeEntry(shape)
	if !ok {
		return compactPrimaryShapeView{}, -1, -1, false
	}
	groupHole = resolveProjectionTemplate(groupResolver, entry.template, keyScratch)
	if groupHole < 0 || groupHole >= entry.template.holes {
		return compactPrimaryShapeView{}, -1, -1, false
	}
	sumHole = -1
	if sumResolver != nil {
		sumHole = resolveProjectionTemplate(sumResolver, entry.template, keyScratch)
		if sumHole < 0 || sumHole >= entry.template.holes {
			return compactPrimaryShapeView{}, -1, -1, false
		}
	}
	return entry, groupHole, sumHole, true
}

// SupportsIntegerGroups reports whether this compact stripe's templates and
// streams pass strict integer-group admission without requiring caller-owned
// shape workspace buffers. keyScratch is caller-owned scratch for escaped
// template key decoding (pass a >=1024-byte slice to avoid heap allocation).
func (v *CompactPrimaryStripeView) SupportsIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	keyScratch []byte,
) bool {
	if v == nil || groupResolver == nil || len(v.overflow) != 0 || v.shapeCount < 0 {
		return false
	}
	if v.shapeCount == 0 {
		return v.rows == 0
	}
	needSum := sumResolver != nil
	if v.shapeCount == 1 {
		entry, groupHole, sumHole, ok := v.resolveIntegerGroupHoles(0, groupResolver, sumResolver, keyScratch)
		if !ok {
			return false
		}
		return compactprimary.SupportsSingleShapeIntegerGroups(toCPShapeView(entry, v.dict), v.rows, groupHole, sumHole, needSum)
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, groupHole, sumHole, ok := v.resolveIntegerGroupHoles(shape, groupResolver, sumResolver, keyScratch)
		if !ok {
			return false
		}
		if _, ok := compactprimary.ResolveMultiShapeIntegerStreams(toCPShapeView(entry, v.dict), v.rows, groupHole, sumHole, needSum); !ok {
			return false
		}
	}
	return true
}

func (v *CompactPrimaryStripeView) VisitResolvedIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	visit func(row int, group, sum int64) error,
) (supported bool, err error) {
	if visit == nil {
		return false, nil
	}
	return v.visitResolvedIntegerGroups(groupResolver, sumResolver, shapeSeen, shapeWork, nil, visit, nil)
}

// VisitResolvedIntegerGroupsBatch is the batched counterpart of
// VisitResolvedIntegerGroups, delivering up to 32 physical rows per callback
// in exact physical row order. sums is nil when sumResolver is nil; otherwise
// len(sums) == len(groups). batch may be nil (allocating one per call) or
// caller-owned for zero-allocation scanning across leaves.
func (v *CompactPrimaryStripeView) VisitResolvedIntegerGroupsBatch(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	batch *IntegerGroupBatch,
	visitBatch func(startRow int, groups, sums []int64) error,
) (supported bool, err error) {
	if visitBatch == nil {
		return false, nil
	}
	if batch == nil {
		batch = new(IntegerGroupBatch)
	}
	return v.visitResolvedIntegerGroups(groupResolver, sumResolver, shapeSeen, shapeWork, batch, nil, visitBatch)
}

var integerGroupKeyScratchPool = memlife.NewPool[[1024]byte](nil, nil)

func (v *CompactPrimaryStripeView) visitResolvedIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	batch *IntegerGroupBatch,
	visit func(row int, group, sum int64) error,
	visitBatch func(startRow int, groups, sums []int64) error,
) (supported bool, err error) {
	if v == nil || groupResolver == nil ||
		len(v.overflow) != 0 || len(shapeSeen) < v.shapeCount ||
		len(shapeWork) < v.shapeCount {
		return false, nil
	}
	keyScratchBuf := integerGroupKeyScratchPool.Get()
	defer integerGroupKeyScratchPool.Put(keyScratchBuf)
	keyScratch := keyScratchBuf[:]
	usedOrdinals := shapeSeen[:v.shapeCount]
	defer func() {
		if !supported {
			clear(usedOrdinals)
		}
	}()
	needSum := sumResolver != nil
	if v.shapeCount == 1 {
		entry, groupHole, sumHole, ok := v.resolveIntegerGroupHoles(0, groupResolver, sumResolver, keyScratch)
		if !ok {
			return false, nil
		}
		if visitBatch != nil {
			return compactprimary.VisitSingleShapeIntegerGroupsBatch(
				toCPShapeView(entry, v.dict), v.rows, groupHole, sumHole, needSum, shapeSeen, batch, visitBatch,
			)
		}
		return compactprimary.VisitSingleShapeIntegerGroups(
			toCPShapeView(entry, v.dict), v.rows, groupHole, sumHole, needSum, shapeSeen, visit,
		)
	}
	defer clear(shapeWork[:v.shapeCount])
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, groupHole, sumHole, ok := v.resolveIntegerGroupHoles(shape, groupResolver, sumResolver, keyScratch)
		if !ok {
			return false, nil
		}
		ws, ok := compactprimary.ResolveMultiShapeIntegerStreams(toCPShapeView(entry, v.dict), v.rows, groupHole, sumHole, needSum)
		if !ok {
			return false, nil
		}
		shapeWork[shape] = ws
	}
	geom := v.cpShapeGeometry()
	if visitBatch != nil {
		return compactprimary.VisitMultiShapeIntegerGroupsBatch(&geom, needSum, shapeSeen, shapeWork, batch, visitBatch)
	}
	return compactprimary.VisitMultiShapeIntegerGroups(&geom, needSum, shapeSeen, shapeWork, visit)
}

type integerStreamFastDecoder struct {
	inner compactprimary.IntegerStreamFastDecoder
}

func (d *integerStreamFastDecoder) decodeBatch(row, n int, dst *[32]int64) bool {
	return d.inner.DecodeBatch(row, n, dst)
}

func unifiedCanonicalInt64Value(src []byte) (int64, bool) {
	return compactprimary.CanonicalInt64Value(src)
}

func unifiedCheckedIntegerAdd(a, b int64) (int64, bool) {
	return compactprimary.CheckedIntegerAdd(a, b)
}

func unifiedCompactIntegerValue(v compactStreamView, row int) (int64, bool) {
	return compactprimary.IntegerStreamValue(v.toCodec(), row)
}

func compactUnpackFOR4x32SIMD(dst *[32]int64, src *[16]uint8, base int64) {
	compactprimary.UnpackFOR4x32(dst, src, base)
}

func compactUnpackFOR8x32SIMD(dst *[32]int64, src *[32]uint8, base int64) {
	compactprimary.UnpackFOR8x32(dst, src, base)
}

func compactUnpackFOR10x32SIMD(dst *[32]int64, src *[40]uint8, base int64) {
	compactprimary.UnpackFOR10x32(dst, src, base)
}

func compactUnpackFOR16x32SIMD(dst *[32]int64, src *[64]uint8, base int64) {
	compactprimary.UnpackFOR16x32(dst, src, base)
}
