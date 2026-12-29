package storeio

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibejson/x/byteview"
)

// planPrefix derives the deterministic template/dictionary/token plan for the
// first count extracted rows: template census first, then dictionary
// selection, then token sizing. The amortization predicate is evaluated with
// dictionary-free typed token costs. tokenStreamLen cannot include dictionary
// references without a circular dependency (which shapes template decides
// which rows feed the dictionary), so the predicate uses the conservative
// dictionary-free cost — a shape that templates under it always saves at
// least what the predicate charged, and the choice is a pure function of the
// prefix's rows. This deviation is flagged in the stage report.
func (b *UnifiedPrimaryLeafBuilder) planPrefix(count int) (*unifiedPrefixPlan, error) {
	if count < 0 || count > len(b.rows) {
		return nil, fmt.Errorf("%w: unified prefix count", ErrInvalidWrite)
	}
	plan := &b.plan
	plan.count = count
	plan.templated = slices.Grow(plan.templated[:0], len(b.shapes))[:len(b.shapes)]
	plan.templateShapes = plan.templateShapes[:0]
	plan.templateBytes = 0
	plan.dictionaryBytes = 0
	plan.heapBytes = 0
	plan.trivialRows = 0
	plan.liveRows = 0
	b.shapeRows = slices.Grow(b.shapeRows[:0], len(b.shapes))[:len(b.shapes)]
	b.shapeSavings = slices.Grow(b.shapeSavings[:0], len(b.shapes))[:len(b.shapes)]
	for s := range b.shapes {
		plan.templated[s] = -1
		b.shapeRows[s] = 0
		b.shapeSavings[s] = 0
	}
	for i := 0; i < count; i++ {
		row := &b.rows[i]
		if row.shape < 0 {
			continue
		}
		b.shapeRows[row.shape]++
		// Each templated row saves canonicalLen − tokenStreamLen − 1,
		// the −1 charging the row its templateID byte.
		b.shapeSavings[row.shape] += int64(row.length) - int64(row.tokensNoDict) - 1
	}
	// Shapes are admitted in first-use lexical-rank order, which is the
	// order b.shapes already holds. The template-id budget (≤ 255, the row tag
	// space minus the trivial escape) is enforced in the same order so the
	// choice stays a pure function of the row set; in practice the predicate
	// makes an overflow unreachable because every admitted shape must be
	// net-byte-positive across the ≤ 256 rows of one leaf.
	for s := range b.shapes {
		if b.shapeRows[s] == 0 || len(plan.templateShapes) >= unifiedMaxTemplates {
			continue
		}
		// Ties template: equality is admission, fixed so that two
		// implementations cannot disagree.
		if int64(b.shapes[s].entryBytes)+4 <= b.shapeSavings[s] {
			plan.templated[s] = int32(len(plan.templateShapes))
			plan.templateShapes = append(plan.templateShapes, s)
			plan.templateBytes += 4 + b.shapes[s].entryBytes
		}
	}

	// Dictionary selection over the templated rows' hole spellings, with the
	// deterministic document_group derivation the design cites: candidates
	// whose saving is positive, ordered saving-descending with a bytewise
	// ascending tie-break, truncated at 128. The saving is computed against
	// the typed token cost the value would otherwise take, so spellings the
	// typed tags already store in one byte can never buy a dictionary slot.
	b.counts.Reset()
	if b.counts.SlotCount() == 0 {
		b.counts.Reserve(128)
	}
	for i := 0; i < count; i++ {
		row := &b.rows[i]
		if row.shape < 0 || plan.templated[row.shape] < 0 {
			continue
		}
		canonical := b.canonicalOf(i)
		for _, span := range b.spans[row.spanStart:row.spanEnd] {
			value := canonical[span.Start:span.End]
			if _, scalar := unifiedScalarPatchValueClass(value); scalar {
				continue
			}
			if p, ok := b.counts.GetPtr(value); ok {
				*p++
			} else {
				b.counts.Put(value, 1)
			}
		}
	}
	plan.dictionaryBytes = b.selectUnifiedDictionary()

	for i := 0; i < count; i++ {
		record := &b.records[i]
		keyBytes := len(record.Key)
		if keyBytes >= commonPrimaryLeafEscapeLength {
			keyBytes++
		}
		plan.heapBytes += keyBytes + b.rowBodyBytes(i, plan)
		plan.liveRows++
	}
	plan.contentBytes = commonPrimaryUnifiedHeaderBytes +
		plan.templateBytes + plan.dictionaryBytes + plan.heapBytes
	return plan, nil
}

// selectUnifiedDictionary derives the deterministic dictionary from b.counts
// and returns its encoded section bytes. The checkpoint patch certificate uses
// this exact routine after applying its changed-value deltas, preventing the
// fast path and full planner from developing subtly different ranking rules.
func (b *UnifiedPrimaryLeafBuilder) selectUnifiedDictionary() int {
	b.dictionaryID.Reset()
	b.dictionary = b.dictionary[:0]
	if b.counts.Len() == 0 {
		return 0
	}
	if b.dictionaryID.SlotCount() == 0 {
		b.dictionaryID.Reserve(unifiedTokenDictLimit)
	}
	b.counts.Iterate(func(value []byte, n int) bool {
		cost, _ := unifiedScalarPatchValueClass(value)
		saving := n*cost - (n + 4 + len(value))
		if saving > 0 {
			b.dictionary = append(b.dictionary, unifiedDictionaryCandidate{
				value: byteview.String(value), count: n, saving: saving,
			})
		}
		return true
	})
	slices.SortFunc(b.dictionary, func(x, y unifiedDictionaryCandidate) int {
		if x.saving != y.saving {
			return y.saving - x.saving
		}
		return strings.Compare(x.value, y.value)
	})
	if len(b.dictionary) > unifiedTokenDictLimit {
		b.dictionary = b.dictionary[:unifiedTokenDictLimit]
	}
	dictionaryBytes := 0
	for id, candidate := range b.dictionary {
		b.dictionaryID.PutString(candidate.value, uint8(id))
		dictionaryBytes += 4 + len(candidate.value)
	}
	return dictionaryBytes
}

// rowBodyBytes is the encoded row-body cost of row i under plan, counting
// trivial rows for the census as a side effect of the shared classification.
func (b *UnifiedPrimaryLeafBuilder) rowBodyBytes(i int, plan *unifiedPrefixPlan) int {
	row := &b.rows[i]
	if row.shape < 0 {
		return CommonPrimaryLeafOverflowBytes
	}
	if plan.templated[row.shape] < 0 {
		plan.trivialRows++
		return 1 + int(row.length)
	}
	canonical := b.canonicalOf(i)
	body := 1
	for _, span := range b.spans[row.spanStart:row.spanEnd] {
		value := canonical[span.Start:span.End]
		if b.dictionaryID.Has(value) {
			body++
			continue
		}
		cost, _ := unifiedScalarPatchValueClass(value)
		body += cost
	}
	return body
}

// rawRenderCapacity returns the largest row prefix whose canonical renders
// fit one raw wide envelope of extentBytes. Structural mutations can render a
// leaf into a raw wide envelope of at most 64 KiB before re-fitting,
// so a planned leaf must never hold more rows than that envelope can carry.
func (b *UnifiedPrimaryLeafBuilder) rawRenderCapacity(extentBytes int) int {
	capacity := extentBytes - PageHeaderSize - PageTrailerSize
	contentBytes := commonPrimaryUnifiedHeaderBytes
	count := 0
	for count < CommonPrimaryLeafWideSlots && count < len(b.rows) {
		grown := contentBytes + len(b.records[count].Key) +
			b.trivialValueBytes(count)
		if len(b.records[count].Key) >= commonPrimaryLeafEscapeLength {
			grown++
		}
		layout := commonPrimaryLeafLayoutFor(
			CommonPrimaryLeafWide, count+1, extentBytes,
		)
		if layout.heapStart+grown > capacity {
			break
		}
		contentBytes = grown
		count++
	}
	return count
}

func (b *UnifiedPrimaryLeafBuilder) trivialValueBytes(row int) int {
	if b.rows[row].shape < 0 {
		return CommonPrimaryLeafOverflowBytes
	}
	return 1 + int(b.rows[row].length)
}

// CommonPrimaryUnifiedInsertedTrivialBytes reports the exact increase to a
// leaf's no-compression content total for one new inline row. It
// includes the encoded key, the trivial row tag, and value bytes.
func CommonPrimaryUnifiedInsertedTrivialBytes(key []byte, valueBytes int) int {
	if len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes ||
		valueBytes <= 0 {
		return 0
	}
	total := len(key) + 1 + valueBytes
	if len(key) >= commonPrimaryLeafEscapeLength {
		total++
	}
	return total
}

// unifiedLeafExtents are the physical extents the packing search tries,
// smallest first so an equal bytes-per-row tie keeps the smaller extent.
var unifiedLeafExtents = [...]int{
	CommonPrimaryLeafNarrowBytes, CommonPrimaryLeafWideBytes,
	16 << 10, 32 << 10, 64 << 10,
}

// planLeaf runs the single packing planner over the front of
// window: for each extent in {4..64 KiB}, binary-search the largest lexical
// row prefix that encodes within the extent, places within the 256-slot wide
// class, and holds ≤ 256 rows; choose the extent minimizing bytes per row.
// Placement failure below 256 rows (stash exhaustion) is treated as "does not
// fit" — deterministic under the seeded hashing. The design notes both
// searched quantities are monotone in the prefix; the amortization predicate
// can flip a shape between trivial and templated as rows are added, which can
// locally shrink the image, but the search remains deterministic (its probe
// path is a pure function of the memoized sizes) and the identity gates
// compare like against like.
func (b *UnifiedPrimaryLeafBuilder) planLeaf(
	seed [16]byte, window []CommonPrimaryLeafRecord,
) (int, int, error) {
	if err := b.extract(window); err != nil {
		return 0, 0, err
	}
	hi := b.rawRenderCapacity(CommonPrimaryLeafMaxExtentBytes)
	if hi < 1 {
		return 0, 0, fmt.Errorf(
			"%w: unified record does not fit the mutation render envelope",
			ErrInvalidWrite,
		)
	}
	maxPlace, err := placeCommonPrimaryPrefix(CommonPrimaryLeafWide, seed, window[:hi], true)
	if err != nil {
		return 0, 0, err
	}
	if maxPlace < 1 {
		return 0, 0, fmt.Errorf("%w: unified record does not place", ErrInvalidWrite)
	}
	// rawRenderCapacity caps every probe at CommonPrimaryLeafWideSlots.
	// A prefix always contains the header, so zero denotes an unseen size.
	var memo [CommonPrimaryLeafWideSlots + 1]int
	content := func(n int) (int, error) {
		if cached := memo[n]; cached != 0 {
			return cached, nil
		}
		plan, err := b.planPrefix(n)
		if err != nil {
			return 0, err
		}
		memo[n] = plan.contentBytes
		return plan.contentBytes, nil
	}
	bestCount, bestExtent := 0, 0
	bestRatio := math.MaxFloat64
	for _, extent := range unifiedLeafExtents {
		// Larger extents cannot win if even placing every remaining row
		// would only tie the smaller extent. Extents are strictly increasing.
		if bestCount != 0 && extent*bestCount >= bestExtent*maxPlace {
			break
		}
		hiExtent := maxPlace
		if extent == CommonPrimaryLeafNarrowBytes && hiExtent > unifiedNarrowExtentMaxRows {
			hiExtent = unifiedNarrowExtentMaxRows
		}
		capacity := extent - PageHeaderSize - PageTrailerSize
		fits := func(n int) (bool, error) {
			bytesNeeded, err := content(n)
			if err != nil {
				return false, err
			}
			layout := commonPrimaryLeafLayoutFor(CommonPrimaryLeafWide, n, extent)
			return layout.heapStart+bytesNeeded <= capacity, nil
		}
		count := 0
		for lo, high := 1, hiExtent; lo <= high; {
			mid := (lo + high) / 2
			ok, err := fits(mid)
			if err != nil {
				return 0, 0, err
			}
			if ok {
				count = mid
				lo = mid + 1
			} else {
				high = mid - 1
			}
		}
		if count < 1 {
			continue
		}
		ratio := float64(extent) / float64(count)
		if ratio < bestRatio {
			bestCount, bestExtent, bestRatio = count, extent, ratio
		}
	}
	if bestCount == 0 {
		return 0, 0, fmt.Errorf(
			"%w: unified record does not fit any extent", ErrInvalidWrite,
		)
	}
	return bestCount, bestExtent, nil
}
