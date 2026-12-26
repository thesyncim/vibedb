package storeio

import (
	"encoding/binary"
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
			if !unifiedDictionaryEligible(value) {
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
		cost := unifiedTypedTokenCost(value)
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
		body += unifiedTypedTokenCost(value)
	}
	return body
}

// appendRowBody emits row i's body under plan. It must agree byte for byte
// with rowBodyBytes; the encoder cross-checks the two with a plan-drift error.
func (b *UnifiedPrimaryLeafBuilder) appendRowBody(dst []byte, i int, plan *unifiedPrefixPlan) []byte {
	row := &b.rows[i]
	if plan.templated[row.shape] < 0 {
		dst = append(dst, unifiedRowTrivial)
		return append(dst, b.canonicalOf(i)...)
	}
	dst = append(dst, byte(plan.templated[row.shape]))
	canonical := b.canonicalOf(i)
	for _, span := range b.spans[row.spanStart:row.spanEnd] {
		value := canonical[span.Start:span.End]
		if id, found := b.dictionaryID.Get(value); found {
			dst = append(dst, id)
			continue
		}
		switch len(value) {
		case 4:
			if string(value) == "true" {
				dst = append(dst, unifiedTokenTrue)
				continue
			}
			if string(value) == "null" {
				dst = append(dst, unifiedTokenNull)
				continue
			}
		case 5:
			if string(value) == "false" {
				dst = append(dst, unifiedTokenFalse)
				continue
			}
		}
		if v, ok := CanonicalIntValue(value); ok {
			dst = append(dst, unifiedTokenInt)
			dst = AppendZigzagVarint(dst, v)
			continue
		}
		if len(value) <= unifiedTokenShortMax {
			dst = append(dst, unifiedTokenShortBase+byte(len(value)-1))
		} else {
			dst = append(dst, unifiedTokenLongLiteral)
			var lengthBytes [5]byte
			n := putUnifiedTokenUvarint(lengthBytes[:], uint32(len(value)))
			dst = append(dst, lengthBytes[:n]...)
		}
		dst = append(dst, value...)
	}
	return dst
}

// rawRenderCapacity returns the largest row prefix whose canonical renders
// fit one raw wide envelope of extentBytes. Structural mutations can render a
// class-5 leaf into a raw wide envelope of at most 64 KiB before re-fitting,
// so a unified leaf must never hold more rows than that envelope can carry.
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

func (b *UnifiedPrimaryLeafBuilder) trivialContentBytes(count int) int {
	total := commonPrimaryUnifiedHeaderBytes
	for row := 0; row < count; row++ {
		total += len(b.records[row].Key) + b.trivialValueBytes(row)
		if len(b.records[row].Key) >= commonPrimaryLeafEscapeLength {
			total++
		}
	}
	return total
}

// CommonPrimaryUnifiedTrivialFits reports whether count rows with the supplied
// exact no-compression content byte total fit the maximum class-5 extent. The
// total includes the unified header, encoded keys, row tags/values, and
// overflow descriptors, but not the succinct envelope tables.
func CommonPrimaryUnifiedTrivialFits(count, contentBytes int) bool {
	if count < 0 || count > CommonPrimaryLeafWideSlots ||
		contentBytes < commonPrimaryUnifiedHeaderBytes {
		return false
	}
	capacity := CommonPrimaryLeafMaxExtentBytes -
		PageHeaderSize - PageTrailerSize
	layout := commonPrimaryLeafLayoutFor(
		CommonPrimaryLeafWide, count, CommonPrimaryLeafMaxExtentBytes,
	)
	return layout.heapStart != 0 &&
		layout.heapStart+contentBytes <= capacity
}

// CommonPrimaryUnifiedInsertedTrivialBytes reports the exact increase to a
// class-5 leaf's no-compression content total for one new inline row. It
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

// planUnifiedLeaf runs the single packing planner over the front of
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
func planUnifiedLeaf(
	b *UnifiedPrimaryLeafBuilder, seed [16]byte, window []CommonPrimaryLeafRecord,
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

// EncodeCommonPrimaryUnifiedLeaf writes one immutable class-5 unified leaf
// into dst. Records must be strictly lexical; inline values are canonicalized
// (already-canonical input is stored as given), overflow records keep their
// chain reference. Placement runs internally against the wide-class slot
// geometry, so callers need not pre-place. The leaf image is a pure function
// of (records, header, seed, extent) — the determinism INVARIANT 2 depends on.
func EncodeCommonPrimaryUnifiedLeaf(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	bounds CommonPrimaryLeafBounds,
	b *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return encodeCommonPrimaryUnifiedLeaf(
		dst, header, seed, records, bounds, b, true,
	)
}

func encodeCommonPrimaryUnifiedLeaf(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	bounds CommonPrimaryLeafBounds,
	b *UnifiedPrimaryLeafBuilder,
	place bool,
) ([]byte, error) {
	extent := int(header.PageSize)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(header.Bucket)
	if b == nil || !validPhysicalPageSize(header.PageSize) ||
		extent < CommonPrimaryLeafNarrowBytes ||
		extent > CommonPrimaryLeafMaxExtentBytes ||
		len(dst) < extent || header.StoreID == ([16]byte{}) ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		seed == ([16]byte{}) ||
		len(records) > CommonPrimaryLeafWideSlots ||
		!logicalOK || !commonPrimaryLeafValidateBounds(bounds) {
		return nil, fmt.Errorf("%w: unified leaf identity/class/bounds", ErrInvalidWrite)
	}
	if stampedPrimaryRecords(records) {
		return nil, fmt.Errorf("%w: %w", ErrInvalidWrite, ErrPrimaryLeafStampUnsupported)
	}
	if extent == CommonPrimaryLeafNarrowBytes &&
		len(records) > unifiedNarrowExtentMaxRows {
		return nil, fmt.Errorf("%w: unified 4 KiB checkpoint bound", ErrInvalidWrite)
	}
	for rank := range records {
		record := &records[rank]
		if record.Value.IsOverflow() &&
			!commonPrimaryLeafValidateOverflow(
				record.Value.Overflow, logicalID, header.Generation, bounds,
			) {
			return nil, fmt.Errorf("%w: unified leaf overflow ref", ErrInvalidWrite)
		}
	}
	if err := b.extract(records); err != nil {
		return nil, err
	}
	plan, err := b.planPrefix(len(records))
	if err != nil {
		return nil, err
	}
	if place {
		if err := PlaceCommonPrimaryLeafRecords(
			CommonPrimaryLeafWide, seed, records,
		); err != nil {
			return nil, err
		}
	}
	layout := commonPrimaryLeafLayoutFor(
		CommonPrimaryLeafWide, len(records), extent,
	)
	if layout.heapStart == 0 {
		return nil, fmt.Errorf("%w: unified leaf layout", ErrInvalidWrite)
	}
	unifiedStart := layout.heapStart
	heapStart := unifiedStart + commonPrimaryUnifiedHeaderBytes +
		plan.templateBytes + plan.dictionaryBytes
	payloadLength := heapStart + plan.heapBytes
	if payloadLength > extent-PageHeaderSize-PageTrailerSize {
		return nil, ErrCommonPrimaryLeafFull
	}
	payload, err := InitPage(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation,
		LogicalID: logicalID, PageSize: uint32(extent),
		PayloadLength: uint32(payloadLength), Kind: commonPrimaryLeafPageKind,
	})
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		payload[2] = byte(CommonPrimaryLeafUnified) | 0x80
	} else {
		payload[0] = byte(len(records) - 1)
		payload[2] = byte(CommonPrimaryLeafUnified)
	}

	// Envelope tables: identical machinery and byte meaning to the wide raw
	// class; the slot, lookup, and boundary machinery is reused byte
	// for byte; only the record heap's value content changes meaning).
	stashCount := 0
	var occupied [4]uint64
	var wideHashes [CommonPrimaryLeafWideSlots - CommonPrimaryLeafNormalSlots]uint64
	for rank := range records {
		record := &records[rank]
		slot := int(record.Slot)
		if slot >= CommonPrimaryLeafWideSlots {
			return nil, fmt.Errorf("%w: unified leaf slot", ErrInvalidWrite)
		}
		bit := uint64(1) << uint(slot&63)
		if occupied[slot>>6]&bit != 0 {
			return nil, fmt.Errorf("%w: duplicate unified leaf slot", ErrInvalidWrite)
		}
		occupied[slot>>6] |= bit
		hash := commonPrimaryLeafHash(seed, record.Key)
		if slot < CommonPrimaryLeafNormalSlots {
			if !commonPrimaryLeafNormalCandidate(hash, record.Slot) {
				return nil, fmt.Errorf("%w: unified leaf candidate slot", ErrInvalidWrite)
			}
			payload[layout.controlStart+slot] =
				commonPrimaryLeafControlLive | byte(hash>>57)
			payload[layout.normalRankStart+slot] = byte(rank)
		} else {
			stash := slot - CommonPrimaryLeafNormalSlots
			payload[layout.stashBitmap+stash/8] |= byte(1) << uint(stash&7)
			payload[layout.stashRankStart+stash] = byte(rank)
			wideHashes[stash] = hash
			stashCount++
		}
		commonPrimaryLeafPutKeyLength(payload, &layout, rank, len(record.Key))
		if record.Value.IsOverflow() {
			payload[layout.overflowStart+rank/8] |= byte(1) << uint(rank&7)
		}
	}
	for stash, hash := range wideHashes {
		if payload[layout.stashBitmap+stash/8]&(byte(1)<<uint(stash&7)) == 0 {
			continue
		}
		commonPrimaryLeafInsertWideHash(payload, layout, hash, stash)
	}
	payload[1] = byte(stashCount)

	// Unified sections.
	binary.LittleEndian.PutUint16(payload[unifiedStart:], uint16(len(plan.templateShapes)))
	binary.LittleEndian.PutUint16(payload[unifiedStart+2:], uint16(len(b.dictionary)))
	binary.LittleEndian.PutUint32(payload[unifiedStart+4:], uint32(plan.templateBytes))
	binary.LittleEndian.PutUint32(payload[unifiedStart+8:], uint32(plan.dictionaryBytes))
	binary.LittleEndian.PutUint32(
		payload[unifiedStart+12:], uint32(b.trivialContentBytes(len(records))),
	)
	templateDir := unifiedStart + commonPrimaryUnifiedHeaderBytes
	templateData := templateDir + 4*len(plan.templateShapes)
	cursor := templateData
	for id, shape := range plan.templateShapes {
		entryStart := cursor
		s := &b.shapes[shape]
		row := s.firstRow
		canonical := b.canonicalOf(row)
		spans := b.spans[b.rows[row].spanStart:b.rows[row].spanEnd]
		binary.LittleEndian.PutUint16(payload[cursor:], uint16(s.holes))
		cursor += 4 // u16 holes + u16 reserved zero
		binary.LittleEndian.PutUint32(payload[cursor:], uint32(s.staticBytes))
		cursor += 4
		ends := cursor
		cursor += (s.holes + 1) * 4
		previous, written := uint32(0), 0
		for segment := 0; segment <= len(spans); segment++ {
			end := uint32(len(canonical))
			if segment < len(spans) {
				end = spans[segment].Start
			}
			written += copy(payload[cursor+written:], canonical[previous:end])
			binary.LittleEndian.PutUint32(
				payload[ends+segment*4:], uint32(written),
			)
			if segment < len(spans) {
				previous = spans[segment].End
			}
		}
		cursor += written
		binary.LittleEndian.PutUint32(
			payload[templateDir+id*4:], uint32(cursor-templateData),
		)
		if cursor-entryStart != s.entryBytes {
			return nil, fmt.Errorf("%w: unified template plan drift", ErrInvalidWrite)
		}
	}
	dictionaryDir := templateDir + plan.templateBytes
	if cursor != dictionaryDir {
		return nil, fmt.Errorf("%w: unified template section drift", ErrInvalidWrite)
	}
	dictionaryData := dictionaryDir + 4*len(b.dictionary)
	cursor = dictionaryData
	for id, candidate := range b.dictionary {
		cursor += copy(payload[cursor:], candidate.value)
		binary.LittleEndian.PutUint32(
			payload[dictionaryDir+id*4:], uint32(cursor-dictionaryData),
		)
	}
	if cursor != heapStart {
		return nil, fmt.Errorf("%w: unified dictionary section drift", ErrInvalidWrite)
	}

	// Record heap with succinct boundaries, exactly the envelope's spelling.
	for rank := range records {
		record := &records[rank]
		commonPrimaryLeafPutBoundary(payload, &layout, rank, uint16(cursor))
		if len(record.Key) >= commonPrimaryLeafEscapeLength {
			payload[cursor] = byte(len(record.Key) - 1)
			cursor++
		}
		cursor += copy(payload[cursor:], record.Key)
		if record.Value.IsOverflow() {
			encodePageRef(payload[cursor:cursor+PageRefSize], record.Value.Overflow)
			cursor += PageRefSize
			continue
		}
		body := b.appendRowBody(payload[cursor:cursor:len(payload)], rank, plan)
		cursor += len(body)
	}
	if cursor != payloadLength {
		return nil, fmt.Errorf("%w: unified heap plan drift", ErrInvalidWrite)
	}
	commonPrimaryLeafPutBoundary(payload, &layout, len(records), uint16(cursor))
	commonPrimaryLeafBuildCheckpoints(payload, &layout, len(records)+1)
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}
