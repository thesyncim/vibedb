package durable

import (
	"bytes"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

type orderedTopKPosting struct {
	tileID  uint32
	bits    uint64
	termSeq uint32
}

type orderedTopKBucket struct {
	bucket storeio.BucketID
	mask   [4]uint64
	first  int
}

type orderedTopKCellSpan struct {
	idx   int
	start uint32
	end   uint32
	isStr bool
}

// OrderedTopKScratch holds reusable buffers for VisitIndexPrefixOrderedTopK.
// Zero-value usable and safe to reuse across queries on one goroutine.
type OrderedTopKScratch struct {
	rangeLower []byte
	rangeUpper []byte
	lastKey    []byte
	termRefs   []orderedTopKPosting
	maskProj   storeio.MaskProjectScratch
	rawScratch []byte

	// Per-chunk bucket-coalesced extraction scratch (0 B/0 warm).
	buckets    []orderedTopKBucket
	bucketMap  map[storeio.BucketID]int
	batchVals  []storeio.CompactPointValue
	batchValid []bool
	batchSpans []orderedTopKCellSpan
	batchText  []byte
	batchKeys  []byte
	batchKeySt []uint32
	batchKeyEn []uint32
	rowVals    []storeio.CompactPointValue
}

// OrderedTopKResult reports progress from VisitIndexPrefixOrderedTopK.
// Supported is false when any overlay, NULL/truncated/mixed-type order key,
// non-unique tie cut, overflow, union, escaped string, or corruption guard
// declined the fast path; the caller must then run the general executor.
type OrderedTopKResult struct {
	Supported      bool
	Scanned        int
	Matched        int
	IndexLeaves    int
	PrimaryBuckets int
}

// VisitIndexPrefixOrderedTopK streams exact composite-index postings matching
// prefix (and optional trailing scalar range span) in strict canonical ASC or
// DESC order, coalescing each chunk's postings per primary leaf bucket so
// ExtractMaskColumnsSkipKeys runs once per bucket per chunk, and stopping
// immediately once onRow has accepted need rows (after completing the current
// term boundary).
//
// Soundness guarantees (fail-closed -> Supported=false):
//   - Declines when any exact-term or tile overlay is present.
//   - Declines when any visited term (or any term in [start..end] under DESC
//     NULLS FIRST) is truncated below len(prefix)+orderCols, contains NULL in
//     an order column, or mixes orderedkey scalar kinds within an order column.
//   - Declines when need would split inside a multi-row tie term (leaving exact
//     ordinal tie-breaking to the general executor).
//   - Declines when any selected row is overflow, union-shaped, escaped, or
//     fails template projection.
func (s *Snapshot) VisitIndexPrefixOrderedTopK(
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
	orderCols int,
	desc bool,
	nullsFirst bool,
	projKeys []string,
	need int,
	lower, upper []byte,
	lowerExclusive bool,
	sc *OrderedTopKScratch,
	onRow func(key []byte, vals []storeio.CompactPointValue) (matched bool, err error),
) (OrderedTopKResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return OrderedTopKResult{}, ErrClosed
	}
	if sc == nil || orderCols <= 0 || len(prefix) == 0 || len(projKeys) == 0 || need <= 0 || onRow == nil {
		return OrderedTopKResult{}, nil
	}
	indexID, ok := s.indexNameIDs[name]
	if !ok {
		return OrderedTopKResult{}, nil
	}
	if int(indexID) >= len(s.indexes) {
		return OrderedTopKResult{}, nil
	}
	exact := s.indexes[indexID]
	prefixLen := len(prefix)
	if prefixLen+orderCols > int(exact.N) {
		return OrderedTopKResult{}, nil
	}
	hasRange := span.HasLower || span.HasUpper
	if hasRange && prefixLen >= int(exact.N) {
		return OrderedTopKResult{}, nil
	}

	epoch := s.epoch
	if epoch == nil {
		return OrderedTopKResult{Supported: true}, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return OrderedTopKResult{}, err
		}
	}
	// Post-mutation overlay fallback: decline cleanly to the exact general path.
	if epoch.termRecordCount.Load() != 0 || epoch.tileRecordCount.Load() != 0 {
		return OrderedTopKResult{}, nil
	}
	if int(indexID) >= len(epoch.exact) {
		return OrderedTopKResult{Supported: true}, nil
	}

	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		comp, ok := primaryExactComponent(prefix[i].Root().Raw())
		if !ok {
			return OrderedTopKResult{}, nil
		}
		components[i] = comp
	}

	var idxLower, idxUpper []byte
	if span.HasLower {
		comp, ok := primaryExactComponent(span.Lower.Root().Raw())
		if !ok {
			return OrderedTopKResult{}, nil
		}
		components[prefixLen] = comp
		if span.LowerInclusive {
			idxLower, ok = storeio.AppendIndexTermPrefixLower(sc.rangeLower[:0], components[:prefixLen+1])
		} else {
			idxLower, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeLower[:0], components[:prefixLen+1])
		}
		if !ok {
			return OrderedTopKResult{}, nil
		}
		sc.rangeLower = idxLower
	} else {
		idxLower, ok = storeio.AppendIndexTermPrefixLower(sc.rangeLower[:0], components[:prefixLen])
		if !ok {
			return OrderedTopKResult{}, nil
		}
		sc.rangeLower = idxLower
	}

	if span.HasUpper {
		comp, ok := primaryExactComponent(span.Upper.Root().Raw())
		if !ok {
			return OrderedTopKResult{}, nil
		}
		components[prefixLen] = comp
		if span.UpperInclusive {
			idxUpper, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeUpper[:0], components[:prefixLen+1])
		} else {
			idxUpper, ok = storeio.AppendIndexTermPrefixLower(sc.rangeUpper[:0], components[:prefixLen+1])
		}
		if !ok {
			return OrderedTopKResult{}, nil
		}
		sc.rangeUpper = idxUpper
	} else {
		idxUpper, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeUpper[:0], components[:prefixLen])
		if !ok {
			return OrderedTopKResult{}, nil
		}
		sc.rangeUpper = idxUpper
	}

	if bytes.Compare(idxLower, idxUpper) >= 0 {
		return OrderedTopKResult{Supported: true}, nil
	}

	resident := &epoch.exact[indexID]
	if len(resident.leaves) == 0 {
		return OrderedTopKResult{Supported: true}, nil
	}

	startLeaf := primaryExactLeafAt(resident.leaves, idxLower, 0)
	if startLeaf < 0 {
		startLeaf = 0
	}
	endLeaf := primaryExactLeafAt(resident.leaves, idxUpper, 0)
	if endLeaf < startLeaf {
		endLeaf = startLeaf
	}
	if endLeaf >= len(resident.leaves) {
		endLeaf = len(resident.leaves) - 1
	}

	minArity := prefixLen + orderCols
	var orderKinds [store.MaxIndexColumns]orderedkey.Kind
	var orderKindsSet [store.MaxIndexColumns]bool

	// Under DESC NULLS FIRST, NULLs/truncated terms sort at the start of the
	// index range. Verify in O(index terms) (zero primary leaf pins) that no
	// term in [startLeaf..endLeaf] carries NULL or truncation in order columns.
	// When startLeaf == endLeaf (common single-leaf hot entity), validate and
	// collect termRefs in ONE single pass so we never decode the leaf twice.
	singleLeafChecked := false
	var termSeq uint32
	if desc && nullsFirst {
		if startLeaf == endLeaf {
			leaf := &resident.leaves[startLeaf]
			if bytes.Compare(leaf.firstKey, idxUpper) >= 0 {
				return OrderedTopKResult{Supported: true}, nil
			}
			refs := sc.termRefs[:0]
			sc.lastKey = sc.lastKey[:0]
			it := leaf.view.Range(idxLower, idxUpper)
			for {
				key, match, next := it.Next()
				if !next {
					break
				}
				if !checkOrderedTermKey(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
					return OrderedTopKResult{}, nil
				}
				if len(sc.lastKey) == 0 || !bytes.Equal(sc.lastKey, key) {
					termSeq++
					sc.lastKey = append(sc.lastKey[:0], key...)
				}
				maskIt := match.MaskIterator()
				for {
					tileID, mask, ok := maskIt.Next()
					if !ok {
						break
					}
					if mask.Chunk != 0 || mask.Bits == 0 {
						return OrderedTopKResult{}, storeio.ErrPrimaryExactIndexCorrupt
					}
					refs = append(refs, orderedTopKPosting{
						tileID:  tileID,
						bits:    mask.Bits,
						termSeq: termSeq,
					})
				}
			}
			sc.termRefs = refs
			singleLeafChecked = true
			if len(refs) == 0 {
				return OrderedTopKResult{Supported: true}, nil
			}
		} else {
			for at := startLeaf; at <= endLeaf; at++ {
				leaf := &resident.leaves[at]
				if bytes.Compare(leaf.firstKey, idxUpper) >= 0 {
					endLeaf = at - 1
					break
				}
				it := leaf.view.Range(idxLower, idxUpper)
				for {
					key, _, next := it.Next()
					if !next {
						break
					}
					if !checkOrderedTermKey(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
						return OrderedTopKResult{}, nil
					}
				}
			}
			if endLeaf < startLeaf {
				return OrderedTopKResult{Supported: true}, nil
			}
		}
	}

	state := s.state
	router := s.primaryRouter
	if router == nil {
		return OrderedTopKResult{}, store.ErrMaskChunk
	}
	bounds := s.collection.primaryLeafBounds(state)
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}

	var (
		res          OrderedTopKResult
		cachedValid  bool
		cachedBucket storeio.BucketID
		cachedLease  storeio.PageLease
		cachedStripe storeio.CompactPrimaryStripeView
		cursor       storeio.PrimaryGraphCursor
		rooted       bool
	)
	defer func() {
		if cachedValid {
			cachedLease.Release()
		}
		if rooted {
			cursor.Close()
		}
	}()

	acquireBucket := func(bucket storeio.BucketID) (storeio.CompactPrimaryStripeView, bool, error) {
		if cachedValid && cachedBucket == bucket {
			return cachedStripe, true, nil
		}
		if cachedValid {
			cachedLease.Release()
			cachedValid = false
		}
		route, floor, ok := router.ResolveBucketFloor(bucket)
		if !ok {
			return storeio.CompactPrimaryStripeView{}, false, store.ErrMaskChunk
		}
		if state.root.Generation > state.root.PrimaryRoot.Generation &&
			s.collection.primaryUnifiedOverlay.pendingBucket(bucket) {
			return storeio.CompactPrimaryStripeView{}, false, nil
		}
		res.PrimaryBuckets++
		if route.Ref.Generation <= state.root.Generation {
			lease, err := router.AcquireLeaf(s.collection.cache, route)
			if err != nil {
				return storeio.CompactPrimaryStripeView{}, false, err
			}
			stripe, ok := lease.CompactPrimaryStripe(state.root.StoreID, bucket)
			if !ok {
				lease.Release()
				return storeio.CompactPrimaryStripeView{}, false, nil
			}
			cachedValid = true
			cachedBucket = bucket
			cachedLease = lease
			cachedStripe = stripe
			return stripe, true, nil
		}
		if !rooted {
			if err := storeio.InitPrimaryGraphCursor(
				&cursor, s.collection.cache, state.root.PrimaryRoot,
				catalogBounds, bounds, floor, nil,
			); err != nil {
				return storeio.CompactPrimaryStripeView{}, false, err
			}
			rooted = true
		} else {
			cursor.Close()
			if err := storeio.InitPrimaryGraphCursor(
				&cursor, s.collection.cache, state.root.PrimaryRoot,
				catalogBounds, bounds, floor, nil,
			); err != nil {
				return storeio.CompactPrimaryStripeView{}, false, err
			}
		}
		curBucket, stripe, ok := cursor.CurrentUnifiedLeaf()
		if !ok || curBucket != bucket {
			return storeio.CompactPrimaryStripeView{}, false, nil
		}
		return stripe, true, nil
	}

	numCols := len(projKeys)
	hasKeyBounds := len(lower) != 0 || len(upper) != 0
	if cap(sc.rowVals) < numCols {
		sc.rowVals = make([]storeio.CompactPointValue, numCols)
	} else {
		sc.rowVals = sc.rowVals[:numCols]
	}

	var prevTermSeq uint32
	prevTermValid := false
	termMatched := 0

	// processChunk extracts all single-bit postings in chunk[0..len(chunk)-1]
	// (ordered from highest-priority index term to lowest) by coalescing them
	// into one ExtractMaskColumnsSkipKeys call per unique primary bucket, then
	// delivers rows in exact chunk order stopping as soon as res.Matched == need.
	processChunk := func(chunk []orderedTopKPosting) (stop, supported bool, err error) {
		n := len(chunk)
		if n == 0 {
			return false, true, nil
		}
		// Ensure all postings in this chunk are single-bit and live; if any
		// posting has multiple bits, fall back cleanly on the rare tie path.
		buckets := sc.buckets[:0]
		if sc.bucketMap == nil {
			sc.bucketMap = make(map[storeio.BucketID]int, 16)
		} else {
			clear(sc.bucketMap)
		}
		for i := range n {
			p := chunk[i]
			if p.bits&^epoch.live.word(p.tileID) != 0 {
				return false, false, storeio.ErrPrimaryExactIndexCorrupt
			}
			if bits.OnesCount64(p.bits) != 1 {
				return false, false, nil
			}
			bucket := storeio.BucketID(p.tileID >> 2)
			quadrant := p.tileID & 3
			if bi, ok := sc.bucketMap[bucket]; ok {
				buckets[bi].mask[quadrant] |= p.bits
			} else {
				sc.bucketMap[bucket] = len(buckets)
				var m [4]uint64
				m[quadrant] = p.bits
				buckets = append(buckets, orderedTopKBucket{bucket: bucket, mask: m, first: i})
			}
		}
		sc.buckets = buckets

		totalCells := n * numCols
		if cap(sc.batchVals) < totalCells {
			sc.batchVals = make([]storeio.CompactPointValue, totalCells)
		} else {
			sc.batchVals = sc.batchVals[:totalCells]
		}
		if cap(sc.batchValid) < n {
			sc.batchValid = make([]bool, n)
		} else {
			sc.batchValid = sc.batchValid[:n]
		}
		clear(sc.batchValid)
		sc.batchSpans = sc.batchSpans[:0]
		sc.batchText = sc.batchText[:0]
		if hasKeyBounds {
			sc.batchKeys = sc.batchKeys[:0]
			if cap(sc.batchKeySt) < n {
				sc.batchKeySt = make([]uint32, n)
				sc.batchKeyEn = make([]uint32, n)
			} else {
				sc.batchKeySt = sc.batchKeySt[:n]
				sc.batchKeyEn = sc.batchKeyEn[:n]
			}
		}

		// Map each bucket's (quadrant<<6 | slot) -> local index in chunk.
		var slotToLocal [256]int16
		for bi := range buckets {
			b := &buckets[bi]
			// Mark only slots belonging to this bucket.
			for i := b.first; i < n; i++ {
				if storeio.BucketID(chunk[i].tileID>>2) != b.bucket {
					continue
				}
				q := chunk[i].tileID & 3
				slotID := int(q<<6) | bits.TrailingZeros64(chunk[i].bits)
				slotToLocal[slotID] = int16(i)
			}
			stripe, ok, aErr := acquireBucket(b.bucket)
			if aErr != nil {
				return false, false, aErr
			}
			if !ok {
				return false, false, nil
			}
			nRows, allProjected, pErr := stripe.ExtractMaskColumnsSkipKeys(
				b.mask, projKeys, lower, upper, lowerExclusive, !hasKeyBounds, &sc.maskProj,
			)
			if pErr != nil {
				return false, false, pErr
			}
			if !allProjected {
				return false, false, nil
			}
			for ri := range nRows {
				localIdx := int(slotToLocal[sc.maskProj.Slot(ri)])
				sc.batchValid[localIdx] = true
				if hasKeyBounds {
					k := sc.maskProj.Key(ri)
					st := uint32(len(sc.batchKeys))
					sc.batchKeys = append(sc.batchKeys, k...)
					sc.batchKeySt[localIdx] = st
					sc.batchKeyEn[localIdx] = uint32(len(sc.batchKeys))
				}
				base := localIdx * numCols
				for ci := range numCols {
					cv := sc.maskProj.Col(ci, ri)
					switch cv.Kind {
					case storeio.CompactPointString:
						st := uint32(len(sc.batchText))
						sc.batchText = append(sc.batchText, cv.Raw...)
						sc.batchSpans = append(sc.batchSpans, orderedTopKCellSpan{
							idx: base + ci, start: st, end: uint32(len(sc.batchText)), isStr: true,
						})
						sc.batchVals[base+ci] = storeio.CompactPointValue{Kind: storeio.CompactPointString}
					case storeio.CompactPointRaw:
						st := uint32(len(sc.batchText))
						sc.batchText = append(sc.batchText, cv.Raw...)
						sc.batchSpans = append(sc.batchSpans, orderedTopKCellSpan{
							idx: base + ci, start: st, end: uint32(len(sc.batchText)),
						})
						sc.batchVals[base+ci] = storeio.CompactPointValue{Kind: storeio.CompactPointRaw}
					default:
						sc.batchVals[base+ci] = cv
					}
				}
			}
		}

		// Resolve deferred string/raw spans once sc.batchText stops growing.
		for i := range sc.batchSpans {
			sp := sc.batchSpans[i]
			raw := sc.batchText[sp.start:sp.end:sp.end]
			if sp.isStr {
				sc.batchVals[sp.idx].Raw = raw
				sc.batchVals[sp.idx].Text = raw[1 : len(raw)-1]
			} else {
				sc.batchVals[sp.idx].Raw = raw
			}
		}

		// Deliver rows in strict chunk order, stopping at need on term boundary.
		for i := range n {
			p := chunk[i]
			if prevTermValid && p.termSeq != prevTermSeq {
				if res.Matched >= need {
					return true, true, nil
				}
				termMatched = 0
			}
			prevTermSeq = p.termSeq
			prevTermValid = true
			if !sc.batchValid[i] {
				continue
			}
			res.Scanned++
			var key []byte
			if hasKeyBounds {
				key = sc.batchKeys[sc.batchKeySt[i]:sc.batchKeyEn[i]]
			}
			base := i * numCols
			matched, cbErr := onRow(key, sc.batchVals[base:base+numCols])
			if cbErr != nil {
				return false, false, cbErr
			}
			if matched {
				res.Matched++
				termMatched++
				if res.Matched > need && termMatched > 1 {
					return false, false, nil
				}
			}
		}
		return false, true, nil
	}

	// Process a slice of postings in exact priority order using adaptive chunks:
	// first chunk == need (so high-selectivity queries like p6 scan zero extra
	// rows!), subsequent chunks grow up to 64 to amortize bucket pinning.
	var chunkBuf [64]orderedTopKPosting
	processOrdered := func(refs []orderedTopKPosting, reverse bool) (stop, sup bool, err error) {
		firstChunk := true
		idx := 0
		total := len(refs)
		for idx < total {
			want := 64
			if firstChunk {
				want = min(need, 64)
				firstChunk = false
			}
			remain := total - idx
			if want > remain {
				want = remain
			}
			if reverse {
				for j := range want {
					chunkBuf[j] = refs[total-1-idx-j]
				}
			} else {
				copy(chunkBuf[:want], refs[idx:idx+want])
			}
			idx += want
			stop, sup, err = processChunk(chunkBuf[:want])
			if err != nil || !sup || stop {
				return stop, sup, err
			}
		}
		return false, true, nil
	}

	if desc {
		for at := endLeaf; at >= startLeaf; at-- {
			var refs []orderedTopKPosting
			if singleLeafChecked {
				res.IndexLeaves++
				refs = sc.termRefs
			} else {
				leaf := &resident.leaves[at]
				if bytes.Compare(leaf.firstKey, idxUpper) >= 0 {
					continue
				}
				res.IndexLeaves++
				refs = sc.termRefs[:0]
				sc.lastKey = sc.lastKey[:0]
				it := leaf.view.Range(idxLower, idxUpper)
				for {
					key, match, next := it.Next()
					if !next {
						break
					}
					if !nullsFirst {
						if !checkOrderedTermKey(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
							return OrderedTopKResult{}, nil
						}
					}
					if len(sc.lastKey) == 0 || !bytes.Equal(sc.lastKey, key) {
						termSeq++
						sc.lastKey = append(sc.lastKey[:0], key...)
					}
					maskIt := match.MaskIterator()
					for {
						tileID, mask, ok := maskIt.Next()
						if !ok {
							break
						}
						if mask.Chunk != 0 || mask.Bits == 0 {
							return OrderedTopKResult{}, storeio.ErrPrimaryExactIndexCorrupt
						}
						refs = append(refs, orderedTopKPosting{
							tileID:  tileID,
							bits:    mask.Bits,
							termSeq: termSeq,
						})
					}
				}
				sc.termRefs = refs
			}
			stop, sup, err := processOrdered(refs, true)
			if err != nil {
				return OrderedTopKResult{}, err
			}
			if !sup {
				return OrderedTopKResult{}, nil
			}
			if stop {
				res.Supported = true
				return res, nil
			}
		}
	} else {
		for at := startLeaf; at <= endLeaf; at++ {
			leaf := &resident.leaves[at]
			if bytes.Compare(leaf.firstKey, idxUpper) >= 0 {
				break
			}
			res.IndexLeaves++
			refs := sc.termRefs[:0]
			sc.lastKey = sc.lastKey[:0]
			it := leaf.view.Range(idxLower, idxUpper)
			for {
				key, match, next := it.Next()
				if !next {
					break
				}
				if !checkOrderedTermKey(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
					return OrderedTopKResult{}, nil
				}
				if len(sc.lastKey) == 0 || !bytes.Equal(sc.lastKey, key) {
					termSeq++
					sc.lastKey = append(sc.lastKey[:0], key...)
				}
				maskIt := match.MaskIterator()
				for {
					tileID, mask, ok := maskIt.Next()
					if !ok {
						break
					}
					if mask.Chunk != 0 || mask.Bits == 0 {
						return OrderedTopKResult{}, storeio.ErrPrimaryExactIndexCorrupt
					}
					refs = append(refs, orderedTopKPosting{
						tileID:  tileID,
						bits:    mask.Bits,
						termSeq: termSeq,
					})
				}
			}
			sc.termRefs = refs
			stop, sup, err := processOrdered(refs, false)
			if err != nil {
				return OrderedTopKResult{}, err
			}
			if !sup {
				return OrderedTopKResult{}, nil
			}
			if stop {
				res.Supported = true
				return res, nil
			}
		}
	}

	res.Supported = true
	return res, nil
}

// checkOrderedTermKey validates that key has at least minArity components, no
// NULL component in [prefixLen, minArity), and uniform orderedkey.Kind across
// all checked keys for each order column. Uses direct ascending wire-tag skips
// (zero decimal-to-ASCII conversion) with fallback to orderedkey.DecodeComponent.
func checkOrderedTermKey(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	if len(key) < 3 || len(key) > storeio.IndexTermMaxKeyBytes || key[len(key)-1] != 0 {
		return false
	}
	body := key[1 : len(key)-1]
	offset := 0
	count := 0
	for offset < len(body) {
		if count == storeio.IndexTermMaxComponents {
			return false
		}
		var kind orderedkey.Kind
		var next int
		tag := body[offset]
		switch tag {
		case 0x10: // tagNull
			kind = orderedkey.KindNull
			next = offset + 1
		case 0x20, 0x21: // tagFalse, tagTrue
			kind = orderedkey.KindBool
			next = offset + 1
		case 0x30: // tagNumber (ascending)
			kind = orderedkey.KindNumber
			i := offset + 1
			if i >= len(body) {
				return false
			}
			sign := body[i]
			i++
			switch sign {
			case 0x20: // tagNumberZero
				next = i
			case 0x30, 0x10: // tagNumberPositive, tagNumberNegative
				valMask := byte(0)
				if sign == 0x10 {
					valMask = 0xff
				}
				if i >= len(body) {
					return false
				}
				hdr := body[i] ^ valMask
				i++
				if hdr == 0x80 {
					// expHeaderZero
				} else if hdr > 0x80 && hdr < 0x89 {
					i += int(hdr - 0x80)
				} else if hdr < 0x80 && hdr > 0x77 {
					i += int(0x80 - hdr)
				} else {
					return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet)
				}
				for i < len(body) && (body[i]^valMask) != 0 {
					i++
				}
				if i >= len(body) {
					return false
				}
				next = i + 1
			default:
				return false
			}
		case 0x40: // tagString (ascending)
			kind = orderedkey.KindString
			i := offset + 1
			for i < len(body) {
				b := body[i]
				if b == 0 {
					i++
					goto strDone
				}
				if b == 1 {
					if i+1 >= len(body) {
						return false
					}
					i += 2
					continue
				}
				i++
			}
			return false
		strDone:
			next = i
		default:
			return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet)
		}
		if next <= offset || next > len(body) {
			return false
		}
		if count >= prefixLen && count < minArity {
			if kind == orderedkey.KindNull {
				return false
			}
			if !orderKindsSet[count] {
				orderKinds[count] = kind
				orderKindsSet[count] = true
			} else if orderKinds[count] != kind {
				return false
			}
		}
		offset = next
		count++
	}
	return count >= minArity
}

func checkOrderedTermKeyFallback(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	body := key[1 : len(key)-1]
	var decodedStorage [storeio.IndexTermMaxKeyBytes + 32]byte
	offset := 0
	count := 0
	for offset < len(body) {
		if body[offset]&0x80 != 0 || count == storeio.IndexTermMaxComponents {
			return false
		}
		comp, _, next, err := orderedkey.DecodeComponent(decodedStorage[:0], body, offset)
		if err != nil || comp.Descending || next <= offset {
			return false
		}
		if count >= prefixLen && count < minArity {
			if comp.Kind == orderedkey.KindNull {
				return false
			}
			if !orderKindsSet[count] {
				orderKinds[count] = comp.Kind
				orderKindsSet[count] = true
			} else if orderKinds[count] != comp.Kind {
				return false
			}
		}
		offset = next
		count++
	}
	return count >= minArity
}
