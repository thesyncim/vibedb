package durable

import (
	"bytes"
	"math/bits"
	"slices"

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
	head   int16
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
	batchVals  []storeio.CompactPointValue
	batchValid []bool
	batchSpans []orderedTopKCellSpan
	batchText  []byte
	batchKeys  []byte
	batchKeySt []uint32
	batchKeyEn []uint32
	rowVals    []storeio.CompactPointValue

	// Terms of rows that no index leaf holds yet, in key order.
	waiting [][]byte
	probe   []store.Mask
	index   IndexWorkspace
	chunk   [256]orderedTopKPosting
}

// OrderedTopKResult reports progress from VisitIndexPrefixOrderedTopK.
// Supported is false when any NULL/truncated/mixed-type order key,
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
// Rows and index terms that wait for the next checkpoint are read in place.
//
// Soundness guarantees (fail-closed -> Supported=false):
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
	// merged is set when terms changed since the index leaves were written.
	// Each term's postings are then resolved at the snapshot's generation.
	merged := epoch.termRecordCount.Load() != 0 || epoch.tileRecordCount.Load() != 0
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
	sc.waiting = sc.waiting[:0]
	if merged {
		sc.waiting = s.appendWaitingTerms(sc.waiting, indexID, idxLower, idxUpper)
		defer func() { clear(sc.waiting) }()
	}
	if len(resident.leaves) == 0 && len(sc.waiting) == 0 {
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
	if len(resident.leaves) != 0 {
		endLeaf = min(endLeaf, len(resident.leaves)-1)
		for endLeaf > startLeaf && bytes.Compare(resident.leaves[endLeaf].firstKey, idxUpper) >= 0 {
			endLeaf--
		}
	}

	minArity := prefixLen + orderCols
	var orderKinds [store.MaxIndexColumns]orderedkey.Kind
	var orderKindsSet [store.MaxIndexColumns]bool

	var termSeq uint32
	// collect reads the postings of the terms in one index leaf's part of the
	// range, in key order, into sc.termRefs. It reports false when a term
	// cannot be ordered by its key.
	collect := func(at int) (bool, error) {
		refs := sc.termRefs[:0]
		sc.lastKey = sc.lastKey[:0]
		waiting := sc.waiting
		if at > startLeaf {
			waiting = waiting[waitingTermsBefore(waiting, resident.leaves[at].firstKey):]
		}
		if at < endLeaf {
			waiting = waiting[:waitingTermsBefore(waiting, resident.leaves[at+1].firstKey)]
		}
		resolve := func(key []byte) error {
			var err error
			sc.probe, err = s.appendPrimaryExactMasksKey(sc.probe[:0], &sc.index, indexID, key)
			if err != nil || len(sc.probe) == 0 {
				return err
			}
			termSeq++
			for _, mask := range sc.probe {
				refs = append(refs, orderedTopKPosting{tileID: mask.Chunk, bits: mask.Bits, termSeq: termSeq})
			}
			return nil
		}
		if at < len(resident.leaves) {
			it := resident.leaves[at].view.Range(idxLower, idxUpper)
			var validPrefixBuf [128]byte
			var validPrefix []byte
			for {
				key, match, next := it.Next()
				if !next {
					break
				}
				if prefixLen > 0 && len(validPrefix) > 0 &&
					len(key) > len(validPrefix)+1 &&
					len(key) <= storeio.IndexTermMaxKeyBytes &&
					key[len(key)-1] == 0 &&
					bytes.HasPrefix(key, validPrefix) {
					if !checkOrderedTermKeyAt(key, len(validPrefix)-1, prefixLen, prefixLen, minArity, &orderKinds, &orderKindsSet) {
						return false, nil
					}
				} else {
					ok, prefixEnd := checkOrderedTermKeyPrefix(key, prefixLen, minArity, &orderKinds, &orderKindsSet)
					if !ok {
						return false, nil
					}
					if prefixLen > 0 && prefixEnd > 0 && 1+prefixEnd <= len(validPrefixBuf) {
						validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
					}
				}
				if merged {
					for len(waiting) != 0 && bytes.Compare(waiting[0], key) < 0 {
						if err := resolve(waiting[0]); err != nil {
							return false, err
						}
						waiting = waiting[1:]
					}
					// The postings of one term can fill several leaves. The
					// lookup returns all of them, so only one leaf asks.
					if at < endLeaf && bytes.Equal(key, resident.leaves[at+1].firstKey) {
						continue
					}
					hash := storeio.IndexTermRouteHash(s.collection.storeID, key)
					if epoch.mayHaveRebase.Load() || at > startLeaf && bytes.Equal(key, resident.leaves[at].firstKey) ||
						epoch.lookupTermEntry(primaryExactTermChainHash(hash, indexID), indexID, key) != primaryExactNilIdx {
						if err := resolve(key); err != nil {
							return false, err
						}
						continue
					}
					// No row with this term changed, so its leaf is the answer.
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
					if mask.Chunk != 0 || mask.Bits == 0 ||
						merged && mask.Bits&^epoch.resolveLiveWord(tileID, s.state.root.Generation, true) != 0 {
						return false, storeio.ErrPrimaryExactIndexCorrupt
					}
					refs = append(refs, orderedTopKPosting{
						tileID:  tileID,
						bits:    mask.Bits,
						termSeq: termSeq,
					})
				}
			}
		}
		for _, key := range waiting {
			if err := resolve(key); err != nil {
				return false, err
			}
		}
		sc.termRefs = refs
		return true, nil
	}

	for _, key := range sc.waiting {
		if !checkOrderedTermKey(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
			return OrderedTopKResult{}, nil
		}
	}
	// Under DESC NULLS FIRST, NULLs/truncated terms sort at the start of the
	// index range. Verify in O(index terms) (zero primary leaf pins) that no
	// term in [startLeaf..endLeaf] carries NULL or truncation in order columns.
	// When startLeaf == endLeaf (common single-leaf hot entity), validate and
	// collect termRefs in ONE single pass so we never decode the leaf twice.
	collected := false
	if desc && nullsFirst {
		if startLeaf == endLeaf {
			ok, err := collect(startLeaf)
			if err != nil || !ok {
				return OrderedTopKResult{}, err
			}
			collected = true
			if len(sc.termRefs) == 0 {
				return OrderedTopKResult{Supported: true}, nil
			}
		} else {
			for at := startLeaf; at <= endLeaf; at++ {
				it := resident.leaves[at].view.Range(idxLower, idxUpper)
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
		res.PrimaryBuckets++
		if s.live != nil || route.Ref.Generation <= state.root.Generation {
			var lease storeio.PageLease
			var err error
			if s.live != nil {
				lease, err = s.live.acquireLeaf(route)
			} else {
				lease, err = router.AcquireLeaf(s.collection.cache, route)
			}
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
		// Few postings, so a linear scan beats AES map hashing.
		buckets := sc.buckets[:0]
		var nextLocal [256]int16
		var lastBucket storeio.BucketID
		lastBI := -1
		for i := range n {
			p := chunk[i]
			if !merged && p.bits&^epoch.live.word(p.tileID) != 0 {
				return false, false, storeio.ErrPrimaryExactIndexCorrupt
			}
			if bits.OnesCount64(p.bits) != 1 {
				return false, false, nil
			}
			bucket := storeio.BucketID(p.tileID >> 2)
			quadrant := p.tileID & 3
			found := -1
			if lastBI >= 0 && lastBucket == bucket {
				found = lastBI
			} else {
				for bi := range buckets {
					if buckets[bi].bucket == bucket {
						found = bi
						break
					}
				}
			}
			if found >= 0 {
				buckets[found].mask[quadrant] |= p.bits
				nextLocal[i] = buckets[found].head
				buckets[found].head = int16(i)
				lastBI = found
				lastBucket = bucket
			} else {
				var m [4]uint64
				m[quadrant] = p.bits
				nextLocal[i] = -1
				lastBI = len(buckets)
				lastBucket = bucket
				buckets = append(buckets, orderedTopKBucket{bucket: bucket, mask: m, first: i, head: int16(i)})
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
		singleBucket := len(buckets) == 1
		if !singleBucket {
			sc.batchSpans = sc.batchSpans[:0]
			sc.batchText = sc.batchText[:0]
		}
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
			for i := b.head; i >= 0; i = nextLocal[i] {
				q := chunk[i].tileID & 3
				slotID := int(q<<6) | bits.TrailingZeros64(chunk[i].bits)
				slotToLocal[slotID] = i
			}
			stripe, ok, aErr := acquireBucket(b.bucket)
			if aErr != nil {
				return false, false, aErr
			}
			if !ok {
				return false, false, nil
			}
			var nRows int
			var allProjected bool
			var pErr error
			if s.waitingLeaf(b.bucket) {
				nRows, allProjected, pErr = s.projectWaitingLeaf(
					&stripe, b.bucket, b.mask, projKeys, lower, upper, lowerExclusive,
					!hasKeyBounds, &sc.maskProj,
				)
			} else {
				nRows, allProjected, pErr = stripe.ExtractMaskColumnsSkipKeys(
					b.mask, projKeys, lower, upper, lowerExclusive, !hasKeyBounds, &sc.maskProj,
				)
			}
			if pErr != nil {
				return false, false, pErr
			}
			if !allProjected {
				return false, false, nil
			}
			if singleBucket {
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
						sc.batchVals[base+ci] = sc.maskProj.Col(ci, ri)
					}
				}
				continue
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
		if !singleBucket {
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
	// rows!), subsequent chunks grow fast: each reads its rows' leaves again.
	chunkBuf := &sc.chunk
	processOrdered := func(refs []orderedTopKPosting, reverse bool) (stop, sup bool, err error) {
		want := min(need, len(chunkBuf))
		idx := 0
		total := len(refs)
		for idx < total {
			want = min(want, total-idx)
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
			want = min(max(4*want, 64), len(chunkBuf))
		}
		return false, true, nil
	}

	at, last, step := startLeaf, endLeaf, 1
	if desc {
		at, last, step = endLeaf, startLeaf, -1
	}
	for ; ; at += step {
		res.IndexLeaves++
		if !collected {
			ok, err := collect(at)
			if err != nil || !ok {
				return OrderedTopKResult{}, err
			}
		}
		stop, sup, err := processOrdered(sc.termRefs, desc)
		if err != nil || !sup {
			return OrderedTopKResult{}, err
		}
		if stop || at == last {
			break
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
	ok, _ := checkOrderedTermKeyPrefix(key, prefixLen, minArity, orderKinds, orderKindsSet)
	return ok
}

func checkOrderedTermKeyPrefix(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (bool, int) {
	if len(key) < 3 || len(key) > storeio.IndexTermMaxKeyBytes || key[len(key)-1] != 0 {
		return false, 0
	}
	return checkOrderedTermKeyAtTracked(key, 0, 0, prefixLen, minArity, orderKinds, orderKindsSet)
}

func checkOrderedTermKeyAt(
	key []byte,
	startOffset, startCount int,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	ok, _ := checkOrderedTermKeyAtTracked(key, startOffset, startCount, prefixLen, minArity, orderKinds, orderKindsSet)
	return ok
}

func checkOrderedTermKeyAtTracked(
	key []byte,
	offset, count int,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (bool, int) {
	body := key[1 : len(key)-1]
	prefixEnd := 0
	for offset < len(body) {
		if count == storeio.IndexTermMaxComponents {
			return false, 0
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
			if offset+3 < len(body) && body[offset+1] == 0x30 {
				hdr := body[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= len(body) || body[offset+3] == 0 {
						return false, 0
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					foundEnd := false
					for i < len(body) {
						b := body[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || body[digitsStart] < 11 || body[i-1] < 2 {
								return false, 0
							}
							next = i + 1
							foundEnd = true
							break
						}
						i++
					}
					if !foundEnd {
						return false, 0
					}
					break
				}
			}
			end, ok := orderedkey.AscendingNumberEnd(body, offset)
			if !ok {
				return false, 0
			}
			next = end
		case 0x40: // tagString (ascending): 0x00 0x00 terminates, 0x00 0xff escapes NUL
			kind = orderedkey.KindString
			i := offset + 1
			for i < len(body) {
				b := body[i]
				if b-1 >= 0x7f {
					if b != 0 {
						return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet), 0
					}
					if i+1 >= len(body) {
						return false, 0
					}
					esc := body[i+1]
					if esc == 0 {
						i += 2
						goto strDone
					}
					if esc == 0xff {
						i += 2
						continue
					}
					return false, 0
				}
				i++
			}
			return false, 0
		strDone:
			next = i
		default:
			return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet), 0
		}
		if next <= offset || next > len(body) {
			return false, 0
		}
		if count >= prefixLen && count < minArity {
			if kind == orderedkey.KindNull {
				return false, 0
			}
			if !orderKindsSet[count] {
				orderKinds[count] = kind
				orderKindsSet[count] = true
			} else if orderKinds[count] != kind {
				return false, 0
			}
		}
		offset = next
		count++
		if count == prefixLen {
			prefixEnd = offset
		}
	}
	return count >= minArity, prefixEnd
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

// appendWaitingTerms appends, in key order, the index's terms in
// [lower, upper) that the snapshot sees and that no index leaf holds. The keys
// belong to the epoch.
func (s *Snapshot) appendWaitingTerms(
	dst [][]byte, indexID uint32, lower, upper []byte,
) [][]byte {
	epoch := s.epoch
	resident := &epoch.exact[indexID]
	for id := epoch.firstTerm(indexID, lower); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
		entry := epoch.termEntries.at(id)
		key := epoch.termBytesFor(entry)
		if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
			break
		}
		if !primaryExactResidentHasTerm(resident, s.collection.storeID, key) &&
			primaryExactEntryVisible(epoch, entry, s.state.root.Generation) {
			dst = append(dst, key)
		}
	}
	return dst
}

// waitingTermsBefore counts the keys below key.
func waitingTermsBefore(keys [][]byte, key []byte) int {
	n, _ := slices.BinarySearchFunc(keys, key, bytes.Compare)
	return n
}
