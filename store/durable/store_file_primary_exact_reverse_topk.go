package durable

import (
	"bytes"
	"encoding/binary"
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
	buckets     []orderedTopKBucket
	batchVals   []storeio.CompactPointValue
	batchValid  []bool
	batchSpans  []orderedTopKCellSpan
	batchText   []byte
	batchKeys   []byte
	batchKeySt  []uint32
	batchKeyEn  []uint32
	rowVals     []storeio.CompactPointValue
	leafKeys    []string
	leafIdx     []int
	termKeyBuf  []byte
	termKeyOff  []uint32
	termKeyLen  []uint16
	coveredText []byte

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
//
// OrderedTopKOptions configures optional fast-path behaviors for
// VisitIndexPrefixOrderedTopKWithOptions. The zero value preserves the exact
// defaults of VisitIndexPrefixOrderedTopK.
type OrderedTopKOptions struct {
	// SkipPrimaryKeys tells the scanner that onRow never reads its key slice,
	// letting leaf extraction skip primary key decoding and copying whenever a
	// bucket is proven inside [lower, upper).
	SkipPrimaryKeys bool
	// OrderKeyCols optionally maps each projKeys[i] to an order-column offset
	// j in [0, orderCols), or -1 to decode from the primary leaf. When >= 0,
	// plain unescaped ascending string components (tag 0x40) are decoded from
	// the index term key instead of the primary leaf; other encodings decline
	// cleanly to Supported=false so the caller runs the general executor.
	OrderKeyCols []int
	// Subfields optionally requests extracting a single top-level JSON object
	// member for specified projKeys indices via MaskProjectScratch.SetSubfields.
	Subfields []storeio.MaskSubfieldSpec
	// JoinFilter optionally pushes a DenseDomainFilter / L1 SplitBlockBloom64
	// directly into index-term collection for FilterOrderCol (0-based within
	// [0, orderCols)). Non-matching terms are dropped before pinning any primary
	// leaf bucket or decoding payload columns.
	JoinFilter     *storeio.JoinKeyFilter
	FilterOrderCol int
}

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
	return s.VisitIndexPrefixOrderedTopKWithOptions(
		name, prefix, span, orderCols, desc, nullsFirst, projKeys, need,
		lower, upper, lowerExclusive, OrderedTopKOptions{}, sc, onRow,
	)
}

// VisitIndexPrefixOrderedTopKWithOptions is VisitIndexPrefixOrderedTopK with
// optional fast-path controls for skipping primary key copies and decoding
// index-covered order-key columns directly from the index term.
func (s *Snapshot) VisitIndexPrefixOrderedTopKWithOptions(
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
	opts OrderedTopKOptions,
	sc *OrderedTopKScratch,
	onRow func(key []byte, vals []storeio.CompactPointValue) (matched bool, err error),
) (OrderedTopKResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return OrderedTopKResult{}, ErrClosed
	}
	if sc == nil || orderCols <= 0 || len(prefix) == 0 || len(projKeys) == 0 || need <= 0 || onRow == nil {
		return OrderedTopKResult{}, nil
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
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

	// Partition projKeys into leaf-decoded columns vs index-covered order-key columns.
	useCovered := false
	leafProjKeys := projKeys
	if len(opts.OrderKeyCols) == len(projKeys) {
		for _, oc := range opts.OrderKeyCols {
			if oc >= 0 && oc < orderCols {
				useCovered = true
				break
			}
		}
	}
	if useCovered {
		sc.leafKeys = sc.leafKeys[:0]
		if cap(sc.leafIdx) < len(projKeys) {
			sc.leafIdx = make([]int, len(projKeys))
		} else {
			sc.leafIdx = sc.leafIdx[:len(projKeys)]
		}
		for i, pk := range projKeys {
			if oc := opts.OrderKeyCols[i]; oc >= 0 && oc < orderCols {
				sc.leafIdx[i] = -1
			} else {
				sc.leafIdx[i] = len(sc.leafKeys)
				sc.leafKeys = append(sc.leafKeys, pk)
			}
		}
		leafProjKeys = sc.leafKeys
	}
	numLeafCols := len(leafProjKeys)

	useJoinFilter := opts.JoinFilter != nil && opts.JoinFilter.Active() &&
		opts.FilterOrderCol >= 0 && opts.FilterOrderCol < orderCols
	var filterTextBuf [256]byte
	var filterDecBuf [storeio.IndexTermMaxKeyBytes + 32]byte
	termPassesJoinFilter := func(key []byte, prefixEnd int) bool {
		if !useJoinFilter || prefixEnd <= 0 || 1+prefixEnd >= len(key)-1 {
			return true
		}
		suf := key[1+prefixEnd : len(key)-1]
		ft := filterTextBuf[:0]
		if cv, fOK := decodeOrderSuffixString(suf, opts.FilterOrderCol, &ft); fOK {
			return opts.JoinFilter.MayContainBytes(cv.Raw)
		}
		// Fallback for numeric / general ascending components (single decode).
		off := 0
		for col := 0; col <= opts.FilterOrderCol; col++ {
			if off >= len(suf) {
				return true
			}
			comp, raw, next, err := orderedkey.DecodeComponent(filterDecBuf[:0], suf, off)
			if err != nil || next <= off {
				return true
			}
			if col == opts.FilterOrderCol {
				if comp.Kind == orderedkey.KindNumber {
					if iv, iOK := storeio.CanonicalIntValue(raw); iOK {
						return opts.JoinFilter.MayContainInt64(iv)
					}
				}
				return true
			}
			off = next
		}
		return true
	}
	var termSeq uint32
	var termSeqBase uint32
	allKeysChecked := false
	uniformPrefix := false
	uniformPrefixLen := 0
	// collect reads the postings of the terms in one index leaf's part of the
	// range, in key order, into sc.termRefs. It reports false when a term
	// cannot be ordered by its key.
	collect := func(at int) (bool, error) {
		refs := sc.termRefs[:0]
		sc.lastKey = sc.lastKey[:0]
		termSeqBase = termSeq
		if useCovered {
			sc.termKeyBuf = sc.termKeyBuf[:0]
			sc.termKeyOff = sc.termKeyOff[:0]
			sc.termKeyLen = sc.termKeyLen[:0]
		}
		recordTermKey := func(key []byte, prefixEnd int) {
			if !useCovered {
				return
			}
			suf := key[1+prefixEnd : len(key)-1]
			st := uint32(len(sc.termKeyBuf))
			sc.termKeyBuf = append(sc.termKeyBuf, suf...)
			sc.termKeyOff = append(sc.termKeyOff, st)
			sc.termKeyLen = append(sc.termKeyLen, uint16(len(suf)))
		}
		waiting := sc.waiting
		if at > startLeaf {
			waiting = waiting[waitingTermsBefore(waiting, resident.leaves[at].firstKey):]
		}
		if at < endLeaf {
			waiting = waiting[:waitingTermsBefore(waiting, resident.leaves[at+1].firstKey)]
		}
		resolve := func(key []byte, prefixEnd int) error {
			var err error
			sc.probe, err = s.appendPrimaryExactMasksKey(sc.probe[:0], &sc.index, indexID, key)
			if err != nil || len(sc.probe) == 0 {
				return err
			}
			termSeq++
			recordTermKey(key, prefixEnd)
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
				var prefixEnd int
				if allKeysChecked {
					if useCovered || useJoinFilter {
						if uniformPrefix {
							prefixEnd = uniformPrefixLen
						} else if len(validPrefix) > 0 && bytes.HasPrefix(key, validPrefix) {
							prefixEnd = len(validPrefix) - 1
						} else {
							var ok bool
							ok, prefixEnd = checkOrderedTermKeyPrefix(key, prefixLen, minArity, &orderKinds, &orderKindsSet)
							if !ok || prefixEnd == 0 {
								return false, nil
							}
							if prefixLen > 0 && 1+prefixEnd <= len(validPrefixBuf) {
								validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
							}
						}
					}
				} else if prefixLen > 0 && len(validPrefix) > 0 &&
					len(key) > len(validPrefix)+1 &&
					len(key) <= storeio.IndexTermMaxKeyBytes &&
					key[len(key)-1] == 0 &&
					bytes.HasPrefix(key, validPrefix) {
					ok, fallback := checkOrderedAscSuffix(key[len(validPrefix):len(key)-1], prefixLen, orderCols, &orderKinds, &orderKindsSet)
					if fallback {
						if !checkOrderedTermKeyFallback(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
							return false, nil
						}
						prefixEnd = len(validPrefix) - 1
					} else if !ok {
						return false, nil
					} else {
						prefixEnd = len(validPrefix) - 1
					}
				} else {
					var ok bool
					ok, prefixEnd = checkOrderedTermKeyPrefix(key, prefixLen, minArity, &orderKinds, &orderKindsSet)
					if !ok || (useCovered && prefixEnd == 0) {
						return false, nil
					}
					if prefixLen > 0 && prefixEnd > 0 && 1+prefixEnd <= len(validPrefixBuf) {
						validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
					}
				}
				if merged {
					for len(waiting) != 0 && bytes.Compare(waiting[0], key) < 0 {
						wOK, wPrefixEnd := checkOrderedTermKeyPrefix(waiting[0], prefixLen, minArity, &orderKinds, &orderKindsSet)
						if !wOK || (useCovered && wPrefixEnd == 0) {
							return false, nil
						}
						if !useJoinFilter || termPassesJoinFilter(waiting[0], wPrefixEnd) {
							if err := resolve(waiting[0], wPrefixEnd); err != nil {
								return false, err
							}
						}
						waiting = waiting[1:]
					}
					if useJoinFilter && !termPassesJoinFilter(key, prefixEnd) {
						continue
					}
					// The postings of one term can fill several leaves. The
					// lookup returns all of them, so only one leaf asks.
					if at < endLeaf && bytes.Equal(key, resident.leaves[at+1].firstKey) {
						continue
					}
					hash := storeio.IndexTermRouteHash(s.collection.storeID, key)
					if epoch.mayHaveRebase.Load() || at > startLeaf && bytes.Equal(key, resident.leaves[at].firstKey) ||
						epoch.lookupTermEntry(primaryExactTermChainHash(hash, indexID), indexID, key) != primaryExactNilIdx {
						if err := resolve(key, prefixEnd); err != nil {
							return false, err
						}
						continue
					}
					// No row with this term changed, so its leaf is the answer.
				} else if useJoinFilter && !termPassesJoinFilter(key, prefixEnd) {
					continue
				}
				lastLen := len(sc.lastKey)
				keyLen := len(key)
				if lastLen != keyLen ||
					(keyLen >= 9 && binary.LittleEndian.Uint64(sc.lastKey[keyLen-9:]) != binary.LittleEndian.Uint64(key[keyLen-9:])) ||
					(keyLen >= 2 && sc.lastKey[keyLen-2] != key[keyLen-2]) ||
					!bytes.Equal(sc.lastKey, key) {
					termSeq++
					sc.lastKey = append(sc.lastKey[:0], key...)
					recordTermKey(key, prefixEnd)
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
			wOK, wPrefixEnd := checkOrderedTermKeyPrefix(key, prefixLen, minArity, &orderKinds, &orderKindsSet)
			if !wOK || (useCovered && wPrefixEnd == 0) {
				return false, nil
			}
			if useJoinFilter && !termPassesJoinFilter(key, wPrefixEnd) {
				continue
			}
			if err := resolve(key, wPrefixEnd); err != nil {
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
			var validPrefixBuf [128]byte
			var validPrefix []byte
			uniform := true
			prefixSeen := false
			for at := startLeaf; at <= endLeaf; at++ {
				it := resident.leaves[at].view.Range(idxLower, idxUpper)
				for {
					key, _, next := it.Next()
					if !next {
						break
					}
					if prefixLen > 0 && len(validPrefix) > 0 &&
						len(key) > len(validPrefix)+1 &&
						len(key) <= storeio.IndexTermMaxKeyBytes &&
						key[len(key)-1] == 0 &&
						bytes.HasPrefix(key, validPrefix) {
						ok, fallback := checkOrderedAscSuffix(key[len(validPrefix):len(key)-1], prefixLen, orderCols, &orderKinds, &orderKindsSet)
						if fallback {
							if !checkOrderedTermKeyFallback(key, prefixLen, minArity, &orderKinds, &orderKindsSet) {
								return OrderedTopKResult{}, nil
							}
						} else if !ok {
							return OrderedTopKResult{}, nil
						}
					} else {
						ok, prefixEnd := checkOrderedTermKeyPrefix(key, prefixLen, minArity, &orderKinds, &orderKindsSet)
						if !ok {
							return OrderedTopKResult{}, nil
						}
						if prefixSeen {
							uniform = false
						}
						if prefixLen > 0 && prefixEnd > 0 && 1+prefixEnd <= len(validPrefixBuf) {
							validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
							if !prefixSeen {
								prefixSeen = true
								uniformPrefixLen = prefixEnd
							}
						} else {
							uniform = false
						}
					}
				}
			}
			allKeysChecked = true
			uniformPrefix = prefixSeen && uniform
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
	needKeys := hasKeyBounds && !opts.SkipPrimaryKeys
	if cap(sc.rowVals) < numCols {
		sc.rowVals = make([]storeio.CompactPointValue, numCols)
	} else {
		sc.rowVals = sc.rowVals[:numCols]
	}

	if len(opts.Subfields) > 0 {
		sc.maskProj.SetSubfields(opts.Subfields)
		defer sc.maskProj.SetSubfields(nil)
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
		var lastTileID uint32
		var lastLiveWord uint64
		hasLastTile := false
		for i := range n {
			p := chunk[i]
			if !merged {
				if !hasLastTile || p.tileID != lastTileID {
					lastTileID = p.tileID
					lastLiveWord = epoch.live.word(p.tileID)
					hasLastTile = true
				}
				if p.bits&^lastLiveWord != 0 {
					return false, false, storeio.ErrPrimaryExactIndexCorrupt
				}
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

		totalCells := n * numLeafCols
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
		deferredText := !singleBucket
		if needKeys {
			sc.batchKeys = sc.batchKeys[:0]
			if cap(sc.batchKeySt) < n {
				sc.batchKeySt = make([]uint32, n)
				sc.batchKeyEn = make([]uint32, n)
			} else {
				sc.batchKeySt = sc.batchKeySt[:n]
				sc.batchKeyEn = sc.batchKeyEn[:n]
			}
		}
		if deferredText {
			sc.batchSpans = sc.batchSpans[:0]
			sc.batchText = sc.batchText[:0]
		}

		// Map each bucket's (quadrant<<6 | slot) -> local index in chunk.
		var slotToLocal [256]int16
		for bi := range buckets {
			b := &buckets[bi]
			if numLeafCols == 0 && !hasKeyBounds && !needKeys {
				for i := b.head; i >= 0; i = nextLocal[i] {
					sc.batchValid[i] = true
				}
				continue
			}
			stripe, ok, aErr := acquireBucket(b.bucket)
			if aErr != nil {
				return false, false, aErr
			}
			if !ok {
				return false, false, nil
			}
			for i := b.head; i >= 0; i = nextLocal[i] {
				q := chunk[i].tileID & 3
				slotID := int(q<<6) | bits.TrailingZeros64(chunk[i].bits)
				slotToLocal[slotID] = i
			}
			var nRows int
			var allProjected bool
			var pErr error
			if s.waitingLeaf(b.bucket) {
				nRows, allProjected, pErr = s.projectWaitingLeaf(
					&stripe, b.bucket, b.mask, leafProjKeys, lower, upper, lowerExclusive,
					!needKeys, &sc.maskProj,
				)
			} else {
				nRows, allProjected, pErr = stripe.ExtractMaskColumnsSkipKeys(
					b.mask, leafProjKeys, lower, upper, lowerExclusive, !needKeys, &sc.maskProj,
				)
			}
			if pErr != nil {
				return false, false, pErr
			}
			if !allProjected {
				return false, false, nil
			}
			if !deferredText {
				for ri := range nRows {
					localIdx := int(slotToLocal[sc.maskProj.Slot(ri)])
					sc.batchValid[localIdx] = true
					if needKeys {
						k := sc.maskProj.Key(ri)
						st := uint32(len(sc.batchKeys))
						sc.batchKeys = append(sc.batchKeys, k...)
						sc.batchKeySt[localIdx] = st
						sc.batchKeyEn[localIdx] = uint32(len(sc.batchKeys))
					}
					base := localIdx * numLeafCols
					for ci := range numLeafCols {
						sc.batchVals[base+ci] = sc.maskProj.Col(ci, ri)
					}
				}
				continue
			}
			for ri := range nRows {
				localIdx := int(slotToLocal[sc.maskProj.Slot(ri)])
				sc.batchValid[localIdx] = true
				if needKeys {
					k := sc.maskProj.Key(ri)
					st := uint32(len(sc.batchKeys))
					sc.batchKeys = append(sc.batchKeys, k...)
					sc.batchKeySt[localIdx] = st
					sc.batchKeyEn[localIdx] = uint32(len(sc.batchKeys))
				}
				base := localIdx * numLeafCols
				for ci := range numLeafCols {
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
		if deferredText {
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
			if needKeys {
				key = sc.batchKeys[sc.batchKeySt[i]:sc.batchKeyEn[i]]
			}
			var vals []storeio.CompactPointValue
			if !useCovered {
				base := i * numLeafCols
				vals = sc.batchVals[base : base+numLeafCols]
			} else {
				base := i * numLeafCols
				tIdx := int(p.termSeq - termSeqBase - 1)
				if tIdx < 0 || tIdx >= len(sc.termKeyOff) {
					return false, false, nil
				}
				off := sc.termKeyOff[tIdx]
				suf := sc.termKeyBuf[off : off+uint32(sc.termKeyLen[tIdx])]
				sc.coveredText = sc.coveredText[:0]
				for ci := range numCols {
					if oc := opts.OrderKeyCols[ci]; oc >= 0 && oc < orderCols {
						cv, ok := decodeOrderSuffixString(suf, oc, &sc.coveredText)
						if !ok {
							return false, false, nil
						}
						sc.rowVals[ci] = cv
					} else {
						sc.rowVals[ci] = sc.batchVals[base+sc.leafIdx[ci]]
					}
				}
				vals = sc.rowVals
			}
			matched, cbErr := onRow(key, vals)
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
			if res.Matched >= need && prevTermValid {
				nextP := refs[idx]
				if reverse {
					nextP = refs[total-1-idx]
				}
				if nextP.termSeq != prevTermSeq {
					return true, true, nil
				}
				want = 1
			}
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

// checkOrderedAscSuffix validates the non-prefix suffix of an index key whose
// leading prefixLen components already matched validPrefix. Returns
// (ok, fallback); fallback=true delegates uncommon tags or non-ASCII strings to
// checkOrderedTermKeyFallback.
func checkOrderedAscSuffix(
	body []byte,
	prefixLen, orderCols int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (ok, fallback bool) {
	offset := 0
	count := 0
	n := len(body)
	for offset < n {
		var kind orderedkey.Kind
		var next int
		tag := body[offset]
		switch tag {
		case 0x10: // NULL
			if count < orderCols {
				return false, false
			}
			next = offset + 1
		case 0x20, 0x21: // bool
			kind = orderedkey.KindBool
			next = offset + 1
		case 0x30: // ascending number
			kind = orderedkey.KindNumber
			if offset+3 < n && body[offset+1] == 0x30 {
				hdr := body[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= n || body[offset+3] == 0 {
						return false, false
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					for i < n {
						b := body[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || body[digitsStart] < 11 || body[i-1] < 2 {
								return false, false
							}
							next = i + 1
							goto suffixHaveNext
						}
						i++
					}
					return false, false
				}
			}
			end, numOK := orderedkey.AscendingNumberEnd(body, offset)
			if !numOK {
				return false, false
			}
			next = end
		case 0x40: // ascending string
			kind = orderedkey.KindString
			i := offset + 1
			for i < n {
				b := body[i]
				if b-1 >= 0x7f {
					if b != 0 {
						return false, true
					}
					if i+1 >= n {
						return false, false
					}
					esc := body[i+1]
					if esc == 0 {
						next = i + 2
						goto suffixHaveNext
					}
					if esc == 0xff {
						i += 2
						continue
					}
					return false, false
				}
				i++
			}
			return false, false
		default:
			return false, true
		}
	suffixHaveNext:
		if next <= offset || next > n {
			return false, false
		}
		if count < orderCols {
			idx := prefixLen + count
			if !orderKindsSet[idx] {
				orderKinds[idx] = kind
				orderKindsSet[idx] = true
			} else if orderKinds[idx] != kind {
				return false, false
			}
		}
		offset = next
		count++
	}
	return count >= orderCols, false
}

// decodeOrderSuffixString extracts component targetCol (0-based within the
// post-prefix order suffix) as a plain unescaped JSON string, appending
// '"'+text+'"' to *dst. Returns ok=false for non-string, escaped, quoted, or
// control-byte strings so the caller falls back cleanly.
func decodeOrderSuffixString(suffix []byte, targetCol int, dst *[]byte) (storeio.CompactPointValue, bool) {
	offset := 0
	n := len(suffix)
	for col := 0; col <= targetCol; col++ {
		if offset >= n {
			return storeio.CompactPointValue{}, false
		}
		tag := suffix[offset]
		if col == targetCol {
			if tag != 0x40 {
				return storeio.CompactPointValue{}, false
			}
			strStart := offset + 1
			i := strStart
			for i < n {
				b := suffix[i]
				if b == 0 {
					if i+1 >= n || suffix[i+1] != 0 {
						return storeio.CompactPointValue{}, false
					}
					buf := *dst
					start := len(buf)
					buf = append(buf, '"')
					buf = append(buf, suffix[strStart:i]...)
					buf = append(buf, '"')
					*dst = buf
					raw := buf[start:]
					return storeio.CompactPointValue{
						Kind: storeio.CompactPointString,
						Text: raw[1 : len(raw)-1],
						Raw:  raw,
					}, true
				}
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return storeio.CompactPointValue{}, false
				}
				i++
			}
			return storeio.CompactPointValue{}, false
		}
		// Skip earlier component.
		switch tag {
		case 0x20, 0x21:
			offset++
		case 0x30:
			if offset+3 < n && suffix[offset+1] == 0x30 {
				hdr := suffix[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= n || suffix[offset+3] == 0 {
						return storeio.CompactPointValue{}, false
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					found := false
					for i < n {
						b := suffix[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || suffix[digitsStart] < 11 || suffix[i-1] < 2 {
								return storeio.CompactPointValue{}, false
							}
							offset = i + 1
							found = true
							break
						}
						i++
					}
					if !found {
						return storeio.CompactPointValue{}, false
					}
					continue
				}
			}
			end, ok := orderedkey.AscendingNumberEnd(suffix, offset)
			if !ok {
				return storeio.CompactPointValue{}, false
			}
			offset = end
		case 0x40:
			i := offset + 1
			found := false
			for i < n {
				b := suffix[i]
				if b == 0 {
					if i+1 >= n {
						return storeio.CompactPointValue{}, false
					}
					if suffix[i+1] == 0 {
						offset = i + 2
						found = true
						break
					}
					if suffix[i+1] == 0xff {
						i += 2
						continue
					}
					return storeio.CompactPointValue{}, false
				}
				i++
			}
			if !found {
				return storeio.CompactPointValue{}, false
			}
		default:
			return storeio.CompactPointValue{}, false
		}
	}
	return storeio.CompactPointValue{}, false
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
