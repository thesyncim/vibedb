package durable

import (
	"bytes"
	"encoding/binary"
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
	if orderCols > int(exact.N)-prefixLen {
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

	if !sc.setRange(prefix, span) {
		return OrderedTopKResult{}, nil
	}
	idxLower, idxUpper := sc.rangeLower, sc.rangeUpper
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

	q := orderedTopKScan{
		snapshot: s, sc: sc, opts: opts, indexID: indexID, merged: merged,
		startLeaf: startLeaf, endLeaf: endLeaf, prefixLen: prefixLen, orderCols: orderCols,
		need: need, lower: lower, upper: upper, lowerExclusive: lowerExclusive, onRow: onRow,
	}
	q.prepareProjection(projKeys)
	defer q.close()
	return q.visit(desc, nullsFirst, len(projKeys))
}

func (q *orderedTopKScan) visit(desc, nullsFirst bool, numCols int) (OrderedTopKResult, error) {
	sc, startLeaf, endLeaf := q.sc, q.startLeaf, q.endLeaf
	for _, key := range sc.waiting {
		if !checkOrderedTermKey(key, q.prefixLen, q.arity(), &q.orderKinds, &q.orderKindsSet) {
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
			ok, err := q.collect(startLeaf)
			if err != nil || !ok {
				return OrderedTopKResult{}, err
			}
			collected = true
			if len(sc.termRefs) == 0 {
				return OrderedTopKResult{Supported: true}, nil
			}
		} else if !q.checkRange() {
			return OrderedTopKResult{}, nil
		}
	}
	if q.snapshot.primaryRouter == nil {
		return OrderedTopKResult{}, store.ErrMaskChunk
	}
	if cap(sc.rowVals) < numCols {
		sc.rowVals = make([]storeio.CompactPointValue, numCols)
	} else {
		sc.rowVals = sc.rowVals[:numCols]
	}
	if len(q.opts.Subfields) > 0 {
		sc.maskProj.SetSubfields(q.opts.Subfields)
		defer sc.maskProj.SetSubfields(nil)
	}
	at, last, step := startLeaf, endLeaf, 1
	if desc {
		at, last, step = endLeaf, startLeaf, -1
	}
	for ; ; at += step {
		q.res.IndexLeaves++
		if !collected {
			ok, err := q.collect(at)
			if err != nil || !ok {
				return OrderedTopKResult{}, err
			}
		}
		stop, sup, err := q.processOrdered(sc.termRefs, desc)
		if err != nil || !sup {
			return OrderedTopKResult{}, err
		}
		if stop || at == last {
			break
		}
	}

	q.res.Supported = true
	return q.res, nil
}

// orderedTopKScan carries per-call validation and cursor state. Only the
// caller's scratch survives the scan.
type orderedTopKScan struct {
	snapshot                                 *Snapshot
	sc                                       *OrderedTopKScratch
	opts                                     OrderedTopKOptions
	indexID                                  uint32
	merged                                   bool
	startLeaf, endLeaf, prefixLen, orderCols int
	orderKinds                               [store.MaxIndexColumns]orderedkey.Kind
	orderKindsSet                            [store.MaxIndexColumns]bool
	allKeysChecked, uniformPrefix            bool
	uniformPrefixLen                         int
	useJoinFilter, useCovered                bool
	termSeq, termSeqBase                     uint32

	leafProjKeys                           []string
	lower, upper                           []byte
	lowerExclusive, hasKeyBounds, needKeys bool
	need                                   int
	onRow                                  func([]byte, []storeio.CompactPointValue) (bool, error)
	res                                    OrderedTopKResult
	prevTermSeq                            uint32
	prevTermValid                          bool
	termMatched                            int

	cachedValid  bool
	cachedBucket storeio.BucketID
	cachedLease  storeio.PageLease
	cachedStripe storeio.CompactPrimaryStripeView
	cursor       storeio.PrimaryGraphCursor
	rooted       bool
}

func (q *orderedTopKScan) arity() int { return q.prefixLen + q.orderCols }

func (q *orderedTopKScan) close() {
	if q.cachedValid {
		q.cachedLease.Release()
	}
	if q.rooted {
		q.cursor.Close()
	}
	clear(q.sc.leafKeys)
	clear(q.sc.rowVals)
	clear(q.sc.batchVals)
}

func (sc *OrderedTopKScratch) setRange(prefix []vibejson.Index, span store.IndexRange) bool {
	prefixLen := len(prefix)
	var ok bool
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		comp, ok := primaryExactComponent(prefix[i].Root().Raw())
		if !ok {
			return false
		}
		components[i] = comp
	}

	var idxLower, idxUpper []byte
	if span.HasLower {
		comp, ok := primaryExactComponent(span.Lower.Root().Raw())
		if !ok {
			return false
		}
		components[prefixLen] = comp
		if span.LowerInclusive {
			idxLower, ok = storeio.AppendIndexTermPrefixLower(sc.rangeLower[:0], components[:prefixLen+1])
		} else {
			idxLower, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeLower[:0], components[:prefixLen+1])
		}
		if !ok {
			return false
		}
		sc.rangeLower = idxLower
	} else {
		idxLower, ok = storeio.AppendIndexTermPrefixLower(sc.rangeLower[:0], components[:prefixLen])
		if !ok {
			return false
		}
		sc.rangeLower = idxLower
	}

	if span.HasUpper {
		comp, ok := primaryExactComponent(span.Upper.Root().Raw())
		if !ok {
			return false
		}
		components[prefixLen] = comp
		if span.UpperInclusive {
			idxUpper, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeUpper[:0], components[:prefixLen+1])
		} else {
			idxUpper, ok = storeio.AppendIndexTermPrefixLower(sc.rangeUpper[:0], components[:prefixLen+1])
		}
		if !ok {
			return false
		}
		sc.rangeUpper = idxUpper
	} else {
		idxUpper, ok = storeio.AppendIndexTermPrefixUpper(sc.rangeUpper[:0], components[:prefixLen])
		if !ok {
			return false
		}
		sc.rangeUpper = idxUpper
	}
	return true
}

func (q *orderedTopKScan) prepareProjection(projKeys []string) {
	sc, opts, orderCols := q.sc, q.opts, q.orderCols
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
	q.leafProjKeys, q.useCovered = leafProjKeys, useCovered
	q.hasKeyBounds = len(q.lower) != 0 || len(q.upper) != 0
	q.needKeys = q.hasKeyBounds && !opts.SkipPrimaryKeys
	q.useJoinFilter = opts.JoinFilter != nil && opts.JoinFilter.Active() &&
		opts.FilterOrderCol >= 0 && opts.FilterOrderCol < orderCols
}

func (q *orderedTopKScan) termPassesJoinFilter(key []byte, prefixEnd int) bool {
	sc, opts := q.sc, q.opts
	var filterDecBuf [storeio.IndexTermMaxKeyBytes + 32]byte
	if !q.useJoinFilter || prefixEnd <= 0 || 1+prefixEnd >= len(key)-1 {
		return true
	}
	suf := key[1+prefixEnd : len(key)-1]
	sc.coveredText = sc.coveredText[:0]
	if cv, fOK := decodeOrderSuffixString(suf, opts.FilterOrderCol, &sc.coveredText); fOK {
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

// checkRange validates descending order before emitting rows. Prefixes
// shared by consecutive terms only need their suffix checked.
func (q *orderedTopKScan) checkRange() bool {
	sc := q.sc
	resident := &q.snapshot.epoch.exact[q.indexID]
	prefixLen, minArity, orderCols := q.prefixLen, q.arity(), q.orderCols
	var validPrefixBuf [128]byte
	var validPrefix []byte
	uniform := true
	prefixSeen := false
	for at := q.startLeaf; at <= q.endLeaf; at++ {
		it := resident.leaves[at].view.Range(sc.rangeLower, sc.rangeUpper)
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
				ok, fallback := checkOrderedAscSuffix(key[len(validPrefix):len(key)-1], prefixLen, orderCols, &q.orderKinds, &q.orderKindsSet)
				if fallback {
					if !checkOrderedTermKeyFallback(key, prefixLen, minArity, &q.orderKinds, &q.orderKindsSet) {
						return false
					}
				} else if !ok {
					return false
				}
			} else {
				ok, prefixEnd := checkOrderedTermKeyPrefix(key, prefixLen, minArity, &q.orderKinds, &q.orderKindsSet)
				if !ok {
					return false
				}
				if prefixSeen {
					uniform = false
				}
				if prefixLen > 0 && prefixEnd > 0 && 1+prefixEnd <= len(validPrefixBuf) {
					validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
					if !prefixSeen {
						prefixSeen = true
						q.uniformPrefixLen = prefixEnd
					}
				} else {
					uniform = false
				}
			}
		}
	}
	q.allKeysChecked = true
	q.uniformPrefix = prefixSeen && uniform
	return true
}

func (q *orderedTopKScan) recordTermKey(key []byte, prefixEnd int) {
	sc := q.sc
	if !q.useCovered {
		return
	}
	suf := key[1+prefixEnd : len(key)-1]
	st := uint32(len(sc.termKeyBuf))
	sc.termKeyBuf = append(sc.termKeyBuf, suf...)
	sc.termKeyOff = append(sc.termKeyOff, st)
	sc.termKeyLen = append(sc.termKeyLen, uint16(len(suf)))
}

func (q *orderedTopKScan) resolve(key []byte, prefixEnd int) error {
	sc := q.sc
	var err error
	sc.probe, err = q.snapshot.appendPrimaryExactMasksKey(sc.probe[:0], &sc.index, q.indexID, key)
	if err != nil || len(sc.probe) == 0 {
		return err
	}
	q.termSeq++
	q.recordTermKey(key, prefixEnd)
	for _, mask := range sc.probe {
		sc.termRefs = append(sc.termRefs, orderedTopKPosting{tileID: mask.Chunk, bits: mask.Bits, termSeq: q.termSeq})
	}
	return nil
}

func (q *orderedTopKScan) resolveWaiting(key []byte) (bool, error) {
	ok, prefixEnd := checkOrderedTermKeyPrefix(key, q.prefixLen, q.arity(), &q.orderKinds, &q.orderKindsSet)
	if !ok || (q.useCovered && prefixEnd == 0) {
		return false, nil
	}
	if q.useJoinFilter && !q.termPassesJoinFilter(key, prefixEnd) {
		return true, nil
	}
	return true, q.resolve(key, prefixEnd)
}

// collect reads the postings of the terms in one index leaf's part of the
// range, in key order, into sc.termRefs. It reports false when a term
// cannot be ordered by its key.
func (q *orderedTopKScan) collect(at int) (bool, error) {
	sc, s := q.sc, q.snapshot
	epoch, indexID := s.epoch, q.indexID
	resident := &epoch.exact[indexID]
	startLeaf, endLeaf := q.startLeaf, q.endLeaf
	merged, useCovered, useJoinFilter := q.merged, q.useCovered, q.useJoinFilter
	prefixLen, minArity, orderCols := q.prefixLen, q.arity(), q.orderCols
	sc.termRefs = sc.termRefs[:0]
	sc.lastKey = sc.lastKey[:0]
	q.termSeqBase = q.termSeq
	if useCovered {
		sc.termKeyBuf = sc.termKeyBuf[:0]
		sc.termKeyOff = sc.termKeyOff[:0]
		sc.termKeyLen = sc.termKeyLen[:0]
	}
	waiting := sc.waiting
	if at > startLeaf {
		waiting = waiting[waitingTermsBefore(waiting, resident.leaves[at].firstKey):]
	}
	if at < endLeaf {
		waiting = waiting[:waitingTermsBefore(waiting, resident.leaves[at+1].firstKey)]
	}
	if at < len(resident.leaves) {
		it := resident.leaves[at].view.Range(sc.rangeLower, sc.rangeUpper)
		var validPrefixBuf [128]byte
		var validPrefix []byte
		for {
			key, match, next := it.Next()
			if !next {
				break
			}
			var prefixEnd int
			if q.allKeysChecked {
				if useCovered || useJoinFilter {
					if q.uniformPrefix {
						prefixEnd = q.uniformPrefixLen
					} else if len(validPrefix) > 0 && bytes.HasPrefix(key, validPrefix) {
						prefixEnd = len(validPrefix) - 1
					} else {
						var ok bool
						ok, prefixEnd = checkOrderedTermKeyPrefix(key, prefixLen, minArity, &q.orderKinds, &q.orderKindsSet)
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
				ok, fallback := checkOrderedAscSuffix(key[len(validPrefix):len(key)-1], prefixLen, orderCols, &q.orderKinds, &q.orderKindsSet)
				if fallback {
					if !checkOrderedTermKeyFallback(key, prefixLen, minArity, &q.orderKinds, &q.orderKindsSet) {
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
				ok, prefixEnd = checkOrderedTermKeyPrefix(key, prefixLen, minArity, &q.orderKinds, &q.orderKindsSet)
				if !ok || (useCovered && prefixEnd == 0) {
					return false, nil
				}
				if prefixLen > 0 && prefixEnd > 0 && 1+prefixEnd <= len(validPrefixBuf) {
					validPrefix = append(validPrefixBuf[:0], key[:1+prefixEnd]...)
				}
			}
			if merged {
				for len(waiting) != 0 && bytes.Compare(waiting[0], key) < 0 {
					if ok, err := q.resolveWaiting(waiting[0]); err != nil || !ok {
						return false, err
					}
					waiting = waiting[1:]
				}
				if useJoinFilter && !q.termPassesJoinFilter(key, prefixEnd) {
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
					if err := q.resolve(key, prefixEnd); err != nil {
						return false, err
					}
					continue
				}
				// No row with this term changed, so its leaf is the answer.
			} else if useJoinFilter && !q.termPassesJoinFilter(key, prefixEnd) {
				continue
			}
			lastLen := len(sc.lastKey)
			keyLen := len(key)
			if lastLen != keyLen ||
				(keyLen >= 9 && binary.LittleEndian.Uint64(sc.lastKey[keyLen-9:]) != binary.LittleEndian.Uint64(key[keyLen-9:])) ||
				(keyLen >= 2 && sc.lastKey[keyLen-2] != key[keyLen-2]) ||
				!bytes.Equal(sc.lastKey, key) {
				q.termSeq++
				sc.lastKey = append(sc.lastKey[:0], key...)
				q.recordTermKey(key, prefixEnd)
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
				sc.termRefs = append(sc.termRefs, orderedTopKPosting{
					tileID:  tileID,
					bits:    mask.Bits,
					termSeq: q.termSeq,
				})
			}
		}
	}
	for _, key := range waiting {
		if ok, err := q.resolveWaiting(key); err != nil || !ok {
			return false, err
		}
	}
	return true, nil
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
		if !resident.hasTerm(s.collection.storeID, key) &&
			epoch.entryVisible(entry, s.state.root.Generation) {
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
