package durable

import (
	"math/bits"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

func (q *orderedTopKScan) acquireBucket(bucket storeio.BucketID) (storeio.CompactPrimaryStripeView, bool, error) {
	s := q.snapshot
	state, router := s.state, s.primaryRouter
	if q.cachedValid && q.cachedBucket == bucket {
		return q.cachedStripe, true, nil
	}
	if q.cachedValid {
		q.cachedLease.Release()
		q.cachedValid = false
	}
	route, floor, ok := router.ResolveBucketFloor(bucket)
	if !ok {
		return storeio.CompactPrimaryStripeView{}, false, store.ErrMaskChunk
	}
	q.res.PrimaryBuckets++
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
		q.cachedValid = true
		q.cachedBucket = bucket
		q.cachedLease = lease
		q.cachedStripe = stripe
		return stripe, true, nil
	}
	if q.rooted {
		q.cursor.Close()
	}
	bounds := s.collection.primaryLeafBounds(state)
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	if err := storeio.InitPrimaryGraphCursor(
		&q.cursor, s.collection.cache, state.root.PrimaryRoot,
		catalogBounds, bounds, floor, nil,
	); err != nil {
		return storeio.CompactPrimaryStripeView{}, false, err
	}
	q.rooted = true
	curBucket, stripe, ok := q.cursor.CurrentUnifiedLeaf()
	if !ok || curBucket != bucket {
		return storeio.CompactPrimaryStripeView{}, false, nil
	}
	return stripe, true, nil
}

// processOrdered starts with the requested row count, then grows the
// chunk size to amortize repeated leaf reads for selective predicates.
func (q *orderedTopKScan) processOrdered(refs []orderedTopKPosting, reverse bool) (stop, sup bool, err error) {
	chunkBuf := &q.sc.chunk
	want := min(q.need, len(chunkBuf))
	idx := 0
	total := len(refs)
	for idx < total {
		if q.res.Matched >= q.need && q.prevTermValid {
			nextP := refs[idx]
			if reverse {
				nextP = refs[total-1-idx]
			}
			if nextP.termSeq != q.prevTermSeq {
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
		stop, sup, err = q.processChunk(chunkBuf[:want])
		if err != nil || !sup || stop {
			return stop, sup, err
		}
		want = min(max(4*want, 64), len(chunkBuf))
	}
	return false, true, nil
}

// processChunk groups single-bit postings by primary bucket. The local
// links recover index order after projecting each bucket once.
func (q *orderedTopKScan) processChunk(chunk []orderedTopKPosting) (stop, supported bool, err error) {
	var nextLocal [256]int16
	if ok, err := q.groupPostings(chunk, &nextLocal); err != nil || !ok {
		return false, false, err
	}
	q.sc.prepareBatch(len(chunk), len(q.leafProjKeys), q.needKeys)
	if ok, err := q.project(chunk, &nextLocal); err != nil || !ok {
		return false, false, err
	}
	return q.deliver(chunk)
}

func (q *orderedTopKScan) groupPostings(chunk []orderedTopKPosting, nextLocal *[256]int16) (bool, error) {
	sc, epoch, merged := q.sc, q.snapshot.epoch, q.merged
	// Ensure all postings in this chunk are single-bit and live; if any
	// posting has multiple bits, fall back cleanly on the rare tie path.
	// Few postings, so a linear scan beats AES map hashing.
	buckets := sc.buckets[:0]
	var lastBucket storeio.BucketID
	lastBI := -1
	var lastTileID uint32
	var lastLiveWord uint64
	hasLastTile := false
	for i := range chunk {
		p := chunk[i]
		if !merged {
			if !hasLastTile || p.tileID != lastTileID {
				lastTileID = p.tileID
				lastLiveWord = epoch.live.word(p.tileID)
				hasLastTile = true
			}
			if p.bits&^lastLiveWord != 0 {
				return false, storeio.ErrPrimaryExactIndexCorrupt
			}
		}
		if bits.OnesCount64(p.bits) != 1 {
			return false, nil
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
	return true, nil
}

func (sc *OrderedTopKScratch) prepareBatch(n, numLeafCols int, needKeys bool) {
	clear(sc.batchVals)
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
	deferredText := len(sc.buckets) != 1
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
}

func (q *orderedTopKScan) project(chunk []orderedTopKPosting, nextLocal *[256]int16) (bool, error) {
	sc, s := q.sc, q.snapshot
	buckets := sc.buckets
	deferredText := len(buckets) != 1
	leafProjKeys, needKeys := q.leafProjKeys, q.needKeys
	numLeafCols := len(leafProjKeys)
	lower, upper, lowerExclusive := q.lower, q.upper, q.lowerExclusive
	// Map each bucket's (quadrant<<6 | slot) -> local index in chunk.
	var slotToLocal [256]int16
	for bi := range buckets {
		b := &buckets[bi]
		if numLeafCols == 0 && !q.hasKeyBounds {
			for i := b.head; i >= 0; i = nextLocal[i] {
				sc.batchValid[i] = true
			}
			continue
		}
		stripe, ok, aErr := q.acquireBucket(b.bucket)
		if aErr != nil {
			return false, aErr
		}
		if !ok {
			return false, nil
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
			return false, pErr
		}
		if !allProjected {
			return false, nil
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
				if !deferredText || (cv.Kind != storeio.CompactPointString && cv.Kind != storeio.CompactPointRaw) {
					sc.batchVals[base+ci] = cv
					continue
				}
				st := uint32(len(sc.batchText))
				if cv.Kind == storeio.CompactPointString && len(cv.Raw) == 0 {
					sc.batchText = append(sc.batchText, '"')
					sc.batchText = append(sc.batchText, cv.Text...)
					sc.batchText = append(sc.batchText, '"')
				} else {
					sc.batchText = append(sc.batchText, cv.Raw...)
				}
				sc.batchSpans = append(sc.batchSpans, orderedTopKCellSpan{idx: base + ci, start: st, end: uint32(len(sc.batchText)), isStr: cv.Kind == storeio.CompactPointString})
				sc.batchVals[base+ci] = storeio.CompactPointValue{Kind: cv.Kind}
			}
		}
	}
	if deferredText {
		for _, sp := range sc.batchSpans {
			raw := sc.batchText[sp.start:sp.end:sp.end]
			sc.batchVals[sp.idx].Raw = raw
			if sp.isStr {
				sc.batchVals[sp.idx].Text = raw[1 : len(raw)-1 : len(raw)-1]
			}
		}
	}
	return true, nil
}

func (q *orderedTopKScan) deliver(chunk []orderedTopKPosting) (stop, supported bool, err error) {
	sc := q.sc
	numLeafCols, numCols := len(q.leafProjKeys), len(sc.rowVals)
	// Deliver rows in strict chunk order, stopping at need on term boundary.
	for i := range chunk {
		p := chunk[i]
		if q.prevTermValid && p.termSeq != q.prevTermSeq {
			if q.res.Matched >= q.need {
				return true, true, nil
			}
			q.termMatched = 0
		}
		q.prevTermSeq = p.termSeq
		q.prevTermValid = true
		if !sc.batchValid[i] {
			continue
		}
		q.res.Scanned++
		var key []byte
		if q.needKeys {
			key = sc.batchKeys[sc.batchKeySt[i]:sc.batchKeyEn[i]:sc.batchKeyEn[i]]
		}
		var vals []storeio.CompactPointValue
		if !q.useCovered {
			base := i * numLeafCols
			vals = sc.batchVals[base : base+numLeafCols : base+numLeafCols]
		} else {
			base := i * numLeafCols
			tIdx := int(p.termSeq - q.termSeqBase - 1)
			if tIdx < 0 || tIdx >= len(sc.termKeyOff) {
				return false, false, nil
			}
			off := sc.termKeyOff[tIdx]
			suf := sc.termKeyBuf[off : off+uint32(sc.termKeyLen[tIdx])]
			sc.coveredText = sc.coveredText[:0]
			for ci := range numCols {
				if oc := q.opts.OrderKeyCols[ci]; oc >= 0 && oc < q.orderCols {
					cv, ok := decodeOrderSuffixString(suf, oc, &sc.coveredText)
					if !ok {
						return false, false, nil
					}
					sc.rowVals[ci] = cv
				} else {
					sc.rowVals[ci] = sc.batchVals[base+sc.leafIdx[ci]]
				}
			}
			vals = sc.rowVals[:numCols:numCols]
		}
		matched, cbErr := q.onRow(key, vals)
		if cbErr != nil {
			return false, false, cbErr
		}
		if matched {
			q.res.Matched++
			q.termMatched++
			if q.res.Matched > q.need && q.termMatched > 1 {
				return false, false, nil
			}
		}
	}
	return false, true, nil
}
