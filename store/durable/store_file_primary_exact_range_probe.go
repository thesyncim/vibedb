package durable

import (
	"bytes"
	"math/bits"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// AppendIndexPrefixCandidateMasks probes an ordered exact index using a
// 1..N-component equality prefix. Returned masks are a candidate superset; a
// false bound result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixCandidateMasksInto(dst, &workspace, name, prefix...)
}

// AppendIndexPrefixCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixCandidateMasks.
func (s *Snapshot) AppendIndexPrefixCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, store.IndexRange{},
	)
}

// AppendIndexPrefixRangeCandidateMasks probes an ordered exact index using an
// optional equality prefix (0..N-1 components) plus an optional scalar range on
// the next column. Returned masks are a candidate superset; a false bound
// result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &workspace, name, prefix, span,
	)
}

// AppendIndexPrefixRangeCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixRangeCandidateMasks.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, span,
	)
}

// AppendIndexPrefixCandidateMasks unions the ordered exact terms matching a
// 1..N-component equality prefix with retained private scratch.
func (s *IndexSession) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixCandidateMasksInto(
		dst, &s.workspace, name, prefix...,
	)
	s.accumulate()
	return out, bounded, err
}

// AppendIndexPrefixRangeCandidateMasks unions the ordered exact terms matching
// an optional equality prefix plus trailing scalar range with retained private
// scratch.
func (s *IndexSession) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &s.workspace, name, prefix, span,
	)
	s.accumulate()
	return out, bounded, err
}

// appendPrimaryExactRangeMasks walks only canonical terms in [lower, upper) on
// the leading column of a single-column or compound ordered exact index.
func (s *Snapshot) appendPrimaryExactRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	return s.appendPrimaryExactPrefixRangeMasks(dst, workspace, name, nil, span)
}

// appendPrimaryExactPrefixRangeMasks walks only canonical terms matching an
// optional equality prefix (0..N-1 components) and optional trailing scalar
// range [lower, upper) on the next component, resolves every term through the
// same snapshot-generation overlay rule as an equality probe, and unions its
// ordered posting masks. The resident exact leaves already persist
// prefix-compressed ordered keys, so this adds no second index copy or leaf
// grammar.
// encodePrimaryExactPrefixRangeBounds validates prefix and optional range span
// and encodes [lower, upper) into the caller's reusable buffers.
func encodePrimaryExactPrefixRangeBounds(
	prefix []vibejson.Index,
	span store.IndexRange,
	dstLower, dstUpper []byte,
	components *[store.MaxIndexColumns]storeio.IndexTermComponent,
) (lower, upper []byte, ok bool) {
	prefixLen := len(prefix)
	for i := range prefix {
		comp, cok := primaryExactComponent(prefix[i].Root().Raw())
		if !cok {
			return nil, nil, false
		}
		components[i] = comp
	}
	if span.HasLower {
		comp, cok := primaryExactComponent(span.Lower.Root().Raw())
		if !cok {
			return nil, nil, false
		}
		components[prefixLen] = comp
		if span.LowerInclusive {
			lower, ok = storeio.AppendIndexTermPrefixLower(dstLower[:0], components[:prefixLen+1])
		} else {
			lower, ok = storeio.AppendIndexTermPrefixUpper(dstLower[:0], components[:prefixLen+1])
		}
		if !ok {
			return nil, nil, false
		}
	} else if prefixLen > 0 {
		lower, ok = storeio.AppendIndexTermPrefixLower(dstLower[:0], components[:prefixLen])
		if !ok {
			return nil, nil, false
		}
	}
	if span.HasUpper {
		comp, cok := primaryExactComponent(span.Upper.Root().Raw())
		if !cok {
			return nil, nil, false
		}
		components[prefixLen] = comp
		if span.UpperInclusive {
			upper, ok = storeio.AppendIndexTermPrefixUpper(dstUpper[:0], components[:prefixLen+1])
		} else {
			upper, ok = storeio.AppendIndexTermPrefixLower(dstUpper[:0], components[:prefixLen+1])
		}
		if !ok {
			return nil, nil, false
		}
	} else if prefixLen > 0 {
		upper, ok = storeio.AppendIndexTermPrefixUpper(dstUpper[:0], components[:prefixLen])
		if !ok {
			return nil, nil, false
		}
	}
	return lower, upper, true
}

// primaryExactRangeScan runs a prefix/range exact-index union using stack state
// and methods instead of capturing closures.
type primaryExactRangeScan struct {
	snapshot      *Snapshot
	workspace     *IndexWorkspace
	epoch         *primaryExactEpoch
	resident      *primaryExactResident
	indexID       uint32
	lower, upper  []byte
	bs            *ExactPrefixBitsetScratch
	bsSlot        int
	pooledBS      bool
	acc           []store.Mask
	merge         []store.Mask
	probe         []store.Mask
	last          []byte
	terms         int
	mergeWork     int
	postingPages  int
	useBitset     bool
	allowFallback bool
	maxTerms      int // 0 = unbounded
	maxMergeWork  int // 0 = unbounded
	corrupt       bool
	workLimit     bool
	bitsetFull    bool
}

func (rs *primaryExactRangeScan) releaseBS() {
	if rs.pooledBS {
		rs.bs.releaseRangeBitset(rs.bsSlot)
		rs.pooledBS = false
	}
}

func (rs *primaryExactRangeScan) flushBitset() {
	if !rs.useBitset {
		return
	}
	rs.acc, _ = rs.bs.drain(rs.acc[:0])
	rs.useBitset = false
}

func (rs *primaryExactRangeScan) saveWorkspace() {
	rs.workspace.rangeProbe = rs.probe
	rs.workspace.rangeAcc = rs.acc
	rs.workspace.rangeMerge = rs.merge
	rs.workspace.rangeLast = rs.last
}

func (rs *primaryExactRangeScan) saveWorkLimit(dst []store.Mask) ([]store.Mask, bool, error) {
	rs.saveWorkspace()
	rs.workspace.lastProbe = IndexProbeStats{}
	rs.releaseBS()
	return dst, false, nil
}

func (rs *primaryExactRangeScan) mergeProbeIntoAcc() bool {
	if rs.maxMergeWork > 0 {
		remainingWork := rs.maxMergeWork - rs.mergeWork
		if len(rs.acc) > remainingWork || len(rs.probe) > remainingWork-len(rs.acc) {
			return false
		}
	}
	rs.mergeWork += len(rs.acc) + len(rs.probe)
	if len(rs.acc) == 0 {
		rs.acc, rs.probe = rs.probe, rs.acc[:0]
	} else {
		rs.merge = unionPrimaryExactRangeMasks(rs.merge[:0], rs.acc, rs.probe)
		rs.acc, rs.merge = rs.merge, rs.acc[:0]
	}
	return true
}

func (rs *primaryExactRangeScan) addProbeMasks() bool {
	if rs.useBitset {
		for _, m := range rs.probe {
			if rs.maxMergeWork > 0 && rs.mergeWork >= rs.maxMergeWork {
				return false
			}
			rs.mergeWork++
			if !rs.bs.add(m.Chunk, m.Bits) {
				if !rs.allowFallback {
					rs.bitsetFull = true
					return false
				}
				rs.flushBitset()
				return rs.mergeProbeIntoAcc()
			}
		}
		return true
	}
	return rs.mergeProbeIntoAcc()
}

func (rs *primaryExactRangeScan) addTerm(key []byte) (bool, error) {
	if bytes.Equal(rs.last, key) {
		return true, nil
	}
	if rs.maxTerms > 0 && rs.terms == rs.maxTerms {
		return false, nil
	}
	rs.last = append(rs.last[:0], key...)
	rs.workspace.lastProbe = IndexProbeStats{}
	var err error
	rs.probe, err = rs.snapshot.appendPrimaryExactMasksKey(
		rs.probe[:0], rs.workspace, rs.indexID, key,
	)
	if err != nil {
		return false, err
	}
	rs.postingPages += rs.workspace.lastProbe.PostingPages
	if !rs.addProbeMasks() {
		return false, nil
	}
	rs.terms++
	return true, nil
}

func (rs *primaryExactRangeScan) visitLeafMask(tileID uint32, chunk uint8, bits uint64) bool {
	if chunk != 0 || bits == 0 || bits&^rs.epoch.live.word(tileID) != 0 {
		rs.corrupt = true
		return false
	}
	if rs.maxMergeWork > 0 && rs.mergeWork >= rs.maxMergeWork {
		rs.workLimit = true
		return false
	}
	rs.mergeWork++
	if !rs.bs.add(tileID, bits) {
		rs.bitsetFull = true
		return false
	}
	return true
}

func (rs *primaryExactRangeScan) scanNoOverlay(start int) (fallbackAt int, err error) {
	fallbackAt = -1
	for at := start; at < len(rs.resident.leaves); at++ {
		leaf := &rs.resident.leaves[at]
		if len(rs.upper) != 0 && bytes.Compare(leaf.firstKey, rs.upper) >= 0 {
			break
		}
		if !rs.useBitset {
			return at, nil
		}
		startIdx, endIdx := leaf.view.RangeBounds(rs.lower, rs.upper)
		if endIdx <= startIdx {
			continue
		}
		prevTerms := rs.terms
		if rs.maxTerms > 0 {
			newTerms := endIdx - startIdx
			if startIdx == 0 && len(rs.last) != 0 && bytes.Equal(rs.last, leaf.firstKey) {
				newTerms--
			}
			if newTerms > rs.maxTerms-rs.terms {
				rs.workLimit = true
				return -1, nil
			}
			rs.terms += newTerms
		}
		rs.corrupt, rs.workLimit, rs.bitsetFull = false, false, false
		leaf.view.VisitRangeMasks(startIdx, endIdx, rs.visitLeafMask)
		if rs.corrupt {
			return -1, storeio.ErrPrimaryExactIndexCorrupt
		}
		if rs.workLimit {
			return -1, nil
		}
		if rs.bitsetFull {
			rs.terms = prevTerms
			if !rs.allowFallback {
				rs.workLimit = true
				return -1, nil
			}
			rs.flushBitset()
			return at, nil
		}
		if rs.maxTerms > 0 && at+1 < len(rs.resident.leaves) &&
			(len(rs.upper) == 0 || bytes.Compare(rs.resident.leaves[at+1].firstKey, rs.upper) < 0) {
			rs.last, _ = leaf.view.AppendKeyAt(endIdx-1, rs.last[:0])
		} else if rs.maxTerms > 0 {
			rs.last = rs.last[:0]
		}
		rs.postingPages++
	}
	return fallbackAt, nil
}

func (rs *primaryExactRangeScan) scanNoOverlayFallback(fallbackAt int) error {
	for at := fallbackAt; at < len(rs.resident.leaves); at++ {
		leaf := &rs.resident.leaves[at]
		if len(rs.upper) != 0 && bytes.Compare(leaf.firstKey, rs.upper) >= 0 {
			break
		}
		iterator := leaf.view.Range(rs.lower, rs.upper)
		leafHit := false
		firstInLeaf := true
		var lastInLeaf []byte
		for {
			key, match, next := iterator.Next()
			if !next {
				break
			}
			leafHit = true
			lastInLeaf = key
			if !firstInLeaf || !bytes.Equal(rs.last, key) {
				if rs.maxTerms > 0 && rs.terms == rs.maxTerms {
					rs.workLimit = true
					return nil
				}
				rs.terms++
			}
			firstInLeaf = false
			maskIt := match.MaskIterator()
			rs.probe = rs.probe[:0]
			for {
				tileID, mask, ok := maskIt.Next()
				if !ok {
					break
				}
				if mask.Chunk != 0 || mask.Bits == 0 ||
					mask.Bits&^rs.epoch.live.word(tileID) != 0 {
					return storeio.ErrPrimaryExactIndexCorrupt
				}
				rs.probe = append(rs.probe, store.Mask{Chunk: tileID, Bits: mask.Bits})
			}
			if len(rs.probe) == 0 {
				continue
			}
			if !rs.mergeProbeIntoAcc() {
				rs.workLimit = true
				return nil
			}
		}
		if leafHit {
			rs.last = append(rs.last[:0], lastInLeaf...)
			rs.postingPages++
		}
	}
	return nil
}

func (rs *primaryExactRangeScan) scanWithOverlay(start int) (bool, error) {
	for at := start; at < len(rs.resident.leaves); at++ {
		leaf := &rs.resident.leaves[at]
		if len(rs.upper) != 0 && bytes.Compare(leaf.firstKey, rs.upper) >= 0 {
			break
		}
		iterator := leaf.view.Range(rs.lower, rs.upper)
		for {
			key, _, next := iterator.Next()
			if !next {
				break
			}
			bounded, err := rs.addTerm(key)
			if err != nil || !bounded {
				return bounded, err
			}
		}
	}
	if rs.epoch.termRecordCount.Load() != 0 {
		for id := rs.epoch.firstTerm(rs.indexID, rs.lower); id != primaryExactNilIdx; id = rs.epoch.nextTerm(id) {
			entry := rs.epoch.termEntries.at(id)
			key := rs.epoch.termBytesFor(entry)
			if len(rs.upper) != 0 && bytes.Compare(key, rs.upper) >= 0 {
				break
			}
			if rs.resident.hasTerm(rs.snapshot.collection.storeID, key) ||
				!rs.epoch.entryVisible(entry, rs.snapshot.state.root.Generation) {
				continue
			}
			bounded, err := rs.addTerm(key)
			if err != nil || !bounded {
				return bounded, err
			}
		}
	}
	return true, nil
}

func (rs *primaryExactRangeScan) cleanupBS() {
	if !rs.pooledBS {
		rs.bs.reset()
	}
	rs.releaseBS()
}

func (rs *primaryExactRangeScan) run(dst []store.Mask, start int) ([]store.Mask, bool, error) {
	noOverlay := rs.epoch.termRecordCount.Load() == 0 && rs.epoch.tileRecordCount.Load() == 0
	if noOverlay {
		fallbackAt, err := rs.scanNoOverlay(start)
		if err != nil {
			rs.cleanupBS()
			return dst, false, err
		}
		if rs.workLimit {
			if !rs.pooledBS {
				rs.bs.reset()
			}
			return rs.saveWorkLimit(dst)
		}
		if fallbackAt >= 0 {
			if err := rs.scanNoOverlayFallback(fallbackAt); err != nil {
				rs.releaseBS()
				return dst, false, err
			}
			if rs.workLimit {
				return rs.saveWorkLimit(dst)
			}
		}
	} else {
		bounded, err := rs.scanWithOverlay(start)
		if err != nil {
			rs.saveWorkspace()
			rs.cleanupBS()
			return dst, false, err
		}
		if !bounded {
			if !rs.pooledBS {
				rs.bs.reset()
			}
			return rs.saveWorkLimit(dst)
		}
	}
	return dst, true, nil
}

func (s *Snapshot) preparePrimaryExactPrefixRange(
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
	dst []store.Mask,
) (indexID uint32, components [store.MaxIndexColumns]storeio.IndexTermComponent, lower, upper []byte, direct []store.Mask, done, bounded bool, err error) {
	workspace.lastProbe = IndexProbeStats{}
	hasRange := span.HasLower || span.HasUpper
	prefixLen := len(prefix)
	if prefixLen == 0 && !hasRange {
		return 0, components, nil, nil, dst, true, false, nil
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
	if !ok {
		return 0, components, nil, nil, dst, true, false, store.ErrIndexNotFound
	}
	if int(indexID) >= len(s.indexes) || s.indexes[indexID].N == 0 {
		return 0, components, nil, nil, dst, true, false, store.ErrIndexArity
	}
	exact := s.indexes[indexID]
	if hasRange && prefixLen >= int(exact.N) || !hasRange && prefixLen > int(exact.N) {
		return 0, components, nil, nil, dst, true, false, store.ErrIndexArity
	}
	if !hasRange && prefixLen == int(exact.N) {
		for i := range prefix {
			comp, cok := primaryExactComponent(prefix[i].Root().Raw())
			if !cok {
				return 0, components, nil, nil, dst, true, false, store.ErrIndexScalar
			}
			components[i] = comp
		}
		key, kok := storeio.AppendIndexTermKey(workspace.needle[:0], components[:prefixLen])
		if cap(key) > cap(workspace.needle) {
			workspace.needle = key
		}
		if !kok {
			return 0, components, nil, nil, dst, true, false, store.ErrIndexScalar
		}
		out, err := s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
		return 0, components, nil, nil, out, true, err == nil, err
	}
	lower, upper, ok = encodePrimaryExactPrefixRangeBounds(
		prefix, span, workspace.rangeLower, workspace.rangeUpper, &components,
	)
	if !ok {
		return 0, components, nil, nil, dst, true, false, store.ErrIndexScalar
	}
	if len(lower) != 0 {
		workspace.rangeLower = lower
	}
	if len(upper) != 0 {
		workspace.rangeUpper = upper
	}
	if len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return 0, components, nil, nil, dst, true, true, nil
	}
	return indexID, components, lower, upper, dst, false, false, nil
}

func (s *Snapshot) resolveExactPrefixEpoch(indexID uint32, lower []byte) (*primaryExactEpoch, *primaryExactResident, int, error) {
	epoch := s.epoch
	if epoch == nil {
		return nil, nil, 0, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return nil, nil, 0, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return nil, nil, 0, nil
	}
	resident := &epoch.exact[indexID]
	start := 0
	if len(lower) != 0 && len(resident.leaves) != 0 {
		start = primaryExactLeafAt(resident.leaves, lower, 0)
		if start < 0 {
			start = 0
		}
	}
	return epoch, resident, start, nil
}

func (s *Snapshot) appendPrimaryExactPrefixRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	indexID, components, lower, upper, out, done, bounded, err := s.preparePrimaryExactPrefixRange(
		workspace, name, prefix, span, dst,
	)
	if done {
		return out, bounded, err
	}
	epoch, resident, start, err := s.resolveExactPrefixEpoch(indexID, lower)
	if err != nil {
		return dst, false, err
	}
	if epoch == nil {
		return dst, true, nil
	}
	if workspace.estimating {
		covered := 0
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			it := leaf.view.Range(lower, upper)
			covered += it.Len()
		}
		if covered > primaryExactCountedTerms {
			workspace.terms = covered
			return dst, false, nil
		}
	}

	bs, bsSlot := acquireExactRangeBitset()
	rs := primaryExactRangeScan{
		snapshot:      s,
		workspace:     workspace,
		epoch:         epoch,
		resident:      resident,
		indexID:       indexID,
		lower:         lower,
		upper:         upper,
		bs:            bs,
		bsSlot:        bsSlot,
		pooledBS:      true,
		acc:           workspace.rangeAcc[:0],
		merge:         workspace.rangeMerge[:0],
		probe:         workspace.rangeProbe[:0],
		last:          workspace.rangeLast[:0],
		useBitset:     true,
		allowFallback: true,
		maxTerms:      primaryExactRangeMaxTerms,
		maxMergeWork:  primaryExactRangeMaxMaskMergeWork,
	}
	out, bounded, err = rs.run(dst, start)
	if err != nil || !bounded {
		return out, bounded, err
	}

	// Open-upper-bound soundness on compound prefix+range (e.g. a = ? AND b > ?):
	// JSON containers sort above all scalars under evalCmp, so documents with
	// matching leading scalar prefix and a container at column len(prefix) live
	// at the truncated prefix key [ver][c_0]...[c_{prefixLen-1}][0x00].
	prefixLen := len(prefix)
	if prefixLen > 0 && span.HasLower && !span.HasUpper {
		truncKey, truncOK := storeio.AppendIndexTermKey(workspace.needle[:0], components[:prefixLen])
		if cap(truncKey) > cap(workspace.needle) {
			workspace.needle = truncKey
		}
		if truncOK {
			workspace.lastProbe = IndexProbeStats{}
			rs.probe, err = s.appendPrimaryExactMasksKey(rs.probe[:0], workspace, indexID, truncKey)
			if err != nil {
				rs.releaseBS()
				return dst, false, err
			}
			if len(rs.probe) != 0 {
				if rs.terms == primaryExactRangeMaxTerms {
					return rs.saveWorkLimit(dst)
				}
				rs.postingPages += workspace.lastProbe.PostingPages
				if !rs.addProbeMasks() {
					return rs.saveWorkLimit(dst)
				}
				rs.terms++
			}
		}
	}

	rs.saveWorkspace()
	if rs.useBitset {
		out, stats := rs.bs.drain(dst)
		stats.PostingPages = rs.postingPages
		workspace.lastProbe = stats
		rs.releaseBS()
		return out, true, nil
	}
	stats := IndexProbeStats{PostingPages: rs.postingPages}
	for _, mask := range rs.acc {
		if mask.Bits == 0 {
			continue
		}
		stats.CandidateRows += uint64(bits.OnesCount64(mask.Bits))
		stats.CandidateChunks++
	}
	workspace.lastProbe = stats
	rs.releaseBS()
	return append(dst, rs.acc...), true, nil
}

func (r *primaryExactResident) hasTerm(
	storeID [16]byte,
	key []byte,
) bool {
	if r == nil || len(r.leaves) == 0 {
		return false
	}
	at := primaryExactLeafAt(r.leaves, key, 0)
	if at < 0 {
		at = 0
	}
	record := storeio.IndexTermKeyRecord{
		Canonical: key,
		RouteHash: storeio.IndexTermRouteHash(storeID, key),
	}
	for ; at < len(r.leaves); at++ {
		leaf := &r.leaves[at]
		if bytes.Compare(leaf.firstKey, key) > 0 {
			break
		}
		if _, ok := leaf.view.LookupRecord(record); ok {
			return true
		}
	}
	return false
}

func unionPrimaryExactRangeMasks(
	dst, left, right []store.Mask,
) []store.Mask {
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i].Chunk < right[j].Chunk:
			dst = append(dst, left[i])
			i++
		case left[i].Chunk > right[j].Chunk:
			dst = append(dst, right[j])
			j++
		default:
			dst = append(dst, store.Mask{
				Chunk: left[i].Chunk,
				Bits:  left[i].Bits | right[j].Bits,
			})
			i++
			j++
		}
	}
	dst = append(dst, left[i:]...)
	return append(dst, right[j:]...)
}
