package query

import (
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/pgfts"
)

func (idx *DisjunctiveORTopKIndex) isSortValid(rank uint32) bool {
	return (idx.sortValid[rank>>6] & (1 << (rank & 63))) != 0
}

func (idx *DisjunctiveORTopKIndex) matchesEntityPreds(rank uint32, tenantID, reqFlags, forbidFlags uint64, residualFn func(uint32) bool) bool {
	if uint64(idx.tenantIDs[rank]) != tenantID {
		return false
	}
	if reqFlags != 0 || forbidFlags != 0 {
		var flags uint64
		if len(idx.residuals) > 0 {
			flags = idx.residuals[rank]
		}
		if (flags&reqFlags) != reqFlags || (flags&forbidFlags) != 0 {
			return false
		}
	}
	if residualFn != nil && !residualFn(idx.entityIDs[rank]) {
		return false
	}
	return true
}

func (sc *DisjunctiveScratch) prepare(numEntities, numProfiles, heapCap int) {
	sc.Stats = DisjunctiveStats{}
	sc.seenEpoch.Reset(numEntities)
	sc.profileSeen.Reset(numProfiles)
	if cap(sc.heap) < heapCap {
		sc.heap = make([]uint32, 0, heapCap)
	} else {
		sc.heap = sc.heap[:0]
	}
}

func (sc *DisjunctiveScratch) prepareAND(numEntities int) {
	if len(sc.andSeen) < numEntities {
		sc.andSeen = make([]uint32, numEntities)
		sc.andCount = make([]uint32, numEntities)
		sc.andEpoch = 0
	}
	sc.andEpoch++
	if sc.andEpoch == 0 {
		clear(sc.andSeen[:numEntities])
		clear(sc.andCount[:numEntities])
		sc.andEpoch = 1
	}
	sc.andStepStamp.Reset(numEntities)
	sc.andCands = sc.andCands[:0]
}

func (sc *DisjunctiveScratch) tryAcceptEntity(idx *DisjunctiveORTopKIndex, rank uint32, maxK int, tenantID, reqFlags, forbidFlags uint64, residualFn func(uint32) bool, cutoff uint32) uint32 {
	if rank >= cutoff {
		return cutoff
	}
	if !sc.RecordStats {
		// Filter tenant/residual predicates before touching the 800KB+ seenEpoch
		// stamp array so rejected rows never dirty L2 cache lines.
		if !idx.matchesEntityPreds(rank, tenantID, reqFlags, forbidFlags, residualFn) {
			return cutoff
		}
		if !sc.seenEpoch.Mark(rank) {
			return cutoff
		}
		sc.heap, cutoff = TopKPushMaxUint32(sc.heap, maxK, rank)
		return cutoff
	}
	if !sc.seenEpoch.Mark(rank) {
		sc.Stats.DuplicatesSkipped++
		return cutoff
	}
	if !idx.matchesEntityPreds(rank, tenantID, reqFlags, forbidFlags, residualFn) {
		return cutoff
	}
	sc.heap, cutoff = TopKPushMaxUint32(sc.heap, maxK, rank)
	return cutoff
}

// SearchTextTopKInto tokenizes rawQuery with the index's pgfts.Config and runs
// SearchTopKInto with zero allocations on warm calls. When prefixLast is true,
// the final token in rawQuery is treated as a prefix match (token:*).
func (idx *DisjunctiveORTopKIndex) SearchTextTopKInto(
	tenantID uint32,
	rawQuery string,
	mode DisjunctiveTermMode,
	prefixLast bool,
	reqFlags uint64,
	forbidFlags uint64,
	residualFn func(uint32) bool,
	limit int,
	offset int,
	dst []DisjunctiveResult,
	sc *DisjunctiveScratch,
) []DisjunctiveResult {
	if idx == nil || limit <= 0 || offset < 0 || idx.numEntities == 0 || len(rawQuery) == 0 {
		return dst[:0]
	}
	if sc == nil {
		var local DisjunctiveScratch
		sc = &local
	}
	pgfts.ToTSVectorInto(&sc.tsv, idx.cfg, rawQuery)
	if len(sc.tsv.Entries) == 0 {
		return dst[:0]
	}
	sc.termBuf = sc.termBuf[:0]
	sc.tmpTerms = sc.tmpTerms[:0]
	for _, ent := range sc.tsv.Entries {
		off := len(sc.termBuf)
		sc.termBuf = append(sc.termBuf, sc.tsv.Arena[ent.ArenaOff:ent.ArenaOff+ent.ArenaLen]...)
		sc.tmpTerms = append(sc.tmpTerms, DisjunctiveTerm{
			Bytes: sc.termBuf[off:],
		})
	}
	// Re-slice Bytes after termBuf finished growing so no slice aliases stale backing memory.
	pos := 0
	for i, ent := range sc.tsv.Entries {
		ln := int(ent.ArenaLen)
		sc.tmpTerms[i].Bytes = sc.termBuf[pos : pos+ln]
		pos += ln
	}
	if prefixLast {
		sc.tmpTerms[len(sc.tmpTerms)-1].Prefix = true
	}
	return idx.SearchTopKInto(DisjunctiveQuery{
		TenantID:       tenantID,
		RequiredFlags:  reqFlags,
		ForbiddenFlags: forbidFlags,
		ResidualFn:     residualFn,
		Terms:          sc.tmpTerms,
		Mode:           mode,
		Limit:          limit,
		Offset:         offset,
	}, dst, sc)
}

// SearchTopKInto executes the index-anchored per-branch Top-(Limit+Offset)
// disjunctive query with exact PK deduplication and dynamic cutoff pruning.
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func (idx *DisjunctiveORTopKIndex) SearchTopKInto(
	q DisjunctiveQuery,
	dst []DisjunctiveResult,
	sc *DisjunctiveScratch,
) []DisjunctiveResult {
	if idx == nil || q.Limit <= 0 || q.Offset < 0 || idx.numEntities == 0 || len(q.Terms) == 0 {
		return dst[:0]
	}
	if q.Offset >= idx.numEntities {
		return dst[:0]
	}
	maxK := q.Limit + q.Offset
	if maxK <= 0 || maxK > idx.numEntities {
		maxK = idx.numEntities
	}
	if sc == nil {
		var local DisjunctiveScratch
		sc = &local
	}
	sc.prepare(idx.numEntities, idx.numProfiles, maxK)

	tenantID := uint64(q.TenantID)
	cutoff := uint32(math.MaxUint32)

	// Branch A: entities.title_tsv @@ q (postings pre-sorted ascending by entityRank).
	cutoff = idx.runTitleBranch(q, maxK, tenantID, cutoff, sc)

	// Branch B: EXISTS (SELECT 1 FROM memberships m JOIN profiles p ... WHERE p.name_tsv @@ q).
	// Inherits cutoff from Branch A so profiles whose remaining member entities are
	// strictly older than the K+O-th candidate stop immediately.
	idx.runProfileBranch(q, maxK, tenantID, cutoff, sc)

	// Sort accepted entityRanks ascending (exact GREATEST DESC NULLS LAST, entity_id ASC order).
	hits := sc.heap
	if len(hits) <= q.Offset {
		return dst[:0]
	}
	sortUint32Inline(hits)
	end := min(q.Offset+q.Limit, len(hits))
	outLen := end - q.Offset
	if cap(dst) < outLen {
		dst = make([]DisjunctiveResult, outLen)
	} else {
		dst = dst[:outLen]
	}
	for i := range outLen {
		r := hits[q.Offset+i]
		dst[i] = DisjunctiveResult{
			EntityID:  idx.entityIDs[r],
			SortKey:   idx.sortKeys[r],
			SortValid: idx.isSortValid(r),
			Rank:      r,
		}
	}
	return dst
}

const disjMaxKWayCursors = 64

func (idx *DisjunctiveORTopKIndex) resolveRanges(tidx *recencyTermIndex, terms []DisjunctiveTerm, sc *DisjunctiveScratch, isAND bool) (ranges []disjTermRange, matchedTerms int, impossible bool) {
	sc.ranges = sc.ranges[:0]
	for _, t := range terms {
		lo, hi := tidx.lookupRange(t.Bytes, t.Prefix)
		if lo >= hi {
			if isAND {
				return sc.ranges[:0], 0, true
			}
			continue
		}
		sc.ranges = append(sc.ranges, disjTermRange{lo: lo, hi: hi})
		matchedTerms += hi - lo
	}
	return sc.ranges, matchedTerms, len(sc.ranges) == 0
}

func (idx *DisjunctiveORTopKIndex) runTitleBranch(q DisjunctiveQuery, maxK int, tenantID uint64, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	if idx.titleIdx.numTerms() == 0 {
		return cutoff
	}
	isAND := q.Mode == DisjunctiveTermAND && len(q.Terms) > 1
	ranges, matched, impossible := idx.resolveRanges(&idx.titleIdx, q.Terms, sc, isAND)
	if impossible {
		return cutoff
	}
	if sc.RecordStats {
		sc.Stats.TitleTermsMatched += uint64(matched)
	}
	if isAND {
		return idx.runTitleAND(ranges, q, maxK, tenantID, cutoff, sc)
	}
	// Fast path: single exact term — already strictly ascending by entityRank.
	if matched == 1 {
		ti := ranges[0].lo
		posts := idx.titleIdx.termPostings(ti)
		for _, r := range posts {
			if r >= cutoff {
				break
			}
			if sc.RecordStats {
				sc.Stats.TitlePostingsSeen++
			}
			cutoff = sc.tryAcceptEntity(idx, r, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
		}
		return cutoff
	}
	// K-way ascending merge when fanout is bounded so we stop strictly at cutoff.
	if matched <= disjMaxKWayCursors {
		sc.cursors = sc.cursors[:0]
		for _, rg := range ranges {
			for ti := rg.lo; ti < rg.hi; ti++ {
				ps := int(idx.titleIdx.postOffs[ti])
				pe := int(idx.titleIdx.postOffs[ti+1])
				if ps < pe {
					sc.cursors = append(sc.cursors, disjPostCursor{
						pos: ps,
						end: pe,
						cur: idx.titleIdx.postings[ps],
					})
				}
			}
		}
		return idx.runTitleKWayOR(q, maxK, tenantID, cutoff, sc)
	}
	// Wide prefix fanout fallback: scan each list with exact early cutoff break.
	for _, rg := range ranges {
		for ti := rg.lo; ti < rg.hi; ti++ {
			for _, r := range idx.titleIdx.termPostings(ti) {
				if r >= cutoff {
					break
				}
				if sc.RecordStats {
					sc.Stats.TitlePostingsSeen++
				}
				cutoff = sc.tryAcceptEntity(idx, r, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
			}
		}
	}
	return cutoff
}

func (idx *DisjunctiveORTopKIndex) runTitleKWayOR(q DisjunctiveQuery, maxK int, tenantID uint64, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	cursors := sc.cursors
	// Build min-heap over cursor.cur.
	for i := len(cursors)/2 - 1; i >= 0; i-- {
		siftDownCursor(cursors, i)
	}
	prevRank := uint32(0)
	hasPrev := false
	for len(cursors) > 0 {
		minCur := cursors[0].cur
		if minCur >= cutoff {
			break
		}
		if !hasPrev || minCur != prevRank {
			if sc.RecordStats {
				sc.Stats.TitlePostingsSeen++
			}
			cutoff = sc.tryAcceptEntity(idx, minCur, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
			prevRank = minCur
			hasPrev = true
		}
		c := &cursors[0]
		c.pos++
		if c.pos < c.end {
			c.cur = idx.titleIdx.postings[c.pos]
			siftDownCursor(cursors, 0)
		} else {
			last := len(cursors) - 1
			cursors[0] = cursors[last]
			cursors = cursors[:last]
			if len(cursors) > 0 {
				siftDownCursor(cursors, 0)
			}
		}
	}
	sc.cursors = cursors
	return cutoff
}

func siftDownCursor(cs []disjPostCursor, i int) {
	n := len(cs)
	for {
		l := i*2 + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && cs[r].cur < cs[l].cur {
			smallest = r
		}
		if cs[i].cur <= cs[smallest].cur {
			break
		}
		cs[i], cs[smallest] = cs[smallest], cs[i]
		i = smallest
	}
}

func (idx *DisjunctiveORTopKIndex) runTitleAND(ranges []disjTermRange, q DisjunctiveQuery, maxK int, tenantID uint64, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	// Start from the term range with the fewest total postings.
	best := 0
	bestCnt := idx.titleIdx.rangePostingCount(ranges[0].lo, ranges[0].hi)
	for i := 1; i < len(ranges); i++ {
		if c := idx.titleIdx.rangePostingCount(ranges[i].lo, ranges[i].hi); c < bestCnt {
			best = i
			bestCnt = c
		}
	}
	if best != 0 {
		ranges[0], ranges[best] = ranges[best], ranges[0]
	}
	sc.prepareAND(idx.numEntities)
	for ti := ranges[0].lo; ti < ranges[0].hi; ti++ {
		for _, r := range idx.titleIdx.termPostings(ti) {
			if r >= cutoff {
				break
			}
			if sc.RecordStats {
				sc.Stats.TitlePostingsSeen++
			}
			if sc.andStepStamp.Mark(r) {
				sc.andSeen[r] = sc.andEpoch
				sc.andCount[r] = 1
				sc.andCands = append(sc.andCands, r)
			}
		}
	}
	if len(sc.andCands) == 0 {
		return cutoff
	}
	want := uint32(len(ranges))
	for i := 1; i < len(ranges); i++ {
		sc.andStepStamp.Reset(idx.numEntities)
		needPrev := uint32(i)
		found := 0
		for ti := ranges[i].lo; ti < ranges[i].hi; ti++ {
			for _, r := range idx.titleIdx.termPostings(ti) {
				if r >= cutoff {
					break
				}
				if sc.RecordStats {
					sc.Stats.TitlePostingsSeen++
				}
				if sc.andSeen[r] == sc.andEpoch && sc.andCount[r] == needPrev && sc.andStepStamp.Mark(r) {
					sc.andCount[r] = needPrev + 1
					found++
					if needPrev+1 == want {
						cutoff = sc.tryAcceptEntity(idx, r, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
					}
				}
			}
		}
		if found == 0 {
			return cutoff
		}
	}
	return cutoff
}

func (idx *DisjunctiveORTopKIndex) expandProfile(pi uint32, q DisjunctiveQuery, maxK int, tenantID uint64, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	if !sc.profileSeen.Mark(pi) {
		return cutoff
	}
	if sc.RecordStats {
		sc.Stats.ProfilesExpanded++
	}
	ms := idx.profileMembers[idx.profileMemberOffs[pi]:idx.profileMemberOffs[pi+1]]
	for _, r := range ms {
		if r >= cutoff {
			if sc.RecordStats {
				sc.Stats.MemberPrunedEarly++
			}
			break
		}
		if sc.RecordStats {
			sc.Stats.MemberEdgesSeen++
		}
		cutoff = sc.tryAcceptEntity(idx, r, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
	}
	return cutoff
}

func (idx *DisjunctiveORTopKIndex) runProfileBranch(q DisjunctiveQuery, maxK int, tenantID uint64, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	if idx.profileIdx.numTerms() == 0 || idx.numProfiles == 0 {
		return cutoff
	}
	isAND := q.Mode == DisjunctiveTermAND && len(q.Terms) > 1
	ranges, matched, impossible := idx.resolveRanges(&idx.profileIdx, q.Terms, sc, isAND)
	if impossible {
		return cutoff
	}
	if sc.RecordStats {
		sc.Stats.ProfileTermsMatched += uint64(matched)
	}
	if !isAND {
		// Fast path: single exact term — profileIdx postings are already unique and
		// sorted ascending by profileMinRank, so no profileSeen lookup is needed and
		// we stop the instant profileMinRank[pi] >= cutoff.
		if matched == 1 {
			ti := ranges[0].lo
			for _, pi := range idx.profileIdx.termPostings(ti) {
				if idx.profileMinRank[pi] >= cutoff {
					break
				}
				if sc.RecordStats {
					sc.Stats.ProfilesExpanded++
				}
				ms := idx.profileMembers[idx.profileMemberOffs[pi]:idx.profileMemberOffs[pi+1]]
				for _, r := range ms {
					if r >= cutoff {
						if sc.RecordStats {
							sc.Stats.MemberPrunedEarly++
						}
						break
					}
					if sc.RecordStats {
						sc.Stats.MemberEdgesSeen++
					}
					cutoff = sc.tryAcceptEntity(idx, r, maxK, tenantID, q.RequiredFlags, q.ForbiddenFlags, q.ResidualFn, cutoff)
				}
			}
			return cutoff
		}
		for _, rg := range ranges {
			for ti := rg.lo; ti < rg.hi; ti++ {
				for _, pi := range idx.profileIdx.termPostings(ti) {
					if idx.profileMinRank[pi] >= cutoff {
						break
					}
					cutoff = idx.expandProfile(pi, q, maxK, tenantID, cutoff, sc)
				}
			}
		}
		return cutoff
	}
	// Multi-term AND on profiles: require every term to match the same profile.
	best := 0
	bestCnt := idx.profileIdx.rangePostingCount(ranges[0].lo, ranges[0].hi)
	for i := 1; i < len(ranges); i++ {
		if c := idx.profileIdx.rangePostingCount(ranges[i].lo, ranges[i].hi); c < bestCnt {
			best = i
			bestCnt = c
		}
	}
	if best != 0 {
		ranges[0], ranges[best] = ranges[best], ranges[0]
	}
	sc.prepareAND(idx.numProfiles)
	for ti := ranges[0].lo; ti < ranges[0].hi; ti++ {
		for _, pi := range idx.profileIdx.termPostings(ti) {
			if idx.profileMinRank[pi] >= cutoff {
				break
			}
			if sc.andStepStamp.Mark(pi) {
				sc.andSeen[pi] = sc.andEpoch
				sc.andCount[pi] = 1
				sc.andCands = append(sc.andCands, pi)
			}
		}
	}
	if len(sc.andCands) == 0 {
		return cutoff
	}
	want := uint32(len(ranges))
	for i := 1; i < len(ranges); i++ {
		sc.andStepStamp.Reset(idx.numProfiles)
		needPrev := uint32(i)
		found := 0
		for ti := ranges[i].lo; ti < ranges[i].hi; ti++ {
			for _, pi := range idx.profileIdx.termPostings(ti) {
				if idx.profileMinRank[pi] >= cutoff {
					break
				}
				if sc.andSeen[pi] == sc.andEpoch && sc.andCount[pi] == needPrev && sc.andStepStamp.Mark(pi) {
					sc.andCount[pi] = needPrev + 1
					found++
					if needPrev+1 == want {
						cutoff = idx.expandProfile(pi, q, maxK, tenantID, cutoff, sc)
					}
				}
			}
		}
		if found == 0 {
			return cutoff
		}
	}
	return cutoff
}

func sortUint32Inline(s []uint32) {
	if len(s) <= 16 {
		for i := 1; i < len(s); i++ {
			v := s[i]
			j := i - 1
			for j >= 0 && s[j] > v {
				s[j+1] = s[j]
				j--
			}
			s[j+1] = v
		}
		return
	}
	slices.SortFunc(s, cmp.Compare[uint32])
}
