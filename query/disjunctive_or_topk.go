package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/pgfts"
)

// DisjunctiveORTopKIndex evaluates cross-table disjunctive Top-K queries using
// inverted posting indexes sorted by entityRank with O(1) epoch deduplication.
type DisjunctiveORTopKIndex struct {
	cfg               pgfts.Config
	numEntities       int
	entityIDs         []uint32
	tenantIDs         []uint32
	sortKeys          []int64
	sortValid         []uint64
	residuals         []uint64
	numProfiles       int
	profileMinRank    []uint32
	profileMemberOffs []uint32
	profileMembers    []uint32
	titleIdx          recencyTermIndex
	profileIdx        recencyTermIndex
}

type DisjunctiveEntityInput struct {
	EntityID, TenantID           uint32
	LastEventAt, CreatedAt       int64
	LastEventValid, CreatedValid bool
	ResidualFlags                uint64
	Title                        string
}

type DisjunctiveProfileInput struct {
	AccountID uint32
	Name      string
}

type DisjunctiveMembershipInput struct {
	EntityID, AccountID uint32
}

type DisjunctiveTermMode uint8

const (
	DisjunctiveTermOR DisjunctiveTermMode = iota
	DisjunctiveTermAND
)

type DisjunctiveTerm struct {
	Bytes  []byte
	Prefix bool
}

type DisjunctiveQuery struct {
	TenantID                      uint32
	RequiredFlags, ForbiddenFlags uint64
	ResidualFn                    func(entityID uint32) bool
	Terms                         []DisjunctiveTerm
	Mode                          DisjunctiveTermMode
	Limit, Offset                 int
}

type DisjunctiveResult struct {
	EntityID  uint32
	SortKey   int64
	SortValid bool
	Rank      uint32
}

type DisjunctiveStats struct {
	TitleTermsMatched, TitlePostingsSeen  uint64
	ProfileTermsMatched, ProfilesExpanded uint64
	MemberEdgesSeen, MemberPrunedEarly    uint64
	DuplicatesSkipped                     uint64
}

// DisjunctiveScratch holds reusable state for 0 B/op warm calls.
type DisjunctiveScratch struct {
	RecordStats            bool
	Stats                  DisjunctiveStats
	seenEpoch, profileSeen EpochSeen
	andSeen, andCount      []uint32
	andEpoch               uint32
	andStepStamp           EpochSeen
	andCands               []uint32
	heap                   []uint32
	ranges                 []disjTermRange
	cursors                []disjPostCursor
	tsv                    pgfts.TSVector
	tmpTerms               []DisjunctiveTerm
	termBuf                []byte
}

type disjTermRange struct{ lo, hi int }
type disjPostCursor struct {
	pos, end int
	cur      uint32
}

// ErrDisjunctiveInvalidInput reports invalid build parameters.
var ErrDisjunctiveInvalidInput = errors.New("query: invalid disjunctive OR Top-K build input")

func DisjunctiveSortKey(lastEventAt int64, lastEventValid bool, createdAt int64, createdValid bool) (int64, bool) {
	return GreatestTS(lastEventAt, lastEventValid, createdAt, createdValid)
}

func DisjunctiveOutranks(aKey int64, aValid bool, aID uint32, bKey int64, bValid bool, bID uint32) bool {
	return DefaultRecencyOrder().Outranks(aKey, aValid, uint64(aID), bKey, bValid, uint64(bID))
}

type recencyTermIndex struct {
	termOffs, postOffs, postings []uint32
	termData                     []byte
}

func (idx *recencyTermIndex) numTerms() int {
	if len(idx.termOffs) <= 1 {
		return 0
	}
	return len(idx.termOffs) - 1
}
func (idx *recencyTermIndex) termBytes(ti int) []byte {
	return idx.termData[idx.termOffs[ti]:idx.termOffs[ti+1]]
}
func (idx *recencyTermIndex) termPostings(ti int) []uint32 {
	return idx.postings[idx.postOffs[ti]:idx.postOffs[ti+1]]
}
func (idx *recencyTermIndex) rangePostingCount(lo, hi int) int {
	if lo >= hi {
		return 0
	}
	return int(idx.postOffs[hi] - idx.postOffs[lo])
}
func (idx *recencyTermIndex) lookupRange(term []byte, prefix bool) (int, int) {
	n := idx.numTerms()
	if n == 0 || len(term) == 0 {
		return 0, 0
	}
	lo := sort.Search(n, func(i int) bool { return bytes.Compare(idx.termBytes(i), term) >= 0 })
	if lo >= n {
		return 0, 0
	}
	if !prefix {
		if bytes.Equal(idx.termBytes(lo), term) {
			return lo, lo + 1
		}
		return 0, 0
	}
	return lo, sort.Search(n-lo, func(j int) bool { return !bytes.HasPrefix(idx.termBytes(lo+j), term) }) + lo
}

const (
	recencyPostChunkShift = 11
	recencyPostChunkSize  = 1 << recencyPostChunkShift
	recencyPostChunkMask  = recencyPostChunkSize - 1
	disjMaxKWayCursors    = 64
)

type recencyPostNode struct{ doc, prev uint32 }
type recencyTermRef struct {
	key []byte
	id  uint32
}

type recencyTermDict struct {
	ids            bytemap.Table[uint32]
	heads, counts  []uint32
	chunks         [][]recencyPostNode
	chunkIdx, slot int
	refs           []recencyTermRef
	unsorted       bool
}

func (d *recencyTermDict) reset() {
	d.ids.Reset()
	d.heads, d.counts, d.refs = d.heads[:0], d.counts[:0], d.refs[:0]
	d.chunkIdx, d.slot, d.unsorted = 0, 0, false
}

func (d *recencyTermDict) add(term []byte, docID uint32) {
	id, inserted := d.ids.GetOrPut(term, uint32(len(d.heads)))
	var head uint32
	if !inserted {
		head = d.heads[id]
		if head != 0 {
			prev := head - 1
			last := d.chunks[prev>>recencyPostChunkShift][prev&recencyPostChunkMask].doc
			if last == docID {
				return
			}
			if docID < last {
				d.unsorted = true
			}
		}
	}
	if d.chunkIdx >= len(d.chunks) {
		d.chunks = append(d.chunks, make([]recencyPostNode, recencyPostChunkSize))
	}
	d.chunks[d.chunkIdx][d.slot] = recencyPostNode{doc: docID, prev: head}
	nid := uint32(d.chunkIdx<<recencyPostChunkShift+d.slot) + 1
	if d.slot++; d.slot == recencyPostChunkSize {
		d.slot, d.chunkIdx = 0, d.chunkIdx+1
	}
	if inserted {
		d.heads, d.counts = append(d.heads, nid), append(d.counts, 1)
	} else {
		d.heads[id], d.counts[id] = nid, d.counts[id]+1
	}
}

func (d *recencyTermDict) indexText(cfg pgfts.Config, tsv *pgfts.TSVector, text string, docID uint32) {
	if len(text) == 0 {
		return
	}
	pgfts.ToTSVectorInto(tsv, cfg, text)
	for i := range tsv.Entries {
		ent := tsv.Entries[i]
		d.add(tsv.Arena[ent.ArenaOff:ent.ArenaOff+ent.ArenaLen], docID)
	}
}

func (d *recencyTermDict) buildIndex(rankOf []uint32) recencyTermIndex {
	if d.ids.Len() == 0 {
		return recencyTermIndex{}
	}
	if cap(d.refs) < d.ids.Len() {
		d.refs = make([]recencyTermRef, 0, d.ids.Len())
	}
	refs, totalBytes, totalPosts := d.refs[:0], 0, 0
	d.ids.Iterate(func(key []byte, id uint32) bool {
		if cnt := int(d.counts[id]); cnt > 0 {
			refs = append(refs, recencyTermRef{key: key, id: id})
			totalBytes, totalPosts = totalBytes+len(key), totalPosts+cnt
		}
		return true
	})
	d.refs = refs
	if len(refs) == 0 {
		return recencyTermIndex{}
	}
	slices.SortFunc(refs, func(a, b recencyTermRef) int { return bytes.Compare(a.key, b.key) })
	termOffs, termData := make([]uint32, len(refs)+1), make([]byte, 0, totalBytes)
	postOffs, postings := make([]uint32, len(refs)+1), make([]uint32, totalPosts)
	writePos := 0
	for i, ref := range refs {
		termOffs[i], postOffs[i] = uint32(len(termData)), uint32(writePos)
		termData = append(termData, ref.key...)
		start, end, head := writePos, writePos+int(d.counts[ref.id]), d.heads[ref.id]
		for pos := end - 1; head != 0; pos-- {
			node := d.chunks[(head-1)>>recencyPostChunkShift][(head-1)&recencyPostChunkMask]
			postings[pos], head = node.doc, node.prev
		}
		list := postings[start:end]
		if d.unsorted && len(list) > 1 {
			slices.Sort(list)
			u := 0
			for j, id := range list {
				if j == 0 || id != list[j-1] {
					list[u], u = id, u+1
				}
			}
			list = list[:u]
		}
		if rankOf != nil && len(list) > 1 {
			slices.SortFunc(list, func(a, b uint32) int {
				if c := cmp.Compare(rankOf[a], rankOf[b]); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
		}
		writePos = start + len(list)
	}
	termOffs[len(refs)], postOffs[len(refs)] = uint32(len(termData)), uint32(writePos)
	return recencyTermIndex{termOffs: termOffs, termData: termData, postOffs: postOffs, postings: postings[:writePos]}
}

// BuildDisjunctiveORTopKIndex constructs an immutable pointer-free index.
func BuildDisjunctiveORTopKIndex(
	cfg pgfts.Config, entities []DisjunctiveEntityInput,
	profiles []DisjunctiveProfileInput, memberships []DisjunctiveMembershipInput,
) (*DisjunctiveORTopKIndex, error) {
	nEnt, nProf := len(entities), len(profiles)
	if uint64(nEnt) > math.MaxUint32 || uint64(nProf) > math.MaxUint32 {
		return nil, ErrDisjunctiveInvalidInput
	}
	order, sortKeys, sortValid := make([]int, nEnt), make([]int64, nEnt), make([]bool, nEnt)
	hasResidual := false
	for i := range nEnt {
		order[i] = i
		sortKeys[i], sortValid[i] = DisjunctiveSortKey(entities[i].LastEventAt, entities[i].LastEventValid, entities[i].CreatedAt, entities[i].CreatedValid)
		hasResidual = hasResidual || entities[i].ResidualFlags != 0
	}
	slices.SortFunc(order, func(a, b int) int {
		if DisjunctiveOutranks(sortKeys[a], sortValid[a], entities[a].EntityID, sortKeys[b], sortValid[b], entities[b].EntityID) {
			return -1
		}
		if DisjunctiveOutranks(sortKeys[b], sortValid[b], entities[b].EntityID, sortKeys[a], sortValid[a], entities[a].EntityID) {
			return 1
		}
		return 0
	})
	entityIDs, tenantIDs, rankedKeys := make([]uint32, nEnt), make([]uint32, nEnt), make([]int64, nEnt)
	rankedValid := make([]uint64, (nEnt+63)/64)
	var residuals []uint64
	if hasResidual {
		residuals = make([]uint64, nEnt)
	}
	entToRank := newTKU64Map(nEnt)
	var termDict recencyTermDict
	var tsv pgfts.TSVector
	for rank, orig := range order {
		e := entities[orig]
		if !entToRank.put(uint64(e.EntityID), uint32(rank), true) {
			return nil, ErrDisjunctiveInvalidInput
		}
		entityIDs[rank], tenantIDs[rank], rankedKeys[rank] = e.EntityID, e.TenantID, sortKeys[orig]
		if sortValid[orig] {
			SetBit(rankedValid, rank)
		}
		if hasResidual {
			residuals[rank] = e.ResidualFlags
		}
		termDict.indexText(cfg, &tsv, e.Title, uint32(rank))
	}
	titleIdx := termDict.buildIndex(nil)
	termDict.reset()

	acctToProf := newTKU64Map(nProf)
	for pi, p := range profiles {
		if !acctToProf.put(uint64(p.AccountID), uint32(pi), true) {
			return nil, ErrDisjunctiveInvalidInput
		}
		termDict.indexText(cfg, &tsv, p.Name, uint32(pi))
	}
	counts := make([]uint32, nProf)
	for _, m := range memberships {
		pi, okP := acctToProf.get(uint64(m.AccountID))
		_, okE := entToRank.get(uint64(m.EntityID))
		if okP && okE {
			counts[pi]++
		}
	}
	offs := make([]uint32, nProf+1)
	var total uint32
	for pi := range nProf {
		offs[pi], total = total, total+counts[pi]
	}
	offs[nProf] = total
	members := make([]uint32, total)
	copy(counts, offs[:nProf])
	for _, m := range memberships {
		pi, okP := acctToProf.get(uint64(m.AccountID))
		rank, okE := entToRank.get(uint64(m.EntityID))
		if okP && okE {
			members[counts[pi]] = rank
			counts[pi]++
		}
	}
	minRank := make([]uint32, nProf)
	writeCursor := 0
	for pi := range nProf {
		s := members[offs[pi]:offs[pi+1]]
		offs[pi] = uint32(writeCursor)
		if len(s) == 0 {
			minRank[pi] = math.MaxUint32
			continue
		}
		if len(s) > 1 {
			slices.Sort(s)
		}
		for j, r := range s {
			if j == 0 || r != s[j-1] {
				members[writeCursor], writeCursor = r, writeCursor+1
			}
		}
		minRank[pi] = members[offs[pi]]
	}
	offs[nProf] = uint32(writeCursor)
	return &DisjunctiveORTopKIndex{
		cfg: cfg, numEntities: nEnt, entityIDs: entityIDs, tenantIDs: tenantIDs,
		sortKeys: rankedKeys, sortValid: rankedValid, residuals: residuals,
		numProfiles: nProf, profileMinRank: minRank, profileMemberOffs: offs,
		profileMembers: members[:writeCursor], titleIdx: titleIdx,
		profileIdx: termDict.buildIndex(minRank),
	}, nil
}

func (idx *DisjunctiveORTopKIndex) Config() pgfts.Config { return idx.cfg }
func (idx *DisjunctiveORTopKIndex) NumEntities() int     { return idx.numEntities }
func (idx *DisjunctiveORTopKIndex) NumProfiles() int     { return idx.numProfiles }

func (idx *DisjunctiveORTopKIndex) matchesEntityPreds(rank uint32, q DisjunctiveQuery) bool {
	if idx.tenantIDs[rank] != q.TenantID {
		return false
	}
	if q.RequiredFlags != 0 || q.ForbiddenFlags != 0 {
		var flags uint64
		if len(idx.residuals) > 0 {
			flags = idx.residuals[rank]
		}
		if (flags&q.RequiredFlags) != q.RequiredFlags || (flags&q.ForbiddenFlags) != 0 {
			return false
		}
	}
	return q.ResidualFn == nil || q.ResidualFn(idx.entityIDs[rank])
}

func (sc *DisjunctiveScratch) tryAccept(idx *DisjunctiveORTopKIndex, rank uint32, maxK int, q DisjunctiveQuery, cutoff uint32) uint32 {
	if rank >= cutoff {
		return cutoff
	}
	if !sc.RecordStats {
		if !idx.matchesEntityPreds(rank, q) || !sc.seenEpoch.Mark(rank) {
			return cutoff
		}
		sc.heap, cutoff = TopKPushMaxUint32(sc.heap, maxK, rank)
		return cutoff
	}
	if !sc.seenEpoch.Mark(rank) {
		sc.Stats.DuplicatesSkipped++
		return cutoff
	}
	if !idx.matchesEntityPreds(rank, q) {
		return cutoff
	}
	sc.heap, cutoff = TopKPushMaxUint32(sc.heap, maxK, rank)
	return cutoff
}

// SearchTextTopKInto tokenizes rawQuery with pgfts and runs SearchTopKInto.
func (idx *DisjunctiveORTopKIndex) SearchTextTopKInto(
	tenantID uint32, rawQuery string, mode DisjunctiveTermMode, prefixLast bool,
	reqFlags, forbidFlags uint64, residualFn func(uint32) bool, limit, offset int,
	dst []DisjunctiveResult, sc *DisjunctiveScratch,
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
	sc.termBuf, sc.tmpTerms = sc.termBuf[:0], sc.tmpTerms[:0]
	for _, ent := range sc.tsv.Entries {
		sc.termBuf = append(sc.termBuf, sc.tsv.Arena[ent.ArenaOff:ent.ArenaOff+ent.ArenaLen]...)
		sc.tmpTerms = append(sc.tmpTerms, DisjunctiveTerm{})
	}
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
		TenantID: tenantID, RequiredFlags: reqFlags, ForbiddenFlags: forbidFlags,
		ResidualFn: residualFn, Terms: sc.tmpTerms, Mode: mode, Limit: limit, Offset: offset,
	}, dst, sc)
}

// SearchTopKInto executes the index-anchored per-branch disjunctive Top-K search.
func (idx *DisjunctiveORTopKIndex) SearchTopKInto(q DisjunctiveQuery, dst []DisjunctiveResult, sc *DisjunctiveScratch) []DisjunctiveResult {
	if idx == nil || q.Limit <= 0 || q.Offset < 0 || idx.numEntities == 0 || len(q.Terms) == 0 || q.Offset >= idx.numEntities {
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
	sc.Stats = DisjunctiveStats{}
	sc.seenEpoch.Reset(idx.numEntities)
	sc.profileSeen.Reset(idx.numProfiles)
	if cap(sc.heap) < maxK {
		sc.heap = make([]uint32, 0, maxK)
	}
	sc.heap = sc.heap[:0]

	cutoff := idx.runTitleBranch(q, maxK, math.MaxUint32, sc)
	idx.runProfileBranch(q, maxK, cutoff, sc)
	hits := sc.heap
	if len(hits) <= q.Offset {
		return dst[:0]
	}
	if len(hits) <= 16 {
		for i := 1; i < len(hits); i++ {
			v, j := hits[i], i-1
			for ; j >= 0 && hits[j] > v; j-- {
				hits[j+1] = hits[j]
			}
			hits[j+1] = v
		}
	} else {
		slices.SortFunc(hits, cmp.Compare[uint32])
	}
	outLen := min(q.Offset+q.Limit, len(hits)) - q.Offset
	if cap(dst) < outLen {
		dst = make([]DisjunctiveResult, outLen)
	} else {
		dst = dst[:outLen]
	}
	for i := range outLen {
		r := hits[q.Offset+i]
		dst[i] = DisjunctiveResult{EntityID: idx.entityIDs[r], SortKey: idx.sortKeys[r], SortValid: tkBitIsSet(idx.sortValid, r), Rank: r}
	}
	return dst
}

func (idx *DisjunctiveORTopKIndex) resolveRanges(tidx *recencyTermIndex, terms []DisjunctiveTerm, sc *DisjunctiveScratch, isAND bool) ([]disjTermRange, int, bool) {
	sc.ranges = sc.ranges[:0]
	matched := 0
	for _, t := range terms {
		lo, hi := tidx.lookupRange(t.Bytes, t.Prefix)
		if lo >= hi {
			if isAND {
				return sc.ranges[:0], 0, true
			}
			continue
		}
		sc.ranges = append(sc.ranges, disjTermRange{lo: lo, hi: hi})
		matched += hi - lo
	}
	return sc.ranges, matched, len(sc.ranges) == 0
}

func (idx *DisjunctiveORTopKIndex) runTitleBranch(q DisjunctiveQuery, maxK int, cutoff uint32, sc *DisjunctiveScratch) uint32 {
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
		var onPost func()
		if sc.RecordStats {
			onPost = func() { sc.Stats.TitlePostingsSeen++ }
		}
		idx.runRangeAND(&idx.titleIdx, ranges, idx.numEntities, sc, func(r uint32) bool { return r < cutoff }, onPost, func(r uint32) {
			cutoff = sc.tryAccept(idx, r, maxK, q, cutoff)
		})
		return cutoff
	}
	if matched == 1 {
		for _, r := range idx.titleIdx.termPostings(ranges[0].lo) {
			if r >= cutoff {
				break
			}
			if sc.RecordStats {
				sc.Stats.TitlePostingsSeen++
			}
			cutoff = sc.tryAccept(idx, r, maxK, q, cutoff)
		}
		return cutoff
	}
	if matched <= disjMaxKWayCursors {
		sc.cursors = sc.cursors[:0]
		for _, rg := range ranges {
			for ti := rg.lo; ti < rg.hi; ti++ {
				if ps, pe := int(idx.titleIdx.postOffs[ti]), int(idx.titleIdx.postOffs[ti+1]); ps < pe {
					sc.cursors = append(sc.cursors, disjPostCursor{pos: ps, end: pe, cur: idx.titleIdx.postings[ps]})
				}
			}
		}
		cursors := sc.cursors
		sift := func(i int) {
			for n := len(cursors); ; {
				l := i*2 + 1
				if l >= n {
					return
				}
				sm := l
				if r := l + 1; r < n && cursors[r].cur < cursors[l].cur {
					sm = r
				}
				if cursors[i].cur <= cursors[sm].cur {
					return
				}
				cursors[i], cursors[sm], i = cursors[sm], cursors[i], sm
			}
		}
		for i := len(cursors)/2 - 1; i >= 0; i-- {
			sift(i)
		}
		prev, hasPrev := uint32(0), false
		for len(cursors) > 0 && cursors[0].cur < cutoff {
			if minCur := cursors[0].cur; !hasPrev || minCur != prev {
				if sc.RecordStats {
					sc.Stats.TitlePostingsSeen++
				}
				cutoff, prev, hasPrev = sc.tryAccept(idx, minCur, maxK, q, cutoff), minCur, true
			}
			c := &cursors[0]
			if c.pos++; c.pos < c.end {
				c.cur = idx.titleIdx.postings[c.pos]
			} else {
				last := len(cursors) - 1
				cursors[0], cursors = cursors[last], cursors[:last]
			}
			if len(cursors) > 0 {
				sift(0)
			}
		}
		sc.cursors = cursors
		return cutoff
	}
	for _, rg := range ranges {
		for ti := rg.lo; ti < rg.hi; ti++ {
			for _, r := range idx.titleIdx.termPostings(ti) {
				if r >= cutoff {
					break
				}
				if sc.RecordStats {
					sc.Stats.TitlePostingsSeen++
				}
				cutoff = sc.tryAccept(idx, r, maxK, q, cutoff)
			}
		}
	}
	return cutoff
}

func (idx *DisjunctiveORTopKIndex) runRangeAND(inv *recencyTermIndex, ranges []disjTermRange, universe int, sc *DisjunctiveScratch, canVisit func(uint32) bool, onPosting func(), onMatch func(uint32)) {
	best, bestCnt := 0, inv.rangePostingCount(ranges[0].lo, ranges[0].hi)
	for i := 1; i < len(ranges); i++ {
		if c := inv.rangePostingCount(ranges[i].lo, ranges[i].hi); c < bestCnt {
			best, bestCnt = i, c
		}
	}
	if best != 0 {
		ranges[0], ranges[best] = ranges[best], ranges[0]
	}
	if len(sc.andSeen) < universe {
		sc.andSeen, sc.andCount, sc.andEpoch = make([]uint32, universe), make([]uint32, universe), 0
	}
	if sc.andEpoch++; sc.andEpoch == 0 {
		clear(sc.andSeen[:universe])
		clear(sc.andCount[:universe])
		sc.andEpoch = 1
	}
	sc.andStepStamp.Reset(universe)
	sc.andCands = sc.andCands[:0]
	for ti := ranges[0].lo; ti < ranges[0].hi; ti++ {
		for _, id := range inv.termPostings(ti) {
			if !canVisit(id) {
				break
			}
			if onPosting != nil {
				onPosting()
			}
			if sc.andStepStamp.Mark(id) {
				sc.andSeen[id], sc.andCount[id] = sc.andEpoch, 1
				sc.andCands = append(sc.andCands, id)
			}
		}
	}
	if len(sc.andCands) == 0 {
		return
	}
	want := uint32(len(ranges))
	for i := 1; i < len(ranges); i++ {
		sc.andStepStamp.Reset(universe)
		need, found := uint32(i), 0
		for ti := ranges[i].lo; ti < ranges[i].hi; ti++ {
			for _, id := range inv.termPostings(ti) {
				if !canVisit(id) {
					break
				}
				if onPosting != nil {
					onPosting()
				}
				if sc.andSeen[id] == sc.andEpoch && sc.andCount[id] == need && sc.andStepStamp.Mark(id) {
					sc.andCount[id], found = need+1, found+1
					if need+1 == want {
						onMatch(id)
					}
				}
			}
		}
		if found == 0 {
			return
		}
	}
}

func (idx *DisjunctiveORTopKIndex) expandProfile(pi uint32, dedup bool, q DisjunctiveQuery, maxK int, cutoff uint32, sc *DisjunctiveScratch) uint32 {
	if dedup && !sc.profileSeen.Mark(pi) {
		return cutoff
	}
	if sc.RecordStats {
		sc.Stats.ProfilesExpanded++
	}
	for _, r := range idx.profileMembers[idx.profileMemberOffs[pi]:idx.profileMemberOffs[pi+1]] {
		if r >= cutoff {
			if sc.RecordStats {
				sc.Stats.MemberPrunedEarly++
			}
			break
		}
		if sc.RecordStats {
			sc.Stats.MemberEdgesSeen++
		}
		cutoff = sc.tryAccept(idx, r, maxK, q, cutoff)
	}
	return cutoff
}

func (idx *DisjunctiveORTopKIndex) runProfileBranch(q DisjunctiveQuery, maxK int, cutoff uint32, sc *DisjunctiveScratch) uint32 {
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
		if matched == 1 {
			for _, pi := range idx.profileIdx.termPostings(ranges[0].lo) {
				if idx.profileMinRank[pi] >= cutoff {
					break
				}
				cutoff = idx.expandProfile(pi, false, q, maxK, cutoff, sc)
			}
			return cutoff
		}
		for _, rg := range ranges {
			for ti := rg.lo; ti < rg.hi; ti++ {
				for _, pi := range idx.profileIdx.termPostings(ti) {
					if idx.profileMinRank[pi] >= cutoff {
						break
					}
					cutoff = idx.expandProfile(pi, true, q, maxK, cutoff, sc)
				}
			}
		}
		return cutoff
	}
	idx.runRangeAND(&idx.profileIdx, ranges, idx.numProfiles, sc, func(pi uint32) bool { return idx.profileMinRank[pi] < cutoff }, nil, func(pi uint32) {
		cutoff = idx.expandProfile(pi, true, q, maxK, cutoff, sc)
	})
	return cutoff
}
