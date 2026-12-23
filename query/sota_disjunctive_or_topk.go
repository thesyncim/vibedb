package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/internal/pgfts"
)

// DisjunctiveORTopKIndex evaluates cross-table disjunctive Top-K queries of the
// form:
//
//	SELECT e.entity_id, GREATEST(e.last_event_at, e.created_at)
//	FROM entities e
//	WHERE e.tenant_id = $1
//	  AND (
//	      e.title_tsv @@ q
//	      OR EXISTS (
//	          SELECT 1
//	          FROM memberships m
//	          JOIN profiles p ON p.account_id = m.account_id
//	          WHERE m.entity_id = e.entity_id AND p.name_tsv @@ q
//	      )
//	  )
//	  AND <residuals>
//	ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
//	LIMIT K OFFSET O
//
// Instead of walking entities in recency order and probing a correlated EXISTS
// subquery for every row, each branch executes anchored on its own inverted
// posting index (with exact and prefix binary-search range lookup), feeds a
// shared bounded Top-(K+O) heap with O(1) epoch-stamped entity deduplication,
// and dynamically prunes postings strictly worse than the K+O-th candidate.
//
// All sealed runtime tables are 100% pointer-free (noscan). Zero unsafe is used.
// Warm calls reusing DisjunctiveScratch execute with 0 B/op, 0 allocs/op.
type DisjunctiveORTopKIndex struct {
	cfg pgfts.Config

	numEntities int
	entityIDs   []uint32 // indexed by rank (0 = highest-ranked entity)
	tenantIDs   []uint32 // indexed by rank
	sortKeys    []int64  // indexed by rank: GREATEST(last_event_at, created_at)
	sortValid   []uint64 // bitset indexed by rank: 1 when at least one timestamp is non-null
	residuals   []uint64 // indexed by rank (optional; empty when all zero)

	numProfiles int
	// Minimum (newest) entityRank reachable from each profile (math.MaxUint32 if empty).
	profileMinRank []uint32
	// Reverse membership CSR: profileIdx -> entityRanks sorted strictly ascending (newest first).
	profileMemberOffs []uint32
	profileMembers    []uint32

	// Branch A: entities.title_tsv inverted index (postings store entityRank ascending).
	titleIdx recencyTermIndex
	// Branch B: profiles.name_tsv inverted index (postings store profileIdx sorted by
	// profileMinRank ascending so scans break immediately once profileMinRank >= cutoff).
	profileIdx recencyTermIndex
}

// DisjunctiveEntityInput describes one row of entities during index build.
type DisjunctiveEntityInput struct {
	EntityID       uint32
	TenantID       uint32
	LastEventAt    int64
	LastEventValid bool
	CreatedAt      int64
	CreatedValid   bool
	ResidualFlags  uint64
	Title          string
}

// DisjunctiveProfileInput describes one row of profiles during index build.
type DisjunctiveProfileInput struct {
	AccountID uint32
	Name      string
}

// DisjunctiveMembershipInput links one profile account_id to one entity_id.
type DisjunctiveMembershipInput struct {
	EntityID  uint32
	AccountID uint32
}

// DisjunctiveTermMode selects boolean combination for multi-term queries.
type DisjunctiveTermMode uint8

const (
	// DisjunctiveTermOR matches documents containing any query term.
	DisjunctiveTermOR DisjunctiveTermMode = iota
	// DisjunctiveTermAND matches documents containing all query terms within
	// the same entity title (Branch A) or the same profile name (Branch B).
	DisjunctiveTermAND
)

// DisjunctiveTerm represents one normalized lexeme or prefix predicate.
type DisjunctiveTerm struct {
	Bytes  []byte
	Prefix bool
}

// DisjunctiveQuery specifies one bounded disjunctive Top-K lookup.
type DisjunctiveQuery struct {
	TenantID       uint32
	RequiredFlags  uint64
	ForbiddenFlags uint64
	ResidualFn     func(entityID uint32) bool
	Terms          []DisjunctiveTerm
	Mode           DisjunctiveTermMode
	Limit          int
	Offset         int
}

// DisjunctiveResult is one ordered output row from DisjunctiveORTopKIndex.
type DisjunctiveResult struct {
	EntityID  uint32
	SortKey   int64
	SortValid bool
	Rank      uint32
}

// DisjunctiveStats records optional candidate-work counters when
// DisjunctiveScratch.RecordStats is true.
type DisjunctiveStats struct {
	TitleTermsMatched   uint64
	TitlePostingsSeen   uint64
	ProfileTermsMatched uint64
	ProfilesExpanded    uint64
	MemberEdgesSeen     uint64
	MemberPrunedEarly   uint64
	DuplicatesSkipped   uint64
}

// DisjunctiveScratch holds reusable caller-owned state so SearchTopKInto and
// SearchTextTopKInto allocate 0 B/op, 0 allocs/op on warm calls.
type DisjunctiveScratch struct {
	RecordStats bool
	Stats       DisjunctiveStats

	seenEpoch []uint32
	epoch     uint32

	profileSeen  []uint32
	profileEpoch uint32

	// Scratch for multi-term AND intersection (allocated only if needed).
	andSeen      []uint32
	andCount     []uint32
	andEpoch     uint32
	andStepStamp uint32
	andStepSeen  []uint32
	andCands     []uint32

	// Bounded max-heap of candidate entityRanks (root = worst rank in Top-M).
	heap []uint32

	// Prefix/multi-term k-way merge scratch.
	ranges  []disjTermRange
	cursors []disjPostCursor

	// Tokenization scratch for SearchTextTopKInto.
	tsv      pgfts.TSVector
	tmpTerms []DisjunctiveTerm
	termBuf  []byte
}

type disjTermRange struct {
	lo int
	hi int
}

type disjPostCursor struct {
	pos  int
	end  int
	cur  uint32
	done bool
}

// ErrDisjunctiveInvalidInput reports invalid build parameters.
var ErrDisjunctiveInvalidInput = errors.New("query: invalid disjunctive OR Top-K build input")

// DisjunctiveSortKey implements PostgreSQL GREATEST(last_event_at, created_at):
// NULL inputs are ignored, and valid=false is returned only when both are NULL.
func DisjunctiveSortKey(lastEventAt int64, lastEventValid bool, createdAt int64, createdValid bool) (key int64, valid bool) {
	if lastEventValid && createdValid {
		if lastEventAt >= createdAt {
			return lastEventAt, true
		}
		return createdAt, true
	}
	if lastEventValid {
		return lastEventAt, true
	}
	if createdValid {
		return createdAt, true
	}
	return 0, false
}

// DisjunctiveOutranks reports whether entity a strictly outranks entity b
// under GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id ASC.
func DisjunctiveOutranks(aKey int64, aValid bool, aID uint32, bKey int64, bValid bool, bID uint32) bool {
	if aValid != bValid {
		return aValid
	}
	if aValid && aKey != bKey {
		return aKey > bKey
	}
	return aID < bID
}

// recencyTermIndex is a 100% pointer-free sorted term dictionary + flat posting
// array. Posting slices are strictly ascending uint32 values (entityRank for
// entities.title_tsv, profileIdx for profiles.name_tsv).
type recencyTermIndex struct {
	termOffs []uint32 // numTerms + 1
	termData []byte   // concatenated lexically sorted terms
	postOffs []uint32 // numTerms + 1
	postings []uint32 // strictly ascending unique IDs per term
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

func (idx *recencyTermIndex) lookupRange(term []byte, prefix bool) (lo, hi int) {
	n := idx.numTerms()
	if n == 0 || len(term) == 0 {
		return 0, 0
	}
	lo = sort.Search(n, func(i int) bool {
		return bytes.Compare(idx.termBytes(i), term) >= 0
	})
	if lo >= n {
		return 0, 0
	}
	if !prefix {
		if bytes.Equal(idx.termBytes(lo), term) {
			return lo, lo + 1
		}
		return 0, 0
	}
	hi = sort.Search(n-lo, func(j int) bool {
		return !bytes.HasPrefix(idx.termBytes(lo+j), term)
	}) + lo
	return lo, hi
}

func (idx *recencyTermIndex) rangePostingCount(lo, hi int) int {
	if lo >= hi {
		return 0
	}
	return int(idx.postOffs[hi] - idx.postOffs[lo])
}

type termPostPair struct {
	termIdx int
	docID   uint32
}

// buildRecencyTermIndex seals raw (term, docID) entries into a pointer-free
// sorted dictionary with deduplicated postings per term. When rankOf is nil,
// postings are sorted ascending by docID; when non-nil, postings are sorted
// ascending by (rankOf[docID], docID) so scans can break at a rank cutoff.
func buildRecencyTermIndex(dict map[string][]uint32, rankOf []uint32) recencyTermIndex {
	if len(dict) == 0 {
		return recencyTermIndex{}
	}
	terms := make([]string, 0, len(dict))
	totalTermBytes := 0
	totalPostings := 0
	for t, list := range dict {
		if len(list) == 0 {
			continue
		}
		terms = append(terms, t)
		totalTermBytes += len(t)
		totalPostings += len(list)
	}
	if len(terms) == 0 {
		return recencyTermIndex{}
	}
	slices.Sort(terms)

	termOffs := make([]uint32, len(terms)+1)
	termData := make([]byte, 0, totalTermBytes)
	postOffs := make([]uint32, len(terms)+1)
	postings := make([]uint32, 0, totalPostings)

	for i, t := range terms {
		termOffs[i] = uint32(len(termData))
		termData = append(termData, t...)
		list := dict[t]
		// Always sort & dedup by docID first, then optionally re-order by rankOf.
		slices.Sort(list)
		u := 0
		for j, id := range list {
			if j == 0 || id != list[j-1] {
				list[u] = id
				u++
			}
		}
		list = list[:u]
		if rankOf != nil {
			slices.SortFunc(list, func(a, b uint32) int {
				ra, rb := rankOf[a], rankOf[b]
				if ra != rb {
					return cmp.Compare(ra, rb)
				}
				return cmp.Compare(a, b)
			})
		}
		postOffs[i] = uint32(len(postings))
		postings = append(postings, list...)
	}
	termOffs[len(terms)] = uint32(len(termData))
	postOffs[len(terms)] = uint32(len(postings))
	return recencyTermIndex{
		termOffs: termOffs,
		termData: termData,
		postOffs: postOffs,
		postings: postings,
	}
}

// BuildDisjunctiveORTopKIndex constructs an immutable, pointer-free
// DisjunctiveORTopKIndex over entities, profiles, and memberships using cfg for
// PostgreSQL-compatible lexeme normalization (via internal/pgfts).
func BuildDisjunctiveORTopKIndex(
	cfg pgfts.Config,
	entities []DisjunctiveEntityInput,
	profiles []DisjunctiveProfileInput,
	memberships []DisjunctiveMembershipInput,
) (*DisjunctiveORTopKIndex, error) {
	nEnt := len(entities)
	if uint64(nEnt) > math.MaxUint32 {
		return nil, ErrDisjunctiveInvalidInput
	}
	nProf := len(profiles)
	if uint64(nProf) > math.MaxUint32 {
		return nil, ErrDisjunctiveInvalidInput
	}

	// Sort entity indices by shared total order so rank 0 is always newest.
	order := make([]int, nEnt)
	sortKeys := make([]int64, nEnt)
	sortValid := make([]bool, nEnt)
	hasResidual := false
	for i := range nEnt {
		order[i] = i
		sortKeys[i], sortValid[i] = DisjunctiveSortKey(
			entities[i].LastEventAt, entities[i].LastEventValid,
			entities[i].CreatedAt, entities[i].CreatedValid,
		)
		if entities[i].ResidualFlags != 0 {
			hasResidual = true
		}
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

	entityIDs := make([]uint32, nEnt)
	tenantIDs := make([]uint32, nEnt)
	rankedKeys := make([]int64, nEnt)
	rankedValid := make([]uint64, (nEnt+63)/64)
	var residuals []uint64
	if hasResidual {
		residuals = make([]uint64, nEnt)
	}
	entityIDToRank := make(map[uint32]uint32, nEnt)
	titleDict := make(map[string][]uint32)
	var tsv pgfts.TSVector

	for rank, orig := range order {
		e := entities[orig]
		if _, dup := entityIDToRank[e.EntityID]; dup {
			return nil, ErrDisjunctiveInvalidInput
		}
		entityIDToRank[e.EntityID] = uint32(rank)
		entityIDs[rank] = e.EntityID
		tenantIDs[rank] = e.TenantID
		rankedKeys[rank] = sortKeys[orig]
		if sortValid[orig] {
			rankedValid[rank>>6] |= 1 << (uint(rank) & 63)
		}
		if hasResidual {
			residuals[rank] = e.ResidualFlags
		}
		if len(e.Title) > 0 {
			pgfts.ToTSVectorInto(&tsv, cfg, e.Title)
			for i := range tsv.Entries {
				ent := tsv.Entries[i]
				term := string(tsv.Arena[ent.ArenaOff : ent.ArenaOff+ent.ArenaLen])
				titleDict[term] = append(titleDict[term], uint32(rank))
			}
		}
	}

	accountToProf := make(map[uint32]uint32, nProf)
	profileDict := make(map[string][]uint32)
	for pi, p := range profiles {
		if _, dup := accountToProf[p.AccountID]; dup {
			return nil, ErrDisjunctiveInvalidInput
		}
		accountToProf[p.AccountID] = uint32(pi)
		if len(p.Name) > 0 {
			pgfts.ToTSVectorInto(&tsv, cfg, p.Name)
			for i := range tsv.Entries {
				ent := tsv.Entries[i]
				term := string(tsv.Arena[ent.ArenaOff : ent.ArenaOff+ent.ArenaLen])
				profileDict[term] = append(profileDict[term], uint32(pi))
			}
		}
	}

	// Build reverse membership CSR: profileIdx -> entityRanks sorted ascending (newest first).
	counts := make([]uint32, nProf)
	for _, m := range memberships {
		pi, okP := accountToProf[m.AccountID]
		_, okE := entityIDToRank[m.EntityID]
		if okP && okE {
			counts[pi]++
		}
	}
	profileMemberOffs := make([]uint32, nProf+1)
	var totalEdges uint32
	for pi := range nProf {
		profileMemberOffs[pi] = totalEdges
		totalEdges += counts[pi]
	}
	profileMemberOffs[nProf] = totalEdges
	profileMembers := make([]uint32, totalEdges)
	writePos := make([]uint32, nProf)
	copy(writePos, profileMemberOffs[:nProf])
	for _, m := range memberships {
		pi, okP := accountToProf[m.AccountID]
		rank, okE := entityIDToRank[m.EntityID]
		if okP && okE {
			pos := writePos[pi]
			profileMembers[pos] = rank
			writePos[pi] = pos + 1
		}
	}
	// Sort and deduplicate each profile's entity ranks ascending (newest first),
	// and record its minimum reachable entityRank for exact posting-list early exit.
	compact := make([]uint32, 0, totalEdges)
	newOffs := make([]uint32, nProf+1)
	profileMinRank := make([]uint32, nProf)
	for pi := range nProf {
		newOffs[pi] = uint32(len(compact))
		s := profileMembers[profileMemberOffs[pi]:profileMemberOffs[pi+1]]
		if len(s) == 0 {
			profileMinRank[pi] = math.MaxUint32
			continue
		}
		if len(s) > 1 {
			slices.Sort(s)
		}
		prev := uint32(0)
		for j, r := range s {
			if j == 0 || r != prev {
				compact = append(compact, r)
				prev = r
			}
		}
		profileMinRank[pi] = compact[newOffs[pi]]
	}
	newOffs[nProf] = uint32(len(compact))

	return &DisjunctiveORTopKIndex{
		cfg:               cfg,
		numEntities:       nEnt,
		entityIDs:         entityIDs,
		tenantIDs:         tenantIDs,
		sortKeys:          rankedKeys,
		sortValid:         rankedValid,
		residuals:         residuals,
		numProfiles:       nProf,
		profileMinRank:    profileMinRank,
		profileMemberOffs: newOffs,
		profileMembers:    compact,
		titleIdx:          buildRecencyTermIndex(titleDict, nil),
		profileIdx:        buildRecencyTermIndex(profileDict, profileMinRank),
	}, nil
}

// Config returns the pgfts text search configuration used by this index.
func (idx *DisjunctiveORTopKIndex) Config() pgfts.Config {
	return idx.cfg
}

// NumEntities returns the number of indexed entities.
func (idx *DisjunctiveORTopKIndex) NumEntities() int {
	return idx.numEntities
}

// NumProfiles returns the number of indexed profiles.
func (idx *DisjunctiveORTopKIndex) NumProfiles() int {
	return idx.numProfiles
}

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
	if len(sc.seenEpoch) < numEntities {
		sc.seenEpoch = make([]uint32, numEntities)
		sc.epoch = 0
	}
	sc.epoch++
	if sc.epoch == 0 {
		clear(sc.seenEpoch[:numEntities])
		sc.epoch = 1
	}
	if len(sc.profileSeen) < numProfiles {
		sc.profileSeen = make([]uint32, numProfiles)
		sc.profileEpoch = 0
	}
	sc.profileEpoch++
	if sc.profileEpoch == 0 {
		clear(sc.profileSeen[:numProfiles])
		sc.profileEpoch = 1
	}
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
		sc.andStepSeen = make([]uint32, numEntities)
		sc.andEpoch = 0
		sc.andStepStamp = 0
	}
	sc.andEpoch++
	if sc.andEpoch == 0 {
		clear(sc.andSeen[:numEntities])
		clear(sc.andCount[:numEntities])
		sc.andEpoch = 1
	}
	sc.andCands = sc.andCands[:0]
}

func (sc *DisjunctiveScratch) nextANDStep() uint32 {
	sc.andStepStamp++
	if sc.andStepStamp == 0 {
		clear(sc.andStepSeen)
		sc.andStepStamp = 1
	}
	return sc.andStepStamp
}

// pushRank inserts an unseen, predicate-matching entityRank into the bounded
// max-heap (root = worst rank in Top-M) and returns the updated cutoff rank
// (math.MaxUint32 until the heap reaches capacity M).
func pushRank(heap []uint32, maxK int, rank uint32) ([]uint32, uint32) {
	if len(heap) < maxK {
		heap = append(heap, rank)
		// Sift up (max-heap by rank).
		i := len(heap) - 1
		for i > 0 {
			p := (i - 1) >> 1
			if heap[p] >= heap[i] {
				break
			}
			heap[p], heap[i] = heap[i], heap[p]
			i = p
		}
		if len(heap) == maxK {
			return heap, heap[0]
		}
		return heap, math.MaxUint32
	}
	if rank >= heap[0] {
		return heap, heap[0]
	}
	heap[0] = rank
	// Sift down (max-heap by rank).
	i := 0
	n := len(heap)
	for {
		l := i*2 + 1
		if l >= n {
			break
		}
		largest := l
		if r := l + 1; r < n && heap[r] > heap[l] {
			largest = r
		}
		if heap[i] >= heap[largest] {
			break
		}
		heap[i], heap[largest] = heap[largest], heap[i]
		i = largest
	}
	return heap, heap[0]
}

func (sc *DisjunctiveScratch) tryAcceptEntity(idx *DisjunctiveORTopKIndex, rank uint32, maxK int, tenantID, reqFlags, forbidFlags uint64, residualFn func(uint32) bool, cutoff uint32) uint32 {
	if rank >= cutoff {
		return cutoff
	}
	if sc.seenEpoch[rank] == sc.epoch {
		if sc.RecordStats {
			sc.Stats.DuplicatesSkipped++
		}
		return cutoff
	}
	sc.seenEpoch[rank] = sc.epoch
	if !idx.matchesEntityPreds(rank, tenantID, reqFlags, forbidFlags, residualFn) {
		return cutoff
	}
	sc.heap, cutoff = pushRank(sc.heap, maxK, rank)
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
	step := sc.nextANDStep()
	for ti := ranges[0].lo; ti < ranges[0].hi; ti++ {
		for _, r := range idx.titleIdx.termPostings(ti) {
			if r >= cutoff {
				break
			}
			if sc.RecordStats {
				sc.Stats.TitlePostingsSeen++
			}
			if sc.andStepSeen[r] != step {
				sc.andStepSeen[r] = step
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
		step = sc.nextANDStep()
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
				if sc.andSeen[r] == sc.andEpoch && sc.andCount[r] == needPrev && sc.andStepSeen[r] != step {
					sc.andStepSeen[r] = step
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
	if sc.profileSeen[pi] == sc.profileEpoch {
		return cutoff
	}
	sc.profileSeen[pi] = sc.profileEpoch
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
	step := sc.nextANDStep()
	for ti := ranges[0].lo; ti < ranges[0].hi; ti++ {
		for _, pi := range idx.profileIdx.termPostings(ti) {
			if idx.profileMinRank[pi] >= cutoff {
				break
			}
			if sc.andStepSeen[pi] != step {
				sc.andStepSeen[pi] = step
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
		step = sc.nextANDStep()
		needPrev := uint32(i)
		found := 0
		for ti := ranges[i].lo; ti < ranges[i].hi; ti++ {
			for _, pi := range idx.profileIdx.termPostings(ti) {
				if idx.profileMinRank[pi] >= cutoff {
					break
				}
				if sc.andSeen[pi] == sc.andEpoch && sc.andCount[pi] == needPrev && sc.andStepSeen[pi] != step {
					sc.andStepSeen[pi] = step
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
