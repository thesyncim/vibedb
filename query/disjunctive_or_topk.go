package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/internal/bytemap"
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

	seenEpoch   EpochSeen
	profileSeen EpochSeen

	// Scratch for multi-term AND intersection (allocated only if needed).
	andSeen      []uint32
	andCount     []uint32
	andEpoch     uint32
	andStepStamp EpochSeen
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
	pos int
	end int
	cur uint32
}

// ErrDisjunctiveInvalidInput reports invalid build parameters.
var ErrDisjunctiveInvalidInput = errors.New("query: invalid disjunctive OR Top-K build input")

// DisjunctiveSortKey implements PostgreSQL GREATEST(last_event_at, created_at):
// NULL inputs are ignored, and valid=false is returned only when both are NULL.
func DisjunctiveSortKey(lastEventAt int64, lastEventValid bool, createdAt int64, createdValid bool) (key int64, valid bool) {
	return GreatestTS(lastEventAt, lastEventValid, createdAt, createdValid)
}

// DisjunctiveOutranks reports whether entity a strictly outranks entity b
// under GREATEST(last_event_at, created_at) DESC NULLS LAST, entity_id ASC.
func DisjunctiveOutranks(aKey int64, aValid bool, aID uint32, bKey int64, bValid bool, bID uint32) bool {
	return DefaultRecencyOrder().Outranks(aKey, aValid, uint64(aID), bKey, bValid, uint64(bID))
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

type recencyTermRef struct {
	key []byte
	id  uint32
}

const (
	recencyPostChunkShift = 11
	recencyPostChunkSize  = 1 << recencyPostChunkShift
	recencyPostChunkMask  = recencyPostChunkSize - 1
)

type recencyPostNode struct {
	doc  uint32
	prev uint32
}

type recencyTermDict struct {
	ids      bytemap.Table[uint32]
	heads    []uint32 // tail index + 1 into chunks (0 = empty)
	counts   []uint32 // posting count per term
	chunks   [][]recencyPostNode
	chunkIdx int
	slot     int
	refs     []recencyTermRef
	unsorted bool
}

func (d *recencyTermDict) reset() {
	d.ids.Reset()
	d.heads = d.heads[:0]
	d.counts = d.counts[:0]
	d.chunkIdx = 0
	d.slot = 0
	d.refs = d.refs[:0]
	d.unsorted = false
}

func (d *recencyTermDict) appendNode(docID, prev uint32) uint32 {
	if d.chunkIdx >= len(d.chunks) {
		d.chunks = append(d.chunks, make([]recencyPostNode, recencyPostChunkSize))
	}
	c := d.chunks[d.chunkIdx]
	c[d.slot] = recencyPostNode{doc: docID, prev: prev}
	id := uint32(d.chunkIdx<<recencyPostChunkShift+d.slot) + 1
	d.slot++
	if d.slot == recencyPostChunkSize {
		d.slot = 0
		d.chunkIdx++
	}
	return id
}

func (d *recencyTermDict) nodeAt(id uint32) recencyPostNode {
	idx := id - 1
	return d.chunks[idx>>recencyPostChunkShift][idx&recencyPostChunkMask]
}

func (d *recencyTermDict) add(term []byte, docID uint32) {
	id, inserted := d.ids.GetOrPut(term, uint32(len(d.heads)))
	if inserted {
		nid := d.appendNode(docID, 0)
		d.heads = append(d.heads, nid)
		d.counts = append(d.counts, 1)
		return
	}
	head := d.heads[id]
	if head != 0 {
		last := d.nodeAt(head).doc
		if last == docID {
			return
		}
		if docID < last {
			d.unsorted = true
		}
	}
	d.heads[id] = d.appendNode(docID, head)
	d.counts[id]++
}

// buildIndex seals raw (term, docID) entries into a pointer-free
// sorted dictionary with deduplicated postings per term. When rankOf is nil,
// postings are sorted ascending by docID; when non-nil, postings are sorted
// ascending by (rankOf[docID], docID) so scans can break at a rank cutoff.
func (dict *recencyTermDict) buildIndex(rankOf []uint32) recencyTermIndex {
	if dict == nil || dict.ids.Len() == 0 {
		return recencyTermIndex{}
	}
	if cap(dict.refs) < dict.ids.Len() {
		dict.refs = make([]recencyTermRef, 0, dict.ids.Len())
	}
	refs := dict.refs[:0]
	totalTermBytes := 0
	totalPostings := 0
	dict.ids.Iterate(func(key []byte, id uint32) bool {
		cnt := int(dict.counts[id])
		if cnt == 0 {
			return true
		}
		refs = append(refs, recencyTermRef{key: key, id: id})
		totalTermBytes += len(key)
		totalPostings += cnt
		return true
	})
	dict.refs = refs
	if len(refs) == 0 {
		return recencyTermIndex{}
	}
	slices.SortFunc(refs, func(a, b recencyTermRef) int {
		return bytes.Compare(a.key, b.key)
	})

	termOffs := make([]uint32, len(refs)+1)
	termData := make([]byte, 0, totalTermBytes)
	postOffs := make([]uint32, len(refs)+1)
	postings := make([]uint32, totalPostings)
	writePos := 0

	for i, ref := range refs {
		termOffs[i] = uint32(len(termData))
		termData = append(termData, ref.key...)
		postOffs[i] = uint32(writePos)
		cnt := int(dict.counts[ref.id])
		start := writePos
		end := start + cnt
		head := dict.heads[ref.id]
		for pos := end - 1; head != 0; pos-- {
			node := dict.nodeAt(head)
			postings[pos] = node.doc
			head = node.prev
		}
		list := postings[start:end]
		if dict.unsorted && len(list) > 1 {
			slices.Sort(list)
			u := 0
			for j, id := range list {
				if j == 0 || id != list[j-1] {
					list[u] = id
					u++
				}
			}
			list = list[:u]
		}
		if rankOf != nil && len(list) > 1 {
			slices.SortFunc(list, func(a, b uint32) int {
				ra, rb := rankOf[a], rankOf[b]
				if ra != rb {
					return cmp.Compare(ra, rb)
				}
				return cmp.Compare(a, b)
			})
		}
		writePos = start + len(list)
	}
	termOffs[len(refs)] = uint32(len(termData))
	postOffs[len(refs)] = uint32(writePos)
	return recencyTermIndex{
		termOffs: termOffs,
		termData: termData,
		postOffs: postOffs,
		postings: postings[:writePos],
	}
}

type disjU32Map struct {
	keys    []uint32
	vals    []uint32
	hasZero bool
	zeroVal uint32
	mask    uint32
}

func newDisjU32Map(hint int) disjU32Map {
	sz := 16
	need := (hint*10)/7 + 1
	for sz < need {
		sz <<= 1
	}
	return disjU32Map{
		keys: make([]uint32, sz),
		vals: make([]uint32, sz),
		mask: uint32(sz - 1),
	}
}

func disjHashU32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	k ^= k >> 16
	return k
}

func (m *disjU32Map) putUnique(k, v uint32) bool {
	if k == 0 {
		if m.hasZero {
			return false
		}
		m.hasZero = true
		m.zeroVal = v
		return true
	}
	for pos := disjHashU32(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k {
			return false
		}
		if cur == 0 {
			m.keys[pos] = k
			m.vals[pos] = v
			return true
		}
	}
}

func (m *disjU32Map) get(k uint32) (uint32, bool) {
	if k == 0 {
		return m.zeroVal, m.hasZero
	}
	for pos := disjHashU32(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k {
			return m.vals[pos], true
		}
		if cur == 0 {
			return 0, false
		}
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
	entityIDToRank := newDisjU32Map(nEnt)
	var termDict recencyTermDict
	var tsv pgfts.TSVector

	for rank, orig := range order {
		e := entities[orig]
		if !entityIDToRank.putUnique(e.EntityID, uint32(rank)) {
			return nil, ErrDisjunctiveInvalidInput
		}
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
				term := tsv.Arena[ent.ArenaOff : ent.ArenaOff+ent.ArenaLen]
				termDict.add(term, uint32(rank))
			}
		}
	}
	// Seal Branch A now and reuse termDict's hash table and posting chunks for Branch B.
	titleIdx := termDict.buildIndex(nil)
	termDict.reset()

	accountToProf := newDisjU32Map(nProf)
	for pi, p := range profiles {
		if !accountToProf.putUnique(p.AccountID, uint32(pi)) {
			return nil, ErrDisjunctiveInvalidInput
		}
		if len(p.Name) > 0 {
			pgfts.ToTSVectorInto(&tsv, cfg, p.Name)
			for i := range tsv.Entries {
				ent := tsv.Entries[i]
				term := tsv.Arena[ent.ArenaOff : ent.ArenaOff+ent.ArenaLen]
				termDict.add(term, uint32(pi))
			}
		}
	}

	// Build reverse membership CSR: profileIdx -> entityRanks sorted ascending (newest first).
	counts := make([]uint32, nProf)
	for _, m := range memberships {
		pi, okP := accountToProf.get(m.AccountID)
		_, okE := entityIDToRank.get(m.EntityID)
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
	writePos := counts
	copy(writePos, profileMemberOffs[:nProf])
	for _, m := range memberships {
		pi, okP := accountToProf.get(m.AccountID)
		rank, okE := entityIDToRank.get(m.EntityID)
		if okP && okE {
			pos := writePos[pi]
			profileMembers[pos] = rank
			writePos[pi] = pos + 1
		}
	}
	// Sort and deduplicate each profile's entity ranks ascending (newest first)
	// in place, and record its minimum reachable entityRank for exact early exit.
	writeCursor := 0
	profileMinRank := make([]uint32, nProf)
	for pi := range nProf {
		oldStart := int(profileMemberOffs[pi])
		oldEnd := int(profileMemberOffs[pi+1])
		profileMemberOffs[pi] = uint32(writeCursor)
		s := profileMembers[oldStart:oldEnd]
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
				profileMembers[writeCursor] = r
				writeCursor++
				prev = r
			}
		}
		profileMinRank[pi] = profileMembers[profileMemberOffs[pi]]
	}
	profileMemberOffs[nProf] = uint32(writeCursor)
	profileMembers = profileMembers[:writeCursor]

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
		profileMemberOffs: profileMemberOffs,
		profileMembers:    profileMembers,
		titleIdx:          titleIdx,
		profileIdx:        termDict.buildIndex(profileMinRank),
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
