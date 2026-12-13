package hybrid

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
)

// ErrOrdinalSpaceMismatch reports that attached retrieval sidecars disagree on
// dense ordinal assignment, generation, or tombstone liveness, so FilterSet
// bitset pushdown cannot safely run across them.
var ErrOrdinalSpaceMismatch = storeio.ErrOrdinalSpaceMismatch

// OrdinalSpace is the single canonical external-DocID <-> dense-uint32-ordinal
// mapping shared by all sidecars attached to a hybrid.Engine or corpus.Snapshot.
//
// Initialization is completely lazy (sync.Once on first FilterSet, OrdinalOf,
// or OrdinalCount call): unfiltered Build, OpenDir, and Search incur zero O(N)
// heap allocations and zero mmap page faults.
//
// When Identity() holds, streaming verification allocates zero O(N) maps or
// external-ID copies, retaining only the ordinal count and any tombstone bitmap,
// and TinResolver() returns nil so TIN keeps its full block-range and NextSet
// leapfrog fast paths.
type OrdinalSpace struct {
	dense   DenseSearcher
	sparse  SparseSearcher
	colbert *SealedColBERTAdapter
	text    TextSearcher

	once        sync.Once
	count       uint32
	deleted     []uint64
	hasDeleted  bool
	identity    bool
	tinIdentity bool
	idToOrd     map[uint64]uint32
	err         error
}

var _ tin.OrdinalResolver = (*OrdinalSpace)(nil)

func bitsetHas(bits []uint64, idx int) bool {
	w := idx >> 6
	if w < 0 || w >= len(bits) {
		return false
	}
	return (bits[w] & (uint64(1) << uint(idx&63))) != 0
}

func countBitsPrefix(words []uint64, n int) int {
	if len(words) == 0 || n <= 0 {
		return 0
	}
	full := n >> 6
	if full > len(words) {
		full = len(words)
	}
	total := 0
	for i := 0; i < full; i++ {
		total += bits.OnesCount64(words[i])
	}
	if rem := n & 63; rem != 0 && full < len(words) {
		mask := (uint64(1) << uint(rem)) - 1
		total += bits.OnesCount64(words[full] & mask)
	}
	return total
}

// BuildOrdinalSpace returns a lazy OrdinalSpace bound to the given sidecars.
// No O(N) scans, heap maps, or mmap page faults occur until the first FilterSet
// or ordinal lookup call.
func BuildOrdinalSpace(
	dense DenseSearcher,
	sparse SparseSearcher,
	col ColBERTReranker,
	text TextSearcher,
) *OrdinalSpace {
	var sealedCol *SealedColBERTAdapter
	if c, ok := nonNilColBERT(col).(*SealedColBERTAdapter); ok && c != nil {
		sealedCol = c
	}
	return &OrdinalSpace{
		dense:   nonNilDense(dense),
		sparse:  nonNilSparse(sparse),
		colbert: sealedCol,
		text:    nonNilText(text),
	}
}

func (s *OrdinalSpace) ensureInit() {
	if s == nil {
		return
	}
	s.once.Do(s.build)
}

type vecViewSource struct {
	name     string
	withView func(fn func(extIDs []uint64, deleted []uint64) error) error
	hasGen   bool
	gen      uint64
	hasFP    bool
	fp       storeio.OrdinalFingerprint
	fpCount  uint32
}

func (s *OrdinalSpace) build() {
	dense := s.dense
	sparse := s.sparse
	col := s.colbert
	text := s.text
	defer func() {
		s.dense = nil
		s.sparse = nil
		s.colbert = nil
		s.text = nil
	}()

	var sources []vecViewSource
	if dense != nil {
		src := vecViewSource{
			name:     "dense",
			withView: dense.WithOrdinalView,
		}
		if sv2, ok := dense.(*hnsw.SealedIndexV2); ok {
			meta := sv2.OrdinalMeta()
			src.hasGen = true
			src.gen = meta.Generation
			src.hasFP = true
			src.fp = sv2.OrdinalFingerprint()
			src.fpCount = meta.Count
		}
		sources = append(sources, src)
	}
	if sparse != nil {
		src := vecViewSource{
			name:     "sparse",
			withView: sparse.WithOrdinalView,
		}
		if sv2, ok := sparse.(*sparsevec.SealedIndexV2); ok {
			meta := sv2.OrdinalMeta()
			src.hasGen = true
			src.gen = meta.Generation
			src.hasFP = true
			src.fp = sv2.OrdinalFingerprint()
			src.fpCount = meta.Count
		}
		sources = append(sources, src)
	}
	if col != nil && col.Sealed() != nil {
		sc := col.Sealed()
		meta := sc.OrdinalMeta()
		sources = append(sources, vecViewSource{
			name:     "colbert",
			withView: col.WithOrdinalView,
			hasGen:   true,
			gen:      meta.Generation,
			hasFP:    true,
			fp:       sc.OrdinalFingerprint(),
			fpCount:  meta.Count,
		})
	}

	// 1. O(1) sealed v2 generation and equal-count fingerprint verification.
	var (
		hasGen   bool
		canonGen uint64
	)
	for i := range sources {
		if sources[i].hasGen {
			if !hasGen {
				hasGen = true
				canonGen = sources[i].gen
			} else if sources[i].gen != canonGen {
				s.err = fmt.Errorf("%w: %s generation %d != %d", ErrOrdinalSpaceMismatch, sources[i].name, sources[i].gen, canonGen)
				return
			}
		}
	}
	for i := 0; i < len(sources); i++ {
		if !sources[i].hasFP {
			continue
		}
		for j := i + 1; j < len(sources); j++ {
			if sources[j].hasFP && sources[i].fpCount == sources[j].fpCount && sources[i].fp != sources[j].fp {
				s.err = fmt.Errorf("%w: %s and %s ordinal fingerprints diverge", ErrOrdinalSpaceMismatch, sources[i].name, sources[j].name)
				return
			}
		}
	}

	// 2. Locate the longest vector source.
	longest := -1
	longestCount := -1
	for i := range sources {
		n := 0
		if err := sources[i].withView(func(extIDs []uint64, _ []uint64) error {
			n = len(extIDs)
			return nil
		}); err != nil {
			s.err = fmt.Errorf("%w: %s: %w", ErrOrdinalSpaceMismatch, sources[i].name, err)
			return
		}
		if longest < 0 || n > longestCount {
			longest = i
			longestCount = n
		}
	}

	var (
		canonCount  int
		canonDel    []uint64
		hasDeleted  bool
		identity    = true
		liveMap     map[uint64]uint32
		canonExtTmp []uint64 // only populated when !identity && len(sources) > 1
	)

	// 3. Stream longest vector source without allocating O(N) maps or extID copies
	// whenever identity holds.
	if longest >= 0 && longestCount > 0 {
		needCanonExtForCompare := len(sources) > 1
		if err := sources[longest].withView(func(extIDs []uint64, deleted []uint64) error {
			canonCount = len(extIDs)
			if uint64(canonCount) > math.MaxUint32 {
				return fmt.Errorf("%w: ordinal count %d exceeds uint32", ErrOrdinalSpaceMismatch, canonCount)
			}
			for i, id := range extIDs {
				if id != uint64(i) {
					identity = false
					break
				}
			}
			if len(deleted) > 0 && countBitsPrefix(deleted, canonCount) > 0 {
				words := (canonCount + 63) / 64
				if words > len(deleted) {
					words = len(deleted)
				}
				canonDel = make([]uint64, words)
				copy(canonDel, deleted[:words])
				hasDeleted = true
			}
			if !identity {
				liveMap = make(map[uint64]uint32, canonCount)
				for ord, id := range extIDs {
					if hasDeleted && bitsetHas(canonDel, ord) {
						continue
					}
					if prev, dup := liveMap[id]; dup {
						return fmt.Errorf("%w: duplicate live external docID %d at ordinals %d and %d", ErrOrdinalSpaceMismatch, id, prev, ord)
					}
					liveMap[id] = uint32(ord)
				}
				if needCanonExtForCompare {
					canonExtTmp = make([]uint64, canonCount)
					copy(canonExtTmp, extIDs)
				}
			}
			return nil
		}); err != nil {
			s.err = err
			return
		}
	}

	// 4. Stream every other vector source against the canonical prefix.
	for i := range sources {
		if i == longest {
			continue
		}
		src := sources[i]
		if err := src.withView(func(extIDs []uint64, deleted []uint64) error {
			if len(extIDs) > canonCount {
				return fmt.Errorf("%w: %s ordinal count %d exceeds canonical %d", ErrOrdinalSpaceMismatch, src.name, len(extIDs), canonCount)
			}
			if identity {
				for ord, id := range extIDs {
					if id != uint64(ord) {
						return fmt.Errorf("%w: %s ordinal %d docID %d != canonical %d", ErrOrdinalSpaceMismatch, src.name, ord, id, ord)
					}
					if bitsetHas(deleted, ord) != bitsetHas(canonDel, ord) {
						return fmt.Errorf("%w: %s ordinal %d tombstone state diverges from canonical space", ErrOrdinalSpaceMismatch, src.name, ord)
					}
				}
			} else {
				for ord, id := range extIDs {
					if id != canonExtTmp[ord] {
						return fmt.Errorf("%w: %s ordinal %d docID %d != canonical %d", ErrOrdinalSpaceMismatch, src.name, ord, id, canonExtTmp[ord])
					}
					if bitsetHas(deleted, ord) != bitsetHas(canonDel, ord) {
						return fmt.Errorf("%w: %s ordinal %d tombstone state diverges from canonical space", ErrOrdinalSpaceMismatch, src.name, ord)
					}
				}
			}
			return nil
		}); err != nil {
			s.err = err
			return
		}
	}
	canonExtTmp = nil

	// 5. Stream live Text documents without allocating when they fit inside the
	// canonical identity prefix; pure text-only docs (including docIDs that were
	// previously tombstoned in vector space and re-added as text-only) are
	// assigned deterministic sorted tail ordinals after canonCount.
	if text != nil {
		var tailTextDocs []uint64
		text.ForEachLiveDocID(func(td tin.DocID) bool {
			docID := uint64(td)
			if identity {
				if docID < uint64(canonCount) && !(hasDeleted && bitsetHas(canonDel, int(docID))) {
					return true
				}
				tailTextDocs = append(tailTextDocs, docID)
				return true
			}
			if _, ok := liveMap[docID]; ok {
				return true
			}
			tailTextDocs = append(tailTextDocs, docID)
			return true
		})
		if len(tailTextDocs) > 0 {
			slices.Sort(tailTextDocs)
			tailTextDocs = slices.Compact(tailTextDocs)
			if uint64(canonCount)+uint64(len(tailTextDocs)) > math.MaxUint32 {
				s.err = fmt.Errorf("%w: canonical ordinal count exceeds uint32", ErrOrdinalSpaceMismatch)
				return
			}
			if identity {
				// Check whether tailTextDocs keeps the combined space contiguous identity
				// (for example, a text-only snapshot with sequential DocIDs 0..N-1).
				tailIdentity := true
				for k, id := range tailTextDocs {
					if id != uint64(canonCount)+uint64(k) {
						tailIdentity = false
						break
					}
				}
				if tailIdentity {
					canonCount += len(tailTextDocs)
				} else {
					identity = false
					liveMap = make(map[uint64]uint32, canonCount+len(tailTextDocs))
					for ord := 0; ord < canonCount; ord++ {
						if hasDeleted && bitsetHas(canonDel, ord) {
							continue
						}
						liveMap[uint64(ord)] = uint32(ord)
					}
					for _, id := range tailTextDocs {
						liveMap[id] = uint32(canonCount)
						canonCount++
					}
				}
			} else {
				for _, id := range tailTextDocs {
					liveMap[id] = uint32(canonCount)
					canonCount++
				}
			}
		}
	}

	s.count = uint32(canonCount)
	s.hasDeleted = hasDeleted
	s.deleted = canonDel
	s.identity = identity
	s.tinIdentity = identity
	if !identity {
		s.idToOrd = liveMap
	}
}

// Err returns a non-nil error if the sidecars used to build s had incompatible
// ordinal spaces.
func (s *OrdinalSpace) Err() error {
	if s == nil {
		return nil
	}
	s.ensureInit()
	return s.err
}

// Count returns the total number of dense ordinals in the canonical space
// (including tombstones and any text-only tail ordinals).
func (s *OrdinalSpace) Count() uint32 {
	if s == nil {
		return 0
	}
	s.ensureInit()
	if s.err != nil {
		return 0
	}
	return s.count
}

// Identity reports whether every ordinal i in [0, Count()) maps to external DocID i.
func (s *OrdinalSpace) Identity() bool {
	if s == nil {
		return false
	}
	s.ensureInit()
	return s.err == nil && s.identity
}

// HasDeleted reports whether any ordinal in the canonical space is tombstoned.
func (s *OrdinalSpace) HasDeleted() bool {
	if s == nil {
		return false
	}
	s.ensureInit()
	return s.err == nil && s.hasDeleted
}

// ResolveOrdinal resolves external docID to its live canonical dense uint32
// ordinal in O(1) with 0 allocs/op on warm calls. Returns (0, false) if docID
// is unknown, tombstoned, or the space is invalid.
func (s *OrdinalSpace) ResolveOrdinal(docID uint64) (uint32, bool) {
	if s == nil {
		return 0, false
	}
	s.ensureInit()
	if s.err != nil {
		return 0, false
	}
	if s.identity {
		if docID >= uint64(s.count) {
			return 0, false
		}
		ord := uint32(docID)
		if len(s.deleted) > 0 && bitsetHas(s.deleted, int(ord)) {
			return 0, false
		}
		return ord, true
	}
	ord, ok := s.idToOrd[docID]
	if !ok {
		return 0, false
	}
	return ord, true
}

// TinResolver returns the tin.OrdinalResolver to pass to TIN ScoreFilteredInto.
// When the canonical space is identity-mapped (every live text DocID equals its
// canonical uint32 ordinal), TinResolver returns nil so TIN uses its full
// block-range and NextSet leapfrog fast paths with zero interface dispatch.
func (s *OrdinalSpace) TinResolver() tin.OrdinalResolver {
	if s == nil {
		return nil
	}
	s.ensureInit()
	if s.err != nil || s.tinIdentity {
		return nil
	}
	return s
}

func nonNilDense(d DenseSearcher) DenseSearcher {
	switch v := d.(type) {
	case nil:
		return nil
	case *hnsw.Index:
		if v == nil {
			return nil
		}
	case *hnsw.SealedIndexV2:
		if v == nil {
			return nil
		}
	}
	return d
}

func nonNilSparse(s SparseSearcher) SparseSearcher {
	switch v := s.(type) {
	case nil:
		return nil
	case *sparsevec.SparseIndex:
		if v == nil {
			return nil
		}
	case *sparsevec.SealedIndexV2:
		if v == nil {
			return nil
		}
	}
	return s
}

func nonNilText(t TextSearcher) TextSearcher {
	switch v := t.(type) {
	case nil:
		return nil
	case *tin.Index:
		if v == nil {
			return nil
		}
	case *tin.Layered:
		if v == nil {
			return nil
		}
	}
	return t
}

func nonNilColBERT(c ColBERTReranker) ColBERTReranker {
	switch v := c.(type) {
	case nil:
		return nil
	case *colbert.Index:
		if v == nil {
			return nil
		}
	case *SealedColBERTAdapter:
		if v == nil || v.idx == nil {
			return nil
		}
	}
	return c
}
