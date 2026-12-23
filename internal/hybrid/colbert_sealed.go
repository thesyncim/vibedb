package hybrid

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// SealedColBERTAdapter adapts a read-only mmap-backed *colbert.SealedIndexV2 to
// ColBERTReranker so sealed v2 ColBERT sidecars plug directly into hybrid.Engine
// and corpus.Snapshot with 0 B/op, 0 allocs/op on warm searches.
//
// Wrapping is O(1) with zero eager mmap page faults: ordinal identity detection
// and any non-identity reverse map are initialized lazily on first use.
type SealedColBERTAdapter struct {
	idx *colbert.SealedIndexV2

	initOnce       sync.Once
	inited         bool
	count          uint32
	identityExtIDs bool
	idToOrd        *u64ToU32Table
}

var _ ColBERTReranker = (*SealedColBERTAdapter)(nil)

// NewSealedColBERTAdapter wraps idx in a concurrent-safe adapter implementing
// ColBERTReranker in O(1) time with zero eager page faults. Returns nil when
// idx is nil.
func NewSealedColBERTAdapter(idx *colbert.SealedIndexV2) *SealedColBERTAdapter {
	if idx == nil {
		return nil
	}
	return &SealedColBERTAdapter{idx: idx}
}

func (a *SealedColBERTAdapter) ensureInit() bool {
	if a == nil || a.idx == nil {
		return false
	}
	a.initOnce.Do(func() {
		err := a.idx.WithOrdinalView(func(extIDs []uint64, deleted []uint64) error {
			a.count = uint32(len(extIDs))
			identity := true
			for i, id := range extIDs {
				if id != uint64(i) {
					identity = false
					break
				}
			}
			a.identityExtIDs = identity
			if !identity {
				hasDel := len(deleted) > 0
				m := newU64ToU32Table(len(extIDs))
				for i, id := range extIDs {
					if hasDel && bitsetHas(deleted, i) {
						continue
					}
					m.set(id, uint32(i))
				}
				a.idToOrd = m
			}
			a.inited = true
			return nil
		})
		if err != nil {
			a.inited = false
		}
	})
	return a.inited
}

// Sealed returns the underlying *colbert.SealedIndexV2.
func (a *SealedColBERTAdapter) Sealed() *colbert.SealedIndexV2 {
	if a == nil {
		return nil
	}
	return a.idx
}

// Len returns the number of live documents in the underlying sealed index.
func (a *SealedColBERTAdapter) Len() int {
	if a == nil || a.idx == nil {
		return 0
	}
	return a.idx.Len()
}

// Close closes the underlying *colbert.SealedIndexV2 mapping. Idempotent.
func (a *SealedColBERTAdapter) Close() error {
	if a == nil || a.idx == nil {
		return nil
	}
	return a.idx.Close()
}

// WithOrdinalView pins the underlying mmap region and streams the dense
// external DocID slice and tombstone bitset (nil when no tombstones exist)
// to fn without copying.
func (a *SealedColBERTAdapter) WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error {
	if fn == nil {
		return nil
	}
	if a == nil || a.idx == nil {
		return storeio.ErrSealedClosed
	}
	return a.idx.WithOrdinalView(fn)
}

// ResolveOrdinal resolves an external uint64 docID to its live dense uint32
// ordinal in O(1) without allocating, returning (0, false) if absent, closed,
// or tombstoned.
func (a *SealedColBERTAdapter) ResolveOrdinal(docID uint64) (uint32, bool) {
	if !a.ensureInit() {
		return 0, false
	}
	var ord uint32
	if a.identityExtIDs {
		if docID >= uint64(a.count) {
			return 0, false
		}
		ord = uint32(docID)
	} else {
		var ok bool
		ord, ok = a.idToOrd.get(docID)
		if !ok {
			return 0, false
		}
	}
	if !a.idx.IsLiveOrdinal(ord) {
		return 0, false
	}
	return ord, true
}

func (a *SealedColBERTAdapter) appendResolvedOrdinals(dst []uint32, candidateDocIDs []uint64, fs *filterset.FilterSet) []uint32 {
	if a.identityExtIDs {
		count := uint64(a.count)
		for _, id := range candidateDocIDs {
			if id >= count {
				continue
			}
			ord := uint32(id)
			if fs != nil && !fs.Has(ord) {
				continue
			}
			dst = append(dst, ord)
		}
		return dst
	}
	for _, id := range candidateDocIDs {
		ord, ok := a.idToOrd.get(id)
		if !ok {
			continue
		}
		if fs != nil && !fs.Has(ord) {
			continue
		}
		dst = append(dst, ord)
	}
	return dst
}

// RerankInto implements ColBERTReranker using a stack-allocated ordinal buffer
// for up to 256 candidates (0 allocs/op) and concurrent-safe fallback beyond.
func (a *SealedColBERTAdapter) RerankInto(
	queryTokens []float32,
	candidateDocIDs []uint64,
	k int,
	scratch *colbert.SearchScratch,
) ([]colbert.Hit, error) {
	if a == nil || a.idx == nil {
		return nil, storeio.ErrSealedClosed
	}
	if !a.ensureInit() {
		return nil, storeio.ErrSealedClosed
	}
	var stackOrds [256]uint32
	var ords []uint32
	if len(candidateDocIDs) <= len(stackOrds) {
		ords = stackOrds[:0]
	} else {
		ords = make([]uint32, 0, len(candidateDocIDs))
	}
	ords = a.appendResolvedOrdinals(ords, candidateDocIDs, nil)
	return a.idx.RerankOrdinalsInto(queryTokens, ords, k, scratch)
}

// RerankFilteredInto resolves candidateDocIDs into ordBuf[:0], drops any
// ordinal not present in fs (when fs != nil), and invokes the zero-alloc
// SealedIndexV2.RerankOrdinalsInto kernel (which natively skips tombstones).
func (a *SealedColBERTAdapter) RerankFilteredInto(
	queryTokens []float32,
	candidateDocIDs []uint64,
	k int,
	fs *filterset.FilterSet,
	ordBuf []uint32,
	scratch *colbert.SearchScratch,
) ([]uint32, []colbert.Hit, error) {
	ords := ordBuf[:0]
	if a == nil || a.idx == nil {
		return ords, nil, storeio.ErrSealedClosed
	}
	if !a.ensureInit() {
		return ords, nil, storeio.ErrSealedClosed
	}
	if fs != nil && fs.Popcount() == 0 {
		hits, err := a.idx.RerankOrdinalsInto(queryTokens, ords, k, scratch)
		return ords, hits, err
	}
	ords = a.appendResolvedOrdinals(ords, candidateDocIDs, fs)
	hits, err := a.idx.RerankOrdinalsInto(queryTokens, ords, k, scratch)
	return ords, hits, err
}
