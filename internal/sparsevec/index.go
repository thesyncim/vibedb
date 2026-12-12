package sparsevec

import (
	"fmt"
	"math"
	"sync"
)

// postingList stores one term's sorted document postings in 128-doc blocks with
// per-block max-scaled quantization for Block-Max WAND / MaxScore retrieval.
type postingList struct {
	termID      uint32
	maxWeight   float32
	docIDs      []uint32
	w16         []uint16  // populated when index uses QuantU16 (and non-negative)
	w8          []uint8   // populated when index uses QuantU8 (and non-negative)
	wF32        []float32 // populated lazily only if this term ever receives a negative weight
	blockMaxDoc []uint32  // last internal docID in each 128-doc block
	blockMaxW   []float32 // exact max weight in each 128-doc block
	blockScale  []float32 // blockMaxW[b] / maxQuant for 1-mul dequantization
}

// SparseIndex is a zero-allocation, Block-Max MaxScore / WAND inverted index
// for high-dimensional sparse vectors such as BGE-M3 lexical representations
// (250,002 dims).
//
// SparseIndex is safe for concurrent readers under RLock; Insert, Delete, and
// Seal take the exclusive write lock. Warm SearchInto calls execute with
// 0 B/op, 0 allocs/op.
type SparseIndex struct {
	mu    sync.RWMutex
	cfg   Config
	quant Quantization

	// Direct O(1) termID -> activeLists index for Dim <= maxDirectLists;
	// sparse map fallback for ultra-large dimensions (> 1M).
	listIdx     []int32
	listMap     map[uint32]int32
	activeLists []postingList

	// Contiguous flat arenas populated on Seal() / Open() to minimize GC scan
	// surface and slice header waste.
	arenaDocIDs    []uint32
	arenaW16       []uint16
	arenaW8        []uint8
	arenaBlkMaxDoc []uint32
	arenaBlkMaxW   []float32
	arenaBlkScale  []float32

	// External docID <-> dense sequential internal slot mapping & tombstones.
	docIDs          []uint64
	docIDToInternal map[uint64]uint32
	deleted         []uint64
	deletedCount    int

	totalPostings int64
	hasNegative   bool
}

// NewIndex creates a new empty SparseIndex configured by cfg.
func NewIndex(cfg Config) (*SparseIndex, error) {
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	idx := &SparseIndex{
		cfg:             norm,
		quant:           norm.Quantization,
		docIDs:          make([]uint64, 0, norm.InitialCapacity),
		docIDToInternal: make(map[uint64]uint32, norm.InitialCapacity),
	}
	if norm.Dim <= maxDirectLists {
		idx.listIdx = make([]int32, norm.Dim)
		for i := range idx.listIdx {
			idx.listIdx[i] = -1
		}
	} else {
		idx.listMap = make(map[uint32]int32)
	}
	if norm.InitialCapacity > 0 {
		idx.deleted = make([]uint64, (norm.InitialCapacity+63)/64)
	}
	return idx, nil
}

// Config returns the normalized configuration of idx.
func (idx *SparseIndex) Config() Config {
	return idx.cfg
}

// Len returns the number of live (non-deleted) documents in idx.
func (idx *SparseIndex) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.docIDs) - idx.deletedCount
}

// Insert indexes vec under docID. If docID already exists, the previous version
// is tombstoned and replaced by vec.
func (idx *SparseIndex) Insert(docID uint64, vec SparseVec) error {
	if vec.Dim != idx.cfg.Dim {
		return fmt.Errorf("%w: got %d, want %d", ErrDimMismatch, vec.Dim, idx.cfg.Dim)
	}
	if err := vec.Validate(); err != nil {
		return err
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if uint64(len(idx.docIDs)) >= uint64(math.MaxUint32-1) {
		return ErrIndexFull
	}

	if oldSlot, exists := idx.docIDToInternal[docID]; exists {
		idx.markDeletedLocked(oldSlot)
	}

	slot := uint32(len(idx.docIDs))
	idx.docIDs = append(idx.docIDs, docID)
	idx.docIDToInternal[docID] = slot
	if needWords := (len(idx.docIDs) + 63) / 64; len(idx.deleted) < needWords {
		idx.deleted = append(idx.deleted, 0)
	}

	for i, termID := range vec.Indices {
		w := vec.Values[i]
		if w == 0 {
			continue
		}
		pl := idx.getOrCreateListLocked(termID)
		idx.appendPostingLocked(pl, slot, w)
		idx.totalPostings++
	}
	return nil
}

// Delete tombstones docID, reporting whether it was present and live.
func (idx *SparseIndex) Delete(docID uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slot, exists := idx.docIDToInternal[docID]
	if !exists {
		return false
	}
	delete(idx.docIDToInternal, docID)
	return idx.markDeletedLocked(slot)
}

func (idx *SparseIndex) markDeletedLocked(slot uint32) bool {
	word := slot >> 6
	bit := uint64(1) << (slot & 63)
	if idx.deleted[word]&bit != 0 {
		return false
	}
	idx.deleted[word] |= bit
	idx.deletedCount++
	return true
}

func (idx *SparseIndex) lookupListLocked(termID uint32) *postingList {
	if termID >= idx.cfg.Dim {
		return nil
	}
	if idx.listIdx != nil {
		li := idx.listIdx[termID]
		if li < 0 {
			return nil
		}
		return &idx.activeLists[li]
	}
	if li, ok := idx.listMap[termID]; ok {
		return &idx.activeLists[li]
	}
	return nil
}

func (idx *SparseIndex) getOrCreateListLocked(termID uint32) *postingList {
	if idx.listIdx != nil {
		if li := idx.listIdx[termID]; li >= 0 {
			return &idx.activeLists[li]
		}
		li := int32(len(idx.activeLists))
		idx.activeLists = append(idx.activeLists, postingList{termID: termID})
		idx.listIdx[termID] = li
		return &idx.activeLists[li]
	}
	if li, ok := idx.listMap[termID]; ok {
		return &idx.activeLists[li]
	}
	li := int32(len(idx.activeLists))
	idx.activeLists = append(idx.activeLists, postingList{termID: termID})
	idx.listMap[termID] = li
	return &idx.activeLists[li]
}

func (idx *SparseIndex) appendPostingLocked(pl *postingList, slot uint32, w float32) {
	pos := len(pl.docIDs)
	blkIdx := pos / BlockSize
	inBlk := pos % BlockSize

	pl.docIDs = append(pl.docIDs, slot)

	if w < 0 || pl.wF32 != nil {
		idx.hasNegative = true
		if pl.wF32 == nil {
			// Materialize prior quantized entries into exact float32 for this signed list.
			pl.wF32 = make([]float32, pos)
			for i := 0; i < pos; i++ {
				b := i / BlockSize
				if idx.quant == QuantU8 {
					pl.wF32[i] = float32(pl.w8[i]) * pl.blockScale[b]
				} else {
					pl.wF32[i] = float32(pl.w16[i]) * pl.blockScale[b]
				}
			}
			pl.w16 = nil
			pl.w8 = nil
		}
		pl.wF32 = append(pl.wF32, w)
		absW := float32(math.Abs(float64(w)))
		if inBlk == 0 {
			pl.blockMaxDoc = append(pl.blockMaxDoc, slot)
			pl.blockMaxW = append(pl.blockMaxW, absW)
			pl.blockScale = append(pl.blockScale, 1)
		} else {
			pl.blockMaxDoc[blkIdx] = slot
			if absW > pl.blockMaxW[blkIdx] {
				pl.blockMaxW[blkIdx] = absW
			}
		}
		if absW > pl.maxWeight {
			pl.maxWeight = absW
		}
		return
	}

	if w > pl.maxWeight {
		pl.maxWeight = w
	}

	if idx.quant == QuantU8 {
		const maxQ = 255.0
		if inBlk == 0 {
			pl.blockMaxDoc = append(pl.blockMaxDoc, slot)
			pl.blockMaxW = append(pl.blockMaxW, w)
			pl.blockScale = append(pl.blockScale, float32(float64(w)/maxQ))
			pl.w8 = append(pl.w8, 255)
			return
		}
		pl.blockMaxDoc[blkIdx] = slot
		oldMax := pl.blockMaxW[blkIdx]
		if w > oldMax {
			ratio := float64(oldMax) / float64(w)
			start := blkIdx * BlockSize
			for i := start; i < pos; i++ {
				q := math.Round(float64(pl.w8[i]) * ratio)
				if q < 1 && pl.w8[i] > 0 {
					q = 1
				} else if q > maxQ {
					q = maxQ
				}
				pl.w8[i] = uint8(q)
			}
			pl.blockMaxW[blkIdx] = w
			pl.blockScale[blkIdx] = float32(float64(w) / maxQ)
			pl.w8 = append(pl.w8, 255)
		} else {
			q := math.Round(float64(w) * maxQ / float64(oldMax))
			if q < 1 {
				q = 1
			} else if q > maxQ {
				q = maxQ
			}
			pl.w8 = append(pl.w8, uint8(q))
		}
		return
	}

	// QuantU16 (default, near-lossless 16-bit per-block max-scaled weights).
	const maxQ = 65535.0
	if inBlk == 0 {
		pl.blockMaxDoc = append(pl.blockMaxDoc, slot)
		pl.blockMaxW = append(pl.blockMaxW, w)
		pl.blockScale = append(pl.blockScale, float32(float64(w)/maxQ))
		pl.w16 = append(pl.w16, 65535)
		return
	}
	pl.blockMaxDoc[blkIdx] = slot
	oldMax := pl.blockMaxW[blkIdx]
	if w > oldMax {
		ratio := float64(oldMax) / float64(w)
		start := blkIdx * BlockSize
		for i := start; i < pos; i++ {
			q := math.Round(float64(pl.w16[i]) * ratio)
			if q < 1 && pl.w16[i] > 0 {
				q = 1
			} else if q > maxQ {
				q = maxQ
			}
			pl.w16[i] = uint16(q)
		}
		pl.blockMaxW[blkIdx] = w
		pl.blockScale[blkIdx] = float32(float64(w) / maxQ)
		pl.w16 = append(pl.w16, 65535)
	} else {
		q := math.Round(float64(w) * maxQ / float64(oldMax))
		if q < 1 {
			q = 1
		} else if q > maxQ {
			q = maxQ
		}
		pl.w16 = append(pl.w16, uint16(q))
	}
}

// Seal compacts all posting lists into contiguous flat pointer-free arenas,
// eliminating slice over-allocation and minimizing GC scanning overhead.
// Subsequent Insert calls remain valid and safely copy-on-write only touched lists.
func (idx *SparseIndex) Seal() {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	var totalDocs, totalBlocks int
	for i := range idx.activeLists {
		pl := &idx.activeLists[i]
		if pl.wF32 != nil {
			continue
		}
		totalDocs += len(pl.docIDs)
		totalBlocks += len(pl.blockMaxDoc)
	}

	arenaDocIDs := make([]uint32, totalDocs)
	var arenaW16 []uint16
	var arenaW8 []uint8
	if idx.quant == QuantU8 {
		arenaW8 = make([]uint8, totalDocs)
	} else {
		arenaW16 = make([]uint16, totalDocs)
	}
	arenaBlkMaxDoc := make([]uint32, totalBlocks)
	arenaBlkMaxW := make([]float32, totalBlocks)
	arenaBlkScale := make([]float32, totalBlocks)

	docOff, blkOff := 0, 0
	for i := range idx.activeLists {
		pl := &idx.activeLists[i]
		if pl.wF32 != nil {
			continue
		}
		nd := len(pl.docIDs)
		nb := len(pl.blockMaxDoc)

		copy(arenaDocIDs[docOff:docOff+nd], pl.docIDs)
		pl.docIDs = arenaDocIDs[docOff : docOff+nd : docOff+nd]

		if idx.quant == QuantU8 {
			copy(arenaW8[docOff:docOff+nd], pl.w8)
			pl.w8 = arenaW8[docOff : docOff+nd : docOff+nd]
		} else {
			copy(arenaW16[docOff:docOff+nd], pl.w16)
			pl.w16 = arenaW16[docOff : docOff+nd : docOff+nd]
		}

		copy(arenaBlkMaxDoc[blkOff:blkOff+nb], pl.blockMaxDoc)
		pl.blockMaxDoc = arenaBlkMaxDoc[blkOff : blkOff+nb : blkOff+nb]

		copy(arenaBlkMaxW[blkOff:blkOff+nb], pl.blockMaxW)
		pl.blockMaxW = arenaBlkMaxW[blkOff : blkOff+nb : blkOff+nb]

		copy(arenaBlkScale[blkOff:blkOff+nb], pl.blockScale)
		pl.blockScale = arenaBlkScale[blkOff : blkOff+nb : blkOff+nb]

		docOff += nd
		blkOff += nb
	}

	idx.arenaDocIDs = arenaDocIDs
	idx.arenaW16 = arenaW16
	idx.arenaW8 = arenaW8
	idx.arenaBlkMaxDoc = arenaBlkMaxDoc
	idx.arenaBlkMaxW = arenaBlkMaxW
	idx.arenaBlkScale = arenaBlkScale
}

// Stats returns runtime size and memory accounting for idx.
func (idx *SparseIndex) Stats() Stats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var totalBlocks int64
	var postingBytes int64
	for i := range idx.activeLists {
		pl := &idx.activeLists[i]
		nd := int64(len(pl.docIDs))
		nb := int64(len(pl.blockMaxDoc))
		totalBlocks += nb
		postingBytes += nd * 4 // docIDs
		if pl.wF32 != nil {
			postingBytes += nd * 4
		} else if idx.quant == QuantU8 {
			postingBytes += nd
		} else {
			postingBytes += nd * 2
		}
		postingBytes += nb * 12 // blockMaxDoc + blockMaxW + blockScale
	}

	metaBytes := int64(len(idx.docIDs))*8 +
		int64(len(idx.deleted))*8 +
		int64(len(idx.listIdx))*4 +
		int64(len(idx.activeLists))*128

	return Stats{
		Dim:           idx.cfg.Dim,
		Quantization:  idx.quant,
		TotalDocs:     len(idx.docIDs),
		LiveDocs:      len(idx.docIDs) - idx.deletedCount,
		DeletedDocs:   idx.deletedCount,
		ActiveTerms:   len(idx.activeLists),
		TotalPostings: idx.totalPostings,
		TotalBlocks:   totalBlocks,
		PostingBytes:  postingBytes,
		MetadataBytes: metaBytes,
		EstimatedRAM:  postingBytes + metaBytes,
		HasNegative:   idx.hasNegative,
	}
}
