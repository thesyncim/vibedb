package trgm

import (
	"math"
	"sync"
)

// bp128Block holds metadata and skip pointers for a single 128-doc bitpacked block.
type bp128Block struct {
	firstSlot uint32 // smallest slot in block (slot[0])
	maxSlot   uint32 // largest slot in block (slot[127], used for O(log B) block skipping)
	offset    uint32 // byte offset within postingList.packed
	bitWidth  uint8  // 0..32; payload occupies 16*bitWidth bytes
}

// postingList stores sorted uint32 document slots for a single trigram in
// SIMD-decodable BP128 blocks (128 docs each) plus a <128-doc tail.
type postingList struct {
	trigram   uint32
	totalDocs uint32
	blocks    []bp128Block
	packed    []byte
	ownPacked bool

	// Tail holds the final (< 128) slots either uncompressed (during live inserts)
	// or delta-varint compressed in tailBytes (after Compact/Open).
	tail      []uint32
	tailBytes []byte
	tailCount uint8
	tailFirst uint32
	tailMax   uint32
}

func (p *postingList) materializeTail() {
	if p.tailCount == 0 || len(p.tail) > 0 {
		return
	}
	decoded, err := DecodePostingDeltaVarint(make([]uint32, 0, int(p.tailCount)), p.tailBytes, int(p.tailCount))
	if err != nil {
		// Defensive: tailBytes came from our own encoder or verified .vtrgm file.
		panic(err)
	}
	p.tail = decoded
	p.tailBytes = nil
}

func (p *postingList) ensureOwnPacked() {
	if p.ownPacked {
		return
	}
	var totalBytes uint32
	for i := range p.blocks {
		totalBytes += uint32(p.blocks[i].bitWidth) * 16
	}
	buf := make([]byte, 0, int(totalBytes)+512)
	blocksCopy := make([]bp128Block, len(p.blocks))
	for i, blk := range p.blocks {
		sz := uint32(blk.bitWidth) * 16
		newOff := uint32(len(buf))
		if sz > 0 {
			buf = append(buf, p.packed[blk.offset:blk.offset+sz]...)
		}
		blk.offset = newOff
		blocksCopy[i] = blk
	}
	p.blocks = blocksCopy
	p.packed = buf
	p.ownPacked = true
}

// TrigramIndex is a compact, SIMD-accelerated inverted trigram index supporting
// exact LIKE/ILIKE substring candidate lookup, pg_trgm % similarity search,
// pg_trgm <-> Top-K KNN search, live mutations, compaction, and crash-safe .vtrgm
// persistence.
type TrigramIndex struct {
	mu            sync.RWMutex
	cfg           Config
	slotToDoc     []uint64
	slotTrgmLen   []uint32
	docToSlot     map[uint64]uint32
	deleted       []uint64 // 1-bit-per-slot tombstone bitset
	liveCount     int
	deletedCount  int
	docIDsSorted  bool   // true while slotToDoc is strictly ascending
	minNonZeroLen uint32 // lower bound on smallest positive trigram count among live docs

	dict     map[uint32]uint32 // trigram key -> index into postings
	postings []postingList

	// Contiguous backing arenas populated by Open() and Compact() for minimal GC overhead.
	blockArena  []bp128Block
	packedArena []byte
	tailArena   []byte

	// Reusable scratch buffers protected by mu.Lock() during Insert/Update.
	insertTrgms []uint32
	encodeBuf   [512]byte
}

// New creates an empty TrigramIndex with the given Config.
func New(cfg Config) *TrigramIndex {
	return &TrigramIndex{
		cfg:          cfg,
		docToSlot:    make(map[uint64]uint32),
		dict:         make(map[uint32]uint32),
		docIDsSorted: true,
		insertTrgms:  make([]uint32, 0, 128),
	}
}

// Config returns the index configuration.
func (idx *TrigramIndex) Config() Config {
	return idx.cfg
}

// Len returns the number of live (non-deleted) documents in the index.
func (idx *TrigramIndex) Len() int {
	idx.mu.RLock()
	n := idx.liveCount
	idx.mu.RUnlock()
	return n
}

// Stats returns a snapshot of index size and compression statistics.
func (idx *TrigramIndex) Stats() Stats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var st Stats
	st.LiveDocs = idx.liveCount
	st.TotalSlots = len(idx.slotToDoc)
	st.DeletedSlots = idx.deletedCount
	st.UniqueTrigrams = len(idx.postings)
	for i := range idx.postings {
		p := &idx.postings[i]
		st.TotalPostings += uint64(p.totalDocs)
		st.BP128Blocks += len(p.blocks)
		for _, blk := range p.blocks {
			st.PackedBytes += uint64(blk.bitWidth) * 16
		}
		if p.tailCount > 0 {
			if len(p.tailBytes) > 0 {
				st.TailBytes += uint64(len(p.tailBytes))
			} else {
				// Approximate uncompressed tail bytes if not compacted yet.
				st.TailBytes += uint64(len(p.tail)) * 4
			}
		}
	}
	return st
}

func (idx *TrigramIndex) isDeletedLocked(slot uint32) bool {
	word := int(slot >> 6)
	if word >= len(idx.deleted) {
		return false
	}
	return (idx.deleted[word]>>(slot&63))&1 != 0
}

func (idx *TrigramIndex) markDeletedLocked(slot uint32) {
	word := int(slot >> 6)
	if word >= len(idx.deleted) {
		grown := make([]uint64, word+1)
		copy(grown, idx.deleted)
		idx.deleted = grown
	}
	mask := uint64(1) << (slot & 63)
	if idx.deleted[word]&mask == 0 {
		idx.deleted[word] |= mask
		idx.deletedCount++
		idx.liveCount--
	}
}

// Insert indexes docID with text. If docID already exists in the index, its
// previous version is tombstoned and replaced atomically (upsert semantics).
func (idx *TrigramIndex) Insert(docID uint64, text string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.insertLocked(docID, text)
}

// Update replaces the indexed text for docID (inserting it if not yet present).
func (idx *TrigramIndex) Update(docID uint64, text string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.insertLocked(docID, text)
}

func (idx *TrigramIndex) insertLocked(docID uint64, text string) {
	if oldSlot, exists := idx.docToSlot[docID]; exists {
		idx.markDeletedLocked(oldSlot)
	}

	slot := uint32(len(idx.slotToDoc))
	if slot > 0 && docID <= idx.slotToDoc[slot-1] {
		idx.docIDsSorted = false
	}

	opts := idx.cfg.extractOptions()
	trgms := ExtractWithOptionsInto(idx.insertTrgms, text, opts)
	idx.insertTrgms = trgms

	idx.slotToDoc = append(idx.slotToDoc, docID)
	tLen := uint32(len(trgms))
	idx.slotTrgmLen = append(idx.slotTrgmLen, tLen)
	if tLen > 0 && (idx.minNonZeroLen == 0 || tLen < idx.minNonZeroLen) {
		idx.minNonZeroLen = tLen
	}
	idx.docToSlot[docID] = slot
	idx.liveCount++

	for _, t := range trgms {
		listIdx, ok := idx.dict[t]
		if !ok {
			listIdx = uint32(len(idx.postings))
			idx.dict[t] = listIdx
			idx.postings = append(idx.postings, postingList{
				trigram:   t,
				ownPacked: true,
			})
		}
		p := &idx.postings[listIdx]
		if p.tailCount > 0 && len(p.tail) == 0 {
			p.materializeTail()
		}
		if len(p.tail) == 0 {
			p.tailFirst = slot
		}
		p.tail = append(p.tail, slot)
		p.tailMax = slot
		p.tailCount = uint8(len(p.tail))
		p.totalDocs++

		if len(p.tail) == BP128BlockSize {
			p.ensureOwnPacked()
			var blkSlots [BP128BlockSize]uint32
			copy(blkSlots[:], p.tail)
			bw, encoded := EncodeBP128Block(idx.encodeBuf[:0], &blkSlots)
			off := uint32(len(p.packed))
			p.packed = append(p.packed, encoded...)
			p.blocks = append(p.blocks, bp128Block{
				firstSlot: blkSlots[0],
				maxSlot:   blkSlots[BP128BlockSize-1],
				offset:    off,
				bitWidth:  bw,
			})
			p.tail = p.tail[:0]
			p.tailCount = 0
			p.tailFirst = 0
			p.tailMax = 0
		}
	}
}

// Delete tombstones docID from the index. Returns true if docID was present and live.
func (idx *TrigramIndex) Delete(docID uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	slot, ok := idx.docToSlot[docID]
	if !ok {
		return false
	}
	delete(idx.docToSlot, docID)
	idx.markDeletedLocked(slot)
	return true
}

// Compact reclaims all tombstoned slots and empty trigrams, sorts live slots by
// ascending DocID for maximum delta-compression and zero-sort substring output,
// and packs all posting blocks and tails into contiguous flat arenas.
func (idx *TrigramIndex) Compact() {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	totalSlots := len(idx.slotToDoc)
	live := idx.liveCount
	if live == 0 {
		idx.slotToDoc = nil
		idx.slotTrgmLen = nil
		idx.docToSlot = make(map[uint64]uint32)
		idx.deleted = nil
		idx.deletedCount = 0
		idx.docIDsSorted = true
		idx.minNonZeroLen = 0
		idx.dict = make(map[uint32]uint32)
		idx.postings = nil
		idx.blockArena = nil
		idx.packedArena = nil
		idx.tailArena = nil
		return
	}

	// Collect live old slots.
	type livePair struct {
		docID   uint64
		oldSlot uint32
	}
	pairs := make([]livePair, 0, live)
	needSort := !idx.docIDsSorted
	for s := uint32(0); s < uint32(totalSlots); s++ {
		if idx.isDeletedLocked(s) {
			continue
		}
		pairs = append(pairs, livePair{docID: idx.slotToDoc[s], oldSlot: s})
	}
	if needSort {
		// Introsort live pairs by ascending docID.
		sortLivePairs := func(a []livePair) {
			// Simple in-place heapsort/quicksort (only called on Compact).
			var qs func([]livePair)
			qs = func(s []livePair) {
				for len(s) > 16 {
					mid := len(s) >> 1
					last := len(s) - 1
					if s[mid].docID < s[0].docID {
						s[0], s[mid] = s[mid], s[0]
					}
					if s[last].docID < s[0].docID {
						s[0], s[last] = s[last], s[0]
					}
					if s[last].docID < s[mid].docID {
						s[mid], s[last] = s[last], s[mid]
					}
					pivot := s[mid].docID
					i, j := 0, last
					for {
						for s[i].docID < pivot {
							i++
						}
						for s[j].docID > pivot {
							j--
						}
						if i >= j {
							break
						}
						s[i], s[j] = s[j], s[i]
						i++
						j--
					}
					if j+1 < len(s)-(j+1) {
						qs(s[:j+1])
						s = s[j+1:]
					} else {
						qs(s[j+1:])
						s = s[:j+1]
					}
				}
				for i := 1; i < len(s); i++ {
					v := s[i]
					j := i - 1
					for j >= 0 && s[j].docID > v.docID {
						s[j+1] = s[j]
						j--
					}
					s[j+1] = v
				}
			}
			qs(a)
		}
		sortLivePairs(pairs)
	}

	oldToNew := make([]uint32, totalSlots)
	for i := range oldToNew {
		oldToNew[i] = math.MaxUint32
	}
	newSlotToDoc := make([]uint64, len(pairs))
	newSlotTrgmLen := make([]uint32, len(pairs))
	newDocToSlot := make(map[uint64]uint32, len(pairs))
	var newMinNZ uint32
	for newSlot, lp := range pairs {
		ns := uint32(newSlot)
		oldToNew[lp.oldSlot] = ns
		newSlotToDoc[newSlot] = lp.docID
		tl := idx.slotTrgmLen[lp.oldSlot]
		newSlotTrgmLen[newSlot] = tl
		if tl > 0 && (newMinNZ == 0 || tl < newMinNZ) {
			newMinNZ = tl
		}
		newDocToSlot[lp.docID] = ns
	}

	// Sort existing posting lists by ascending trigram key for deterministic layout.
	keys := make([]uint32, len(idx.postings))
	for i := range idx.postings {
		keys[i] = idx.postings[i].trigram
	}
	sortUint32s(keys)

	var (
		newBlockArena  []bp128Block
		newPackedArena []byte
		newTailArena   []byte
		newPostings    = make([]postingList, 0, len(idx.postings))
		newDict        = make(map[uint32]uint32, len(idx.postings))
		blockBuf       [BP128BlockSize]uint32
		tailDecBuf     [BP128BlockSize]uint32
		slotsScratch   []uint32
		tailEncBuf     [BP128BlockSize * 5]byte
	)

	// Store per-posting block range indices first, then attach slices after arenas finalize.
	type rangeInfo struct {
		blkStart  int
		blkEnd    int
		tailStart int
		tailEnd   int
	}
	ranges := make([]rangeInfo, 0, len(idx.postings))

	for _, t := range keys {
		oldIdx := idx.dict[t]
		oldP := &idx.postings[oldIdx]
		slotsScratch = slotsScratch[:0]

		for _, blk := range oldP.blocks {
			sz := uint32(blk.bitWidth) * 16
			if err := DecodeBP128Block(&blockBuf, oldP.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth); err != nil {
				panic(err)
			}
			for _, s := range blockBuf {
				if ns := oldToNew[s]; ns != math.MaxUint32 {
					slotsScratch = append(slotsScratch, ns)
				}
			}
		}
		if oldP.tailCount > 0 {
			var tailSlice []uint32
			if len(oldP.tail) > 0 {
				tailSlice = oldP.tail
			} else {
				var err error
				tailSlice, err = DecodePostingDeltaVarint(tailDecBuf[:0], oldP.tailBytes, int(oldP.tailCount))
				if err != nil {
					panic(err)
				}
			}
			for _, s := range tailSlice {
				if ns := oldToNew[s]; ns != math.MaxUint32 {
					slotsScratch = append(slotsScratch, ns)
				}
			}
		}

		if len(slotsScratch) == 0 {
			continue
		}
		if needSort {
			sortUint32s(slotsScratch)
		}

		blkStart := len(newBlockArena)
		pos := 0
		for pos+BP128BlockSize <= len(slotsScratch) {
			var blkSlots [BP128BlockSize]uint32
			copy(blkSlots[:], slotsScratch[pos:pos+BP128BlockSize])
			bw, encoded := EncodeBP128Block(idx.encodeBuf[:0], &blkSlots)
			off := uint32(len(newPackedArena))
			newPackedArena = append(newPackedArena, encoded...)
			newBlockArena = append(newBlockArena, bp128Block{
				firstSlot: blkSlots[0],
				maxSlot:   blkSlots[BP128BlockSize-1],
				offset:    off,
				bitWidth:  bw,
			})
			pos += BP128BlockSize
		}
		blkEnd := len(newBlockArena)

		rem := slotsScratch[pos:]
		tailStart := len(newTailArena)
		var tailFirst, tailMax uint32
		if len(rem) > 0 {
			enc := EncodePostingDeltaVarint(tailEncBuf[:0], rem)
			newTailArena = append(newTailArena, enc...)
			tailFirst = rem[0]
			tailMax = rem[len(rem)-1]
		}
		tailEnd := len(newTailArena)

		newIdx := uint32(len(newPostings))
		newDict[t] = newIdx
		newPostings = append(newPostings, postingList{
			trigram:   t,
			totalDocs: uint32(len(slotsScratch)),
			ownPacked: false,
			tailCount: uint8(len(rem)),
			tailFirst: tailFirst,
			tailMax:   tailMax,
		})
		ranges = append(ranges, rangeInfo{
			blkStart:  blkStart,
			blkEnd:    blkEnd,
			tailStart: tailStart,
			tailEnd:   tailEnd,
		})
	}

	for i, r := range ranges {
		if r.blkEnd > r.blkStart {
			newPostings[i].blocks = newBlockArena[r.blkStart:r.blkEnd:r.blkEnd]
			newPostings[i].packed = newPackedArena
		}
		if r.tailEnd > r.tailStart {
			newPostings[i].tailBytes = newTailArena[r.tailStart:r.tailEnd:r.tailEnd]
		}
	}

	idx.slotToDoc = newSlotToDoc
	idx.slotTrgmLen = newSlotTrgmLen
	idx.docToSlot = newDocToSlot
	idx.deleted = nil
	idx.deletedCount = 0
	idx.liveCount = len(newSlotToDoc)
	idx.docIDsSorted = true
	idx.minNonZeroLen = newMinNZ
	idx.dict = newDict
	idx.postings = newPostings
	idx.blockArena = newBlockArena
	idx.packedArena = newPackedArena
	idx.tailArena = newTailArena
}
