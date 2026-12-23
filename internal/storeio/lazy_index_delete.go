package storeio

import (
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

const (
	vldMagic0     = 'V'
	vldMagic1     = 'L'
	vldMagic2     = 'D'
	vldMagic3     = '1'
	vldVersion    = 1
	vldHeaderLen  = 24
	vldTrailerLen = 4

	// DefaultLazyCompactWatermarkBps triggers lazy physical dead-ID compaction
	// when a posting block's dead ratio reaches 30.00% (3,000 / 10,000).
	DefaultLazyCompactWatermarkBps uint32 = 3000

	vldMaxWatermarkBps uint32 = 10000
)

var (
	// ErrLazyDeleteCorrupt is returned when a VLD1 frame fails magic, version,
	// bounds, watermark, Castagnoli CRC32C, or inner VBM1 validation.
	ErrLazyDeleteCorrupt = errors.New("storeio: corrupt VLD1 lazy delete frame")
	// ErrLazyDeleteIndexRange is returned when accessing an out-of-range index ID.
	ErrLazyDeleteIndexRange = errors.New("storeio: lazy secondary index ID out of range")
)

// LazyDeleteSnapshot is an immutable point-in-time tombstone generation shared
// across all secondary and full-text indexes of a table.
//
// Invariants:
//   - Once published via LazyDeleteRegistry, fields are strictly read-only.
//   - Readers holding an older *LazyDeleteSnapshot are isolated from subsequent
//     deletes stamped at higher generations (MVCC snapshot visibility).
//   - Thread-safe for arbitrary concurrent readers with zero locking.
type LazyDeleteSnapshot struct {
	generation   uint64
	watermarkBps uint32
	tombstones   bitmap.Bitmap
}

// Generation returns the monotonically increasing tombstone generation ID.
func (s *LazyDeleteSnapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.generation
}

// DeletedCount returns the total number of tombstoned row IDs in this snapshot.
func (s *LazyDeleteSnapshot) DeletedCount() uint32 {
	if s == nil {
		return 0
	}
	return s.tombstones.Card
}

// WatermarkBps returns the lazy dead-ID compaction threshold in basis points.
func (s *LazyDeleteSnapshot) WatermarkBps() uint32 {
	if s == nil {
		return DefaultLazyCompactWatermarkBps
	}
	return s.watermarkBps
}

// IsDeleted reports whether rowID is tombstoned in this snapshot.
func (s *LazyDeleteSnapshot) IsDeleted(rowID uint32) bool {
	if s == nil {
		return false
	}
	return s.tombstones.Contains(rowID)
}

// MarshalAppend encodes s as a fail-closed, Castagnoli CRC32C-authenticated
// VLD1 frame wrapping the canonical internal/bitmap VBM1 representation.
func (s *LazyDeleteSnapshot) MarshalAppend(dst []byte) ([]byte, error) {
	var gen uint64
	wm := DefaultLazyCompactWatermarkBps
	var bm *bitmap.Bitmap
	if s != nil {
		gen = s.generation
		wm = s.watermarkBps
		bm = &s.tombstones
	}
	if wm > vldMaxWatermarkBps {
		return dst, ErrLazyDeleteCorrupt
	}
	start := len(dst)
	var hdr [vldHeaderLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vldMagic0, vldMagic1, vldMagic2, vldMagic3
	hdr[4] = vldVersion
	binary.LittleEndian.PutUint64(hdr[8:16], gen)
	binary.LittleEndian.PutUint32(hdr[16:20], wm)
	dst = append(dst, hdr[:]...)

	var err error
	dst, err = bm.MarshalAppend(dst)
	if err != nil {
		return dst[:start], err
	}
	bodyLen := len(dst) - start - vldHeaderLen
	binary.LittleEndian.PutUint32(dst[start+20:start+24], uint32(bodyLen))
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// DecodeLazyDeleteInto validates raw fail-closed and populates dst, reusing
// dst's internal bitmap slab capacity for 0 B/op, 0 allocs/op warm decoding.
func DecodeLazyDeleteInto(raw []byte, dst *LazyDeleteSnapshot) error {
	if dst == nil || len(raw) < vldHeaderLen+vldTrailerLen {
		return ErrLazyDeleteCorrupt
	}
	if raw[0] != vldMagic0 || raw[1] != vldMagic1 || raw[2] != vldMagic2 || raw[3] != vldMagic3 {
		return ErrLazyDeleteCorrupt
	}
	if raw[4] != vldVersion || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return ErrLazyDeleteCorrupt
	}
	gen := binary.LittleEndian.Uint64(raw[8:16])
	wm := binary.LittleEndian.Uint32(raw[16:20])
	bodyLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	if wm > vldMaxWatermarkBps {
		return ErrLazyDeleteCorrupt
	}
	if uint64(vldHeaderLen)+bodyLen+uint64(vldTrailerLen) != uint64(len(raw)) {
		return ErrLazyDeleteCorrupt
	}
	crcOff := len(raw) - vldTrailerLen
	if PageChecksum(raw[:crcOff]) != binary.LittleEndian.Uint32(raw[crcOff:]) {
		return ErrLazyDeleteCorrupt
	}
	if err := bitmap.UnmarshalInto(raw[vldHeaderLen:crcOff], &dst.tombstones); err != nil {
		return ErrLazyDeleteCorrupt
	}
	dst.generation = gen
	dst.watermarkBps = wm
	return nil
}

// LazyDeleteRegistry owns the shared generation-stamped tombstone bitmap for a
// table's secondary and full-text indexes.
//
// Invariants:
//   - Readers call Current() lock-free via atomic.Pointer.Load().
//   - Writers are serialized by mu; each MarkDeleted call publishes a brand-new
//     immutable LazyDeleteSnapshot so concurrent MVCC readers never observe
//     partial updates or lose historical visibility.
type LazyDeleteRegistry struct {
	mu           sync.Mutex
	watermarkBps uint32
	current      atomic.Pointer[LazyDeleteSnapshot]
	sortBuf      []uint32
	mergeBuf     []uint32
	scratch      bitmap.Scratch
}

// NewLazyDeleteRegistry initializes an empty registry with the given lazy
// compaction watermark in basis points (defaults to 30% when watermarkBps == 0).
func NewLazyDeleteRegistry(watermarkBps uint32) *LazyDeleteRegistry {
	if watermarkBps == 0 || watermarkBps > vldMaxWatermarkBps {
		watermarkBps = DefaultLazyCompactWatermarkBps
	}
	r := &LazyDeleteRegistry{watermarkBps: watermarkBps}
	r.current.Store(&LazyDeleteSnapshot{
		generation:   0,
		watermarkBps: watermarkBps,
	})
	return r
}

// Current returns the latest immutable tombstone snapshot lock-free.
func (r *LazyDeleteRegistry) Current() *LazyDeleteSnapshot {
	if r == nil {
		return nil
	}
	return r.current.Load()
}

// IsDeleted reports whether rowID is tombstoned in the latest generation.
func (r *LazyDeleteRegistry) IsDeleted(rowID uint32) bool {
	return r.Current().IsDeleted(rowID)
}

// MarkDeleted stamps rowIDs into a new immutable tombstone generation ONCE
// without performing any random writes to secondary or full-text indexes.
// The caller's slice is never mutated.
func (r *LazyDeleteRegistry) MarkDeleted(rowIDs []uint32) *LazyDeleteSnapshot {
	if len(rowIDs) == 0 {
		return r.Current()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if cap(r.sortBuf) < len(rowIDs) {
		r.sortBuf = make([]uint32, len(rowIDs))
	}
	sorted := r.sortBuf[:len(rowIDs)]
	copy(sorted, rowIDs)
	slices.Sort(sorted)
	sorted = compactSortedUnique(sorted)
	return r.markDeletedSortedLocked(sorted)
}

// MarkDeletedSorted stamps pre-sorted rowIDs (duplicates allowed) into a new
// immutable tombstone generation without allocating a sort copy.
func (r *LazyDeleteRegistry) MarkDeletedSorted(sortedRowIDs []uint32) *LazyDeleteSnapshot {
	if len(sortedRowIDs) == 0 {
		return r.Current()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.markDeletedSortedLocked(sortedRowIDs)
}

func (r *LazyDeleteRegistry) markDeletedSortedLocked(sortedIDs []uint32) *LazyDeleteSnapshot {
	prev := r.current.Load()
	prevBM := &prev.tombstones
	if len(sortedIDs) == 0 {
		return prev
	}

	// Merge sortedIDs into prevBM per 64K-doc chunk via internal/bitmap.
	r.mergeBuf = r.mergeBuf[:0]
	pi := 0
	si := 0
	sn := len(sortedIDs)
	pn := len(prevBM.Chunks)
	changed := false

	for pi < pn || si < sn {
		var pKey uint16
		haveP := pi < pn
		if haveP {
			pKey = prevBM.Chunks[pi].Key
		}
		var sKey uint16
		haveS := si < sn
		if haveS {
			sKey = uint16(sortedIDs[si] >> bitmap.ChunkBits)
		}

		switch {
		case haveP && (!haveS || pKey < sKey):
			// Copy existing tombstones in this untouched chunk.
			prevBM.LoadChunkInto(&r.scratch.ChunkBuf, pi)
			r.scratch.IDsBuf = bitmap.MaterializeIDsInto(r.scratch.ChunkBuf[:], bitmap.ChunkSize, r.scratch.IDsBuf)
			base := uint32(pKey) << bitmap.ChunkBits
			for _, lo := range r.scratch.IDsBuf {
				r.mergeBuf = append(r.mergeBuf, base|lo)
			}
			pi++

		case haveS && (!haveP || sKey < pKey):
			// Entirely new chunk of deleted row IDs.
			var prevID uint32
			first := true
			for si < sn && uint16(sortedIDs[si]>>bitmap.ChunkBits) == sKey {
				id := sortedIDs[si]
				if first || id != prevID {
					r.mergeBuf = append(r.mergeBuf, id)
					prevID = id
					first = false
				}
				si++
			}
			changed = true

		default:
			// Overlapping 64K chunk: merge via L1 ChunkBuf.
			prevBM.LoadChunkInto(&r.scratch.ChunkBuf, pi)
			base := uint32(pKey) << bitmap.ChunkBits
			for si < sn && uint16(sortedIDs[si]>>bitmap.ChunkBits) == pKey {
				lo := sortedIDs[si] & (bitmap.ChunkSize - 1)
				w := lo >> 6
				bit := uint64(1) << (lo & 63)
				if r.scratch.ChunkBuf[w]&bit == 0 {
					r.scratch.ChunkBuf[w] |= bit
					changed = true
				}
				si++
			}
			r.scratch.IDsBuf = bitmap.MaterializeIDsInto(r.scratch.ChunkBuf[:], bitmap.ChunkSize, r.scratch.IDsBuf)
			for _, lo := range r.scratch.IDsBuf {
				r.mergeBuf = append(r.mergeBuf, base|lo)
			}
			pi++
		}
	}

	if !changed {
		return prev
	}
	next := &LazyDeleteSnapshot{
		generation:   prev.generation + 1,
		watermarkBps: r.watermarkBps,
	}
	r.scratch.RunBuf = next.tombstones.SetSorted(r.mergeBuf, r.scratch.RunBuf)
	r.current.Store(next)
	return next
}

// PostingBlock stores sorted unique row IDs for one secondary-index key or FTS
// term backed by an internal/bitmap.Bitmap.
//
// Thread-safety:
//   - Concurrent FilterLiveInto calls are safe while no writer compacts the block.
//   - Physical dead-ID compaction (CompactIfSafe) is synchronized by mu and must
//     only be called with a snapshot generation at or below the oldest active
//     MVCC reader (safeSnap).
type PostingBlock struct {
	mu   sync.RWMutex
	list bitmap.Bitmap
}

// NewPostingBlock builds a PostingBlock from rawIDs (sorted and deduplicated).
func NewPostingBlock(rawIDs []uint32) *PostingBlock {
	pb := &PostingBlock{}
	if bm := bitmap.Build(rawIDs); bm != nil {
		pb.list = *bm
	}
	return pb
}

// SetSorted replaces the block's contents with sorted unique row IDs.
func (p *PostingBlock) SetSorted(ids []uint32, runBuf []uint32) []uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.list.SetSorted(ids, runBuf)
}

// RawCard returns the current physical row-ID count (live + uncompacted dead).
func (p *PostingBlock) RawCard() uint32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.list.Card
}

// FilterLiveInto appends every live row ID (not tombstoned in snap) into dst,
// returning the filtered slice, dead count observed, and whether the dead ratio
// meets snap's lazy compaction watermark. Allocates 0 B/op, 0 allocs/op warm.
func (p *PostingBlock) FilterLiveInto(
	dst []uint32,
	snap *LazyDeleteSnapshot,
	sc *bitmap.Scratch,
) (live []uint32, deadCount uint32, shouldCompact bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return filterLiveBitmapInto(dst, &p.list, snap, sc)
}

func filterLiveBitmapInto(
	dst []uint32,
	list *bitmap.Bitmap,
	snap *LazyDeleteSnapshot,
	sc *bitmap.Scratch,
) (live []uint32, deadCount uint32, shouldCompact bool) {
	out := dst[:0]
	if list == nil || list.Card == 0 {
		return out, 0, false
	}
	if sc == nil {
		sc = &bitmap.Scratch{}
	}
	hasTombstones := snap != nil && snap.tombstones.Card > 0

	for ci := range len(list.Chunks) {
		ch := list.Chunks[ci]
		base := uint32(ch.Key) << bitmap.ChunkBits
		dIdx := -1
		if hasTombstones {
			dIdx = snap.tombstones.FindChunk(ch.Key)
		}
		if dIdx < 0 {
			// Fast path: zero tombstones in this 64K container.
			switch ch.Kind {
			case bitmap.ChunkArray:
				arr := list.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
				for _, lo := range arr {
					out = append(out, base|uint32(lo))
				}
			default:
				list.LoadChunkInto(&sc.ChunkBuf, ci)
				sc.IDsBuf = bitmap.MaterializeIDsInto(sc.ChunkBuf[:], bitmap.ChunkSize, sc.IDsBuf)
				for _, lo := range sc.IDsBuf {
					out = append(out, base|lo)
				}
			}
			continue
		}

		// L1 ANDNOT(deleteBitset) path for chunks touched by tombstones.
		list.LoadChunkInto(&sc.ChunkBuf, ci)
		snap.tombstones.AndNotChunkInto(&sc.ChunkBuf, dIdx)
		sc.IDsBuf = bitmap.MaterializeIDsInto(sc.ChunkBuf[:], bitmap.ChunkSize, sc.IDsBuf)
		for _, lo := range sc.IDsBuf {
			out = append(out, base|lo)
		}
		deadCount += ch.Card - uint32(len(sc.IDsBuf))
	}

	wm := DefaultLazyCompactWatermarkBps
	if snap != nil {
		wm = snap.watermarkBps
	}
	if deadCount > 0 && uint64(deadCount)*uint64(vldMaxWatermarkBps) >= uint64(list.Card)*uint64(wm) {
		shouldCompact = true
	}
	return out, deadCount, shouldCompact
}

// CompactIfSafeInto lazily rewrites p to physically drop tombstoned row IDs
// using caller-owned liveBuf when the dead ratio meets safeSnap's watermark.
//
// MVCC safety: safeSnap must be at or below the oldest active reader's
// snapshot generation so no live reader can lose visibility of older rows.
func (p *PostingBlock) CompactIfSafeInto(
	liveBuf []uint32,
	safeSnap *LazyDeleteSnapshot,
	sc *bitmap.Scratch,
) (outBuf []uint32, compacted bool, removed uint32) {
	if safeSnap == nil || safeSnap.tombstones.Card == 0 {
		return liveBuf[:0], false, 0
	}
	if sc == nil {
		sc = &bitmap.Scratch{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.list.Card == 0 {
		return liveBuf[:0], false, 0
	}
	live, dead, should := filterLiveBitmapInto(liveBuf, &p.list, safeSnap, sc)
	if !should {
		return live, false, 0
	}
	sc.RunBuf = p.list.SetSorted(live, sc.RunBuf)
	return live, true, dead
}

// LazySecondaryIndexes manages M independent secondary/FTS posting-block
// indexes sharing a single LazyDeleteRegistry so massive deletes execute with
// zero per-index write amplification.
type LazySecondaryIndexes struct {
	registry *LazyDeleteRegistry
	indexes  []map[uint64]*PostingBlock
}

// NewLazySecondaryIndexes creates indexCount secondary indexes sharing registry.
func NewLazySecondaryIndexes(registry *LazyDeleteRegistry, indexCount int) *LazySecondaryIndexes {
	if registry == nil {
		registry = NewLazyDeleteRegistry(DefaultLazyCompactWatermarkBps)
	}
	idxs := make([]map[uint64]*PostingBlock, indexCount)
	for i := range idxs {
		idxs[i] = make(map[uint64]*PostingBlock)
	}
	return &LazySecondaryIndexes{
		registry: registry,
		indexes:  idxs,
	}
}

// Registry returns the shared tombstone registry.
func (s *LazySecondaryIndexes) Registry() *LazyDeleteRegistry { return s.registry }

// SetPosting installs a posting block for (indexID, key).
func (s *LazySecondaryIndexes) SetPosting(indexID int, key uint64, block *PostingBlock) error {
	if indexID < 0 || indexID >= len(s.indexes) {
		return ErrLazyDeleteIndexRange
	}
	s.indexes[indexID][key] = block
	return nil
}

// LookupLiveInto returns live row IDs for (indexID, key) filtered through snap
// (defaults to the latest generation when snap == nil) with 0 B/op, 0 allocs/op warm.
func (s *LazySecondaryIndexes) LookupLiveInto(
	indexID int,
	key uint64,
	dst []uint32,
	snap *LazyDeleteSnapshot,
	sc *bitmap.Scratch,
) ([]uint32, uint32, bool, error) {
	if indexID < 0 || indexID >= len(s.indexes) {
		return dst[:0], 0, false, ErrLazyDeleteIndexRange
	}
	if snap == nil {
		snap = s.registry.Current()
	}
	blk := s.indexes[indexID][key]
	if blk == nil {
		return dst[:0], 0, false, nil
	}
	live, dead, compact := blk.FilterLiveInto(dst, snap, sc)
	return live, dead, compact, nil
}

// MaybeCompactBlock triggers lazy physical dead-ID compaction on (indexID, key)
// when its dead ratio at safeSnap meets or exceeds the configured watermark.
func (s *LazySecondaryIndexes) MaybeCompactBlock(
	indexID int,
	key uint64,
	liveBuf []uint32,
	safeSnap *LazyDeleteSnapshot,
	sc *bitmap.Scratch,
) ([]uint32, bool, uint32, error) {
	if indexID < 0 || indexID >= len(s.indexes) {
		return liveBuf[:0], false, 0, ErrLazyDeleteIndexRange
	}
	blk := s.indexes[indexID][key]
	if blk == nil {
		return liveBuf[:0], false, 0, nil
	}
	live, compacted, removed := blk.CompactIfSafeInto(liveBuf, safeSnap, sc)
	return live, compacted, removed, nil
}

func compactSortedUnique(ids []uint32) []uint32 {
	if len(ids) <= 1 {
		return ids
	}
	n := 1
	for i := 1; i < len(ids); i++ {
		if ids[i] != ids[n-1] {
			ids[n] = ids[i]
			n++
		}
	}
	return ids[:n]
}
