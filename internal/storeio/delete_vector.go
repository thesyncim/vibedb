package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

const (
	vdvMagic0     = 'V'
	vdvMagic1     = 'D'
	vdvMagic2     = 'V'
	vdvMagic3     = '1'
	vdvVersion    = 1
	vdvHeaderLen  = 24
	vdvEntryHdr   = 16
	vdvTrailerLen = 4

	entryFlagDropped uint8 = 1 << 0
)

var vdvCRCTable = crc32c.Table

// ErrDeleteVectorCorrupt reports a truncated, malformed, overflowed, or
// checksum-failed VDV1 delete-vector frame.
var ErrDeleteVectorCorrupt = errors.New("storeio: corrupt VDV1 delete vector")

// ErrDeleteVectorTxOrder reports an out-of-order or zero transaction ID.
var ErrDeleteVectorTxOrder = errors.New("storeio: delete transaction ID must be strictly positive and non-decreasing")

// LeafZoneMap describes a leaf's immutable key bounds and row count for O(1)
// Tier 0 whole-leaf drop and range pruning. All fields are scalar.
type LeafZoneMap struct {
	ID       uint64
	RowCount uint32
	MinKey   int64
	MaxKey   int64
}

// DeleteStats summarizes the work performed by a bulk delete operation.
type DeleteStats struct {
	LeavesDropped   int
	LeavesSkipped   int
	LeavesPartial   int
	RowsDroppedFast uint64
}

// CompactStats summarizes a Tier 2 lazy leaf compaction pass.
type CompactStats struct {
	InputRows     int
	SurvivingRows int
	DeadRows      int
}

// DeleteScanScratch holds reusable caller-owned working memory for zero-alloc
// roaring delete evaluation, mask generation, and compaction.
type DeleteScanScratch struct {
	ChunkBuf [bitmap.ChunkWords]uint64
	RunBuf   []uint32
	PosBuf   []uint32
}

// deleteVersionEntry records one committed or staged MVCC delete delta on a
// leaf. When dropped is true, the entire leaf is logically removed at txID
// without allocating any bitmap container.
type deleteVersionEntry struct {
	txID    uint64
	flags   uint8
	deleted bitmap.Bitmap
}

// LeafDeleteVector holds ordered, versioned positional deletes for one leaf.
//
// Invariants:
//   - entries are ordered by non-decreasing positive txID.
//   - A row position p is deleted at readTx iff at least one active entry has
//     entry.txID <= readTx and either entry.flags&entryFlagDropped != 0 or
//     entry.deleted.Contains(p).
//   - For contiguous deletes, internal/bitmap automatically selects ChunkRun
//     (4 B per contiguous range across up to 65,536 rows).
//
// Thread-safety: readers may concurrently call IsDeleted, LiveMaskInto,
// ScanLiveInto, and MarshalAppend on an immutable LeafDeleteVector. Writers
// must serialize mutation (ApplySortedDeletes, MarkDropped, RollbackTx, Reset)
// externally or publish updated snapshots atomically.
type LeafDeleteVector struct {
	LeafID   uint64
	RowCount uint32
	entries  []deleteVersionEntry
}

// Reset clears l while retaining slice capacity for reuse.
func (l *LeafDeleteVector) Reset(leafID uint64, rowCount uint32) {
	l.LeafID = leafID
	l.RowCount = rowCount
	for i := range l.entries {
		l.entries[i].txID = 0
		l.entries[i].flags = 0
		l.entries[i].deleted.Card = 0
		l.entries[i].deleted.Chunks = l.entries[i].deleted.Chunks[:0]
		l.entries[i].deleted.Arrays = l.entries[i].deleted.Arrays[:0]
		l.entries[i].deleted.Bitmaps = l.entries[i].deleted.Bitmaps[:0]
		l.entries[i].deleted.Runs = l.entries[i].deleted.Runs[:0]
	}
	l.entries = l.entries[:0]
}

// EntryCount returns the number of retained MVCC delete entries on l.
func (l *LeafDeleteVector) EntryCount() int {
	if l == nil {
		return 0
	}
	return len(l.entries)
}

// EstimatedBytes returns the approximate in-memory footprint of l.
func (l *LeafDeleteVector) EstimatedBytes() int {
	if l == nil {
		return 0
	}
	total := len(l.entries) * 16
	for i := range l.entries {
		total += l.entries[i].deleted.EstimatedBytes()
	}
	return total
}

// MarkDropped records an O(1) Tier 0 whole-leaf drop at txID.
func (l *LeafDeleteVector) MarkDropped(txID uint64) error {
	if txID == 0 || (len(l.entries) > 0 && txID < l.entries[len(l.entries)-1].txID) {
		return ErrDeleteVectorTxOrder
	}
	if n := len(l.entries); n > 0 && l.entries[n-1].txID == txID {
		l.entries[n-1].flags |= entryFlagDropped
		return nil
	}
	l.entries = appendEntrySlot(l.entries)
	e := &l.entries[len(l.entries)-1]
	e.txID = txID
	e.flags = entryFlagDropped
	e.deleted.Card = 0
	e.deleted.Chunks = e.deleted.Chunks[:0]
	e.deleted.Arrays = e.deleted.Arrays[:0]
	e.deleted.Bitmaps = e.deleted.Bitmaps[:0]
	e.deleted.Runs = e.deleted.Runs[:0]
	return nil
}

// ApplySortedDeletes records a Tier 1 roaring positional delete entry for the
// sorted unique row positions in sortedPos at txID, reusing scratch.RunBuf.
func (l *LeafDeleteVector) ApplySortedDeletes(sortedPos []uint32, txID uint64, scratch *DeleteScanScratch) error {
	if txID == 0 || (len(l.entries) > 0 && txID < l.entries[len(l.entries)-1].txID) {
		return ErrDeleteVectorTxOrder
	}
	if len(sortedPos) == 0 {
		return nil
	}
	if sortedPos[len(sortedPos)-1] >= l.RowCount {
		return ErrDeleteVectorCorrupt
	}
	var runBuf []uint32
	if scratch != nil {
		runBuf = scratch.RunBuf
	}
	if n := len(l.entries); n > 0 && l.entries[n-1].txID == txID {
		e := &l.entries[n-1]
		if e.flags&entryFlagDropped != 0 {
			return nil
		}
		if e.deleted.Card == 0 {
			runBuf = e.deleted.SetSorted(sortedPos, runBuf)
			if scratch != nil {
				scratch.RunBuf = runBuf
			}
			return nil
		}
	}
	l.entries = appendEntrySlot(l.entries)
	e := &l.entries[len(l.entries)-1]
	e.txID = txID
	e.flags = 0
	runBuf = e.deleted.SetSorted(sortedPos, runBuf)
	if scratch != nil {
		scratch.RunBuf = runBuf
	}
	return nil
}

// RollbackTx reverts all delete entries tagged with txID in O(touched entries).
// Returns the number of entries removed.
func (l *LeafDeleteVector) RollbackTx(txID uint64) int {
	if l == nil || txID == 0 || len(l.entries) == 0 {
		return 0
	}
	write := 0
	removed := 0
	for read := range l.entries {
		if l.entries[read].txID == txID {
			removed++
			continue
		}
		if write != read {
			l.entries[write], l.entries[read] = l.entries[read], l.entries[write]
		}
		write++
	}
	l.entries = l.entries[:write]
	return removed
}

// IsDroppedAt reports whether l has a Tier 0 whole-leaf drop visible at readTx.
func (l *LeafDeleteVector) IsDroppedAt(readTx uint64) bool {
	if l == nil {
		return false
	}
	for i := range l.entries {
		e := &l.entries[i]
		if e.txID > readTx {
			break
		}
		if e.flags&entryFlagDropped != 0 {
			return true
		}
	}
	return false
}

// IsDeleted reports whether rowPos is deleted at readTx.
func (l *LeafDeleteVector) IsDeleted(rowPos uint32, readTx uint64) bool {
	if l == nil {
		return false
	}
	for i := range l.entries {
		e := &l.entries[i]
		if e.txID > readTx {
			break
		}
		if e.flags&entryFlagDropped != 0 {
			return true
		}
		if e.deleted.Contains(rowPos) {
			return true
		}
	}
	return false
}

// LiveMaskChunkInto populates dst with the live-row bitmask for one 64K-row
// chunk (chunkKey = rowPos >> 16) at readTx using bitwise ANDNOT over
// internal/bitmap containers. Returns true if at least one row in the chunk
// survives. Warm calls perform 0 allocations.
func (l *LeafDeleteVector) LiveMaskChunkInto(
	chunkKey uint16,
	rowCount uint32,
	readTx uint64,
	dst *[bitmap.ChunkWords]uint64,
) bool {
	base := uint32(chunkKey) << bitmap.ChunkBits
	if base >= rowCount {
		clear(dst[:])
		return false
	}
	chunkRows := rowCount - base
	if chunkRows > bitmap.ChunkSize {
		chunkRows = bitmap.ChunkSize
	}
	if l != nil && l.IsDroppedAt(readTx) {
		clear(dst[:])
		return false
	}
	fullWords := int(chunkRows >> 6)
	tailBits := chunkRows & 63
	for w := range fullWords {
		dst[w] = ^uint64(0)
	}
	if tailBits != 0 {
		dst[fullWords] = (uint64(1) << uint(tailBits)) - 1
		clear(dst[fullWords+1:])
	} else {
		clear(dst[fullWords:])
	}
	if l != nil {
		for i := range l.entries {
			e := &l.entries[i]
			if e.txID > readTx {
				break
			}
			if ci := e.deleted.FindChunk(chunkKey); ci >= 0 {
				e.deleted.AndNotChunkInto(dst, ci)
			}
		}
	}
	var any uint64
	for w := range bitmap.ChunkWords {
		any |= dst[w]
	}
	return any != 0
}

// DeadCountAt returns the exact count of deleted rows visible at readTx for a
// leaf of rowCount rows, reusing scratch.ChunkBuf (0 allocs warm).
func (l *LeafDeleteVector) DeadCountAt(rowCount uint32, readTx uint64, scratch *DeleteScanScratch) uint32 {
	if l == nil || rowCount == 0 || len(l.entries) == 0 {
		return 0
	}
	if l.IsDroppedAt(readTx) {
		return rowCount
	}
	// Single visible bitmap entry fast path: cardinality is exact in O(1).
	visCount := 0
	var only *deleteVersionEntry
	for i := range l.entries {
		e := &l.entries[i]
		if e.txID > readTx {
			break
		}
		if e.deleted.Card > 0 {
			visCount++
			only = e
		}
	}
	if visCount == 0 {
		return 0
	}
	if visCount == 1 {
		if only.deleted.Card > rowCount {
			return rowCount
		}
		return only.deleted.Card
	}
	// Multiple visible delete deltas may overlap: count via ANDNOT mask.
	chunks := (rowCount + bitmap.ChunkSize - 1) >> bitmap.ChunkBits
	var live uint32
	for c := range chunks {
		if !l.LiveMaskChunkInto(uint16(c), rowCount, readTx, &scratch.ChunkBuf) {
			continue
		}
		for w := range bitmap.ChunkWords {
			live += uint32(bits.OnesCount64(scratch.ChunkBuf[w]))
		}
	}
	if live >= rowCount {
		return 0
	}
	return rowCount - live
}

// ScanLiveInto appends every surviving row position (< rowCount) at readTx to
// dst[:0] using bitwise ANDNOT over roaring containers (0 allocs warm).
func (l *LeafDeleteVector) ScanLiveInto(
	rowCount uint32,
	readTx uint64,
	dst []uint32,
	scratch *DeleteScanScratch,
) []uint32 {
	out := dst[:0]
	if rowCount == 0 {
		return out
	}
	if l != nil && l.IsDroppedAt(readTx) {
		return out
	}
	chunks := (rowCount + bitmap.ChunkSize - 1) >> bitmap.ChunkBits
	for c := range chunks {
		if !l.LiveMaskChunkInto(uint16(c), rowCount, readTx, &scratch.ChunkBuf) {
			continue
		}
		base := uint32(c) << bitmap.ChunkBits
		for w, word := range scratch.ChunkBuf {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				out = append(out, base+uint32(w<<6)+uint32(bit))
				word &= word - 1
			}
		}
	}
	return out
}

// MarshalAppend encodes l into canonical VDV1 binary format protected by a
// Castagnoli CRC32C trailer. Each entry embeds its internal/bitmap VBM1 frame
// directly.
func (l *LeafDeleteVector) MarshalAppend(dst []byte) ([]byte, error) {
	if l == nil {
		return dst, ErrDeleteVectorCorrupt
	}
	start := len(dst)
	dst = slices.Grow(dst, vdvHeaderLen+vdvTrailerLen)[:start+vdvHeaderLen]
	hdr := dst[start : start+vdvHeaderLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = vdvMagic0, vdvMagic1, vdvMagic2, vdvMagic3
	hdr[4] = vdvVersion
	hdr[5], hdr[6], hdr[7] = 0, 0, 0
	binary.LittleEndian.PutUint64(hdr[8:16], l.LeafID)
	binary.LittleEndian.PutUint32(hdr[16:20], l.RowCount)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(l.entries)))

	for i := range l.entries {
		e := &l.entries[i]
		if e.txID == 0 || (i > 0 && e.txID < l.entries[i-1].txID) {
			return dst[:start], ErrDeleteVectorTxOrder
		}
		entryStart := len(dst)
		dst = slices.Grow(dst, vdvEntryHdr)[:entryStart+vdvEntryHdr]
		var err error
		if e.flags&entryFlagDropped == 0 {
			dst, err = e.deleted.MarshalAppend(dst)
			if err != nil {
				return dst[:start], err
			}
		}
		payloadLen := len(dst) - (entryStart + vdvEntryHdr)
		eh := dst[entryStart : entryStart+vdvEntryHdr]
		binary.LittleEndian.PutUint64(eh[0:8], e.txID)
		eh[8] = e.flags
		eh[9], eh[10], eh[11] = 0, 0, 0
		binary.LittleEndian.PutUint32(eh[12:16], uint32(payloadLen))
	}

	crc := crc32.Checksum(dst[start:], vdvCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// UnmarshalDeleteVectorInto decodes and verifies a VDV1 frame into dst,
// reusing slab capacity for 0 B/op, 0 allocs/op on warm calls. Fails closed
// with ErrDeleteVectorCorrupt on any malformed header, bad CRC32C, out-of-order
// txID, invalid flag, length mismatch, or corrupt embedded VBM1 payload.
func UnmarshalDeleteVectorInto(src []byte, dst *LeafDeleteVector) error {
	if dst == nil || len(src) < vdvHeaderLen+vdvTrailerLen {
		return ErrDeleteVectorCorrupt
	}
	if src[0] != vdvMagic0 || src[1] != vdvMagic1 || src[2] != vdvMagic2 || src[3] != vdvMagic3 {
		return ErrDeleteVectorCorrupt
	}
	if src[4] != vdvVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return ErrDeleteVectorCorrupt
	}
	crcOff := len(src) - vdvTrailerLen
	if crc32.Checksum(src[:crcOff], vdvCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrDeleteVectorCorrupt
	}
	leafID := binary.LittleEndian.Uint64(src[8:16])
	rowCount := binary.LittleEndian.Uint32(src[16:20])
	entryCount := uint64(binary.LittleEndian.Uint32(src[20:24]))
	if entryCount > uint64((crcOff-vdvHeaderLen)/vdvEntryHdr) {
		return ErrDeleteVectorCorrupt
	}

	dst.Reset(leafID, rowCount)
	pos := vdvHeaderLen
	var prevTx uint64
	for i := range int(entryCount) {
		if pos+vdvEntryHdr > crcOff {
			return ErrDeleteVectorCorrupt
		}
		txID := binary.LittleEndian.Uint64(src[pos : pos+8])
		flags := src[pos+8]
		rsv0, rsv1, rsv2 := src[pos+9], src[pos+10], src[pos+11]
		payloadLen := uint64(binary.LittleEndian.Uint32(src[pos+12 : pos+16]))
		pos += vdvEntryHdr
		if rsv0 != 0 || rsv1 != 0 || rsv2 != 0 || flags&^entryFlagDropped != 0 {
			return ErrDeleteVectorCorrupt
		}
		if txID == 0 || (i > 0 && txID < prevTx) {
			return ErrDeleteVectorCorrupt
		}
		prevTx = txID
		if payloadLen > uint64(crcOff-pos) {
			return ErrDeleteVectorCorrupt
		}
		dst.entries = appendEntrySlot(dst.entries)
		e := &dst.entries[len(dst.entries)-1]
		e.txID = txID
		e.flags = flags
		if flags&entryFlagDropped != 0 {
			if payloadLen != 0 {
				return ErrDeleteVectorCorrupt
			}
			continue
		}
		if err := bitmap.UnmarshalInto(src[pos:pos+int(payloadLen)], &e.deleted); err != nil {
			return ErrDeleteVectorCorrupt
		}
		pos += int(payloadLen)
	}
	if pos != crcOff {
		return ErrDeleteVectorCorrupt
	}
	return nil
}

// DeleteTable coordinates Tier 0 zone-map whole-leaf drops, Tier 1 versioned
// roaring positional delete vectors, and Tier 2 threshold lazy compaction
// across a collection of leaves.
//
// Thread-safety: single-writer / externally synchronized mutation; concurrent
// readers may query immutable snapshots safely.
type DeleteTable struct {
	zones   []LeafZoneMap
	vectors []LeafDeleteVector
}

// NewDeleteTable allocates a DeleteTable for the given leaf zone-maps.
func NewDeleteTable(zones []LeafZoneMap) *DeleteTable {
	dt := &DeleteTable{
		zones:   make([]LeafZoneMap, len(zones)),
		vectors: make([]LeafDeleteVector, len(zones)),
	}
	copy(dt.zones, zones)
	for i := range zones {
		dt.vectors[i].LeafID = zones[i].ID
		dt.vectors[i].RowCount = zones[i].RowCount
	}
	return dt
}

// Len returns the number of leaves tracked by dt.
func (dt *DeleteTable) Len() int { return len(dt.zones) }

// LeafVector returns a pointer to the delete vector for leafIdx.
func (dt *DeleteTable) LeafVector(leafIdx int) *LeafDeleteVector {
	return &dt.vectors[leafIdx]
}

// DeleteWhereLT applies a Tier 0 whole-leaf drop to every leaf whose MaxKey <
// cutoff, skips leaves with MinKey >= cutoff, and reports partial-overlap
// leaves in stats.LeavesPartial for Tier 1 row-position stamping.
func (dt *DeleteTable) DeleteWhereLT(cutoff int64, txID uint64) (DeleteStats, error) {
	var st DeleteStats
	for i := range dt.zones {
		z := &dt.zones[i]
		if dt.vectors[i].IsDroppedAt(txID) {
			st.LeavesSkipped++
			continue
		}
		if z.MaxKey < cutoff {
			if err := dt.vectors[i].MarkDropped(txID); err != nil {
				return st, err
			}
			st.LeavesDropped++
			st.RowsDroppedFast += uint64(z.RowCount)
			continue
		}
		if z.MinKey >= cutoff {
			st.LeavesSkipped++
			continue
		}
		st.LeavesPartial++
	}
	return st, nil
}

// DeleteWhereEq applies a Tier 0 whole-leaf drop to every leaf whose zone-map
// is strictly constant at val (MinKey == MaxKey == val).
func (dt *DeleteTable) DeleteWhereEq(val int64, txID uint64) (DeleteStats, error) {
	var st DeleteStats
	for i := range dt.zones {
		z := &dt.zones[i]
		if dt.vectors[i].IsDroppedAt(txID) || z.MaxKey < val || z.MinKey > val {
			st.LeavesSkipped++
			continue
		}
		if z.MinKey == val && z.MaxKey == val {
			if err := dt.vectors[i].MarkDropped(txID); err != nil {
				return st, err
			}
			st.LeavesDropped++
			st.RowsDroppedFast += uint64(z.RowCount)
			continue
		}
		st.LeavesPartial++
	}
	return st, nil
}

// DeleteWhereRange applies a Tier 0 whole-leaf drop to every leaf fully inside
// [lo, hi] (inclusive).
func (dt *DeleteTable) DeleteWhereRange(lo, hi int64, txID uint64) (DeleteStats, error) {
	var st DeleteStats
	if hi < lo {
		return st, nil
	}
	for i := range dt.zones {
		z := &dt.zones[i]
		if dt.vectors[i].IsDroppedAt(txID) || z.MaxKey < lo || z.MinKey > hi {
			st.LeavesSkipped++
			continue
		}
		if z.MinKey >= lo && z.MaxKey <= hi {
			if err := dt.vectors[i].MarkDropped(txID); err != nil {
				return st, err
			}
			st.LeavesDropped++
			st.RowsDroppedFast += uint64(z.RowCount)
			continue
		}
		st.LeavesPartial++
	}
	return st, nil
}

// RollbackTx reverts all Tier 0 drops and Tier 1 positional deletes tagged
// with txID across dt. Returns the total number of entries reverted.
func (dt *DeleteTable) RollbackTx(txID uint64) int {
	total := 0
	for i := range dt.vectors {
		total += dt.vectors[i].RollbackTx(txID)
	}
	return total
}

// ShouldCompact reports whether leafIdx has reached or exceeded thresholdPct
// (e.g. 50 for 50%) dead rows at readTx using exact integer arithmetic.
func (dt *DeleteTable) ShouldCompact(leafIdx int, readTx uint64, thresholdPct uint32, scratch *DeleteScanScratch) bool {
	z := &dt.zones[leafIdx]
	if z.RowCount == 0 {
		return false
	}
	dead := dt.vectors[leafIdx].DeadCountAt(z.RowCount, readTx, scratch)
	return uint64(dead)*100 >= uint64(z.RowCount)*uint64(thresholdPct)
}

// CompactSliceInto performs a Tier 2 single-pass gather-copy of surviving rows
// from values into dst[:0], avoiding background compaction storms.
func CompactSliceInto[T any](
	values []T,
	dv *LeafDeleteVector,
	readTx uint64,
	dst []T,
	scratch *DeleteScanScratch,
) ([]T, CompactStats) {
	n := len(values)
	out := dst[:0]
	st := CompactStats{InputRows: n}
	if n == 0 {
		return out, st
	}
	if dv != nil && dv.IsDroppedAt(readTx) {
		st.DeadRows = n
		return out, st
	}
	if dv == nil || len(dv.entries) == 0 {
		out = append(out, values...)
		st.SurvivingRows = n
		return out, st
	}
	rowCount := uint32(n)
	chunks := (rowCount + bitmap.ChunkSize - 1) >> bitmap.ChunkBits
	for c := range chunks {
		if !dv.LiveMaskChunkInto(uint16(c), rowCount, readTx, &scratch.ChunkBuf) {
			continue
		}
		base := uint32(c) << bitmap.ChunkBits
		for w, word := range scratch.ChunkBuf {
			if word == ^uint64(0) {
				start := int(base + uint32(w<<6))
				end := min(start+64, n)
				out = append(out, values[start:end]...)
				continue
			}
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				idx := int(base + uint32(w<<6) + uint32(bit))
				if idx < n {
					out = append(out, values[idx])
				}
				word &= word - 1
			}
		}
	}
	st.SurvivingRows = len(out)
	st.DeadRows = n - len(out)
	return out, st
}

func appendEntrySlot(entries []deleteVersionEntry) []deleteVersionEntry {
	if len(entries) < cap(entries) {
		return entries[:len(entries)+1]
	}
	return append(entries, deleteVersionEntry{})
}
