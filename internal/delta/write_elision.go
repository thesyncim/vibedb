package delta

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	// MagicWEL1 is the canonical 4-byte little-endian magic for WEL1 frames.
	MagicWEL1 uint32 = 0x314c4557 // "WEL1"

	welVersion    = 1
	welHeaderSize = 24
	welTrailerLen = 4
	// MaxElisionCols is the maximum number of columns tracked by a uint64 changedMask.
	MaxElisionCols = 64
)

var (
	// ErrElisionFull reports that the open-addressed WriteElisionBuffer reached
	// its load-factor cap and must be flushed before accepting new keys.
	ErrElisionFull = errors.New("delta: write elision buffer full")
	// ErrInvalidElisionInput reports invalid column counts or mismatched row slices.
	ErrInvalidElisionInput = errors.New("delta: invalid write elision input")
	// ErrCorruptWEL1 reports a malformed, truncated, or checksum-failed WEL1 frame.
	ErrCorruptWEL1 = errors.New("delta: corrupt WEL1 frame")
)

// ElisionOutcome classifies how Submit handled an incoming row update.
type ElisionOutcome uint8

const (
	// ElisionRecorded inserted a new dirty row entry into the current batch.
	ElisionRecorded ElisionOutcome = iota
	// ElisionCollapsed merged the update into an existing hot key in the batch.
	ElisionCollapsed
	// ElisionNoOp elided an idempotent update whose incoming values matched current state.
	ElisionNoOp
)

// WriteElisionStats reports exact write-elision, coalescing, and WAL byte metrics.
type WriteElisionStats struct {
	Submitted       uint64
	AffectedRows    uint64
	NoOpElided      uint64
	HotCollapsed    uint64
	ABACancelled    uint64
	EmittedEntries  uint64
	EmittedCols     uint64
	RawFullRowBytes uint64
	EmittedWALBytes uint64
	FlushCount      uint64
}

// WriteElisionBuffer is a pointer-free, open-addressed batch coalescer that
// combines three write-reduction mechanisms with 0 B/op, 0 allocs/op warm:
//  1. Same-batch hot-key collapse: merges repeated updates to the same key
//     into one net XOR delta (including ABA cancellation when state reverts).
//  2. Zero-diff ORM no-op elision: emits 0 WAL bytes and 0 dirty entries when
//     changedMask == 0 while preserving affected_rows = 1.
//  3. Minimal-column XOR delta emission (WEL1): writes only changed columns as
//     varint-encoded XOR deltas protected by Castagnoli CRC32C.
//
// Not safe for concurrent use; give each writer/group-commit lane its own instance.
// Zero goroutines, zero CGO, pure safe Go.
type WriteElisionBuffer struct {
	cols     int
	capSlots int
	mask     uint64
	maxLoad  int
	gen      uint32
	active   int
	batchSeq uint32
	affected uint64

	// Pointer-free flat slabs (zero Go pointers).
	slotGen  []uint32
	keys     []uint64
	changed  []uint64
	order    []uint32 // dense list of active slot indices for O(active) flush
	baseVals []uint64 // capSlots * cols
	curVals  []uint64 // capSlots * cols

	stats WriteElisionStats
}

// NewWriteElisionBuffer creates a buffer tracking cols (1..64) uint64 columns
// with capacity rounded up to a power of two (minimum 64).
func NewWriteElisionBuffer(cols, capacity int) (*WriteElisionBuffer, error) {
	if cols <= 0 || cols > MaxElisionCols || capacity <= 0 {
		return nil, ErrInvalidElisionInput
	}
	sz := 64
	for sz < capacity {
		sz <<= 1
	}
	maxLoad := (sz * 3) / 4
	return &WriteElisionBuffer{
		cols:     cols,
		capSlots: sz,
		mask:     uint64(sz - 1),
		maxLoad:  maxLoad,
		gen:      1,
		slotGen:  make([]uint32, sz),
		keys:     make([]uint64, sz),
		changed:  make([]uint64, sz),
		order:    make([]uint32, 0, maxLoad),
		baseVals: make([]uint64, sz*cols),
		curVals:  make([]uint64, sz*cols),
	}, nil
}

// Stats returns cumulative elision and coalescing statistics.
func (b *WriteElisionBuffer) Stats() WriteElisionStats { return b.stats }

// ResetStats zeroes cumulative statistics without discarding buffered entries.
func (b *WriteElisionBuffer) ResetStats() { b.stats = WriteElisionStats{} }

// Active returns the number of distinct keys currently tracked in this batch.
func (b *WriteElisionBuffer) Active() int { return b.active }

// Reset clears the batch in O(1) via generation bump (clearing slotGen only on
// uint32 wraparound). Allocates 0 bytes.
func (b *WriteElisionBuffer) Reset() {
	b.active = 0
	b.affected = 0
	b.order = b.order[:0]
	b.gen++
	if b.gen == 0 {
		clear(b.slotGen)
		b.gen = 1
	}
}

func elisionHash(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	return k ^ (k >> 31)
}

func maskByteWidth(cols int) int {
	switch {
	case cols <= 8:
		return 1
	case cols <= 16:
		return 2
	case cols <= 32:
		return 4
	default:
		return 8
	}
}

func appendMask(dst []byte, m uint64, width int) []byte {
	switch width {
	case 1:
		return append(dst, byte(m))
	case 2:
		return binary.LittleEndian.AppendUint16(dst, uint16(m))
	case 4:
		return binary.LittleEndian.AppendUint32(dst, uint32(m))
	default:
		return binary.LittleEndian.AppendUint64(dst, m)
	}
}

func readMask(src []byte, width int) (uint64, bool) {
	if len(src) < width {
		return 0, false
	}
	switch width {
	case 1:
		return uint64(src[0]), true
	case 2:
		return uint64(binary.LittleEndian.Uint16(src[:2])), true
	case 4:
		return uint64(binary.LittleEndian.Uint32(src[:4])), true
	default:
		return binary.LittleEndian.Uint64(src[:8]), true
	}
}

// Submit submits an UPDATE for key comparing incoming after against the active
// batch row (if key is already buffered) or against before (otherwise).
// Warm calls execute with 0 B/op, 0 allocs/op.
func (b *WriteElisionBuffer) Submit(key uint64, before, after []uint64) (ElisionOutcome, error) {
	cols := b.cols
	if len(before) != cols || len(after) != cols {
		return ElisionNoOp, ErrInvalidElisionInput
	}
	b.stats.Submitted++
	b.stats.AffectedRows++
	b.affected++
	b.stats.RawFullRowBytes += uint64(8 + cols*8)

	slot := elisionHash(key) & b.mask
	gen := b.gen
	for {
		if b.slotGen[slot] != gen {
			// Empty slot: compute diff against before; skip inserting if no-op.
			var diff uint64
			for c := range cols {
				if after[c] != before[c] {
					diff |= uint64(1) << uint(c)
				}
			}
			if diff == 0 {
				b.stats.NoOpElided++
				return ElisionNoOp, nil
			}
			if b.active >= b.maxLoad {
				// Revert counters so caller can flush and retry cleanly.
				b.stats.Submitted--
				b.stats.AffectedRows--
				b.affected--
				b.stats.RawFullRowBytes -= uint64(8 + cols*8)
				return ElisionNoOp, ErrElisionFull
			}
			off := int(slot) * cols
			copy(b.baseVals[off:off+cols], before)
			copy(b.curVals[off:off+cols], after)
			b.slotGen[slot] = gen
			b.keys[slot] = key
			b.changed[slot] = diff
			b.order = append(b.order, uint32(slot))
			b.active++
			return ElisionRecorded, nil
		}
		if b.keys[slot] == key {
			// Hot key hit: diff against current buffered values and recompute net mask.
			off := int(slot) * cols
			cur := b.curVals[off : off+cols]
			base := b.baseVals[off : off+cols]
			var stepDiff uint64
			for c := range cols {
				if after[c] != cur[c] {
					stepDiff |= uint64(1) << uint(c)
				}
			}
			if stepDiff == 0 {
				b.stats.NoOpElided++
				return ElisionNoOp, nil
			}
			prevChanged := b.changed[slot]
			var netMask uint64
			for c := range cols {
				av := after[c]
				cur[c] = av
				if av != base[c] {
					netMask |= uint64(1) << uint(c)
				}
			}
			b.changed[slot] = netMask
			b.stats.HotCollapsed++
			if prevChanged != 0 && netMask == 0 {
				b.stats.ABACancelled++
			}
			return ElisionCollapsed, nil
		}
		slot = (slot + 1) & b.mask
	}
}

// FlushInto encodes all net-dirty entries in the current batch into a WEL1
// Castagnoli CRC32C-authenticated frame appended to dst and resets the buffer
// in O(1). If zero entries have changedMask != 0, emits 0 bytes (skips even
// the frame header). Warm calls with sufficient dst cap allocate 0 B/op, 0 allocs/op.
func (b *WriteElisionBuffer) FlushInto(dst []byte) ([]byte, int) {
	dirtyCount := 0
	for _, s := range b.order {
		if b.changed[s] != 0 {
			dirtyCount++
		}
	}
	b.stats.FlushCount++
	if dirtyCount == 0 {
		b.Reset()
		return dst, 0
	}

	cols := b.cols
	mWidth := maskByteWidth(cols)
	start := len(dst)
	// Worst-case reservation for single-pass zero-alloc write.
	maxEntry := 8 + mWidth + cols*binary.MaxVarintLen64
	dst = slices.Grow(dst, welHeaderSize+dirtyCount*maxEntry+welTrailerLen)
	dst = append(dst, make([]byte, welHeaderSize)...)
	hdr := dst[start : start+welHeaderSize]
	binary.LittleEndian.PutUint32(hdr[0:4], MagicWEL1)
	hdr[4] = welVersion
	hdr[5] = byte(cols)
	hdr[6], hdr[7] = 0, 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(dirtyCount))
	b.batchSeq++
	binary.LittleEndian.PutUint32(hdr[12:16], b.batchSeq)
	binary.LittleEndian.PutUint64(hdr[16:24], b.affected)

	emittedCols := uint64(0)
	var vbuf [binary.MaxVarintLen64]byte
	for _, s := range b.order {
		m := b.changed[s]
		if m == 0 {
			continue
		}
		dst = binary.LittleEndian.AppendUint64(dst, b.keys[s])
		dst = appendMask(dst, m, mWidth)
		off := int(s) * cols
		base := b.baseVals[off : off+cols]
		cur := b.curVals[off : off+cols]
		for m != 0 {
			c := bits.TrailingZeros64(m)
			xor := cur[c] ^ base[c]
			n := binary.PutUvarint(vbuf[:], xor)
			dst = append(dst, vbuf[:n]...)
			emittedCols++
			m &= m - 1
		}
	}
	crc := crc32.Checksum(dst[start:], castagnoliTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)

	b.stats.EmittedEntries += uint64(dirtyCount)
	b.stats.EmittedCols += emittedCols
	b.stats.EmittedWALBytes += uint64(len(dst) - start)
	b.Reset()
	return dst, dirtyCount
}

// WEL1Header holds decoded header fields from a validated WEL1 frame.
type WEL1Header struct {
	Cols          int
	EntryCount    uint32
	BatchSeq      uint32
	TotalAffected uint64
}

// ApplyWEL1 validates a WEL1 frame fail-closed (magic, version, reserved bytes,
// CRC32C, exact length, valid column bits, non-zero masks, varint bounds) and
// invokes apply(key, col, xorDelta) for every changed column in every entry.
func ApplyWEL1(src []byte, apply func(key uint64, col int, xorDelta uint64)) (WEL1Header, error) {
	return applyWEL1(src, true, apply)
}

func applyWEL1(src []byte, verifyCRC bool, apply func(key uint64, col int, xorDelta uint64)) (WEL1Header, error) {
	if len(src) < welHeaderSize+welTrailerLen {
		return WEL1Header{}, ErrCorruptWEL1
	}
	if binary.LittleEndian.Uint32(src[0:4]) != MagicWEL1 {
		return WEL1Header{}, ErrCorruptWEL1
	}
	cols := int(src[5])
	if src[4] != welVersion || cols <= 0 || cols > MaxElisionCols || src[6] != 0 || src[7] != 0 {
		return WEL1Header{}, ErrCorruptWEL1
	}
	crcOff := len(src) - welTrailerLen
	if verifyCRC && crc32.Checksum(src[:crcOff], castagnoliTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return WEL1Header{}, ErrCorruptWEL1
	}
	entryCount := binary.LittleEndian.Uint32(src[8:12])
	batchSeq := binary.LittleEndian.Uint32(src[12:16])
	totalAffected := binary.LittleEndian.Uint64(src[16:24])
	if entryCount == 0 {
		return WEL1Header{}, ErrCorruptWEL1
	}

	mWidth := maskByteWidth(cols)
	validMask := ^uint64(0) >> (64 - uint(cols))

	pos := welHeaderSize
	for range entryCount {
		if pos+8+mWidth > crcOff {
			return WEL1Header{}, ErrCorruptWEL1
		}
		key := binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
		m, ok := readMask(src[pos:crcOff], mWidth)
		if !ok || m == 0 || m&^validMask != 0 {
			return WEL1Header{}, ErrCorruptWEL1
		}
		pos += mWidth
		for m != 0 {
			c := bits.TrailingZeros64(m)
			xor, n := binary.Uvarint(src[pos:crcOff])
			if n <= 0 || xor == 0 {
				return WEL1Header{}, ErrCorruptWEL1
			}
			pos += n
			if apply != nil {
				apply(key, c, xor)
			}
			m &= m - 1
		}
	}
	if pos != crcOff {
		return WEL1Header{}, ErrCorruptWEL1
	}
	return WEL1Header{
		Cols:          cols,
		EntryCount:    entryCount,
		BatchSeq:      batchSeq,
		TotalAffected: totalAffected,
	}, nil
}
