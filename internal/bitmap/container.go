// Package bitmap provides a pointer-free (noscan) 64K-doc adaptive
// Array/Run/Bitmap container and flat Arena storage with rarest-first set
// operations and a fail-closed Castagnoli CRC32C binary codec.
//
// Zero unsafe is used. All hot-path operations accept caller-owned scratch
// storage and execute with 0 B/op, 0 allocs/op on warm calls.
package bitmap

import (
	"errors"
	"math/bits"
	"slices"
)

const (
	// ChunkBits is the bit width of one 64K-doc container.
	ChunkBits = 16
	// ChunkSize is the document span covered by one container (65,536).
	ChunkSize = 1 << ChunkBits
	// ChunkWords is the number of uint64 words in a dense bitmap container.
	ChunkWords = ChunkSize / 64
	// MaxArrayCard is the maximum cardinality stored in an array container
	// before switching to a 1,024-word (8 KiB) dense bitmap container.
	MaxArrayCard = ChunkWords * 4 // 4,096 uint16 entries == 8 KiB
)

// ChunkKind identifies the physical encoding of one 64K-doc container.
type ChunkKind uint8

const (
	// ChunkArray stores sorted unique uint16 low bits (2 B/element).
	ChunkArray ChunkKind = iota
	// ChunkBitmap stores a fixed 1,024-word (8 KiB) dense bitset.
	ChunkBitmap
	// ChunkRun stores sorted non-overlapping inclusive ranges packed as
	// uint32(start) | (uint32(end-start) << 16) (4 B/run).
	ChunkRun
)

// ErrCorrupt reports a truncated, malformed, overflowed, or checksum-failed
// VBM1 bitmap frame.
var ErrCorrupt = errors.New("bitmap: corrupt VBM1 frame")

// ChunkMeta describes one encoded 64K-doc container inside a Bitmap or Arena.
// All fields are scalar so slices of ChunkMeta contain zero GC pointers.
type ChunkMeta struct {
	Key    uint16
	Kind   ChunkKind
	Card   uint32
	ArrOff uint32
	ArrLen uint16
	BmpOff uint32
	RunOff uint32
	RunLen uint16
}

// Span addresses a contiguous range of ChunkMeta entries inside an Arena.
type Span struct {
	Off  uint32
	Len  uint32
	Card uint32
}

// Arena stores many posting lists in shared flat, pointer-free slabs so
// inverted indexes avoid per-posting slice header GC overhead.
type Arena struct {
	Chunks  []ChunkMeta
	Arrays  []uint16
	Bitmaps []uint64
	Runs    []uint32
}

// AppendSorted deduplicates and encodes a slice of docIDs (which must already
// be sorted ascending) into a and returns its Span descriptor. Callers may pass
// a reusable runBuf to avoid temporary allocations.
func (a *Arena) AppendSorted(ids []uint32, runBuf []uint32) (Span, []uint32) {
	if len(ids) == 0 {
		return Span{}, runBuf[:0]
	}
	start := uint32(len(a.Chunks))
	var totalCard uint32
	i := 0
	for i < len(ids) {
		ck := uint16(ids[i] >> ChunkBits)
		j := i + 1
		for j < len(ids) && uint16(ids[j]>>ChunkBits) == ck {
			j++
		}
		var ch ChunkMeta
		ch, runBuf = appendChunk(
			&a.Arrays, &a.Bitmaps, &a.Runs,
			ck, ids[i:j], runBuf,
		)
		totalCard += ch.Card
		a.Chunks = append(a.Chunks, ch)
		i = j
	}
	return Span{
		Off:  start,
		Len:  uint32(len(a.Chunks)) - start,
		Card: totalCard,
	}, runBuf
}

// Bitmap is a standalone immutable set of uint32 document IDs partitioned into
// 64K-doc adaptive Array/Run/Bitmap containers backed by flat pointer-free slabs.
type Bitmap struct {
	Card    uint32
	Chunks  []ChunkMeta
	Arrays  []uint16
	Bitmaps []uint64
	Runs    []uint32
}

// Build sorts and deduplicates rawIDs in place and encodes them into a compact
// standalone Bitmap. Returns nil for an empty slice.
func Build(rawIDs []uint32) *Bitmap {
	if len(rawIDs) == 0 {
		return nil
	}
	slices.Sort(rawIDs)
	n := 1
	for i := 1; i < len(rawIDs); i++ {
		if rawIDs[i] != rawIDs[n-1] {
			rawIDs[n] = rawIDs[i]
			n++
		}
	}
	bm := &Bitmap{}
	bm.SetSorted(rawIDs[:n], nil)
	return bm
}

// SetSorted replaces b with the sorted unique docIDs in ids, reusing b's slab
// capacity when possible.
func (b *Bitmap) SetSorted(ids []uint32, runBuf []uint32) []uint32 {
	b.Chunks = b.Chunks[:0]
	b.Arrays = b.Arrays[:0]
	b.Bitmaps = b.Bitmaps[:0]
	b.Runs = b.Runs[:0]
	b.Card = 0
	i := 0
	for i < len(ids) {
		ck := uint16(ids[i] >> ChunkBits)
		j := i + 1
		for j < len(ids) && uint16(ids[j]>>ChunkBits) == ck {
			j++
		}
		var ch ChunkMeta
		ch, runBuf = appendChunk(&b.Arrays, &b.Bitmaps, &b.Runs, ck, ids[i:j], runBuf)
		b.Card += ch.Card
		b.Chunks = append(b.Chunks, ch)
		i = j
	}
	return runBuf
}

func appendChunk(
	arrs *[]uint16,
	bmps *[]uint64,
	runs *[]uint32,
	ck uint16,
	ids []uint32,
	runBuf []uint32,
) (ChunkMeta, []uint32) {
	runBuf = runBuf[:0]
	s := uint16(ids[0])
	prev := s
	unique := 1
	hasDup := false
	for k := 1; k < len(ids); k++ {
		v := uint16(ids[k])
		if v == prev {
			hasDup = true
			continue
		}
		unique++
		if v == prev+1 {
			prev = v
			continue
		}
		runBuf = append(runBuf, uint32(s)|uint32(prev-s)<<16)
		s, prev = v, v
	}
	runBuf = append(runBuf, uint32(s)|uint32(prev-s)<<16)

	runBytes := len(runBuf) * 4
	arrBytes := unique * 2
	bmpBytes := ChunkWords * 8

	ch := ChunkMeta{Key: ck, Card: uint32(unique)}
	switch {
	case runBytes <= arrBytes && runBytes <= bmpBytes:
		ch.Kind = ChunkRun
		ch.RunOff = uint32(len(*runs))
		ch.RunLen = uint16(len(runBuf))
		*runs = append(*runs, runBuf...)
	case unique <= MaxArrayCard:
		ch.Kind = ChunkArray
		ch.ArrOff = uint32(len(*arrs))
		ch.ArrLen = uint16(unique)
		if !hasDup {
			for _, id := range ids {
				*arrs = append(*arrs, uint16(id))
			}
		} else {
			last := uint16(ids[0])
			*arrs = append(*arrs, last)
			for _, id := range ids[1:] {
				lo := uint16(id)
				if lo != last {
					*arrs = append(*arrs, lo)
					last = lo
				}
			}
		}
	default:
		ch.Kind = ChunkBitmap
		base := len(*bmps)
		ch.BmpOff = uint32(base)
		*bmps = slices.Grow(*bmps, ChunkWords)[:base+ChunkWords]
		words := (*bmps)[base : base+ChunkWords]
		clear(words)
		for _, id := range ids {
			lo := uint16(id)
			words[lo>>6] |= uint64(1) << uint(lo&63)
		}
	}
	return ch, runBuf
}

// EstimatedBytes returns the approximate heap footprint of b in bytes.
func (b *Bitmap) EstimatedBytes() int {
	if b == nil {
		return 0
	}
	return len(b.Chunks)*28 + len(b.Arrays)*2 + len(b.Bitmaps)*8 + len(b.Runs)*4
}

// FindChunk returns the index of the container for key, or -1 if absent.
func (b *Bitmap) FindChunk(key uint16) int {
	if b == nil {
		return -1
	}
	lo, hi := 0, len(b.Chunks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if b.Chunks[mid].Key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(b.Chunks) && b.Chunks[lo].Key == key {
		return lo
	}
	return -1
}

// ChunkContains reports whether lo is set inside container cIdx.
func (b *Bitmap) ChunkContains(cIdx int, lo uint16) bool {
	return chunkContains(b.Chunks[cIdx], b.Arrays, b.Bitmaps, b.Runs, lo)
}

// Contains reports whether docID is present in b.
func (b *Bitmap) Contains(docID uint32) bool {
	cIdx := b.FindChunk(uint16(docID >> ChunkBits))
	if cIdx < 0 {
		return false
	}
	return b.ChunkContains(cIdx, uint16(docID))
}

func chunkContains(ch ChunkMeta, arrs []uint16, bmps []uint64, runs []uint32, lo uint16) bool {
	switch ch.Kind {
	case ChunkArray:
		arr := arrs[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
		l, r := 0, len(arr)
		for l < r {
			m := int(uint(l+r) >> 1)
			if arr[m] < lo {
				l = m + 1
			} else {
				r = m
			}
		}
		return l < len(arr) && arr[l] == lo
	case ChunkBitmap:
		return bmps[ch.BmpOff+uint32(lo>>6)]&(uint64(1)<<uint(lo&63)) != 0
	case ChunkRun:
		rs := runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
		l, r := 0, len(rs)
		for l < r {
			m := int(uint(l+r) >> 1)
			if uint16(rs[m]) <= lo {
				l = m + 1
			} else {
				r = m
			}
		}
		if l == 0 {
			return false
		}
		packed := rs[l-1]
		s := uint16(packed)
		e := s + uint16(packed>>16)
		return lo <= e
	default:
		return false
	}
}

// MaterializeIDsInto appends all set bit indices (< limit) in bm to dst[:0].
func MaterializeIDsInto(bm []uint64, limit uint32, dst []uint32) []uint32 {
	out := dst[:0]
	for w, word := range bm {
		if word == 0 {
			continue
		}
		base := uint32(w << 6)
		for word != 0 {
			tz := uint32(bits.TrailingZeros64(word))
			id := base + tz
			if id < limit {
				out = append(out, id)
			}
			word &= word - 1
		}
	}
	return out
}
