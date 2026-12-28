package gateway

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// DBLM1 wire format constants.
//
// Header layout (24 bytes, little-endian):
//
//	[0:5]   magic "DBLM1"
//	[5]     version (1)
//	[6:8]   flags (uint16: bit 0 = empty/reject-all, bit 1 = full/admit-all)
//	[8:12]  blockCount (uint32, power of two, 1..32768)
//	[12:16] keyCount (uint32)
//	[16:20] seed (uint32, deterministic cross-shard hash seed)
//	[20:24] crc32c (uint32, Castagnoli CRC32C over [0:20] concatenated with payload)
const (
	distBloomMagic           = "DBLM1"
	distBloomVersion         = 1
	distBloomHeaderBytes     = 24
	distBloomBlockBytes      = 32 // 8 x uint32 = 256 bits per cache-line-friendly block
	distBloomDefaultBits     = 16
	distBloomMaxPayloadBytes = 1 << 20 // 1 MiB cap per filter
	distBloomMaxBlocks       = distBloomMaxPayloadBytes / distBloomBlockBytes

	distBloomFlagEmpty uint16 = 1 << 0
	distBloomFlagFull  uint16 = 1 << 1
	distBloomKnownFlag        = distBloomFlagEmpty | distBloomFlagFull
)

var (
	ErrDistBloomTruncated   = errors.New("distbloom: truncated wire frame")
	ErrDistBloomBadMagic    = errors.New("distbloom: invalid magic header")
	ErrDistBloomBadVersion  = errors.New("distbloom: unsupported version")
	ErrDistBloomBadFlags    = errors.New("distbloom: unsupported flags")
	ErrDistBloomBadBlocks   = errors.New("distbloom: invalid block count")
	ErrDistBloomBadLength   = errors.New("distbloom: wire length mismatch")
	ErrDistBloomBadChecksum = errors.New("distbloom: CRC32C checksum mismatch")
	ErrDistBloomMergeCompat = errors.New("distbloom: incompatible filter blockCount or seed")
)

var distBloomCastagnoliTable = crc32c.Table

// Eight odd multiplicative salts matching query/join_bloom.go (ALGO-BLOOM-BLOCKED-001).
var distBloomSalt = [8]uint32{
	0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
	0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
}

// distBloomBlock is one 32-byte blocked Bloom unit (8 words, 1 bit per word per key).
type distBloomBlock [8]uint32

// DistBloomFilter is a deterministic, wire-serializable, zero-alloc-warm
// blocked Bloom filter for distributed semi-join predicate transfer (DBLM1).
//
// Unlike process-local maphash filters, every shard computes identical hashes
// using the carried uint32 seed across arm64 and amd64 nodes.
type DistBloomFilter struct {
	blocks   []distBloomBlock
	mask     uint32
	seed     uint32
	keyCount uint32
	flags    uint16
}

// NewDistBloomFilter allocates a reusable DistBloomFilter sized for expectedKeys.
func NewDistBloomFilter(expectedKeys int, seed uint32) *DistBloomFilter {
	f := &DistBloomFilter{}
	f.Reset(expectedKeys, seed)
	return f
}

// Reset sizes f for expectedKeys using default 16 bits/key and clears state,
// reusing backing storage when already large enough (0 allocs warm).
func (f *DistBloomFilter) Reset(expectedKeys int, seed uint32) {
	f.ResetWithBitsPerKey(expectedKeys, distBloomDefaultBits, seed)
}

// ResetWithBitsPerKey sizes f for expectedKeys at bitsPerKey (clamped 8..32),
// rounding block count up to a power of two capped at distBloomMaxPayloadBytes.
func (f *DistBloomFilter) ResetWithBitsPerKey(expectedKeys, bitsPerKey int, seed uint32) {
	if bitsPerKey < 8 {
		bitsPerKey = 8
	}
	if bitsPerKey > 32 {
		bitsPerKey = 32
	}
	blocks := distBloomBlocksForKeysWithBpk(expectedKeys, bitsPerKey, distBloomMaxPayloadBytes)
	if cap(f.blocks) < blocks {
		f.blocks = make([]distBloomBlock, blocks)
	} else {
		f.blocks = f.blocks[:blocks]
		clear(f.blocks)
	}
	f.mask = uint32(blocks - 1)
	f.seed = seed
	f.keyCount = 0
	f.flags = 0
}

// MarkFull switches f to bypass/admit-all mode without dropping backing storage.
func (f *DistBloomFilter) MarkFull() {
	f.flags = distBloomFlagFull
}

// Seed returns the deterministic cross-shard hash seed.
func (f *DistBloomFilter) Seed() uint32 { return f.seed }

// BlockCount returns the number of 32-byte blocks.
func (f *DistBloomFilter) BlockCount() int { return len(f.blocks) }

// KeyCount returns the count of inserted keys.
func (f *DistBloomFilter) KeyCount() uint32 { return f.keyCount }

// WireSize returns the exact encoded DBLM1 byte size.
func (f *DistBloomFilter) WireSize() int {
	return distBloomSize(f.wireFlags(), len(f.blocks))
}

func (f *DistBloomFilter) wireFlags() uint16 {
	if f.flags&distBloomFlagFull == 0 && f.keyCount == 0 {
		return distBloomFlagEmpty
	}
	return f.flags
}

func distBloomSize(flags uint16, blocks int) int {
	if flags != 0 {
		return distBloomHeaderBytes
	}
	return distBloomHeaderBytes + blocks*distBloomBlockBytes
}

func distBloomChecksum(wire []byte) uint32 {
	crc := crc32.Update(0, distBloomCastagnoliTable, wire[:20])
	return crc32.Update(crc, distBloomCastagnoliTable, wire[distBloomHeaderBytes:])
}

// InsertUint64 inserts a uint64 join key deterministically.
func (f *DistBloomFilter) InsertUint64(key uint64) {
	if f.flags&distBloomFlagFull != 0 || len(f.blocks) == 0 {
		return
	}
	h := distBloomHashUint64(key, f.seed)
	f.insertHash(h)
}

// InsertInt64 inserts an int64 join key deterministically.
func (f *DistBloomFilter) InsertInt64(key int64) {
	f.InsertUint64(uint64(key))
}

// InsertBytes inserts a byte-slice join key deterministically.
func (f *DistBloomFilter) InsertBytes(key []byte) {
	if f.flags&distBloomFlagFull != 0 || len(f.blocks) == 0 {
		return
	}
	f.insertHash(distBloomHashBytes(key, f.seed))
}

// InsertInt64Batch inserts all keys in keys with zero heap allocations.
func (f *DistBloomFilter) InsertInt64Batch(keys []int64) {
	if f.flags&distBloomFlagFull != 0 || len(f.blocks) == 0 || len(keys) == 0 {
		return
	}
	blocks := f.blocks
	mask := f.mask
	seed := f.seed
	for _, k := range keys {
		h := distBloomHashUint64(uint64(k), seed)
		b := &blocks[uint32(h>>32)&mask]
		low := uint32(h)
		b[0] |= uint32(1) << ((low * distBloomSalt[0]) >> 27)
		b[1] |= uint32(1) << ((low * distBloomSalt[1]) >> 27)
		b[2] |= uint32(1) << ((low * distBloomSalt[2]) >> 27)
		b[3] |= uint32(1) << ((low * distBloomSalt[3]) >> 27)
		b[4] |= uint32(1) << ((low * distBloomSalt[4]) >> 27)
		b[5] |= uint32(1) << ((low * distBloomSalt[5]) >> 27)
		b[6] |= uint32(1) << ((low * distBloomSalt[6]) >> 27)
		b[7] |= uint32(1) << ((low * distBloomSalt[7]) >> 27)
	}
	f.keyCount += uint32(len(keys))
}

func (f *DistBloomFilter) insertHash(h uint64) {
	b := &f.blocks[uint32(h>>32)&f.mask]
	low := uint32(h)
	b[0] |= uint32(1) << ((low * distBloomSalt[0]) >> 27)
	b[1] |= uint32(1) << ((low * distBloomSalt[1]) >> 27)
	b[2] |= uint32(1) << ((low * distBloomSalt[2]) >> 27)
	b[3] |= uint32(1) << ((low * distBloomSalt[3]) >> 27)
	b[4] |= uint32(1) << ((low * distBloomSalt[4]) >> 27)
	b[5] |= uint32(1) << ((low * distBloomSalt[5]) >> 27)
	b[6] |= uint32(1) << ((low * distBloomSalt[6]) >> 27)
	b[7] |= uint32(1) << ((low * distBloomSalt[7]) >> 27)
	f.keyCount++
}

// ProbeUint64 reports whether key may be present. False is definitive; true may
// be a false positive and is verified by the exact join probe.
func (f *DistBloomFilter) ProbeUint64(key uint64) bool {
	if f.flags&distBloomFlagFull != 0 {
		return true
	}
	if f.flags&distBloomFlagEmpty != 0 || f.keyCount == 0 || len(f.blocks) == 0 {
		return false
	}
	h := distBloomHashUint64(key, f.seed)
	return distBloomTestBlock(&f.blocks[uint32(h>>32)&f.mask], uint32(h))
}

// ProbeInt64 reports whether key may be present.
func (f *DistBloomFilter) ProbeInt64(key int64) bool {
	return f.ProbeUint64(uint64(key))
}

// ProbeBytes reports whether key may be present.
func (f *DistBloomFilter) ProbeBytes(key []byte) bool {
	if f.flags&distBloomFlagFull != 0 {
		return true
	}
	if f.flags&distBloomFlagEmpty != 0 || f.keyCount == 0 || len(f.blocks) == 0 {
		return false
	}
	h := distBloomHashBytes(key, f.seed)
	return distBloomTestBlock(&f.blocks[uint32(h>>32)&f.mask], uint32(h))
}

// SelectAdmittedInt64 probes every key in keys and appends surviving indices to
// dst[:0] with 0 B/op, 0 allocs/op warm (when cap(dst) >= len(keys)). Uses
// 4-way unrolled loops with word-0 early exit for selective semi-joins.
func (f *DistBloomFilter) SelectAdmittedInt64(keys []int64, dst []uint32) []uint32 {
	n := len(keys)
	if n == 0 {
		return dst[:0]
	}
	if f.flags&distBloomFlagFull != 0 {
		if cap(dst) < n {
			dst = make([]uint32, n)
		} else {
			dst = dst[:n]
		}
		for i := range n {
			dst[i] = uint32(i)
		}
		return dst
	}
	if f.flags&distBloomFlagEmpty != 0 || f.keyCount == 0 || len(f.blocks) == 0 {
		return dst[:0]
	}
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}

	blocks := f.blocks
	mask := f.mask
	seed := f.seed
	hits := 0
	i := 0
	for ; i+4 <= n; i += 4 {
		h0 := distBloomHashUint64(uint64(keys[i]), seed)
		h1 := distBloomHashUint64(uint64(keys[i+1]), seed)
		h2 := distBloomHashUint64(uint64(keys[i+2]), seed)
		h3 := distBloomHashUint64(uint64(keys[i+3]), seed)

		b0 := &blocks[uint32(h0>>32)&mask]
		b1 := &blocks[uint32(h1>>32)&mask]
		b2 := &blocks[uint32(h2>>32)&mask]
		b3 := &blocks[uint32(h3>>32)&mask]

		l0, l1, l2, l3 := uint32(h0), uint32(h1), uint32(h2), uint32(h3)
		// Fast word-0 check across all 4 keys eliminates most misses immediately.
		m0 := b0[0] & (uint32(1) << ((l0 * distBloomSalt[0]) >> 27))
		m1 := b1[0] & (uint32(1) << ((l1 * distBloomSalt[0]) >> 27))
		m2 := b2[0] & (uint32(1) << ((l2 * distBloomSalt[0]) >> 27))
		m3 := b3[0] & (uint32(1) << ((l3 * distBloomSalt[0]) >> 27))
		if (m0 | m1 | m2 | m3) == 0 {
			continue
		}
		if m0 != 0 && distBloomTestRest(b0, l0) {
			dst[hits] = uint32(i)
			hits++
		}
		if m1 != 0 && distBloomTestRest(b1, l1) {
			dst[hits] = uint32(i + 1)
			hits++
		}
		if m2 != 0 && distBloomTestRest(b2, l2) {
			dst[hits] = uint32(i + 2)
			hits++
		}
		if m3 != 0 && distBloomTestRest(b3, l3) {
			dst[hits] = uint32(i + 3)
			hits++
		}
	}
	for ; i < n; i++ {
		h := distBloomHashUint64(uint64(keys[i]), seed)
		if distBloomTestBlock(&blocks[uint32(h>>32)&mask], uint32(h)) {
			dst[hits] = uint32(i)
			hits++
		}
	}
	return dst[:hits]
}

// MergeInto bitwise-ORs other into f (for multi-shard partial filter union).
func (f *DistBloomFilter) MergeInto(other *DistBloomFilter) error {
	if other == nil || other.flags&distBloomFlagEmpty != 0 || other.keyCount == 0 {
		return nil
	}
	if other.flags&distBloomFlagFull != 0 {
		f.flags = distBloomFlagFull
		return nil
	}
	if f.flags&distBloomFlagFull != 0 {
		return nil
	}
	if len(f.blocks) != len(other.blocks) || f.seed != other.seed {
		return ErrDistBloomMergeCompat
	}
	for i := range f.blocks {
		f.blocks[i][0] |= other.blocks[i][0]
		f.blocks[i][1] |= other.blocks[i][1]
		f.blocks[i][2] |= other.blocks[i][2]
		f.blocks[i][3] |= other.blocks[i][3]
		f.blocks[i][4] |= other.blocks[i][4]
		f.blocks[i][5] |= other.blocks[i][5]
		f.blocks[i][6] |= other.blocks[i][6]
		f.blocks[i][7] |= other.blocks[i][7]
	}
	f.flags &^= distBloomFlagEmpty
	f.keyCount += other.keyCount
	return nil
}

func validateDistBloomHeader(flags uint16, blocks uint32) error {
	if flags & ^distBloomKnownFlag != 0 || flags&distBloomFlagEmpty != 0 && flags&distBloomFlagFull != 0 {
		return ErrDistBloomBadFlags
	}
	if blocks == 0 || blocks > distBloomMaxBlocks || blocks&(blocks-1) != 0 {
		return ErrDistBloomBadBlocks
	}
	return nil
}

// EncodeInto writes the DBLM1 wire frame into dst[:total] (zero allocations
// when cap(dst) >= f.WireSize()).
func (f *DistBloomFilter) EncodeInto(dst []byte) ([]byte, error) {
	flags := f.wireFlags()
	if err := validateDistBloomHeader(flags, uint32(len(f.blocks))); err != nil {
		return nil, err
	}
	total := distBloomSize(flags, len(f.blocks))
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}

	copy(dst[0:5], distBloomMagic)
	dst[5] = distBloomVersion
	binary.LittleEndian.PutUint16(dst[6:8], flags)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(f.blocks)))
	binary.LittleEndian.PutUint32(dst[12:16], f.keyCount)
	binary.LittleEndian.PutUint32(dst[16:20], f.seed)

	if total > distBloomHeaderBytes {
		off := distBloomHeaderBytes
		for i := range f.blocks {
			b := &f.blocks[i]
			binary.LittleEndian.PutUint32(dst[off:off+4], b[0])
			binary.LittleEndian.PutUint32(dst[off+4:off+8], b[1])
			binary.LittleEndian.PutUint32(dst[off+8:off+12], b[2])
			binary.LittleEndian.PutUint32(dst[off+12:off+16], b[3])
			binary.LittleEndian.PutUint32(dst[off+16:off+20], b[4])
			binary.LittleEndian.PutUint32(dst[off+20:off+24], b[5])
			binary.LittleEndian.PutUint32(dst[off+24:off+28], b[6])
			binary.LittleEndian.PutUint32(dst[off+28:off+32], b[7])
			off += distBloomBlockBytes
		}
	}

	binary.LittleEndian.PutUint32(dst[20:24], distBloomChecksum(dst))
	return dst, nil
}

// distBloomFrame validates one complete DBLM1 frame without materializing its
// blocks. Only an embedded frame may be followed by other metadata.
func distBloomFrame(wire []byte, embedded bool) ([]byte, error) {
	if len(wire) < distBloomHeaderBytes {
		return nil, ErrDistBloomTruncated
	}
	if string(wire[0:5]) != distBloomMagic {
		return nil, ErrDistBloomBadMagic
	}
	if wire[5] != distBloomVersion {
		return nil, ErrDistBloomBadVersion
	}
	flags := binary.LittleEndian.Uint16(wire[6:8])
	blockCount := binary.LittleEndian.Uint32(wire[8:12])
	if err := validateDistBloomHeader(flags, blockCount); err != nil {
		return nil, err
	}
	size := distBloomSize(flags, int(blockCount))
	if len(wire) < size || !embedded && len(wire) != size {
		return nil, ErrDistBloomBadLength
	}
	frame := wire[:size:size]
	if distBloomChecksum(frame) != binary.LittleEndian.Uint32(frame[20:24]) {
		return nil, ErrDistBloomBadChecksum
	}
	return frame, nil
}

// DecodeDistBloomInto validates the entire DBLM1 frame before reusing dst.
func DecodeDistBloomInto(wire []byte, dst *DistBloomFilter) error {
	if _, err := distBloomFrame(wire, false); err != nil {
		return err
	}
	flags := binary.LittleEndian.Uint16(wire[6:8])
	blockCount := binary.LittleEndian.Uint32(wire[8:12])
	keyCount := binary.LittleEndian.Uint32(wire[12:16])
	seed := binary.LittleEndian.Uint32(wire[16:20])
	bc := int(blockCount)
	if cap(dst.blocks) < bc {
		dst.blocks = make([]distBloomBlock, bc)
	} else {
		dst.blocks = dst.blocks[:bc]
	}
	if len(wire) > distBloomHeaderBytes {
		off := distBloomHeaderBytes
		for i := range bc {
			dst.blocks[i] = distBloomBlock{
				binary.LittleEndian.Uint32(wire[off : off+4]),
				binary.LittleEndian.Uint32(wire[off+4 : off+8]),
				binary.LittleEndian.Uint32(wire[off+8 : off+12]),
				binary.LittleEndian.Uint32(wire[off+12 : off+16]),
				binary.LittleEndian.Uint32(wire[off+16 : off+20]),
				binary.LittleEndian.Uint32(wire[off+20 : off+24]),
				binary.LittleEndian.Uint32(wire[off+24 : off+28]),
				binary.LittleEndian.Uint32(wire[off+28 : off+32]),
			}
			off += distBloomBlockBytes
		}
	} else {
		clear(dst.blocks)
	}
	dst.mask = blockCount - 1
	dst.seed = seed
	dst.keyCount = keyCount
	dst.flags = flags
	return nil
}

func distBloomBlocksForKeys(keys int, maxPayloadBytes int) int {
	return distBloomBlocksForKeysWithBpk(keys, distBloomDefaultBits, maxPayloadBytes)
}

func distBloomBlocksForKeysWithBpk(keys, bitsPerKey, maxPayloadBytes int) int {
	if keys < 1 {
		keys = 1
	}
	if maxPayloadBytes < distBloomBlockBytes {
		maxPayloadBytes = distBloomBlockBytes
	}
	keysPerBlock := 256 / bitsPerKey
	if keysPerBlock < 1 {
		keysPerBlock = 1
	}
	blocks := keys / keysPerBlock
	if keys%keysPerBlock != 0 {
		blocks++
	}
	maxBlocks := maxPayloadBytes / distBloomBlockBytes
	if blocks > maxBlocks {
		return maxBlocks
	}
	if blocks < 1 {
		return 1
	}
	return 1 << uint(bits.Len(uint(blocks-1)))
}

func distBloomTestBlock(b *distBloomBlock, low uint32) bool {
	if b[0]&(uint32(1)<<((low*distBloomSalt[0])>>27)) == 0 {
		return false
	}
	return distBloomTestRest(b, low)
}

func distBloomTestRest(b *distBloomBlock, low uint32) bool {
	return b[1]&(uint32(1)<<((low*distBloomSalt[1])>>27)) != 0 &&
		b[2]&(uint32(1)<<((low*distBloomSalt[2])>>27)) != 0 &&
		b[3]&(uint32(1)<<((low*distBloomSalt[3])>>27)) != 0 &&
		b[4]&(uint32(1)<<((low*distBloomSalt[4])>>27)) != 0 &&
		b[5]&(uint32(1)<<((low*distBloomSalt[5])>>27)) != 0 &&
		b[6]&(uint32(1)<<((low*distBloomSalt[6])>>27)) != 0 &&
		b[7]&(uint32(1)<<((low*distBloomSalt[7])>>27)) != 0
}

// distBloomHashUint64 is a deterministic SplitMix64 avalanche hash keyed by seed.
func distBloomHashUint64(x uint64, seed uint32) uint64 {
	z := x + (uint64(seed) * 0x9e3779b97f4a7c15) + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// distBloomHashBytes is a deterministic seeded byte mixer matching across all architectures.
func distBloomHashBytes(data []byte, seed uint32) uint64 {
	var h uint64 = 0xcbf29ce484222325 ^ (uint64(seed) * 0x9e3779b97f4a7c15)
	i := 0
	for ; i+8 <= len(data); i += 8 {
		w := binary.LittleEndian.Uint64(data[i : i+8])
		h ^= w
		h *= 0x100000001b3
		h ^= h >> 29
	}
	for ; i < len(data); i++ {
		h ^= uint64(data[i])
		h *= 0x100000001b3
	}
	return distBloomHashUint64(h, seed)
}
