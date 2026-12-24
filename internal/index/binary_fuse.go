package index

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

const (
	bffMagic0 = 'B'
	bffMagic1 = 'F'
	bffMagic2 = 'F'
	bffMagic3 = '1'

	bffVersion     = 1
	bffHdrLen      = 32
	bffCRC32CLen   = 4
	bffArity       = 3
	bffMaxSegLog2  = 18 // 262,144 slots per segment
	bffMinSegLog2  = 2  // 4 slots per segment
	bffMaxAttempts = 100
)

var (
	bffCRC32CTable = crc32c.Table

	errBFFBuildFailed = errors.New("index: binary fuse filter failed to converge")
	errBFFTruncated   = errors.New("index: binary fuse filter data truncated")
	errBFFMagic       = errors.New("index: binary fuse filter bad magic")
	errBFFVersion     = errors.New("index: binary fuse filter unsupported version")
	errBFFWidth       = errors.New("index: binary fuse filter unexpected fingerprint width")
	errBFFFlags       = errors.New("index: binary fuse filter invalid header flags")
	errBFFChecksum    = errors.New("index: binary fuse filter crc32c mismatch")
	errBFFCorrupt     = errors.New("index: binary fuse filter corrupt header or payload")
)

// BinaryFuse8 is a Graf-Lemire 3-wise Binary Fuse filter with 8-bit
// fingerprints (~9.05 bits/key at 1M keys, ~0.39% false-positive rate, 0%
// false negatives). Once constructed or unmarshaled it is immutable,
// pointer-free, and safe for concurrent zero-allocation Contains queries.
type BinaryFuse8 struct {
	seed        uint64
	segLen      uint32
	segLenMask  uint32
	segCount    uint32
	segCountLen uint32
	numKeys     uint32
	segLenLog2  uint8
	fp          []uint8
}

// BinaryFuse16 is a Graf-Lemire 3-wise Binary Fuse filter with 16-bit
// fingerprints (~18.1 bits/key at 1M keys, ~0.0015% false-positive rate, 0%
// false negatives). Once constructed or unmarshaled it is immutable,
// pointer-free, and safe for concurrent zero-allocation Contains queries.
type BinaryFuse16 struct {
	seed        uint64
	segLen      uint32
	segLenMask  uint32
	segCount    uint32
	segCountLen uint32
	numKeys     uint32
	segLenLog2  uint8
	fp          []uint16
}

// BinaryFuseScratch holds reusable build buffers so repeated filter builds
// avoid heap allocations.
type BinaryFuseScratch struct {
	t2count      []uint8
	t2hash       []uint64
	reverseOrder []uint64
	reverseH     []uint8
	alone        []uint32
	startPos     []uint32
	sortedHashes []uint64
	uniqueKeys   []uint64
}

type bffParams struct {
	seed         uint64
	segLen       uint32
	segLenMask   uint32
	segCount     uint32
	segCountLen  uint32
	arrayLen     uint32
	numKeys      uint32
	segLenLog2   uint8
	reverseOrder []uint64
	reverseH     []uint8
}

// BuildBinaryFuse8 constructs an 8-bit Binary Fuse filter for keys.
// Duplicate keys are handled automatically.
func BuildBinaryFuse8(keys []uint64) (*BinaryFuse8, error) {
	var f BinaryFuse8
	var sc BinaryFuseScratch
	if err := f.BuildInto(keys, &sc); err != nil {
		return nil, err
	}
	return &f, nil
}

// BuildInto rebuilds f from keys using reusable scratch buffers sc.
func (f *BinaryFuse8) BuildInto(keys []uint64, sc *BinaryFuseScratch) error {
	if len(keys) == 0 {
		*f = BinaryFuse8{}
		return nil
	}
	if sc == nil {
		var tmp BinaryFuseScratch
		sc = &tmp
	}
	p, err := buildBinaryFuseSkeleton(keys, sc)
	if err != nil {
		return err
	}
	if cap(f.fp) < int(p.arrayLen) {
		f.fp = make([]uint8, p.arrayLen)
	} else {
		f.fp = f.fp[:p.arrayLen]
		clear(f.fp)
	}
	fp := f.fp
	for i := int(p.numKeys) - 1; i >= 0; i-- {
		h := p.reverseOrder[i]
		found := p.reverseH[i]
		h0, h1, h2 := bffHash3(h, p.segLen, p.segLenMask, p.segCountLen)
		v := uint8(bffFingerprint64(h))
		switch found {
		case 0:
			fp[h0] = v ^ fp[h1] ^ fp[h2]
		case 1:
			fp[h1] = v ^ fp[h0] ^ fp[h2]
		default:
			fp[h2] = v ^ fp[h0] ^ fp[h1]
		}
	}
	f.seed = p.seed
	f.segLen = p.segLen
	f.segLenMask = p.segLenMask
	f.segCount = p.segCount
	f.segCountLen = p.segCountLen
	f.numKeys = p.numKeys
	f.segLenLog2 = p.segLenLog2
	return nil
}

// Contains reports whether key may be in the set (0% false negatives).
func (f *BinaryFuse8) Contains(key uint64) bool {
	if f.numKeys == 0 {
		return false
	}
	h := bffMix64(key + f.seed)
	hi, _ := bits.Mul64(h, uint64(f.segCountLen))
	h0 := uint32(hi)
	h1 := (h0 + f.segLen) ^ (uint32(h>>18) & f.segLenMask)
	h2 := (h0 + f.segLen*2) ^ (uint32(h) & f.segLenMask)
	want := uint8(bffFingerprint64(h))
	return want == (f.fp[h0] ^ f.fp[h1] ^ f.fp[h2])
}

// Len returns the number of unique keys encoded in f.
func (f *BinaryFuse8) Len() int { return int(f.numKeys) }

// PayloadBytes returns the raw fingerprint table size in bytes.
func (f *BinaryFuse8) PayloadBytes() int { return len(f.fp) }

// BitsPerKey returns the payload bits per encoded key.
func (f *BinaryFuse8) BitsPerKey() float64 {
	if f.numKeys == 0 {
		return 0
	}
	return float64(len(f.fp)*8) / float64(f.numKeys)
}

// SerializedSize returns the exact BFF1 wire size in bytes.
func (f *BinaryFuse8) SerializedSize() int {
	return bffHdrLen + len(f.fp) + bffCRC32CLen
}

// MarshalInto encodes f into the fail-closed Castagnoli CRC32C BFF1 wire format.
func (f *BinaryFuse8) MarshalInto(dst []byte) ([]byte, error) {
	need := f.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	writeBFFHeader(dst, 8, f.segLenLog2, f.seed, f.numKeys, f.segCount, uint32(len(f.fp)))
	copy(dst[bffHdrLen:], f.fp)
	crc := crc32.Checksum(dst[:bffHdrLen+len(f.fp)], bffCRC32CTable)
	binary.LittleEndian.PutUint32(dst[bffHdrLen+len(f.fp):], crc)
	return dst, nil
}

// OpenBinaryFuse8 validates and decodes a BFF1 8-bit filter wire buffer.
func OpenBinaryFuse8(src []byte) (*BinaryFuse8, error) {
	var f BinaryFuse8
	if err := f.UnmarshalInto(src); err != nil {
		return nil, err
	}
	return &f, nil
}

// UnmarshalInto validates and decodes src into f, reusing f.fp when capacity permits.
func (f *BinaryFuse8) UnmarshalInto(src []byte) error {
	seed, numKeys, segCount, arrayLen, segLenLog2, err := validateBFFHeader(src, 8)
	if err != nil {
		return err
	}
	if numKeys == 0 {
		*f = BinaryFuse8{}
		return nil
	}
	if cap(f.fp) < int(arrayLen) {
		f.fp = make([]uint8, arrayLen)
	} else {
		f.fp = f.fp[:arrayLen]
	}
	copy(f.fp, src[bffHdrLen:bffHdrLen+int(arrayLen)])
	segLen := uint32(1) << segLenLog2
	f.seed = seed
	f.segLen = segLen
	f.segLenMask = segLen - 1
	f.segCount = segCount
	f.segCountLen = segCount * segLen
	f.numKeys = numKeys
	f.segLenLog2 = segLenLog2
	return nil
}

// BuildBinaryFuse16 constructs a 16-bit Binary Fuse filter for keys.
// Duplicate keys are handled automatically.
func BuildBinaryFuse16(keys []uint64) (*BinaryFuse16, error) {
	var f BinaryFuse16
	var sc BinaryFuseScratch
	if err := f.BuildInto(keys, &sc); err != nil {
		return nil, err
	}
	return &f, nil
}

// BuildInto rebuilds f from keys using reusable scratch buffers sc.
func (f *BinaryFuse16) BuildInto(keys []uint64, sc *BinaryFuseScratch) error {
	if len(keys) == 0 {
		*f = BinaryFuse16{}
		return nil
	}
	if sc == nil {
		var tmp BinaryFuseScratch
		sc = &tmp
	}
	p, err := buildBinaryFuseSkeleton(keys, sc)
	if err != nil {
		return err
	}
	if cap(f.fp) < int(p.arrayLen) {
		f.fp = make([]uint16, p.arrayLen)
	} else {
		f.fp = f.fp[:p.arrayLen]
		clear(f.fp)
	}
	fp := f.fp
	for i := int(p.numKeys) - 1; i >= 0; i-- {
		h := p.reverseOrder[i]
		found := p.reverseH[i]
		h0, h1, h2 := bffHash3(h, p.segLen, p.segLenMask, p.segCountLen)
		v := uint16(bffFingerprint64(h))
		switch found {
		case 0:
			fp[h0] = v ^ fp[h1] ^ fp[h2]
		case 1:
			fp[h1] = v ^ fp[h0] ^ fp[h2]
		default:
			fp[h2] = v ^ fp[h0] ^ fp[h1]
		}
	}
	f.seed = p.seed
	f.segLen = p.segLen
	f.segLenMask = p.segLenMask
	f.segCount = p.segCount
	f.segCountLen = p.segCountLen
	f.numKeys = p.numKeys
	f.segLenLog2 = p.segLenLog2
	return nil
}

// Contains reports whether key may be in the set (0% false negatives).
func (f *BinaryFuse16) Contains(key uint64) bool {
	if f.numKeys == 0 {
		return false
	}
	h := bffMix64(key + f.seed)
	hi, _ := bits.Mul64(h, uint64(f.segCountLen))
	h0 := uint32(hi)
	h1 := (h0 + f.segLen) ^ (uint32(h>>18) & f.segLenMask)
	h2 := (h0 + f.segLen*2) ^ (uint32(h) & f.segLenMask)
	want := uint16(bffFingerprint64(h))
	return want == (f.fp[h0] ^ f.fp[h1] ^ f.fp[h2])
}

// Len returns the number of unique keys encoded in f.
func (f *BinaryFuse16) Len() int { return int(f.numKeys) }

// PayloadBytes returns the raw fingerprint table size in bytes.
func (f *BinaryFuse16) PayloadBytes() int { return len(f.fp) * 2 }

// BitsPerKey returns the payload bits per encoded key.
func (f *BinaryFuse16) BitsPerKey() float64 {
	if f.numKeys == 0 {
		return 0
	}
	return float64(len(f.fp)*16) / float64(f.numKeys)
}

// SerializedSize returns the exact BFF1 wire size in bytes.
func (f *BinaryFuse16) SerializedSize() int {
	return bffHdrLen + len(f.fp)*2 + bffCRC32CLen
}

// MarshalInto encodes f into the fail-closed Castagnoli CRC32C BFF1 wire format.
func (f *BinaryFuse16) MarshalInto(dst []byte) ([]byte, error) {
	need := f.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	writeBFFHeader(dst, 16, f.segLenLog2, f.seed, f.numKeys, f.segCount, uint32(len(f.fp)))
	off := bffHdrLen
	for _, v := range f.fp {
		binary.LittleEndian.PutUint16(dst[off:off+2], v)
		off += 2
	}
	crc := crc32.Checksum(dst[:off], bffCRC32CTable)
	binary.LittleEndian.PutUint32(dst[off:off+4], crc)
	return dst, nil
}

// OpenBinaryFuse16 validates and decodes a BFF1 16-bit filter wire buffer.
func OpenBinaryFuse16(src []byte) (*BinaryFuse16, error) {
	var f BinaryFuse16
	if err := f.UnmarshalInto(src); err != nil {
		return nil, err
	}
	return &f, nil
}

// UnmarshalInto validates and decodes src into f, reusing f.fp when capacity permits.
func (f *BinaryFuse16) UnmarshalInto(src []byte) error {
	seed, numKeys, segCount, arrayLen, segLenLog2, err := validateBFFHeader(src, 16)
	if err != nil {
		return err
	}
	if numKeys == 0 {
		*f = BinaryFuse16{}
		return nil
	}
	if cap(f.fp) < int(arrayLen) {
		f.fp = make([]uint16, arrayLen)
	} else {
		f.fp = f.fp[:arrayLen]
	}
	off := bffHdrLen
	for i := range f.fp {
		f.fp[i] = binary.LittleEndian.Uint16(src[off : off+2])
		off += 2
	}
	segLen := uint32(1) << segLenLog2
	f.seed = seed
	f.segLen = segLen
	f.segLenMask = segLen - 1
	f.segCount = segCount
	f.segCountLen = segCount * segLen
	f.numKeys = numKeys
	f.segLenLog2 = segLenLog2
	return nil
}

func buildBinaryFuseSkeleton(keys []uint64, sc *BinaryFuseScratch) (bffParams, error) {
	workKeys := keys
	deduped := false
	for {
		n := uint64(len(workKeys))
		if n > math.MaxUint32 {
			return bffParams{}, errBFFBuildFailed
		}
		size := uint32(n)
		segLenLog2, segLen, segCount, arrayLen := bffGeometry(size)
		segLenMask := segLen - 1
		segCountLen := segCount * segLen

		sc.t2count = bffReuseU8(sc.t2count, int(arrayLen))
		sc.t2hash = bffReuseU64(sc.t2hash, int(arrayLen))
		sc.reverseOrder = bffReuseU64(sc.reverseOrder, int(size))
		sc.reverseH = bffReuseU8(sc.reverseH, int(size))
		sc.alone = bffReuseU32(sc.alone, int(arrayLen))
		sc.startPos = bffReuseU32(sc.startPos, int(segCount))
		sc.sortedHashes = bffReuseU64(sc.sortedHashes, int(size))

		t2count := sc.t2count
		t2hash := sc.t2hash
		reverseOrder := sc.reverseOrder
		reverseH := sc.reverseH
		alone := sc.alone
		startPos := sc.startPos
		sortedHashes := sc.sortedHashes

		for attempt := 0; attempt < bffMaxAttempts; attempt++ {
			seed := bffMix64(uint64(attempt)*0x9e3779b97f4a7c15 ^ uint64(size)*0xbf58476d1ce4e5b9 ^ 0x243f6a8885a308d3)

			// Count-sort hashes by segment index for cache-local peeling.
			clear(startPos)
			for _, k := range workKeys {
				h := bffMix64(k + seed)
				hi, _ := bits.Mul64(h, uint64(segCountLen))
				seg := uint32(hi) >> segLenLog2
				startPos[seg]++
			}
			var sum uint32
			for i := range startPos {
				c := startPos[i]
				startPos[i] = sum
				sum += c
			}
			for _, k := range workKeys {
				h := bffMix64(k + seed)
				hi, _ := bits.Mul64(h, uint64(segCountLen))
				seg := uint32(hi) >> segLenLog2
				pos := startPos[seg]
				sortedHashes[pos] = h
				startPos[seg] = pos + 1
			}

			clear(t2count)
			clear(t2hash)
			overflow := false
			for _, h := range sortedHashes {
				h0, h1, h2 := bffHash3(h, segLen, segLenMask, segCountLen)
				if t2count[h0] == 255 || t2count[h1] == 255 || t2count[h2] == 255 {
					overflow = true
					break
				}
				t2count[h0]++
				t2hash[h0] ^= h
				t2count[h1]++
				t2hash[h1] ^= h
				t2count[h2]++
				t2hash[h2] ^= h
			}
			if overflow {
				continue
			}

			// Collect all degree-1 slots.
			alonePos := 0
			for i := uint32(0); i < arrayLen; i++ {
				if t2count[i] == 1 {
					alone[alonePos] = i
					alonePos++
				}
			}

			stackSize := uint32(0)
			for alonePos > 0 {
				alonePos--
				idx := alone[alonePos]
				if t2count[idx] != 1 {
					continue
				}
				h := t2hash[idx]
				h0, h1, h2 := bffHash3(h, segLen, segLenMask, segCountLen)
				var found uint8
				if idx == h0 {
					found = 0
				} else if idx == h1 {
					found = 1
				} else {
					found = 2
				}
				reverseOrder[stackSize] = h
				reverseH[stackSize] = found
				stackSize++

				t2count[h0]--
				t2hash[h0] ^= h
				if t2count[h0] == 1 {
					alone[alonePos] = h0
					alonePos++
				}
				t2count[h1]--
				t2hash[h1] ^= h
				if t2count[h1] == 1 {
					alone[alonePos] = h1
					alonePos++
				}
				t2count[h2]--
				t2hash[h2] ^= h
				if t2count[h2] == 1 {
					alone[alonePos] = h2
					alonePos++
				}
			}

			if stackSize == size {
				return bffParams{
					seed:         seed,
					segLen:       segLen,
					segLenMask:   segLenMask,
					segCount:     segCount,
					segCountLen:  segCountLen,
					arrayLen:     arrayLen,
					numKeys:      size,
					segLenLog2:   segLenLog2,
					reverseOrder: reverseOrder,
					reverseH:     reverseH,
				}, nil
			}

			// Duplicate keys stall peeling quickly; deduplicate once after 2 failures.
			if !deduped && attempt >= 1 {
				break
			}
		}

		if deduped {
			return bffParams{}, errBFFBuildFailed
		}
		deduped = true
		if cap(sc.uniqueKeys) < len(workKeys) {
			sc.uniqueKeys = make([]uint64, len(workKeys))
		} else {
			sc.uniqueKeys = sc.uniqueKeys[:len(workKeys)]
		}
		copy(sc.uniqueKeys, workKeys)
		slices.Sort(sc.uniqueKeys)
		w := 1
		for i := 1; i < len(sc.uniqueKeys); i++ {
			if sc.uniqueKeys[i] != sc.uniqueKeys[w-1] {
				sc.uniqueKeys[w] = sc.uniqueKeys[i]
				w++
			}
		}
		workKeys = sc.uniqueKeys[:w]
	}
}

func bffGeometry(size uint32) (segLenLog2 uint8, segLen, segCount, arrayLen uint32) {
	if size <= 1 {
		return bffMinSegLog2, 1 << bffMinSegLog2, 1, bffArity * (1 << bffMinSegLog2)
	}
	logVal := math.Log(float64(size))/math.Log(3.33) + 2.25
	sh := int(math.Floor(logVal))
	if sh < bffMinSegLog2 {
		sh = bffMinSegLog2
	}
	if sh > bffMaxSegLog2 {
		sh = bffMaxSegLog2
	}
	segLenLog2 = uint8(sh)
	segLen = uint32(1) << segLenLog2

	factor := math.Max(1.125, 0.875+0.25*math.Log(1_000_000)/math.Log(float64(size)))
	capacity := uint32(math.Ceil(float64(size) * factor))
	initSegCount := (capacity + segLen - 1) / segLen
	if initSegCount < bffArity {
		initSegCount = bffArity
	}
	segCount = initSegCount - (bffArity - 1)
	arrayLen = initSegCount * segLen
	return segLenLog2, segLen, segCount, arrayLen
}

func bffHash3(h uint64, segLen, segLenMask, segCountLen uint32) (h0, h1, h2 uint32) {
	hi, _ := bits.Mul64(h, uint64(segCountLen))
	h0 = uint32(hi)
	h1 = (h0 + segLen) ^ (uint32(h>>18) & segLenMask)
	h2 = (h0 + segLen*2) ^ (uint32(h) & segLenMask)
	return h0, h1, h2
}

func bffMix64(k uint64) uint64 {
	k = (k ^ (k >> 30)) * 0xbf58476d1ce4e5b9
	k = (k ^ (k >> 27)) * 0x94d049bb133111eb
	return k ^ (k >> 31)
}

func bffFingerprint64(h uint64) uint64 {
	return h ^ (h >> 32)
}

func writeBFFHeader(dst []byte, widthBits, segLenLog2 uint8, seed uint64, numKeys, segCount, arrayLen uint32) {
	dst[0] = bffMagic0
	dst[1] = bffMagic1
	dst[2] = bffMagic2
	dst[3] = bffMagic3
	dst[4] = bffVersion
	dst[5] = widthBits
	dst[6] = segLenLog2
	dst[7] = 0
	binary.LittleEndian.PutUint64(dst[8:16], seed)
	binary.LittleEndian.PutUint32(dst[16:20], numKeys)
	binary.LittleEndian.PutUint32(dst[20:24], segCount)
	binary.LittleEndian.PutUint32(dst[24:28], arrayLen)
	binary.LittleEndian.PutUint32(dst[28:32], 0)
}

func validateBFFHeader(src []byte, wantWidth uint8) (seed uint64, numKeys, segCount, arrayLen uint32, segLenLog2 uint8, err error) {
	if len(src) < bffHdrLen+bffCRC32CLen {
		return 0, 0, 0, 0, 0, errBFFTruncated
	}
	if src[0] != bffMagic0 || src[1] != bffMagic1 || src[2] != bffMagic2 || src[3] != bffMagic3 {
		return 0, 0, 0, 0, 0, errBFFMagic
	}
	if src[4] != bffVersion {
		return 0, 0, 0, 0, 0, errBFFVersion
	}
	if src[5] != wantWidth {
		return 0, 0, 0, 0, 0, errBFFWidth
	}
	if src[7] != 0 || binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return 0, 0, 0, 0, 0, errBFFFlags
	}
	payloadEnd := len(src) - bffCRC32CLen
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	gotCRC := crc32.Checksum(src[:payloadEnd], bffCRC32CTable)
	if gotCRC != wantCRC {
		return 0, 0, 0, 0, 0, errBFFChecksum
	}

	segLenLog2 = src[6]
	seed = binary.LittleEndian.Uint64(src[8:16])
	numKeys = binary.LittleEndian.Uint32(src[16:20])
	segCount = binary.LittleEndian.Uint32(src[20:24])
	arrayLen = binary.LittleEndian.Uint32(src[24:28])

	if numKeys == 0 {
		if seed != 0 || segCount != 0 || arrayLen != 0 || segLenLog2 != 0 || payloadEnd != bffHdrLen {
			return 0, 0, 0, 0, 0, errBFFCorrupt
		}
		return 0, 0, 0, 0, 0, nil
	}
	if segLenLog2 < bffMinSegLog2 || segLenLog2 > bffMaxSegLog2 || segCount == 0 {
		return 0, 0, 0, 0, 0, errBFFCorrupt
	}
	wantArrayLen := (uint64(segCount) + bffArity - 1) << segLenLog2
	if wantArrayLen != uint64(arrayLen) {
		return 0, 0, 0, 0, 0, errBFFCorrupt
	}
	bytesPerEntry := uint64(wantWidth / 8)
	if uint64(payloadEnd-bffHdrLen) != uint64(arrayLen)*bytesPerEntry {
		return 0, 0, 0, 0, 0, errBFFCorrupt
	}
	return seed, numKeys, segCount, arrayLen, segLenLog2, nil
}

func bffReuseU8(buf []uint8, n int) []uint8 {
	if cap(buf) < n {
		return make([]uint8, n)
	}
	return buf[:n]
}

func bffReuseU32(buf []uint32, n int) []uint32 {
	if cap(buf) < n {
		return make([]uint32, n)
	}
	return buf[:n]
}

func bffReuseU64(buf []uint64, n int) []uint64 {
	if cap(buf) < n {
		return make([]uint64, n)
	}
	return buf[:n]
}
