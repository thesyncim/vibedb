package query

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	hkMagic0 = 'H'
	hkMagic1 = 'K'
	hkMagic2 = '1'
	hkMagic3 = 1

	hkHeaderSize = 40
	hkCRCSize    = 4
	hkBucketSize = 8
	hkHeapRecSz  = 16

	hkDefaultDepth    = 2
	hkDefaultWidth    = 256 // 2 * 256 * 8 = 4,096 B (L1-resident)
	hkDefaultTopK     = 32
	hkDefaultDecayNum = 25 // 25/27 == 1/1.08 (USENIX ATC 2018 HeavyKeeper)
	hkDefaultDecayDen = 27
	hkDefaultSeed     = uint64(0x9e3779b97f4a7c15)

	hkMaxDepth = 8
	hkMinWidth = 16
	hkMaxWidth = 65536
	hkMaxTopK  = 4096

	// For b = 1.08, (25/27)^256 * 2^32 < 1, so counts >= 256 have decay prob 0.
	hkDecayLUTLen = 256
)

var (
	hkCastagnoliTable = crc32c.Table

	// ErrHeavyKeeperInvalid is returned when constructor arguments are invalid.
	ErrHeavyKeeperInvalid = errors.New("query: invalid HeavyKeeper configuration")
	// ErrHeavyKeeperCorrupt is returned on HK1 framing, bounds, or CRC32C errors.
	ErrHeavyKeeperCorrupt = errors.New("query: corrupt HK1 HeavyKeeper snapshot")
	// ErrHeavyKeeperMismatch is returned when merging incompatible sketches.
	ErrHeavyKeeperMismatch = errors.New("query: incompatible HeavyKeeper merge parameters")
)

// HeavyKeeperConfig configures an exponential-decay HeavyKeeper (HK1) sketch.
type HeavyKeeperConfig struct {
	TopK     int    // Maximum heavy hitters tracked in the promotion heap (default 32).
	Depth    int    // Number of hash rows in the bucket matrix (default 2, range 1..8).
	Width    int    // Buckets per row; must be a power of 2 (default 256, range 16..65536).
	DecayNum uint32 // Rational inverse decay numerator (default 25 => 1/1.08).
	DecayDen uint32 // Rational inverse decay denominator (default 27 => 1/1.08).
	Seed     uint64 // Hash seed (default hkDefaultSeed).
}

func (c HeavyKeeperConfig) normalize() (HeavyKeeperConfig, error) {
	if c.TopK == 0 {
		c.TopK = hkDefaultTopK
	}
	if c.Depth == 0 {
		c.Depth = hkDefaultDepth
	}
	if c.Width == 0 {
		c.Width = hkDefaultWidth
	}
	if c.DecayNum == 0 && c.DecayDen == 0 {
		c.DecayNum = hkDefaultDecayNum
		c.DecayDen = hkDefaultDecayDen
	}
	if c.Seed == 0 {
		c.Seed = hkDefaultSeed
	}
	if c.TopK < 1 || c.TopK > hkMaxTopK {
		return HeavyKeeperConfig{}, ErrHeavyKeeperInvalid
	}
	if c.Depth < 1 || c.Depth > hkMaxDepth {
		return HeavyKeeperConfig{}, ErrHeavyKeeperInvalid
	}
	if c.Width < hkMinWidth || c.Width > hkMaxWidth || (c.Width&(c.Width-1)) != 0 {
		return HeavyKeeperConfig{}, ErrHeavyKeeperInvalid
	}
	if c.DecayNum == 0 || c.DecayNum >= c.DecayDen {
		return HeavyKeeperConfig{}, ErrHeavyKeeperInvalid
	}
	return c, nil
}

// HeavyKeeperItem represents one tracked heavy hitter and its estimated count.
type HeavyKeeperItem struct {
	Key   uint64
	Count int32
}

type hkBucket struct {
	fp    uint32 // 0 = empty; non-zero 32-bit fingerprint
	count int32  // >= 0
}

type hkIndexSlot struct {
	key uint64
	pos int32 // heap index + 1; 0 = empty; -1 = tombstone
}

// HeavyKeeper implements exponential-decay streaming Top-K heavy-hitter tracking
// (HK1) with a zero-math.Pow integer fixed-point decay table, flat pointer-free
// L1-resident bucket matrix, signed deletion support, and zero-alloc promotion heap.
//
// Thread-safety: HeavyKeeper is NOT concurrency-safe; use one instance per
// shard/worker and combine snapshots via Merge.
//
// Invariants:
//   - Bucket count is always >= 0; empty buckets have fp == 0 && count == 0.
//   - Heap length is always <= k, ordered as a min-heap by Count.
//   - heapIdx maps every live heap key to its exact heap position + 1.
type HeavyKeeper struct {
	depth    int
	width    int
	mask     uint64
	k        int
	decayNum uint32
	decayDen uint32
	seed     uint64
	rng      uint64

	// Precomputed integer fixed-point threshold table: decay whenever randU32 < decayLUT[count].
	// Computed via pure integer arithmetic (zero math.Pow, platform-identical).
	decayLUT [hkDecayLUTLen]uint32

	// Flat pointer-free (noscan) bucket matrix of size depth * width * 8 bytes.
	buckets []hkBucket

	// Zero-alloc Top-K min-heap and open-addressed O(1) key -> heapPos+1 index.
	heap    []HeavyKeeperItem
	heapIdx []hkIndexSlot
	idxMask uint64
	idxUsed int
	lastKey uint64
	lastPos int32 // cached heap slot index for repeat hot keys (-1 = empty)
}

// NewHeavyKeeper constructs a HeavyKeeper sketch from cfg.
func NewHeavyKeeper(cfg HeavyKeeperConfig) (*HeavyKeeper, error) {
	nc, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	idxCap := 1
	for idxCap < nc.TopK*4 {
		idxCap <<= 1
	}
	if idxCap < 16 {
		idxCap = 16
	}
	hk := &HeavyKeeper{
		depth:    nc.Depth,
		width:    nc.Width,
		mask:     uint64(nc.Width - 1),
		k:        nc.TopK,
		decayNum: nc.DecayNum,
		decayDen: nc.DecayDen,
		seed:     nc.Seed,
		rng:      nc.Seed ^ 0x2545f4914f6cdd1d,
		buckets:  make([]hkBucket, nc.Depth*nc.Width),
		heap:     make([]HeavyKeeperItem, 0, nc.TopK),
		heapIdx:  make([]hkIndexSlot, idxCap),
		idxMask:  uint64(idxCap - 1),
		lastPos:  -1,
	}
	hk.buildDecayLUT()
	return hk, nil
}

// buildDecayLUT fills decayLUT[c] = floor((2^32 - 1) * (decayNum/decayDen)^c)
// using pure integer arithmetic (no math.Pow, no floating-point).
func (hk *HeavyKeeper) buildDecayLUT() {
	hk.decayLUT[0] = 0xFFFFFFFF
	cur := uint64(0xFFFFFFFF)
	num := uint64(hk.decayNum)
	den := uint64(hk.decayDen)
	for i := 1; i < hkDecayLUTLen; i++ {
		hi, lo := bits.Mul64(cur, num)
		q, _ := bits.Div64(hi, lo, den)
		cur = q
		hk.decayLUT[i] = uint32(cur)
	}
}

// MatrixBytes returns the byte footprint of the flat bucket matrix.
func (hk *HeavyKeeper) MatrixBytes() int {
	return len(hk.buckets) * hkBucketSize
}

// Reset clears all buckets and Top-K heap entries while keeping capacity.
func (hk *HeavyKeeper) Reset() {
	clear(hk.buckets)
	hk.heap = hk.heap[:0]
	clear(hk.heapIdx)
	hk.idxUsed = 0
	hk.lastPos = -1
}

func hkHash64(k, seed uint64) uint64 {
	x := k ^ seed
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (hk *HeavyKeeper) nextRand32() uint32 {
	x := hk.rng
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	hk.rng = x
	return uint32(x)
}

// Add inserts one observation of key using HeavyKeeper exponential decay.
// Allocates 0 B/op, 0 allocs/op.
func (hk *HeavyKeeper) Add(key uint64) {
	h := hkHash64(key, hk.seed)
	fp := uint32(h>>32) | 1
	mask := hk.mask
	bs := hk.buckets
	var maxCnt int32

	if hk.depth == 2 {
		w := hk.width
		idx0 := int(h & mask)
		idx1 := w + int((h>>16)&mask)
		// Single bounds-check elimination hint for both row probes.
		if uint(idx1) < uint(len(bs)) && uint(idx0) < uint(len(bs)) {
			b0 := &bs[idx0]
			var c0 int32
			if b0.fp == fp {
				c0 = b0.count + 1
				if c0 > 0 {
					b0.count = c0
				} else {
					c0 = 0x7FFFFFFF
				}
			} else if b0.count == 0 {
				b0.fp, b0.count, c0 = fp, 1, 1
			} else if c := b0.count; c < hkDecayLUTLen && hk.nextRand32() < hk.decayLUT[c] {
				if c == 1 {
					b0.fp, b0.count, c0 = fp, 1, 1
				} else {
					b0.count = c - 1
				}
			}
			b1 := &bs[idx1]
			var c1 int32
			if b1.fp == fp {
				c1 = b1.count + 1
				if c1 > 0 {
					b1.count = c1
				} else {
					c1 = 0x7FFFFFFF
				}
			} else if b1.count == 0 {
				b1.fp, b1.count, c1 = fp, 1, 1
			} else if c := b1.count; c < hkDecayLUTLen && hk.nextRand32() < hk.decayLUT[c] {
				if c == 1 {
					b1.fp, b1.count, c1 = fp, 1, 1
				} else {
					b1.count = c - 1
				}
			}
			maxCnt = c0
			if c1 > maxCnt {
				maxCnt = c1
			}
		}
	} else {
		rowHash := h
		for r := range hk.depth {
			idx := r*hk.width + int(rowHash&mask)
			c := hk.incBucket(&bs[idx], fp)
			if c > maxCnt {
				maxCnt = c
			}
			rowHash = bits.RotateLeft64(rowHash, 17) ^ 0x9e3779b97f4a7c15
		}
	}

	if maxCnt == 0 {
		return
	}
	if len(hk.heap) < hk.k || maxCnt > hk.heap[0].Count {
		hk.promote(key, maxCnt)
	}
}

func (hk *HeavyKeeper) incBucket(b *hkBucket, fp uint32) int32 {
	if b.count == 0 {
		b.fp = fp
		b.count = 1
		return 1
	}
	if b.fp == fp {
		if b.count < 0x7FFFFFFF {
			b.count++
		}
		return b.count
	}
	// Collision with a different fingerprint: exponentially decay via fixed-point LUT.
	c := b.count
	if c < hkDecayLUTLen && hk.nextRand32() < hk.decayLUT[c] {
		c--
		if c == 0 {
			b.fp = fp
			b.count = 1
			return 1
		}
		b.count = c
	}
	return 0
}

func (hk *HeavyKeeper) addPositiveBulk(key uint64, delta int64) {
	h := hkHash64(key, hk.seed)
	fp := uint32(h>>32) | 1
	mask := hk.mask
	rowHash := h
	var maxCnt int32
	for r := range hk.depth {
		b := &hk.buckets[r*hk.width+int(rowHash&mask)]
		if b.count == 0 {
			b.fp = fp
			if delta > 0x7FFFFFFF {
				b.count = 0x7FFFFFFF
			} else {
				b.count = int32(delta)
			}
			maxCnt = max(maxCnt, b.count)
		} else if b.fp == fp {
			nc := min(int64(b.count)+delta, int64(0x7FFFFFFF))
			b.count = int32(nc)
			maxCnt = max(maxCnt, b.count)
		} else if c := b.count; c < hkDecayLUTLen && hk.nextRand32() < hk.decayLUT[c] {
			if b.count--; b.count == 0 {
				b.fp, b.count = fp, 1
				maxCnt = max(maxCnt, 1)
			}
		}
		rowHash = bits.RotateLeft64(rowHash, 17) ^ 0x9e3779b97f4a7c15
	}
	if maxCnt > 0 && (len(hk.heap) < hk.k || maxCnt > hk.heap[0].Count) {
		hk.promote(key, maxCnt)
	}
}

// AddSigned applies a positive insertion or negative deletion delta to key.
// Bucket counts saturate at [0, MaxInt32]; evicted keys are removed from the
// Top-K heap. Allocates 0 B/op, 0 allocs/op.
func (hk *HeavyKeeper) AddSigned(key uint64, delta int64) {
	if delta == 0 {
		return
	}
	if delta == 1 {
		hk.Add(key)
		return
	}
	if delta > 0 {
		hk.addPositiveBulk(key, delta)
		return
	}
	dec := -delta
	h := hkHash64(key, hk.seed)
	fp := uint32(h>>32) | 1
	mask := hk.mask
	rowHash := h
	var maxCnt int32
	for r := range hk.depth {
		b := &hk.buckets[r*hk.width+int(rowHash&mask)]
		if b.fp == fp && b.count > 0 {
			if nc := int64(b.count) - dec; nc <= 0 {
				b.fp, b.count = 0, 0
			} else {
				b.count = int32(nc)
				maxCnt = max(maxCnt, b.count)
			}
		}
		rowHash = bits.RotateLeft64(rowHash, 17) ^ 0x9e3779b97f4a7c15
	}
	hk.updateHeapOnDelete(key, maxCnt)
}

// Delete removes one observation of key. Allocates 0 B/op, 0 allocs/op.
func (hk *HeavyKeeper) Delete(key uint64) {
	hk.AddSigned(key, -1)
}

// Estimate returns the current maximum bucket count matching key's fingerprint.
// Allocates 0 B/op, 0 allocs/op.
func (hk *HeavyKeeper) Estimate(key uint64) int32 {
	h := hkHash64(key, hk.seed)
	fp := uint32(h>>32) | 1
	mask := hk.mask
	var maxCnt int32
	if hk.depth == 2 {
		b0 := &hk.buckets[int(h&mask)]
		if b0.fp == fp && b0.count > maxCnt {
			maxCnt = b0.count
		}
		b1 := &hk.buckets[hk.width+int((h>>16)&mask)]
		if b1.fp == fp && b1.count > maxCnt {
			maxCnt = b1.count
		}
		return maxCnt
	}
	rowHash := h
	for r := range hk.depth {
		b := &hk.buckets[r*hk.width+int(rowHash&mask)]
		if b.fp == fp && b.count > maxCnt {
			maxCnt = b.count
		}
		rowHash = bits.RotateLeft64(rowHash, 17) ^ 0x9e3779b97f4a7c15
	}
	return maxCnt
}

// TopKInto appends up to len(hk.heap) items sorted descending by Count
// (ascending Key on tie) into dst. Allocates 0 B/op, 0 allocs/op warm.
func (hk *HeavyKeeper) TopKInto(dst []HeavyKeeperItem) []HeavyKeeperItem {
	dst = append(dst[:0], hk.heap...)
	slices.SortFunc(dst, func(a, b HeavyKeeperItem) int {
		if a.Count > b.Count {
			return -1
		}
		if a.Count < b.Count {
			return 1
		}
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	return dst
}

// --- O(1)-indexed Min-Heap Helpers ---

// hkIdxHash computes an independent well-avalanched hash for the heap index table.
func hkIdxHash(key uint64) uint64 {
	return hkHash64(key, 0x517cc1b727220a95)
}

func (hk *HeavyKeeper) idxFind(key uint64) int {
	m := hk.idxMask
	slots := hk.heapIdx
	i := hkIdxHash(key) & m
	for {
		s := &slots[i]
		if s.pos == 0 {
			return -1
		}
		if s.pos > 0 && s.key == key {
			return int(s.pos - 1)
		}
		i = (i + 1) & m
	}
}

func (hk *HeavyKeeper) idxRebuild() {
	clear(hk.heapIdx)
	hk.idxUsed = 0
	for p, it := range hk.heap {
		hk.idxSet(it.Key, int32(p))
	}
}

func (hk *HeavyKeeper) idxSet(key uint64, pos int32) {
	if hk.idxUsed*4 >= len(hk.heapIdx)*3 {
		hk.idxRebuild()
	}
	i := hkIdxHash(key) & hk.idxMask
	firstTomb := -1
	for {
		s := &hk.heapIdx[i]
		if s.pos == 0 {
			t := int(i)
			if firstTomb >= 0 {
				t = firstTomb
			} else {
				hk.idxUsed++
			}
			hk.heapIdx[t] = hkIndexSlot{key: key, pos: pos + 1}
			return
		}
		if s.pos > 0 && s.key == key {
			s.pos = pos + 1
			return
		}
		if s.pos == -1 && firstTomb < 0 {
			firstTomb = int(i)
		}
		i = (i + 1) & hk.idxMask
	}
}

func (hk *HeavyKeeper) idxDel(key uint64) {
	i := hkIdxHash(key) & hk.idxMask
	for {
		s := &hk.heapIdx[i]
		if s.pos == 0 {
			return
		}
		if s.pos > 0 && s.key == key {
			s.pos = -1
			return
		}
		i = (i + 1) & hk.idxMask
	}
}

func (hk *HeavyKeeper) promote(key uint64, count int32) {
	if lp := int(hk.lastPos); lp >= 0 && lp < len(hk.heap) && hk.lastKey == key {
		if count > hk.heap[lp].Count {
			hk.heap[lp].Count = count
			if l := (lp << 1) + 1; l < len(hk.heap) {
				if count > hk.heap[l].Count || (l+1 < len(hk.heap) && count > hk.heap[l+1].Count) {
					hk.siftDown(lp)
					hk.lastPos = -1
				}
			}
		}
		return
	}
	if pos := hk.idxFind(key); pos >= 0 {
		hk.lastKey, hk.lastPos = key, int32(pos)
		if count > hk.heap[pos].Count {
			hk.heap[pos].Count = count
			if l := (pos << 1) + 1; l < len(hk.heap) {
				if count > hk.heap[l].Count || (l+1 < len(hk.heap) && count > hk.heap[l+1].Count) {
					hk.siftDown(pos)
					hk.lastPos = -1
				}
			}
		}
		return
	}
	if len(hk.heap) < hk.k {
		pos := len(hk.heap)
		hk.heap = append(hk.heap, HeavyKeeperItem{Key: key, Count: count})
		hk.idxSet(key, int32(pos))
		hk.siftUp(pos)
		hk.lastPos = -1
		return
	}
	if count <= hk.heap[0].Count {
		return
	}
	hk.idxDel(hk.heap[0].Key)
	hk.heap[0] = HeavyKeeperItem{Key: key, Count: count}
	hk.idxSet(key, 0)
	hk.siftDown(0)
	hk.lastPos = -1
}

func (hk *HeavyKeeper) updateHeapOnDelete(key uint64, newCount int32) {
	hk.lastPos = -1
	pos := hk.idxFind(key)
	if pos < 0 {
		return
	}
	if newCount <= 0 {
		hk.idxDel(key)
		last := len(hk.heap) - 1
		if pos == last {
			hk.heap = hk.heap[:last]
			return
		}
		hk.heap[pos] = hk.heap[last]
		hk.heap = hk.heap[:last]
		hk.idxSet(hk.heap[pos].Key, int32(pos))
		hk.siftUp(pos)
		hk.siftDown(pos)
		return
	}
	if newCount < hk.heap[pos].Count {
		hk.heap[pos].Count = newCount
		hk.siftUp(pos)
	}
}

func (hk *HeavyKeeper) siftUp(i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if hk.heap[i].Count >= hk.heap[p].Count {
			break
		}
		hk.heap[i], hk.heap[p] = hk.heap[p], hk.heap[i]
		hk.idxSet(hk.heap[i].Key, int32(i))
		hk.idxSet(hk.heap[p].Key, int32(p))
		i = p
	}
}

func (hk *HeavyKeeper) siftDown(i int) {
	n := len(hk.heap)
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		m := l
		if r := l + 1; r < n && hk.heap[r].Count < hk.heap[l].Count {
			m = r
		}
		if hk.heap[i].Count <= hk.heap[m].Count {
			break
		}
		hk.heap[i], hk.heap[m] = hk.heap[m], hk.heap[i]
		hk.idxSet(hk.heap[i].Key, int32(i))
		hk.idxSet(hk.heap[m].Key, int32(m))
		i = m
	}
}

// --- Merge & Fail-Closed HK1 Castagnoli CRC32C Serialization ---

// Merge combines another compatible HeavyKeeper snapshot into hk in place.
func (hk *HeavyKeeper) Merge(other *HeavyKeeper) error {
	if other == nil {
		return nil
	}
	if hk.depth != other.depth || hk.width != other.width ||
		hk.decayNum != other.decayNum || hk.decayDen != other.decayDen || hk.seed != other.seed {
		return ErrHeavyKeeperMismatch
	}
	for i := range hk.buckets {
		a, b := &hk.buckets[i], &other.buckets[i]
		if b.count == 0 {
			continue
		}
		if a.count == 0 {
			*a = *b
			continue
		}
		if a.fp == b.fp {
			nc := int64(a.count) + int64(b.count)
			if nc > 0x7FFFFFFF {
				nc = 0x7FFFFFFF
			}
			a.count = int32(nc)
		} else if b.count > a.count {
			a.fp = b.fp
			a.count = b.count - a.count
		} else {
			a.count -= b.count
			if a.count == 0 {
				a.fp = 0
			}
		}
	}
	hk.lastPos = -1
	for _, it := range other.heap {
		est := hk.Estimate(it.Key)
		if est > 0 {
			hk.promote(it.Key, est)
		}
	}
	return nil
}

// MarshalAppend encodes hk into a fail-closed, Castagnoli CRC32C-checked HK1
// snapshot appended to dst. Allocates 0 B/op, 0 allocs/op when dst fits.
func (hk *HeavyKeeper) MarshalAppend(dst []byte) []byte {
	start := len(dst)
	need := hkHeaderSize + len(hk.buckets)*hkBucketSize + len(hk.heap)*hkHeapRecSz + hkCRCSize
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = hkMagic0, hkMagic1, hkMagic2, hkMagic3
	binary.LittleEndian.PutUint16(buf[4:6], uint16(hk.depth))
	binary.LittleEndian.PutUint16(buf[6:8], 0)
	binary.LittleEndian.PutUint32(buf[8:12], uint32(hk.width))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(hk.k))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(hk.heap)))
	binary.LittleEndian.PutUint32(buf[20:24], hk.decayNum)
	binary.LittleEndian.PutUint32(buf[24:28], hk.decayDen)
	binary.LittleEndian.PutUint32(buf[28:32], 0)
	binary.LittleEndian.PutUint64(buf[32:40], hk.seed)

	off := hkHeaderSize
	for _, b := range hk.buckets {
		binary.LittleEndian.PutUint32(buf[off:off+4], b.fp)
		binary.LittleEndian.PutUint32(buf[off+4:off+8], uint32(b.count))
		off += hkBucketSize
	}
	for _, it := range hk.heap {
		binary.LittleEndian.PutUint64(buf[off:off+8], it.Key)
		binary.LittleEndian.PutUint32(buf[off+8:off+12], uint32(it.Count))
		binary.LittleEndian.PutUint32(buf[off+12:off+16], 0)
		off += hkHeapRecSz
	}
	crc := crc32.Checksum(buf[:off], hkCastagnoliTable)
	binary.LittleEndian.PutUint32(buf[off:off+hkCRCSize], crc)
	return dst
}

// UnmarshalHeavyKeeper decodes and strictly validates an HK1 snapshot (fail-closed
// on magic, flags, reserved fields, overflow, length mismatch, CRC32C, and invariants).
func UnmarshalHeavyKeeper(src []byte) (*HeavyKeeper, error) {
	if len(src) < hkHeaderSize+hkCRCSize {
		return nil, ErrHeavyKeeperCorrupt
	}
	if src[0] != hkMagic0 || src[1] != hkMagic1 || src[2] != hkMagic2 || src[3] != hkMagic3 {
		return nil, ErrHeavyKeeperCorrupt
	}
	depth := int(binary.LittleEndian.Uint16(src[4:6]))
	flags := binary.LittleEndian.Uint16(src[6:8])
	width := int(binary.LittleEndian.Uint32(src[8:12]))
	topK := int(binary.LittleEndian.Uint32(src[12:16]))
	heapLen := int(binary.LittleEndian.Uint32(src[16:20]))
	decayNum := binary.LittleEndian.Uint32(src[20:24])
	decayDen := binary.LittleEndian.Uint32(src[24:28])
	reserved := binary.LittleEndian.Uint32(src[28:32])
	seed := binary.LittleEndian.Uint64(src[32:40])
	if flags != 0 || reserved != 0 || heapLen < 0 || heapLen > topK {
		return nil, ErrHeavyKeeperCorrupt
	}
	cfg, err := (HeavyKeeperConfig{
		TopK: topK, Depth: depth, Width: width,
		DecayNum: decayNum, DecayDen: decayDen, Seed: seed,
	}).normalize()
	if err != nil {
		return nil, ErrHeavyKeeperCorrupt
	}
	needU64 := uint64(hkHeaderSize) +
		uint64(cfg.Depth)*uint64(cfg.Width)*hkBucketSize +
		uint64(heapLen)*hkHeapRecSz + hkCRCSize
	if needU64 != uint64(len(src)) {
		return nil, ErrHeavyKeeperCorrupt
	}
	crcOff := len(src) - hkCRCSize
	if crc32.Checksum(src[:crcOff], hkCastagnoliTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return nil, ErrHeavyKeeperCorrupt
	}
	hk, err := NewHeavyKeeper(cfg)
	if err != nil {
		return nil, err
	}
	off := hkHeaderSize
	for i := range hk.buckets {
		fp := binary.LittleEndian.Uint32(src[off : off+4])
		cnt := int32(binary.LittleEndian.Uint32(src[off+4 : off+8]))
		if cnt < 0 || (cnt > 0 && fp == 0) || (cnt == 0 && fp != 0) {
			return nil, ErrHeavyKeeperCorrupt
		}
		hk.buckets[i] = hkBucket{fp: fp, count: cnt}
		off += hkBucketSize
	}
	for range heapLen {
		key := binary.LittleEndian.Uint64(src[off : off+8])
		cnt := int32(binary.LittleEndian.Uint32(src[off+8 : off+12]))
		pad := binary.LittleEndian.Uint32(src[off+12 : off+16])
		if cnt <= 0 || pad != 0 {
			return nil, ErrHeavyKeeperCorrupt
		}
		hk.heap = append(hk.heap, HeavyKeeperItem{Key: key, Count: cnt})
		off += hkHeapRecSz
	}
	hk.idxRebuild()
	return hk, nil
}
