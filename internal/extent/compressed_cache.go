// Package extent implements CPC1, a fixed-budget two-tier resident page cache:
// a hot uncompressed slab (~10 ns hits) backed by a warm in-RAM compressed ring
// (LZ4 and/or VRA1 rANS), governed by S3-FIFO and a 4-bit Count-Min Sketch
// W-TinyLFU admission filter. All slabs and metadata are pointer-free and
// allocated upfront within a single ResidentBytes cap.
package extent

import (
	"errors"
	"math"
	"math/bits"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// MagicCPC1 identifies the CPC1 cache policy and configuration domain.
	MagicCPC1 = "CPC1"

	defaultHotFraction = 0.40
	minHotFraction     = 0.10
	maxHotFraction     = 0.90
	minPageSize        = 256
	maxPageSize        = 1 << 20
	minSavingsBytes    = 16

	tierEmpty uint8 = 0
	tierHot   uint8 = 1
	tierWarm  uint8 = 2

	queueSmall uint8 = 0
	queueMain  uint8 = 1

	warmCodecLZ4  uint8 = 1
	warmCodecRANS uint8 = 2

	sketchRows = 4
	maxFreq    = 3
)

// WarmCodec selects the compression codec used by the warm tier.
type WarmCodec uint8

const (
	// CodecAuto picks the smaller compressed representation of LZ4 and VRA1 rANS.
	CodecAuto WarmCodec = iota
	// CodecLZ4 uses LZ4 block compression only (lowest warm-hit latency).
	CodecLZ4
	// CodecRANS uses storeio VRA1 rANS frames only (highest density on skewed data).
	CodecRANS
)

var (
	// ErrInvalidConfig indicates invalid ResidentBytes, PageSize, or HotFraction.
	ErrInvalidConfig = errors.New("extent: invalid CPC1 cache configuration")
	// ErrPageSize indicates a supplied page slice exceeds the configured PageSize.
	ErrPageSize = errors.New("extent: page length exceeds configured page size")
	// ErrCorruptEntry indicates a warm compressed entry failed integrity or size checks.
	ErrCorruptEntry = errors.New("extent: corrupt CPC1 warm compressed entry")
)

// Config configures a CompressedCache within a single hard ResidentBytes cap.
type Config struct {
	ResidentBytes int
	PageSize      int
	HotFraction   float64 // default 0.40, clamped to [0.10, 0.90]
	Codec         WarmCodec
}

// Stats reports cumulative cache counters and live tier occupancy.
type Stats struct {
	HotHits        uint64
	WarmHits       uint64
	Misses         uint64
	HotPromotions  uint64
	WarmDemotions  uint64
	WarmEvictions  uint64
	ScanRejections uint64
	Incompressible uint64
	HotEntries     int
	WarmEntries    int
	WarmBytesUsed  int
	WarmOrigBytes  int
	HotCapacity    int
	WarmCapacity   int
	BudgetBytes    int
	AllocatedBytes int
}

type tableSlot struct {
	pageID uint64
	index  uint32
	tier   uint8
	_      [3]byte
}

type hotMeta struct {
	pageID uint64
	length uint32
	freq   uint8
	queue  uint8
	inUse  uint8
	_      uint8
}

type warmEntry struct {
	pageID  uint64
	offset  uint32
	compLen uint32
	origLen uint32
	codec   uint8
	valid   uint8
	_       [2]byte
}

// countMinSketch is a pointer-free 4-bit Count-Min Sketch (2 counters per byte)
// with periodic halving for W-TinyLFU admission.
type countMinSketch struct {
	widthMask uint64
	data      []byte // 4 rows * (width/2) bytes
	samples   uint64
	resetAt   uint64
}

func newCountMinSketch(estPages int) countMinSketch {
	width := nextPow2(max(estPages*2, 256))
	rowBytes := width / 2
	return countMinSketch{
		widthMask: uint64(width - 1),
		data:      make([]byte, sketchRows*rowBytes),
		resetAt:   uint64(max(estPages*10, 1024)),
	}
}

func (s *countMinSketch) add(pageID uint64) uint8 {
	s.samples++
	if s.samples >= s.resetAt {
		s.halve()
		s.samples = 0
	}
	rowBytes := int((s.widthMask + 1) >> 1)
	minEst := uint8(15)
	for r := range sketchRows {
		h := mixHash(pageID + uint64(r+1)*0x9e3779b97f4a7c15)
		idx := h & s.widthMask
		bIdx := r*rowBytes + int(idx>>1)
		shift := uint((idx & 1) << 2)
		v := (s.data[bIdx] >> shift) & 0x0f
		if v < 15 {
			v++
			s.data[bIdx] = (s.data[bIdx] &^ (0x0f << shift)) | (v << shift)
		}
		if v < minEst {
			minEst = v
		}
	}
	return minEst
}

func (s *countMinSketch) estimate(pageID uint64) uint8 {
	rowBytes := int((s.widthMask + 1) >> 1)
	minEst := uint8(15)
	for r := range sketchRows {
		h := mixHash(pageID + uint64(r+1)*0x9e3779b97f4a7c15)
		idx := h & s.widthMask
		bIdx := r*rowBytes + int(idx>>1)
		shift := uint((idx & 1) << 2)
		v := (s.data[bIdx] >> shift) & 0x0f
		if v < minEst {
			minEst = v
		}
	}
	return minEst
}

func (s *countMinSketch) halve() {
	for i := range s.data {
		s.data[i] = (s.data[i] >> 1) & 0x77
	}
}

func mixHash(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// CompressedCache is a thread-safe fixed-budget two-tier page cache with zero
// background goroutines, zero Go maps, and pointer-free backing slabs.
type CompressedCache struct {
	mu sync.Mutex

	pageSize    int
	budgetBytes int
	allocBytes  int
	codec       WarmCodec

	// Unified open-addressed index (backward-shift deletion, zero tombstones).
	index     []tableSlot
	indexMask uint64

	// Hot uncompressed tier governed by S3-FIFO (small + main + ghost).
	hotSlab  []byte
	hotSlots []hotMeta
	hotCap   int
	smallCap int
	mainCap  int

	smallQ     []uint32
	smallHead  int
	smallTail  int
	smallCount int

	mainQ     []uint32
	mainHead  int
	mainTail  int
	mainCount int

	freeHot []uint32
	hotUsed int

	// Ghost ring remembers recently scan-evicted small-queue page IDs.
	ghostRing  []uint64
	ghostValid []uint64
	ghostMask  uint64
	ghostHead  int
	ghostUsed  int

	// Warm compressed circular log ring (LZ4 / VRA1 rANS).
	warmRing      []byte
	warmEntries   []warmEntry
	warmEntryCap  int
	warmHead      int
	warmTail      int
	warmUsed      int // live compressed bytes stored in warmRing (contiguous end <= head)
	warmOrigUsed  int // sum of uncompressed lengths for live warm entries
	warmSlotHead  int
	warmSlotTail  int
	warmSlotsUsed int // circular distance from tail to head, including invalid holes
	warmCount     int

	// W-TinyLFU 4-bit Count-Min Sketch.
	sketch countMinSketch

	// Reusable scratch buffers (zero allocs on warm hits/misses).
	lz4Comp    lz4.Compressor
	compBuf    []byte
	ransBuf    []byte
	ransScr    storeio.RANSScratch
	promoteBuf []byte

	stats Stats
}

// NewCompressedCache builds a CPC1 cache strictly bounded inside cfg.ResidentBytes.
func NewCompressedCache(cfg Config) (*CompressedCache, error) {
	if cfg.PageSize < minPageSize || cfg.PageSize > maxPageSize || cfg.ResidentBytes <= 0 {
		return nil, ErrInvalidConfig
	}
	if cfg.Codec != CodecAuto && cfg.Codec != CodecLZ4 && cfg.Codec != CodecRANS {
		return nil, ErrInvalidConfig
	}
	hotFrac := cfg.HotFraction
	if math.IsNaN(hotFrac) || math.IsInf(hotFrac, 0) {
		return nil, ErrInvalidConfig
	}
	if hotFrac == 0 {
		hotFrac = defaultHotFraction
	}
	if hotFrac < minHotFraction {
		hotFrac = minHotFraction
	}
	if hotFrac > maxHotFraction {
		hotFrac = maxHotFraction
	}

	// Reserve conservative metadata budget first so slab + ring + metadata <= ResidentBytes.
	// Rough worst case assumes warm tier achieves up to ~8x compression.
	hotTarget := int(float64(cfg.ResidentBytes) * hotFrac)
	hotCap := hotTarget / cfg.PageSize
	if hotCap < 2 {
		return nil, ErrInvalidConfig
	}
	warmBudget := cfg.ResidentBytes - hotCap*cfg.PageSize
	if warmBudget < cfg.PageSize {
		return nil, ErrInvalidConfig
	}

	// Account for fixed metadata slabs inside the same ResidentBytes cap.
	smallCap := max(hotCap/10, 1)
	if smallCap >= hotCap {
		smallCap = hotCap - 1
	}
	mainCap := hotCap - smallCap
	// Re-size metadata safely for dense compressed warm tiers (up to ~24x).
	estWarmEntries := max((warmBudget*24)/cfg.PageSize, 64)
	if estWarmEntries > warmBudget/64 {
		estWarmEntries = max(warmBudget/64, 64)
	}
	ghostCap := nextPow2(max(mainCap, 16))
	ghostValidWords := (ghostCap + 63) / 64
	indexCap := nextPow2((hotCap + estWarmEntries) * 2)
	sketch := newCountMinSketch(hotCap + estWarmEntries)

	metaBytes := hotCap*int(16) +
		hotCap*4 +
		smallCap*4 +
		mainCap*4 +
		ghostCap*8 +
		ghostValidWords*8 +
		estWarmEntries*24 +
		indexCap*16 +
		len(sketch.data)

	// Re-size hot & warm cleanly if metadata takes noticeable share of tiny budgets.
	dataBudget := cfg.ResidentBytes - metaBytes
	if dataBudget < cfg.PageSize*3 {
		// Shrink warm entry cap gracefully for very small unit-test budgets.
		estWarmEntries = max(warmBudget/256, 16)
		indexCap = nextPow2((hotCap + estWarmEntries) * 2)
		ghostCap = nextPow2(max(mainCap, 8))
		ghostValidWords = (ghostCap + 63) / 64
		sketch = newCountMinSketch(hotCap + estWarmEntries)
		metaBytes = hotCap*16 + hotCap*4 + smallCap*4 + mainCap*4 + ghostCap*8 + ghostValidWords*8 + estWarmEntries*24 + indexCap*16 + len(sketch.data)
		dataBudget = cfg.ResidentBytes - metaBytes
	}
	if dataBudget < cfg.PageSize*2 {
		return nil, ErrInvalidConfig
	}
	hotCap = max(int(float64(dataBudget)*hotFrac)/cfg.PageSize, 2)
	smallCap = max(hotCap/10, 1)
	if smallCap >= hotCap {
		smallCap = hotCap - 1
	}
	mainCap = hotCap - smallCap
	hotBytes := hotCap * cfg.PageSize
	warmBytes := dataBudget - hotBytes
	if warmBytes < cfg.PageSize {
		return nil, ErrInvalidConfig
	}

	freeHot := make([]uint32, hotCap)
	for i := range hotCap {
		freeHot[i] = uint32(hotCap - 1 - i)
	}

	c := &CompressedCache{
		pageSize:     cfg.PageSize,
		budgetBytes:  cfg.ResidentBytes,
		allocBytes:   hotBytes + warmBytes + metaBytes,
		codec:        cfg.Codec,
		index:        make([]tableSlot, indexCap),
		indexMask:    uint64(indexCap - 1),
		hotSlab:      make([]byte, hotBytes),
		hotSlots:     make([]hotMeta, hotCap),
		hotCap:       hotCap,
		smallCap:     smallCap,
		mainCap:      mainCap,
		smallQ:       make([]uint32, smallCap),
		mainQ:        make([]uint32, mainCap),
		freeHot:      freeHot,
		ghostRing:    make([]uint64, ghostCap),
		ghostValid:   make([]uint64, ghostValidWords),
		ghostMask:    uint64(ghostCap - 1),
		warmRing:     make([]byte, warmBytes),
		warmEntries:  make([]warmEntry, estWarmEntries),
		warmEntryCap: estWarmEntries,
		sketch:       sketch,
		compBuf:      make([]byte, lz4.CompressBlockBound(cfg.PageSize)),
		ransBuf:      make([]byte, cfg.PageSize+64),
		promoteBuf:   make([]byte, cfg.PageSize),
	}
	c.stats.HotCapacity = hotBytes
	c.stats.WarmCapacity = warmBytes
	c.stats.BudgetBytes = cfg.ResidentBytes
	c.stats.AllocatedBytes = c.allocBytes
	return c, nil
}

// GetInto looks up pageID. On a hot or warm hit it writes the exact uncompressed
// bytes into dst[:0], returns (extended, true, nil), and performs zero heap
// allocations when cap(dst) >= PageSize.
func (c *CompressedCache) GetInto(dst []byte, pageID uint64) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.sketch.add(pageID)
	slot, found := c.lookupSlot(pageID)
	if !found {
		c.stats.Misses++
		return dst[:0], false, nil
	}

	if slot.tier == tierHot {
		hm := &c.hotSlots[slot.index]
		if hm.freq < maxFreq {
			hm.freq++
		}
		off := int(slot.index) * c.pageSize
		n := int(hm.length)
		dst = ensureCap(dst, n)
		copy(dst, c.hotSlab[off:off+n])
		c.stats.HotHits++
		return dst, true, nil
	}

	// Warm compressed hit: decompress straight into caller buffer (0 allocs).
	we := &c.warmEntries[slot.index]
	n := int(we.origLen)
	dst = ensureCap(dst, n)
	comp := c.warmRing[we.offset : we.offset+we.compLen]
	if err := c.decompressInto(dst, comp, we.codec, n); err != nil {
		return dst[:0], false, err
	}
	c.stats.WarmHits++

	// Check main-queue admission on promotion without churning warm ring.
	if c.shouldPromoteFromWarm(pageID) {
		c.promoteWarmLocked(slot.index, pageID, dst)
	}
	return dst, true, nil
}

// Put inserts or replaces pageID in the cache (typically on a miss fill).
// Scan one-hit wonders are filtered cleanly by S3-FIFO + W-TinyLFU without
// evicting hot working-set pages.
func (c *CompressedCache) Put(pageID uint64, page []byte) error {
	if len(page) > c.pageSize {
		return ErrPageSize
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.sketch.add(pageID)
	if slot, found := c.lookupSlot(pageID); found {
		if slot.tier == tierHot {
			off := int(slot.index) * c.pageSize
			copy(c.hotSlab[off:off+len(page)], page)
			hm := &c.hotSlots[slot.index]
			hm.length = uint32(len(page))
			if hm.freq < maxFreq {
				hm.freq++
			}
			return nil
		}
		// Invalidate stale warm entry before re-inserting updated bytes.
		c.invalidateWarmEntryLocked(slot.index, pageID)
	}

	inGhost := c.consumeGhost(pageID)
	if inGhost {
		return c.insertHotLocked(pageID, page, queueMain)
	}
	// Admit into hot small queue if space exists or W-TinyLFU estimate beats victim.
	if c.hotUsed < c.hotCap || c.admitTinyLFU(pageID) {
		return c.insertHotLocked(pageID, page, queueSmall)
	}
	// Scan-rejected from hot: stash compressed in warm tier so repeat reads hit RAM.
	c.stats.ScanRejections++
	c.insertWarmLocked(pageID, page)
	return nil
}

// Stats returns a snapshot of cache counters and live tier occupancy.
func (c *CompressedCache) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.stats
	st.HotEntries = c.hotUsed
	st.WarmEntries = c.warmCount
	st.WarmBytesUsed = c.warmUsed
	st.WarmOrigBytes = c.warmOrigUsed
	return st
}

func (c *CompressedCache) shouldPromoteFromWarm(pageID uint64) bool {
	if c.hotUsed < c.hotCap {
		return true
	}
	if c.mainCount == 0 {
		return true
	}
	// Compare against the actual main-queue victim that promotion would displace.
	candFreq := c.sketch.estimate(pageID)
	victimFreq := c.sketch.estimate(c.hotSlots[c.mainQ[c.mainHead]].pageID)
	return candFreq > victimFreq
}

func (c *CompressedCache) admitTinyLFU(pageID uint64) bool {
	candFreq := c.sketch.estimate(pageID)
	victimIdx, ok := c.peekHotVictim()
	if !ok {
		return true
	}
	victimFreq := c.sketch.estimate(c.hotSlots[victimIdx].pageID)
	// Strict > prevents lukewarm ping-ponging between hot and warm tiers.
	return candFreq > victimFreq
}

func (c *CompressedCache) peekHotVictim() (uint32, bool) {
	if c.smallCount >= c.smallCap && c.smallCount > 0 {
		return c.smallQ[c.smallHead], true
	}
	if c.mainCount > 0 {
		return c.mainQ[c.mainHead], true
	}
	if c.smallCount > 0 {
		return c.smallQ[c.smallHead], true
	}
	return 0, false
}

func (c *CompressedCache) invalidateWarmEntryLocked(warmIdx uint32, pageID uint64) {
	we := &c.warmEntries[warmIdx]
	we.valid = 0
	c.warmUsed -= int(we.compLen)
	c.warmOrigUsed -= int(we.origLen)
	c.warmCount--
	c.removeIndex(pageID)
	c.advanceWarmTailToLive()
}

func (c *CompressedCache) promoteWarmLocked(warmIdx uint32, pageID uint64, plain []byte) {
	// Copy plain into internal promoteBuf only if needed; plain already holds uncompressed bytes.
	copy(c.promoteBuf[:len(plain)], plain)
	c.invalidateWarmEntryLocked(warmIdx, pageID)
	c.consumeGhost(pageID)
	c.stats.HotPromotions++
	_ = c.insertHotLocked(pageID, c.promoteBuf[:len(plain)], queueMain)
}

func (c *CompressedCache) insertHotLocked(pageID uint64, page []byte, targetQueue uint8) error {
	for c.hotUsed >= c.hotCap {
		c.evictOneHotLocked()
	}
	if targetQueue == queueSmall && c.smallCount >= c.smallCap {
		c.evictFromSmallLocked()
		for c.hotUsed >= c.hotCap {
			c.evictOneHotLocked()
		}
	}
	if targetQueue == queueMain && c.mainCount >= c.mainCap {
		c.evictFromMainLocked()
		for c.hotUsed >= c.hotCap {
			c.evictOneHotLocked()
		}
	}
	slotIdx := c.freeHot[len(c.freeHot)-1]
	c.freeHot = c.freeHot[:len(c.freeHot)-1]
	off := int(slotIdx) * c.pageSize
	copy(c.hotSlab[off:off+len(page)], page)
	c.hotSlots[slotIdx] = hotMeta{
		pageID: pageID,
		length: uint32(len(page)),
		freq:   0,
		queue:  targetQueue,
		inUse:  1,
	}
	c.hotUsed++
	if targetQueue == queueSmall {
		c.smallQ[c.smallTail] = slotIdx
		c.smallTail = (c.smallTail + 1) % c.smallCap
		c.smallCount++
	} else {
		c.mainQ[c.mainTail] = slotIdx
		c.mainTail = (c.mainTail + 1) % c.mainCap
		c.mainCount++
	}
	c.upsertIndex(pageID, slotIdx, tierHot)
	return nil
}

func (c *CompressedCache) evictOneHotLocked() {
	if c.smallCount >= c.smallCap && c.smallCount > 0 {
		c.evictFromSmallLocked()
		return
	}
	if c.mainCount > 0 {
		c.evictFromMainLocked()
		return
	}
	if c.smallCount > 0 {
		c.evictFromSmallLocked()
	}
}

func (c *CompressedCache) evictFromSmallLocked() {
	for c.smallCount > 0 {
		slotIdx := c.smallQ[c.smallHead]
		c.smallHead = (c.smallHead + 1) % c.smallCap
		c.smallCount--
		hm := &c.hotSlots[slotIdx]
		if hm.freq > 0 {
			if c.mainCount >= c.mainCap {
				// Main is full; make room in main first so promoted hot item stays hot.
				c.evictFromMainLocked()
			}
			hm.freq = 0
			hm.queue = queueMain
			c.mainQ[c.mainTail] = slotIdx
			c.mainTail = (c.mainTail + 1) % c.mainCap
			c.mainCount++
			continue
		}
		// Demote zero-hit small entry to ghost + warm compressed tier.
		c.pushGhost(hm.pageID)
		c.demoteHotSlotToWarm(slotIdx)
		return
	}
}

func (c *CompressedCache) evictFromMainLocked() {
	for c.mainCount > 0 {
		slotIdx := c.mainQ[c.mainHead]
		c.mainHead = (c.mainHead + 1) % c.mainCap
		c.mainCount--
		hm := &c.hotSlots[slotIdx]
		if hm.freq > 0 {
			hm.freq--
			c.mainQ[c.mainTail] = slotIdx
			c.mainTail = (c.mainTail + 1) % c.mainCap
			c.mainCount++
			continue
		}
		c.demoteHotSlotToWarm(slotIdx)
		return
	}
}

func (c *CompressedCache) demoteHotSlotToWarm(slotIdx uint32) {
	hm := &c.hotSlots[slotIdx]
	pageID := hm.pageID
	off := int(slotIdx) * c.pageSize
	page := c.hotSlab[off : off+int(hm.length)]
	c.removeIndex(pageID)
	hm.inUse = 0
	hm.freq = 0
	c.hotUsed--
	c.freeHot = append(c.freeHot, slotIdx)
	c.stats.WarmDemotions++
	c.insertWarmLocked(pageID, page)
}

func (c *CompressedCache) resetWarmRing() {
	c.warmHead = 0
	c.warmTail = 0
	c.warmUsed = 0
	c.warmOrigUsed = 0
	c.warmSlotHead = 0
	c.warmSlotTail = 0
	c.warmSlotsUsed = 0
	c.warmCount = 0
}

func (c *CompressedCache) advanceWarmTailToLive() {
	for c.warmSlotsUsed > 0 && c.warmEntries[c.warmSlotTail].valid == 0 {
		c.warmSlotTail = (c.warmSlotTail + 1) % c.warmEntryCap
		c.warmSlotsUsed--
	}
	if c.warmCount == 0 {
		c.resetWarmRing()
		return
	}
	c.warmTail = int(c.warmEntries[c.warmSlotTail].offset)
}

func (c *CompressedCache) insertWarmLocked(pageID uint64, page []byte) {
	if len(page) <= minSavingsBytes || len(c.warmRing) == 0 {
		return
	}
	comp, codecUsed, ok := c.compressBest(page)
	if !ok || len(comp) > len(c.warmRing) {
		c.stats.Incompressible++
		return
	}
	compLen := len(comp)

	// Reclaim any dead prefix at warmSlotTail and ensure a free metadata slot.
	c.advanceWarmTailToLive()
	for c.warmSlotsUsed >= c.warmEntryCap {
		c.evictOldestWarmLocked()
	}

	// Ensure contiguous space in circular warmRing.
	if c.warmCount == 0 {
		c.resetWarmRing()
	} else {
		if c.warmHead+compLen > len(c.warmRing) {
			// Evict all live entries spanning [warmHead .. end) so warmHead wraps cleanly to 0.
			for c.warmCount > 0 && c.warmTail >= c.warmHead {
				c.evictOldestWarmLocked()
			}
			c.warmHead = 0
		}
		// Evict tail entries overlapping [warmHead, warmHead+compLen).
		for c.warmCount > 0 && c.warmTail >= c.warmHead && c.warmTail < c.warmHead+compLen {
			c.evictOldestWarmLocked()
		}
		if c.warmCount == 0 {
			c.resetWarmRing()
		}
	}

	copy(c.warmRing[c.warmHead:c.warmHead+compLen], comp)
	slot := uint32(c.warmSlotHead)
	c.warmEntries[slot] = warmEntry{
		pageID:  pageID,
		offset:  uint32(c.warmHead),
		compLen: uint32(compLen),
		origLen: uint32(len(page)),
		codec:   codecUsed,
		valid:   1,
	}
	c.warmHead += compLen
	c.warmSlotHead = (c.warmSlotHead + 1) % c.warmEntryCap
	c.warmSlotsUsed++
	c.warmUsed += compLen
	c.warmOrigUsed += len(page)
	c.warmCount++
	c.upsertIndex(pageID, slot, tierWarm)
}

func (c *CompressedCache) evictOldestWarmLocked() {
	c.advanceWarmTailToLive()
	if c.warmCount == 0 {
		return
	}
	we := &c.warmEntries[c.warmSlotTail]
	c.warmSlotTail = (c.warmSlotTail + 1) % c.warmEntryCap
	c.warmSlotsUsed--
	we.valid = 0
	c.warmUsed -= int(we.compLen)
	c.warmOrigUsed -= int(we.origLen)
	c.warmCount--
	c.removeIndex(we.pageID)
	c.stats.WarmEvictions++
	c.advanceWarmTailToLive()
}

func (c *CompressedCache) compressBest(src []byte) ([]byte, uint8, bool) {
	maxKeep := len(src) - minSavingsBytes
	if maxKeep <= 0 {
		return nil, 0, false
	}
	var best []byte
	var bestCodec uint8

	if c.codec == CodecAuto || c.codec == CodecLZ4 {
		n, err := c.lz4Comp.CompressBlock(src, c.compBuf)
		if err == nil && n > 0 && n <= maxKeep {
			best = c.compBuf[:n]
			bestCodec = warmCodecLZ4
		}
	}
	if c.codec == CodecAuto || c.codec == CodecRANS {
		out, _, err := storeio.EncodeRANSInto(c.ransBuf[:0], src, &c.ransScr)
		if err == nil {
			c.ransBuf = out
			if len(out) <= maxKeep && (best == nil || len(out) < len(best)) {
				best = out
				bestCodec = warmCodecRANS
			}
		}
	}
	return best, bestCodec, best != nil
}

func (c *CompressedCache) decompressInto(dst, comp []byte, codec uint8, origLen int) error {
	switch codec {
	case warmCodecLZ4:
		n, err := lz4.UncompressBlock(comp, dst[:origLen])
		if err != nil || n != origLen {
			return ErrCorruptEntry
		}
		return nil
	case warmCodecRANS:
		out, _, err := storeio.DecodeRANSInto(dst[:0], comp, origLen, &c.ransScr)
		if err != nil || len(out) != origLen {
			return ErrCorruptEntry
		}
		return nil
	default:
		return ErrCorruptEntry
	}
}

// Open-addressed index with backward-shift deletion (zero tombstones).
func (c *CompressedCache) lookupSlot(pageID uint64) (tableSlot, bool) {
	pos := mixHash(pageID) & c.indexMask
	for {
		s := c.index[pos]
		if s.tier == tierEmpty {
			return tableSlot{}, false
		}
		if s.pageID == pageID {
			return s, true
		}
		pos = (pos + 1) & c.indexMask
	}
}

func (c *CompressedCache) upsertIndex(pageID uint64, idx uint32, tier uint8) {
	pos := mixHash(pageID) & c.indexMask
	for {
		s := c.index[pos]
		if s.tier == tierEmpty || s.pageID == pageID {
			c.index[pos] = tableSlot{pageID: pageID, index: idx, tier: tier}
			return
		}
		pos = (pos + 1) & c.indexMask
	}
}

func (c *CompressedCache) removeIndex(pageID uint64) {
	pos := mixHash(pageID) & c.indexMask
	for {
		s := c.index[pos]
		if s.tier == tierEmpty {
			return
		}
		if s.pageID == pageID {
			break
		}
		pos = (pos + 1) & c.indexMask
	}
	// Backward-shift subsequent entries belonging to the displaced probe chain.
	empty := pos
	cur := (pos + 1) & c.indexMask
	for {
		s := c.index[cur]
		if s.tier == tierEmpty {
			c.index[empty] = tableSlot{}
			return
		}
		ideal := mixHash(s.pageID) & c.indexMask
		if (empty-ideal)&c.indexMask < (cur-ideal)&c.indexMask {
			c.index[empty] = s
			empty = cur
		}
		cur = (cur + 1) & c.indexMask
	}
}

func (c *CompressedCache) pushGhost(pageID uint64) {
	idx := c.ghostHead
	c.ghostRing[idx] = pageID
	c.ghostValid[idx>>6] |= uint64(1) << uint(idx&63)
	c.ghostHead = (idx + 1) & int(c.ghostMask)
	if c.ghostUsed < len(c.ghostRing) {
		c.ghostUsed++
	}
}

func (c *CompressedCache) consumeGhost(pageID uint64) bool {
	if c.ghostUsed == 0 {
		return false
	}
	words := (c.ghostUsed + 63) >> 6
	for wi := range words {
		w := c.ghostValid[wi]
		if w == 0 {
			continue
		}
		base := wi << 6
		for w != 0 {
			b := bits.TrailingZeros64(w)
			idx := base + b
			if idx >= c.ghostUsed {
				return false
			}
			if c.ghostRing[idx] == pageID {
				c.ghostValid[wi] &^= uint64(1) << uint(b)
				return true
			}
			w &= w - 1
		}
	}
	return false
}

func ensureCap(dst []byte, n int) []byte {
	if cap(dst) < n {
		return make([]byte, n)
	}
	return dst[:n]
}
