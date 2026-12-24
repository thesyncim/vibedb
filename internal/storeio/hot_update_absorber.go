package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	vhaMagic0     = 'V'
	vhaMagic1     = 'H'
	vhaMagic2     = 'A'
	vhaMagic3     = '1'
	vhaVersion    = 1
	vhaHeaderLen  = 32
	vhaEntryLen   = 32
	vhaTrailerLen = 4

	slotEmpty    uint8 = 0
	slotOccupied uint8 = 1

	defaultHotThreshold uint8  = 2
	defaultMaxProbe     uint8  = 16
	defaultAgeEvery     uint32 = 1 << 16
)

var vhaCRCTable = crc32c.Table

// ErrHotAbsorberCorrupt reports a truncated, malformed, overflowed, or
// checksum-failed VHA1 checkpoint frame.
var ErrHotAbsorberCorrupt = errors.New("storeio: corrupt VHA1 hot update absorber")

// ErrHotAbsorberConfig reports an invalid absorber configuration.
var ErrHotAbsorberConfig = errors.New("storeio: invalid hot update absorber config")

// AbsorbOutcome classifies the synchronous result of one Put call.
type AbsorbOutcome uint8

const (
	// AbsorbBypass indicates the key was cold (below HotThreshold) and bypassed
	// the ring so sequential/bulk writes never pollute hot slots.
	AbsorbBypass AbsorbOutcome = iota
	// AbsorbInserted indicates a newly-hot key claimed an empty slot.
	AbsorbInserted
	// AbsorbCoalesced indicates an overwrite mutated an existing hot slot in
	// place with zero leaf writes and zero tombstones.
	AbsorbCoalesced
	// AbsorbEvictedAndInserted indicates the probe window was full, one cold
	// victim's single coalesced value was flushed inline, and the new hot key
	// took its slot.
	AbsorbEvictedAndInserted
)

// HotAbsorberConfig configures the L2-resident coalescing ring and 4-bit
// Count-Min hotness sketch.
type HotAbsorberConfig struct {
	// Slots is the ring capacity (rounded up to a power of two; default 4096).
	Slots int
	// SketchBytes is the packed 4-bit nibble sketch size (2 counters/byte,
	// rounded up to a power of two; default 4096 bytes = 8192 counters).
	SketchBytes int
	// HotThreshold is the minimum post-increment 4-bit sketch estimate required
	// to admit a key into the ring (1..15; default 2).
	HotThreshold uint8
	// MaxProbe bounds linear probe / clock-eviction distance (1..64; default 16).
	MaxProbe uint8
	// AgeEvery halves all 4-bit sketch counters after this many updates (default 65536).
	AgeEvery uint32
}

func (c HotAbsorberConfig) normalized() (HotAbsorberConfig, error) {
	if c.Slots <= 0 {
		c.Slots = 4096
	}
	c.Slots = nextPow2Int(c.Slots)
	if c.Slots < 16 || c.Slots > (1<<24) {
		return c, ErrHotAbsorberConfig
	}
	if c.SketchBytes <= 0 {
		c.SketchBytes = 4096
	}
	c.SketchBytes = nextPow2Int(c.SketchBytes)
	if c.SketchBytes < 16 || c.SketchBytes > (1<<22) {
		return c, ErrHotAbsorberConfig
	}
	if c.HotThreshold == 0 {
		c.HotThreshold = defaultHotThreshold
	}
	if c.HotThreshold > 15 {
		return c, ErrHotAbsorberConfig
	}
	if c.MaxProbe == 0 {
		c.MaxProbe = defaultMaxProbe
	}
	if c.MaxProbe > 64 || int(c.MaxProbe) > c.Slots {
		c.MaxProbe = uint8(min(int(c.MaxProbe), c.Slots))
		if c.MaxProbe == 0 || c.MaxProbe > 64 {
			return c, ErrHotAbsorberConfig
		}
	}
	if c.AgeEvery == 0 {
		c.AgeEvery = defaultAgeEvery
	}
	return c, nil
}

// HotAbsorberStats records cumulative absorption and bypass counts.
type HotAbsorberStats struct {
	Coalesced uint64
	Inserted  uint64
	Evicted   uint64
	Bypassed  uint64
	Flushed   uint64
}

// absorberSlot stores one coalesced hot key update with zero GC pointers.
type absorberSlot struct {
	key   uint64
	value uint64
	txID  uint64
	hits  uint32
	state uint8
	hot   uint8
}

// HotUpdateAbsorber is a pointer-free, L2-resident open-addressed coalescing
// write-absorption ring paired with an inline 4-bit hotness sketch.
//
// Hot key overwrites mutate their existing slot in place with zero leaf writes,
// zero tombstones, and zero heap allocations, flushing only the single final
// coalesced value inline on eviction or FlushAll. Cold and sequential writes
// fail the hotness gate and bypass the ring so bulk loads stay fast and never
// evict hot keys.
//
// Invariants:
//   - Zero background goroutines are ever spawned.
//   - len(slots) and len(sketch) are powers of two.
//   - occupied equals the exact count of slots with state == slotOccupied.
//   - No two occupied slots share the same key.
//
// Thread-safety: single-writer / externally synchronized mutation. Readers
// calling Get concurrently with Put/FlushAll must hold the caller's lock.
type HotUpdateAbsorber struct {
	cfg        HotAbsorberConfig
	slots      []absorberSlot
	slotMask   uint64
	sketch     []byte
	sketchMask uint64
	sketchOps  uint32
	occupied   int
	stats      HotAbsorberStats
}

// EvictFunc receives a single coalesced hot update flushed synchronously on
// slot eviction or FlushAll.
type EvictFunc func(key, value, txID uint64) error

// NewHotUpdateAbsorber allocates an absorber with cfg.
func NewHotUpdateAbsorber(cfg HotAbsorberConfig) (*HotUpdateAbsorber, error) {
	norm, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	return &HotUpdateAbsorber{
		cfg:        norm,
		slots:      make([]absorberSlot, norm.Slots),
		slotMask:   uint64(norm.Slots - 1),
		sketch:     make([]byte, norm.SketchBytes),
		sketchMask: uint64(norm.SketchBytes*2 - 1),
	}, nil
}

// Reset clears all slots, hotness counters, and stats while retaining capacity.
func (a *HotUpdateAbsorber) Reset() {
	clear(a.slots)
	clear(a.sketch)
	a.sketchOps = 0
	a.occupied = 0
	a.stats = HotAbsorberStats{}
}

// Occupied returns the number of live coalesced keys currently held in the ring.
func (a *HotUpdateAbsorber) Occupied() int { return a.occupied }

// Stats returns cumulative absorption metrics.
func (a *HotUpdateAbsorber) Stats() HotAbsorberStats { return a.stats }

// Get looks up key in the ring. Returns (value, txID, true) on hit and refreshes
// its clock bit so frequently read hot keys resist eviction. Zero allocs warm.
func (a *HotUpdateAbsorber) Get(key uint64) (uint64, uint64, bool) {
	base := mixKey64(key) & a.slotMask
	maxProbe := uint64(a.cfg.MaxProbe)
	for p := range maxProbe {
		s := &a.slots[(base+p)&a.slotMask]
		if s.state == slotOccupied && s.key == key {
			s.hot = 1
			return s.value, s.txID, true
		}
	}
	return 0, 0, false
}

// Put absorbs a write (key, value, txID) synchronously:
//   - If key is already in the ring: mutates in place (AbsorbCoalesced).
//   - Else if 4-bit hotness estimate < HotThreshold: returns AbsorbBypass so
//     the caller writes directly to storage without polluting the ring.
//   - Else installs key into an empty slot in the probe window, or evicts the
//     coldest slot in the probe window via clock second-chance and invokes
//     evict synchronously with the victim's single coalesced final value.
//
// Warm calls perform 0 B/op, 0 allocs/op.
func (a *HotUpdateAbsorber) Put(key, value, txID uint64, evict EvictFunc) (AbsorbOutcome, error) {
	h := mixKey64(key)
	base := h & a.slotMask
	maxProbe := uint64(a.cfg.MaxProbe)

	firstEmpty := int(-1)
	for p := range maxProbe {
		idx := int((base + p) & a.slotMask)
		s := &a.slots[idx]
		if s.state == slotOccupied {
			if s.key == key {
				s.value = value
				s.txID = txID
				s.hits++
				s.hot = 1
				a.stats.Coalesced++
				return AbsorbCoalesced, nil
			}
			continue
		}
		if firstEmpty < 0 {
			firstEmpty = idx
		}
	}

	// Update 4-bit Count-Min sketch and gate admission to filter cold writes.
	est := a.sketchIncAndEstimate(h)
	if est < a.cfg.HotThreshold {
		a.stats.Bypassed++
		return AbsorbBypass, nil
	}

	if firstEmpty >= 0 {
		a.slots[firstEmpty] = absorberSlot{
			key:   key,
			value: value,
			txID:  txID,
			hits:  1,
			state: slotOccupied,
			hot:   1,
		}
		a.occupied++
		a.stats.Inserted++
		return AbsorbInserted, nil
	}

	// Probe window is full: clock second-chance eviction inside window.
	victim := a.selectVictim(base, maxProbe)
	v := a.slots[victim]
	if evict != nil {
		if err := evict(v.key, v.value, v.txID); err != nil {
			return AbsorbBypass, err
		}
	}
	a.slots[victim] = absorberSlot{
		key:   key,
		value: value,
		txID:  txID,
		hits:  1,
		state: slotOccupied,
		hot:   1,
	}
	a.stats.Evicted++
	a.stats.Flushed++
	return AbsorbEvictedAndInserted, nil
}

// FlushAll synchronously emits every occupied coalesced entry via evict in
// ascending slot order and clears the ring while preserving capacity.
func (a *HotUpdateAbsorber) FlushAll(evict EvictFunc) (int, error) {
	flushed := 0
	for i := range a.slots {
		s := &a.slots[i]
		if s.state != slotOccupied {
			continue
		}
		if evict != nil {
			if err := evict(s.key, s.value, s.txID); err != nil {
				return flushed, err
			}
		}
		*s = absorberSlot{}
		a.occupied--
		a.stats.Flushed++
		flushed++
	}
	return flushed, nil
}

func (a *HotUpdateAbsorber) selectVictim(base, maxProbe uint64) int {
	// Pass 1: look for a cold slot (hot == 0), clearing hot bits on the way.
	for p := range maxProbe {
		idx := int((base + p) & a.slotMask)
		s := &a.slots[idx]
		if s.hot == 0 {
			return idx
		}
		s.hot = 0
	}
	// Pass 2: all were hot; pick lowest hit count to keep hottest keys pinned.
	bestIdx := int(base)
	bestHits := a.slots[bestIdx].hits
	for p := uint64(1); p < maxProbe; p++ {
		idx := int((base + p) & a.slotMask)
		if a.slots[idx].hits < bestHits {
			bestHits = a.slots[idx].hits
			bestIdx = idx
		}
	}
	return bestIdx
}

func (a *HotUpdateAbsorber) sketchIncAndEstimate(h uint64) uint8 {
	a.sketchOps++
	if a.sketchOps >= a.cfg.AgeEvery {
		a.ageSketch()
		a.sketchOps = 0
	}
	h1 := h
	h2 := mixKey64(h ^ 0x9e3779b97f4a7c15)
	minEst := uint8(15)
	for i := range uint64(4) {
		pos := (h1 + i*h2) & a.sketchMask
		bIdx := pos >> 1
		shift := uint((pos & 1) << 2)
		b := a.sketch[bIdx]
		cnt := (b >> shift) & 0x0f
		if cnt < 15 {
			cnt++
			a.sketch[bIdx] = (b &^ (0x0f << shift)) | (cnt << shift)
		}
		if cnt < minEst {
			minEst = cnt
		}
	}
	return minEst
}

func (a *HotUpdateAbsorber) ageSketch() {
	for i, b := range a.sketch {
		// Halve both 4-bit counters in parallel with zero cross-nibble bleed.
		a.sketch[i] = (b >> 1) & 0x77
	}
}

// MarshalAppend encodes a into canonical VHA1 binary format protected by a
// Castagnoli CRC32C trailer for crash-safe checkpointing.
func (a *HotUpdateAbsorber) MarshalAppend(dst []byte) ([]byte, error) {
	if a == nil {
		return dst, ErrHotAbsorberCorrupt
	}
	start := len(dst)
	total := vhaHeaderLen + a.occupied*vhaEntryLen + len(a.sketch) + vhaTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = vhaMagic0, vhaMagic1, vhaMagic2, vhaMagic3
	buf[4] = vhaVersion
	buf[5] = a.cfg.HotThreshold
	buf[6] = a.cfg.MaxProbe
	buf[7] = 0
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(a.slots)))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(a.occupied))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(a.sketch)))
	binary.LittleEndian.PutUint32(buf[20:24], a.cfg.AgeEvery)
	binary.LittleEndian.PutUint32(buf[24:28], a.sketchOps)
	binary.LittleEndian.PutUint32(buf[28:32], 0)

	pos := vhaHeaderLen
	written := 0
	for i := range a.slots {
		s := &a.slots[i]
		if s.state != slotOccupied {
			continue
		}
		if written >= a.occupied {
			return dst[:start], ErrHotAbsorberCorrupt
		}
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(i))
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], s.hits)
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], s.key)
		binary.LittleEndian.PutUint64(buf[pos+16:pos+24], s.value)
		binary.LittleEndian.PutUint64(buf[pos+24:pos+32], s.txID)
		pos += vhaEntryLen
		written++
	}
	if written != a.occupied {
		return dst[:start], ErrHotAbsorberCorrupt
	}
	copy(buf[pos:pos+len(a.sketch)], a.sketch)
	pos += len(a.sketch)
	crc := crc32.Checksum(buf[:pos], vhaCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// UnmarshalHotAbsorberInto decodes and verifies a VHA1 frame into dst, reusing
// existing backing slices for 0 B/op, 0 allocs/op on warm calls. Fails closed
// with ErrHotAbsorberCorrupt on any corruption.
func UnmarshalHotAbsorberInto(src []byte, dst *HotUpdateAbsorber) error {
	if dst == nil || len(src) < vhaHeaderLen+vhaTrailerLen {
		return ErrHotAbsorberCorrupt
	}
	if src[0] != vhaMagic0 || src[1] != vhaMagic1 || src[2] != vhaMagic2 || src[3] != vhaMagic3 {
		return ErrHotAbsorberCorrupt
	}
	if src[4] != vhaVersion || src[7] != 0 {
		return ErrHotAbsorberCorrupt
	}
	crcOff := len(src) - vhaTrailerLen
	if crc32.Checksum(src[:crcOff], vhaCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrHotAbsorberCorrupt
	}
	hotThreshold := src[5]
	maxProbe := src[6]
	slotCount := uint64(binary.LittleEndian.Uint32(src[8:12]))
	occCount := uint64(binary.LittleEndian.Uint32(src[12:16]))
	sketchLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	ageEvery := binary.LittleEndian.Uint32(src[20:24])
	sketchOps := binary.LittleEndian.Uint32(src[24:28])
	if binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return ErrHotAbsorberCorrupt
	}
	if hotThreshold == 0 || hotThreshold > 15 || maxProbe == 0 || maxProbe > 64 {
		return ErrHotAbsorberCorrupt
	}
	if slotCount < 16 || slotCount&(slotCount-1) != 0 || sketchLen < 16 || sketchLen&(sketchLen-1) != 0 {
		return ErrHotAbsorberCorrupt
	}
	if occCount > slotCount || uint64(maxProbe) > slotCount || ageEvery == 0 {
		return ErrHotAbsorberCorrupt
	}
	need := uint64(vhaHeaderLen) + occCount*vhaEntryLen + sketchLen + uint64(vhaTrailerLen)
	if need != uint64(len(src)) {
		return ErrHotAbsorberCorrupt
	}

	if cap(dst.slots) < int(slotCount) {
		dst.slots = make([]absorberSlot, slotCount)
	} else {
		dst.slots = dst.slots[:slotCount]
		clear(dst.slots)
	}
	if cap(dst.sketch) < int(sketchLen) {
		dst.sketch = make([]byte, sketchLen)
	} else {
		dst.sketch = dst.sketch[:sketchLen]
	}
	dst.cfg = HotAbsorberConfig{
		Slots:        int(slotCount),
		SketchBytes:  int(sketchLen),
		HotThreshold: hotThreshold,
		MaxProbe:     maxProbe,
		AgeEvery:     ageEvery,
	}
	dst.slotMask = slotCount - 1
	dst.sketchMask = sketchLen*2 - 1
	dst.sketchOps = sketchOps
	dst.occupied = int(occCount)
	dst.stats = HotAbsorberStats{}

	pos := vhaHeaderLen
	var prevIdx uint64
	for i := range int(occCount) {
		idx := uint64(binary.LittleEndian.Uint32(src[pos : pos+4]))
		hits := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		key := binary.LittleEndian.Uint64(src[pos+8 : pos+16])
		val := binary.LittleEndian.Uint64(src[pos+16 : pos+24])
		txID := binary.LittleEndian.Uint64(src[pos+24 : pos+32])
		pos += vhaEntryLen
		if idx >= slotCount || (i > 0 && idx <= prevIdx) {
			return ErrHotAbsorberCorrupt
		}
		prevIdx = idx
		dst.slots[idx] = absorberSlot{
			key:   key,
			value: val,
			txID:  txID,
			hits:  hits,
			state: slotOccupied,
			hot:   1,
		}
	}
	copy(dst.sketch, src[pos:pos+int(sketchLen)])
	return nil
}

func mixKey64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func nextPow2Int(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}
