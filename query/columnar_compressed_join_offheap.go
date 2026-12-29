package query

import (
	"encoding/binary"
	"math/bits"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibemem"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// defaultJoinOffHeapMaxScratchBytes caps any single pooled scratch instance's
	// high-water off-heap footprint. Oversized outliers are dropped on release
	// instead of being retained in memlife.Pool.
	defaultJoinOffHeapMaxScratchBytes = 1 << 20
	// defaultJoinOffHeapMaxPoolBytes caps aggregate live off-heap bytes managed
	// by defaultCompressedJoinOffHeapPool. Overflow falls back cleanly to Go
	// heap slices so concurrent probes never fail.
	defaultJoinOffHeapMaxPoolBytes = 16 << 20

	joinOffHeapMinBufBytes   = 64
	joinOffHeapPairBytes     = 8  // BuildRow(uint32) + ProbeRow(uint32)
	joinOffHeapHashSlotBytes = 16 // hash(uint64) + valPlus1(uint32) + pad(uint32)
	joinOffHeapHashSlotShift = 4
	joinOffHeapHashMinSlots  = 16
)

// defaultCompressedJoinOffHeapPool backs hot compressed-join probe scratch
// buffers with vibemem.Allocator off-heap leases and memlife.Pool reuse.
// Zero raw sync.Pool, zero unsafe, zero CGO.
var defaultCompressedJoinOffHeapPool = newCompressedJoinOffHeapPool(
	defaultJoinOffHeapMaxScratchBytes,
	defaultJoinOffHeapMaxPoolBytes,
)

// compressedJoinOffHeapPool owns a bounded vibemem.Allocator and a typed
// memlife.Pool of joinOffHeapScratch instances. All active leases are released
// deterministically on return to the pool so GC eviction of sync.Pool entries
// inside memlife.Pool can never leak off-heap memory.
type compressedJoinOffHeapPool struct {
	alloc           *vibemem.Allocator
	pool            memlife.Pool[joinOffHeapScratch]
	tag             memlife.Tag
	maxScratchBytes int
	maxPoolBytes    int64

	liveBytes atomic.Int64
	acquires  atomic.Uint64
	releases  atomic.Uint64
	dropped   atomic.Uint64
}

func newCompressedJoinOffHeapPool(maxScratchBytes int, maxPoolBytes int64, opts ...vibemem.Option) *compressedJoinOffHeapPool {
	if maxScratchBytes <= 0 {
		maxScratchBytes = defaultJoinOffHeapMaxScratchBytes
	}
	if maxPoolBytes < 0 {
		maxPoolBytes = 0
	}
	p := &compressedJoinOffHeapPool{
		alloc:           vibemem.New(opts...),
		tag:             memlife.TagQueryScratch,
		maxScratchBytes: maxScratchBytes,
		maxPoolBytes:    maxPoolBytes,
	}
	p.pool = memlife.NewPool(func() *joinOffHeapScratch {
		return &joinOffHeapScratch{}
	}, p.resetForPool)
	return p
}

func (p *compressedJoinOffHeapPool) resetForPool(s *joinOffHeapScratch) bool {
	highWater := s.highWaterBytes()
	s.Release()
	s.owner = nil
	s.alloc = nil
	s.shard = -1
	s.released = true
	if highWater > p.maxScratchBytes {
		p.dropped.Add(1)
		return false
	}
	s.highWater = 0
	return true
}

func (p *compressedJoinOffHeapPool) acquire(shard int) *joinOffHeapScratch {
	s := p.pool.Get()
	s.owner = p
	s.alloc = p.alloc
	s.shard = shard
	s.released = false
	s.highWater = 0
	p.acquires.Add(1)
	return s
}

func (p *compressedJoinOffHeapPool) release(s *joinOffHeapScratch) {
	if s == nil || s.released {
		return
	}
	p.releases.Add(1)
	p.pool.Put(s)
}

func (p *compressedJoinOffHeapPool) tryReserve(delta int64) bool {
	if delta <= 0 {
		return true
	}
	if p.maxPoolBytes <= 0 {
		p.liveBytes.Add(delta)
		return true
	}
	for {
		cur := p.liveBytes.Load()
		if cur+delta > p.maxPoolBytes {
			return false
		}
		if p.liveBytes.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func (p *compressedJoinOffHeapPool) releaseBytes(n int64) {
	if n > 0 {
		p.liveBytes.Add(-n)
	}
}

// Stats returns the underlying vibemem.Allocator lifecycle counters.
func (p *compressedJoinOffHeapPool) Stats() vibemem.Stats {
	if p == nil {
		return vibemem.Stats{}
	}
	return p.alloc.Stats()
}

// Close releases all backing OS mappings in the pool's vibemem.Allocator.
// Safe to call in tests (including under -tags memguard).
func (p *compressedJoinOffHeapPool) Close() error {
	if p == nil {
		return nil
	}
	return p.alloc.Close()
}

func acquireJoinScratch() *joinOffHeapScratch {
	return defaultCompressedJoinOffHeapPool.acquire(-1)
}

func acquireJoinScratchShard(shard int) *joinOffHeapScratch {
	return defaultCompressedJoinOffHeapPool.acquire(shard)
}

func releaseJoinScratch(s *joinOffHeapScratch) {
	if s == nil || s.released {
		return
	}
	if s.owner != nil {
		s.owner.release(s)
		return
	}
	s.Release()
}

// joinOffHeapScratch owns off-heap scratch buffers scoped to a single join
// probe (or reused across iterations via Reset before a final Release).
// Zero unsafe, zero Go-heap retention for hot buffers.
type joinOffHeapScratch struct {
	owner     *compressedJoinOffHeapPool
	alloc     *vibemem.Allocator
	shard     int
	released  bool
	highWater int

	byteBuf    joinOffHeapBuf
	dimIndices joinOffHeapU32Buf
	sortIdx    joinOffHeapU32Buf
	sortDim    joinOffHeapU32Buf
	pairBuf    joinOffHeapBuf
	bitset     joinOffHeapBitset
	hashTab    joinOffHeapHashTable
}

func (s *joinOffHeapScratch) trackHighWater() {
	if total := s.LiveBytes(); total > s.highWater {
		s.highWater = total
	}
}

func (s *joinOffHeapScratch) highWaterBytes() int {
	return max(s.highWater, s.LiveBytes())
}

// LiveBytes returns the total live off-heap bytes currently leased by s.
func (s *joinOffHeapScratch) LiveBytes() int {
	if s == nil {
		return 0
	}
	return s.byteBuf.leasedBytes +
		s.dimIndices.buf.leasedBytes +
		s.sortIdx.buf.leasedBytes +
		s.sortDim.buf.leasedBytes +
		s.pairBuf.leasedBytes +
		s.bitset.buf.leasedBytes +
		s.hashTab.buf.leasedBytes
}

// Reset clears logical lengths and zeroes active bitset/hash table state while
// keeping live off-heap leases warm for zero-allocation reuse.
func (s *joinOffHeapScratch) Reset() {
	if s == nil {
		return
	}
	s.byteBuf.reset()
	s.dimIndices.reset()
	s.sortIdx.reset()
	s.sortDim.reset()
	s.pairBuf.reset()
	s.bitset.reset()
	s.hashTab.reset()
}

// Release idempotently frees all active off-heap leases back to the allocator
// and detaches every backing slice.
func (s *joinOffHeapScratch) Release() {
	if s == nil {
		return
	}
	s.byteBuf.release()
	s.dimIndices.release()
	s.sortIdx.release()
	s.sortDim.release()
	s.pairBuf.release()
	s.bitset.release()
	s.hashTab.release()
}

// ByteBuf returns the scratch off-heap byte buffer.
func (s *joinOffHeapScratch) ByteBuf() *joinOffHeapBuf {
	s.byteBuf.bind(s)
	return &s.byteBuf
}

// Bitset returns the scratch off-heap bitset.
func (s *joinOffHeapScratch) Bitset() *joinOffHeapBitset {
	s.bitset.buf.bind(s)
	return &s.bitset
}

// HashTable returns the scratch off-heap open-addressed hash table.
func (s *joinOffHeapScratch) HashTable() *joinOffHeapHashTable {
	s.hashTab.buf.bind(s)
	return &s.hashTab
}

func (s *joinOffHeapScratch) appendDimIndex(n int, dimIdx uint32) {
	if n <= 0 {
		return
	}
	s.dimIndices.buf.bind(s)
	s.dimIndices.appendRepeated(n, dimIdx)
}

func (s *joinOffHeapScratch) dimIndexAt(i int) uint32 {
	return s.dimIndices.get(i)
}

// sortMatches sorts matched and s.dimIndices in place by ProbeRow ascending
// using off-heap scratch buffers with zero Go-heap allocations.
func (s *joinOffHeapScratch) sortMatches(matched []columnbatch.JoinPair) {
	n := len(matched)
	if n <= 1 {
		return
	}
	sorted := true
	for i := 1; i < n; i++ {
		if matched[i].ProbeRow < matched[i-1].ProbeRow {
			sorted = false
			break
		}
	}
	if sorted {
		return
	}

	s.sortIdx.buf.bind(s)
	s.sortIdx.resize(n)
	for i := range n {
		s.sortIdx.set(i, uint32(i))
	}
	sortJoinMatchIdx(&s.sortIdx, matched, 0, n-1)

	s.pairBuf.bind(s)
	s.pairBuf.setLen(n * joinOffHeapPairBytes)
	pairBytes := s.pairBuf.bytes()
	s.sortDim.buf.bind(s)
	s.sortDim.resize(n)
	for i := range n {
		orig := int(s.sortIdx.get(i))
		off := i * joinOffHeapPairBytes
		binary.LittleEndian.PutUint32(pairBytes[off:off+4], matched[orig].BuildRow)
		binary.LittleEndian.PutUint32(pairBytes[off+4:off+8], matched[orig].ProbeRow)
		s.sortDim.set(i, s.dimIndices.get(orig))
	}
	for i := range n {
		off := i * joinOffHeapPairBytes
		matched[i] = columnbatch.JoinPair{
			BuildRow: binary.LittleEndian.Uint32(pairBytes[off : off+4]),
			ProbeRow: binary.LittleEndian.Uint32(pairBytes[off+4 : off+8]),
		}
		s.dimIndices.set(i, s.sortDim.get(i))
	}
}

func sortJoinMatchIdx(idx *joinOffHeapU32Buf, matched []columnbatch.JoinPair, lo, hi int) {
	for lo < hi {
		if hi-lo <= 16 {
			for i := lo + 1; i <= hi; i++ {
				keyIdx := idx.get(i)
				keyRow := matched[keyIdx].ProbeRow
				j := i - 1
				for j >= lo {
					curIdx := idx.get(j)
					curRow := matched[curIdx].ProbeRow
					if curRow < keyRow || (curRow == keyRow && curIdx < keyIdx) {
						break
					}
					idx.set(j+1, curIdx)
					j--
				}
				idx.set(j+1, keyIdx)
			}
			return
		}
		mid := lo + (hi-lo)/2
		a, b, c := idx.get(lo), idx.get(mid), idx.get(hi)
		if joinIdxLess(matched, b, a) {
			idx.swap(lo, mid)
			a, b = b, a
		}
		if joinIdxLess(matched, c, b) {
			idx.swap(mid, hi)
			b, c = c, b
			if joinIdxLess(matched, b, a) {
				idx.swap(lo, mid)
				b = a
			}
		}
		pivot := b
		i, j := lo, hi
		for {
			for joinIdxLess(matched, idx.get(i), pivot) {
				i++
			}
			for joinIdxLess(matched, pivot, idx.get(j)) {
				j--
			}
			if i >= j {
				break
			}
			idx.swap(i, j)
			i++
			j--
		}
		if j-lo < hi-j {
			sortJoinMatchIdx(idx, matched, lo, j)
			lo = j + 1
		} else {
			sortJoinMatchIdx(idx, matched, j+1, hi)
			hi = j
		}
	}
}

func joinIdxLess(matched []columnbatch.JoinPair, a, b uint32) bool {
	pa, pb := matched[a].ProbeRow, matched[b].ProbeRow
	if pa != pb {
		return pa < pb
	}
	return a < b
}

// joinOffHeapBuf is a reusable byte buffer backed by a vibemem.Lease (with
// bounded Go-heap fallback when the pool cap is exhausted). Zero unsafe.
type joinOffHeapBuf struct {
	parent      *joinOffHeapScratch
	lease       vibemem.Lease
	data        []byte
	leasedBytes int
}

func (b *joinOffHeapBuf) bind(parent *joinOffHeapScratch) {
	b.parent = parent
}

func (b *joinOffHeapBuf) len() int {
	return len(b.data)
}

func (b *joinOffHeapBuf) bytes() []byte {
	return b.data
}

func (b *joinOffHeapBuf) isOffHeap() bool {
	return b.lease.Valid()
}

func (b *joinOffHeapBuf) reserve(need int) {
	if need <= cap(b.data) {
		return
	}
	newCap := cap(b.data) * 2
	if newCap < joinOffHeapMinBufBytes {
		newCap = joinOffHeapMinBufBytes
	}
	if newCap < need {
		newCap = need
	}
	if newCap <= vibemem.MaxSizeClassBytes {
		pow2 := 1 << bits.Len(uint(newCap-1))
		if pow2 <= vibemem.MaxSizeClassBytes {
			newCap = pow2
		}
	}
	b.realloc(newCap)
}

func (b *joinOffHeapBuf) realloc(newCap int) {
	oldLen := len(b.data)
	p := b.parent
	if p != nil && p.alloc != nil {
		var owner *compressedJoinOffHeapPool
		if p.owner != nil {
			owner = p.owner
		}
		if owner == nil || owner.tryReserve(int64(newCap)) {
			var lease vibemem.Lease
			var err error
			if p.shard >= 0 {
				lease, err = p.alloc.AcquireWithShard(p.shard, newCap)
			} else {
				lease, err = p.alloc.Acquire(newCap)
			}
			if err == nil {
				dst := lease.Bytes()
				copy(dst[:oldLen], b.data)
				b.releaseBacking()
				b.lease = lease
				b.data = dst[:oldLen:len(dst)]
				b.leasedBytes = len(dst)
				if owner != nil {
					memlife.AddLive(owner.tag, uint64(b.leasedBytes))
				}
				p.trackHighWater()
				return
			}
			if owner != nil {
				owner.releaseBytes(int64(newCap))
			}
		}
	}
	// Clean bounded fallback if allocator is nil/closed or pool budget is full.
	dst := make([]byte, oldLen, newCap)
	copy(dst, b.data)
	b.releaseBacking()
	b.data = dst
}

func (b *joinOffHeapBuf) setLen(n int) {
	if n < 0 {
		n = 0
	}
	if n > cap(b.data) {
		b.reserve(n)
	}
	b.data = b.data[:n]
}

func (b *joinOffHeapBuf) appendBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	start := len(b.data)
	end := start + len(src)
	if end > cap(b.data) {
		b.reserve(end)
	}
	b.data = b.data[:end]
	copy(b.data[start:end], src)
	return b.data[start:end:end]
}

func (b *joinOffHeapBuf) reset() {
	b.data = b.data[:0]
}

func (b *joinOffHeapBuf) releaseBacking() {
	if b.lease.Valid() {
		n := b.leasedBytes
		b.lease.Release()
		if b.parent != nil && b.parent.owner != nil && n > 0 {
			memlife.SubLive(b.parent.owner.tag, uint64(n))
			b.parent.owner.releaseBytes(int64(n))
		}
	}
	b.lease = vibemem.Lease{}
	b.leasedBytes = 0
}

func (b *joinOffHeapBuf) release() {
	b.releaseBacking()
	b.data = nil
}

// joinOffHeapU32Buf stores uint32 elements inside a joinOffHeapBuf using
// encoding/binary.LittleEndian (zero unsafe).
type joinOffHeapU32Buf struct {
	buf joinOffHeapBuf
	n   int
}

func (u *joinOffHeapU32Buf) len() int {
	return u.n
}

func (u *joinOffHeapU32Buf) resize(n int) {
	if n < 0 {
		n = 0
	}
	u.buf.setLen(n * 4)
	u.n = n
}

func (u *joinOffHeapU32Buf) appendRepeated(count int, val uint32) {
	if count <= 0 {
		return
	}
	start := u.n
	end := start + count
	u.buf.setLen(end * 4)
	raw := u.buf.bytes()
	for i := start; i < end; i++ {
		binary.LittleEndian.PutUint32(raw[i*4:i*4+4], val)
	}
	u.n = end
}

func (u *joinOffHeapU32Buf) get(i int) uint32 {
	raw := u.buf.bytes()
	off := i * 4
	return binary.LittleEndian.Uint32(raw[off : off+4])
}

func (u *joinOffHeapU32Buf) set(i int, val uint32) {
	raw := u.buf.bytes()
	off := i * 4
	binary.LittleEndian.PutUint32(raw[off:off+4], val)
}

func (u *joinOffHeapU32Buf) swap(i, j int) {
	raw := u.buf.bytes()
	oi, oj := i*4, j*4
	vi := binary.LittleEndian.Uint32(raw[oi : oi+4])
	vj := binary.LittleEndian.Uint32(raw[oj : oj+4])
	binary.LittleEndian.PutUint32(raw[oi:oi+4], vj)
	binary.LittleEndian.PutUint32(raw[oj:oj+4], vi)
}

func (u *joinOffHeapU32Buf) reset() {
	u.buf.reset()
	u.n = 0
}

func (u *joinOffHeapU32Buf) release() {
	u.buf.release()
	u.n = 0
}

// joinOffHeapBitset is a pointer-free bitset backed by a joinOffHeapBuf.
type joinOffHeapBitset struct {
	buf  joinOffHeapBuf
	bits int
}

// Init sizes the bitset to hold numBits bits and zeroes all bits.
func (bs *joinOffHeapBitset) Init(numBits int) {
	if numBits <= 0 {
		bs.bits = 0
		bs.buf.reset()
		return
	}
	nBytes := (numBits + 7) >> 3
	bs.buf.setLen(nBytes)
	clear(bs.buf.bytes())
	bs.bits = numBits
}

// Set marks bit i.
func (bs *joinOffHeapBitset) Set(i int) {
	if i < 0 || i >= bs.bits {
		return
	}
	raw := bs.buf.bytes()
	raw[i>>3] |= 1 << uint(i&7)
}

// Clear clears bit i.
func (bs *joinOffHeapBitset) Clear(i int) {
	if i < 0 || i >= bs.bits {
		return
	}
	raw := bs.buf.bytes()
	raw[i>>3] &^= 1 << uint(i&7)
}

// Has reports whether bit i is set.
func (bs *joinOffHeapBitset) Has(i int) bool {
	if i < 0 || i >= bs.bits {
		return false
	}
	raw := bs.buf.bytes()
	return raw[i>>3]&(1<<uint(i&7)) != 0
}

// Count returns the number of set bits.
func (bs *joinOffHeapBitset) Count() int {
	total := 0
	for _, b := range bs.buf.bytes() {
		total += bits.OnesCount8(b)
	}
	return total
}

func (bs *joinOffHeapBitset) reset() {
	clear(bs.buf.bytes())
	bs.bits = 0
	bs.buf.reset()
}

func (bs *joinOffHeapBitset) release() {
	bs.bits = 0
	bs.buf.release()
}

// joinOffHeapHashTable is an open-addressed linear-probing hash table whose raw
// backing bytes live in a joinOffHeapBuf (16 bytes/slot: hash uint64,
// valPlus1 uint32, pad uint32). Zero unsafe, zero Go-heap pointers.
type joinOffHeapHashTable struct {
	buf   joinOffHeapBuf
	slots int
	count int
}

// Init prepares the table for at least expected entries (50% max load factor)
// and clears all slots.
func (ht *joinOffHeapHashTable) Init(expected int) {
	needSlots := joinOffHeapHashMinSlots
	if expected > 0 {
		minForLoad := expected * 2
		if minForLoad > needSlots {
			needSlots = 1 << bits.Len(uint(minForLoad-1))
		}
	}
	ht.buf.setLen(needSlots << joinOffHeapHashSlotShift)
	clear(ht.buf.bytes())
	ht.slots = needSlots
	ht.count = 0
}

// Len returns the number of inserted entries.
func (ht *joinOffHeapHashTable) Len() int {
	return ht.count
}

// Find searches for hash and invokes match(val) on each candidate slot until
// match returns true. Returns (val, true) on match or (0, false) otherwise.
func (ht *joinOffHeapHashTable) Find(hash uint64, match func(val uint32) bool) (uint32, bool) {
	if ht.slots == 0 {
		return 0, false
	}
	raw := ht.buf.bytes()
	mask := uint64(ht.slots - 1)
	slot := hash & mask
	for {
		off := int(slot) << joinOffHeapHashSlotShift
		vp1 := binary.LittleEndian.Uint32(raw[off+8 : off+12])
		if vp1 == 0 {
			return 0, false
		}
		if binary.LittleEndian.Uint64(raw[off:off+8]) == hash {
			val := vp1 - 1
			if match == nil || match(val) {
				return val, true
			}
		}
		slot = (slot + 1) & mask
	}
}

// Insert adds (hash, val) to the table, doubling the backing off-heap lease and
// rehashing automatically when load exceeds 50%.
func (ht *joinOffHeapHashTable) Insert(hash uint64, val uint32) {
	if ht.slots == 0 {
		ht.Init(joinOffHeapHashMinSlots / 2)
	} else if (ht.count+1)*2 > ht.slots {
		ht.grow()
	}
	raw := ht.buf.bytes()
	mask := uint64(ht.slots - 1)
	slot := hash & mask
	for {
		off := int(slot) << joinOffHeapHashSlotShift
		if binary.LittleEndian.Uint32(raw[off+8:off+12]) == 0 {
			binary.LittleEndian.PutUint64(raw[off:off+8], hash)
			binary.LittleEndian.PutUint32(raw[off+8:off+12], val+1)
			ht.count++
			return
		}
		slot = (slot + 1) & mask
	}
}

func (ht *joinOffHeapHashTable) grow() {
	oldSlots := ht.slots
	oldBytes := oldSlots << joinOffHeapHashSlotShift
	newSlots := oldSlots * 2
	newBytes := newSlots << joinOffHeapHashSlotShift

	// Allocate new off-heap storage via a temporary buffer, rehash, and swap.
	var next joinOffHeapBuf
	next.bind(ht.buf.parent)
	next.setLen(newBytes)
	dst := next.bytes()
	clear(dst)

	src := ht.buf.bytes()[:oldBytes]
	mask := uint64(newSlots - 1)
	for i := range oldSlots {
		soff := i << joinOffHeapHashSlotShift
		vp1 := binary.LittleEndian.Uint32(src[soff+8 : soff+12])
		if vp1 == 0 {
			continue
		}
		h := binary.LittleEndian.Uint64(src[soff : soff+8])
		slot := h & mask
		for {
			doff := int(slot) << joinOffHeapHashSlotShift
			if binary.LittleEndian.Uint32(dst[doff+8:doff+12]) == 0 {
				binary.LittleEndian.PutUint64(dst[doff:doff+8], h)
				binary.LittleEndian.PutUint32(dst[doff+8:doff+12], vp1)
				break
			}
			slot = (slot + 1) & mask
		}
	}

	ht.buf.release()
	ht.buf = next
	ht.slots = newSlots
}

func (ht *joinOffHeapHashTable) reset() {
	clear(ht.buf.bytes())
	ht.count = 0
}

func (ht *joinOffHeapHashTable) release() {
	ht.slots = 0
	ht.count = 0
	ht.buf.release()
}
