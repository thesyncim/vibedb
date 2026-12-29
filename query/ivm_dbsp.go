package query

import (
	"cmp"
	"encoding/binary"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibemem"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	zSlotBytes    = 32
	zSlotShift    = 5
	zSlotKeyOff   = 0
	zSlotValOff   = 8
	zSlotWOff     = 16
	zSlotStateOff = 24

	zSlotEmpty   byte = 0
	zSlotLive    byte = 1
	zSlotValNull byte = 2

	zSetMinSlots          = 16
	zSetDefaultMaxScratch = 4 << 20
	zSetDefaultMaxPool    = 32 << 20
)

// ZRow is a typed row tuple in a DBSP Z-Set.
// Key identifies the grouping or join key; Val carries a nullable integer payload.
type ZRow struct {
	Key     int64
	Val     int64
	ValNull bool
}

func (r ZRow) canonical() ZRow {
	if r.ValNull {
		r.Val = 0
	}
	return r
}

// ZEntry pairs a ZRow with its signed multiplicity weight.
// Positive weights represent insertions; negative weights represent deletions.
type ZEntry struct {
	Row    ZRow
	Weight int64
}

// ZJoinRow is a row emitted by an equijoin on Key.
type ZJoinRow struct {
	Key       int64
	LeftVal   int64
	RightVal  int64
	LeftNull  bool
	RightNull bool
}

// ZJoinEntry pairs a ZJoinRow with its signed multiplicity weight.
type ZJoinEntry struct {
	Row    ZJoinRow
	Weight int64
}

var defaultZSetOffHeapPool = newZSetOffHeapPool(zSetDefaultMaxScratch, zSetDefaultMaxPool)

type zSetOffHeapPool struct {
	alloc           *vibemem.Allocator
	pool            memlife.Pool[zSetLeaseBuf]
	maxScratchBytes int
	maxPoolBytes    int64
	liveBytes       atomic.Int64
}

type zSetLeaseBuf struct {
	lease   vibemem.Lease
	buf     []byte
	offHeap bool
	leased  int
}

func newZSetOffHeapPool(maxScratchBytes int, maxPoolBytes int64, opts ...vibemem.Option) *zSetOffHeapPool {
	p := &zSetOffHeapPool{
		alloc:           vibemem.New(opts...),
		maxScratchBytes: maxScratchBytes,
		maxPoolBytes:    maxPoolBytes,
	}
	p.pool = memlife.NewPool(func() *zSetLeaseBuf { return &zSetLeaseBuf{} }, func(b *zSetLeaseBuf) bool {
		high := b.leased
		b.release(p)
		return high <= p.maxScratchBytes
	})
	return p
}

func (p *zSetOffHeapPool) tryReserve(delta int64) bool {
	if delta <= 0 {
		return true
	}
	for {
		cur := p.liveBytes.Load()
		if p.maxPoolBytes > 0 && cur+delta > p.maxPoolBytes {
			return false
		}
		if p.liveBytes.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func (p *zSetOffHeapPool) acquire(byteLen int) *zSetLeaseBuf {
	b := p.pool.Get()
	if b.buf != nil && len(b.buf) >= byteLen {
		clear(b.buf[:byteLen])
		return b
	}
	b.release(p)
	if byteLen <= p.maxScratchBytes && p.tryReserve(int64(byteLen)) {
		if lease, err := p.alloc.Acquire(byteLen); err == nil {
			buf := lease.Bytes()[:byteLen]
			clear(buf)
			b.lease, b.buf, b.offHeap, b.leased = lease, buf, true, byteLen
			return b
		}
		p.liveBytes.Add(-int64(byteLen))
	}
	b.buf = make([]byte, byteLen)
	b.offHeap = false
	b.leased = 0
	return b
}

func (b *zSetLeaseBuf) release(p *zSetOffHeapPool) {
	if b == nil {
		return
	}
	if b.offHeap {
		b.lease.Release()
		p.liveBytes.Add(-int64(b.leased))
		b.lease = vibemem.Lease{}
		b.offHeap = false
		b.leased = 0
	}
	b.buf = nil
}

// ZSet is a compact, map-free power-of-2 open-addressing Z-Set mapping each
// distinct ZRow to its non-zero signed int64 multiplicity weight.
// Backing memory is leased from vibemem via memlife.Pool with automatic Go-heap
// fallback when the pool cap is reached. Pure Go without pointer arithmetic.
type ZSet struct {
	pool    *zSetOffHeapPool
	storage *zSetLeaseBuf
	buf     []byte
	slots   int
	mask    uint64
	count   int
}

// NewZSet creates an empty ZSet sized for at least capHint distinct rows.
// Call Close when finished to deterministically return off-heap leases.
func NewZSet(capHint int) *ZSet {
	z := &ZSet{pool: defaultZSetOffHeapPool}
	slots := zSetSlotsFor(capHint)
	z.allocSlots(slots)
	return z
}

func zSetSlotsFor(capHint int) int {
	slots := zSetMinSlots
	want := capHint*2 + 1
	for slots < want {
		slots <<= 1
	}
	return slots
}

func (z *ZSet) allocSlots(slots int) {
	byteLen := slots << zSlotShift
	b := z.pool.acquire(byteLen)
	z.storage = b
	z.buf = b.buf[:byteLen]
	z.slots = slots
	z.mask = uint64(slots - 1)
	z.count = 0
}

// Close releases any backing off-heap lease back to the pool. Idempotent.
func (z *ZSet) Close() {
	if z == nil || z.storage == nil {
		return
	}
	z.pool.pool.Put(z.storage)
	z.storage = nil
	z.buf = nil
	z.slots = 0
	z.mask = 0
	z.count = 0
}

// Reset clears all entries without releasing backing memory.
func (z *ZSet) Reset() {
	if z == nil || z.count == 0 {
		return
	}
	clear(z.buf[:z.slots<<zSlotShift])
	z.count = 0
}

// Len returns the number of distinct rows with non-zero weight.
func (z *ZSet) Len() int {
	if z == nil {
		return 0
	}
	return z.count
}

// TotalWeight returns the sum of weights across all live rows.
func (z *ZSet) TotalWeight() int64 {
	var total int64
	z.Range(func(_ ZRow, w int64) bool {
		total += w
		return true
	})
	return total
}

func hashZRow(r ZRow) uint64 {
	x := uint64(r.Key) ^ 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x ^= uint64(r.Val)
	if r.ValNull {
		x ^= 0xd6e8feb86659fd93
	}
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func readZRow(buf []byte, off int) ZRow {
	return ZRow{
		Key:     int64(binary.LittleEndian.Uint64(buf[off+zSlotKeyOff:])),
		Val:     int64(binary.LittleEndian.Uint64(buf[off+zSlotValOff:])),
		ValNull: buf[off+zSlotStateOff] == zSlotValNull,
	}
}

func readZWeight(buf []byte, off int) int64 {
	return int64(binary.LittleEndian.Uint64(buf[off+zSlotWOff:]))
}

func writeZSlot(buf []byte, off int, row ZRow, weight int64) {
	binary.LittleEndian.PutUint64(buf[off+zSlotKeyOff:], uint64(row.Key))
	binary.LittleEndian.PutUint64(buf[off+zSlotValOff:], uint64(row.Val))
	binary.LittleEndian.PutUint64(buf[off+zSlotWOff:], uint64(weight))
	if row.ValNull {
		buf[off+zSlotStateOff] = zSlotValNull
	} else {
		buf[off+zSlotStateOff] = zSlotLive
	}
}

func (z *ZSet) ensureInit() {
	if z.pool == nil {
		z.pool = defaultZSetOffHeapPool
	}
	if z.slots == 0 {
		z.allocSlots(zSetMinSlots)
	}
}

func (z *ZSet) rehash(newSlots int) {
	oldStorage, oldBuf, oldSlots := z.storage, z.buf, z.slots
	z.allocSlots(newSlots)
	for i := range oldSlots {
		off := i << zSlotShift
		if oldBuf[off+zSlotStateOff] == zSlotEmpty {
			continue
		}
		row := readZRow(oldBuf, off)
		weight := readZWeight(oldBuf, off)
		z.insertNew(row, weight)
	}
	if oldStorage != nil {
		z.pool.pool.Put(oldStorage)
	}
}

func (z *ZSet) insertNew(row ZRow, weight int64) {
	pos := int(hashZRow(row) & z.mask)
	for {
		off := pos << zSlotShift
		if z.buf[off+zSlotStateOff] == zSlotEmpty {
			writeZSlot(z.buf, off, row, weight)
			z.count++
			return
		}
		pos = (pos + 1) & int(z.mask)
	}
}

// Apply adds signed multiplicity weight to row. Zero-weight rows are dropped immediately.
func (z *ZSet) Apply(row ZRow, weight int64) {
	if weight == 0 {
		return
	}
	z.ensureInit()
	row = row.canonical()
	if (z.count+1)*10 >= z.slots*6 {
		z.rehash(z.slots << 1)
	}
	pos := int(hashZRow(row) & z.mask)
	for {
		off := pos << zSlotShift
		st := z.buf[off+zSlotStateOff]
		if st == zSlotEmpty {
			writeZSlot(z.buf, off, row, weight)
			z.count++
			return
		}
		if readZRow(z.buf, off) == row {
			w := readZWeight(z.buf, off) + weight
			if w == 0 {
				z.removeAt(pos)
			} else {
				binary.LittleEndian.PutUint64(z.buf[off+zSlotWOff:], uint64(w))
			}
			return
		}
		pos = (pos + 1) & int(z.mask)
	}
}

func (z *ZSet) removeAt(pos int) {
	mask := int(z.mask)
	hole := pos
	cur := (pos + 1) & mask
	for {
		off := cur << zSlotShift
		if z.buf[off+zSlotStateOff] == zSlotEmpty {
			break
		}
		ideal := int(hashZRow(readZRow(z.buf, off)) & z.mask)
		if (cur-ideal)&mask >= (cur-hole)&mask {
			copy(z.buf[hole<<zSlotShift:(hole+1)<<zSlotShift], z.buf[off:off+zSlotBytes])
			hole = cur
		}
		cur = (cur + 1) & mask
	}
	clear(z.buf[hole<<zSlotShift : (hole+1)<<zSlotShift])
	z.count--
}

// Consolidate compacts the backing table when sparse. Duplicates and zero-weight
// entries are already eliminated eagerly on Apply.
func (z *ZSet) Consolidate() {
	if z == nil || z.slots <= zSetMinSlots {
		return
	}
	target := zSetSlotsFor(z.count)
	if target*2 <= z.slots {
		z.rehash(target)
	}
}

// Weight returns the signed multiplicity of row, or 0 if absent.
func (z *ZSet) Weight(row ZRow) int64 {
	if z == nil || z.count == 0 {
		return 0
	}
	row = row.canonical()
	pos := int(hashZRow(row) & z.mask)
	for {
		off := pos << zSlotShift
		if z.buf[off+zSlotStateOff] == zSlotEmpty {
			return 0
		}
		if readZRow(z.buf, off) == row {
			return readZWeight(z.buf, off)
		}
		pos = (pos + 1) & int(z.mask)
	}
}

// Merge adds all entries from other into z.
func (z *ZSet) Merge(other *ZSet) {
	if other == nil || other.count == 0 {
		return
	}
	z.ensureInit()
	other.Range(func(row ZRow, w int64) bool {
		z.Apply(row, w)
		return true
	})
}

// Clone returns an independent copy of z.
func (z *ZSet) Clone() *ZSet {
	out := NewZSet(z.Len())
	out.Merge(z)
	return out
}

// Range iterates over every live entry until fn returns false.
func (z *ZSet) Range(fn func(row ZRow, weight int64) bool) {
	if z == nil || z.count == 0 {
		return
	}
	for i := range z.slots {
		off := i << zSlotShift
		if z.buf[off+zSlotStateOff] == zSlotEmpty {
			continue
		}
		if !fn(readZRow(z.buf, off), readZWeight(z.buf, off)) {
			return
		}
	}
}

// Entries returns all live entries sorted deterministically by (Key, ValNull, Val).
func (z *ZSet) Entries() []ZEntry {
	if z == nil || z.count == 0 {
		return nil
	}
	out := make([]ZEntry, 0, z.count)
	z.Range(func(row ZRow, w int64) bool {
		out = append(out, ZEntry{Row: row, Weight: w})
		return true
	})
	slices.SortFunc(out, compareZEntry)
	return out
}

func compareZEntry(a, b ZEntry) int {
	if a.Row.Key != b.Row.Key {
		if a.Row.Key < b.Row.Key {
			return -1
		}
		return 1
	}
	if a.Row.ValNull != b.Row.ValNull {
		if !a.Row.ValNull {
			return -1
		}
		return 1
	}
	if a.Row.Val < b.Row.Val {
		return -1
	}
	if a.Row.Val > b.Row.Val {
		return 1
	}
	return 0
}

// Equal reports whether z and other have identical live rows and weights.
func (z *ZSet) Equal(other *ZSet) bool {
	if z.Len() != other.Len() {
		return false
	}
	if z.Len() == 0 {
		return true
	}
	eq := true
	z.Range(func(row ZRow, w int64) bool {
		if other.Weight(row) != w {
			eq = false
			return false
		}
		return true
	})
	return eq
}

// DeltaFilter applies the linear selection operator sigma_pred(delta).
func (z *ZSet) DeltaFilter(pred func(ZRow) bool) *ZSet {
	out := NewZSet(z.Len())
	if pred == nil {
		out.Merge(z)
		return out
	}
	z.Range(func(row ZRow, w int64) bool {
		if pred(row) {
			out.Apply(row, w)
		}
		return true
	})
	return out
}

// DeltaProject applies the linear projection operator pi_fn(delta),
// coalescing collisions and dropping zero-weight rows automatically.
func (z *ZSet) DeltaProject(fn func(ZRow) ZRow) *ZSet {
	out := NewZSet(z.Len())
	if fn == nil {
		out.Merge(z)
		return out
	}
	z.Range(func(row ZRow, w int64) bool {
		out.Apply(fn(row), w)
		return true
	})
	return out
}

// ZJoinSet holds consolidated equijoin rows with non-zero signed weights.
type ZJoinSet struct {
	rows map[ZJoinRow]int64
}

// NewZJoinSet creates an empty ZJoinSet.
func NewZJoinSet(capHint int) *ZJoinSet {
	if capHint < 0 {
		capHint = 0
	}
	return &ZJoinSet{rows: make(map[ZJoinRow]int64, capHint)}
}

// Apply adds signed weight to row, deleting it if the resulting weight is 0.
func (j *ZJoinSet) Apply(row ZJoinRow, weight int64) {
	if weight == 0 {
		return
	}
	if row.LeftNull {
		row.LeftVal = 0
	}
	if row.RightNull {
		row.RightVal = 0
	}
	w := j.rows[row] + weight
	if w == 0 {
		delete(j.rows, row)
	} else {
		j.rows[row] = w
	}
}

// Merge adds every live entry from other into j.
func (j *ZJoinSet) Merge(other *ZJoinSet) {
	if other == nil {
		return
	}
	for row, w := range other.rows {
		j.Apply(row, w)
	}
}

// Len returns the number of distinct join rows with non-zero weight.
func (j *ZJoinSet) Len() int {
	if j == nil {
		return 0
	}
	return len(j.rows)
}

// Weight returns the signed weight of row, or 0 if absent.
func (j *ZJoinSet) Weight(row ZJoinRow) int64 {
	if j == nil {
		return 0
	}
	return j.rows[row]
}

// Equal reports exact Z-Set equality between j and other.
func (j *ZJoinSet) Equal(other *ZJoinSet) bool {
	if j.Len() != other.Len() {
		return false
	}
	for row, w := range j.rows {
		if other.rows[row] != w {
			return false
		}
	}
	return true
}

// Entries returns all live join entries in deterministic sorted order.
func (j *ZJoinSet) Entries() []ZJoinEntry {
	if j.Len() == 0 {
		return nil
	}
	out := make([]ZJoinEntry, 0, len(j.rows))
	for row, w := range j.rows {
		out = append(out, ZJoinEntry{Row: row, Weight: w})
	}
	slices.SortFunc(out, func(a, b ZJoinEntry) int {
		if c := cmp.Compare(a.Row.Key, b.Row.Key); c != 0 {
			return c
		}
		if c := cmpZBool(a.Row.LeftNull, b.Row.LeftNull); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.LeftVal, b.Row.LeftVal); c != 0 {
			return c
		}
		if c := cmpZBool(a.Row.RightNull, b.Row.RightNull); c != 0 {
			return c
		}
		return cmp.Compare(a.Row.RightVal, b.Row.RightVal)
	})
	return out
}

func cmpZBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a {
		return -1
	}
	return 1
}

type zKeyIndex struct {
	buckets map[int64][]ZEntry
}

func newZKeyIndex() zKeyIndex {
	return zKeyIndex{buckets: make(map[int64][]ZEntry)}
}

func (idx *zKeyIndex) apply(row ZRow, weight int64) {
	if weight == 0 {
		return
	}
	row = row.canonical()
	bucket := idx.buckets[row.Key]
	for i := range bucket {
		if bucket[i].Row == row {
			w := bucket[i].Weight + weight
			if w == 0 {
				last := len(bucket) - 1
				bucket[i] = bucket[last]
				bucket = bucket[:last]
				if len(bucket) == 0 {
					delete(idx.buckets, row.Key)
				} else {
					idx.buckets[row.Key] = bucket
				}
			} else {
				bucket[i].Weight = w
			}
			return
		}
	}
	idx.buckets[row.Key] = append(bucket, ZEntry{Row: row, Weight: weight})
}

func (idx *zKeyIndex) merge(z *ZSet) {
	z.Range(func(row ZRow, w int64) bool {
		idx.apply(row, w)
		return true
	})
}

func probeAgainstIndex(src *ZSet, idx *zKeyIndex, srcIsRight bool, out *ZJoinSet) {
	if src == nil || src.Len() == 0 || len(idx.buckets) == 0 {
		return
	}
	src.Range(func(s ZRow, sw int64) bool {
		matches := idx.buckets[s.Key]
		for _, m := range matches {
			var jr ZJoinRow
			if srcIsRight {
				jr = ZJoinRow{Key: s.Key, LeftVal: m.Row.Val, RightVal: s.Val, LeftNull: m.Row.ValNull, RightNull: s.ValNull}
			} else {
				jr = ZJoinRow{Key: s.Key, LeftVal: s.Val, RightVal: m.Row.Val, LeftNull: s.ValNull, RightNull: m.Row.ValNull}
			}
			out.Apply(jr, sw*m.Weight)
		}
		return true
	})
}

// DeltaEquiJoin evaluates the exact bilinear DBSP equijoin delta:
//
//	Delta(A join B) = (DeltaA join B) + (A join DeltaB) + (DeltaA join DeltaB)
func DeltaEquiJoin(prevA, prevB, deltaA, deltaB *ZSet) *ZJoinSet {
	out := NewZJoinSet(deltaA.Len() + deltaB.Len())
	if deltaA.Len() > 0 && prevB.Len() > 0 {
		bIdx := newZKeyIndex()
		bIdx.merge(prevB)
		probeAgainstIndex(deltaA, &bIdx, false, out)
	}
	if deltaB.Len() > 0 && prevA.Len() > 0 {
		aIdx := newZKeyIndex()
		aIdx.merge(prevA)
		probeAgainstIndex(deltaB, &aIdx, true, out)
	}
	if deltaA.Len() > 0 && deltaB.Len() > 0 {
		dbIdx := newZKeyIndex()
		dbIdx.merge(deltaB)
		probeAgainstIndex(deltaA, &dbIdx, false, out)
	}
	return out
}

// JoinFull computes the full equijoin A join B for verification and baselines.
func JoinFull(a, b *ZSet) *ZJoinSet {
	out := NewZJoinSet(min(a.Len(), b.Len()))
	if a.Len() == 0 || b.Len() == 0 {
		return out
	}
	bIdx := newZKeyIndex()
	bIdx.merge(b)
	probeAgainstIndex(a, &bIdx, false, out)
	return out
}

// DBSPEquiJoin maintains indexed left/right base Z-Sets and computes exact
// bilinear equijoin deltas in O(|DeltaA| + |DeltaB|) time per step.
type DBSPEquiJoin struct {
	left     *ZSet
	right    *ZSet
	leftIdx  zKeyIndex
	rightIdx zKeyIndex
}

// NewDBSPEquiJoin creates an empty incremental equijoin operator.
func NewDBSPEquiJoin() *DBSPEquiJoin {
	return &DBSPEquiJoin{
		left:     NewZSet(zSetMinSlots),
		right:    NewZSet(zSetMinSlots),
		leftIdx:  newZKeyIndex(),
		rightIdx: newZKeyIndex(),
	}
}

// Close releases off-heap Z-Set leases held by j.
func (j *DBSPEquiJoin) Close() {
	if j == nil {
		return
	}
	j.left.Close()
	j.right.Close()
}

// Step applies deltaA to left and deltaB to right, returning exact Delta(A join B).
func (j *DBSPEquiJoin) Step(deltaA, deltaB *ZSet) *ZJoinSet {
	out := NewZJoinSet(deltaA.Len() + deltaB.Len())
	probeAgainstIndex(deltaA, &j.rightIdx, false, out)
	probeAgainstIndex(deltaB, &j.leftIdx, true, out)
	if deltaA.Len() > 0 && deltaB.Len() > 0 {
		dbIdx := newZKeyIndex()
		dbIdx.merge(deltaB)
		probeAgainstIndex(deltaA, &dbIdx, false, out)
	}
	if deltaA.Len() > 0 {
		j.left.Merge(deltaA)
		j.leftIdx.merge(deltaA)
	}
	if deltaB.Len() > 0 {
		j.right.Merge(deltaB)
		j.rightIdx.merge(deltaB)
	}
	return out
}

// DBSPGroupResult is the materialized aggregate state for one GROUP BY key.
type DBSPGroupResult struct {
	Key       int64
	CountAll  int64
	CountVal  int64
	Sum       int64
	Avg       float64
	HasAvg    bool
	Min       int64
	Max       int64
	HasMinMax bool
}

type zGroupState struct {
	rowWeight int64
	countVal  int64
	sum       int64
	valCounts map[int64]int64
	minHeap   []int64
	maxHeap   []int64
}

func zHeapPush(h []int64, v int64, isMax bool) []int64 {
	h = append(h, v)
	i := len(h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if (isMax && h[p] >= h[i]) || (!isMax && h[p] <= h[i]) {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
	return h
}

func zHeapPop(h []int64, isMax bool) []int64 {
	last := h[len(h)-1]
	h = h[:len(h)-1]
	if len(h) == 0 {
		return h
	}
	h[0] = last
	i := 0
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < len(h) && ((isMax && h[l] > h[m]) || (!isMax && h[l] < h[m])) {
			m = l
		}
		if r < len(h) && ((isMax && h[r] > h[m]) || (!isMax && h[r] < h[m])) {
			m = r
		}
		if m == i {
			return h
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func (s *zGroupState) compactHeapsIfStale() {
	limit := len(s.valCounts)*2 + 16
	if len(s.minHeap) <= limit && len(s.maxHeap) <= limit {
		return
	}
	s.minHeap = s.minHeap[:0]
	s.maxHeap = s.maxHeap[:0]
	for v, c := range s.valCounts {
		if c > 0 {
			s.minHeap = zHeapPush(s.minHeap, v, false)
			s.maxHeap = zHeapPush(s.maxHeap, v, true)
		}
	}
}

func (s *zGroupState) resolveMinMax() (minV, maxV int64, ok bool) {
	for len(s.minHeap) > 0 && s.valCounts[s.minHeap[0]] <= 0 {
		s.minHeap = zHeapPop(s.minHeap, false)
	}
	for len(s.maxHeap) > 0 && s.valCounts[s.maxHeap[0]] <= 0 {
		s.maxHeap = zHeapPop(s.maxHeap, true)
	}
	if len(s.minHeap) == 0 || len(s.maxHeap) == 0 {
		return 0, 0, false
	}
	return s.minHeap[0], s.maxHeap[0], true
}

func (s *zGroupState) result(key int64) DBSPGroupResult {
	res := DBSPGroupResult{
		Key:      key,
		CountAll: s.rowWeight,
		CountVal: s.countVal,
		Sum:      s.sum,
	}
	if s.countVal > 0 {
		res.Avg = float64(s.sum) / float64(s.countVal)
		res.HasAvg = true
	}
	res.Min, res.Max, res.HasMinMax = s.resolveMinMax()
	return res
}

// DBSPGroupAgg maintains exact incremental GROUP BY aggregates:
// COUNT(*), COUNT(col), SUM(int64), AVG, and delete-safe MIN/MAX via
// ref-counted multiplicities and lazy extrema heaps.
// Groups whose total row weight reaches 0 are removed automatically.
type DBSPGroupAgg struct {
	groups map[int64]*zGroupState
}

// NewDBSPGroupAgg creates an empty incremental GROUP BY aggregate operator.
func NewDBSPGroupAgg() *DBSPGroupAgg {
	return &DBSPGroupAgg{groups: make(map[int64]*zGroupState)}
}

// Len returns the number of live groups.
func (g *DBSPGroupAgg) Len() int {
	if g == nil {
		return 0
	}
	return len(g.groups)
}

const (
	dbspScratchMaxTouched = 1 << 16
	dbspStateMaxHeapCap   = 4096
)

// DBSPApplyScratch holds reusable scratch state for zero-alloc DBSPGroupAgg
// delta application via ApplyDeltaInto. Safe to reuse sequentially across calls;
// pass nil to borrow automatically from the internal memlife.Pool.
type DBSPApplyScratch struct {
	touched map[int64]struct{}
}

func (sc *DBSPApplyScratch) reset() bool {
	if sc == nil || len(sc.touched) > dbspScratchMaxTouched {
		if sc != nil {
			sc.touched = nil
		}
		return false
	}
	clear(sc.touched)
	return true
}

func (s *zGroupState) reset() bool {
	if s == nil {
		return false
	}
	s.rowWeight = 0
	s.countVal = 0
	s.sum = 0
	if len(s.valCounts) > dbspScratchMaxTouched || cap(s.minHeap) > dbspStateMaxHeapCap || cap(s.maxHeap) > dbspStateMaxHeapCap {
		s.valCounts = nil
		s.minHeap = nil
		s.maxHeap = nil
		return false
	}
	clear(s.valCounts)
	s.minHeap = s.minHeap[:0]
	s.maxHeap = s.maxHeap[:0]
	return true
}

var (
	dbspApplyScratchPool = memlife.NewPool(
		func() *DBSPApplyScratch {
			return &DBSPApplyScratch{touched: make(map[int64]struct{}, 64)}
		},
		(*DBSPApplyScratch).reset,
	)
	dbspGroupStatePool = memlife.NewPool(
		func() *zGroupState { return &zGroupState{} },
		(*zGroupState).reset,
	)
)

// Apply updates aggregate state with all entries in delta and returns the number
// of distinct group keys touched. Backed by pooled scratch for 0 B/op, 0 allocs/op
// on warm steady-state delta cycles.
func (g *DBSPGroupAgg) Apply(delta *ZSet) int {
	return g.ApplyDeltaInto(delta, nil)
}

// ApplyDeltaInto updates aggregate state with all entries in delta using
// scratch (or a pooled DBSPApplyScratch when scratch is nil) and returns the
// number of distinct group keys touched. Warm steady-state calls allocate
// 0 B/op and 0 allocs/op while preserving exact Z-Set semantics.
func (g *DBSPGroupAgg) ApplyDeltaInto(delta *ZSet, scratch *DBSPApplyScratch) int {
	if g == nil || delta == nil || delta.count == 0 {
		return 0
	}
	if g.groups == nil {
		g.groups = make(map[int64]*zGroupState)
	}
	pooled := false
	sc := scratch
	if sc == nil {
		sc = dbspApplyScratchPool.Get()
		pooled = true
	}
	if sc.touched == nil {
		sc.touched = make(map[int64]struct{}, min(delta.count, 64))
	} else {
		clear(sc.touched)
	}
	touched := sc.touched
	buf := delta.buf
	slots := delta.slots
	for i := range slots {
		off := i << zSlotShift
		if buf[off+zSlotStateOff] == zSlotEmpty {
			continue
		}
		w := readZWeight(buf, off)
		if w == 0 {
			continue
		}
		row := readZRow(buf, off)
		touched[row.Key] = struct{}{}
		st := g.groups[row.Key]
		if st == nil {
			st = dbspGroupStatePool.Get()
			g.groups[row.Key] = st
		}
		st.rowWeight += w
		if !row.ValNull {
			st.countVal += w
			st.sum += row.Val * w
			if st.valCounts == nil {
				st.valCounts = make(map[int64]int64, 4)
			}
			prev := st.valCounts[row.Val]
			next := prev + w
			if next == 0 {
				delete(st.valCounts, row.Val)
			} else {
				st.valCounts[row.Val] = next
				if prev <= 0 && next > 0 {
					st.minHeap = zHeapPush(st.minHeap, row.Val, false)
					st.maxHeap = zHeapPush(st.maxHeap, row.Val, true)
				}
			}
			st.compactHeapsIfStale()
		}
		if st.rowWeight == 0 && len(st.valCounts) == 0 {
			delete(g.groups, row.Key)
			dbspGroupStatePool.Put(st)
		}
	}
	n := len(touched)
	if pooled {
		dbspApplyScratchPool.Put(sc)
	} else {
		clear(touched)
	}
	return n
}

// Get returns the current exact aggregate result for key.
func (g *DBSPGroupAgg) Get(key int64) (DBSPGroupResult, bool) {
	st := g.groups[key]
	if st == nil {
		return DBSPGroupResult{}, false
	}
	return st.result(key), true
}

// Results returns all live group results sorted by Key.
func (g *DBSPGroupAgg) Results() []DBSPGroupResult {
	if len(g.groups) == 0 {
		return nil
	}
	out := make([]DBSPGroupResult, 0, len(g.groups))
	for k, st := range g.groups {
		out = append(out, st.result(k))
	}
	slices.SortFunc(out, func(a, b DBSPGroupResult) int {
		return cmp.Compare(a.Key, b.Key)
	})
	return out
}
