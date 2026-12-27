package delta

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const stackClosedBit int64 = 1 << 62

// processHashSeed is initialized once per process from crypto/rand so the
// open-addressed live ExternalID lookup table cannot be attacked with
// predictable collision chains derived from BaseGen or DeltaSeq.
var processHashSeed = initProcessHashSeed()

func initProcessHashSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		if s := binary.LittleEndian.Uint64(b[:]); s != 0 {
			return s
		}
	}
	return 0x517cc1b727220a95
}

type liveExtSlot struct {
	extID         uint64
	deltaIdxPlus1 uint32
	localOrd      uint32
}

type overwrittenTermEntry struct {
	off    uint32
	length uint32
	count  uint32
}

// DeltaStack presents a unified, read-only stacked view over 0..N immutable
// VDELTA01 segments belonging to the same BaseGen in strictly ascending
// DeltaSeq order.
//
// Semantics:
//   - Base shadow ordinals must be disjoint across stacked deltas (shadowing
//     the same base ordinal in two deltas fails with ErrInvalidStack so
//     Section 5 shadowed-DF deltas cannot double-subtract).
//   - Latest delta wins for ExternalID resolution: a newer delta adding or
//     tombstoning an ExternalID shadows any earlier delta document carrying
//     the same ExternalID. Redundant re-tombstoning without an intervening
//     resurrection fails with ErrInvalidStack.
//   - Live delta documents have globally unique GlobalOrdinals disjoint from
//     the merged base shadow mask.
//   - Every query method runs with 0 allocs/op and pins the stack lock-free so
//     concurrent Close drains in-flight readers cleanly before closing segments.
//   - Direct unguarded query methods do not install debug.SetPanicOnFault; wrap
//     reads in DeltaStack.WithFaultGuard to convert post-open OS memory faults
//     (SIGBUS on externally truncated mappings) into ErrFault.
type DeltaStack struct {
	mu       sync.Mutex
	pinState atomic.Int64
	drainCh  chan struct{}
	closed   bool

	baseGen  uint64
	segments []*Segment

	// Merged base ordinal shadow mask.
	shadowedBaseCount uint64
	baseMaskBaseWord  uint32
	baseMaskWords     []uint64 // dense O(1) bitset when span <= maxDenseBitsetWords
	baseMaskSparse    []uint32 // sorted fallback when span > maxDenseBitsetWords

	// Per-delta shadowed local ordinal bitsets (nil for segments with 0 shadowed docs).
	deltaShadowMasks [][]uint64

	// Live ExternalID open-addressed lookup table (latest delta wins, 0 allocs/op).
	liveExtTable []liveExtSlot
	liveExtMask  uint64
	liveExtSeed  uint64
	liveDocCount uint64
	liveTokens   uint64

	// Sorted ExternalIDs currently tombstoned (not live in any delta).
	tombstonedExtIDs []uint64

	// Exact count of shadowed earlier-delta postings per term so TermDFDelta
	// stays O(N log V) and 0 allocs/op without scanning posting lists on query.
	overwrittenEntries []overwrittenTermEntry
	overwrittenBlob    []byte
}

func (st *DeltaStack) pin() bool {
	if st == nil {
		return false
	}
	for {
		cur := st.pinState.Load()
		if cur&stackClosedBit != 0 {
			return false
		}
		if st.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (st *DeltaStack) unpin() {
	if st == nil {
		return
	}
	for {
		cur := st.pinState.Load()
		if cur&^stackClosedBit == 0 {
			panic("delta: unbalanced DeltaStack.unpin")
		}
		next := cur - 1
		if st.pinState.CompareAndSwap(cur, next) {
			if next == stackClosedBit && st.drainCh != nil {
				close(st.drainCh)
			}
			return
		}
	}
}

// WithFaultGuard pins st and nests region-scoped debug.SetPanicOnFault(true)
// guards over every segment's mapped region, converting any OS memory fault
// (such as SIGBUS on an externally truncated delta file) inside any owned
// segment mapping into ErrFault while re-panicking out-of-region faults and
// ordinary Go panics untouched.
//
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
// All non-fault DeltaStack read calls executed inside fn retain 0 allocs/op,
// and WithFaultGuard itself runs at 0 allocs/op for stacks up to 4 segments
// (falling back to recursive nesting for larger stacks).
func (st *DeltaStack) WithFaultGuard(fn func() error) error {
	if !st.pin() {
		return ErrClosed
	}
	defer st.unpin()
	if fn == nil {
		return nil
	}
	segs := st.segments
	switch len(segs) {
	case 0:
		return fn()
	case 1:
		r0 := segs[0].region
		if r0 == nil {
			return ErrClosed
		}
		return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, fn))
	case 2:
		r0, r1 := segs[0].region, segs[1].region
		if r0 == nil || r1 == nil {
			return ErrClosed
		}
		return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, fn)
		}))
	case 3:
		r0, r1, r2 := segs[0].region, segs[1].region, segs[2].region
		if r0 == nil || r1 == nil || r2 == nil {
			return ErrClosed
		}
		return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, func() error {
				return storeio.WithPanicOnFaultRegion(r2, fn)
			})
		}))
	case 4:
		r0, r1, r2, r3 := segs[0].region, segs[1].region, segs[2].region, segs[3].region
		if r0 == nil || r1 == nil || r2 == nil || r3 == nil {
			return ErrClosed
		}
		return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, func() error {
				return storeio.WithPanicOnFaultRegion(r2, func() error {
					return storeio.WithPanicOnFaultRegion(r3, fn)
				})
			})
		}))
	default:
		return st.runFaultGuarded(0, fn)
	}
}

func (st *DeltaStack) runFaultGuarded(idx int, fn func() error) error {
	seg := st.segments[idx]
	if seg == nil || seg.region == nil {
		return ErrClosed
	}
	if idx+1 == len(st.segments) {
		return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(seg.region, fn))
	}
	return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(seg.region, func() error {
		return st.runFaultGuarded(idx+1, fn)
	}))
}

// Close marks st closed, waits for all in-flight pinned readers to finish, and
// closes every underlying Segment. Close is idempotent and concurrency-safe.
func (st *DeltaStack) Close() error {
	if st == nil {
		return nil
	}
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return nil
	}
	var waitDrain bool
	for {
		cur := st.pinState.Load()
		if cur&stackClosedBit != 0 {
			waitDrain = (cur &^ stackClosedBit) != 0
			break
		}
		next := cur | stackClosedBit
		if st.pinState.CompareAndSwap(cur, next) {
			waitDrain = cur != 0
			if !waitDrain && st.drainCh != nil {
				close(st.drainCh)
			}
			break
		}
	}
	st.mu.Unlock()

	if waitDrain && st.drainCh != nil {
		<-st.drainCh
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return nil
	}
	st.closed = true

	var errs []error
	for _, seg := range st.segments {
		if err := seg.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Closed reports whether st is nil or has been closed.
func (st *DeltaStack) Closed() bool {
	return st == nil || (st.pinState.Load()&stackClosedBit) != 0
}

// Len returns the number of stacked delta segments.
func (st *DeltaStack) Len() int {
	if st == nil {
		return 0
	}
	return len(st.segments)
}

// BaseGen returns the common base generation of the stack (0 if empty).
func (st *DeltaStack) BaseGen() uint64 {
	if st == nil {
		return 0
	}
	return st.baseGen
}

// Segment returns a non-closable read-only SegmentView for the deltaIdx-th
// stacked delta segment, or (SegmentView{}, false) if deltaIdx is out of
// bounds or st is closed. Zero allocations.
func (st *DeltaStack) Segment(deltaIdx int) (SegmentView, bool) {
	if st == nil || st.Closed() || deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return SegmentView{}, false
	}
	return SegmentView{seg: st.segments[deltaIdx]}, true
}

// LiveDeltaDocCount returns the exact number of non-shadowed documents across
// all stacked delta segments.
func (st *DeltaStack) LiveDeltaDocCount() uint64 {
	if st == nil {
		return 0
	}
	return st.liveDocCount
}

// LiveTotalTokens returns the exact sum of TokenCount across all live
// (non-shadowed) delta documents in the stack.
func (st *DeltaStack) LiveTotalTokens() uint64 {
	if st == nil {
		return 0
	}
	return st.liveTokens
}

// ShadowedBaseCount returns the exact number of disjoint base segment ordinals
// shadowed across all stacked deltas.
func (st *DeltaStack) ShadowedBaseCount() uint64 {
	if st == nil {
		return 0
	}
	return st.shadowedBaseCount
}

// IsBaseShadowed reports whether baseOrd is shadowed by any delta in the stack.
// Runs in O(1) with 0 allocs/op using the merged base shadow bitset (or O(log K)
// 0-alloc binary search for extreme sparse spans > 67M ordinals).
func (st *DeltaStack) IsBaseShadowed(baseOrd uint32) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isBaseShadowedUnpinned(baseOrd)
}

func (st *DeltaStack) isBaseShadowedUnpinned(baseOrd uint32) bool {
	if st.shadowedBaseCount == 0 {
		return false
	}
	if len(st.baseMaskWords) > 0 {
		w := baseOrd >> 6
		if w < st.baseMaskBaseWord {
			return false
		}
		idx := w - st.baseMaskBaseWord
		if uint64(idx) >= uint64(len(st.baseMaskWords)) {
			return false
		}
		return (st.baseMaskWords[idx] & (uint64(1) << (baseOrd & 63))) != 0
	}
	// Sparse fallback: binary search over sorted unique uint32 ordinals.
	ords := st.baseMaskSparse
	lo, hi := 0, len(ords)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if ords[mid] < baseOrd {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(ords) && ords[lo] == baseOrd
}

// IsDeltaDocShadowed reports whether document (deltaIdx, localOrd) has been
// superseded or tombstoned by a newer delta in the stack.
// Returns false if out of bounds or closed. Runs in O(1) with 0 allocs/op.
func (st *DeltaStack) IsDeltaDocShadowed(deltaIdx int, localOrd uint32) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isDeltaDocShadowedPinned(deltaIdx, localOrd)
}

func (st *DeltaStack) isDeltaDocShadowedPinned(deltaIdx int, localOrd uint32) bool {
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return false
	}
	if localOrd >= st.segments[deltaIdx].DocCount() {
		return false
	}
	mask := st.deltaShadowMasks[deltaIdx]
	if len(mask) == 0 {
		return false
	}
	return (mask[localOrd>>6] & (uint64(1) << (localOrd & 63))) != 0
}

// LookupExternalID resolves extHash to the live (deltaIdx, localOrd) under
// latest-delta-wins semantics. Returns (0, 0, false) if extHash is absent,
// tombstoned in a newer delta, or st is closed. Runs in O(1) with 0 allocs/op.
func (st *DeltaStack) LookupExternalID(extHash uint64) (deltaIdx int, localOrd uint32, found bool) {
	if !st.pin() {
		return 0, 0, false
	}
	defer st.unpin()
	return st.lookupExternalIDPinned(extHash)
}

func (st *DeltaStack) lookupExternalIDPinned(extHash uint64) (int, uint32, bool) {
	if len(st.liveExtTable) == 0 {
		return 0, 0, false
	}
	tbl := st.liveExtTable
	mask := st.liveExtMask
	slot := fmix64(extHash^st.liveExtSeed) & mask
	for {
		entry := tbl[slot]
		if entry.deltaIdxPlus1 == 0 {
			return 0, 0, false
		}
		if entry.extID == extHash {
			return int(entry.deltaIdxPlus1 - 1), entry.localOrd, true
		}
		slot = (slot + 1) & mask
	}
}

// IsExternalIDTombstoned reports whether extHash is currently tombstoned in the
// stack (tombstoned in some delta and not resurrected by a newer delta).
// Zero allocations.
func (st *DeltaStack) IsExternalIDTombstoned(extHash uint64) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isExternalIDTombstonedPinned(extHash)
}

func (st *DeltaStack) isExternalIDTombstonedPinned(extHash uint64) bool {
	ids := st.tombstonedExtIDs
	if len(ids) == 0 {
		return false
	}
	lo, hi := 0, len(ids)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if ids[mid] < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(ids) && ids[lo] == extHash
}

// IsBaseExternalIDShadowed reports whether a base document carrying extHash is
// shadowed by the stack (either tombstoned or superseded by a live delta doc).
// Zero allocations.
func (st *DeltaStack) IsBaseExternalIDShadowed(extHash uint64) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	if _, _, ok := st.lookupExternalIDPinned(extHash); ok {
		return true
	}
	return st.isExternalIDTombstonedPinned(extHash)
}

// Doc returns the DeltaDoc record for (deltaIdx, localOrd). Zero allocations.
// Wrap in DeltaStack.WithFaultGuard to recover OS memory faults as ErrFault.
func (st *DeltaStack) Doc(deltaIdx int, localOrd uint32) (DeltaDoc, bool) {
	if !st.pin() {
		return DeltaDoc{}, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return DeltaDoc{}, false
	}
	return st.segments[deltaIdx].Doc(localOrd)
}

// DocPayloadInto copies the opaque payload bytes of (deltaIdx, localOrd) into
// dst, reusing dst's backing array with 0 allocs/op whenever cap(dst) >= PayloadLen.
// Wrap in DeltaStack.WithFaultGuard to recover OS memory faults as ErrFault.
func (st *DeltaStack) DocPayloadInto(deltaIdx int, localOrd uint32, dst []byte) ([]byte, bool) {
	if !st.pin() {
		return nil, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return nil, false
	}
	return st.segments[deltaIdx].DocPayloadInto(localOrd, dst)
}

// DocPayloadSlice returns a zero-copy, read-only 3-index subslice (cap == len)
// of (deltaIdx, localOrd)'s payload bytes. Valid only while st remains open.
// Zero allocations. Wrap in DeltaStack.WithFaultGuard to recover OS memory
// faults as ErrFault.
func (st *DeltaStack) DocPayloadSlice(deltaIdx int, localOrd uint32) ([]byte, bool) {
	if !st.pin() {
		return nil, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return nil, false
	}
	return st.segments[deltaIdx].DocPayloadSlice(localOrd)
}

// ForEachLivePosting iterates all live (non-shadowed) (deltaIdx, localOrd, tf)
// postings for term across all stacked deltas in ascending (deltaIdx, localOrd)
// order until exhausted or fn returns false. Runs with 0 allocs/op.
//
// Callers must not invoke Close synchronously inside fn (doing so deadlocks
// waiting for the active reader pin to drain). Wrap in DeltaStack.WithFaultGuard
// to recover OS memory faults as ErrFault.
func (st *DeltaStack) ForEachLivePosting(term string, fn func(deltaIdx int, localOrd uint32, tf uint32) bool) {
	if fn == nil || term == "" || !st.pin() {
		return
	}
	defer st.unpin()

	for deltaIdx, seg := range st.segments {
		if !st.visitSegmentLivePostings(deltaIdx, seg, term, fn) {
			return
		}
	}
}

func (st *DeltaStack) visitSegmentLivePostings(deltaIdx int, seg *Segment, term string, fn func(deltaIdx int, localOrd uint32, tf uint32) bool) bool {
	if seg == nil || seg.region == nil || seg.termCount == 0 {
		return true
	}
	if !seg.region.Pin() {
		return true
	}
	defer seg.region.Unpin()

	raw, df, found := seg.postingSlicePinned(term)
	if !found {
		return true
	}
	mask := st.deltaShadowMasks[deltaIdx]
	p := newPostingCursor()
	for range df {
		if !p.nextSmall(raw) && !p.nextLarge(raw) {
			break
		}
		if len(mask) > 0 && (mask[p.ord>>6]&(uint64(1)<<(p.ord&63))) != 0 {
			continue
		}
		if !fn(deltaIdx, p.ord, p.tf) {
			return false
		}
	}
	return true
}

// TermDFDelta returns:
//   - added: the exact count of live (non-shadowed) delta documents across the
//     stack containing term (matching the count yielded by ForEachLivePosting),
//   - shadowed: the exact sum of Section 5 newly-shadowed base DF adjustments
//     across all deltas in the stack for term.
//
// Because OpenStack enforces disjoint shadowed base ordinals, rejects
// redundant re-tombstones without intervening resurrection, and validates
// uint32 summation bounds at open time, TermDFDelta never overflows or
// silently clamps. Callers whose base handles can overlap across deltas (for
// example base ordinal in one delta and external ID in another) may also
// recompute exact shadowed base DF directly against the base segment using the
// stack's merged base shadow mask.
//
// Runs in O(N log V) with 0 allocs/op. Wrap in DeltaStack.WithFaultGuard to
// recover OS memory faults as ErrFault.
func (st *DeltaStack) TermDFDelta(term string) (added uint32, shadowed uint32) {
	return st.TermDFDeltaBytes([]byte(term))
}

func segmentTermDFPair(seg *Segment, term []byte) (uint32, uint32) {
	if seg == nil || seg.region == nil || !seg.region.Pin() {
		return 0, 0
	}
	defer seg.region.Unpin()
	return seg.termDFPinned(term), seg.shadowedTermDFPinned(term)
}

// TermDFDeltaBytes is identical to TermDFDelta but accepts a []byte term slice
// so callers holding byte-slab terms incur zero string allocations.
func (st *DeltaStack) TermDFDeltaBytes(term []byte) (added uint32, shadowed uint32) {
	if len(term) == 0 || !st.pin() {
		return 0, 0
	}
	defer st.unpin()

	var rawAdded, sumShadowed uint64
	for _, seg := range st.segments {
		a, sh := segmentTermDFPair(seg, term)
		rawAdded += uint64(a)
		sumShadowed += uint64(sh)
	}
	overwritten := uint64(st.lookupOverwrittenTermDF(term))
	if rawAdded > overwritten {
		rawAdded -= overwritten
	} else {
		rawAdded = 0
	}
	return uint32(rawAdded), uint32(sumShadowed)
}

func (st *DeltaStack) lookupOverwrittenTermDF(term []byte) uint32 {
	entries := st.overwrittenEntries
	if len(entries) == 0 {
		return 0
	}
	blob := st.overwrittenBlob
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := entries[mid]
		if string(blob[e.off:e.off+e.length]) < string(term) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0
	}
	e := entries[lo]
	if !bytes.Equal(blob[e.off:e.off+e.length], term) {
		return 0
	}
	return e.count
}

// ForEachShadowedBaseOrdinal iterates all shadowed base ordinals across the
// stack in strictly increasing order until exhausted or fn returns false.
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
// Zero allocations.
func (st *DeltaStack) ForEachShadowedBaseOrdinal(fn func(baseOrd uint32) bool) {
	if fn == nil || !st.pin() {
		return
	}
	defer st.unpin()
	if st.shadowedBaseCount == 0 {
		return
	}
	if len(st.baseMaskWords) > 0 {
		baseWord := st.baseMaskBaseWord
		for i, w := range st.baseMaskWords {
			for w != 0 {
				tz := uint32(bits.TrailingZeros64(w))
				ord := ((baseWord + uint32(i)) << 6) | tz
				if !fn(ord) {
					return
				}
				w &= w - 1
			}
		}
		return
	}
	for _, ord := range st.baseMaskSparse {
		if !fn(ord) {
			return
		}
	}
}

// ForEachTombstonedExternalID iterates all currently tombstoned ExternalIDs
// across the stack (tombstoned and not resurrected by a newer delta) in strictly
// increasing order until exhausted or fn returns false. Callers must not invoke
// Close synchronously inside fn (deadlock hazard). Zero allocations.
func (st *DeltaStack) ForEachTombstonedExternalID(fn func(extHash uint64) bool) {
	if fn == nil || !st.pin() {
		return
	}
	defer st.unpin()
	for _, id := range st.tombstonedExtIDs {
		if !fn(id) {
			return
		}
	}
}

func fmix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func nextPowerOfTwo64(n uint64) uint64 {
	if n <= 1 {
		return 1
	}
	if n > (uint64(1) << 63) {
		return uint64(1) << 63
	}
	return uint64(1) << bits.Len64(n-1)
}
