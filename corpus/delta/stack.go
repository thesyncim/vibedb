package delta

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
)

const stackClosedBit int64 = 1 << 62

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
//   - Base shadow mask is the exact deduplicated union of shadowed base
//     ordinals across all stacked deltas.
//   - Latest delta wins for ExternalID resolution: a newer delta adding or
//     tombstoning an ExternalID shadows any earlier delta document carrying
//     the same ExternalID. A still-newer delta re-adding that ExternalID
//     resurrects it as live in the newest delta.
//   - Every query method runs with 0 allocs/op and pins the stack lock-free so
//     concurrent Close drains in-flight readers cleanly before closing segments.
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

// OpenStack opens 0..N VDELTA01 delta segment files in ascending DeltaSeq
// order, enforces matching BaseGen and strictly monotonic DeltaSeq across the
// stack, and builds the unified merged shadow mask and lookup indices.
//
// If opening or validation fails at any segment, all previously opened segments
// are closed before returning the error.
func OpenStack(paths []string, opts ...OpenOption) (*DeltaStack, error) {
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if len(paths) == 0 {
		var baseGen uint64
		if cfg.checkBaseGen {
			baseGen = cfg.expectedBaseGen
		}
		return newEmptyStack(baseGen), nil
	}

	segs := make([]*Segment, 0, len(paths))
	closeAll := func() {
		for _, s := range segs {
			_ = s.Close()
		}
	}

	for i, path := range paths {
		seg, err := Open(path, opts...)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("delta: open stack segment[%d] (%q): %w", i, path, err)
		}
		segs = append(segs, seg)
	}

	st, err := buildStack(segs)
	if err != nil {
		closeAll()
		return nil, err
	}
	return st, nil
}

// OpenStackBytes opens 0..N in-memory VDELTA01 delta images in ascending
// DeltaSeq order, enforcing matching BaseGen and strictly monotonic DeltaSeq.
func OpenStackBytes(blobs [][]byte, opts ...OpenOption) (*DeltaStack, error) {
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if len(blobs) == 0 {
		var baseGen uint64
		if cfg.checkBaseGen {
			baseGen = cfg.expectedBaseGen
		}
		return newEmptyStack(baseGen), nil
	}

	segs := make([]*Segment, 0, len(blobs))
	closeAll := func() {
		for _, s := range segs {
			_ = s.Close()
		}
	}

	for i, data := range blobs {
		seg, err := OpenBytes(data, opts...)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("delta: open stack blob[%d]: %w", i, err)
		}
		segs = append(segs, seg)
	}

	st, err := buildStack(segs)
	if err != nil {
		closeAll()
		return nil, err
	}
	return st, nil
}

func newEmptyStack(baseGen uint64) *DeltaStack {
	return &DeltaStack{
		drainCh: make(chan struct{}),
		baseGen: baseGen,
	}
}

func buildStack(segs []*Segment) (*DeltaStack, error) {
	if len(segs) == 0 {
		return newEmptyStack(0), nil
	}
	if uint64(len(segs)) >= math.MaxUint32 {
		return nil, fmt.Errorf("%w: stack segment count exceeds uint32", ErrTooLarge)
	}

	baseGen := segs[0].BaseGen()
	prevSeq := segs[0].DeltaSeq()
	for i := 1; i < len(segs); i++ {
		if segs[i].BaseGen() != baseGen {
			return nil, fmt.Errorf("%w: %w: segment[%d] base_gen %d != segment[0] base_gen %d",
				ErrInvalidStack, ErrBaseGenMismatch, i, segs[i].BaseGen(), baseGen)
		}
		curSeq := segs[i].DeltaSeq()
		if curSeq <= prevSeq {
			return nil, fmt.Errorf("%w: %w: segment[%d] delta_seq %d <= previous %d",
				ErrInvalidStack, ErrInvalidDeltaSeq, i, curSeq, prevSeq)
		}
		prevSeq = curSeq
	}

	st := &DeltaStack{
		drainCh:          make(chan struct{}),
		baseGen:          baseGen,
		segments:         segs,
		deltaShadowMasks: make([][]uint64, len(segs)),
	}

	// 1. Build unified merged base shadow mask (deduplicated union across all deltas).
	var totalBaseHint uint64
	for _, seg := range segs {
		totalBaseHint += uint64(seg.ShadowedBaseCount())
	}
	if totalBaseHint > 0 {
		if totalBaseHint > uint64(math.MaxInt)/4 {
			return nil, fmt.Errorf("%w: merged base shadow count exceeds platform limit", ErrTooLarge)
		}
		allBase := make([]uint32, 0, int(totalBaseHint))
		for _, seg := range segs {
			if err := seg.runGuarded(func() error {
				for i := uint32(0); i < seg.shadowBaseCount; i++ {
					off := int(i) * 4
					allBase = append(allBase, binary.LittleEndian.Uint32(seg.shadowOrdsBytes[off:off+4]))
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		slices.Sort(allBase)
		allBase = slices.Compact(allBase)
		st.shadowedBaseCount = uint64(len(allBase))

		if len(allBase) > 0 {
			minW := allBase[0] >> 6
			maxW := allBase[len(allBase)-1] >> 6
			spanWords := uint64(maxW) - uint64(minW) + 1
			if spanWords <= maxDenseBitsetWords {
				words := make([]uint64, int(spanWords))
				for _, ord := range allBase {
					words[int((ord>>6)-minW)] |= uint64(1) << (ord & 63)
				}
				st.baseMaskBaseWord = minW
				st.baseMaskWords = words
			} else {
				st.baseMaskSparse = allBase
			}
		}
	}

	// 2. Fold ExternalIDs oldest-to-newest: latest delta wins for both updates
	// and tombstones, shadowing superseded earlier-delta documents.
	type liveRef struct {
		deltaIdx   uint32
		localOrd   uint32
		tokenCount uint32
	}
	liveMap := make(map[uint64]liveRef)
	tombstonedSet := make(map[uint64]struct{})
	var shadowedEarlierCount uint64

	markDeltaShadowed := func(deltaIdx, localOrd uint32) {
		mask := st.deltaShadowMasks[deltaIdx]
		if mask == nil {
			nWords := int((uint64(segs[deltaIdx].DocCount()) + 63) >> 6)
			mask = make([]uint64, nWords)
			st.deltaShadowMasks[deltaIdx] = mask
		}
		wIdx := int(localOrd >> 6)
		bit := uint64(1) << (localOrd & 63)
		if mask[wIdx]&bit == 0 {
			mask[wIdx] |= bit
			shadowedEarlierCount++
		}
	}

	for deltaIdx, seg := range segs {
		if err := seg.runGuarded(func() error {
			// Step A: Apply this delta's tombstoned ExternalIDs against earlier deltas.
			for i := uint32(0); i < seg.extTombstoneCount; i++ {
				off := int(i) * 8
				extID := binary.LittleEndian.Uint64(seg.extTombBytes[off : off+8])
				if prev, exists := liveMap[extID]; exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
					delete(liveMap, extID)
				}
				tombstonedSet[extID] = struct{}{}
			}

			// Step B: Apply this delta's documents (shadowing earlier deltas, and
			// resurrecting any previously tombstoned ExternalID).
			docCount := seg.header.DocCount
			for localOrd := uint32(0); localOrd < docCount; localOrd++ {
				d := seg.docPinned(localOrd)
				if prev, exists := liveMap[d.ExternalID]; exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
				}
				delete(tombstonedSet, d.ExternalID)
				liveMap[d.ExternalID] = liveRef{
					deltaIdx:   uint32(deltaIdx),
					localOrd:   localOrd,
					tokenCount: d.TokenCount,
				}
				st.liveDocCount++
				newTokens, carry := bits.Add64(st.liveTokens, uint64(d.TokenCount), 0)
				if carry != 0 {
					return fmt.Errorf("%w: live token count overflows uint64", ErrTooLarge)
				}
				st.liveTokens = newTokens
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}

	// 3. Freeze flat zero-pointer open-addressed hash table for live ExternalIDs.
	if len(liveMap) > 0 {
		capSlots := nextPowerOfTwo64(uint64(len(liveMap)) * 2)
		if capSlots < 8 {
			capSlots = 8
		}
		if capSlots > uint64(math.MaxInt)/16 {
			return nil, fmt.Errorf("%w: live external ID table exceeds platform limit", ErrTooLarge)
		}
		tbl := make([]liveExtSlot, int(capSlots))
		mask := capSlots - 1
		seed := baseGen ^ (prevSeq * 0x9e3779b97f4a7c15) ^ 0x517cc1b727220a95
		for extID, ref := range liveMap {
			slot := fmix64(extID^seed) & mask
			for tbl[slot].deltaIdxPlus1 != 0 {
				slot = (slot + 1) & mask
			}
			tbl[slot] = liveExtSlot{
				extID:         extID,
				deltaIdxPlus1: ref.deltaIdx + 1,
				localOrd:      ref.localOrd,
			}
		}
		st.liveExtTable = tbl
		st.liveExtMask = mask
		st.liveExtSeed = seed
	}

	// 4. Freeze sorted tombstoned ExternalIDs slice.
	if len(tombstonedSet) > 0 {
		tomb := make([]uint64, 0, len(tombstonedSet))
		for id := range tombstonedSet {
			tomb = append(tomb, id)
		}
		slices.Sort(tomb)
		st.tombstonedExtIDs = tomb
	}

	// 5. If any earlier-delta documents were shadowed, precompute exact per-term
	// shadowed-delta-doc DF adjustments so TermDFDelta stays O(N log V) and 0 allocs/op.
	if shadowedEarlierCount > 0 {
		overwritten := make(map[string]uint64)
		for deltaIdx, seg := range segs {
			mask := st.deltaShadowMasks[deltaIdx]
			if len(mask) == 0 {
				continue
			}
			if err := seg.runGuarded(func() error {
				nTerms := seg.termCount
				for tIdx := uint32(0); tIdx < nTerms; tIdx++ {
					termBytes, _ := seg.termEntryPinned(tIdx)
					raw, df, found := seg.postingSliceByIdxPinned(tIdx)
					if !found {
						continue
					}
					var shadowedInTerm uint64
					pos := 0
					var prev uint32
					for p := uint32(0); p < df; p++ {
						deltaOrd, n := binary.Uvarint(raw[pos:])
						if n <= 0 {
							break
						}
						pos += n
						var localOrd uint32
						if p == 0 {
							localOrd = uint32(deltaOrd)
						} else {
							localOrd = prev + 1 + uint32(deltaOrd)
						}
						prev = localOrd
						_, n = binary.Uvarint(raw[pos:])
						if n <= 0 {
							break
						}
						pos += n
						if mask[localOrd>>6]&(uint64(1)<<(localOrd&63)) != 0 {
							shadowedInTerm++
						}
					}
					if shadowedInTerm > 0 {
						overwritten[string(termBytes)] += shadowedInTerm
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		if len(overwritten) > 0 {
			terms := make([]string, 0, len(overwritten))
			var totalBytes uint64
			for t := range overwritten {
				terms = append(terms, t)
				totalBytes += uint64(len(t))
			}
			if totalBytes > math.MaxUint32 || totalBytes > uint64(math.MaxInt) {
				return nil, fmt.Errorf("%w: overwritten term table exceeds platform limit", ErrTooLarge)
			}
			slices.Sort(terms)
			entries := make([]overwrittenTermEntry, len(terms))
			blob := make([]byte, 0, int(totalBytes))
			for i, t := range terms {
				c := overwritten[t]
				if c > math.MaxUint32 {
					c = math.MaxUint32
				}
				entries[i] = overwrittenTermEntry{
					off:    uint32(len(blob)),
					length: uint32(len(t)),
					count:  uint32(c),
				}
				blob = append(blob, t...)
			}
			st.overwrittenEntries = entries
			st.overwrittenBlob = blob
		}
	}

	return st, nil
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

// Segment returns the deltaIdx-th underlying immutable Segment, or nil if
// deltaIdx is out of bounds or st is closed.
func (st *DeltaStack) Segment(deltaIdx int) *Segment {
	if st == nil || st.Closed() || deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return nil
	}
	return st.segments[deltaIdx]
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

// ShadowedBaseCount returns the exact deduplicated number of base segment
// ordinals shadowed across all stacked deltas.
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
// stack (tombstoned in some delta and not resurrected by that delta or a newer
// delta). Zero allocations.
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
// Zero allocations.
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
	pos := 0
	var prev uint32
	for i := uint32(0); i < df; i++ {
		deltaOrd, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			break
		}
		pos += n
		var localOrd uint32
		if i == 0 {
			localOrd = uint32(deltaOrd)
		} else {
			localOrd = prev + 1 + uint32(deltaOrd)
		}
		prev = localOrd

		tfMinus1, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			break
		}
		pos += n
		if len(mask) > 0 && (mask[localOrd>>6]&(uint64(1)<<(localOrd&63))) != 0 {
			continue
		}
		if !fn(deltaIdx, localOrd, uint32(tfMinus1)+1) {
			return false
		}
	}
	return true
}

// TermDFDelta returns:
//   - added: the exact count of live (non-shadowed) delta documents across the
//     stack containing term (matching the count yielded by ForEachLivePosting),
//   - shadowed: the sum of Section 5 ShadowedTermDF adjustments across all
//     deltas in the stack for term (recording shadowed base documents).
//
// Runs in O(N log V) with 0 allocs/op.
func (st *DeltaStack) TermDFDelta(term string) (added uint32, shadowed uint32) {
	if term == "" || !st.pin() {
		return 0, 0
	}
	defer st.unpin()

	var rawAdded, sumShadowed uint64
	for _, seg := range st.segments {
		rawAdded += uint64(seg.TermDF(term))
		sumShadowed += uint64(seg.ShadowedTermDF(term))
	}
	overwritten := uint64(st.lookupOverwrittenTermDF(term))
	if rawAdded > overwritten {
		rawAdded -= overwritten
	} else {
		rawAdded = 0
	}
	if rawAdded > math.MaxUint32 {
		rawAdded = math.MaxUint32
	}
	if sumShadowed > math.MaxUint32 {
		sumShadowed = math.MaxUint32
	}
	return uint32(rawAdded), uint32(sumShadowed)
}

func (st *DeltaStack) lookupOverwrittenTermDF(term string) uint32 {
	entries := st.overwrittenEntries
	if len(entries) == 0 {
		return 0
	}
	blob := st.overwrittenBlob
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := entries[mid]
		if compareBytesString(blob[e.off:e.off+e.length], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0
	}
	e := entries[lo]
	if compareBytesString(blob[e.off:e.off+e.length], term) != 0 {
		return 0
	}
	return e.count
}

// ForEachShadowedBaseOrdinal iterates the deduplicated union of all shadowed
// base ordinals in strictly increasing order until exhausted or fn returns
// false. Zero allocations.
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
