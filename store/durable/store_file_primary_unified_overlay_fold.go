package durable

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// primaryWaitingLeaf is a leaf with waiting records and the key of one of them.
type primaryWaitingLeaf struct {
	bucket storeio.BucketID
	key    []byte
}

// appendWaitingLeaves adds each leaf that got records since the last fold to
// dst. The keys borrow the overlay arena.
func (o *primaryUnifiedOverlay) appendWaitingLeaves(dst []primaryWaitingLeaf) ([]primaryWaitingLeaf, error) {
	if o == nil || !o.directoryReady.Load() {
		return dst, nil
	}
	folded := o.folded.Load()
	for i := range o.usedBuckets {
		head := o.buckets[i].head.Load()
		if head == 0 || int(head) > len(o.records) {
			continue
		}
		record := &o.records[head-1]
		if record.generation <= folded {
			continue
		}
		end := record.keyOffset + uint32(record.keyLen)
		if end > uint32(len(o.arena)) {
			return dst, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, primaryWaitingLeaf{
			bucket: storeio.BucketID(record.bucket),
			key:    o.arena[record.keyOffset:end:end],
		})
	}
	return dst, nil
}

// pendingTablets counts the tablets of the buckets dirtied since the last fold.
func (o *primaryUnifiedOverlay) pendingTablets() int {
	if o == nil || !o.directoryReady.Load() {
		return 0
	}
	folded := o.folded.Load()
	var space [64]uint32
	seen, last := space[:0], uint32(math.MaxUint32)
	for i := range o.usedBuckets {
		head := o.buckets[i].head.Load()
		if head == 0 || int(head) > len(o.records) || o.records[head-1].generation <= folded {
			continue
		}
		tablet, _, ok := storeio.SplitTabletLocalIdentityBucket(o.records[head-1].bucket)
		if !ok || tablet == last || slices.Contains(seen, tablet) {
			continue
		}
		seen, last = append(seen, tablet), tablet
	}
	return len(seen)
}

// applyBucket coalesces this bucket to its newest visible record per key, then
// applies that final state to the lexical base rows. Deletes run first so an
// otherwise-full base can make room for same-window inserts without retaining
// the raw generation history on the stack.
func (o *primaryUnifiedOverlay) applyBucket(
	records []storeio.CommonPrimaryLeafRecord,
	bucket storeio.BucketID,
	generation uint64,
) ([]storeio.CommonPrimaryLeafRecord, error) {
	var indexStack [storeio.CommonPrimaryLeafWideSlots]uint32
	indexes, err := o.appendLatestBucketRecords(indexStack[:0], bucket, generation)
	if err != nil {
		return records, err
	}
	for _, phase := range [...]uint8{
		primaryUnifiedOverlayDelete,
		primaryUnifiedOverlayPut,
	} {
		for _, index := range indexes {
			record := &o.records[index]
			if record.kind != phase {
				continue
			}
			keyEnd := record.keyOffset + uint32(record.keyLen)
			if keyEnd > uint32(len(o.arena)) {
				return records, storeio.ErrCommonPrimaryLeafCorrupt
			}
			key := o.arena[record.keyOffset:keyEnd:keyEnd]
			lo, hi := 0, len(records)
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if bytes.Compare(records[mid].Key, key) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			found := lo < len(records) && bytes.Equal(records[lo].Key, key)
			switch record.kind {
			case primaryUnifiedOverlayPut:
				valueEnd := record.valueOff + record.valueLen
				if valueEnd > uint32(len(o.arena)) || record.valueLen == 0 {
					return records, storeio.ErrCommonPrimaryLeafCorrupt
				}
				row := storeio.CommonPrimaryLeafRecord{
					Slot: record.slot,
					Key:  key,
					Value: storeio.CommonPrimaryLeafValue{
						Inline: o.arena[record.valueOff:valueEnd:valueEnd],
					},
				}
				if found {
					records[lo] = row
					continue
				}
				if len(records) == cap(records) {
					return records, storeio.ErrCommonPrimaryLeafFull
				}
				records = records[:len(records)+1]
				copy(records[lo+1:], records[lo:len(records)-1])
				records[lo] = row
			case primaryUnifiedOverlayDelete:
				// Insert -> Delete has no base row but is a valid coalesced final
				// absence. A base-backed tombstone removes the existing row.
				if !found {
					continue
				}
				copy(records[lo:], records[lo+1:])
				records[len(records)-1] = storeio.CommonPrimaryLeafRecord{}
				records = records[:len(records)-1]
			default:
				return records, storeio.ErrCommonPrimaryLeafCorrupt
			}
		}
	}
	return records, nil
}

// errPrimaryOverlayShared reports a leaf with more waiting rows than slots to a
// caller with room for one row per slot.
var errPrimaryOverlayShared = fmt.Errorf("%w: more waiting rows than slots", storeio.ErrCommonPrimaryLeafCorrupt)

// latestBucketRecordsUnordered collects the newest visible overlay record per
// stable slot for one bucket. Its compact output is in slot order, not lexical
// order. A stable slot belongs to one key throughout an overlay window, so the
// caller-owned 256-entry dst doubles as an O(1) slot-index table during the
// history walk. The native replacement patcher accepts arbitrary input order
// and independently proves each key's admitted rank and slot, avoiding an
// unnecessary quadratic sort on its hot fold path.
func (o *primaryUnifiedOverlay) latestBucketRecordsUnordered(
	dst *[storeio.CommonPrimaryLeafWideSlots]uint32,
	bucket storeio.BucketID,
	generation uint64,
) (int, error) {
	if o == nil || dst == nil {
		return 0, nil
	}
	folded := o.folded.Load()
	bucketSlot, found := o.bucketSlot(bucket)
	if !found {
		return 0, nil
	}
	return o.latestBucketRecordsUnorderedFromHead(
		dst, bucket, o.buckets[bucketSlot].head.Load(), folded, generation,
	)
}

// latestBucketRecordsUnorderedFromHead is the immutable-history form used by
// a current scan after it releases the structural fence. The scan captures
// head and folded with its visible generation; a later fold may clear the live
// bucket directory, but an active reader pin prevents recycling these records
// and their arena while this captured chain is traversed.
func (o *primaryUnifiedOverlay) latestBucketRecordsUnorderedFromHead(
	dst *[storeio.CommonPrimaryLeafWideSlots]uint32,
	bucket storeio.BucketID,
	head uint32,
	afterGeneration, generation uint64,
) (int, error) {
	if o == nil || dst == nil || head == 0 || generation <= afterGeneration {
		return 0, nil
	}
	if o.bucketMultiSlot(bucket) {
		out, err := o.appendLatestBucketRecordsMultiSlotFromHead(
			dst[:0], bucket, head, afterGeneration, generation,
		)
		if err != nil {
			return 0, err
		}
		if len(out) > len(dst) {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return len(out), nil
	}
	first := head
	records := o.records
	recordsLen := uint32(len(records))
	arena := o.arena
	arenaLen := uint64(len(arena))
	bucket32 := uint32(bucket)
	count := int(o.count.Load())
	if count > len(records) {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	count32 := uint32(count)
	used := o.used.Load()
	if used > uint32(len(arena)) {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	used64 := uint64(used)
	var seenSlots [storeio.CommonPrimaryLeafWideSlots / 64]uint64
	n := 0
	newerGeneration := uint64(0)
	for head != 0 {
		// publish exposes the bucket head before count/used, while the owning
		// table generation remains old. A snapshot can therefore encounter
		// one completely initialized future record beyond those two watermarks.
		// Validate it against immutable backing storage, but require the tighter
		// published watermarks before accepting any record visible at generation.
		if head > recordsLen {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		index := head - 1
		record := &records[index]
		if record.bucket != bucket32 {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		// A checkpoint-group batch publishes several immutable records at one
		// generation. Equal generations are valid while record indexes in the
		// bucket chain must still decrease strictly.
		if record.generation == 0 ||
			newerGeneration != 0 && record.generation > newerGeneration {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		newerGeneration = record.generation
		if record.generation <= afterGeneration {
			break
		}
		next := record.bucketPrevious
		if next >= head && next != 0 {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		head = next
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
		if record.keyLen == 0 || keyEnd > arenaLen ||
			uint64(record.valueOff) != keyEnd ||
			valueEnd > arenaLen ||
			record.kind == primaryUnifiedOverlayPut &&
				record.valueLen == 0 ||
			record.kind == primaryUnifiedOverlayDelete && record.valueLen != 0 ||
			record.kind != primaryUnifiedOverlayPut &&
				record.kind != primaryUnifiedOverlayDelete {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.generation > generation {
			continue
		}
		if index >= count32 || valueEnd > used64 {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		slot := int(record.slot)
		word := slot >> 6
		bit := uint64(1) << uint(slot&63)
		if seenSlots[word]&bit != 0 {
			other := &records[dst[slot]]
			otherEnd := uint64(other.keyOffset) + uint64(other.keyLen)
			if other.keyLen == 0 || otherEnd > used64 {
				return 0, storeio.ErrCommonPrimaryLeafCorrupt
			}
			if !bytes.Equal(
				arena[record.keyOffset:uint32(keyEnd):uint32(keyEnd)],
				arena[other.keyOffset:uint32(otherEnd):uint32(otherEnd)],
			) {
				// Two keys share the slot of a leaf with more waiting rows than
				// slots. Its bucket says so only until the next fold.
				out, err := o.appendLatestBucketRecordsMultiSlotFromHead(
					dst[:0], bucket, first, afterGeneration, generation,
				)
				if err != nil {
					return 0, err
				}
				if len(out) > len(dst) {
					return 0, errPrimaryOverlayShared
				}
				return len(out), nil
			}
			// A same-generation bucket chain is valid only for distinct final
			// keys from one checkpoint batch. prepareBatch rejects duplicate
			// keys, so seeing the same stable slot again at that generation
			// cannot be a legitimate batch and must fail closed. This also keeps
			// an older record whose generation was forged forward from being
			// silently coalesced with the newer record above.
			if record.generation == other.generation {
				return 0, storeio.ErrCommonPrimaryLeafCorrupt
			}
			continue
		}
		if n == len(dst) {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		seenSlots[word] |= bit
		dst[slot] = uint32(index)
		n++
	}
	// Compact the slot-index table in place using word-level trailing-zero
	// iteration. Slot order stays strictly ascending, so the write cursor never
	// overtakes an unread slot.
	n = 0
	for wordIdx, word := range seenSlots {
		base := wordIdx << 6
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			dst[n] = dst[base+bit]
			n++
			word &= word - 1
		}
	}
	return n, nil
}

// latestBucketRecords returns the unordered slot census in lexical key order
// for merge/scan callers. Sorting also makes duplicate keys assigned to
// distinct slots adjacent, preserving the full corruption check for every
// structural consumer.
func (o *primaryUnifiedOverlay) latestBucketRecords(
	dst *[storeio.CommonPrimaryLeafWideSlots]uint32,
	bucket storeio.BucketID,
	generation uint64,
) (int, error) {
	n, err := o.latestBucketRecordsUnordered(dst, bucket, generation)
	if err != nil || n == 0 {
		return n, err
	}
	return o.sortLatestBucketRecords(dst, n)
}

func (o *primaryUnifiedOverlay) bucketMultiSlot(bucket storeio.BucketID) bool {
	if o == nil || !o.directoryReady.Load() {
		return false
	}
	slot, found := o.bucketSlot(bucket)
	return found && o.buckets[slot].multiSlot.Load()
}

type primaryUnifiedMultiSlotScratch struct {
	slots  []uint32 // 1-based index into out
	epochs []uint32
	epoch  uint32
}

var primaryUnifiedMultiSlotPool = sync.Pool{
	New: func() any {
		return &primaryUnifiedMultiSlotScratch{
			slots:  make([]uint32, 1024),
			epochs: make([]uint32, 1024),
		}
	},
}

func (s *primaryUnifiedMultiSlotScratch) reset(minCap int) {
	if len(s.slots) < minCap {
		size := len(s.slots)
		if size < 1024 {
			size = 1024
		}
		for size < minCap {
			size <<= 1
		}
		s.slots = make([]uint32, size)
		s.epochs = make([]uint32, size)
		s.epoch = 1
		return
	}
	s.epoch++
	if s.epoch == 0 {
		clear(s.epochs)
		s.epoch = 1
	}
}

func (s *primaryUnifiedMultiSlotScratch) grow(out []uint32, records []primaryUnifiedOverlayRecord) {
	newSize := len(s.slots) << 1
	if newSize < 1024 {
		newSize = 1024
	}
	s.slots = make([]uint32, newSize)
	s.epochs = make([]uint32, newSize)
	s.epoch = 1
	mask := uint64(newSize - 1)
	for pos, recIdx := range out {
		slot := records[recIdx].hash & mask
		for s.epochs[slot] == s.epoch {
			slot = (slot + 1) & mask
		}
		s.epochs[slot] = s.epoch
		s.slots[slot] = uint32(pos + 1)
	}
}

func (o *primaryUnifiedOverlay) appendLatestBucketRecordsUnordered(
	dst []uint32,
	bucket storeio.BucketID,
	generation uint64,
) ([]uint32, error) {
	if o == nil {
		return dst[:0], nil
	}
	folded := o.folded.Load()
	bucketSlot, found := o.bucketSlot(bucket)
	if !found {
		return dst[:0], nil
	}
	entry := &o.buckets[bucketSlot]
	return o.appendLatestBucketRecordsUnorderedFromHead(
		dst, bucket, entry.head.Load(), folded, generation,
	)
}

func (o *primaryUnifiedOverlay) appendLatestBucketRecordsUnorderedFromHead(
	dst []uint32,
	bucket storeio.BucketID,
	head uint32,
	afterGeneration, generation uint64,
) ([]uint32, error) {
	if o == nil || head == 0 || generation <= afterGeneration {
		return dst[:0], nil
	}
	if !o.bucketMultiSlot(bucket) {
		var stack [storeio.CommonPrimaryLeafWideSlots]uint32
		n, err := o.latestBucketRecordsUnorderedFromHead(
			&stack, bucket, head, afterGeneration, generation,
		)
		if err == nil {
			return append(dst[:0], stack[:n]...), nil
		} else if err != errPrimaryOverlayShared {
			return dst[:0], err
		}
	}
	return o.appendLatestBucketRecordsMultiSlotFromHead(
		dst, bucket, head, afterGeneration, generation,
	)
}

func (o *primaryUnifiedOverlay) appendLatestBucketRecordsMultiSlotFromHead(
	dst []uint32,
	bucket storeio.BucketID,
	head uint32,
	afterGeneration, generation uint64,
) ([]uint32, error) {
	records := o.records
	recordsLen := uint32(len(records))
	arena := o.arena
	arenaLen := uint64(len(arena))
	bucket32 := uint32(bucket)
	count := int(o.count.Load())
	if count > len(records) {
		return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
	}
	count32 := uint32(count)
	used := o.used.Load()
	if used > uint32(len(arena)) {
		return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
	}
	used64 := uint64(used)
	scratch := primaryUnifiedMultiSlotPool.Get().(*primaryUnifiedMultiSlotScratch)
	scratch.reset(1024)
	defer primaryUnifiedMultiSlotPool.Put(scratch)
	out := dst[:0]
	newerGeneration := uint64(0)
	for head != 0 {
		if head > recordsLen {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		index := head - 1
		record := &records[index]
		if record.bucket != bucket32 {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.generation == 0 ||
			newerGeneration != 0 && record.generation > newerGeneration {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		newerGeneration = record.generation
		if record.generation <= afterGeneration {
			break
		}
		next := record.bucketPrevious
		if next >= head && next != 0 {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		head = next
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
		if record.keyLen == 0 || keyEnd > arenaLen ||
			uint64(record.valueOff) != keyEnd ||
			valueEnd > arenaLen ||
			record.kind == primaryUnifiedOverlayPut &&
				record.valueLen == 0 ||
			record.kind == primaryUnifiedOverlayDelete && record.valueLen != 0 ||
			record.kind != primaryUnifiedOverlayPut &&
				record.kind != primaryUnifiedOverlayDelete {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.generation > generation {
			continue
		}
		if index >= count32 || valueEnd > used64 {
			return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
		}
		if len(out)*2 >= len(scratch.slots) {
			scratch.grow(out, records)
		}
		key := arena[record.keyOffset:uint32(keyEnd):uint32(keyEnd)]
		mask := uint64(len(scratch.slots) - 1)
		slot := record.hash & mask
		dup := false
		for scratch.epochs[slot] == scratch.epoch {
			otherIdx := out[scratch.slots[slot]-1]
			other := &records[otherIdx]
			if other.hash == record.hash && other.keyLen == record.keyLen {
				otherEnd := uint64(other.keyOffset) + uint64(other.keyLen)
				if other.keyLen == 0 || otherEnd > used64 {
					return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
				}
				if bytes.Equal(arena[other.keyOffset:uint32(otherEnd):uint32(otherEnd)], key) {
					if record.generation == other.generation {
						return dst[:0], storeio.ErrCommonPrimaryLeafCorrupt
					}
					dup = true
					break
				}
			}
			slot = (slot + 1) & mask
		}
		if dup {
			continue
		}
		scratch.epochs[slot] = scratch.epoch
		scratch.slots[slot] = uint32(len(out) + 1)
		out = append(out, uint32(index))
	}
	return out, nil
}

func (o *primaryUnifiedOverlay) appendLatestBucketRecords(
	dst []uint32,
	bucket storeio.BucketID,
	generation uint64,
) ([]uint32, error) {
	out, err := o.appendLatestBucketRecordsUnordered(dst, bucket, generation)
	if err != nil || len(out) == 0 {
		return out, err
	}
	n, err := o.sortLatestBucketRecordsSlice(out)
	if err != nil {
		return dst[:0], err
	}
	return out[:n], nil
}

func (o *primaryUnifiedOverlay) appendLatestBucketRecordsFromHead(
	dst []uint32,
	bucket storeio.BucketID,
	head uint32,
	afterGeneration, generation uint64,
) ([]uint32, error) {
	out, err := o.appendLatestBucketRecordsUnorderedFromHead(
		dst, bucket, head, afterGeneration, generation,
	)
	if err != nil || len(out) == 0 {
		return out, err
	}
	n, err := o.sortLatestBucketRecordsSlice(out)
	if err != nil {
		return dst[:0], err
	}
	return out[:n], nil
}

func (o *primaryUnifiedOverlay) sortLatestBucketRecords(
	dst *[storeio.CommonPrimaryLeafWideSlots]uint32,
	n int,
) (int, error) {
	return o.sortLatestBucketRecordsSlice(dst[:n])
}

func (o *primaryUnifiedOverlay) sortLatestBucketRecordsSlice(
	dst []uint32,
) (int, error) {
	n := len(dst)
	if n <= 1 {
		return n, nil
	}
	records := o.records
	arena := o.arena
	const insertionSortLimit = 12
	if n <= insertionSortLimit {
		for i := 1; i < n; i++ {
			index := dst[i]
			record := &records[index]
			end := record.keyOffset + uint32(record.keyLen)
			key := arena[record.keyOffset:end:end]
			at := i
			for at > 0 {
				previous := &records[dst[at-1]]
				previousEnd := previous.keyOffset + uint32(previous.keyLen)
				previousKey :=
					arena[previous.keyOffset:previousEnd:previousEnd]
				if bytes.Compare(previousKey, key) <= 0 {
					break
				}
				dst[at] = dst[at-1]
				at--
			}
			dst[at] = index
		}
	} else {
		slices.SortFunc(dst[:n], func(a, b uint32) int {
			left := &records[a]
			leftEnd := left.keyOffset + uint32(left.keyLen)
			right := &records[b]
			rightEnd := right.keyOffset + uint32(right.keyLen)
			return bytes.Compare(
				arena[left.keyOffset:leftEnd:leftEnd],
				arena[right.keyOffset:rightEnd:rightEnd],
			)
		})
	}
	// Stable-slot identity catches the common corruption case during the history
	// walk. Sorting makes the converse invariant equally cheap to verify: the
	// same key may not be assigned to two distinct stable slots.
	for i := 1; i < n; i++ {
		previous := &records[dst[i-1]]
		previousEnd := previous.keyOffset + uint32(previous.keyLen)
		current := &records[dst[i]]
		currentEnd := current.keyOffset + uint32(current.keyLen)
		if bytes.Equal(
			arena[previous.keyOffset:previousEnd:previousEnd],
			arena[current.keyOffset:currentEnd:currentEnd],
		) {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	return n, nil
}

// checkpointDescs exposes every raw overlay publication in
// (afterGeneration, targetGeneration] in generation order as pointer-free
// arena descriptors.
func (o *primaryUnifiedOverlay) checkpointDescs(
	dst []journalDeltaDesc,
	afterGeneration, targetGeneration uint64,
) (descs []journalDeltaDesc, complete bool, err error) {
	dst = dst[:0]
	if o == nil || targetGeneration <= afterGeneration {
		return dst, targetGeneration == afterGeneration, nil
	}
	count := min(int(o.count.Load()), len(o.records))
	expected := afterGeneration + 1
	for i := 0; i < count; i++ {
		record := &o.records[i]
		if record.generation <= afterGeneration {
			continue
		}
		if record.generation > targetGeneration {
			break
		}
		if record.generation != expected || len(dst) == cap(dst) {
			return dst[:0], false, nil
		}
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
		if record.keyLen == 0 ||
			keyEnd > uint64(len(o.arena)) ||
			valueEnd > uint64(len(o.arena)) {
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		desc := journalDeltaDesc{
			keyOff: record.keyOffset,
			keyLen: uint32(record.keyLen),
		}
		switch record.kind {
		case primaryUnifiedOverlayPut:
			if record.valueLen == 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			desc.kind = storeio.RecoveryRecordKindPut
			desc.valOff = record.valueOff
			desc.valLen = record.valueLen
		case primaryUnifiedOverlayDelete:
			if record.valueLen != 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			desc.kind = storeio.RecoveryRecordKindDelete
		default:
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, desc)
		expected++
	}
	return dst, expected == targetGeneration+1, nil
}

// checkpointEntries exposes every raw overlay publication in
// (afterGeneration, targetGeneration] in generation order as one recovery
// journal batch. It deliberately does not coalesce repeated keys: the ordinary
// mutation path advances the public generation once per entry during replay, so
// retaining one entry per logical generation makes recovery land exactly on the
// flushed target even for Put->Delete->Put windows.
//
// complete is true only when the interval contains exactly one overlay record
// for each consecutive generation. A structural, overflow, batch, snapshot-COW
// or online-index publication therefore creates a gap (or duplicate generation)
// and forces the caller onto the physical root-fold checkpoint.
func (o *primaryUnifiedOverlay) checkpointEntries(
	dst []storeio.RecoveryBatchEntry,
	afterGeneration, targetGeneration uint64,
) (entries []storeio.RecoveryBatchEntry, complete bool, err error) {
	// Compact fold certificates are
	// relative to the immutable routed leaf, whereas journal entries replay
	// sequentially against the preceding logical value. Reusing a base-relative
	// certificate after another same-key overlay mutation would splice the wrong
	// preimage, so the current journal delta always emits complete Put/Delete
	// entries.
	dst = dst[:0]
	if o == nil || targetGeneration <= afterGeneration {
		return dst, targetGeneration == afterGeneration, nil
	}
	count := min(int(o.count.Load()), len(o.records))
	expected := afterGeneration + 1
	for i := 0; i < count; i++ {
		record := &o.records[i]
		if record.generation <= afterGeneration {
			continue
		}
		if record.generation > targetGeneration {
			break
		}
		if record.generation != expected || len(dst) == cap(dst) {
			return dst[:0], false, nil
		}
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
		if record.keyLen == 0 ||
			keyEnd > uint64(len(o.arena)) ||
			valueEnd > uint64(len(o.arena)) {
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		entry := storeio.RecoveryBatchEntry{
			Key: o.arena[record.keyOffset:keyEnd:keyEnd],
		}
		switch record.kind {
		case primaryUnifiedOverlayPut:
			if record.valueLen == 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			entry.Kind = storeio.RecoveryRecordKindPut
			entry.Value = o.arena[record.valueOff:valueEnd:valueEnd]
		case primaryUnifiedOverlayDelete:
			if record.valueLen != 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			entry.Kind = storeio.RecoveryRecordKindDelete
		default:
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, entry)
		expected++
	}
	return dst, expected == targetGeneration+1, nil
}

func searchFoldBoundaryInline(inline []atomic.Uint64, n int, generation uint64) uint64 {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if inline[mid].Load() < generation {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	return inline[lo-1].Load()
}

func searchFoldBoundarySlice(ov []uint64, n int, generation uint64) uint64 {
	if len(ov) < n {
		n = len(ov)
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ov[mid] < generation {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	return ov[lo-1]
}

func (o *primaryUnifiedOverlay) staleBoundaryBefore(generation uint64) uint64 {
	n := int(o.foldCount.Load())
	if n == 0 {
		return 0
	}
	if n <= len(o.foldInline) {
		return searchFoldBoundaryInline(o.foldInline[:], n, generation)
	}
	ovPtr := o.foldOverflow.Load()
	if ovPtr == nil {
		return 0
	}
	return searchFoldBoundarySlice(*ovPtr, n, generation)
}

func appendFoldBoundary(
	inline []atomic.Uint64,
	count *atomic.Uint32,
	overflow *atomic.Pointer[[]uint64],
	generation uint64,
) {
	n := int(count.Load())
	if n < len(inline) {
		inline[n].Store(generation)
	} else {
		var next []uint64
		if n == len(inline) {
			next = make([]uint64, n+1, n*2)
			for i := range len(inline) {
				next[i] = inline[i].Load()
			}
		} else if ov := overflow.Load(); ov != nil {
			old := *ov
			if n < cap(old) {
				next = old[:n+1]
			} else {
				next = make([]uint64, n+1, max(cap(old)*2, n+1))
				copy(next, old[:n])
			}
		} else {
			next = make([]uint64, n+1)
		}
		next[n] = generation
		overflow.Store(&next)
	}
	count.Store(uint32(n + 1))
}

func (o *primaryUnifiedOverlay) recordFoldBoundary(generation uint64) {
	count := o.count.Load()
	if count == 0 {
		return
	}
	lastRecordGen := o.records[count-1].generation
	n := int(o.foldCount.Load())
	var lastBoundary uint64
	if n > 0 {
		if n <= len(o.foldInline) {
			lastBoundary = o.foldInline[n-1].Load()
		} else if ov := o.foldOverflow.Load(); ov != nil && len(*ov) >= n {
			lastBoundary = (*ov)[n-1]
		}
	}
	if lastRecordGen <= lastBoundary || generation <= lastBoundary {
		return
	}
	appendFoldBoundary(o.foldInline[:], &o.foldCount, &o.foldOverflow, generation)
}

func (o *primaryUnifiedOverlay) bucketStaleBefore(bucket storeio.BucketID, generation uint64) uint64 {
	if o == nil || !o.hasBucketFold.Load() {
		return 0
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	entry := &o.buckets[slot]
	bf := entry.foldedGen.Load()
	if bf == 0 {
		return 0
	}
	if generation > bf {
		return bf
	}
	n := int(entry.foldCount.Load())
	if n == 0 {
		return 0
	}
	if n <= len(entry.foldInline) {
		return searchFoldBoundaryInline(entry.foldInline[:], n, generation)
	}
	spill := o.bucketFoldOverflow.Load()
	if spill == nil {
		return 0
	}
	ovPtr := spill[slot].Load()
	if ovPtr == nil {
		return 0
	}
	return searchFoldBoundarySlice(*ovPtr, n, generation)
}

func (o *primaryUnifiedOverlay) recordBucketFoldBoundary(slot uint32, generation uint64) {
	b := &o.buckets[slot]
	n := int(b.foldCount.Load())
	spill := o.bucketFoldOverflow.Load()
	var last uint64
	if n > 0 {
		if n <= len(b.foldInline) {
			last = b.foldInline[n-1].Load()
		} else if ov := spill[slot].Load(); ov != nil && len(*ov) >= n {
			last = (*ov)[n-1]
		}
	}
	if generation <= last {
		return
	}
	var overflow *atomic.Pointer[[]uint64]
	if n >= len(b.foldInline) {
		if spill == nil {
			spill = new([primaryUnifiedOverlayBucketTable]atomic.Pointer[[]uint64])
			o.bucketFoldOverflow.Store(spill)
		}
		overflow = &spill[slot]
	}
	appendFoldBoundary(b.foldInline[:], &b.foldCount, overflow, generation)
}

// markBucketFolded retires one bucket's pending overlay directory while leaving
// every other waiting bucket untouched. Older concurrent readers continue to
// observe records at or below their own generation via the bucket's fold
// boundary list until a reader-free full recycle clears the arena.
func (o *primaryUnifiedOverlay) markBucketFolded(bucket storeio.BucketID, generation uint64) {
	if o == nil || !o.directoryReady.Load() {
		return
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return
	}
	entry := &o.buckets[slot]
	if entry.head.Load() == 0 {
		return
	}
	o.folds.Add(1)
	o.recordBucketFoldBoundary(slot, generation)
	entry.foldedGen.Store(generation)
	o.hasBucketFold.Store(true)
	oldReserved := uint64(entry.reservedBytes.Load())
	oldWaiting := entry.waitingBytes.Load()
	entry.head.Store(0)
	entry.reservedBytes.Store(0)
	entry.fixedBytes.Store(0)
	entry.wideKeys.Store(0)
	entry.rawBytes.Store(0)
	entry.waitingBytes.Store(0)
	entry.rows.Store(0)
	for i := range entry.insertSlots {
		entry.insertSlots[i].Store(0)
	}
	for i := range entry.usedSlots {
		entry.usedSlots[i].Store(0)
	}
	entry.usedSlotsEpoch.Store(0)
	entry.scalarBase = storeio.PageRef{}
	entry.scalarShape = 0
	entry.scalarHole = 0
	entry.scalarFixedBytes = 0
	entry.scalarSet = false
	if count := o.bucketCount.Load(); count > 0 {
		o.bucketCount.Store(count - 1)
	}
	if dirty := o.dirtyBytes.Load(); dirty >= oldReserved {
		o.dirtyBytes.Store(dirty - oldReserved)
	} else {
		o.dirtyBytes.Store(0)
	}
	if waiting := o.waitingBytes.Load(); waiting >= oldWaiting {
		o.waitingBytes.Store(waiting - oldWaiting)
	} else {
		o.waitingBytes.Store(0)
	}
}

func (o *primaryUnifiedOverlay) markFolded(generation uint64, recycle bool) {
	if o == nil {
		return
	}
	o.folds.Add(1)
	if !recycle {
		// Publish the fold boundary before advancing folded: any reader that
		// observes the new folded value also observes the full boundary prefix.
		o.recordFoldBoundary(generation)
	}
	o.folded.Store(generation)
	// The directory describes only records newer than folded. Clear it even
	// when an old epoch reader pins the global record/hash chains; those chains
	// retain the old reader's history while a later window starts from an empty
	// per-bucket directory.
	for i := range o.usedBuckets {
		bucket := &o.buckets[i]
		if bucket.head.Load() == 0 && (!recycle || bucket.foldedGen.Load() == 0) {
			continue
		}
		bucket.head.Store(0)
		bucket.reservedBytes.Store(0)
		bucket.fixedBytes.Store(0)
		bucket.wideKeys.Store(0)
		bucket.rawBytes.Store(0)
		bucket.waitingBytes.Store(0)
		bucket.rows.Store(0)
		for slot := range bucket.insertSlots {
			bucket.insertSlots[slot].Store(0)
		}
		for slot := range bucket.usedSlots {
			bucket.usedSlots[slot].Store(0)
		}
		bucket.usedSlotsEpoch.Store(0)
		bucket.scalarBase = storeio.PageRef{}
		bucket.scalarShape = 0
		bucket.scalarHole = 0
		bucket.scalarFixedBytes = 0
		bucket.scalarSet = false
		if recycle {
			bucket.foldedGen.Store(0)
			bucket.foldCount.Store(0)
			if spill := o.bucketFoldOverflow.Load(); spill != nil {
				spill[i].Store(nil)
			}
			bucket.multiSlot.Store(false)
		}
	}
	o.bucketCount.Store(0)
	o.dirtyBytes.Store(0)
	o.waitingBytes.Store(0)
	if !recycle {
		return
	}
	for i := range o.bucketsUsed {
		o.bucketsUsed[i].Store(0)
	}
	count := o.count.Load()
	// Only hash slots reached by a sparse record window can be nonzero. Avoid
	// making a small CP64 recycle pay 65,536 unrelated atomic stores; above the
	// measured locality crossover, retain the bounded sequential sweep rather
	// than scattering one store per history record. Duplicate sparse slots are
	// harmless. Records are pointer-free values overwritten completely before
	// publication, so their stale bytes never need a bulk clear.
	if count <= primaryUnifiedOverlayRecords/4 {
		for i := range count {
			record := &o.records[i]
			o.heads[record.hash&(primaryUnifiedOverlayTable-1)].Store(0)
		}
	} else {
		for i := range o.heads {
			o.heads[i].Store(0)
		}
	}
	o.count.Store(0)
	o.used.Store(0)
	o.folded.Store(0)
	o.foldCount.Store(0)
	o.foldOverflow.Store(nil)
	o.hasBucketFold.Store(false)
}

// overlay is the window that takes new records.
func (c *Table) overlay() *primaryUnifiedOverlay { return c.overlayWindow.Load() }

// overlayAt is the window with the records of a registered reader whose
// physical root is of generation root.
func (c *Table) overlayAt(root uint64) *primaryUnifiedOverlay {
	current := c.overlayWindow.Load()
	for o := current; o != nil; o = o.older.Load() {
		if o.start <= root {
			return o
		}
	}
	return current
}

// foldOverlayLocked marks every record up to generation as folded into the
// leaves of the new root. The caller holds the snapshot gate and a reader
// fence, and readers tells that some reader is still active.
//
// Without readers the window is emptied in place. A reader keeps the window it
// began with, so once it is half full the next records go to another window.
// Busy clients always leave some reader active, and without a second window
// their writes would have to rewrite a leaf each until all of them paused.
func (c *Table) foldOverlayLocked(generation uint64, readers bool) {
	o := c.overlay()
	if o == nil {
		return
	}
	o.partial.Store(false)
	o.markFolded(generation, !readers)
	if !readers {
		// Nothing reads the older windows either.
		for old := o.older.Swap(nil); old != nil; old = old.older.Swap(nil) {
			c.retireOverlayWindow(old)
		}
		return
	}
	if !o.halfUsed() {
		return
	}
	c.releaseOverlayWindows()
	next := c.overlaySpare
	c.overlaySpare = nil
	if next == nil {
		next = newLazyPrimaryUnifiedOverlay(
			o.backingBytes, int(o.bucketLimit), o.dirtyByteLimit, o.maxLeafBytes, o.parentBytes,
		)
		next.tableOwned = o.tableOwned
		next.ensureBacking()
	}
	o.end, next.start = generation, generation
	next.older.Store(o)
	c.overlayWindow.Store(next)
}

// halfUsed reports whether the window has used half of its records or bytes.
func (o *primaryUnifiedOverlay) halfUsed() bool {
	return o.count.Load() >= primaryUnifiedOverlayRecords/2 || int(o.used.Load()) >= o.backingBytes/2
}

// releaseOverlayWindows drops the older windows that no reader needs. A reader
// registers its physical root generation, and one at or past a window's end
// never looks into it.
func (c *Table) releaseOverlayWindows() {
	visible, err := c.readerFileState()
	if err != nil || visible == nil {
		return
	}
	floor := min(visible.root.Generation, c.readerSummary(visible.root.Generation).minimum)
	for link := &c.overlay().older; ; {
		old := link.Load()
		if old == nil {
			return
		}
		if old.end > floor {
			link = &old.older
			continue
		}
		link.Store(old.older.Swap(nil))
		c.retireOverlayWindow(old)
	}
}

// retireOverlayWindow empties a window that nothing reads and keeps one for
// the next replacement.
func (c *Table) retireOverlayWindow(o *primaryUnifiedOverlay) {
	if c.overlaySpare != nil {
		_ = o.releaseBacking()
		return
	}
	o.markFolded(o.folded.Load(), true)
	o.end = 0
	c.overlaySpare = o
}

func (c *Table) recyclePrimaryUnifiedOverlayIfSafe() {
	overlay := c.overlay()
	if overlay == nil || overlay.count.Load() == 0 || overlay.hasPending() {
		return
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if !c.anyActiveReaders() {
		overlay.markFolded(overlay.folded.Load(), true)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
}
