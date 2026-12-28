package durable

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func primaryUnifiedOverlayBucketHash(bucket storeio.BucketID) uint32 {
	// Bucket identities carry tablet bits above the local-id field, so masking
	// their low bits directly would collide corresponding leaves from every
	// tablet. This integer finalizer folds all 32 bits before the power-of-two
	// table mask.
	value := uint32(bucket)
	value ^= value >> 16
	value *= 0x7feb352d
	value ^= value >> 15
	value *= 0x846ca68b
	value ^= value >> 16
	return value
}

// usedBuckets visits the places of the directory that got a head since the last
// full recycle.
func (o *primaryUnifiedOverlay) usedBuckets(yield func(slot int) bool) {
	for i := range o.bucketsUsed {
		for word := o.bucketsUsed[i].Load(); word != 0; word &= word - 1 {
			if !yield(i<<6 + bits.TrailingZeros64(word)) {
				return
			}
		}
	}
}

// setBucketHead publishes the newest record of a leaf.
func (o *primaryUnifiedOverlay) setBucketHead(slot, head uint32) {
	if used, bit := &o.bucketsUsed[slot>>6], uint64(1)<<(slot&63); used.Load()&bit == 0 {
		used.Or(bit)
	}
	o.buckets[slot].head.Store(head)
}

// leafLimit is how many leaves may wait for one checkpoint.
func (o *primaryUnifiedOverlay) leafLimit() uint32 {
	if o.inParts {
		return primaryUnifiedOverlayLeaves
	}
	return o.bucketLimit
}

// bucketSlot returns the matching directory slot, or the first empty slot.
// Entries are never deleted individually: markFolded clears the whole table,
// so encountering an empty slot proves the bucket is absent.
func (o *primaryUnifiedOverlay) bucketSlot(
	bucket storeio.BucketID,
) (slot uint32, found bool) {
	if o == nil || !o.directoryReady.Load() {
		return 0, false
	}
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slot = primaryUnifiedOverlayBucketHash(bucket) & mask
	for range primaryUnifiedOverlayBucketTable {
		entry := &o.buckets[slot]
		if entry.head.Load() == 0 && entry.foldedGen.Load() == 0 {
			return slot, false
		}
		if entry.bucket.Load() == uint32(bucket) {
			return slot, true
		}
		slot = (slot + 1) & mask
	}
	return 0, false
}

// pendingBucketInfo resolves a bucket's directory slot and live pending
// aggregates in one probe so Put/Delete do not repeat bucketSlot four times.
func (o *primaryUnifiedOverlay) pendingBucketInfo(
	bucket storeio.BucketID,
) primaryUnifiedOverlayBucketInfo {
	if o == nil {
		return primaryUnifiedOverlayBucketInfo{}
	}
	slot, found := o.bucketSlot(bucket)
	info := primaryUnifiedOverlayBucketInfo{slot: slot, found: found}
	if !found {
		return info
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= o.folded.Load() {
		return info
	}
	info.active = true
	info.rawBytes = int(entry.rawBytes.Load())
	info.waiting = entry.waitingBytes.Load()
	info.rows = int(entry.rows.Load())
	for i := range info.insertSlots {
		info.insertSlots[i] = entry.insertSlots[i].Load()
	}
	return info
}

func (o *primaryUnifiedOverlay) pendingBucketHead(
	bucket storeio.BucketID, folded uint64,
) uint32 {
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	head := o.buckets[slot].head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return 0
	}
	return head
}

func (o *primaryUnifiedOverlay) pendingBucket(bucket storeio.BucketID) bool {
	if o == nil {
		return false
	}
	return o.pendingBucketHead(bucket, o.folded.Load()) != 0
}

// bucketVersion is the generation of the newest visible row-overlay record
// for bucket. It is a per-leaf reconciliation token: an unchanged durable
// PageRef is not enough to prove an online-index scan is current because
// VCS1 replaces rows in this append-only overlay between checkpoints.
func (o *primaryUnifiedOverlay) bucketVersion(
	bucket storeio.BucketID, generation uint64,
) uint64 {
	if o == nil {
		return 0
	}
	folded := o.folded.Load()
	head := o.pendingBucketHead(bucket, folded)
	for head != 0 {
		record := &o.records[head-1]
		if record.generation <= folded {
			break
		}
		if record.generation <= generation {
			return record.generation
		}
		head = record.bucketPrevious
	}
	return 0
}

func (o *primaryUnifiedOverlay) pendingBucketDeltas(
	bucket storeio.BucketID,
) (rawBytes, rows int) {
	if o == nil {
		return 0, 0
	}
	folded := o.folded.Load()
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0, 0
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return 0, 0
	}
	return int(entry.rawBytes.Load()), int(entry.rows.Load())
}

// scalarColumnForBatch returns the one numeric shape/hole bound retained for a
// pending bucket. A base-ref mismatch means the routed immutable leaf changed
// underneath the pending epoch and the caller must re-enter the complete COW
// path; it is never safe to reuse the old envelope against a new PageRef.
func (o *primaryUnifiedOverlay) scalarColumnForBatch(
	bucket storeio.BucketID, base storeio.PageRef,
) (shape, hole int, fixedBytes uint32, bound, compatible bool) {
	if o == nil {
		return 0, 0, 0, false, true
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0, 0, 0, false, true
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= o.folded.Load() {
		return 0, 0, 0, false, true
	}
	if !entry.scalarSet {
		return 0, 0, 0, false, true
	}
	if entry.scalarBase != base || entry.scalarFixedBytes == 0 {
		return 0, 0, 0, false, false
	}
	return int(entry.scalarShape), int(entry.scalarHole),
		entry.scalarFixedBytes, true, true
}

// pendingInsertSlots returns every slot claimed by an overlay-native insert
// since the last fold. Deleted insert slots deliberately remain reserved until
// the fold so a different key cannot claim the same stable slot while an old
// generation may still resolve the first key through the overlay.
func (o *primaryUnifiedOverlay) pendingInsertSlots(
	bucket storeio.BucketID,
) (occupied [4]uint64) {
	if o == nil {
		return occupied
	}
	folded := o.folded.Load()
	slot, found := o.bucketSlot(bucket)
	if !found {
		return occupied
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return occupied
	}
	for i := range occupied {
		occupied[i] = entry.insertSlots[i].Load()
	}
	return occupied
}

func (o *primaryUnifiedOverlay) pendingInsertSlotOccupied(
	bucket storeio.BucketID, slot uint8,
) bool {
	occupied := o.pendingInsertSlots(bucket)
	return occupied[slot>>6]&(uint64(1)<<uint(slot&63)) != 0
}

// chooseLargeUnindexedSlot assigns an overlay-local identity for a wide
// unindexed leaf. Up to 256 distinct keys per bucket receive collision-free
// uint8 slots on the fast bitmap path; beyond 256 keys the bucket switches to
// multiSlot (key-deduplicated on fold/scan) so hot largeUnindexed leaves keep
// absorbing writes across the full overlay window instead of forcing early folds.
func (o *primaryUnifiedOverlay) chooseLargeUnindexedSlot(
	bucket storeio.BucketID, hash uint64,
) (uint8, bool) {
	if slot, ok := o.chooseLargeUnindexedSlotWithAdditional(
		bucket, hash, [4]uint64{},
	); ok {
		return slot, true
	}
	if o == nil {
		return 0, false
	}
	bucketSlot, found := o.bucketSlot(bucket)
	if !found || o.buckets[bucketSlot].head.Load() == 0 ||
		o.count.Load() >= uint32(len(o.records)) {
		return 0, false
	}
	o.buckets[bucketSlot].multiSlot.Store(true)
	return uint8(hash), true
}

// chooseLargeUnindexedSlotWithAdditional is the batch form of the large
// unindexed identity allocator. additional contains slots selected earlier in
// the same unpublished batch; the published overlay history is still scanned
// so collisions remain stable across retries and folds.
func (o *primaryUnifiedOverlay) chooseLargeUnindexedSlotWithAdditional(
	bucket storeio.BucketID, hash uint64, additional [4]uint64,
) (uint8, bool) {
	if o == nil {
		return 0, false
	}
	used := additional
	folded := o.folded.Load()
	bucketSlot, found := o.bucketSlot(bucket)
	records := o.records
	recordsLen := uint32(len(records))
	bucket32 := uint32(bucket)
	if found {
		entry := &o.buckets[bucketSlot]
		if head := entry.head.Load(); head != 0 {
			if head > recordsLen {
				return 0, false
			}
			record := &records[head-1]
			if record.bucket == bucket32 && record.generation > folded {
				if entry.usedSlotsEpoch.Load() == folded+1 && entry.head.Load() == head {
					used[0] |= entry.usedSlots[0].Load()
					used[1] |= entry.usedSlots[1].Load()
					used[2] |= entry.usedSlots[2].Load()
					used[3] |= entry.usedSlots[3].Load()
				} else {
					for head != 0 {
						if head > recordsLen {
							return 0, false
						}
						rec := &records[head-1]
						if rec.bucket != bucket32 || rec.generation <= folded {
							break
						}
						used[rec.slot>>6] |= uint64(1) << uint(rec.slot&63)
						if rec.bucketPrevious >= head {
							return 0, false
						}
						head = rec.bucketPrevious
					}
				}
			}
		}
	}
	start := uint8(hash)
	startWord := int(start >> 6)
	startBit := uint(start & 63)
	if w := ^used[startWord] >> startBit; w != 0 {
		return uint8((startWord << 6) + int(startBit) + bits.TrailingZeros64(w)), true
	}
	for step := 1; step < len(used); step++ {
		wordIdx := (startWord + step) & (len(used) - 1)
		if w := ^used[wordIdx]; w != 0 {
			return uint8((wordIdx << 6) + bits.TrailingZeros64(w)), true
		}
	}
	if startBit != 0 {
		mask := (uint64(1) << startBit) - 1
		if w := ^used[startWord] & mask; w != 0 {
			return uint8((startWord << 6) + bits.TrailingZeros64(w)), true
		}
	}
	return 0, false
}

// bucketFoldedGen returns the bucket's newest folded generation, or 0.
func (o *primaryUnifiedOverlay) bucketFoldedGen(bucket storeio.BucketID) uint64 {
	if o == nil || !o.hasBucketFold.Load() {
		return 0
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	return o.buckets[slot].foldedGen.Load()
}
