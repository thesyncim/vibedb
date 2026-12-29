package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (o *primaryUnifiedOverlay) nextPrepareBatchEpoch(batchLen int) uint32 {
	o.prepareBatchEpoch++
	needPow2 := func(minCap int) int {
		n := 32
		if minCap > n {
			n = 1 << bits.Len(uint(minCap-1))
		}
		return n
	}
	wrap := o.prepareBatchEpoch == 0
	if wrap {
		o.prepareBatchEpoch = 1
	}
	if len(o.prepareBatchBucketMap) != primaryUnifiedOverlayBucketTable {
		o.prepareBatchBucketMap = make([]uint64, primaryUnifiedOverlayBucketTable)
	} else if wrap {
		clear(o.prepareBatchBucketMap)
	}
	wantMap := needPow2(batchLen * 2)
	if len(o.prepareBatchHashMap) < wantMap {
		o.prepareBatchHashMap = make([]uint64, wantMap)
	} else if wrap {
		clear(o.prepareBatchHashMap)
	}
	if len(o.prepareBatchKeyMap) < wantMap {
		o.prepareBatchKeyMap = make([]uint64, wantMap)
	} else if wrap {
		clear(o.prepareBatchKeyMap)
	}
	return o.prepareBatchEpoch
}

func (o *primaryUnifiedOverlay) batchBucketSlotFast(
	bucket storeio.BucketID,
	private []primaryUnifiedOverlayBatchBucket,
	epoch uint32,
) (slot uint32, privateIdx int, found bool, ok bool) {
	if o == nil || !o.directoryReady.Load() {
		return 0, -1, false, false
	}
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slot = primaryUnifiedOverlayBucketHash(bucket) & mask
	bmap := o.prepareBatchBucketMap
	bucket32 := uint32(bucket)
	for range primaryUnifiedOverlayBucketTable {
		if packed := bmap[slot]; uint32(packed>>32) == epoch {
			idx := int(uint32(packed)) - 1
			if private[idx].bucket == bucket32 {
				return slot, idx, true, true
			}
			slot = (slot + 1) & mask
			continue
		}
		entry := &o.buckets[slot]
		if entry.head.Load() == 0 && entry.foldedGen.Load() == 0 {
			return slot, -1, false, true
		}
		if entry.bucket.Load() == bucket32 {
			return slot, -1, true, true
		}
		slot = (slot + 1) & mask
	}
	return 0, -1, false, false
}

// prepareBatch reserves and fills a complete same-generation row-overlay
// batch. Every record and arena byte is written into an unpublished suffix;
// count, used, heads, bucket aggregates, and dirtyBytes remain unchanged until
// publishBatch. This is intentionally a separate implementation from
// prepare: repeatedly calling the single-record method would reread the same
// unpublished count and arena cursor and overwrite the first record.
func (o *primaryUnifiedOverlay) validateBatchMutations(
	mutations []primaryUnifiedOverlayBatchMutation,
	used uint32,
) error {
	var needed uint64
	for index := range mutations {
		mutation := &mutations[index]
		if len(mutation.key) == 0 ||
			len(mutation.key) > int(^uint16(0)) ||
			uint64(len(mutation.value)) > uint64(^uint32(0)) ||
			mutation.kind != primaryUnifiedOverlayPut &&
				mutation.kind != primaryUnifiedOverlayDelete ||
			mutation.kind == primaryUnifiedOverlayPut && len(mutation.value) == 0 ||
			mutation.kind == primaryUnifiedOverlayDelete && len(mutation.value) != 0 ||
			int64(int32(mutation.rawDelta)) != int64(mutation.rawDelta) ||
			mutation.countDelta < -1 || mutation.countDelta > 1 ||
			mutation.fixedLeafBytes == 0 && mutation.leafPayload == 0 ||
			mutation.leafPayload < 0 ||
			mutation.fixedLeafBytes > o.maxLeafBytes {
			return fmt.Errorf(
				"%w: unified row overlay batch mutation", storeio.ErrInvalidWrite,
			)
		}
		if needed > ^uint64(0)-uint64(len(mutation.key))-
			uint64(len(mutation.value)) {
			return storeio.ErrInvalidWrite
		}
		needed += uint64(len(mutation.key)) + uint64(len(mutation.value))
	}
	if uint64(used)+needed > uint64(len(o.arena)) {
		return fmt.Errorf(
			"%w: unified row overlay arena pressure", storeio.ErrPageCachePinned,
		)
	}
	return nil
}

func (o *primaryUnifiedOverlay) loadBatchBucket(
	bucketID storeio.BucketID,
	bucketSlot uint32,
	slotEmpty bool,
) (primaryUnifiedOverlayBatchBucket, error) {
	bucket := primaryUnifiedOverlayBatchBucket{
		bucket:    uint32(bucketID),
		slot:      bucketSlot,
		newBucket: slotEmpty,
	}
	if !slotEmpty {
		entry := &o.buckets[bucketSlot]
		bucket.head = entry.head.Load()
		bucket.baseReserved = entry.reservedBytes.Load()
		bucket.fixedBytes = entry.fixedBytes.Load()
		bucket.wideKeys = entry.wideKeys.Load()
		bucket.rawBytes = entry.rawBytes.Load()
		bucket.rows = entry.rows.Load()
		bucket.waitingBytes = entry.waitingBytes.Load()
		for slot := range bucket.insertSlots {
			bucket.insertSlots[slot] = entry.insertSlots[slot].Load()
		}
		bucket.scalarBase = entry.scalarBase
		bucket.scalarShape = entry.scalarShape
		bucket.scalarHole = entry.scalarHole
		bucket.scalarFixedBytes = entry.scalarFixedBytes
		bucket.scalarSet = entry.scalarSet
		if bucket.head != 0 && int(bucket.head) > len(o.records) {
			return primaryUnifiedOverlayBatchBucket{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	return bucket, nil
}

func mergeBatchBucketScalar(
	bucket *primaryUnifiedOverlayBatchBucket,
	mutation *primaryUnifiedOverlayBatchMutation,
) error {
	if mutation.scalarPatch == (storeio.CommonPrimaryUnifiedScalarPatch{}) || mutation.scalarShape < 0 {
		return nil
	}
	if mutation.scalarShape > int(^uint16(0)) ||
		mutation.scalarHole < 0 ||
		mutation.scalarHole > int(^uint16(0)) {
		return storeio.ErrInvalidWrite
	}
	if bucket.scalarSet {
		if bucket.scalarBase != mutation.scalarBase ||
			bucket.scalarShape != uint16(mutation.scalarShape) ||
			bucket.scalarHole != uint16(mutation.scalarHole) ||
			bucket.scalarFixedBytes != mutation.fixedLeafBytes {
			return storeio.ErrInvalidWrite
		}
		return nil
	}
	if mutation.fixedLeafBytes == 0 {
		return storeio.ErrInvalidWrite
	}
	bucket.scalarBase = mutation.scalarBase
	bucket.scalarShape = uint16(mutation.scalarShape)
	bucket.scalarHole = uint16(mutation.scalarHole)
	bucket.scalarFixedBytes = mutation.fixedLeafBytes
	bucket.scalarSet = true
	return nil
}

func (o *primaryUnifiedOverlay) finalizeBatchDirty(
	buckets []primaryUnifiedOverlayBatchBucket,
	currentDirty uint64,
) (uint64, error) {
	for index := range buckets {
		bucket := &buckets[index]
		if bucket.leafPayload != 0 {
			bucket.fixedBytes = max(bucket.fixedBytes, o.parentBytes+o.foldedLeafBytes(
				bucket.leafPayload, bucket.waitingBytes+bucket.waitingDelta,
			))
		}
		if bucket.wideKeys != 0 {
			bucket.reservedBytes = uint32(uint64(o.maxLeafBytes) + uint64(o.parentBytes))
		} else {
			bucket.reservedBytes = bucket.fixedBytes
		}
		if currentDirty < uint64(bucket.baseReserved) {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		remaining := currentDirty - uint64(bucket.baseReserved)
		if remaining > ^uint64(0)-uint64(bucket.reservedBytes) {
			return 0, storeio.ErrInvalidWrite
		}
		currentDirty = remaining + uint64(bucket.reservedBytes)
	}
	if o.dirtyBytesExceed(currentDirty) {
		return 0, fmt.Errorf(
			"%w: unified row overlay dirty-byte pressure",
			storeio.ErrPageCachePinned,
		)
	}
	return currentDirty, nil
}

func (o *primaryUnifiedOverlay) prepareBatch(
	generation uint64,
	mutations []primaryUnifiedOverlayBatchMutation,
) (primaryUnifiedOverlayBatchPrepared, error) {
	if o == nil {
		return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
			"%w: unified row overlay disabled", storeio.ErrPageCachePinned,
		)
	}
	if generation == 0 || len(mutations) == 0 {
		return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
			"%w: unified row overlay batch", storeio.ErrInvalidWrite,
		)
	}
	o.ensureBacking()
	count := o.count.Load()
	used := o.used.Load()
	if count > uint32(len(o.records)) || used > uint32(len(o.arena)) {
		return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if uint64(count)+uint64(len(mutations)) > uint64(len(o.records)) {
		return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
			"%w: unified row overlay record pressure", storeio.ErrPageCachePinned,
		)
	}
	if err := o.validateBatchMutations(mutations, used); err != nil {
		return primaryUnifiedOverlayBatchPrepared{}, err
	}
	currentDirty := o.dirtyBytes.Load()
	publishedBuckets := o.bucketCount.Load()

	o.prepareBatchRecords = slices.Grow(o.prepareBatchRecords[:0], len(mutations))[:len(mutations)]
	o.prepareBatchBuckets = slices.Grow(o.prepareBatchBuckets[:0], len(mutations))[:0]
	o.prepareBatchHashes = slices.Grow(o.prepareBatchHashes[:0], len(mutations))[:0]
	o.prepareBatchKeys = slices.Grow(o.prepareBatchKeys[:0], len(mutations))[:0]
	epoch := o.nextPrepareBatchEpoch(len(mutations))
	epochTag := uint64(epoch) << 32
	bucketMap := o.prepareBatchBucketMap
	hashMap := o.prepareBatchHashMap
	hashMask := uint64(len(hashMap) - 1)
	keyMap := o.prepareBatchKeyMap
	keyMask := uint64(len(keyMap) - 1)

	prepared := primaryUnifiedOverlayBatchPrepared{
		records:    o.prepareBatchRecords[:len(mutations)],
		buckets:    o.prepareBatchBuckets,
		hashes:     o.prepareBatchHashes,
		countAfter: count,
		usedAfter:  used,
		generation: generation,
	}
	keys := o.prepareBatchKeys
	newBucketCount := uint64(0)
	for index := range mutations {
		mutation := &mutations[index]
		bucketSlot, bucketIndex, bucketFound, slotOK := o.batchBucketSlotFast(
			mutation.bucket, prepared.buckets, epoch,
		)
		if !slotOK {
			return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
				"%w: unified row overlay bucket pressure", storeio.ErrPageCachePinned,
			)
		}
		if bucketIndex < 0 {
			slotEmpty := !bucketFound || o.buckets[bucketSlot].head.Load() == 0
			if slotEmpty {
				if uint64(publishedBuckets)+newBucketCount+1 > uint64(o.leafLimit()) {
					return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
						"%w: unified row overlay bucket pressure",
						storeio.ErrPageCachePinned,
					)
				}
				newBucketCount++
			}
			bucket, err := o.loadBatchBucket(mutation.bucket, bucketSlot, slotEmpty)
			if err != nil {
				return primaryUnifiedOverlayBatchPrepared{}, err
			}
			bucketIndex = len(prepared.buckets)
			prepared.buckets = append(prepared.buckets, bucket)
			bucketMap[bucketSlot] = epochTag | uint64(bucketIndex+1)
		}
		bucket := &prepared.buckets[bucketIndex]
		bucket.leafPayload = max(bucket.leafPayload, mutation.leafPayload)
		fixedBytes64 := uint64(mutation.fixedLeafBytes) + uint64(o.parentBytes)
		if fixedBytes64 > uint64(^uint32(0)) {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		bucket.fixedBytes = max(bucket.fixedBytes, uint32(fixedBytes64))
		if err := mergeBatchBucketScalar(bucket, mutation); err != nil {
			return primaryUnifiedOverlayBatchPrepared{}, err
		}

		kSlot := mutation.hash & keyMask
		for {
			packed := keyMap[kSlot]
			if uint32(packed>>32) != epoch {
				break
			}
			candidate := &keys[int(uint32(packed))-1]
			if candidate.hash == mutation.hash && bytes.Equal(candidate.key, mutation.key) {
				return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
			}
			kSlot = (kSlot + 1) & keyMask
		}
		previousWide, err := o.pendingKeyReservationWide(
			mutation.bucket, mutation.hash, mutation.key,
		)
		if err != nil {
			return primaryUnifiedOverlayBatchPrepared{}, err
		}
		if mutation.reservationWide && !previousWide {
			bucket.wideKeys++
		} else if !mutation.reservationWide && previousWide {
			bucket.wideKeys--
		}
		if bucket.wideKeys < 0 {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
		rawBytes, rawOK := addPrimaryUnifiedOverlayInt64(bucket.rawBytes, mutation.rawDelta)
		if !rawOK {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		bucket.rawBytes = rawBytes
		rows, rowsOK := addPrimaryUnifiedOverlayInt32(bucket.rows, mutation.countDelta)
		if !rowsOK {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		bucket.rows = rows
		bucket.multiSlot = bucket.multiSlot || mutation.sharedSlot
		bucket.usedSlots[mutation.stableSlot>>6] |= uint64(1) << uint(mutation.stableSlot&63)
		if mutation.countDelta > 0 {
			bucket.insertSlots[mutation.stableSlot>>6] |= uint64(1) << uint(mutation.stableSlot&63)
		}

		headSlot := uint32(mutation.hash & (primaryUnifiedOverlayTable - 1))
		hSlot := uint64(headSlot) & hashMask
		hashIndex := -1
		for {
			packed := hashMap[hSlot]
			if uint32(packed>>32) != epoch {
				break
			}
			cand := int(uint32(packed)) - 1
			if prepared.hashes[cand].slot == headSlot {
				hashIndex = cand
				break
			}
			hSlot = (hSlot + 1) & hashMask
		}
		previous := o.heads[headSlot].Load()
		if hashIndex >= 0 {
			previous = prepared.hashes[hashIndex].head
		}
		keyOffset := prepared.usedAfter
		valueOffset := keyOffset + uint32(len(mutation.key))
		valueEnd := valueOffset + uint32(len(mutation.value))
		recordIndex := prepared.countAfter
		o.records[recordIndex] = primaryUnifiedOverlayRecord{
			generation:      generation,
			hash:            mutation.hash,
			previous:        previous,
			bucketPrevious:  bucket.head,
			bucket:          uint32(mutation.bucket),
			keyOffset:       keyOffset,
			valueOff:        valueOffset,
			valueLen:        uint32(len(mutation.value)),
			rawDelta:        int32(mutation.rawDelta),
			keyLen:          uint16(len(mutation.key)),
			countDelta:      int8(mutation.countDelta),
			kind:            mutation.kind,
			slot:            mutation.stableSlot,
			scalarPatch:     mutation.scalarPatch,
			reservationWide: boolToUint8(mutation.reservationWide),
		}
		copy(o.arena[keyOffset:valueOffset], mutation.key)
		copy(o.arena[valueOffset:valueEnd], mutation.value)
		prepared.records[index] = primaryUnifiedOverlayBatchRecord{
			headSlot: headSlot, bucketSlot: bucket.slot,
		}
		prepared.countAfter++
		prepared.usedAfter = valueEnd
		wDelta := int64(len(mutation.key)) + int64(len(mutation.value))
		bucket.waitingDelta += wDelta
		prepared.waitingDelta += wDelta
		bucket.head = recordIndex + 1
		if hashIndex >= 0 {
			prepared.hashes[hashIndex].head = recordIndex + 1
		} else {
			hashMap[hSlot] = epochTag | uint64(len(prepared.hashes)+1)
			prepared.hashes = append(prepared.hashes, primaryUnifiedOverlayBatchHash{
				slot: headSlot, head: recordIndex + 1,
			})
		}
		keyMap[kSlot] = epochTag | uint64(len(keys)+1)
		keys = append(keys, primaryUnifiedOverlayBatchKey{
			bucket: mutation.bucket, hash: mutation.hash,
			key: mutation.key, wide: mutation.reservationWide,
		})
	}
	dirtyAfter, err := o.finalizeBatchDirty(prepared.buckets, currentDirty)
	if err != nil {
		return primaryUnifiedOverlayBatchPrepared{}, err
	}
	prepared.dirtyAfter = dirtyAfter
	prepared.live = true
	return prepared, nil
}

// abortBatch abandons a private record/arena suffix. The published prefixes
// remain untouched, so no reader, recovery journal, or later fold can observe
// the abandoned records. The next writer may reuse the exact suffix.
func (o *primaryUnifiedOverlay) abortBatch(
	prepared *primaryUnifiedOverlayBatchPrepared,
) {
	if prepared == nil || !prepared.live {
		return
	}
	*prepared = primaryUnifiedOverlayBatchPrepared{}
}

// publishBatch installs one prepared same-generation batch. All bucket
// aggregates and the global count/arena cursor are written before their bucket
// heads, and the hash heads are last. This keeps both bucket-chain and hash-chain
// readers from reaching a partially linked batch.
func (o *primaryUnifiedOverlay) publishBatch(
	prepared *primaryUnifiedOverlayBatchPrepared,
) {
	if o == nil || prepared == nil || !prepared.live ||
		len(prepared.records) == 0 {
		return
	}
	folded := o.folded.Load()
	for index := range prepared.buckets {
		state := &prepared.buckets[index]
		bucket := &o.buckets[state.slot]
		if head := bucket.head.Load(); state.newBucket || head == 0 || o.records[head-1].generation <= folded {
			for slot := range bucket.usedSlots {
				bucket.usedSlots[slot].Store(0)
			}
			bucket.usedSlotsEpoch.Store(folded + 1)
		}
		if state.newBucket {
			bucket.bucket.Store(state.bucket)
			for slot := range bucket.insertSlots {
				bucket.insertSlots[slot].Store(0)
			}
			o.bucketCount.Add(1)
		}
		bucket.fixedBytes.Store(state.fixedBytes)
		bucket.wideKeys.Store(state.wideKeys)
		bucket.reservedBytes.Store(state.reservedBytes)
		bucket.rawBytes.Store(state.rawBytes)
		bucket.waitingBytes.Add(state.waitingDelta)
		bucket.rows.Store(state.rows)
		for slot := range bucket.insertSlots {
			bucket.insertSlots[slot].Store(state.insertSlots[slot])
		}
		for slot := range bucket.usedSlots {
			bucket.usedSlots[slot].Or(state.usedSlots[slot])
		}
		if state.multiSlot {
			bucket.multiSlot.Store(true)
		}
		bucket.scalarBase = state.scalarBase
		bucket.scalarShape = state.scalarShape
		bucket.scalarHole = state.scalarHole
		bucket.scalarFixedBytes = state.scalarFixedBytes
		bucket.scalarSet = state.scalarSet
	}
	o.dirtyBytes.Store(prepared.dirtyAfter)
	o.waitingBytes.Add(prepared.waitingDelta)
	o.used.Store(prepared.usedAfter)
	o.count.Store(prepared.countAfter)
	// Count and arena usage become visible before any bucket head points at the
	// new suffix. Bucket-chain readers validate their record keys against this
	// published prefix, so a head cannot expose a record while the prefix still
	// advertises the previous generation's length.
	for index := range prepared.buckets {
		state := &prepared.buckets[index]
		o.setBucketHead(state.slot, state.head)
	}
	folds := o.folds.Load()
	for index := range prepared.hashes {
		hash := &prepared.hashes[index]
		o.stampDirectSlotWriter(hash.head-1, folds)
		o.heads[hash.slot].Store(hash.head)
	}
	prepared.live = false
}

func (o *primaryUnifiedOverlay) publish(prepared primaryUnifiedOverlayPrepared) {
	record := &o.records[prepared.index]
	bucket := &o.buckets[prepared.bucketSlot]
	folded := o.folded.Load()
	if prepared.newBucket {
		bucket.bucket.Store(record.bucket)
		bucket.reservedBytes.Store(0)
		bucket.fixedBytes.Store(0)
		bucket.wideKeys.Store(0)
		bucket.rawBytes.Store(0)
		bucket.waitingBytes.Store(0)
		bucket.rows.Store(0)
		for i := range bucket.insertSlots {
			bucket.insertSlots[i].Store(0)
		}
		for i := range bucket.usedSlots {
			bucket.usedSlots[i].Store(0)
		}
		bucket.usedSlotsEpoch.Store(folded + 1)
		o.bucketCount.Add(1)
	} else {
		prevHead := bucket.head.Load()
		if prevHead == 0 || o.records[prevHead-1].generation <= folded {
			for i := range bucket.usedSlots {
				bucket.usedSlots[i].Store(0)
			}
			bucket.usedSlotsEpoch.Store(folded + 1)
		}
	}
	if bucket.usedSlotsEpoch.Load() == folded+1 {
		bucket.usedSlots[record.slot>>6].Or(uint64(1) << uint(record.slot&63))
	}
	// prepared was computed from the immediately preceding published state by
	// the serialized overlay publisher. Store the exact final-state reservation,
	// including a safe downgrade when the last wide key is restored.
	bucket.fixedBytes.Store(prepared.fixedBytes)
	bucket.wideKeys.Store(prepared.wideKeys)
	bucket.reservedBytes.Store(prepared.reservedBytes)
	o.dirtyBytes.Store(prepared.dirtyAfter)
	bucket.rawBytes.Add(int64(record.rawDelta))
	wDelta := int64(record.keyLen) + int64(record.valueLen)
	bucket.waitingBytes.Add(wDelta)
	o.waitingBytes.Add(wDelta)
	bucket.rows.Add(int32(record.countDelta))
	if record.countDelta > 0 {
		bucket.insertSlots[record.slot>>6].Or(
			uint64(1) << uint(record.slot&63),
		)
	}
	// Publish the bucket chain before the global count/hash words. A reader
	// that reaches it before the table state advances filters the future
	// generation; after state publication every directory aggregate is ready.
	o.setBucketHead(prepared.bucketSlot, prepared.index+1)
	o.used.Store(prepared.usedAfter)
	o.count.Store(prepared.index + 1)
	o.stampDirectSlotWriter(prepared.index, o.folds.Load())
	o.heads[prepared.headSlot].Store(prepared.index + 1)
}
