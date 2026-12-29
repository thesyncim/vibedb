package durable

import (
	"bytes"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (o *primaryUnifiedOverlay) lookup(
	bucket storeio.BucketID, hash uint64, key []byte, generation uint64,
) ([]byte, primaryUnifiedOverlayDisposition, uint8) {
	value, disposition, slot, _ := o.lookupWithWide(bucket, hash, key, generation)
	return value, disposition, slot
}

func (o *primaryUnifiedOverlay) lookupWithWide(
	bucket storeio.BucketID, hash uint64, key []byte, generation uint64,
) ([]byte, primaryUnifiedOverlayDisposition, uint8, bool) {
	if o == nil || o.count.Load() == 0 || !o.directoryReady.Load() ||
		len(key) == 0 || len(key) > math.MaxUint16 {
		return nil, primaryUnifiedOverlayMissing, 0, false
	}
	// Writer-stamped direct slot is authoritative without touching the 2 MiB
	// o.heads table whenever its hash, bucket, key, generation, and folds match.
	if val, disp, slot, wide, _, _, _, _, _, hit := o.probeDirectSlot(
		uint32(bucket), hash, key, generation,
	); hit {
		return val, disp, slot, wide
	}
	// Check the hash head before loading folded or probing the bucket fold
	// directory: an empty head proves no record has been published for this
	// slot (publish writes heads last and recycle clears them under a fence).
	head := o.heads[hash&(primaryUnifiedOverlayTable-1)].Load()
	if head == 0 {
		return nil, primaryUnifiedOverlayMissing, 0, false
	}
	record, value := o.visibleRecord(head, bucket, hash, key, generation, o.folded.Load())
	if record == nil {
		return nil, primaryUnifiedOverlayMissing, 0, false
	}
	if record.kind == primaryUnifiedOverlayDelete {
		return nil, primaryUnifiedOverlayDeleted, record.slot, record.reservationWide != 0
	}
	return value, primaryUnifiedOverlayValue, record.slot, record.reservationWide != 0
}

// lookupPending is for a writer holding the current routed leaf. Looking
// strictly past every legal generation excludes even records folded at the
// current generation, which lookup still needs for pre-fold readers.
func (o *primaryUnifiedOverlay) lookupPending(
	bucket storeio.BucketID, hash uint64, key []byte,
) ([]byte, primaryUnifiedOverlayDisposition, uint8, bool) {
	return o.lookupWithWide(bucket, hash, key, math.MaxUint64)
}

// visibleRecord resolves a direct-slot miss for ordinary and projected reads.
// The global fold ends the chain. A bucket fold only skips records, since
// colliding buckets can share this chain.
func (o *primaryUnifiedOverlay) visibleRecord(
	head uint32, bucket storeio.BucketID, hash uint64, key []byte, generation, globalStale uint64,
) (*primaryUnifiedOverlayRecord, []byte) {
	// A fold that keeps the visible generation leaves the pre-fold and the
	// post-fold route indistinguishable to a reader at that generation, so such
	// a reader keeps the records that fold consumed: applied over either route
	// they give the same rows. It must not see records any earlier fold
	// consumed, which later publications may have replaced or deleted in the
	// leaves. Later generations resolve against the new base and ignore every
	// folded record; this also lets a writer fall back structurally when an
	// in-flight old reader temporarily prevents arena recycling.
	if generation <= globalStale {
		globalStale = o.staleBoundaryBefore(generation)
	}
	stale := max(globalStale, o.bucketStaleBefore(bucket, generation))
	records, arena := o.records, o.arena
	for head != 0 && uint64(head) <= uint64(len(records)) {
		record := &records[head-1]
		if record.generation <= globalStale {
			break
		}
		head = record.previous
		if record.generation <= stale || record.generation > generation ||
			record.hash != hash || record.bucket != uint32(bucket) || record.keyLen != uint16(len(key)) {
			continue
		}
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		if keyEnd > uint64(len(arena)) || !bytes.Equal(arena[record.keyOffset:keyEnd], key) {
			continue
		}
		end := uint64(record.valueOff) + uint64(record.valueLen)
		if end > uint64(len(arena)) {
			break
		}
		switch record.kind {
		case primaryUnifiedOverlayDelete:
			return record, nil
		case primaryUnifiedOverlayPut:
			return record, arena[record.valueOff:end:end]
		}
		break
	}
	return nil, nil
}

// matchRecord reports whether record matches bucket, hash, and key within used.
func (o *primaryUnifiedOverlay) matchRecord(
	record *primaryUnifiedOverlayRecord,
	bucket32 uint32,
	hash uint64,
	key []byte,
	used uint32,
) (keyEnd uint64, matched bool, ok bool) {
	keyEnd = uint64(record.keyOffset) + uint64(record.keyLen)
	if keyEnd > uint64(used) {
		return 0, false, false
	}
	return keyEnd,
		record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == uint16(len(key)) &&
			bytes.Equal(o.arena[record.keyOffset:uint32(keyEnd):uint32(keyEnd)], key),
		true
}

// pendingKeyReservationWide reports the newest pending fold shape for key.
// Absence means the immutable base is still the final shape and therefore has
// no conservative wide charge. This intentionally ignores folded generations:
// their shape is already represented by the routed physical extent.
func (o *primaryUnifiedOverlay) pendingKeyReservationWide(
	bucket storeio.BucketID, hash uint64, key []byte,
) (bool, error) {
	if o == nil || o.count.Load() == 0 || len(key) == 0 || len(key) > math.MaxUint16 {
		return false, nil
	}
	head := o.heads[hash&(primaryUnifiedOverlayTable-1)].Load()
	if head == 0 {
		return false, nil
	}
	folded := o.folded.Load()
	used := o.used.Load()
	bucket32 := uint32(bucket)
	for head != 0 {
		if int(head) > len(o.records) {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		record := &o.records[head-1]
		_, matched, ok := o.matchRecord(record, bucket32, hash, key, used)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.generation > folded && matched {
			return record.reservationWide != 0, nil
		}
		head = record.previous
	}
	return false, nil
}

// sameSizeReusableRecord returns the newest pending record for key only when
// its arena bytes are no longer needed to construct a future recovery-journal
// batch. The caller still has to exclude readers before overwriting the value:
// the durable journal protects crash recovery, while snapshot/epoch exclusion
// protects an in-process reader of the older visible generation.
func (o *primaryUnifiedOverlay) sameSizeReusableRecord(
	bucket storeio.BucketID,
	hash uint64,
	key []byte,
	valueLen int,
	stableSlot uint8,
	journalDurableGeneration uint64,
) (*primaryUnifiedOverlayRecord, bool) {
	if o == nil || len(key) == 0 || len(key) > math.MaxUint16 || valueLen <= 0 ||
		journalDurableGeneration == 0 ||
		o.count.Load() >= uint32(len(o.records)) {
		return nil, false
	}
	head := o.heads[hash&(primaryUnifiedOverlayTable-1)].Load()
	if head == 0 {
		return nil, false
	}
	folded := o.folded.Load()
	used := o.used.Load()
	bucket32 := uint32(bucket)
	for head != 0 {
		if int(head) > len(o.records) {
			return nil, false
		}
		record := &o.records[head-1]
		keyEnd, matched, ok := o.matchRecord(record, bucket32, hash, key, used)
		if ok && matched {
			// This is the newest record for the key. Never search through an
			// ineligible latest record and alias an older version underneath it.
			valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
			return record,
				record.generation > folded &&
					record.generation <= journalDurableGeneration &&
					record.kind == primaryUnifiedOverlayPut &&
					record.countDelta == 0 &&
					record.slot == stableSlot &&
					int(record.valueLen) == valueLen &&
					keyEnd == uint64(record.valueOff) &&
					valueEnd <= uint64(used)
		}
		head = record.previous
	}
	return nil, false
}

func (o *primaryUnifiedOverlay) canReuseSameSizeArena(
	bucket storeio.BucketID,
	hash uint64,
	key, value []byte,
	stableSlot uint8,
	journalDurableGeneration uint64,
) bool {
	_, ok := o.sameSizeReusableRecord(
		bucket, hash, key, len(value), stableSlot,
		journalDurableGeneration,
	)
	return ok
}

// prepareSameSizeArenaReuse appends a fresh generation-stamped metadata record
// while retaining the newest journal-covered record's key/value offsets. It is
// deliberately non-fallible after the value copy: every capacity, identity,
// generation, and bounds check completes first, so a caller holding the reader
// exclusion fence can overwrite and immediately publish without leaving an old
// visible generation pointing at uncommitted bytes.
func (o *primaryUnifiedOverlay) prepareSameSizeArenaReuse(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	stableSlot uint8,
	journalDurableGeneration uint64,
	leafBytes uint32,
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch,
) (primaryUnifiedOverlayPrepared, bool) {
	if generation == 0 || len(value) == 0 || o == nil ||
		leafBytes == 0 || leafBytes > o.maxLeafBytes {
		return primaryUnifiedOverlayPrepared{}, false
	}
	previous, ok := o.sameSizeReusableRecord(
		bucket, hash, key, len(value), stableSlot,
		journalDurableGeneration,
	)
	if !ok {
		return primaryUnifiedOverlayPrepared{}, false
	}
	bucketSlot, bucketFound := o.bucketSlot(bucket)
	if !bucketFound {
		return primaryUnifiedOverlayPrepared{}, false
	}
	entry := &o.buckets[bucketSlot]
	currentReserved := entry.reservedBytes.Load()
	fixedBytes := uint32(uint64(leafBytes) + uint64(o.parentBytes))
	fixedBytes = max(fixedBytes, entry.fixedBytes.Load())
	wideKeys := entry.wideKeys.Load()
	if wideKeys < 0 {
		return primaryUnifiedOverlayPrepared{}, false
	}
	reservationWide := leafBytes == o.maxLeafBytes
	previousWide := previous.reservationWide != 0
	if reservationWide && !previousWide {
		wideKeys++
	} else if !reservationWide && previousWide {
		wideKeys--
	}
	if wideKeys < 0 {
		return primaryUnifiedOverlayPrepared{}, false
	}
	reservedBytes := fixedBytes
	if wideKeys != 0 {
		reservedBytes = uint32(uint64(o.maxLeafBytes) + uint64(o.parentBytes))
	}
	currentDirty := o.dirtyBytes.Load()
	if currentDirty < uint64(currentReserved) {
		return primaryUnifiedOverlayPrepared{}, false
	}
	dirtyAfter := currentDirty - uint64(currentReserved) + uint64(reservedBytes)
	if o.dirtyBytesExceed(dirtyAfter) {
		return primaryUnifiedOverlayPrepared{}, false
	}
	index := o.count.Load()
	used := o.used.Load()
	headSlot := uint32(hash & (primaryUnifiedOverlayTable - 1))
	o.records[index] = primaryUnifiedOverlayRecord{
		generation:      generation,
		hash:            hash,
		previous:        o.heads[headSlot].Load(),
		bucketPrevious:  o.buckets[bucketSlot].head.Load(),
		bucket:          uint32(bucket),
		keyOffset:       previous.keyOffset,
		valueOff:        previous.valueOff,
		valueLen:        previous.valueLen,
		keyLen:          previous.keyLen,
		kind:            primaryUnifiedOverlayPut,
		slot:            stableSlot,
		scalarPatch:     scalarPatch,
		reservationWide: boolToUint8(reservationWide),
	}
	copy(
		o.arena[previous.valueOff:previous.valueOff+previous.valueLen],
		value,
	)
	return primaryUnifiedOverlayPrepared{
		index: index, usedAfter: used,
		headSlot: headSlot, bucketSlot: bucketSlot,
		reservedBytes: reservedBytes, fixedBytes: fixedBytes,
		wideKeys: wideKeys, dirtyAfter: dirtyAfter,
	}, true
}

// prepareWithLeafReservationKnownWide records both the routed fixed extent and whether
// this key's newest final shape needs the conservative maximum extent. The
// distinction lets a Delete -> certified Put transition remove only that key's
// wide charge without discarding the immutable tombstone record needed by old
// readers or recovery-journal construction.
func (o *primaryUnifiedOverlay) prepareWithLeafReservationKnownWide(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	rawDelta, countDelta int,
	kind, stableSlot uint8,
	fixedLeafBytes uint32,
	reservationWide bool,
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch,
	previousWideKnown bool,
	knownPreviousWide bool,
) (primaryUnifiedOverlayPrepared, error) {
	return o.prepareWithResolvedBucket(
		bucket, hash, generation, key, value,
		rawDelta, countDelta, kind, stableSlot,
		fixedLeafBytes, reservationWide, scalarPatch,
		previousWideKnown, knownPreviousWide,
		false, 0, false,
	)
}

func (o *primaryUnifiedOverlay) prepareWithResolvedBucket(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	rawDelta, countDelta int,
	kind, stableSlot uint8,
	fixedLeafBytes uint32,
	reservationWide bool,
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch,
	previousWideKnown bool,
	knownPreviousWide bool,
	bucketSlotKnown bool,
	knownBucketSlot uint32,
	knownBucketFound bool,
) (primaryUnifiedOverlayPrepared, error) {
	if o == nil || generation == 0 || len(key) == 0 ||
		kind != primaryUnifiedOverlayPut &&
			kind != primaryUnifiedOverlayDelete ||
		kind == primaryUnifiedOverlayPut && len(value) == 0 ||
		kind == primaryUnifiedOverlayDelete && len(value) != 0 {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay disabled", storeio.ErrPageCachePinned,
		)
	}
	if int(int32(rawDelta)) != rawDelta ||
		countDelta < -1 || countDelta > 1 ||
		fixedLeafBytes == 0 || fixedLeafBytes > o.maxLeafBytes {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay delta", storeio.ErrInvalidWrite,
		)
	}
	// A caller that called pendingBucketInfo before ensureBacking initialized
	// the bucket table received the sentinel (slot=0, found=false) rather than
	// the bucket's hashed slot. Publishing into slot 0 would orphan the record
	// from subsequent lookups and let the next insert reuse the same row slot.
	wasReady := o.directoryReady.Load()
	o.ensureBacking()
	index := o.count.Load()
	used := o.used.Load()
	needed := uint64(len(key)) + uint64(len(value))
	if index >= uint32(len(o.records)) ||
		uint64(used)+needed > uint64(len(o.arena)) {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay pressure", storeio.ErrPageCachePinned,
		)
	}
	var bucketSlot uint32
	var bucketFound bool
	if bucketSlotKnown && wasReady {
		bucketSlot, bucketFound = knownBucketSlot, knownBucketFound
	} else {
		bucketSlot, bucketFound = o.bucketSlot(bucket)
	}
	slotEmpty := !bucketFound || o.buckets[bucketSlot].head.Load() == 0
	if slotEmpty &&
		o.bucketCount.Load() >= o.leafLimit() {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay bucket pressure",
			storeio.ErrPageCachePinned,
		)
	}
	currentReserved := uint32(0)
	currentFixed := uint32(0)
	currentWide := int32(0)
	if !slotEmpty {
		entry := &o.buckets[bucketSlot]
		currentReserved = entry.reservedBytes.Load()
		currentFixed = entry.fixedBytes.Load()
		currentWide = entry.wideKeys.Load()
		if currentWide < 0 {
			return primaryUnifiedOverlayPrepared{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	fixedBytes := uint32(uint64(fixedLeafBytes) + uint64(o.parentBytes))
	fixedBytes = max(fixedBytes, currentFixed)
	var previousWide bool
	var err error
	if slotEmpty {
		previousWide = false
	} else if previousWideKnown {
		previousWide = knownPreviousWide
	} else {
		previousWide, err = o.pendingKeyReservationWide(bucket, hash, key)
		if err != nil {
			return primaryUnifiedOverlayPrepared{}, err
		}
	}
	wideKeys := currentWide
	if reservationWide && !previousWide {
		wideKeys++
	} else if !reservationWide && previousWide {
		wideKeys--
	}
	if wideKeys < 0 {
		return primaryUnifiedOverlayPrepared{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	reservedBytes := fixedBytes
	if wideKeys != 0 {
		reservedBytes = uint32(uint64(o.maxLeafBytes) + uint64(o.parentBytes))
	}
	currentDirty := o.dirtyBytes.Load()
	if currentDirty < uint64(currentReserved) {
		return primaryUnifiedOverlayPrepared{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	dirtyAfter := currentDirty - uint64(currentReserved) + uint64(reservedBytes)
	if o.dirtyBytesExceed(dirtyAfter) {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay dirty-byte pressure",
			storeio.ErrPageCachePinned,
		)
	}
	keyOff := used
	valueOff := keyOff + uint32(len(key))
	copy(o.arena[keyOff:valueOff], key)
	copy(o.arena[valueOff:valueOff+uint32(len(value))], value)
	slot := uint32(hash & (primaryUnifiedOverlayTable - 1))
	o.records[index] = primaryUnifiedOverlayRecord{
		generation:      generation,
		hash:            hash,
		previous:        o.heads[slot].Load(),
		bucketPrevious:  o.buckets[bucketSlot].head.Load(),
		bucket:          uint32(bucket),
		keyOffset:       keyOff,
		valueOff:        valueOff,
		valueLen:        uint32(len(value)),
		rawDelta:        int32(rawDelta),
		keyLen:          uint16(len(key)),
		countDelta:      int8(countDelta),
		kind:            kind,
		slot:            stableSlot,
		scalarPatch:     scalarPatch,
		reservationWide: boolToUint8(reservationWide),
	}
	return primaryUnifiedOverlayPrepared{
		index: index, usedAfter: valueOff + uint32(len(value)),
		headSlot: slot, bucketSlot: bucketSlot,
		reservedBytes: reservedBytes, fixedBytes: fixedBytes,
		wideKeys: wideKeys, dirtyAfter: dirtyAfter,
		newBucket: slotEmpty,
	}, nil
}
