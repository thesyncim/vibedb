package durable

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"slices"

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
		uint32(bucket), hash, key, true, generation,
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
	// A fold that keeps the visible generation leaves the pre-fold and the
	// post-fold route indistinguishable to a reader at that generation, so such
	// a reader keeps the records that fold consumed: applied over either route
	// they give the same rows. It must not see records any earlier fold
	// consumed, which later publications may have replaced or deleted in the
	// leaves. Later generations resolve against the new base and ignore every
	// folded record; this also lets a writer fall back structurally when an
	// in-flight old reader temporarily prevents arena recycling.
	globalStale := o.folded.Load()
	stale := globalStale
	if generation <= stale {
		globalStale = o.staleBoundaryBefore(generation)
		stale = globalStale
	}
	if bStale := o.bucketStaleBefore(bucket, generation); bStale > stale {
		stale = bStale
	}
	records := o.records
	arena := o.arena
	arenaLen := uint64(len(arena))
	bucket32 := uint32(bucket)
	keyLen := uint16(len(key))
	for head != 0 {
		record := &records[head-1]
		if record.generation <= globalStale {
			break
		}
		if record.generation <= stale {
			head = record.previous
			continue
		}
		if record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == keyLen &&
			record.generation <= generation &&
			uint64(record.keyOffset)+uint64(record.keyLen) <= arenaLen &&
			bytes.Equal(
				arena[record.keyOffset:uint32(record.keyOffset)+uint32(record.keyLen)],
				key,
			) {
			end := uint64(record.valueOff) + uint64(record.valueLen)
			if end > arenaLen {
				return nil, primaryUnifiedOverlayMissing, 0, false
			}
			wide := record.reservationWide != 0
			if record.kind == primaryUnifiedOverlayDelete {
				return nil, primaryUnifiedOverlayDeleted, record.slot, wide
			}
			if record.kind != primaryUnifiedOverlayPut {
				return nil, primaryUnifiedOverlayMissing, 0, false
			}
			return arena[record.valueOff:uint32(end):uint32(end)],
				primaryUnifiedOverlayValue, record.slot, wide
		}
		head = record.previous
	}
	return nil, primaryUnifiedOverlayMissing, 0, false
}

// lookupPending returns the newest unfolded overlay record for key. Writers
// holding the current routed leaf must use this instead of lookup: after a
// non-recycling fold at generation G, o.folded == G and o.buckets is cleared,
// while o.heads retains records at G for historical readers at G.
func (o *primaryUnifiedOverlay) lookupPending(
	bucket storeio.BucketID, hash uint64, key []byte,
) ([]byte, primaryUnifiedOverlayDisposition, uint8) {
	value, disposition, slot, _ := o.lookupPendingWithWide(bucket, hash, key)
	return value, disposition, slot
}

func (o *primaryUnifiedOverlay) lookupPendingWithWide(
	bucket storeio.BucketID, hash uint64, key []byte,
) ([]byte, primaryUnifiedOverlayDisposition, uint8, bool) {
	if o == nil || o.count.Load() == 0 || !o.directoryReady.Load() ||
		len(key) == 0 || len(key) > math.MaxUint16 {
		return nil, primaryUnifiedOverlayMissing, 0, false
	}
	if val, disp, slot, wide, _, _, _, _, _, hit := o.probeDirectSlot(
		uint32(bucket), hash, key, false, 0,
	); hit {
		return val, disp, slot, wide
	}
	head := o.heads[hash&(primaryUnifiedOverlayTable-1)].Load()
	if head == 0 {
		return nil, primaryUnifiedOverlayMissing, 0, false
	}
	globalStale := o.folded.Load()
	stale := globalStale
	if o.hasBucketFold.Load() {
		if slot, found := o.bucketSlot(bucket); found {
			if bStale := o.buckets[slot].foldedGen.Load(); bStale > stale {
				stale = bStale
			}
		}
	}
	records := o.records
	arena := o.arena
	arenaLen := uint64(len(arena))
	bucket32 := uint32(bucket)
	keyLen := uint16(len(key))
	for head != 0 {
		record := &records[head-1]
		if record.generation <= globalStale {
			break
		}
		if record.generation <= stale {
			head = record.previous
			continue
		}
		if record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == keyLen &&
			uint64(record.keyOffset)+uint64(record.keyLen) <= arenaLen &&
			bytes.Equal(
				arena[record.keyOffset:uint32(record.keyOffset)+uint32(record.keyLen)],
				key,
			) {
			end := uint64(record.valueOff) + uint64(record.valueLen)
			if end > arenaLen {
				return nil, primaryUnifiedOverlayMissing, 0, false
			}
			wide := record.reservationWide != 0
			if record.kind == primaryUnifiedOverlayDelete {
				return nil, primaryUnifiedOverlayDeleted, record.slot, wide
			}
			if record.kind != primaryUnifiedOverlayPut {
				return nil, primaryUnifiedOverlayMissing, 0, false
			}
			return arena[record.valueOff:uint32(end):uint32(end)],
				primaryUnifiedOverlayValue, record.slot, wide
		}
		head = record.previous
	}
	return nil, primaryUnifiedOverlayMissing, 0, false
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
	keyLen := uint16(len(key))
	for head != 0 {
		if int(head) > len(o.records) {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		record := &o.records[head-1]
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		if keyEnd > uint64(used) {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.generation > folded &&
			record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == keyLen &&
			bytes.Equal(
				o.arena[record.keyOffset:uint32(keyEnd):uint32(keyEnd)], key,
			) {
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
	keyLen := uint16(len(key))
	for head != 0 {
		if int(head) > len(o.records) {
			return nil, false
		}
		record := &o.records[head-1]
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		if record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == keyLen &&
			keyEnd <= uint64(used) &&
			bytes.Equal(o.arena[record.keyOffset:uint32(keyEnd):uint32(keyEnd)], key) {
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

// prepare reserves and fills one record without publishing it. The caller may
// abandon the reservation by doing nothing: the writer-owned count/used words
// are advanced only by publish.
func (o *primaryUnifiedOverlay) prepare(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	rawDelta, countDelta int,
	kind, stableSlot uint8,
) (primaryUnifiedOverlayPrepared, error) {
	if o == nil {
		return primaryUnifiedOverlayPrepared{}, fmt.Errorf(
			"%w: unified row overlay disabled", storeio.ErrPageCachePinned,
		)
	}
	return o.prepareWithLeafBytes(
		bucket, hash, generation, key, value,
		rawDelta, countDelta, kind, stableSlot, o.maxLeafBytes,
	)
}

// prepareWithLeafBytes is the certified fixed-extent admission path. Only the
// concurrent existing-key lane may pass less than maxLeafBytes, and only after
// the fused scalar/generic admission proof certifies that exact routed extent.
// All structural/shape-changing callers use prepare above.
func (o *primaryUnifiedOverlay) prepareWithLeafBytes(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	rawDelta, countDelta int,
	kind, stableSlot uint8,
	leafBytes uint32,
) (primaryUnifiedOverlayPrepared, error) {
	return o.prepareWithLeafReservation(
		bucket, hash, generation, key, value,
		rawDelta, countDelta, kind, stableSlot,
		leafBytes, leafBytes == o.maxLeafBytes,
		storeio.CommonPrimaryUnifiedScalarPatch{},
	)
}

// prepareWithLeafReservation records both the routed fixed extent and whether
// this key's newest final shape needs the conservative maximum extent. The
// distinction lets a Delete -> certified Put transition remove only that key's
// wide charge without discarding the immutable tombstone record needed by old
// readers or recovery-journal construction.
func (o *primaryUnifiedOverlay) prepareWithLeafReservation(
	bucket storeio.BucketID,
	hash uint64,
	generation uint64,
	key, value []byte,
	rawDelta, countDelta int,
	kind, stableSlot uint8,
	fixedLeafBytes uint32,
	reservationWide bool,
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch,
) (primaryUnifiedOverlayPrepared, error) {
	return o.prepareWithLeafReservationKnownWide(
		bucket, hash, generation, key, value,
		rawDelta, countDelta, kind, stableSlot,
		fixedLeafBytes, reservationWide, scalarPatch,
		false, false,
	)
}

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
	var needed uint64
	for index := range mutations {
		mutation := &mutations[index]
		if len(mutation.key) == 0 ||
			len(mutation.key) > int(^uint16(0)) ||
			uint64(len(mutation.key)) > uint64(^uint32(0)) ||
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
			return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
				"%w: unified row overlay batch mutation", storeio.ErrInvalidWrite,
			)
		}
		if needed > ^uint64(0)-uint64(len(mutation.key))-
			uint64(len(mutation.value)) {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		needed += uint64(len(mutation.key)) + uint64(len(mutation.value))
	}
	if uint64(used)+needed > uint64(len(o.arena)) {
		return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
			"%w: unified row overlay arena pressure", storeio.ErrPageCachePinned,
		)
	}
	currentDirty := o.dirtyBytes.Load()
	publishedBuckets := o.bucketCount.Load()

	o.prepareBatchRecords = slices.Grow(o.prepareBatchRecords[:0], len(mutations))
	o.prepareBatchRecords = o.prepareBatchRecords[:len(mutations)]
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
			bucket := primaryUnifiedOverlayBatchBucket{
				bucket:    uint32(mutation.bucket),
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
					return primaryUnifiedOverlayBatchPrepared{},
						storeio.ErrCommonPrimaryLeafCorrupt
				}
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
		if uint32(fixedBytes64) > bucket.fixedBytes {
			bucket.fixedBytes = uint32(fixedBytes64)
		}
		if mutation.scalarPatch !=
			(storeio.CommonPrimaryUnifiedScalarPatch{}) &&
			mutation.scalarShape >= 0 {
			if mutation.scalarShape > int(^uint16(0)) ||
				mutation.scalarHole < 0 ||
				mutation.scalarHole > int(^uint16(0)) {
				return primaryUnifiedOverlayBatchPrepared{},
					storeio.ErrInvalidWrite
			}
			if bucket.scalarSet {
				if bucket.scalarBase != mutation.scalarBase ||
					bucket.scalarShape != uint16(mutation.scalarShape) ||
					bucket.scalarHole != uint16(mutation.scalarHole) ||
					bucket.scalarFixedBytes != mutation.fixedLeafBytes {
					return primaryUnifiedOverlayBatchPrepared{},
						storeio.ErrInvalidWrite
				}
			} else {
				if mutation.fixedLeafBytes == 0 {
					return primaryUnifiedOverlayBatchPrepared{},
						storeio.ErrInvalidWrite
				}
				bucket.scalarBase = mutation.scalarBase
				bucket.scalarShape = uint16(mutation.scalarShape)
				bucket.scalarHole = uint16(mutation.scalarHole)
				bucket.scalarFixedBytes = mutation.fixedLeafBytes
				bucket.scalarSet = true
			}
		}

		// O(1) duplicate-key detection via open-addressed hash table.
		kSlot := mutation.hash & keyMask
		for {
			packed := keyMap[kSlot]
			if uint32(packed>>32) != epoch {
				break
			}
			candidate := &keys[int(uint32(packed))-1]
			if candidate.hash == mutation.hash && bytes.Equal(candidate.key, mutation.key) {
				// WriteBatch canonicalization removes duplicate final keys before
				// staging. Rejecting a duplicate here keeps direct callers from
				// creating ambiguous same-generation slot/aggregate deltas after
				// private preparation has begun.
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
			return primaryUnifiedOverlayBatchPrepared{},
				storeio.ErrCommonPrimaryLeafCorrupt
		}
		rawBytes, rawOK := addPrimaryUnifiedOverlayInt64(
			bucket.rawBytes, mutation.rawDelta,
		)
		if !rawOK {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		bucket.rawBytes = rawBytes
		rows, rowsOK := addPrimaryUnifiedOverlayInt32(
			bucket.rows, mutation.countDelta,
		)
		if !rowsOK {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		bucket.rows = rows
		bucket.multiSlot = bucket.multiSlot || mutation.sharedSlot
		bucket.usedSlots[mutation.stableSlot>>6] |= uint64(1) << uint(mutation.stableSlot&63)
		if mutation.countDelta > 0 {
			bucket.insertSlots[mutation.stableSlot>>6] |=
				uint64(1) << uint(mutation.stableSlot&63)
		}

		// Single O(1) open-addressed lookup/update for prepared.hashes.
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
		var previous uint32
		if hashIndex >= 0 {
			previous = prepared.hashes[hashIndex].head
		} else {
			previous = o.heads[headSlot].Load()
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
	for index := range prepared.buckets {
		bucket := &prepared.buckets[index]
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
			return primaryUnifiedOverlayBatchPrepared{},
				storeio.ErrCommonPrimaryLeafCorrupt
		}
		remaining := currentDirty - uint64(bucket.baseReserved)
		if remaining > ^uint64(0)-uint64(bucket.reservedBytes) {
			return primaryUnifiedOverlayBatchPrepared{}, storeio.ErrInvalidWrite
		}
		currentDirty = remaining + uint64(bucket.reservedBytes)
	}
	if o.dirtyBytesExceed(currentDirty) {
		return primaryUnifiedOverlayBatchPrepared{}, fmt.Errorf(
			"%w: unified row overlay dirty-byte pressure",
			storeio.ErrPageCachePinned,
		)
	}
	prepared.dirtyAfter = currentDirty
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
