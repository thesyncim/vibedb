package durable

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func newPrimaryUnifiedOverlay(
	bytes, bucketLimit int,
	dirtyByteLimit uint64,
	maxLeafBytes, parentBytes uint32,
) *primaryUnifiedOverlay {
	o := newLazyPrimaryUnifiedOverlay(
		bytes, bucketLimit, dirtyByteLimit, maxLeafBytes, parentBytes,
	)
	if o != nil {
		o.ensureBacking()
	}
	return o
}

func (o *primaryUnifiedOverlay) bucketWaitingBytes(bucket storeio.BucketID) int64 {
	if o == nil {
		return 0
	}
	slot, found := o.bucketSlot(bucket)
	if !found || o.buckets[slot].head.Load() == 0 {
		return 0
	}
	return o.buckets[slot].waitingBytes.Load()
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
