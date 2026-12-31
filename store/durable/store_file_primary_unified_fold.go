package durable

import (
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// primaryUnifiedFixedReplacements coalesces one bucket's overlay to its final
// record per key and exposes the all-Put subset to the compact VCS1 patcher.
// Inserts and delete->different-value restores are allowed through here: the
// codec checks that every final key and slot already exists in the admitted
// base and declines otherwise. A final delete cannot preserve the envelope and
// takes the complete planner.
func (o *primaryUnifiedOverlay) primaryUnifiedFixedReplacements(
	dst []storeio.CommonPrimaryUnifiedReplacement,
	bucket storeio.BucketID,
	generation uint64,
) ([]storeio.CommonPrimaryUnifiedReplacement, bool, error) {
	if o == nil || cap(dst) < storeio.CommonPrimaryLeafWideSlots {
		return dst[:0], false, nil
	}
	var indexStack [storeio.CommonPrimaryLeafWideSlots]uint32
	indexes, wide := o.borrowFoldIndexes(indexStack[:0], bucket)
	if wide != nil {
		defer wideFoldIndexes.Put(wide)
	}
	indexes, err := o.appendLatestBucketRecordsUnordered(indexes, bucket, generation)
	if err != nil {
		return dst[:0], false, err
	}
	if len(indexes) == 0 {
		return dst[:0], false, nil
	}
	dst = dst[:0]
	arena := o.arena
	arenaLen := uint32(len(arena))
	records := o.records
	recordsLen := len(records)
	for _, index := range indexes {
		if int(index) >= recordsLen {
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		record := &records[index]
		if record.kind != primaryUnifiedOverlayPut {
			return dst[:0], false, nil
		}
		keyEnd := record.keyOffset + uint32(record.keyLen)
		valueEnd := record.valueOff + record.valueLen
		if record.keyLen == 0 || record.valueLen == 0 ||
			keyEnd > arenaLen || valueEnd > arenaLen {
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, storeio.CommonPrimaryUnifiedReplacement{
			Key:         arena[record.keyOffset:keyEnd:keyEnd],
			Value:       arena[record.valueOff:valueEnd:valueEnd],
			ScalarPatch: record.scalarPatch,
			Slot:        record.slot,
		})
	}
	return dst, true, nil
}
