package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// ApplyBatch performs one immutable structural rewrite with caller-owned
// scratch. scratch must hold two maximum-length fences. Inserts and deletes
// change only stable BucketID order; the physical BucketMap is independent.
func (v TabletAnchorMapView) ApplyBatch(
	dst, scratch []byte,
	generation uint64,
	edits []TabletAnchorMapEdit,
) ([]byte, error) {
	if len(v.image) == 0 || generation <= v.header.Generation {
		return nil, fmt.Errorf("%w: anchor-map generation", ErrInvalidWrite)
	}
	maxFence := int(v.maxFence)
	if err := tabletAnchorMapValidateEdits(edits, &maxFence); err != nil {
		return nil, err
	}
	if maxFence != 0 && len(scratch) < maxFence*2 {
		return nil, fmt.Errorf(
			"%w: have %d bytes, need %d",
			ErrTabletAnchorMapScratch, len(scratch), maxFence*2,
		)
	}
	base := scratch[:maxFence:maxFence]
	work := scratch[maxFence : maxFence*2 : maxFence*2]

	count := int(v.fenceCount)
	commonLength := len(v.common)
	measuredMax := int(v.maxFence)
	needsMeasure := v.fenceCount == 0
	for _, edit := range edits {
		switch edit.Operation {
		case TabletAnchorMapInsert:
			count++
			if !bytes.HasPrefix(edit.Fence, v.common) {
				needsMeasure = true
			}
			measuredMax = max(measuredMax, len(edit.Fence))
		case TabletAnchorMapDelete:
			count--
			// Removing the shortest or a common-prefix-limiting fence may
			// change both canonical prefix length and maximum length.
			needsMeasure = true
		}
	}
	if count < 0 || count > TabletAnchorMapMaxFences {
		return nil, fmt.Errorf("%w: anchor fence count", ErrInvalidWrite)
	}

	merged := tabletAnchorMapMerge{view: v, edits: edits, work: work}
	if needsMeasure {
		count, measuredMax = 0, 0
		minimum := 0
		for {
			fence, _, ok, err := merged.next()
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			if count == 0 {
				copy(base, fence)
				commonLength = len(fence)
				minimum = len(fence)
			} else {
				commonLength = min(
					commonLength,
					tabletAnchorMapPrefix(base[:commonLength], fence),
				)
				minimum = min(minimum, len(fence))
			}
			measuredMax = max(measuredMax, len(fence))
			count++
			if count > TabletAnchorMapMaxFences {
				return nil, fmt.Errorf(
					"%w: too many anchor fences", ErrInvalidWrite,
				)
			}
		}
		if count == 0 {
			commonLength = 0
		} else {
			commonLength = min(commonLength, minimum-1)
		}
	}

	// keysAt is independent of compressed key bytes, so the final merge can
	// encode directly and discover the exact trailer position. Insert/replace
	// split batches whose fences retain the existing common prefix take only
	// this single merge pass.
	layout := tabletAnchorMapLayoutFor(count, commonLength, 0)
	if len(dst) < layout.keysAt+TabletAnchorMapTrailerSize {
		return nil, fmt.Errorf(
			"%w: anchor-map buffer has %d bytes, need at least %d",
			ErrInvalidWrite, len(dst),
			layout.keysAt+TabletAnchorMapTrailerSize,
		)
	}
	clear(dst[:layout.keysAt])
	accelerator := dst[TabletAnchorMapHeaderSize:layout.commonAt]
	common := dst[layout.commonAt:layout.offsetsAt]
	offsets := dst[layout.offsetsAt:layout.bucketsAt]
	buckets := dst[layout.bucketsAt:layout.keysAt]
	keys := dst[layout.keysAt : len(dst)-TabletAnchorMapTrailerSize]
	if commonLength != 0 {
		if needsMeasure {
			copy(common, base[:commonLength])
		} else {
			copy(common, v.common)
		}
	}
	binary.LittleEndian.PutUint32(buckets[0:4], uint32(v.bucketAt(0)))

	merged.reset()
	keyAt, acceleratorByte := 0, 0
	rank, restartLength := 0, 0
	for {
		fence, bucket, ok, err := merged.next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		stripped := fence[commonLength:]
		for acceleratorByte <= int(stripped[0]) {
			binary.LittleEndian.PutUint16(
				accelerator[acceleratorByte*2:], uint16(rank),
			)
			acceleratorByte++
		}
		binary.LittleEndian.PutUint16(offsets[rank*2:], uint16(keyAt))
		binary.LittleEndian.PutUint32(
			buckets[(rank+1)*4:], uint32(bucket),
		)
		shared := 0
		if rank%TabletAnchorMapRestart == 0 {
			copy(base, stripped)
			restartLength = len(stripped)
		} else {
			shared = tabletAnchorMapPrefix(
				base[:restartLength], stripped,
			)
		}
		encodedLength := 2 + len(stripped) - shared
		if keyAt+encodedLength > len(keys) ||
			keyAt+encodedLength > int(^uint16(0)) {
			return nil, fmt.Errorf(
				"%w: anchor key arena or destination is too small",
				ErrInvalidWrite,
			)
		}
		binary.LittleEndian.PutUint16(keys[keyAt:keyAt+2], uint16(shared))
		keyAt += 2
		copy(keys[keyAt:], stripped[shared:])
		keyAt += len(stripped) - shared
		rank++
	}
	for acceleratorByte < TabletAnchorMapAcceleratorSlots {
		binary.LittleEndian.PutUint16(
			accelerator[acceleratorByte*2:], uint16(count),
		)
		acceleratorByte++
	}
	binary.LittleEndian.PutUint16(offsets[count*2:], uint16(keyAt))
	total := layout.keysAt + keyAt + TabletAnchorMapTrailerSize
	image := dst[:total]
	tabletAnchorMapWriteHeader(
		image,
		TabletAnchorMapHeader{
			TabletID: v.header.TabletID, Generation: generation,
		},
		count, commonLength, measuredMax, keyAt,
	)
	tabletAnchorMapSeal(image)
	return image, nil
}

func tabletAnchorMapValidateEdits(
	edits []TabletAnchorMapEdit, maxFence *int,
) error {
	for rank, edit := range edits {
		if len(edit.Fence) == 0 || len(edit.Fence) > int(^uint16(0)) ||
			rank != 0 && bytes.Compare(edits[rank-1].Fence, edit.Fence) >= 0 ||
			edit.Operation < TabletAnchorMapInsert ||
			edit.Operation > TabletAnchorMapReplace ||
			edit.Operation != TabletAnchorMapDelete &&
				uint32(edit.Bucket) >= PrimaryBucketIDLimit {
			return fmt.Errorf(
				"%w: non-canonical anchor edit at rank %d",
				ErrInvalidWrite, rank,
			)
		}
		*maxFence = max(*maxFence, len(edit.Fence))
	}
	return nil
}

type tabletAnchorMapMerge struct {
	view              TabletAnchorMapView
	edits             []TabletAnchorMapEdit
	work              []byte
	oldRank, editRank int
}

func (m *tabletAnchorMapMerge) reset() {
	m.oldRank, m.editRank = 0, 0
}

func (m *tabletAnchorMapMerge) next() (fence []byte, bucket BucketID, ok bool, err error) {
	for m.oldRank < int(m.view.fenceCount) ||
		m.editRank < len(m.edits) {
		haveOld := m.oldRank < int(m.view.fenceCount)
		haveEdit := m.editRank < len(m.edits)
		comparison := -1
		if haveOld && haveEdit {
			common, prefix, suffix := m.view.fenceParts(m.oldRank)
			comparison = tabletAnchorMapCompareParts(
				[3][]byte{common, prefix, suffix},
				[3][]byte{m.edits[m.editRank].Fence, nil, nil},
			)
		} else if !haveOld {
			comparison = 1
		}

		switch {
		case comparison < 0:
			rank := m.oldRank
			m.oldRank++
			fence = m.view.materializeFence(rank, m.work)
			bucket = m.view.bucketAt(rank + 1)
		case comparison > 0:
			edit := m.edits[m.editRank]
			m.editRank++
			if edit.Operation != TabletAnchorMapInsert {
				return nil, 0, false, fmt.Errorf(
					"%w: edit fence does not exist", ErrInvalidWrite,
				)
			}
			fence, bucket = edit.Fence, edit.Bucket
		default:
			edit := m.edits[m.editRank]
			m.oldRank++
			m.editRank++
			switch edit.Operation {
			case TabletAnchorMapInsert:
				return nil, 0, false, fmt.Errorf(
					"%w: inserted fence already exists", ErrInvalidWrite,
				)
			case TabletAnchorMapDelete:
				continue
			case TabletAnchorMapReplace:
				fence, bucket = edit.Fence, edit.Bucket
			}
		}
		return fence, bucket, true, nil
	}
	return nil, 0, false, nil
}
