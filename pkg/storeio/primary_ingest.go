package storeio

import (
	"encoding/binary"
	"fmt"
)

// Helpers for sorted ingest into an existing ordered primary graph. The
// durable layer streams merged rows through a leaf cutter, keeps untouched
// leaves by reference, and moves whole leaves between tablets without
// decoding them.

// FitCompactPrimaryStripePrefix returns the largest n such that records[:n]
// encodes into one compact leaf of at most CommonPrimaryLeafMaxExtentBytes.
// records must already be sorted and carry their final slots. hint is the
// previous leaf's count; neighbouring leaves have similar density, so the
// search probes near it first and then bisects one proved bracket, as the
// bulk planner does. builder is scratch shared with the final encode.
func FitCompactPrimaryStripePrefix(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	hint int,
) (int, []byte, error) {
	if builder == nil || len(records) == 0 || len(records) > CompactPrimaryStripeMaxRows {
		return 0, nil, fmt.Errorf("%w: compact prefix fit input", ErrInvalidWrite)
	}
	directUnion := false
	directCols := 0
	if builder.canDirectUnionFit(records) {
		if cols, ok := builder.compact.union.scanFixedKeyObjects(records); ok {
			directUnion = true
			directCols = cols
			builder.compact.bulkUnionRecheck--
		}
	}
	if !directUnion {
		if err := prepareCompactPrimaryStripe(records, builder); err != nil {
			return 0, nil, err
		}
	}
	const limit = CommonPrimaryLeafMaxExtentBytes
	// size returns the encoded leaf size of records[:count], or limit+1
	// when it cannot fit.
	var last []byte
	lastCount := 0
	lastSize := 0
	size := func(count int) (int, error) {
		var payload []byte
		var err error
		if directUnion {
			payload, err = buildDirectUnionStripePayload(records, count, len(records), directCols, builder, nil)
		} else {
			payload, err = buildPreparedCompactPrimaryStripePayload(records[:count], builder)
		}
		last, lastCount = payload, count
		if err == ErrCommonPrimaryLeafFull {
			last = nil
			return limit + 1, nil
		}
		if err != nil {
			return 0, err
		}
		lastSize = PageHeaderSize + len(payload) + PageTrailerSize
		return lastSize, nil
	}
	// A leaf filled to within 1/16 of the extent is accepted: the search
	// interpolates on the measured bytes per row (secant steps), so it
	// usually settles in one or two encodes instead of a full bisection.
	const accept = limit - limit/16
	hi := len(records)
	count, failed := 0, hi+1
	probe := hint
	if builder.compact.bulkFSSTEnabled && builder.compact.bulkRawTargetBytes > 0 && hi > 1 {
		target := builder.compact.bulkRawTargetBytes
		sum := 0
		byteProbe := hi
		for i := range hi {
			sum += len(records[i].Key) + len(records[i].Value.Inline)
			if sum >= target {
				byteProbe = max(i, 1)
				break
			}
		}
		probe = byteProbe
	}
	if probe <= 0 || probe > hi {
		probe = hi
	}
	for count+1 < failed {
		n, err := size(probe)
		if err != nil {
			return 0, nil, err
		}
		if n <= limit {
			count = probe
			if n >= accept || count == hi {
				break
			}
		} else {
			failed = probe
		}
		// Interpolate toward a 1/32 margin under the extent, then keep
		// strictly inside the open bracket.
		next := probe
		if n <= limit {
			next = int(uint64(probe) * uint64(limit-limit/32) / uint64(max(n, 1)))
		} else {
			next = int(uint64(probe) * uint64(limit-limit/32) / uint64(limit+limit/8))
		}
		if next <= count || next >= failed {
			next = count + (failed-count)/2
		}
		next = min(next, hi)
		if next <= count || next >= failed {
			break
		}
		probe = next
	}
	if count == 0 {
		return 0, nil, fmt.Errorf("%w: compact primary record exceeds extent", ErrInvalidWrite)
	}
	if lastCount != count || last == nil {
		last = nil
	} else if builder.compact.bulkFSSTEnabled && count < hi && lastSize > 0 {
		rawSum := 0
		for i := range count {
			rawSum += len(records[i].Key) + len(records[i].Value.Inline)
		}
		if rawSum > 0 {
			target := int(uint64(rawSum) * uint64(limit-limit/32) / uint64(lastSize))
			if target > 0 {
				if prev := builder.compact.bulkRawTargetBytes; prev == 0 {
					builder.compact.bulkRawTargetBytes = target
				} else {
					builder.compact.bulkRawTargetBytes = (3*prev + target) / 4
				}
			}
		}
	}
	return count, last, nil
}

// CompactPrimaryStripeExtentClass returns the 4 KiB-aligned extent size class
// holding a compact leaf of need total bytes (header + payload + trailer).
func CompactPrimaryStripeExtentClass(need int) int {
	return compactPrimaryStripeExtentClass(need)
}

// EncodeCompactPrimaryStripeImage seals a payload returned by
// FitCompactPrimaryStripePrefix as a leaf in the smallest extent class that
// holds it. The payload lives in the builder's scratch: encode it before the
// builder is used again.
func EncodeCompactPrimaryStripeImage(dst []byte, header CommonPrimaryLeafHeader, payload []byte) ([]byte, error) {
	need := PageHeaderSize + len(payload) + PageTrailerSize
	extent := compactPrimaryStripeExtentClass(need)
	if extent > CommonPrimaryLeafMaxExtentBytes {
		return nil, ErrCommonPrimaryLeafFull
	}
	if extent > len(dst) {
		return nil, fmt.Errorf("%w: compact image destination", ErrInvalidWrite)
	}
	header.PageSize = uint32(extent)
	return encodeCompactPrimaryStripePayload(dst[:extent], header, payload)
}

// RebucketCompactPrimaryLeaf copies a sealed compact leaf into dst under a new
// BucketID and generation and reseals it. Rows, slots and summaries are
// unchanged: a leaf's bucket is carried only by its logical ID. It moves a
// leaf to another tablet without decoding or re-encoding it.
func RebucketCompactPrimaryLeaf(
	dst, src []byte,
	generation uint64,
	bucket BucketID,
) ([]byte, error) {
	header, _, err := OpenPage(src)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if err != nil || !ok || header.Kind != PagePrimaryLeaf ||
		PrimaryLeafClass(src) != CommonPrimaryLeafCompact ||
		generation < header.Generation || generation >= uint64(1)<<48 ||
		len(dst) < len(src) || commonPrimaryLeafOverlaps(dst, src) {
		return nil, fmt.Errorf("%w: compact leaf rebucket", ErrInvalidWrite)
	}
	page := dst[:len(src)]
	copy(page, src)
	binary.LittleEndian.PutUint64(page[24:32], generation)
	binary.LittleEndian.PutUint64(page[32:40], logicalID)
	if _, err := sealPage(page, false); err != nil {
		return nil, err
	}
	return page, nil
}

// UpperFence returns the lexical fence of the leaf after route, which is the
// exclusive upper bound of route's key range, or false when route is the last
// leaf of the graph.
func (r *ResidentPrimaryRouter) UpperFence(route ResidentPrimaryRoute) ([]byte, bool) {
	if r == nil {
		return nil, false
	}
	next := route.Rank() + 1
	if next >= r.Len() {
		return nil, false
	}
	return r.fence(next), true
}
