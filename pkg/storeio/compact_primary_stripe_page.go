package storeio

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibecodec/compactprimary"
)

func EncodeCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return EncodeCompactPrimaryStripeWithDict(dst, header, records, builder, nil)
}

// EncodeCompactPrimaryStripeWithDict encodes records into dst using optional
// shared TableDict templates and FSST symbol tables.
func EncodeCompactPrimaryStripeWithDict(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	payloadBytes, err := BuildCompactPrimaryStripePayloadWithDict(records, builder, dict)
	if err != nil {
		return nil, err
	}
	return encodeCompactPrimaryStripePayload(dst, header, payloadBytes)
}

func encodeCompactPrimaryGraphStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []PrimaryGraphRecord,
	placed bool,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	if err := prepareCompactPrimaryGraphStripe(records, placed, builder); err != nil {
		return nil, err
	}
	payloadBytes, err := buildPreparedCompactPrimaryGraphStripePayload(records, builder)
	if err != nil {
		return nil, err
	}
	return encodeCompactPrimaryStripePayload(dst, header, payloadBytes)
}

func encodeCompactPrimaryStripePayload(
	dst []byte,
	header CommonPrimaryLeafHeader,
	payloadBytes []byte,
) ([]byte, error) {
	extent := int(header.PageSize)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(header.Bucket)
	if !logicalOK || header.StoreID == ([16]byte{}) || header.Generation == 0 ||
		extent < int(physicalPageQuantum) || extent%int(physicalPageQuantum) != 0 ||
		extent > int(MaxPhysicalPageSize) || len(dst) < extent ||
		len(payloadBytes) > extent-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: compact stripe page", ErrInvalidWrite)
	}
	payload, err := initPageAroundPayload(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation,
		LogicalID: logicalID, PageSize: header.PageSize,
		PayloadLength: uint32(len(payloadBytes)), Kind: PagePrimaryLeaf,
	})
	if err != nil {
		return nil, err
	}
	copy(payload, payloadBytes)
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// compactPrimaryStripeExtentClass quantizes a compact leaf's required byte size
// into 4 KiB-aligned size classes (4, 8, 12, 16, 24, 32, 48, 64 KiB). Adding
// the midpoint classes (12, 24, 48 KiB) bounds per-step slack to <=1.5x above
// 8 KiB while keeping every extent a multiple of the 4 KiB physical quantum for
// PageCache zone-run allocation and offset-coalescing free-log reuse.
func compactPrimaryStripeExtentClass(need int) int {
	return compactprimary.StripeExtentClass(need)
}

// EncodeBestCompactPrimaryStripe encodes a complete mutation/checkpoint row
// set at its smallest extent class (4/8/12/16/24/32/48/64 KiB).
func EncodeBestCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return EncodeBestCompactPrimaryStripeWithDict(dst, header, seed, records, builder, nil)
}

// EncodeBestCompactPrimaryStripeWithDict encodes a complete mutation/checkpoint
// row set at its smallest extent class using optional shared TableDict entries.
func EncodeBestCompactPrimaryStripeWithDict(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if builder == nil || header.StoreID != seed {
		return nil, fmt.Errorf("%w: compact fold input", ErrInvalidWrite)
	}
	payload, err := BuildCompactPrimaryStripePayloadWithDict(records, builder, dict)
	if err != nil {
		return nil, err
	}
	return encodeSmallestCompactPrimaryStripe(dst, header, payload)
}

// SealPlannedCompactPrimaryStripe writes the page of a leaf from the payload
// that PrimaryValueLeafWindowPlanner.PlanUnplaced built for its rows. A leaf
// within the slot geometry needs its slots placed, so its rows have to be
// encoded again.
func SealPlannedCompactPrimaryStripe(
	dst []byte, header CommonPrimaryLeafHeader, payload []byte, rows int,
) ([]byte, error) {
	if rows <= CommonPrimaryLeafWideSlots || len(payload) == 0 {
		return nil, fmt.Errorf("%w: planned leaf rows", ErrInvalidWrite)
	}
	return encodeSmallestCompactPrimaryStripe(dst, header, payload)
}

// encodeSmallestCompactPrimaryStripe seals payload in its smallest extent class.
func encodeSmallestCompactPrimaryStripe(
	dst []byte, header CommonPrimaryLeafHeader, payload []byte,
) ([]byte, error) {
	need := PageHeaderSize + len(payload) + PageTrailerSize
	extent := compactPrimaryStripeExtentClass(need)
	if extent > CommonPrimaryLeafMaxExtentBytes {
		return nil, ErrCommonPrimaryLeafFull
	}
	if extent > len(dst) {
		return nil, fmt.Errorf("%w: compact fold destination", ErrInvalidWrite)
	}
	header.PageSize = uint32(extent)
	return encodeCompactPrimaryStripePayload(dst[:extent], header, payload)
}

// CloneCompactPrimaryStripeGeneration copies an unchanged compact leaf into
// another COW generation and reseals it. It is valid only when row content and
// posting slots are unchanged.
func CloneCompactPrimaryStripeGeneration(
	dst, src []byte,
	generation uint64,
) ([]byte, error) {
	header, _, err := OpenPage(src)
	if err != nil || header.Kind != PagePrimaryLeaf ||
		PrimaryLeafClass(src) != CommonPrimaryLeafCompact ||
		generation == 0 || generation == header.Generation || generation >= uint64(1)<<48 ||
		len(dst) < len(src) || commonPrimaryLeafOverlaps(dst, src) {
		return nil, fmt.Errorf("%w: compact generation clone", ErrInvalidWrite)
	}
	page := dst[:len(src)]
	copy(page, src)
	binary.LittleEndian.PutUint64(page[24:32], generation)
	if _, err := sealPage(page, false); err != nil {
		return nil, err
	}
	return page, nil
}
