package storeio

import (
	"errors"
	"fmt"
)

// PrimaryLeafMutationScratch owns the bounded temporary storage used to render
// a compact stripe into the existing in-memory mutation envelope.
type PrimaryLeafMutationScratch struct {
	records []CommonPrimaryLeafRecord
	heap    []byte
	page    []byte
}

func NewPrimaryLeafMutationScratch(maxExtent int) *PrimaryLeafMutationScratch {
	if maxExtent < CommonPrimaryLeafWideBytes {
		maxExtent = CommonPrimaryLeafWideBytes
	}
	return NewPrimaryLeafMutationScratchIn(make([]byte, 2*maxExtent))
}

// NewPrimaryLeafMutationScratchIn borrows two equally sized buffers until
// the last rendered view is released. Decoding can grow the first buffer
// without writing into the page being assembled in the second.
func NewPrimaryLeafMutationScratchIn(storage []byte) *PrimaryLeafMutationScratch {
	maxExtent := len(storage) / 2
	if maxExtent < CommonPrimaryLeafWideBytes || len(storage)%2 != 0 {
		panic("storeio: invalid primary mutation workspace")
	}
	// Only the largest stripes need the full row budget. Keep a wide leaf
	// ready and grow to the high-water mark of the stripes actually edited.
	s := &PrimaryLeafMutationScratch{
		heap: storage[:0:maxExtent],
		page: storage[maxExtent:len(storage):len(storage)],
	}
	s.grow(CommonPrimaryLeafWideSlots)
	return s
}

func (s *PrimaryLeafMutationScratch) grow(size int) {
	// A checkpoint merges up to one posting window of pending inserts
	// into the rendered base in place, even on an unindexed 256-row stripe.
	rows := min(CompactPrimaryStripeMaxRows, size+CommonPrimaryLeafWideSlots)
	s.records = make([]CommonPrimaryLeafRecord, 0, rows)

}

func (s *PrimaryLeafMutationScratch) reset(count int) bool {
	if s == nil || count < 0 || count > CompactPrimaryStripeMaxRows {
		return false
	}
	if min(CompactPrimaryStripeMaxRows, count+CommonPrimaryLeafWideSlots) > cap(s.records) {
		s.grow(min(CompactPrimaryStripeMaxRows, max(count, 2*(cap(s.records)-CommonPrimaryLeafWideSlots))))
	} else if count < len(s.records) {
		clear(s.records[count:])
	}
	s.records = s.records[:0]
	s.heap = s.heap[:0]
	return true
}

// PrimaryLeafClassPayload reports the durable leaf grammar from an already
// checksum-admitted PagePrimaryLeaf payload.
func PrimaryLeafClassPayload(payload []byte) CommonPrimaryLeafClass {
	if len(payload) < 4 {
		return 0
	}
	if string(payload[:4]) == compactPrimaryMagic {
		return CommonPrimaryLeafCompact
	}
	if string(payload[:4]) == columnarPrimaryMagic {
		return CommonPrimaryLeafColumnar
	}
	if len(payload) < commonPrimaryLeafPayloadHeader {
		return 0
	}
	return CommonPrimaryLeafClass(payload[2] & 0x7f)
}

// PrimaryLeafClass reports the durable leaf grammar from a checksum-admitted
// PagePrimaryLeaf.
func PrimaryLeafClass(page []byte) CommonPrimaryLeafClass {
	header, ok := decodePageHeader(page)
	if !ok {
		return 0
	}
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	if payloadEnd > len(page) {
		return 0
	}
	return PrimaryLeafClassPayload(page[PageHeaderSize:payloadEnd])
}

func AdmittedPrimaryLeafForMutation(
	page []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
) (CommonPrimaryLeafView, error) {
	return AdmittedPrimaryLeafForMutationWithScratch(
		page, seed, bucket, bounds, nil,
	)
}

// AdmittedPrimaryLeafForMutationWithScratch renders a compact stripe into an
// owned raw mutation workspace. The returned bytes never alias the admitted
// durable page, so callers must copy-on-write. A stamped stripe is refused
// with ErrPrimaryLeafStampUnsupported: the common workspace stores no stamps,
// so a caller that re-encodes it from its records would drop every row's
// version. Such callers use AdmittedPrimaryLeafForMutationStamped.
func AdmittedPrimaryLeafForMutationWithScratch(
	page []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	scratch *PrimaryLeafMutationScratch,
) (CommonPrimaryLeafView, error) {
	return admittedPrimaryLeafForMutation(page, seed, bucket, bounds, scratch, nil, false)
}

// AdmittedPrimaryLeafForMutationUnstamped is AdmittedPrimaryLeafForMutation-
// WithScratch that also admits a stamped stripe, rendering its rows without
// their stamps. The caller restores them before it re-encodes: the workspace
// keeps the stripe's rows in key order, so rank r of the stripe is rank r of
// the workspace until the caller edits it.
func AdmittedPrimaryLeafForMutationUnstamped(
	page []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	scratch *PrimaryLeafMutationScratch,
) (CommonPrimaryLeafView, error) {
	return admittedPrimaryLeafForMutation(page, seed, bucket, bounds, scratch, nil, true)
}

// PrimaryLeafSlotStamps carries the row stamps of a stamped compact stripe
// across a common mutation workspace, which stores none. BySlot is indexed by
// the workspace's stable slot, so it stays correct while rows are inserted,
// replaced or deleted in place; a caller sets the stamp of every slot it
// writes and rejoins BySlot[record.Slot] onto each record before re-encoding
// the stripe.
type PrimaryLeafSlotStamps struct {
	Stamped bool
	BySlot  [CommonPrimaryLeafWideSlots]RowStamp
}

// AdmittedPrimaryLeafForMutationStamped is AdmittedPrimaryLeafForMutation-
// WithScratch for callers that carry stamps: it fills stamps (cleared first)
// with the stripe's row stamps by slot and admits stamped stripes.
func AdmittedPrimaryLeafForMutationStamped(
	page []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	scratch *PrimaryLeafMutationScratch,
	stamps *PrimaryLeafSlotStamps,
) (CommonPrimaryLeafView, error) {
	if stamps == nil {
		return CommonPrimaryLeafView{}, fmt.Errorf("%w: nil slot stamps", ErrInvalidWrite)
	}
	return admittedPrimaryLeafForMutation(page, seed, bucket, bounds, scratch, stamps, false)
}

func admittedPrimaryLeafForMutation(
	page []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	scratch *PrimaryLeafMutationScratch,
	stamps *PrimaryLeafSlotStamps,
	dropStamps bool,
) (CommonPrimaryLeafView, error) {
	header, headerOK := decodePageHeader(page)
	if !headerOK {
		return CommonPrimaryLeafView{}, fmt.Errorf(
			"%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt,
		)
	}
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	if int(header.PageSize) != len(page) || payloadEnd+PageTrailerSize > len(page) {
		return CommonPrimaryLeafView{}, fmt.Errorf(
			"%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt,
		)
	}
	payload := page[PageHeaderSize:payloadEnd:payloadEnd]
	if PrimaryLeafClassPayload(payload) != CommonPrimaryLeafCompact {
		return CommonPrimaryLeafView{}, fmt.Errorf(
			"%w: non-compact primary leaf", ErrCommonPrimaryLeafCorrupt,
		)
	}
	stripe, ok := AdmittedCachedCompactPrimaryStripe(header, payload, seed, bucket)
	if !ok {
		return CommonPrimaryLeafView{}, fmt.Errorf(
			"%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt,
		)
	}
	if stamps != nil {
		*stamps = PrimaryLeafSlotStamps{Stamped: stripe.HasStamps()}
	} else if stripe.HasStamps() && !dropStamps {
		return CommonPrimaryLeafView{}, fmt.Errorf(
			"%w: %w: stamped stripe in a mutation workspace", ErrInvalidWrite, ErrPrimaryLeafStampUnsupported,
		)
	}
	var records []CommonPrimaryLeafRecord
	if scratch != nil {
		var err error
		records, err = stripe.RenderRecordsWithScratch(scratch)
		if err != nil {
			return CommonPrimaryLeafView{}, err
		}
	} else {
		records = make([]CommonPrimaryLeafRecord, stripe.Len())
		for row := range records {
			key, decoded := stripe.AppendKey(nil, row)
			if !decoded {
				return CommonPrimaryLeafView{}, ErrCommonPrimaryLeafCorrupt
			}
			value := CommonPrimaryLeafValue{}
			if ref, overflow := stripe.OverflowRef(row); overflow {
				value.Overflow = ref
			} else {
				value.Inline, decoded = stripe.AppendValue(nil, row)
				if !decoded {
					return CommonPrimaryLeafView{}, ErrCommonPrimaryLeafCorrupt
				}
			}
			stamp, _ := stripe.StampAt(row)
			records[row] = CommonPrimaryLeafRecord{
				Key: key, Value: value,
				StampWall: stamp.Wall, StampLogical: stamp.Logical,
			}
		}
	}
	if dropStamps && stripe.HasStamps() {
		for i := range records {
			records[i].SetStamp(RowStamp{})
		}
	}
	for _, attempt := range [...]struct {
		class    CommonPrimaryLeafClass
		pageSize uint32
	}{
		{CommonPrimaryLeafNarrow, CommonPrimaryLeafNarrowBytes},
		{CommonPrimaryLeafWide, CommonPrimaryLeafWideBytes},
		{CommonPrimaryLeafWide, 16 << 10},
		{CommonPrimaryLeafWide, 32 << 10},
		{CommonPrimaryLeafWide, 64 << 10},
	} {
		if len(records) > attempt.class.slots() {
			continue
		}
		if err := PlaceCommonPrimaryLeafRecords(
			attempt.class, seed, records,
		); err != nil {
			if errors.Is(err, ErrCommonPrimaryLeafNeedsWide) ||
				errors.Is(err, ErrCommonPrimaryLeafFull) {
				continue
			}
			return CommonPrimaryLeafView{}, err
		}
		if stamps != nil && stamps.Stamped {
			// Placement assigned the slots; move each stamp beside its slot.
			for i := range records {
				stamps.BySlot[records[i].Slot] = records[i].Stamp()
				records[i].SetStamp(RowStamp{})
			}
		}
		var dst []byte
		if scratch == nil {
			dst = make([]byte, attempt.pageSize)
		} else {
			if int(attempt.pageSize) > len(scratch.page) {
				return CommonPrimaryLeafView{}, ErrCommonPrimaryLeafFull
			}
			dst = scratch.page[:int(attempt.pageSize)]
		}
		if _, err := EncodeCommonPrimaryLeaf(
			dst, attempt.class,
			CommonPrimaryLeafHeader{
				StoreID: seed, Generation: stripe.Header().Generation,
				Bucket: bucket, PageSize: attempt.pageSize,
			},
			seed, records, bounds,
		); err != nil {
			if errors.Is(err, ErrCommonPrimaryLeafNeedsWide) ||
				errors.Is(err, ErrCommonPrimaryLeafFull) {
				if stamps != nil && stamps.Stamped {
					// The next attempt places again: put the stamps back.
					for i := range records {
						records[i].SetStamp(stamps.BySlot[records[i].Slot])
					}
					stamps.BySlot = [CommonPrimaryLeafWideSlots]RowStamp{}
				}
				continue
			}
			return CommonPrimaryLeafView{}, err
		}
		return AdmittedCommonPrimaryLeaf(dst, seed, bucket, bounds), nil
	}
	return CommonPrimaryLeafView{}, ErrCommonPrimaryLeafFull
}
