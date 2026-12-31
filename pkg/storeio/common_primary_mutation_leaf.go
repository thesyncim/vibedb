package storeio

import "fmt"

// PrimaryLeafMutationScratch owns the bounded temporary storage used to render
// a compact stripe into a reusable record slice and byte heap.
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

// PageScratch lends the caller the writable page partition until the next
// use of that page or teardown of its owner. RenderRecordsWithScratch can
// run while the caller owns the page because its heap is disjoint. The
// caller must finish all reads of the assembled page before reusing it.
func (s *PrimaryLeafMutationScratch) PageScratch() []byte {
	if s == nil {
		return nil
	}
	return s.page[:len(s.page):len(s.page)]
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
	if len(payload) < 3 {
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

func admittedCompactStripePage(page []byte, storeID [16]byte, bucket BucketID) (CompactPrimaryStripeView, error) {
	header, headerOK := decodePageHeader(page)
	if !headerOK || int(header.PageSize) != len(page) ||
		PageHeaderSize+int(header.PayloadLength)+PageTrailerSize > len(page) {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt)
	}
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	payload := page[PageHeaderSize:payloadEnd:payloadEnd]
	if PrimaryLeafClassPayload(payload) != CommonPrimaryLeafCompact {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: non-compact primary leaf", ErrCommonPrimaryLeafCorrupt)
	}
	stripe, ok := AdmittedCachedCompactPrimaryStripe(header, payload, storeID, bucket)
	if !ok {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt)
	}
	return stripe, nil
}
