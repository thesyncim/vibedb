package storeio

import "github.com/thesyncim/vibekit/freeext"

const (
	// FreeIndexPayloadHeaderSize leaves segment records 8-byte aligned from the
	// start of the page.
	FreeIndexPayloadHeaderSize = freeext.FreeIndexPayloadHeaderSize
	// FreeIndexRecordSize is one segment descriptor: where its page is, where
	// its extents start, and how much it can serve without being read.
	FreeIndexRecordSize = freeext.FreeIndexRecordSize
	// FreeLogMaxIndexPages bounds the segment index, and with it the free set.
	FreeLogMaxIndexPages = freeext.FreeLogMaxIndexPages
)

// FreeSegment is one descriptor in the free image's index.
type FreeSegment struct {
	Ref         PageRef
	FirstOffset uint64
	LargestFree uint64
	Count       uint32
}

// FreeIndexView is a validated, read-only view of one index page.
type FreeIndexView struct {
	inner freeext.FreeIndexView
}

// FreeIndexRecordCapacity returns how many segment descriptors fit in one index
// page of pageSize bytes.
func FreeIndexRecordCapacity(pageSize uint32) int {
	return freeext.FreeIndexRecordCapacity(pageSize)
}

func toFreeextSegment(s FreeSegment) freeext.FreeSegment {
	return freeext.FreeSegment{
		Ref:         toFreeextPageRef(s.Ref),
		FirstOffset: s.FirstOffset,
		LargestFree: s.LargestFree,
		Count:       s.Count,
	}
}

func fromFreeextSegment(s freeext.FreeSegment) FreeSegment {
	return FreeSegment{
		Ref:         fromFreeextPageRef(s.Ref),
		FirstOffset: s.FirstOffset,
		LargestFree: s.LargestFree,
		Count:       s.Count,
	}
}

// EncodeFreeIndexPage writes one page of the segment index.
func EncodeFreeIndexPage(
	dst []byte, header FreeLogHeader, segments []FreeSegment, prev PageRef,
	fileEnd, nextLogicalID uint64,
) ([]byte, error) {
	fsegs := make([]freeext.FreeSegment, len(segments))
	for i, s := range segments {
		fsegs[i] = toFreeextSegment(s)
	}
	out, err := freeext.EncodeFreeIndexPage(dst, header, fsegs, toFreeextPageRef(prev), fileEnd, nextLogicalID)
	return out, mapFreeextErr(err)
}

// OpenFreeIndexPage validates one index page's framing and records.
func OpenFreeIndexPage(src []byte, fileEnd, nextLogicalID uint64) (FreeIndexView, error) {
	v, err := freeext.OpenFreeIndexPage(src, fileEnd, nextLogicalID)
	if err != nil {
		return FreeIndexView{}, mapFreeextErr(err)
	}
	return FreeIndexView{inner: v}, nil
}

// ValidateFreeIndexPageLoaded validates a decoded index page payload during
// PageCache admission.
func ValidateFreeIndexPageLoaded(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64) error {
	return mapFreeextErr(freeext.ValidateFreeIndexPageLoaded(toFreeextPageHeader(pageHeader), payload, fileEnd, nextLogicalID))
}

// Header returns the index page's identity.
func (v FreeIndexView) Header() FreeLogHeader { return v.inner.Header() }

// Len returns how many segment descriptors this page holds.
func (v FreeIndexView) Len() int { return v.inner.Len() }

// Prev returns the older index page, or the zero ref on the lowest page.
func (v FreeIndexView) Prev() PageRef { return fromFreeextPageRef(v.inner.Prev()) }

// SegmentAt decodes the rank-th segment descriptor.
func (v FreeIndexView) SegmentAt(rank int) (FreeSegment, bool) {
	s, ok := v.inner.SegmentAt(rank)
	if !ok {
		return FreeSegment{}, false
	}
	return fromFreeextSegment(s), true
}
