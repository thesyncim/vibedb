package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/storeframe"
	"github.com/thesyncim/vibekit/freeext"
	"github.com/thesyncim/vibekit/holepunch"
)

const (
	// FreeImagePayloadHeaderSize and FreeDeltaPayloadHeaderSize leave the
	// records 8-byte aligned from the start of the page.
	FreeImagePayloadHeaderSize = freeext.FreeImagePayloadHeaderSize
	FreeDeltaPayloadHeaderSize = freeext.FreeDeltaPayloadHeaderSize
	// FreeImageRecordSize matches FreeDirectoryLeafRecordSize: an image record
	// is exactly one extent.
	FreeImageRecordSize = freeext.FreeImageRecordSize
	// FreeDeltaRecordSize adds the operation to an extent, padded so a record
	// never straddles a cache line boundary mid-field.
	FreeDeltaRecordSize = freeext.FreeDeltaRecordSize
)

// ErrFreeLogCorrupt reports a malformed durable free-set image or delta.
var ErrFreeLogCorrupt = errors.New("vibedb: corrupt Store free log")

// A FreeOp is the effect one delta record has on the free set.
type FreeOp = freeext.FreeOp

const (
	// FreeOpSet inserts the extent, replacing any extent at the same offset.
	FreeOpSet = freeext.FreeOpSet
	// FreeOpDelete removes the extent at the record's offset.
	FreeOpDelete = freeext.FreeOpDelete
)

// A FreeDelta is one recorded change to the free set.
type FreeDelta = freeext.FreeDelta

// FreeLogHeader is the identity shared by image and delta pages.
type FreeLogHeader = freeext.FreeLogHeader

// FreeImageView is a validated, read-only view of one image page.
type FreeImageView struct {
	inner freeext.FreeImageView
}

// FreeDeltaView is a validated, read-only view of one delta page.
type FreeDeltaView struct {
	inner freeext.FreeDeltaView
}

// FreeImageRecordCapacity returns how many extents fit in one image page of
// pageSize bytes.
func FreeImageRecordCapacity(pageSize uint32) int {
	return freeext.FreeImageRecordCapacity(pageSize)
}

// FreeDeltaRecordCapacity returns how many delta records fit in one delta page
// of pageSize bytes.
func FreeDeltaRecordCapacity(pageSize uint32) int {
	return freeext.FreeDeltaRecordCapacity(pageSize)
}

func toFreeextPageRef(r PageRef) freeext.PageRef {
	return freeext.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       freeext.PageKind(r.Kind),
	}
}

func fromFreeextPageRef(r freeext.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func toFreeextPageHeader(h PageHeader) freeext.PageHeader {
	return freeext.PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          freeext.PageKind(h.Kind),
	}
}

func mapFreeextErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, freeext.ErrRetiredExtentCapacity):
		return ErrRetiredExtentCapacity
	case errors.Is(err, freeext.ErrFreeLogCorrupt):
		return fmt.Errorf("%w: %s", ErrFreeLogCorrupt, err.Error())
	case errors.Is(err, freeext.ErrInvalidWrite):
		return fmt.Errorf("%w: %s", ErrInvalidWrite, err.Error())
	default:
		return err
	}
}

// EncodeFreeImagePage writes one segment of the image.
func EncodeFreeImagePage(
	dst []byte, header FreeLogHeader, extents []FreeExtent,
	fileEnd, nextLogicalID uint64,
) ([]byte, error) {
	out, err := freeext.EncodeFreeImagePage(dst, header, extents, fileEnd, nextLogicalID)
	return out, mapFreeextErr(err)
}

// EncodeFreeDeltaPage writes one commit's free-set diff.
func EncodeFreeDeltaPage(
	dst []byte, header FreeLogHeader, deltas []FreeDelta, prev, indexHead PageRef,
	fileEnd, nextLogicalID uint64,
) ([]byte, error) {
	out, err := freeext.EncodeFreeDeltaPage(dst, header, deltas, toFreeextPageRef(prev), toFreeextPageRef(indexHead), fileEnd, nextLogicalID)
	return out, mapFreeextErr(err)
}

// OpenFreeImagePage validates one image page's framing and records.
func OpenFreeImagePage(src []byte, fileEnd, nextLogicalID uint64) (FreeImageView, error) {
	v, err := freeext.OpenFreeImagePage(src, fileEnd, nextLogicalID)
	if err != nil {
		return FreeImageView{}, mapFreeextErr(err)
	}
	return FreeImageView{inner: v}, nil
}

// ValidateFreeImagePageLoaded validates a decoded image page payload during
// PageCache admission.
func ValidateFreeImagePageLoaded(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64) error {
	return mapFreeextErr(freeext.ValidateFreeImagePageLoaded(toFreeextPageHeader(pageHeader), payload, fileEnd, nextLogicalID))
}

// OpenFreeDeltaPage validates one delta page's framing and records.
func OpenFreeDeltaPage(src []byte, fileEnd, nextLogicalID uint64) (FreeDeltaView, error) {
	v, err := freeext.OpenFreeDeltaPage(src, fileEnd, nextLogicalID)
	if err != nil {
		return FreeDeltaView{}, mapFreeextErr(err)
	}
	return FreeDeltaView{inner: v}, nil
}

// ValidateFreeDeltaPageLoaded validates a decoded delta page payload during
// PageCache admission.
func ValidateFreeDeltaPageLoaded(pageHeader PageHeader, payload []byte, fileEnd, nextLogicalID uint64) error {
	return mapFreeextErr(freeext.ValidateFreeDeltaPageLoaded(toFreeextPageHeader(pageHeader), payload, fileEnd, nextLogicalID))
}

// Header returns the image page's identity.
func (v FreeImageView) Header() FreeLogHeader { return v.inner.Header() }

// Len returns how many extents this page holds.
func (v FreeImageView) Len() int { return v.inner.Len() }

// ExtentAt decodes the rank-th extent.
func (v FreeImageView) ExtentAt(rank int) (FreeExtent, bool) { return v.inner.ExtentAt(rank) }

// Header returns the delta page's identity.
func (v FreeDeltaView) Header() FreeLogHeader { return v.inner.Header() }

// Len returns how many records this page holds.
func (v FreeDeltaView) Len() int { return v.inner.Len() }

// Prev returns the delta this one supersedes, or the zero ref.
func (v FreeDeltaView) Prev() PageRef { return fromFreeextPageRef(v.inner.Prev()) }

// IndexHead returns the newest page of the segment index this delta chain is
// relative to.
func (v FreeDeltaView) IndexHead() PageRef { return fromFreeextPageRef(v.inner.IndexHead()) }

// DeltaAt decodes the rank-th record.
func (v FreeDeltaView) DeltaAt(rank int) (FreeDelta, bool) { return v.inner.DeltaAt(rank) }

func validateFreeDeltaRecord(delta FreeDelta, pageSize uint32, fileEnd uint64) error {
	switch delta.Op {
	case FreeOpSet:
		return validateFreeExtent(delta.Extent, pageSize, fileEnd)
	case FreeOpDelete:
		quantum := uint64(pageSize)
		layout, err := MutableStoreLayout(pageSize)
		if err != nil {
			return err
		}
		if delta.Extent.Length != 0 || delta.Extent.RetiredGeneration != 0 ||
			delta.Extent.Offset%quantum != 0 ||
			delta.Extent.Offset < layout.DataStart ||
			delta.Extent.Offset > fileEnd {
			return fmt.Errorf("%w: free delete record", ErrInvalidWrite)
		}
		return nil
	default:
		return fmt.Errorf("%w: free delta operation", ErrInvalidWrite)
	}
}

func decodeFreeDelta(record []byte) (FreeDelta, bool) {
	op := FreeOp(record[0])
	if op != FreeOpSet && op != FreeOpDelete || !allZero(record[1:8]) {
		return FreeDelta{}, false
	}
	return FreeDelta{Op: op, Extent: FreeExtent{
		Offset:            binary.LittleEndian.Uint64(record[8:16]),
		Length:            binary.LittleEndian.Uint64(record[16:24]),
		RetiredGeneration: binary.LittleEndian.Uint64(record[24:32]),
	}}, true
}

// FreeExtent is one page-aligned physical range retired by a copy-on-write
// publication. RetiredGeneration is the last Store generation that may reach
// it; reuse additionally waits for every read lease and protected recovery
// root to advance beyond that generation.
//
// Coalescing two adjacent extents keeps the greater RetiredGeneration, never
// the lesser: the merged range is reachable from every generation either input
// was reachable from, so taking the minimum would advertise the older half for
// reuse while a recovery root could still dereference the newer one.
type FreeExtent = holepunch.Extent

func validateFreeExtent(extent FreeExtent, pageSize uint32, fileEnd uint64) error {
	quantum := uint64(pageSize)
	layout, err := MutableStoreLayout(pageSize)
	if err != nil {
		return err
	}
	if extent.Length == 0 || extent.Offset < layout.DataStart ||
		extent.Offset%quantum != 0 || extent.Length%quantum != 0 ||
		extent.Offset > maxSuperblockFileOffset || extent.Length > fileEnd || extent.Offset > fileEnd-extent.Length ||
		extent.RetiredGeneration == 0 {
		return fmt.Errorf("%w: invalid free extent", ErrInvalidWrite)
	}
	return nil
}

// FreeExtentIndex is a caller-backed 64-way max-length hierarchy over an
// offset-ordered FreeExtent slice providing exact lowest-offset first-fit
// allocation with zero heap allocations.
type FreeExtentIndex = freeext.FreeExtentIndex

// FreeExtentIndexCapacity returns the number of uint64 elements required to
// index extentCount extents.
func FreeExtentIndexCapacity(extentCount int) int {
	return freeext.FreeExtentIndexCapacity(extentCount)
}

const (
	// MaterializationJournalSize preserves the fixed 4-KiB reserved slot size
	// in the mutable file prefix so DataStart stays compatible with existing
	// format-0 files after retirement of the in-place undo capsule writer.
	MaterializationJournalSize = storeframe.MaterializationJournalSize
)

// MutableStoreFileLayout is the allocator-excluded prefix of a mutable Store
// page file, shared with github.com/thesyncim/vibecodec/storeframe.
type MutableStoreFileLayout = storeframe.MutableStoreFileLayout

// MutableStoreLayout returns the authoritative fixed layout for a mutable
// Store page file. No PageRef or free extent may start below DataStart.
func MutableStoreLayout(pageSize uint32) (MutableStoreFileLayout, error) {
	layout, err := storeframe.MutableStoreLayout(pageSize)
	if err != nil {
		return MutableStoreFileLayout{}, fmt.Errorf(
			"%w: mutable Store page size=%d", ErrInvalidWrite, pageSize,
		)
	}
	return layout, nil
}

const maxIntValue = int(^uint(0) >> 1)

// checkedSizeAdd adds two non-negative byte counts without wrapping and keeps
// the result within limit.
func checkedSizeAdd(total, addition, limit uint64) (uint64, bool) {
	if total > limit || addition > limit-total {
		return 0, false
	}
	return total + addition, true
}

// checkedSizeMul multiplies two non-negative byte counts without wrapping and
// keeps the result within limit.
func checkedSizeMul(count, width, limit uint64) (uint64, bool) {
	if count != 0 && width > limit/count {
		return 0, false
	}
	return count * width, true
}

// checkedSizeInt admits a byte count only when both the serialized format and
// the current architecture can represent it.
func checkedSizeInt(size, formatLimit uint64) (int, bool) {
	limit := formatLimit
	if intLimit := uint64(maxIntValue); intLimit < limit {
		limit = intLimit
	}
	if size > limit {
		return 0, false
	}
	return int(size), true
}
