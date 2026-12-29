package storeio

import (
	"errors"
	"io"

	"github.com/thesyncim/vibecodec/storeframe"
)

const (
	PageCatalogMaxIndexColumns          = storeframe.PageCatalogMaxIndexColumns
	PageCatalogMaxLogicalIndexes        = storeframe.PageCatalogMaxLogicalIndexes
	PageCatalogMaxPhysicalIndexes       = storeframe.PageCatalogMaxPhysicalIndexes
	PageCatalogMaxSkipIndexes           = storeframe.PageCatalogMaxSkipIndexes
	PageCatalogMaxSchemaFields          = storeframe.PageCatalogMaxSchemaFields
	PageCatalogMaxTinIndexes            = storeframe.PageCatalogMaxTinIndexes
	PageCatalogMaxUniqueStrings         = storeframe.PageCatalogMaxUniqueStrings
	PageCatalogMaxStringBytes           = storeframe.PageCatalogMaxStringBytes
	PageCatalogMaxCanonicalBytes        = storeframe.PageCatalogMaxCanonicalBytes
	PageCatalogDigestSize               = storeframe.PageCatalogDigestSize
	PageCatalogCanonicalHeaderSize      = storeframe.PageCatalogCanonicalHeaderSize
	PageCatalogSegmentPageSize          = storeframe.PageCatalogSegmentPageSize
	PageCatalogSegmentPayloadHeaderSize = storeframe.PageCatalogSegmentPayloadHeaderSize
	PageCatalogSegmentDataCapacity      = storeframe.PageCatalogSegmentDataCapacity

	PageCatalogSchemaNull    = storeframe.PageCatalogSchemaNull
	PageCatalogSchemaBool    = storeframe.PageCatalogSchemaBool
	PageCatalogSchemaNumber  = storeframe.PageCatalogSchemaNumber
	PageCatalogSchemaInteger = storeframe.PageCatalogSchemaInteger
	PageCatalogSchemaString  = storeframe.PageCatalogSchemaString
	PageCatalogSchemaArray   = storeframe.PageCatalogSchemaArray
	PageCatalogSchemaObject  = storeframe.PageCatalogSchemaObject
	PageCatalogSchemaAny     = storeframe.PageCatalogSchemaAny
)

var (
	// ErrPageCatalogDefinition reports caller input that cannot have one
	// unambiguous durable meaning.
	ErrPageCatalogDefinition = storeframe.ErrPageCatalogDefinition
	// ErrPageCatalogCorrupt reports a checksum-valid catalog page or complete
	// chain that is malformed, non-canonical, out of bounds, or grafted from a
	// different Store image.
	ErrPageCatalogCorrupt = storeframe.ErrPageCatalogCorrupt
)

type (
	PageCatalogIndex       = storeframe.PageCatalogIndex
	PageCatalogSchemaField = storeframe.PageCatalogSchemaField
	PageCatalogSchema      = storeframe.PageCatalogSchema
	PageCatalogTinIndex    = storeframe.PageCatalogTinIndex
	PageCatalogDefinition  = storeframe.PageCatalogDefinition
	CanonicalPageCatalog   = storeframe.CanonicalPageCatalog
	PageCatalogBounds      = storeframe.PageCatalogBounds
)

// PageCatalogSegmentHeader identifies one immutable catalog chain page.
type PageCatalogSegmentHeader struct {
	StoreID    [16]byte
	Generation uint64
	LogicalID  uint64
	Ordinal    uint16
	Next       PageRef
}

// PageCatalogChainPage pairs a physical reference with its exact page image.
type PageCatalogChainPage struct {
	Ref  PageRef
	Page []byte
}

// PageCatalogSegmentView exposes one validated catalog chain page.
type PageCatalogSegmentView struct {
	inner storeframe.PageCatalogSegmentView
}

func (v PageCatalogSegmentView) Header() PageCatalogSegmentHeader {
	h := v.inner.Header()
	return PageCatalogSegmentHeader{
		StoreID:    h.StoreID,
		Generation: h.Generation,
		LogicalID:  h.LogicalID,
		Ordinal:    h.Ordinal,
		Next:       fromStoreframePageRef(h.Next),
	}
}
func (v PageCatalogSegmentView) Digest() [PageCatalogDigestSize]byte { return v.inner.Digest() }
func (v PageCatalogSegmentView) TotalBytes() int                     { return v.inner.TotalBytes() }
func (v PageCatalogSegmentView) SegmentCount() int                   { return v.inner.SegmentCount() }
func (v PageCatalogSegmentView) DataOffset() int                     { return v.inner.DataOffset() }
func (v PageCatalogSegmentView) Data() []byte                        { return v.inner.Data() }

func toStoreframePageRef(r PageRef) storeframe.PageRef {
	return storeframe.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       storeframe.PageKind(r.Kind),
	}
}

func fromStoreframePageRef(r storeframe.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func mapPageCatalogErr(err error) error {
	if errors.Is(err, storeframe.ErrInvalidWrite) {
		return errors.Join(ErrInvalidWrite, err)
	}
	return err
}

func BuildCanonicalPageCatalog(definition PageCatalogDefinition) (*CanonicalPageCatalog, error) {
	cat, err := storeframe.BuildCanonicalPageCatalog(definition)
	return cat, mapPageCatalogErr(err)
}

func OpenCanonicalPageCatalog(src []byte) (*CanonicalPageCatalog, error) {
	cat, err := storeframe.OpenCanonicalPageCatalog(src)
	return cat, mapPageCatalogErr(err)
}

func EncodePageCatalogSegment(
	dst []byte,
	header PageCatalogSegmentHeader,
	catalog *CanonicalPageCatalog,
	bounds PageCatalogBounds,
) ([]byte, error) {
	out, err := storeframe.EncodePageCatalogSegment(
		dst,
		storeframe.PageCatalogSegmentHeader{
			StoreID:    header.StoreID,
			Generation: header.Generation,
			LogicalID:  header.LogicalID,
			Ordinal:    header.Ordinal,
			Next:       toStoreframePageRef(header.Next),
		},
		catalog,
		bounds,
	)
	return out, mapPageCatalogErr(err)
}

func OpenPageCatalogSegment(src []byte, bounds PageCatalogBounds) (PageCatalogSegmentView, error) {
	v, err := storeframe.OpenPageCatalogSegment(src, bounds)
	if err != nil {
		return PageCatalogSegmentView{}, mapPageCatalogErr(err)
	}
	return PageCatalogSegmentView{inner: v}, nil
}

func OpenPageCatalogChainAt(
	reader io.ReaderAt,
	head PageRef,
	bounds PageCatalogBounds,
	scratch []byte,
) (*CanonicalPageCatalog, error) {
	cat, err := storeframe.OpenPageCatalogChainAt(reader, toStoreframePageRef(head), bounds, scratch)
	return cat, mapPageCatalogErr(err)
}

func OpenPageCatalogChain(pages []PageCatalogChainPage, bounds PageCatalogBounds) (*CanonicalPageCatalog, error) {
	if len(pages) == 0 && bounds == (PageCatalogBounds{}) {
		return storeframe.OpenCanonicalPageCatalog(nil)
	}
	sfPages := make([]storeframe.PageCatalogChainPage, len(pages))
	for i, p := range pages {
		sfPages[i] = storeframe.PageCatalogChainPage{
			Ref:  toStoreframePageRef(p.Ref),
			Page: p.Page,
		}
	}
	cat, err := storeframe.OpenPageCatalogChain(sfPages, bounds)
	return cat, mapPageCatalogErr(err)
}

func pageCatalogSegmentDataCapacity(pageSize uint32) (int, bool) {
	if !storeframe.ValidPhysicalPageSize(pageSize) {
		return 0, false
	}
	return int(pageSize) - PageHeaderSize - PageTrailerSize - PageCatalogSegmentPayloadHeaderSize, true
}

func pageCatalogSegmentCountFor(total, pageSize uint32) uint16 {
	capacity, ok := pageCatalogSegmentDataCapacity(pageSize)
	if !ok || total == 0 {
		return 0
	}
	return uint16((uint64(total) + uint64(capacity) - 1) / uint64(capacity))
}

func catalogSegmentRef(head PageRef, pageSize uint32, ordinal uint64) PageRef {
	return PageRef{
		Offset:     head.Offset + ordinal*uint64(pageSize),
		LogicalID:  head.LogicalID + ordinal,
		Generation: head.Generation,
		Length:     pageSize,
		Kind:       PageCatalogSegment,
	}
}

func pageCatalogCommonPrefix(a, b string) int {
	limit := min(len(a), len(b))
	n := 0
	for n < limit && a[n] == b[n] {
		n++
	}
	return n
}
