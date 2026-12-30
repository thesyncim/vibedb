package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/primaryexact"
	"github.com/thesyncim/vibecodec/storeframe"
)

const (
	primaryExactVersion            = primaryexact.Version
	primaryExactCatalogHeaderBytes = primaryexact.CatalogHeaderBytes
	// PrimaryExactCatalogPrefixBytes caps the routing prefix of a leaf's
	// first term stored in its catalog entry.
	PrimaryExactCatalogPrefixBytes = primaryexact.CatalogPrefixBytes

	// PrimaryExactCatalogPiece marks a leaf that is one stripe piece of a
	// giant term (a single-term leaf produced by the rule-2 cutter path);
	// PrimaryExactCatalogRunCut marks a leaf whose first term satisfies the
	// rule-1 run-cut predicate.
	PrimaryExactCatalogPiece  = primaryexact.CatalogPiece
	PrimaryExactCatalogRunCut = primaryexact.CatalogRunCut
	catalogRepeatPack         = primaryexact.CatalogRepeatPack
)

// ErrPrimaryExactIndexCorrupt reports a malformed ordered-primary exact index
// page, reference catalog, or posting that fails self-describing admission.
var ErrPrimaryExactIndexCorrupt = errors.New("vibedb: corrupt ordered-primary exact index")

// PrimaryExactIndexBounds are the publication bounds shared by the root and
// leaf envelopes. IndexCount is the canonical physical index count.
type PrimaryExactIndexBounds struct {
	StoreID           [16]byte
	Generation        uint64
	FileEnd           uint64
	NextLogicalID     uint64
	AllocationQuantum uint32
	MaxPageSize       uint32
	IndexCount        uint32
}

func toFramePageRef(ref PageRef) storeframe.PageRef {
	return storeframe.PageRef{
		Offset:     ref.Offset,
		LogicalID:  ref.LogicalID,
		Generation: ref.Generation,
		Length:     ref.Length,
		Kind:       storeframe.PageKind(ref.Kind),
	}
}

func fromFramePageRef(ref storeframe.PageRef) PageRef {
	return PageRef{
		Offset:     ref.Offset,
		LogicalID:  ref.LogicalID,
		Generation: ref.Generation,
		Length:     ref.Length,
		Kind:       PageKind(ref.Kind),
	}
}

func toFramePageHeader(h PageHeader) storeframe.PageHeader {
	return storeframe.PageHeader{
		StoreID:       h.StoreID,
		LogicalID:     h.LogicalID,
		Generation:    h.Generation,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          storeframe.PageKind(h.Kind),
	}
}

func toExactBounds(b PrimaryExactIndexBounds) primaryexact.Bounds {
	return primaryexact.Bounds{
		StoreID:           b.StoreID,
		Generation:        b.Generation,
		FileEnd:           b.FileEnd,
		NextLogicalID:     b.NextLogicalID,
		AllocationQuantum: b.AllocationQuantum,
		MaxPageSize:       b.MaxPageSize,
		IndexCount:        b.IndexCount,
	}
}

func mapPrimaryExactErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, primaryexact.ErrCorrupt):
		return fmt.Errorf("%w: %s", ErrPrimaryExactIndexCorrupt, err.Error())
	case errors.Is(err, primaryexact.ErrInvalidWrite):
		return fmt.Errorf("%w: %s", ErrInvalidWrite, err.Error())
	default:
		return err
	}
}

// EncodePrimaryExactLeafPage wraps one already canonical IndexTermLeaf in the
// common page envelope. encoded is exactly AppendIndexTermLeaf output.
func EncodePrimaryExactLeafPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	encoded []byte,
) ([]byte, error) {
	out, err := primaryexact.EncodeLeafPage(dst, storeID, generation, logicalID, encoded)
	return out, mapPrimaryExactErr(err)
}

// OpenPrimaryExactLeafPage validates the common envelope and returns the exact
// capacity-clipped IndexTermLeaf bytes.
func OpenPrimaryExactLeafPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) ([]byte, error) {
	out, err := primaryexact.OpenLeafPage(src, toFramePageRef(expected), toExactBounds(bounds))
	return out, mapPrimaryExactErr(err)
}

// ValidatePrimaryExactLeafPageLoaded validates an already CRC-verified exact
// leaf payload during PageCache admission.
func ValidatePrimaryExactLeafPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	return mapPrimaryExactErr(primaryexact.ValidateLeafPageLoaded(
		toFramePageHeader(header), payload, toFramePageRef(expected), toExactBounds(bounds),
	))
}

// PrimaryExactRootEntry is one physical index's row in the exact root:
// how many term leaves the index spans and the reference of its ordered
// catalog. LeafCount == 0 names an empty physical index (zero Catalog).
type PrimaryExactRootEntry struct {
	Catalog   PageRef
	LeafCount uint32
}

// EncodePrimaryExactRootPage writes the canonical physical-index-id to
// term-leaf-catalog mapping.
func EncodePrimaryExactRootPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	entries []PrimaryExactRootEntry,
) ([]byte, error) {
	var buf [primaryexact.MaxExactIndexes]primaryexact.RootEntry
	conv := buf[:0]
	if len(entries) <= len(buf) {
		conv = buf[:len(entries)]
	} else {
		conv = make([]primaryexact.RootEntry, len(entries))
	}
	for i, e := range entries {
		conv[i] = primaryexact.RootEntry{
			Catalog:   toFramePageRef(e.Catalog),
			LeafCount: e.LeafCount,
		}
	}
	out, err := primaryexact.EncodeRootPage(dst, storeID, generation, logicalID, conv)
	return out, mapPrimaryExactErr(err)
}

// PrimaryExactRootView is a validated exact root wrapping primaryexact.RootView.
type PrimaryExactRootView struct {
	inner primaryexact.RootView
}

func OpenPrimaryExactRootPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) (PrimaryExactRootView, error) {
	v, err := primaryexact.OpenRootPage(src, toFramePageRef(expected), toExactBounds(bounds))
	if err != nil {
		return PrimaryExactRootView{}, mapPrimaryExactErr(err)
	}
	return PrimaryExactRootView{inner: v}, nil
}

// ValidatePrimaryExactRootPageLoaded validates an already CRC-verified exact
// root payload during PageCache admission without copying payload bytes.
func ValidatePrimaryExactRootPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	return mapPrimaryExactErr(primaryexact.ValidateRootPageLoaded(
		toFramePageHeader(header), payload, toFramePageRef(expected), toExactBounds(bounds),
	))
}

func (v PrimaryExactRootView) Len() int { return v.inner.Len() }

// Entry returns one physical index's catalog row. ok is false for an
// out-of-range index or a non-canonical record.
func (v PrimaryExactRootView) Entry(index uint32) (PrimaryExactRootEntry, bool) {
	e, ok := v.inner.Entry(index)
	if !ok {
		return PrimaryExactRootEntry{}, false
	}
	return PrimaryExactRootEntry{
		Catalog:   fromFramePageRef(e.Catalog),
		LeafCount: e.LeafCount,
	}, true
}

// PrimaryExactCatalogEntry is one ordered term-leaf reference in a level-0
// catalog page.
type PrimaryExactCatalogEntry struct {
	LegacyCuts bool // decoded from the level-zero catalog header
	Leaf       PageRef
	Member     uint16
	FirstTile  uint32
	Flags      uint8
	Prefix     []byte
}

// PrimaryExactCatalogEntryBytes is the encoded size of one level-0 entry.
func PrimaryExactCatalogEntryBytes(prefixLen int) int {
	return primaryexact.CatalogEntryBytes(prefixLen)
}

// EncodePrimaryExactCatalogLeafPage writes one level-0 catalog page.
func EncodePrimaryExactCatalogLeafPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	entries []PrimaryExactCatalogEntry,
) ([]byte, error) {
	conv := make([]primaryexact.CatalogEntry, len(entries))
	for i := range entries {
		e := &entries[i]
		conv[i] = primaryexact.CatalogEntry{
			LegacyCuts: e.LegacyCuts,
			Leaf:       toFramePageRef(e.Leaf),
			Member:     e.Member,
			FirstTile:  e.FirstTile,
			Flags:      e.Flags,
			Prefix:     e.Prefix,
		}
	}
	out, err := primaryexact.EncodeCatalogLeafPage(dst, storeID, generation, logicalID, conv)
	return out, mapPrimaryExactErr(err)
}

// EncodePrimaryExactCatalogIndexPage writes one level-1 catalog page.
func EncodePrimaryExactCatalogIndexPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	children []PageRef,
) ([]byte, error) {
	conv := make([]storeframe.PageRef, len(children))
	for i, child := range children {
		conv[i] = toFramePageRef(child)
	}
	out, err := primaryexact.EncodeCatalogIndexPage(dst, storeID, generation, logicalID, conv)
	return out, mapPrimaryExactErr(err)
}

// PrimaryExactCatalogView is one validated catalog page wrapping primaryexact.CatalogView.
type PrimaryExactCatalogView struct {
	inner primaryexact.CatalogView
}

func OpenPrimaryExactCatalogPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) (PrimaryExactCatalogView, error) {
	v, err := primaryexact.OpenCatalogPage(src, toFramePageRef(expected), toExactBounds(bounds))
	if err != nil {
		return PrimaryExactCatalogView{}, mapPrimaryExactErr(err)
	}
	return PrimaryExactCatalogView{inner: v}, nil
}

// ValidatePrimaryExactCatalogPageLoaded validates an already CRC-verified exact
// catalog payload during PageCache admission.
func ValidatePrimaryExactCatalogPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	return mapPrimaryExactErr(primaryexact.ValidateCatalogPageLoaded(
		toFramePageHeader(header), payload, toFramePageRef(expected), toExactBounds(bounds),
	))
}

func (v PrimaryExactCatalogView) Level() uint8 { return v.inner.Level() }
func (v PrimaryExactCatalogView) Len() int     { return v.inner.Len() }

// Child returns one level-1 child reference.
func (v PrimaryExactCatalogView) Child(index uint32) (PageRef, bool) {
	ref, ok := v.inner.Child(index)
	if !ok {
		return PageRef{}, false
	}
	return fromFramePageRef(ref), true
}

// ForEachEntry streams a validated level-0 page's entries in order. The
// entry's Prefix borrows the page for the duration of the callback.
func (v PrimaryExactCatalogView) ForEachEntry(
	fn func(entry PrimaryExactCatalogEntry) error,
) error {
	it, err := v.inner.Iter()
	if err != nil {
		return mapPrimaryExactErr(err)
	}
	for {
		e, ok, err := it.Next()
		if err != nil {
			return mapPrimaryExactErr(err)
		}
		if !ok {
			return nil
		}
		if err := fn(PrimaryExactCatalogEntry{
			LegacyCuts: e.LegacyCuts,
			Leaf:       fromFramePageRef(e.Leaf),
			Member:     e.Member,
			FirstTile:  e.FirstTile,
			Flags:      e.Flags,
			Prefix:     e.Prefix,
		}); err != nil {
			return err
		}
	}
}

func validPrimaryExactRef(
	ref PageRef, kind PageKind, bounds PrimaryExactIndexBounds,
) bool {
	return toExactBounds(bounds).ValidRef(toFramePageRef(ref), storeframe.PageKind(kind))
}

func primaryExactCorrupt(what string) error {
	return fmt.Errorf("%w: %s", ErrPrimaryExactIndexCorrupt, what)
}

// VisitPrimaryLeafPostingRows enumerates one indexed compact stripe in lexical order.
func VisitPrimaryLeafPostingRows(
	page []byte, storeID [16]byte, bucket BucketID,
	bounds CommonPrimaryLeafBounds, scratch []byte,
	fn func(slot uint8, key, raw []byte, overflow bool) error,
) ([]byte, error) {
	stripe, err := OpenPostingStripe(page, storeID, bucket)
	if err != nil {
		return scratch, err
	}
	return stripe.VisitPostingRows(scratch, fn)
}

// VisitPostingRows visits a validated posting stripe in lexical order.
func (stripe *CompactPrimaryStripeView) VisitPostingRows(scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	if stripe == nil || stripe.Len() > CommonPrimaryLeafWideSlots {
		return scratch, primaryExactCorrupt("compact indexed leaf")
	}
	var err error
	for rank := 0; rank < stripe.Len(); rank++ {
		slot, ok := stripe.PostingSlot(rank)
		if !ok {
			return scratch, primaryExactCorrupt("compact posting slot")
		}
		scratch, err = stripe.visitPostingRow(rank, slot, scratch, fn)
		if err != nil {
			return scratch, err
		}
	}
	return scratch, nil
}

// OpenPostingStripe checks the indexed leaf identity and posting slot bound.
func OpenPostingStripe(page []byte, storeID [16]byte, bucket BucketID) (CompactPrimaryStripeView, error) {
	stripe, err := admittedCompactStripePage(page, storeID, bucket)
	if err != nil || stripe.Len() > CommonPrimaryLeafWideSlots {
		return CompactPrimaryStripeView{}, primaryExactCorrupt("compact indexed leaf")
	}
	return stripe, nil
}

// VisitPrimaryLeafSelectedPostingRows materializes only the stable slots named by selected.
func VisitPrimaryLeafSelectedPostingRows(
	page []byte, storeID [16]byte, bucket BucketID,
	bounds CommonPrimaryLeafBounds, selected [4]uint64, scratch []byte,
	fn func(slot uint8, key, raw []byte, overflow bool) error,
) ([]byte, error) {
	stripe, err := OpenPostingStripe(page, storeID, bucket)
	if err != nil {
		return scratch, err
	}
	return stripe.VisitSelectedPostingRows(selected, scratch, fn)
}

// VisitSelectedPostingRows visits a selection in lexical order.
func (stripe *CompactPrimaryStripeView) VisitSelectedPostingRows(selected [4]uint64, scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	if stripe == nil || stripe.Len() > CommonPrimaryLeafWideSlots {
		return scratch, primaryExactCorrupt("compact indexed leaf")
	}
	it := primaryexact.NewSelectedSlotIter(selected, stripe.slots, stripe.Len())
	var err error
	for {
		rank, slot, ok := it.Next()
		if !ok {
			return scratch, nil
		}
		scratch, err = stripe.visitPostingRow(rank, slot, scratch, fn)
		if err != nil {
			return scratch, err
		}
	}
}

func (stripe *CompactPrimaryStripeView) visitPostingRow(rank int, id uint8, scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	scratch, ok := stripe.AppendKey(scratch[:0], rank)
	if !ok {
		return scratch, primaryExactCorrupt("compact posting key")
	}
	end := len(scratch)
	scratch, overflow, ok := stripe.AppendRawValue(scratch, rank)
	if !ok {
		return scratch, primaryExactCorrupt("compact posting row")
	}
	return scratch, fn(id, scratch[:end], scratch[end:], overflow)
}

// VisitPrimaryExactIndexRefs authenticates and streams every page reachable
// from one exact-index root. The walk keeps at most the root and catalog depth
// leased, allowing a post-publication retirement driver to enqueue extents
// without retaining a graph-sized reference set.
func VisitPrimaryExactIndexRefs(
	cache *PageCache,
	root PageRef,
	bounds PrimaryExactIndexBounds,
	visit func(PageRef) error,
) error {
	if cache == nil || root == (PageRef{}) || visit == nil {
		return fmt.Errorf("%w: exact-index graph visitor", ErrInvalidWrite)
	}
	err := primaryexact.VisitRefs(
		toFramePageRef(root),
		toExactBounds(bounds),
		func(ref storeframe.PageRef, read func(page []byte) error) error {
			lease, err := cache.Acquire(fromFramePageRef(ref))
			if err != nil {
				return err
			}
			defer lease.Release()
			return read(lease.Page())
		},
		func(ref storeframe.PageRef) error {
			return visit(fromFramePageRef(ref))
		},
	)
	return mapPrimaryExactErr(err)
}
