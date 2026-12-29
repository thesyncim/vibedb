package storeio

import (
	"github.com/thesyncim/vibecodec/storeframe"
)

const (
	PostingPagePayloadHeaderSize = storeframe.PostingPagePayloadHeaderSize
	PostingSegmentHeaderSize     = storeframe.PostingSegmentHeaderSize
	PostingSegmentCollision      = storeframe.PostingSegmentCollision
)

// ErrPostingPageCorrupt reports a checksum-valid common page whose packed
// stable-slot posting streams are malformed or non-canonical.
var ErrPostingPageCorrupt = storeframe.ErrPostingPageCorrupt

type (
	PostingEntry         = storeframe.PostingEntry
	PostingLink          = storeframe.PostingLink
	PostingSegment       = storeframe.PostingSegment
	PostingPageHeader    = storeframe.PostingPageHeader
	PostingSegmentHeader = storeframe.PostingSegmentHeader
	PostingPageView      = storeframe.PostingPageView
	PostingSegmentView   = storeframe.PostingSegmentView
	PostingIterator      = storeframe.PostingIterator
)

func EncodePostingPage(dst []byte, header PostingPageHeader, segments []PostingSegment, nextLogicalID uint64, indexHighWater uint32) ([]byte, error) {
	out, err := storeframe.EncodePostingPage(dst, header, segments, nextLogicalID, indexHighWater)
	return out, mapPageCatalogErr(err)
}

func OpenPostingPage(src []byte, nextLogicalID uint64, indexHighWater uint32) (PostingPageView, error) {
	v, err := storeframe.OpenPostingPage(src, nextLogicalID, indexHighWater)
	return v, mapPageCatalogErr(err)
}

func PostingEntriesEncodedSize(entries []PostingEntry) (int, error) {
	n, err := storeframe.PostingEntriesEncodedSize(entries)
	return n, mapPageCatalogErr(err)
}

func PostingPagePrefix(entries []PostingEntry, encodedCapacity int) (count, encodedSize int, err error) {
	count, encodedSize, err = storeframe.PostingPagePrefix(entries, encodedCapacity)
	return count, encodedSize, mapPageCatalogErr(err)
}

func PostingEntryEncodedSize(previous uint32, entry PostingEntry, first bool) (int, error) {
	n, err := storeframe.PostingEntryEncodedSize(previous, entry, first)
	return n, mapPageCatalogErr(err)
}
