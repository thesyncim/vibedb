package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/termposting"
	"github.com/thesyncim/vibetin/termleaf"
)

const (
	// IndexTermLeafMaxBytes keeps every internal offset bounded to sixteen bits.
	IndexTermLeafMaxBytes = termleaf.MaxBytes

	// IndexTermLeafRestartInterval bounds exact binary-search restart steps.
	IndexTermLeafRestartInterval = termleaf.RestartInterval

	indexTermLeafHeaderBytes     = 32
	indexTermLeafDescriptorBytes = 12
)

// ErrIndexTermLeafCorrupt reports a checksum-valid but structurally or
// semantically invalid exact-term leaf as well as checksum damage.
var ErrIndexTermLeafCorrupt = termleaf.ErrCorrupt

// IndexTermLeafLiveLookup resolves the immutable stable-slot liveness tile.
type IndexTermLeafLiveLookup = termleaf.LiveLookup

// IndexTermPosting is the compact tile-posting descriptor carried by
// IndexTermLeafPosting.
type IndexTermPosting = termleaf.Posting

// IndexTermMask is one non-empty 64-row chunk relative to a 4,096-row tile.
type IndexTermMask = termleaf.Mask

// IndexTermLeafPosting is one already canonical adaptive posting supplied to
// the leaf builder.
type IndexTermLeafPosting = termleaf.LeafPosting

// IndexTermLeafTerm groups all non-empty tile postings for one exact canonical
// scalar tuple.
type IndexTermLeafTerm = termleaf.Term

// IndexTermLeafView is a fully admitted immutable exact-term leaf.
type IndexTermLeafView = termleaf.View

// IndexTermLeafMatch is the posting aggregate for one exact term.
type IndexTermLeafMatch = termleaf.Match

// IndexTermLeafIterator streams distinct exact terms in canonical order.
type IndexTermLeafIterator = termleaf.Iterator

// IndexTermLeafPostingIterator streams one exact term's tile postings.
type IndexTermLeafPostingIterator = termleaf.PostingIterator

// IndexTermLeafAggregateIterator streams ordered non-empty chunk masks.
type IndexTermLeafAggregateIterator = termleaf.AggregateIterator

// IndexTermLeafPostingView is one trusted tile posting from an admitted leaf.
type IndexTermLeafPostingView = termleaf.PostingView

// IndexTermLeafMaskIterator streams ordered non-empty 64-row masks.
type IndexTermLeafMaskIterator = termleaf.MaskIterator

// IndexTermLeafDirectBlockView is a contiguous tile run with a shared shape.
type IndexTermLeafDirectBlockView = termleaf.DirectBlockView

// IndexTermLeafDirectBlockIterator iterates a direct posting block.
type IndexTermLeafDirectBlockIterator = termleaf.DirectBlockIterator

// IndexTermLeafBuilder owns reusable scratch for deterministic leaf encoding.
type IndexTermLeafBuilder struct {
	inner termleaf.Builder
}

// Append appends one deterministic exact-term leaf reusing builder scratch.
func (b *IndexTermLeafBuilder) Append(
	dst []byte,
	storeID [16]byte,
	terms []IndexTermLeafTerm,
) ([]byte, error) {
	b.inner.SetAdaptiveCodec(termPostingAdaptiveCodec{})
	out, err := b.inner.Append(dst, storeID, terms)
	return out, wrapTermLeafWriteErr(err)
}

// AppendReusing appends one deterministic exact-term leaf reusing a spare
// buffer from spares when possible.
func (b *IndexTermLeafBuilder) AppendReusing(
	spares *[][]byte,
	storeID [16]byte,
	terms []IndexTermLeafTerm,
) ([]byte, error) {
	b.inner.SetAdaptiveCodec(termPostingAdaptiveCodec{})
	out, err := b.inner.AppendReusing(spares, storeID, terms)
	return out, wrapTermLeafWriteErr(err)
}

// AppendIndexTermLeaf appends one deterministic exact-term leaf.
func AppendIndexTermLeaf(
	dst []byte,
	storeID [16]byte,
	terms []IndexTermLeafTerm,
) ([]byte, error) {
	out, err := termleaf.AppendWithCodec(dst, storeID, terms, termPostingAdaptiveCodec{})
	return out, wrapTermLeafWriteErr(err)
}

// OpenIndexTermLeaf validates and opens an immutable VJTL or VJDS leaf.
func OpenIndexTermLeaf(
	encoded []byte,
	storeID [16]byte,
	live IndexTermLeafLiveLookup,
) (IndexTermLeafView, error) {
	return termleaf.OpenWithCodec(encoded, storeID, live, termPostingAdaptiveCodec{})
}

// OpenBuiltIndexTermLeaf opens a leaf that the caller has just encoded.
func OpenBuiltIndexTermLeaf(
	encoded []byte,
	storeID [16]byte,
	live IndexTermLeafLiveLookup,
) (IndexTermLeafView, error) {
	return termleaf.OpenBuiltWithCodec(encoded, storeID, live, termPostingAdaptiveCodec{})
}

func wrapTermLeafWriteErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, termleaf.ErrInvalidWrite) {
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return err
}

type termPostingAdaptiveCodec struct{}

type termPostingAdaptiveIter struct {
	it termposting.Iterator
}

func (it *termPostingAdaptiveIter) Next() (termleaf.Mask, bool) {
	m, ok := it.it.Next()
	return termleaf.Mask{Chunk: m.Chunk, Bits: m.Bits}, ok
}

func (termPostingAdaptiveCodec) DecodeMasks(
	posting termleaf.Posting,
	component []byte,
	live *[termleaf.TileChunks]uint64,
	dst *[termleaf.TileChunks]uint64,
) error {
	view, err := termposting.Open(toTermPosting(posting), component, live)
	if err != nil {
		return err
	}
	if !view.MasksInto(dst) {
		return termposting.ErrCorrupt
	}
	return nil
}

func (termPostingAdaptiveCodec) Open(
	posting termleaf.Posting,
	component []byte,
	live *[termleaf.TileChunks]uint64,
) (termleaf.AdaptiveIterator, error) {
	view, err := termposting.Open(toTermPosting(posting), component, live)
	if err != nil {
		return nil, err
	}
	return &termPostingAdaptiveIter{it: view.Iterator()}, nil
}

func toTermPosting(p termleaf.Posting) termposting.Posting {
	return termposting.Posting{
		TileID:       p.TileID,
		Rows:         p.Rows,
		EncodedBytes: p.EncodedBytes,
		Codec:        termposting.Codec(p.Codec),
		Placement:    termposting.Placement(p.Placement),
		Inline:       p.Inline,
		ComponentID:  termposting.ComponentID(p.ComponentID),
	}
}

func termPostingToTermLeaf(p TermPosting) IndexTermPosting {
	return IndexTermPosting{
		TileID:       p.TileID,
		Rows:         p.Rows,
		EncodedBytes: p.EncodedBytes,
		Codec:        termleaf.PostingCodec(p.Codec),
		Placement:    termleaf.PostingPlacement(p.Placement),
		Inline:       p.Inline,
		ComponentID:  termleaf.ComponentID(p.ComponentID),
	}
}
