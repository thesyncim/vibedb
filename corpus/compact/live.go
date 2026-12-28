package compact

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

// View is one generation's content: a base and the ordered delta stack applied
// on top of it. A nil Stack is an empty stack.
type View struct {
	Base  BaseReader
	Stack *delta.DeltaStack
}

// IdentityFunc extracts a document's full external identity from its payload.
// VDELTA01 stores only a 64-bit ExternalID, so two distinct identities can hash
// to the same value; when an IdentityFunc is supplied, every pair of documents
// sharing an ExternalID must also share an identity, or compaction fails with
// ErrExternalIDCollision.
type IdentityFunc func(payload []byte) ([]byte, error)

// liveSet is the merged live content of a View.
type liveSet struct {
	// docs holds every live document in ascending ExternalID order.
	docs []Doc
	// fromBase[i] reports whether docs[i] is a base document.
	fromBase []bool
	// removed holds, in ascending order, every ExternalID the stack removed and
	// that is not live: tombstoned IDs plus base documents shadowed by ordinal.
	removed []uint64
	// vectorDim and quant are the view's vector encoding.
	vectorDim uint16
	quant     delta.QuantKind
	// sourceTag is the stack's common source tag ("" when mixed or empty).
	sourceTag string
	// lastDeltaSeq is the highest delta sequence in the stack (0 when empty).
	lastDeltaSeq uint64
	// ordinalEnd is the first ordinal above the base range and above every
	// delta document of the stack, live or not.
	ordinalEnd uint64
}

func (v View) validate() error {
	if v.Base == nil {
		return fmt.Errorf("%w: nil base", ErrInvalidOptions)
	}
	if v.Stack == nil {
		return nil
	}
	if v.Stack.Closed() {
		return fmt.Errorf("%w: delta stack is closed", ErrInvalidOptions)
	}
	if v.Stack.Len() > 0 && v.Stack.BaseGen() != v.Base.Gen() {
		return fmt.Errorf("%w: delta stack targets base generation %d, base is generation %d",
			ErrInvalidBase, v.Stack.BaseGen(), v.Base.Gen())
	}
	return nil
}

func (v View) stackLen() int {
	if v.Stack == nil {
		return 0
	}
	return v.Stack.Len()
}

// vectorConfig returns the single vector encoding used by the view and fails
// when the base and a delta segment disagree.
func (v View) vectorConfig() (uint16, delta.QuantKind, error) {
	dim, quant := v.Base.VectorDim(), v.Base.QuantKind()
	for i := range v.stackLen() {
		seg, _ := v.Stack.Segment(i)
		hdr := seg.Header()
		if hdr.QuantKind == delta.QuantNone {
			continue
		}
		if quant == delta.QuantNone {
			dim, quant = hdr.VectorDim, hdr.QuantKind
			continue
		}
		if hdr.QuantKind != quant || hdr.VectorDim != dim {
			return 0, 0, fmt.Errorf("%w: segment %d stores %s/%d vectors, base stores %s/%d",
				ErrInvalidBase, i, hdr.QuantKind, hdr.VectorDim, quant, dim)
		}
	}
	return dim, quant, nil
}

// identityChecker enforces that documents sharing an ExternalID share an identity.
type identityChecker struct {
	fn   IdentityFunc
	seen corpusio.U64Table[[]byte]
}

func (c *identityChecker) check(doc *Doc, where string) error {
	if c.fn == nil {
		return nil
	}
	id, err := c.fn(doc.Payload)
	if err != nil {
		return fmt.Errorf("compact: identity of external ID 0x%016x (%s): %w", doc.ExternalID, where, err)
	}
	prev, ok := c.seen.Get(doc.ExternalID)
	if !ok {
		c.seen.Put(doc.ExternalID, slices.Clone(id))
		return nil
	}
	if !bytes.Equal(prev, id) {
		return fmt.Errorf("%w: external ID 0x%016x is shared by identities %q and %q (%s)",
			ErrExternalIDCollision, doc.ExternalID, prev, id, where)
	}
	return nil
}

func baseShadowed(stack *delta.DeltaStack, ord uint32, extID uint64) bool {
	return stack != nil && (stack.IsBaseShadowed(ord) || stack.IsBaseExternalIDShadowed(extID))
}

// collectLive materializes the live set of v in canonical ExternalID order.
func collectLive(v View, identity IdentityFunc) (*liveSet, error) {
	if err := v.validate(); err != nil {
		return nil, err
	}
	dim, quant, err := v.vectorConfig()
	if err != nil {
		return nil, err
	}
	ls := &liveSet{vectorDim: dim, quant: quant}
	ids := identityChecker{fn: identity}

	baseCount := v.Base.DocCount()
	var baseExt corpusio.U64Table[uint32]
	baseExt.Reserve(int(baseCount))
	var removedByOrdinal []uint64
	for ord := range baseCount {
		doc, err := v.Base.Doc(ord)
		if err != nil {
			return nil, err
		}
		if doc.Ordinal != ord {
			return nil, fmt.Errorf("%w: base document %d reports ordinal %d", ErrInvalidBase, ord, doc.Ordinal)
		}
		if prev, dup := baseExt.Put(doc.ExternalID, ord); dup {
			return nil, fmt.Errorf("%w: base documents %d and %d share external ID 0x%016x",
				ErrExternalIDCollision, prev, ord, doc.ExternalID)
		}
		if err := ids.check(&doc, "base"); err != nil {
			return nil, err
		}
		if baseShadowed(v.Stack, ord, doc.ExternalID) {
			if v.Stack.IsBaseShadowed(ord) {
				removedByOrdinal = append(removedByOrdinal, doc.ExternalID)
			}
			continue
		}
		ls.docs = append(ls.docs, doc)
		ls.fromBase = append(ls.fromBase, true)
	}

	ls.ordinalEnd = uint64(baseCount)
	var (
		hasFirstTag bool
		mixedTags   bool
		firstTag    string
	)
	for i := range v.stackLen() {
		seg, _ := v.Stack.Segment(i)
		tag := seg.SourceTag()
		if !hasFirstTag {
			hasFirstTag = true
			firstTag = tag
		} else if tag != firstTag {
			mixedTags = true
		}
		ls.lastDeltaSeq = seg.DeltaSeq()
		fwd, err := forwardTerms(seg)
		if err != nil {
			return nil, err
		}
		for localOrd := range seg.DocCount() {
			if ids.fn == nil && v.Stack.IsDeltaDocShadowed(i, localOrd) {
				if meta, ok := seg.Doc(localOrd); ok {
					ls.ordinalEnd = max(ls.ordinalEnd, uint64(meta.GlobalOrdinal)+1)
					continue
				}
			}
			doc, err := segmentDoc(seg, localOrd, fwd)
			if err != nil {
				return nil, err
			}
			if err := ids.check(&doc, fmt.Sprintf("delta segment %d", i)); err != nil {
				return nil, err
			}
			ls.ordinalEnd = max(ls.ordinalEnd, uint64(doc.Ordinal)+1)
			if v.Stack.IsDeltaDocShadowed(i, localOrd) {
				continue
			}
			if doc.Ordinal < baseCount {
				return nil, fmt.Errorf("%w: live delta document 0x%016x in segment %d has ordinal %d inside the base range [0, %d)",
					ErrOrdinalConflict, doc.ExternalID, i, doc.Ordinal, baseCount)
			}
			ls.docs = append(ls.docs, doc)
			ls.fromBase = append(ls.fromBase, false)
		}
	}
	if hasFirstTag && !mixedTags {
		ls.sourceTag = firstTag
	}

	// Canonical order: ascending ExternalID. Sort an index so fromBase follows.
	order := make([]int, len(ls.docs))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		switch ea, eb := ls.docs[a].ExternalID, ls.docs[b].ExternalID; {
		case ea < eb:
			return -1
		case ea > eb:
			return 1
		}
		return a - b
	})
	docs := make([]Doc, len(order))
	fromBase := make([]bool, len(order))
	var ordinals corpusio.U32Table[uint64]
	ordinals.Reserve(len(order))
	for i, src := range order {
		docs[i], fromBase[i] = ls.docs[src], ls.fromBase[src]
		if i > 0 && docs[i-1].ExternalID == docs[i].ExternalID {
			return nil, fmt.Errorf("%w: external ID 0x%016x is live twice", ErrExternalIDCollision, docs[i].ExternalID)
		}
		if other, dup := ordinals.Put(docs[i].Ordinal, docs[i].ExternalID); dup {
			return nil, fmt.Errorf("%w: ordinal %d is claimed by external IDs 0x%016x and 0x%016x",
				ErrOrdinalConflict, docs[i].Ordinal, other, docs[i].ExternalID)
		}
	}
	ls.docs, ls.fromBase = docs, fromBase

	// Removed IDs: still-tombstoned IDs plus base documents shadowed by ordinal,
	// minus anything that is live again under the same ExternalID.
	removed := removedByOrdinal
	if v.Stack != nil {
		v.Stack.ForEachTombstonedExternalID(func(extID uint64) bool {
			removed = append(removed, extID)
			return true
		})
	}
	slices.Sort(removed)
	removed = slices.Compact(removed)
	ls.removed = slices.DeleteFunc(removed, func(extID uint64) bool {
		_, live := slices.BinarySearchFunc(ls.docs, extID, func(d Doc, target uint64) int {
			switch {
			case d.ExternalID < target:
				return -1
			case d.ExternalID > target:
				return 1
			}
			return 0
		})
		return live
	})
	return ls, nil
}

// mergeGraveyard returns the ascending union of a previous graveyard and the
// IDs removed now, minus every ID that is live in docs.
func mergeGraveyard(previous, removed []uint64, docs []Doc) []uint64 {
	out := make([]uint64, 0, len(previous)+len(removed))
	out = append(out, previous...)
	out = append(out, removed...)
	slices.Sort(out)
	out = slices.Compact(out)
	return slices.DeleteFunc(out, func(extID uint64) bool {
		_, live := slices.BinarySearchFunc(docs, extID, func(d Doc, target uint64) int {
			switch {
			case d.ExternalID < target:
				return -1
			case d.ExternalID > target:
				return 1
			}
			return 0
		})
		return live
	})
}
