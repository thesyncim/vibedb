package compact

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

type rebaseConfig struct {
	targetBase  BaseReader
	targetStack *delta.DeltaStack
}

// RebaseOption configures RebaseDelta.
type RebaseOption func(*rebaseConfig)

// WithTargetBase supplies the base on the remap's target side. RebaseDelta
// then lists, as shadowed base ordinals, every target base document the
// segment tombstones or replaces by ExternalID, and recomputes the shadowed
// term document frequencies over the complete shadowed set. Without a target
// base the rebased segment carries no shadowed term document frequencies, and
// lexical reconciliation must enumerate base terms itself.
func WithTargetBase(base BaseReader) RebaseOption {
	return func(c *rebaseConfig) { c.targetBase = base }
}

// WithTargetStack supplies the delta stack already applied on the target side
// (earlier rebased segments, or the source generation's own stack when moving
// back across a compaction). Base documents it already shadows are neither
// listed nor counted again in the rebased segment.
func WithTargetStack(stack *delta.DeltaStack) RebaseOption {
	return func(c *rebaseConfig) { c.targetStack = stack }
}

// RebaseDelta rewrites seg, a delta segment built on generation
// remap.FromGeneration(), into an equivalent segment on generation
// remap.ToGeneration().
//
// A segment that arrived while a compaction was running was built against the
// pre-compaction base; rebasing it with the compaction's remap lets it stack
// on the compacted base. Rebasing with remap.Inverse() moves a segment built
// on the compacted base back onto the source generation.
//
//   - A shadowed base ordinal is translated through the remap. When its target
//     is not a base document on the target side (inverse direction, document
//     living in a delta segment), it becomes an ExternalID tombstone.
//   - ExternalID tombstones are kept: they address documents by identity, on
//     whichever side those documents now live.
//   - The segment's own documents keep their order and spacing above every
//     mapped ordinal of the target side.
//   - Payloads, postings, and stored vector bytes are unchanged.
//
// RebaseDelta fails with ErrRebaseConflict when seg shadows an ordinal that
// was not live at compaction time or carries an ordinal inside the mapped
// range: such a segment was not built on the remap's source side.
func RebaseDelta(seg *delta.Segment, remap *OrdinalRemap, opts ...RebaseOption) ([]byte, delta.DeltaSummary, error) {
	var cfg rebaseConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if seg == nil || seg.Closed() || remap == nil {
		return nil, delta.DeltaSummary{}, fmt.Errorf("%w: nil or closed segment, or nil remap", ErrInvalidOptions)
	}
	if seg.BaseGen() != remap.FromGeneration() {
		return nil, delta.DeltaSummary{}, fmt.Errorf("%w: segment targets generation %d, remap starts at generation %d",
			ErrRebaseConflict, seg.BaseGen(), remap.FromGeneration())
	}
	target := remap.ToGeneration()
	if cfg.targetBase != nil && cfg.targetBase.Gen() != target {
		return nil, delta.DeltaSummary{}, fmt.Errorf("%w: target base is generation %d, remap ends at generation %d",
			ErrInvalidOptions, cfg.targetBase.Gen(), target)
	}
	if cfg.targetStack != nil && cfg.targetStack.Len() > 0 && cfg.targetStack.BaseGen() != target {
		return nil, delta.DeltaSummary{}, fmt.Errorf("%w: target stack is on generation %d, remap ends at generation %d",
			ErrInvalidOptions, cfg.targetStack.BaseGen(), target)
	}

	hdr := seg.Header()
	b, err := delta.NewBuilder(target, seg.DeltaSeq(), delta.BuilderConfig{
		SourceTag:        seg.SourceTag(),
		VectorDim:        hdr.VectorDim,
		QuantKind:        hdr.QuantKind,
		ExplicitOrdinals: true,
	})
	if err != nil {
		return nil, delta.DeltaSummary{}, err
	}

	// listed holds the target base ordinals translated from the segment's own
	// ordinal shadows; shadowed adds the base documents it shadows by
	// ExternalID.
	var listed corpusio.U32Set
	var shadowed corpusio.U32Set
	noteExternalID := func(extID uint64) {
		if cfg.targetBase == nil {
			return
		}
		if ord, ok := cfg.targetBase.LookupExternalID(extID); ok {
			shadowed.Add(ord)
		}
	}

	var stepErr error
	seg.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		mapped, extID, inBase, ok := remap.Map(ord)
		switch {
		case !ok:
			stepErr = fmt.Errorf("%w: shadowed ordinal %d was not live at compaction time", ErrRebaseConflict, ord)
		case inBase:
			listed.Add(mapped)
			shadowed.Add(mapped)
		default:
			// The document lives in a delta segment on the target side, where
			// only its ExternalID can address it. A replacement in this same
			// segment already supersedes it by ExternalID.
			if _, replaced := seg.LookupExternalID(extID); !replaced {
				stepErr = b.TombstoneExternalID(extID)
			}
		}
		return stepErr == nil
	})
	if stepErr != nil {
		return nil, delta.DeltaSummary{}, stepErr
	}
	seg.ForEachTombstonedExternalID(func(extID uint64) bool {
		noteExternalID(extID)
		stepErr = b.TombstoneExternalID(extID)
		return stepErr == nil
	})
	if stepErr != nil {
		return nil, delta.DeltaSummary{}, stepErr
	}

	fwd, err := forwardTerms(seg)
	if err != nil {
		return nil, delta.DeltaSummary{}, err
	}
	for localOrd := range seg.DocCount() {
		doc, err := segmentDoc(seg, localOrd, fwd)
		if err != nil {
			return nil, delta.DeltaSummary{}, err
		}
		shifted, ok := remap.Shift(doc.Ordinal)
		if !ok {
			return nil, delta.DeltaSummary{}, fmt.Errorf("%w: document 0x%016x has ordinal %d inside the mapped range",
				ErrRebaseConflict, doc.ExternalID, doc.Ordinal)
		}
		noteExternalID(doc.ExternalID)
		if err := b.AddDoc(docInput(&doc, shifted)); err != nil {
			return nil, delta.DeltaSummary{}, fmt.Errorf("compact: rebase external ID 0x%016x: %w", doc.ExternalID, err)
		}
	}

	if cfg.targetBase == nil {
		// Without the target base only the translated ordinals are known.
		ords := listed.AppendTo(make([]uint32, 0, listed.Len()))
		slices.Sort(ords)
		for _, ord := range ords {
			if err := b.ShadowBaseOrdinal(ord); err != nil {
				return nil, delta.DeltaSummary{}, err
			}
		}
		return b.BuildBytes()
	}
	if cfg.targetStack != nil {
		var toDelete []uint32
		var metaErr error
		shadowed.Range(func(ord uint32) bool {
			if listed.Has(ord) {
				return true
			}
			extID, _, err := cfg.targetBase.DocMeta(ord)
			if err != nil {
				metaErr = err
				return false
			}
			if baseShadowed(cfg.targetStack, ord, extID) {
				toDelete = append(toDelete, ord)
			}
			return true
		})
		if metaErr != nil {
			return nil, delta.DeltaSummary{}, metaErr
		}
		for _, ord := range toDelete {
			shadowed.Delete(ord)
		}
	}
	if err := recordShadows(b, cfg.targetBase, &shadowed); err != nil {
		return nil, delta.DeltaSummary{}, err
	}
	return b.BuildBytes()
}
