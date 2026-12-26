package compact

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/lexstats"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

// DeltaOptions configures CompactDeltas.
type DeltaOptions struct {
	// SourceTag is stored in the merged segment header. Empty uses the stack's
	// common source tag; a stack that mixes source tags requires it.
	SourceTag string
	// Identity optionally enables fail-closed ExternalID collision detection.
	Identity IdentityFunc
}

// DeltaResult is the output of CompactDeltas.
type DeltaResult struct {
	// BaseGen is the unchanged base generation the merged segment targets.
	BaseGen uint64
	// FirstDeltaSeq and DeltaSeq are the lowest and highest merged sequence
	// numbers. The merged segment carries DeltaSeq, so later segments still
	// stack on top of it.
	FirstDeltaSeq uint64
	DeltaSeq      uint64
	// MergedSegments is the number of segments merged.
	MergedSegments int
	// DroppedDocs counts superseded or tombstoned delta documents left out.
	DroppedDocs uint64

	// Segment is the merged VDELTA01 segment: live delta documents in ascending
	// ExternalID order with their original global ordinals.
	Segment []byte
	Summary delta.DeltaSummary

	// Stats is the VLXS0001 image of the base plus the merged segment.
	Stats        []byte
	StatsSummary lexstats.Summary

	// PlanDigest identifies the compaction (inputs, options, code version).
	PlanDigest string
}

// CompactDeltas merges every segment of v.Stack into one VDELTA01 segment on
// the same base generation.
//
// The merged segment keeps exactly the stack's observable content: the live
// delta documents (latest segment wins per ExternalID) with unchanged global
// ordinals and the ExternalID tombstones still in force. Its shadowed base
// ordinals are the complete set of base documents the stack shadows through
// any handle: the ordinals the segments listed, plus the ordinal of every base
// document that is tombstoned or replaced by ExternalID. Its shadowed term
// document frequencies are recomputed from the base over exactly that set, so
// they are exact, and lexical reconciliation can rely on them without
// enumerating base terms. As for any stacked segment, a later segment must not
// list one of those base ordinals again.
//
// CompactDeltas reads only its inputs and returns in-memory images.
func CompactDeltas(v View, opts DeltaOptions) (*DeltaResult, error) {
	if err := v.validate(); err != nil {
		return nil, err
	}
	n := v.stackLen()
	if n == 0 {
		return nil, ErrNothingToCompact
	}
	dim, quant, err := v.vectorConfig()
	if err != nil {
		return nil, err
	}
	baseCount := v.Base.DocCount()
	ids := identityChecker{fn: opts.Identity, seen: make(map[uint64][]byte)}

	var (
		live     []Doc
		dropped  uint64
		firstSeq uint64
		lastSeq  uint64
		firstTag string
		tagCount int
		seenTags bytemap.Set
	)
	for i := range n {
		seg, _ := v.Stack.Segment(i)
		tag := seg.SourceTag()
		if tagCount == 0 {
			firstTag = tag
			tagCount = 1
			seenTags.AddString(tag)
		} else if seenTags.AddString(tag) {
			tagCount++
		}
		if i == 0 {
			firstSeq = seg.DeltaSeq()
		}
		lastSeq = seg.DeltaSeq()
		fwd, err := forwardTerms(seg)
		if err != nil {
			return nil, err
		}
		for localOrd := range seg.DocCount() {
			if ids.fn == nil && v.Stack.IsDeltaDocShadowed(i, localOrd) {
				dropped++
				continue
			}
			doc, err := segmentDoc(seg, localOrd, fwd)
			if err != nil {
				return nil, err
			}
			if ids.fn != nil {
				// The base document this ID supersedes must share its identity.
				if _, checked := ids.seen[doc.ExternalID]; !checked {
					if ord, ok := v.Base.LookupExternalID(doc.ExternalID); ok {
						baseDoc, err := v.Base.Doc(ord)
						if err != nil {
							return nil, err
						}
						if err := ids.check(&baseDoc, "base"); err != nil {
							return nil, err
						}
					}
				}
				if err := ids.check(&doc, fmt.Sprintf("delta segment %d", i)); err != nil {
					return nil, err
				}
			}
			if v.Stack.IsDeltaDocShadowed(i, localOrd) {
				dropped++
				continue
			}
			if doc.Ordinal < baseCount {
				return nil, fmt.Errorf("%w: live delta document 0x%016x in segment %d has ordinal %d inside the base range [0, %d)",
					ErrOrdinalConflict, doc.ExternalID, i, doc.Ordinal, baseCount)
			}
			live = append(live, doc)
		}
	}
	sourceTag := opts.SourceTag
	if sourceTag == "" {
		if tagCount != 1 {
			return nil, fmt.Errorf("%w: the stack mixes %d source tags; DeltaOptions.SourceTag is required",
				ErrInvalidOptions, tagCount)
		}
		sourceTag = firstTag
	}
	slices.SortFunc(live, func(a, b Doc) int {
		switch {
		case a.ExternalID < b.ExternalID:
			return -1
		case a.ExternalID > b.ExternalID:
			return 1
		}
		return 0
	})

	b, err := delta.NewBuilder(v.Base.Gen(), lastSeq, delta.BuilderConfig{
		SourceTag:        sourceTag,
		VectorDim:        dim,
		QuantKind:        quant,
		ExplicitOrdinals: true,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}

	// shadowed collects every base ordinal the stack shadows, through any handle.
	shadowed := make(map[uint32]struct{})
	v.Stack.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		shadowed[ord] = struct{}{}
		return true
	})
	var buildErr error
	v.Stack.ForEachTombstonedExternalID(func(extID uint64) bool {
		if ord, ok := v.Base.LookupExternalID(extID); ok {
			shadowed[ord] = struct{}{}
		}
		buildErr = b.TombstoneExternalID(extID)
		return buildErr == nil
	})
	if buildErr != nil {
		return nil, buildErr
	}
	for i := range live {
		if ord, ok := v.Base.LookupExternalID(live[i].ExternalID); ok {
			shadowed[ord] = struct{}{}
		}
		if err := b.AddDoc(docInput(&live[i], live[i].Ordinal)); err != nil {
			return nil, fmt.Errorf("compact: add external ID 0x%016x to the merged segment: %w", live[i].ExternalID, err)
		}
	}
	if err := recordShadows(b, v.Base, shadowed); err != nil {
		return nil, err
	}
	segment, summary, err := b.BuildBytes()
	if err != nil {
		return nil, err
	}

	statsBuilder, err := reconciledStats(v)
	if err != nil {
		return nil, err
	}
	stats, statsSummary, err := statsBuilder.BuildBytes()
	if err != nil {
		return nil, err
	}
	return &DeltaResult{
		BaseGen:        v.Base.Gen(),
		FirstDeltaSeq:  firstSeq,
		DeltaSeq:       lastSeq,
		MergedSegments: n,
		DroppedDocs:    dropped,
		Segment:        segment,
		Summary:        summary,
		Stats:          stats,
		StatsSummary:   statsSummary,
		PlanDigest:     planDigest("deltas", v, []byte(sourceTag)),
	}, nil
}

// recordShadows lists every shadowed base ordinal in the segment and records,
// for every term, how many of those base documents contain it.
func recordShadows(b *delta.Builder, base BaseReader, shadowed map[uint32]struct{}) error {
	ords := make([]uint32, 0, len(shadowed))
	for ord := range shadowed {
		ords = append(ords, ord)
	}
	slices.Sort(ords)
	var df bytemap.Table[uint32]
	for _, ord := range ords {
		if err := b.ShadowBaseOrdinal(ord); err != nil {
			return err
		}
		doc, err := base.Doc(ord)
		if err != nil {
			return err
		}
		for _, tf := range doc.Terms {
			if p, ok := df.GetPtrString(tf.Term); ok {
				*p++
			} else {
				df.PutString(tf.Term, 1)
			}
		}
	}
	if nDF := df.Len(); nDF > 0 {
		type termDF struct {
			term string
			df   uint32
		}
		items := make([]termDF, 0, nDF)
		df.Iterate(func(term []byte, count uint32) bool {
			items = append(items, termDF{term: string(term), df: count})
			return true
		})
		slices.SortFunc(items, func(a, b termDF) int {
			if a.term < b.term {
				return -1
			}
			if a.term > b.term {
				return 1
			}
			return 0
		})
		for _, it := range items {
			if err := b.RecordShadowedTermDF(it.term, it.df); err != nil {
				return err
			}
		}
	}
	return nil
}
