package lexstats

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

type reconcileTermStat struct {
	shadowedBaseDF uint64
	deltaLiveDF    uint32 // bounded by DeltaStack.TermDFDeltaBytes
	inDelta        bool
}

type deltaReconcileResult struct {
	deltaSeq             uint64
	shadowedBaseDocCount uint64
	liveDeltaDocCount    uint64
	liveDocCount         uint64
	liveTotalDocLen      uint64
	termTable            bytemap.Table[uint32]
	termStats            []reconcileTermStat
	touchedTerms         [][]byte // borrowed from termTable after its final insertion
}

// liveDF checks the same bounds for materialized and overlay statistics.
func (r *deltaReconcileResult) liveDF(term []byte, baseDF uint64) (uint64, error) {
	var st reconcileTermStat
	if idx, ok := r.termTable.Get(term); ok {
		st = r.termStats[idx]
	}
	return r.checkLiveDF(st, baseDF, string(term))
}

func (r *deltaReconcileResult) liveDFString(term string, baseDF uint64) (uint64, error) {
	var st reconcileTermStat
	if idx, ok := r.termTable.GetString(term); ok {
		st = r.termStats[idx]
	}
	return r.checkLiveDF(st, baseDF, term)
}

func (r *deltaReconcileResult) checkLiveDF(st reconcileTermStat, baseDF uint64, term string) (uint64, error) {
	if st.shadowedBaseDF > baseDF {
		return 0, fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds base df %d",
			ErrInvalidStats, ErrCorruptStats, st.shadowedBaseDF, term, baseDF)
	}
	df, carry := bits.Add64(baseDF-st.shadowedBaseDF, uint64(st.deltaLiveDF), 0)
	if carry != 0 {
		return 0, fmt.Errorf("%w: live df for term %q overflows uint64", ErrTooLarge, term)
	}
	if df > r.liveDocCount {
		return 0, fmt.Errorf("%w: %w: live df %d for term %q exceeds live_doc_count %d",
			ErrInvalidStats, ErrCorruptStats, df, term, r.liveDocCount)
	}
	return df, nil
}

// The returned entry is borrowed until the next insertion into stats.
func internReconcileTerm(tbl *bytemap.Table[uint32], stats *[]reconcileTermStat, term []byte) *reconcileTermStat {
	idx, inserted := tbl.GetOrPut(term, uint32(len(*stats)))
	if inserted {
		*stats = append(*stats, reconcileTermStat{})
	}
	return &(*stats)[idx]
}

// The returned entry is borrowed until the next insertion into stats.
func internReconcileTermString(tbl *bytemap.Table[uint32], stats *[]reconcileTermStat, term string) *reconcileTermStat {
	if idx, ok := tbl.GetString(term); ok {
		return &(*stats)[idx]
	}
	idx := uint32(len(*stats))
	*stats = append(*stats, reconcileTermStat{})
	tbl.PutString(term, idx)
	return &(*stats)[idx]
}

type segExtract struct {
	shadowBaseOrds []uint32
	extTombIDs     []uint64
	docExtIDs      []uint64
	sec5Count      uint32
}

func computeDeltaReconciliation(
	baseGen uint64,
	baseDocCount uint64,
	baseTotalDocLen uint64,
	baseHasVocab bool,
	docLens []uint32,
	docLenFn func(baseOrd uint32) (uint32, bool),
	resolveExtID func(extID uint64) (uint32, bool),
	baseDocTermsFn func(baseOrd uint32, fn func(term string) bool),
	stack *delta.DeltaStack,
) (deltaReconcileResult, error) {
	if baseDocCount == 0 && baseTotalDocLen != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: non-zero base_total_doc_len %d with zero base_doc_count",
			ErrInvalidStats, baseTotalDocLen)
	}
	if stack == nil {
		return deltaReconcileResult{
			liveDocCount:    baseDocCount,
			liveTotalDocLen: baseTotalDocLen,
		}, nil
	}
	if stack.Closed() {
		return deltaReconcileResult{}, ErrClosed
	}
	if stack.Len() == 0 {
		// An empty DeltaStack created without WithExpectedBaseGen has BaseGen == 0.
		if stack.BaseGen() != 0 && stack.BaseGen() != baseGen {
			return deltaReconcileResult{}, fmt.Errorf("%w: stack base_gen %d != base %d",
				ErrBaseGenMismatch, stack.BaseGen(), baseGen)
		}
		return deltaReconcileResult{
			liveDocCount:    baseDocCount,
			liveTotalDocLen: baseTotalDocLen,
		}, nil
	}
	if stack.BaseGen() != baseGen {
		return deltaReconcileResult{}, fmt.Errorf("%w: stack base_gen %d != base %d",
			ErrBaseGenMismatch, stack.BaseGen(), baseGen)
	}

	var (
		maxDeltaSeq        uint64
		liveDeltaN         uint64
		liveDeltaDL        uint64
		totalExtTombstones uint64
		extracts           []segExtract
		termTable          bytemap.Table[uint32]
		termStats          []reconcileTermStat
	)

	// Extract all delta segment facts inside stack.WithFaultGuard without
	// invoking any caller-supplied callbacks while the stack is pinned (avoids
	// deadlock if a callback touches stack lifecycle). Verify stack remains open
	// at closure exit so a concurrent Close cannot return truncated scans.
	err := stack.WithFaultGuard(func() error {
		nSegs := stack.Len()
		if nSegs == 0 {
			return nil
		}
		extracts = make([]segExtract, nSegs)

		if sv, ok := stack.Segment(nSegs - 1); ok {
			maxDeltaSeq = sv.DeltaSeq()
		} else {
			return ErrClosed
		}
		liveDeltaN = stack.LiveDeltaDocCount()
		liveDeltaDL = stack.LiveTotalTokens()

		for di := 0; di < nSegs; di++ {
			sv, ok := stack.Segment(di)
			if !ok {
				return ErrClosed
			}
			var ex segExtract
			ex.sec5Count = sv.ShadowedTermDFCount()
			if sbCount := sv.ShadowedBaseCount(); sbCount > 0 {
				ex.shadowBaseOrds = make([]uint32, 0, int(sbCount))
				sv.ForEachShadowedBaseOrdinal(func(baseOrd uint32) bool {
					ex.shadowBaseOrds = append(ex.shadowBaseOrds, baseOrd)
					return true
				})
			}
			if etCount := sv.TombstonedExternalIDCount(); etCount > 0 {
				totalExtTombstones += uint64(etCount)
				if resolveExtID != nil {
					ex.extTombIDs = make([]uint64, 0, int(etCount))
					sv.ForEachTombstonedExternalID(func(extID uint64) bool {
						ex.extTombIDs = append(ex.extTombIDs, extID)
						return true
					})
				}
			}
			if resolveExtID != nil {
				if docCount := sv.DocCount(); docCount > 0 {
					ex.docExtIDs = make([]uint64, 0, int(docCount))
					for lo := uint32(0); lo < docCount; lo++ {
						d, dok := sv.Doc(lo)
						if !dok {
							return ErrClosed
						}
						ex.docExtIDs = append(ex.docExtIDs, d.ExternalID)
					}
				}
			}
			sv.ForEachTerm(func(term []byte, df uint32) bool {
				st := internReconcileTerm(&termTable, &termStats, term)
				st.inDelta = true
				if nSegs == 1 && df > 0 {
					st.deltaLiveDF = df
				}
				return true
			})
			if baseDocTermsFn == nil && ex.sec5Count > 0 {
				sv.ForEachShadowedTermDF(func(term []byte, df uint32) bool {
					if df > 0 {
						st := internReconcileTerm(&termTable, &termStats, term)

						st.shadowedBaseDF += uint64(df)
					}
					return true
				})
			}
			extracts[di] = ex
		}

		// For multi-segment stacks, query TermDFDeltaBytes for exact live delta
		// DF (subtracting shadowed earlier-delta docs). Single-segment stacks
		// already captured exact deltaLiveDF and shadowedBaseDF above.
		if nSegs > 1 {
			termTable.Iterate(func(term []byte, idx uint32) bool {
				st := &termStats[idx]
				if st.inDelta {
					if added, _ := stack.TermDFDeltaBytes(term); added > 0 {
						st.deltaLiveDF = added
					}
				}
				return true
			})
		}

		if stack.Closed() {
			return ErrClosed
		}
		return nil
	})
	if err != nil {
		return deltaReconcileResult{}, mapDeltaErr(err)
	}

	// B3: Fail closed when the stack carries ExternalID tombstones against a
	// non-empty base corpus and no ResolveExternalID hook was supplied.
	if baseDocCount > 0 && resolveExtID == nil && totalExtTombstones > 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: delta stack has %d external ID tombstone(s) against non-empty base corpus without ResolveExternalID",
			ErrInvalidStats, totalExtTombstones)
	}

	// Build exact deduplicated sorted slice of shadowed base ordinals and
	// per-segment base-shadowing flags outside stack.WithFaultGuard.
	var sortedShadowOrds []uint32
	segShadowsBase := make([]bool, len(extracts))
	segHasSec5 := make([]bool, len(extracts))
	shadowingSegCount := 0

	for di, ex := range extracts {
		checkExplicit := baseDocTermsFn == nil && baseHasVocab && resolveExtID != nil && (len(ex.extTombIDs) > 0 || len(ex.docExtIDs) > 0)
		if len(ex.shadowBaseOrds) > 0 {
			sortedShadowOrds = append(sortedShadowOrds, ex.shadowBaseOrds...)
			segShadowsBase[di] = true
		}
		if resolveExtID != nil {
			for _, extID := range ex.extTombIDs {
				if ord, ok := resolveExtID(extID); ok {
					if checkExplicit {
						if _, listed := slices.BinarySearch(ex.shadowBaseOrds, ord); !listed {
							return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] external ID tombstone %d resolves to base ordinal %d absent from ShadowBaseOrdinal without BaseDocTermsFn; supply BaseDocTermsFn or list ordinal in ShadowBaseOrdinal",
								ErrInvalidStats, di, extID, ord)
						}
					}
					sortedShadowOrds = append(sortedShadowOrds, ord)
					segShadowsBase[di] = true
				}
			}
			for _, extID := range ex.docExtIDs {
				if ord, ok := resolveExtID(extID); ok {
					if checkExplicit {
						if _, listed := slices.BinarySearch(ex.shadowBaseOrds, ord); !listed {
							return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] doc external ID %d resolves to base ordinal %d absent from ShadowBaseOrdinal without BaseDocTermsFn; supply BaseDocTermsFn or list ordinal in ShadowBaseOrdinal",
								ErrInvalidStats, di, extID, ord)
						}
					}
					sortedShadowOrds = append(sortedShadowOrds, ord)
					segShadowsBase[di] = true
				}
			}
		}
		segHasSec5[di] = ex.sec5Count > 0
		if segShadowsBase[di] || segHasSec5[di] {
			shadowingSegCount++
		}
	}

	slices.Sort(sortedShadowOrds)
	sortedShadowOrds = slices.Compact(sortedShadowOrds)

	// B1 & B2: When BaseDocTermsFn is nil, Section 5 is only provably exact and
	// overlap-free when at most one delta segment shadows base documents AND
	// every shadowing segment populated Section 5 (when base has vocabulary).
	if baseDocTermsFn == nil {
		if shadowingSegCount >= 2 {
			return deltaReconcileResult{}, fmt.Errorf("%w: %d delta segments shadow base documents without BaseDocTermsFn (cross-segment Section 5 counts may overlap); supply BaseDocTermsFn",
				ErrInvalidStats, shadowingSegCount)
		}
		for di := range extracts {
			if baseHasVocab && segShadowsBase[di] && !segHasSec5[di] {
				return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] shadows base documents without Section 5 shadowed term-DF adjustments; supply BaseDocTermsFn or populate Section 5",
					ErrInvalidStats, di)
			}
			if segHasSec5[di] && !segShadowsBase[di] {
				return deltaReconcileResult{}, fmt.Errorf("%w: %w: delta segment[%d] has Section 5 shadowed term-DF adjustments without shadowing any base document",
					ErrInvalidStats, ErrCorruptStats, di)
			}
		}
	}

	shadowedBaseCount := uint64(len(sortedShadowOrds))
	if shadowedBaseCount > baseDocCount {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base doc count %d exceeds base_doc_count %d",
			ErrInvalidStats, ErrCorruptStats, shadowedBaseCount, baseDocCount)
	}

	// Compute exact shadowed base document lengths and (when BaseDocTermsFn is
	// provided) exact shadowed base term DFs over the deduplicated shadowed set.
	var shadowedBaseDocLen uint64
	if shadowedBaseCount > 0 {
		var docTermSeen bytemap.Set

		for _, ord := range sortedShadowOrds {
			dl, ok, lookupErr := lookupBaseDocLen(ord, baseDocCount, baseTotalDocLen, docLens, docLenFn)
			if lookupErr != nil {
				return deltaReconcileResult{}, lookupErr
			}
			if !ok {
				return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base ordinal %d out of range or missing from base document length table (base_doc_count=%d)",
					ErrInvalidStats, ErrCorruptStats, ord, baseDocCount)
			}
			nextLen, carry := bits.Add64(shadowedBaseDocLen, uint64(dl), 0)
			if carry != 0 {
				return deltaReconcileResult{}, fmt.Errorf("%w: shadowed base doc length overflows uint64", ErrTooLarge)
			}
			shadowedBaseDocLen = nextLen

			if baseDocTermsFn != nil {
				docTermSeen.Reset()
				var termErr error
				baseDocTermsFn(ord, func(term string) bool {
					if term == "" || !utf8.ValidString(term) {
						termErr = fmt.Errorf("%w: base doc %d yielded empty or invalid UTF-8 term", ErrInvalidStats, ord)
						return false
					}
					if docTermSeen.AddString(term) {
						internReconcileTermString(&termTable, &termStats, term).shadowedBaseDF++
					}
					return true
				})
				if termErr != nil {
					return deltaReconcileResult{}, termErr
				}
			}
		}
	}

	if shadowedBaseDocLen > baseTotalDocLen {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base total doc len %d exceeds base_total_doc_len %d",
			ErrInvalidStats, ErrCorruptStats, shadowedBaseDocLen, baseTotalDocLen)
	}

	var dfErr error
	touched := make([][]byte, 0, len(termStats))
	termTable.Iterate(func(term []byte, idx uint32) bool {
		st := termStats[idx]
		if st.shadowedBaseDF > shadowedBaseCount {
			dfErr = fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds shadowed base doc count %d",
				ErrInvalidStats, ErrCorruptStats, st.shadowedBaseDF, term, shadowedBaseCount)
			return false
		}
		if st.shadowedBaseDF > 0 || st.deltaLiveDF > 0 {
			touched = append(touched, term)
		}
		return true
	})
	if dfErr != nil {
		return deltaReconcileResult{}, dfErr
	}

	survivingBaseDocs := baseDocCount - shadowedBaseCount
	liveDocCount, carry := bits.Add64(survivingBaseDocs, liveDeltaN, 0)
	if carry != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: live document count overflows uint64", ErrTooLarge)
	}

	survivingBaseTokens := baseTotalDocLen - shadowedBaseDocLen
	liveTotalDocLen, carry := bits.Add64(survivingBaseTokens, liveDeltaDL, 0)
	if carry != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: live total document length overflows uint64", ErrTooLarge)
	}
	if liveDocCount == 0 && liveTotalDocLen != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: non-zero live_total_doc_len %d with zero live_doc_count",
			ErrInvalidStats, ErrCorruptStats, liveTotalDocLen)
	}

	return deltaReconcileResult{
		deltaSeq:             maxDeltaSeq,
		shadowedBaseDocCount: shadowedBaseCount,
		liveDeltaDocCount:    liveDeltaN,
		liveDocCount:         liveDocCount,
		liveTotalDocLen:      liveTotalDocLen,
		termTable:            termTable,
		termStats:            termStats,
		touchedTerms:         touched,
	}, nil
}

func lookupBaseDocLen(
	ord uint32,
	baseDocCount uint64,
	baseTotalDocLen uint64,
	docLens []uint32,
	docLenFn func(baseOrd uint32) (uint32, bool),
) (uint32, bool, error) {
	if uint64(ord) >= baseDocCount {
		return 0, false, nil
	}
	if docLenFn != nil {
		dl, ok := docLenFn(ord)
		return dl, ok, nil
	}
	if len(docLens) > 0 {
		if uint64(ord) >= uint64(len(docLens)) {
			return 0, false, nil
		}
		return docLens[ord], true, nil
	}
	if baseTotalDocLen == 0 {
		return 0, true, nil
	}
	return 0, false, fmt.Errorf("%w: shadowed base ordinal %d requires DocLens or DocLenFn when base_total_doc_len > 0",
		ErrInvalidStats, ord)
}

func mapDeltaErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFault) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrCorruptStats) || errors.Is(err, ErrInvalidStats) {
		return err
	}
	switch {
	case errors.Is(err, delta.ErrFault):
		return fmt.Errorf("%w: %w", ErrFault, err)
	case errors.Is(err, delta.ErrClosed):
		return fmt.Errorf("%w: %w", ErrClosed, err)
	case errors.Is(err, delta.ErrCorruptDelta):
		return fmt.Errorf("%w: %w", ErrCorruptStats, err)
	case errors.Is(err, delta.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	default:
		return err
	}
}
