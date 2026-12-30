package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

const (
	// CompactPrimarySummaryMaxKeyBytes bounds one canonical scalar extremum.
	// Longer values simply make that stripe/path unprunable; row correctness is
	// unchanged and metadata can never scale with an adversarial string.
	CompactPrimarySummaryMaxKeyBytes = compactprimary.SummaryMaxKeyBytes
	// CompactPrimarySummaryMaxBytes is the complete trailing metadata ceiling
	// per stripe, including entry headers.
	CompactPrimarySummaryMaxBytes       = compactprimary.SummaryMaxBytes
	compactPrimarySummaryHeader         = compactprimary.SummaryHeaderBytes
	compactPrimarySummaryValid          = compactprimary.SummaryValidFlag
	compactPrimarySummaryMaxSourceBytes = compactprimary.SummaryMaxSourceBytes
	compactPrimarySummaryProbeBytes     = compactprimary.SummaryProbeBytes
)

var compactPrimarySummaryTermCodec = compactprimary.SummaryTermCodec{
	Append: appendCompactPrimarySummaryTerm,
	Valid:  ValidIndexTermKey,
}

func (b *UnifiedPrimaryLeafBuilder) summaryState() compactprimary.SummaryState {
	return compactprimary.SummaryState{
		Min:   b.compactSummaryMin,
		Max:   b.compactSummaryMax,
		Valid: b.compactSummaryValid,
		Probe: b.compactSummaryProbe,
	}
}

func (b *UnifiedPrimaryLeafBuilder) resetCompactPrimarySummaries() {
	for i := range b.compactSummaryPointers {
		b.compactSummaryMin[i] = b.compactSummaryMin[i][:0]
		b.compactSummaryMax[i] = b.compactSummaryMax[i][:0]
		b.compactSummaryValid[i] = true
	}
}

func (b *UnifiedPrimaryLeafBuilder) invalidateCompactPrimarySummaries() {
	clear(b.compactSummaryValid)
}

func (b *UnifiedPrimaryLeafBuilder) updateSummaryTerm(i int, pointer vibejson.CompiledPointer, raw []byte) error {
	st := b.summaryState()
	err := st.UpdateTerm(i, pointer, raw, compactPrimarySummaryTermCodec)
	b.compactSummaryProbe = st.Probe
	return err
}

func (b *UnifiedPrimaryLeafBuilder) addCompactPrimarySummaryRow(raw []byte) error {
	st := b.summaryState()
	err := st.AddRow(b.compactSummaryPointers, raw, compactPrimarySummaryTermCodec)
	b.compactSummaryProbe = st.Probe
	return err
}

func appendCompactPrimarySummaryTerm(dst []byte, raw vibejson.RawValue) ([]byte, bool) {
	if len(raw.Bytes()) > compactPrimarySummaryMaxSourceBytes {
		return dst, false
	}
	kind := IndexTermInvalid
	switch raw.Kind() {
	case document.Null:
		kind = IndexTermNull
	case document.Bool:
		kind = IndexTermBool
	case document.Number:
		kind = IndexTermNumber
	case document.String:
		kind = IndexTermString
	default:
		return dst, false
	}
	var component [1]IndexTermComponent
	component[0] = IndexTermComponent{
		Kind: kind, Direction: IndexTermAscending, JSON: raw.Bytes(),
	}
	return AppendIndexTermKey(dst, component[:])
}

func writeCompactPrimarySummaryEntry(entry, minTerm, maxTerm []byte, valid bool) {
	compactprimary.WriteSummaryEntry(entry, minTerm, maxTerm, valid)
}

func appendPreparedCompactPrimarySummaries(
	dst []byte,
	b *UnifiedPrimaryLeafBuilder,
	rowCount int,
) ([]byte, error) {
	st := b.summaryState()
	return compactprimary.AppendPreparedSummaries(dst, &st, len(b.compactSummaryPointers), rowCount), nil
}

func validateCompactPrimarySummaries(raw []byte, count int) error {
	err := compactprimary.ValidateSummaries(raw, count, ValidIndexTermKey)
	if errors.Is(err, compactprimary.ErrCorrupt) {
		return fmt.Errorf("%w: %v", ErrCommonPrimaryLeafCorrupt, err)
	}
	return err
}

func compactPrimarySummaryAt(raw []byte, index int) (minTerm, maxTerm []byte, valid bool) {
	return compactprimary.SummaryAt(raw, index)
}

func compactPrimarySummaryEntryAt(
	raw []byte,
	index int,
) (offset, entryBytes int, minTerm, maxTerm []byte, valid bool) {
	return compactprimary.SummaryEntryAt(raw, index)
}

// prepareCompactPrimarySummaryWiden derives a conservative after-replacement
// image without rescanning untouched rows. Old extrema are retained and new
// values may only widen them. Invalid new values disable that one entry. false
// asks the caller for a full rebuild when a wider spelling cannot fit the
// existing variable-size entry.
func (v *CompactPrimaryStripeView) prepareCompactPrimarySummaryWiden(
	b *UnifiedPrimaryLeafBuilder,
	replacements []CommonPrimaryUnifiedReplacement,
) (bool, error) {
	if v.summaryCount == 0 {
		return true, nil
	}
	if b == nil || len(b.compactSummaryPointers) != v.summaryCount {
		return false, nil
	}
	st := b.summaryState()
	defer func() { b.compactSummaryProbe = st.Probe }()
	for summary := 0; summary < v.summaryCount; summary++ {
		_, entryBytes, minimum, maximum, valid := compactprimary.SummaryEntryAt(
			v.summaryRaw, summary,
		)
		st.Valid[summary] = valid
		st.Min[summary] = st.Min[summary][:0]
		st.Max[summary] = st.Max[summary][:0]
		if !valid {
			continue
		}
		st.Min[summary] = append(st.Min[summary], minimum...)
		st.Max[summary] = append(st.Max[summary], maximum...)
		pointer := b.compactSummaryPointers[summary]
		for i := range replacements {
			if err := st.UpdateTerm(summary, pointer, replacements[i].Value, compactPrimarySummaryTermCodec); err != nil {
				return false, err
			}
			if !st.Valid[summary] {
				break
			}
		}
		if st.Valid[summary] &&
			len(st.Min[summary])+len(st.Max[summary]) >
				entryBytes-compactPrimarySummaryHeader {
			return false, nil
		}
	}
	return true, nil
}

func (v *CompactPrimaryStripeView) rewriteCompactPrimarySummaries(
	raw []byte,
	b *UnifiedPrimaryLeafBuilder,
) bool {
	if len(raw) != len(v.summaryRaw) || b == nil ||
		len(b.compactSummaryPointers) != v.summaryCount {
		return false
	}
	st := b.summaryState()
	return compactprimary.RewriteSummaries(raw, v.summaryCount, &st)
}
