package storeio

import (
	"fmt"
	"math"

	vibejson "github.com/thesyncim/vibejson"
)

// PrimaryValueLeafWindowPlanner is the mixed inline/overflow counterpart of
// PrimaryGraphLeafWindowPlanner. It retains one canonical builder and emits
// stable-slot leaves directly into a staged generation.
type PrimaryValueLeafWindowPlanner struct {
	builder *UnifiedPrimaryLeafBuilder
}

func NewPrimaryValueLeafWindowPlanner(
	summaries []vibejson.CompiledPointer,
) (*PrimaryValueLeafWindowPlanner, error) {
	return NewPrimaryValueLeafWindowPlannerOptions(summaries, false)
}

// PlannerOver plans with a builder that the caller owns and keeps.
func PlannerOver(builder *UnifiedPrimaryLeafBuilder) PrimaryValueLeafWindowPlanner {
	return PrimaryValueLeafWindowPlanner{builder: builder}
}

// NewPrimaryValueLeafWindowPlannerOptions configures JSON summaries and the
// table's immutable opaque-value policy on the one reusable builder.
func NewPrimaryValueLeafWindowPlannerOptions(
	summaries []vibejson.CompiledPointer, opaque bool,
) (*PrimaryValueLeafWindowPlanner, error) {
	builder := NewUnifiedPrimaryLeafBuilder()
	if err := builder.SetOpaqueValues(opaque); err != nil {
		return nil, err
	}
	if err := builder.SetCompactPrimarySummaries(summaries); err != nil {
		return nil, err
	}
	return &PrimaryValueLeafWindowPlanner{builder: builder}, nil
}

func (p *PrimaryValueLeafWindowPlanner) Plan(
	records []CommonPrimaryLeafRecord,
	maxExtent int,
) (count, extent int, payload []byte, err error) {
	return p.plan(records, maxExtent, CommonPrimaryLeafWideSlots, false)
}

// PlanUnplaced plans the largest compact-stripe prefix without 256-slot
// placement or dependence on input Slot fields. It is used by scan-oriented
// leaves, whose compact stripe grammar supports wider windows while indexed
// and tin-maintained leaves retain the stable 256-slot shape through Plan.
// For prefixes within the slot geometry it reserves a worst-case slot-map byte
// per row, so its extent remains a safe bound when runtime mutation placement
// later emits an explicit map.
func (p *PrimaryValueLeafWindowPlanner) PlanUnplaced(
	records []CommonPrimaryLeafRecord,
	maxExtent int,
) (count, extent int, payload []byte, err error) {
	return p.plan(records, maxExtent, CompactPrimaryStripeMaxRows, true)
}

func (p *PrimaryValueLeafWindowPlanner) plan(
	records []CommonPrimaryLeafRecord,
	maxExtent, maxRows int,
	unplaced bool,
) (count, extent int, payload []byte, err error) {
	if p == nil || p.builder == nil || len(records) == 0 ||
		len(records) > maxRows ||
		maxExtent < int(physicalPageQuantum) ||
		maxExtent > CommonPrimaryLeafMaxExtentBytes {
		return 0, 0, nil, fmt.Errorf("%w: incremental primary values", ErrInvalidWrite)
	}
	if unplaced {
		err = prepareCompactPrimaryStripeUnplaced(records, p.builder)
	} else {
		err = prepareCompactPrimaryStripe(records, p.builder)
	}
	if err != nil {
		return
	}
	measure := func(n int) (need int, built []byte, err error) {
		built, err = buildPreparedCompactPrimaryStripePayload(records[:n], p.builder)
		if err == ErrCommonPrimaryLeafFull {
			return leafSizeUnknown, nil, nil // a stream passed its own limit
		}
		if err != nil {
			return 0, nil, err
		}
		need = PageHeaderSize + len(built) + PageTrailerSize
		if unplaced && n <= CommonPrimaryLeafWideSlots {
			need += n
		}
		return need, built, nil
	}
	quantum := int(physicalPageQuantum)
	limit := maxExtent &^ (quantum - 1)
	need, payload, err := measure(len(records))
	if err != nil {
		return 0, 0, nil, err
	}
	if need <= limit {
		return len(records), (need + quantum - 1) &^ (quantum - 1), payload, nil
	}
	search := leafPrefixSearch{high: len(records), highSize: need, limit: limit, slack: limit / 128}
	for {
		n, ok := search.next()
		if !ok {
			break
		}
		if need, payload, err = measure(n); err != nil {
			return 0, 0, nil, err
		}
		search.add(n, need)
		if need <= limit {
			extent = (need + quantum - 1) &^ (quantum - 1)
		}
	}
	count = search.low
	if count == 0 {
		return 0, 0, nil, fmt.Errorf(
			"%w: incremental primary value exceeds extent", ErrInvalidWrite,
		)
	}
	if !search.lastFit {
		_, payload, err = measure(count)
	}
	return count, extent, payload, err
}

// leafSizeUnknown is the size of a prefix too large to encode at all.
const leafSizeUnknown = math.MaxInt

// leafPrefixSearch finds a prefix of a leaf's rows whose encoded size fills
// limit to within slack, or else the longest that fits. Measuring a prefix
// encodes it, so each result places the next guess: an encoded leaf grows close
// to linearly with its rows, and the last few rows are not worth more encodes.
type leafPrefixSearch struct {
	low, lowSize   int // the longest prefix known to fit
	high, highSize int // the shortest known not to
	limit, slack   int
	lastFit        bool // the last prefix measured is low
	streak         int  // fits in a row after the first, or misses if negative
	tries          int
}

// next returns the prefix to measure, or false when low is the answer.
func (s *leafPrefixSearch) next() (int, bool) {
	span := s.high - s.low
	if span <= 1 || s.low > 0 && s.limit-s.lowSize <= s.slack {
		return 0, false
	}
	s.tries++
	n := s.low + span/2
	aim := float64(s.limit - s.slack/2 - s.lowSize)
	switch {
	case s.tries > 4 && s.tries%2 != 0:
		// Sizes that jump defeat interpolation.
	case s.highSize != leafSizeUnknown:
		under, over := aim, float64(s.highSize-s.limit+s.slack/2)
		// A curved size leaves one end of the bracket in place. Discount it, or
		// the guesses creep.
		if s.streak > 0 {
			over /= float64(int(1) << min(s.streak, 8))
		} else if s.streak < 0 {
			under /= float64(int(1) << min(-s.streak, 8))
		}
		n = s.low + int(float64(span)*under/(under+over))
	case s.low > 0:
		if guess := s.low + int(float64(s.low)*aim/float64(s.lowSize)); guess < s.high {
			n = guess
		}
	}
	return min(max(n, s.low+1), s.high-1), true
}

func (s *leafPrefixSearch) add(n, size int) {
	fit := size <= s.limit
	switch {
	case s.tries <= 1 || fit != s.lastFit:
		s.streak = 0
	case fit:
		s.streak++
	default:
		s.streak--
	}
	if s.lastFit = fit; fit {
		s.low, s.lowSize = n, size
	} else {
		s.high, s.highSize = n, size
	}
}

func (p *PrimaryValueLeafWindowPlanner) Stage(
	sink PrimaryGraphBuildSink,
	tabletID uint32,
	localID uint16,
	records []CommonPrimaryLeafRecord,
	maxExtent int,
) (PrimaryGraphLeafEmission, error) {
	if sink == nil || tabletID >= TabletLocalIdentityTabletCount ||
		uint32(localID) >= TabletLocalIdentityLocalCount {
		return PrimaryGraphLeafEmission{}, fmt.Errorf(
			"%w: incremental primary value stage", ErrInvalidWrite,
		)
	}
	count, extent, payload, err := p.Plan(records, maxExtent)
	if err != nil {
		return PrimaryGraphLeafEmission{}, err
	}
	bucketValue, ok := MakeTabletLocalIdentityBucket(tabletID, uint32(localID))
	if !ok {
		return PrimaryGraphLeafEmission{}, ErrInvalidWrite
	}
	bucket := BucketID(bucketValue)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		return PrimaryGraphLeafEmission{}, ErrInvalidWrite
	}
	page, err := sink.AllocatePage(PagePrimaryLeaf, uint32(extent), logicalID)
	if err != nil {
		return PrimaryGraphLeafEmission{}, err
	}
	if _, err := encodeCompactPrimaryStripePayload(
		page.Bytes(),
		CommonPrimaryLeafHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			Bucket: bucket, PageSize: uint32(extent),
		},
		payload,
	); err != nil {
		return PrimaryGraphLeafEmission{}, err
	}
	if err := page.Stage(); err != nil {
		return PrimaryGraphLeafEmission{}, err
	}
	return PrimaryGraphLeafEmission{
		Bucket: bucket, Ref: page.Ref(), Count: count,
		FirstKey: records[0].Key, LastKey: records[count-1].Key,
	}, nil
}
