package tableaccess

import "github.com/thesyncim/vibedb/store/durable"

// PackedFilterResult reports the outcome of a packed-leaf COUNT/MIN/MAX scan.
// Supported is false when the reader or snapshot declines to evaluate every
// leaf directly without unpacking ColumnBlocks.
type PackedFilterResult struct {
	Supported bool
	Scanned   int
	Matched   int
	Fallback  int
	Found     bool
	Min       int64
	Max       int64
}

// PackedFilterReader is optionally implemented by readers that can evaluate
// single-column COUNT(*) predicates and unfiltered int64 MIN/MAX directly
// against packed leaf streams without unpacking ColumnBlocks.
type PackedFilterReader interface {
	CountEq(f *durable.EqFilter) (PackedFilterResult, error)
	CountIntegerOrder(f *durable.IntegerOrderFilter) (PackedFilterResult, error)
	CountIntegerInterval(f *durable.IntegerIntervalFilter) (PackedFilterResult, error)
	IntegerExtrema(f *durable.IntegerExtremaFilter) (PackedFilterResult, error)
}

var _ PackedFilterReader = (*DurableReader)(nil)

func (r *DurableReader) CountEq(f *durable.EqFilter) (PackedFilterResult, error) {
	if r == nil || r.snap == nil {
		return PackedFilterResult{}, nil
	}
	res, err := r.snap.FilterEqCount(f)
	if err != nil {
		return PackedFilterResult{}, err
	}
	return PackedFilterResult{
		Supported: true,
		Scanned:   res.Scanned,
		Matched:   res.Matched,
		Fallback:  res.Fallback,
	}, nil
}

func (r *DurableReader) CountIntegerOrder(f *durable.IntegerOrderFilter) (PackedFilterResult, error) {
	if r == nil || r.snap == nil {
		return PackedFilterResult{}, nil
	}
	res, err := r.snap.FilterIntegerOrderCount(f)
	if err != nil || !res.Supported {
		return PackedFilterResult{}, err
	}
	return PackedFilterResult{
		Supported: true,
		Scanned:   res.Scanned,
		Matched:   res.Matched,
	}, nil
}

func (r *DurableReader) CountIntegerInterval(f *durable.IntegerIntervalFilter) (PackedFilterResult, error) {
	if r == nil || r.snap == nil {
		return PackedFilterResult{}, nil
	}
	res, err := r.snap.FilterIntegerIntervalCount(f)
	if err != nil || !res.Supported {
		return PackedFilterResult{}, err
	}
	return PackedFilterResult{
		Supported: true,
		Scanned:   res.Scanned,
		Matched:   res.Matched,
	}, nil
}

func (r *DurableReader) IntegerExtrema(f *durable.IntegerExtremaFilter) (PackedFilterResult, error) {
	if r == nil || r.snap == nil {
		return PackedFilterResult{}, nil
	}
	res, err := r.snap.FilterIntegerExtrema(f)
	if err != nil || !res.Supported {
		return PackedFilterResult{}, err
	}
	return PackedFilterResult{
		Supported: true,
		Scanned:   res.Scanned,
		Found:     res.Found,
		Min:       res.Min,
		Max:       res.Max,
	}, nil
}
