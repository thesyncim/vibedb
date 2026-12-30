package storeio

import (
	"fmt"
	"strings"
	"testing"
)

func TestCompactProjectionSequenceReview(t *testing.T) {
	const rows = 192
	records := make([]CommonPrimaryLeafRecord, rows)
	values := make([]string, rows)
	for row := range records {
		values[row] = fmt.Sprintf("%s%d-tail", strings.Repeat("prefix-", 12), row%37)
		value := fmt.Appendf(nil, `{"text":%q,"n":%d}`, values[row], row*7919%1024)
		if row%2 != 0 {
			value = fmt.Appendf(nil, `{"n":%d,"extra":true,"text":%q}`, row*7919%1024, values[row])
		}
		records[row] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "%05d", row), Value: CommonPrimaryLeafValue{Inline: value}}
	}
	view := compactProjectionTestView(t, records)
	f, err := NewUnifiedProjectionFilter([][]byte{[]byte("/text"), []byte("/n")})
	if err != nil {
		t.Fatal(err)
	}
	seen := make([]int, view.shapeCount)
	shapes := make([]UnifiedProjectionShapeWorkspace, view.shapeCount)
	streams := make([]UnifiedProjectionStreamWorkspace, 2*view.shapeCount)
	fields := make([]UnifiedProjectionField, 2)
	scratch := make([]byte, 0, 256)
	// Reuse state across backward starts, restarts and interleaved shapes.
	for _, start := range []int{0, 63, 127, 1, 64, 65, 126, 128, 31, 191} {
		calls := 0
		ok, _, _, err := view.visitResolvedProjectionRange(start, rows, false,
			f.resolvers, seen, shapes, streams, fields, scratch,
			func(row int, fields []UnifiedProjectionField) error {
				calls++
				if row != start+calls-1 || string(fields[0].AppendJSON(nil)) != fmt.Sprintf("%q", values[row]) ||
					string(fields[1].AppendJSON(nil)) != fmt.Sprint(row*7919%1024) {
					t.Fatalf("incorrect sequential result at start=%d row=%d", start, row)
				}
				return nil
			})
		if !ok || err != nil || calls != rows-start {
			t.Fatalf("start=%d supported=%v calls=%d err=%v", start, ok, calls, err)
		}
		if streams[0].View.Kind() != compactStreamPrefixInt && streams[2].View.Kind() != compactStreamPrefixInt {
			t.Fatalf("fixture missed prefix encoding: %d/%d", streams[0].View.Kind(), streams[2].View.Kind())
		}
	}
}

func (v *CompactPrimaryStripeView) visitResolvedProjectionRange(
	start, end int,
	stopAtLimit bool,
	resolvers []UnifiedHoleResolver,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	visit func(row int, fields []UnifiedProjectionField) error,
) (supported, stopped bool, scratch []byte, err error) {
	if v == nil || start < 0 || end < start || end > v.rows {
		return false, false, valueScratch, nil
	}
	if start == end {
		return true, stopAtLimit && end < v.rows, valueScratch, nil
	}
	if len(resolvers) == 0 || len(fields) < len(resolvers) ||
		len(shapeSeen) < v.shapeCount || len(shapeWork) < v.shapeCount ||
		len(streamWork) < v.shapeCount*len(resolvers) || visit == nil {
		return false, false, valueScratch, nil
	}
	clear(shapeSeen[:v.shapeCount])
	clear(shapeWork[:v.shapeCount])
	clear(streamWork[:v.shapeCount*len(resolvers)])
	vcc := compactProjectionVCCState{Shape: -1}
	for row := start; row < end; row++ {
		if v.IsOverflow(row) {
			return false, false, valueScratch, nil
		}
		shape := v.rowShape(row)
		if shape < 0 || shape >= v.shapeCount {
			return false, false, valueScratch, nil
		}
		if !shapeWork[shape].Prepared {
			base := shape * len(resolvers)
			shapeWork[shape].Prepared = true
			if !v.prepareProjectionShape(
				shape, resolvers, &shapeWork[shape],
				streamWork[base:base+len(resolvers)], valueScratch,
			) {
				shapeWork[shape].Unsupported = true
				return false, false, valueScratch, nil
			}
		}
		if shapeWork[shape].Unsupported {
			return false, false, valueScratch, nil
		}
		ordinal := v.shapeOrdinal(row, shape)
		if ordinal < 0 || ordinal >= shapeWork[shape].Rows {
			return false, false, valueScratch, nil
		}
		base := shape * len(resolvers)
		valueScratch = valueScratch[:0]
		for field := range resolvers {
			var ok bool
			valueScratch, ok = v.decodeProjectionField(
				&shapeWork[shape], shape, row, ordinal, &resolvers[field],
				&streamWork[base+field], &vcc, valueScratch, &fields[field],
			)
			if !ok {
				return false, false, valueScratch, nil
			}
		}
		if err := visit(row, fields[:len(resolvers)]); err != nil {
			return false, false, valueScratch, err
		}
		shapeSeen[shape]++
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		if shapeSeen[shape] > shapeWork[shape].Rows {
			return false, false, valueScratch, nil
		}
	}
	return true, stopAtLimit && end < v.rows, valueScratch, nil
}
