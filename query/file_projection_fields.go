package query

import (
	"bytes"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// projectedTextBytes reports the decoded-string workspace needed for one
// callback. It runs before classification, so a borrowed storage field can
// never grow the query's decoded text arena without first passing admission.
func projectedTextBytes(
	fields []storeio.UnifiedProjectionField,
	cancel *CancelFlag,
) (int, error) {
	need := 0
	for i, field := range fields {
		if err := cancel.checkpoint(i); err != nil {
			return 0, err
		}
		raw := field.JSON
		if len(raw) > 0 && raw[0] == '"' && bytes.IndexByte(raw, '\\') >= 0 {
			if need > int(^uint(0)>>1)-len(raw) {
				return 0, &WorkBudgetError{
					Resource: "durable projected decoded-text workspace",
					Bytes:    math.MaxInt64,
					Limit:    math.MaxInt64,
				}
			}
			need += len(raw)
		}
	}
	return need, nil
}

func projectedFieldScalar(field storeio.UnifiedProjectionField, text *[]byte) scalar {
	switch field.Kind {
	case storeio.UnifiedProjectionFieldInteger:
		return scalar{kind: kindNumber, isInt: true, ival: field.Integer}
	case storeio.UnifiedProjectionFieldMissing:
		return scalar{kind: kindNull}
	default:
		return classifyRawInto(vibejson.RawValue{Src: field.JSON}, text)
	}
}

// classifyProjectedFields fills the one-row scalar slots for a compact filter
// range. Its text arena remains live while an accepted row is materialized so
// output-only fields can use the separate late arena.
func (s *fileSmallScan) classifyProjectedFields(
	fields []storeio.UnifiedProjectionField,
	start, end int,
	text *[]byte,
	reserved *int64,
) error {
	if start < 0 || end < start || end > len(fields) || end > len(s.projectionOrdinals) {
		return &WorkBudgetError{
			Resource: "durable projected field range",
			Bytes:    math.MaxInt64,
			Limit:    math.MaxInt64,
		}
	}
	need, err := projectedTextBytes(fields[start:end], s.work.cancel)
	if err != nil {
		return err
	}
	if reserved == nil {
		return &WorkBudgetError{
			Resource: "durable projected text reservation",
			Bytes:    math.MaxInt64,
			Limit:    math.MaxInt64,
		}
	}
	targetCap := cap(*text)
	if targetCap < need {
		targetCap = growCap(targetCap, need)
	}
	if err := s.work.activeHeapWorkBudget().admitHighWater(
		"durable projected decoded-text workspace",
		int64(targetCap), reserved,
	); err != nil {
		return err
	}
	*text = (*text)[:0]
	if cap(*text) < need {
		*text = make([]byte, 0, targetCap)
	}
	for field := start; field < end; field++ {
		ordinal := s.projectionOrdinals[field]
		if ordinal < 0 || ordinal >= len(s.projectionScalars) || ordinal >= len(s.projectionSlots) {
			return &WorkBudgetError{
				Resource: "durable projected scalar slots",
				Bytes:    math.MaxInt64,
				Limit:    math.MaxInt64,
			}
		}
		s.projectionScalars[ordinal] = projectedFieldScalar(fields[field], text)
		s.projectionSlots[ordinal] = s.projectionScalars[ordinal : ordinal+1]
	}
	return nil
}

// prepareProjectedLateText admits the escaped-string arena for the output
// fields of one accepted row. Native integers, dictionary values, and clean
// JSON spellings do not need this arena, so an output-only covered projection
// can stay on the scalar hot path without allocating or staging slots.
func (s *fileSmallScan) prepareProjectedLateText(
	fields []storeio.UnifiedProjectionField,
	start, end int,
) error {
	if start < 0 || end < start || end > len(fields) {
		return &WorkBudgetError{
			Resource: "durable projected late field range",
			Bytes:    math.MaxInt64,
			Limit:    math.MaxInt64,
		}
	}
	if start == end {
		s.work.lateText = s.work.lateText[:0]
		return nil
	}
	need, err := projectedTextBytes(fields[start:end], s.work.cancel)
	if err != nil {
		return err
	}
	s.work.lateText = s.work.lateText[:0]
	targetCap := cap(s.work.lateText)
	if targetCap < need {
		targetCap = growCap(targetCap, need)
	}
	if err := s.work.activeHeapWorkBudget().admitHighWater(
		"durable projected decoded-text workspace",
		int64(targetCap), &s.projectionLateTextReserved,
	); err != nil {
		return err
	}
	if cap(s.work.lateText) < need {
		s.work.lateText = make([]byte, 0, targetCap)
	}
	return nil
}

func (s *fileSmallScan) fillProjectedFallback(raw []byte) error {
	return s.fillProjectedFallbackRange(raw, 0, len(s.projectionOrdinals))
}

func (s *fileSmallScan) fillProjectedFallbackRange(raw []byte, start, end int) error {
	if start < 0 || end < start || end > len(s.projectionOrdinals) ||
		end > len(s.projectionFields) {
		return &WorkBudgetError{
			Resource: "durable projected fallback field range",
			Bytes:    math.MaxInt64,
			Limit:    math.MaxInt64,
		}
	}
	root := vibejson.RawValue{Src: raw}
	var indexed vibejson.Index
	var err error
	if end-start > 1 {
		// A fallback row can carry several selected fields. Build one reusable
		// tape for that row, then resolve every pointer against it; repeatedly
		// parsing the complete document for each field makes wide fallback rows
		// pay the validation and indexing cost once per column.
		entries := int64(cap(s.work.eval.entries))
		if err := s.work.activeHeapWorkBudget().admitContainmentTape(
			entries, &s.work.eval.entriesReserved,
		); err != nil {
			return err
		}
		indexed, err = s.work.eval.containsTapeFrom(raw, 16)
		if err != nil {
			return err
		}
	}
	for field := start; field < end; field++ {
		ordinal := s.projectionOrdinals[field]
		if ordinal < 0 || ordinal >= len(s.p.valuePaths) {
			return &WorkBudgetError{
				Resource: "durable projected path slots",
				Bytes:    math.MaxInt64,
				Limit:    math.MaxInt64,
			}
		}
		var value vibejson.RawValue
		var found bool
		if end-start > 1 {
			node, ok, pointerErr := indexed.PointerCompiled(
				s.p.valuePaths[ordinal].pointer,
			)
			if pointerErr != nil {
				return pointerErr
			}
			if ok {
				value = node.Raw()
				found = true
			}
		} else {
			value, found, err = root.PointerCompiled(s.p.valuePaths[ordinal].pointer)
			if err != nil {
				return err
			}
		}
		if !found {
			s.projectionFields[field] = storeio.UnifiedProjectionField{
				Kind: storeio.UnifiedProjectionFieldMissing,
			}
			continue
		}
		s.projectionFields[field] = storeio.UnifiedProjectionField{
			JSON: value.Bytes(),
			Kind: storeio.UnifiedProjectionFieldBorrowedJSON,
		}
	}
	return nil
}

func (s *fileSmallScan) projectedResultFromFields(
	result *Result,
	payload *int64,
	fields []storeio.UnifiedProjectionField,
	filterCount int,
) error {
	fieldCount := len(s.projectionOrdinals)
	if filterCount < 0 || filterCount > fieldCount || len(fields) < fieldCount ||
		len(s.projectionOutput) != len(s.p.columns) {
		return &WorkBudgetError{
			Resource: "durable projected output fields",
			Bytes:    math.MaxInt64,
			Limit:    math.MaxInt64,
		}
	}
	// An exact integer owns no text or raw bytes. Append it directly while
	// charging the same rendered payload as the generic projection.
	if filterCount == 0 && fieldCount == 1 && len(s.projectionOutput) == 1 && s.projectionOutput[0] == 0 && fields[0].Kind == storeio.UnifiedProjectionFieldInteger {
		if err := s.work.cancel.checkpoint(0); err != nil {
			return err
		}
		value := fields[0].Integer
		digits := intDigits64(value)
		if value < 0 {
			digits++
		}
		next := saturatedBytes(*payload, int64(digits))
		required, err := result.checkResultBudget(1, result.RowCount+1, next)
		if err != nil {
			return err
		}
		result.Columns[0].Cells = append(result.Columns[0].Cells, Cell{kind: TypeNumber, flag: cellInteger, word: uint64(value)})
		result.RowCount++
		result.resultBytesUsed = required
		*payload = next
		return nil
	}
	if err := s.prepareProjectedLateText(fields, filterCount, fieldCount); err != nil {
		return err
	}
	rowPayload := int64(0)
	rowCells := s.cells[:len(s.p.columns)]
	for column := range s.p.columns {
		field := s.projectionOutput[column]
		if field < 0 {
			// Duplicate output paths point at the first result column for that
			// path. The storage field and its owned payload are shared, while
			// the result still receives a cell in the duplicate column.
			source := -field - 1
			if source < 0 || source >= column {
				return &WorkBudgetError{
					Resource: "durable projected output slots",
					Bytes:    math.MaxInt64,
					Limit:    math.MaxInt64,
				}
			}
			cell := rowCells[source]
			add := projectedCellPayloadBytes(cell)
			if add < 0 || rowPayload > math.MaxInt64-add {
				return result.resultByteBudgetError(result.RowCount+1, math.MaxInt64)
			}
			rowPayload += add
			rowCells[column] = cell
			continue
		}
		if field >= fieldCount {
			return &WorkBudgetError{
				Resource: "durable projected output slots",
				Bytes:    math.MaxInt64,
				Limit:    math.MaxInt64,
			}
		}
		var cell Cell
		if field < filterCount {
			ordinal := s.projectionOrdinals[field]
			if ordinal < 0 || ordinal >= len(s.projectionScalars) {
				return &WorkBudgetError{
					Resource: "durable projected output scalar",
					Bytes:    math.MaxInt64,
					Limit:    math.MaxInt64,
				}
			}
			cell = cellFromScalar(s.projectionScalars[ordinal])
		} else {
			value := fields[field]
			switch value.Kind {
			case storeio.UnifiedProjectionFieldInteger:
				cell = Cell{
					kind: TypeNumber, flag: cellInteger,
					word: uint64(value.Integer),
				}
			case storeio.UnifiedProjectionFieldMissing:
				cell = Cell{kind: TypeNull, flag: cellMissing, raw: nullBytes}
			default:
				cell = cellFromScalar(classifyRawInto(
					vibejson.RawValue{Src: value.JSON}, &s.work.lateText,
				))
			}
		}
		add := projectedCellPayloadBytes(cell)
		if add < 0 || rowPayload > math.MaxInt64-add {
			return result.resultByteBudgetError(result.RowCount+1, math.MaxInt64)
		}
		rowPayload += add
		rowCells[column] = cell
	}
	nextPayload := saturatedBytes(*payload, rowPayload)
	required, err := result.checkResultBudget(
		len(s.p.columns), result.RowCount+1, nextPayload,
	)
	if err != nil {
		return err
	}
	result.resultBytesUsed = required
	for column, cell := range rowCells {
		if field := s.projectionOutput[column]; field < 0 {
			source := -field - 1
			if source < 0 || source >= column {
				return &WorkBudgetError{
					Resource: "durable projected output slots",
					Bytes:    math.MaxInt64,
					Limit:    math.MaxInt64,
				}
			}
			cell = rowCells[source]
		} else {
			cell = result.ownProjectedCell(cell)
			rowCells[column] = cell
		}
		result.Columns[column].Cells = append(
			result.Columns[column].Cells, cell,
		)
	}
	*payload = nextPayload
	result.RowCount++
	return nil
}
