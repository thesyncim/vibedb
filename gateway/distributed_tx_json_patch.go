package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

type interactiveJSONPatch struct {
	column string
	value  []byte
}

func patchInteractiveJSONObject(doc []byte, patches []interactiveJSONPatch, maxBytes int) ([]byte, error) {
	if len(patches) == 0 {
		return bytes.Clone(doc), nil
	}
	parsed, err := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("gateway: column UPDATE requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("gateway: column UPDATE requires an object document")
	}

	type patchEntry struct {
		keyJSON    []byte
		value      []byte
		lastMember int
	}
	entries := make([]patchEntry, len(patches))
	var byColumn bytemap.Table[uint32]
	byColumn.Reserve(len(patches))
	for i, p := range patches {
		entries[i] = patchEntry{
			keyJSON:    strconv.AppendQuote(nil, p.column),
			value:      p.value,
			lastMember: -1,
		}
		byColumn.PutString(p.column, uint32(i))
	}

	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for member := 0; ; member++ {
		key, _, hasNext := iter.Next()
		if !hasNext {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			keyText, _ = key.AppendText(keyText[:0])
			keyBytes = keyText
		}
		if idx, assigned := byColumn.Get(keyBytes); assigned {
			entries[idx].lastMember = member
		}
	}

	replacementAt := make(map[int]int, len(entries))
	for i := range entries {
		if entries[i].lastMember >= 0 {
			replacementAt[entries[i].lastMember] = i
		}
	}

	out := make([]byte, 0, len(doc)+32)
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = key.AppendJSON(out)
		out = append(out, ':')
		if idx, replace := replacementAt[member]; replace {
			out = append(out, entries[idx].value...)
		} else {
			out = value.AppendJSON(out)
		}
		if len(out) > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		wrote++
	}
	for i := range entries {
		if entries[i].lastMember >= 0 {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, entries[i].keyJSON...)
		out = append(out, ':')
		out = append(out, entries[i].value...)
		if len(out) > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		wrote++
	}
	out = append(out, '}')
	if len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func extractInteractiveExcludedScalar(candidateDoc []byte, column string, allowJSON bool) ([]byte, error) {
	parsed, err := vibejson.ParseOptions(candidateDoc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("gateway: EXCLUDED requires an object document: %w", err)
	}
	iter, ok := parsed.Node().ObjectIter()
	if !ok {
		return nil, errors.New("gateway: EXCLUDED requires an object document")
	}
	var (
		keyScratch [64]byte
		keyText    = keyScratch[:0]
		matchedVal []byte
		found      bool
	)
	for {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("gateway: decode EXCLUDED column name: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == column {
			matchedVal = value.Bytes()
			found = true
		}
	}
	if !found {
		return []byte("null"), nil
	}
	if !allowJSON {
		kind := (vibejson.RawValue{Src: matchedVal}).Kind()
		if kind == jsondoc.Object || kind == jsondoc.Array {
			return nil, fmt.Errorf("gateway: EXCLUDED column %q is not a scalar", column)
		}
	}
	return bytes.Clone(matchedVal), nil
}

func resolveInteractiveDefaultJSON(
	column string,
	maxBytes int,
	constraints *driver.ClusterTableConstraints,
	env driver.ExprEnv,
) ([]byte, error) {
	patched, err := driver.ApplyColumnAssignmentsWithDefaults(
		[]byte("{}"),
		[]sqlast.UpdateAssignment{{Column: column, Value: sqlast.Operand{Kind: sqlast.OperandDefault}}},
		nil, maxBytes, constraints, env,
	)
	if err != nil {
		return nil, err
	}
	return extractSingleObjectFieldRaw(patched, column)
}

func resolveInteractiveDirectAssignmentJSON(
	assignment sqlast.UpdateAssignment,
	args []any,
	maxBytes int,
	constraints *driver.ClusterTableConstraints,
	clock query.Clock,
) ([]byte, error) {
	patched, err := driver.ApplyColumnAssignmentsWithDefaults(
		[]byte("{}"),
		[]sqlast.UpdateAssignment{assignment},
		args, maxBytes, constraints, driver.ExprEnv{Clock: clock},
	)
	if err != nil {
		return nil, err
	}
	return extractSingleObjectFieldRaw(patched, assignment.Column)
}

func extractSingleObjectFieldRaw(doc []byte, column string) ([]byte, error) {
	raw, found, err := vibejson.GetRaw(doc, columnToJSONPointer(column))
	if err != nil {
		return nil, err
	}
	if !found {
		return []byte("null"), nil
	}
	return bytes.Clone(raw.Bytes()), nil
}

func appendInteractiveCellJSON(dst []byte, cell query.Cell, maxBytes int) []byte {
	if cell.IsNull() {
		return append(dst, "null"...)
	}
	raw := cell.JSON()
	if len(raw) == 0 {
		return append(dst, "null"...)
	}
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalInteractiveInteger(raw, maxBytes); ok {
			return append(dst, integer...)
		}
	}
	return append(dst, raw...)
}

func interactiveCellJSONBytes(cell query.Cell, maxBytes int) []byte {
	if cell.IsNull() {
		return []byte("null")
	}
	raw := cell.JSON()
	if len(raw) == 0 {
		return []byte("null")
	}
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalInteractiveInteger(raw, maxBytes); ok {
			return integer
		}
	}
	return bytes.Clone(raw)
}

// canonicalInteractiveInteger converts an exact JSON number whose mathematical
// value is integral into an exponent-free integer spelling (matching
// sql/driver's canonicalComputedInteger for INTEGER column compatibility).
func canonicalInteractiveInteger(value []byte, maxBytes int) ([]byte, bool) {
	if len(value) == 0 || maxBytes <= 0 {
		return nil, false
	}
	index := 0
	negative := false
	if value[index] == '-' {
		negative = true
		index++
		if index == len(value) {
			return nil, false
		}
	}
	integerStart := index
	for index < len(value) && value[index] >= '0' && value[index] <= '9' {
		index++
	}
	integerEnd := index
	if integerEnd == integerStart {
		return nil, false
	}
	fractionStart, fractionEnd := index, index
	if index < len(value) && value[index] == '.' {
		index++
		fractionStart = index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		fractionEnd = index
		if fractionEnd == fractionStart {
			return nil, false
		}
	}
	exponent := int64(0)
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		start := index
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		digits := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if digits == index {
			return nil, false
		}
		parsed, err := strconv.ParseInt(string(value[start:index]), 10, 64)
		if err != nil {
			return nil, false
		}
		exponent = parsed
	}
	if index != len(value) {
		return nil, false
	}
	fractionDigits := fractionEnd - fractionStart
	if exponent < math.MinInt64+int64(fractionDigits) {
		return nil, false
	}
	scale := exponent - int64(fractionDigits)
	totalDigits := integerEnd - integerStart + fractionDigits
	digitAt := func(ordinal int) byte {
		integerDigits := integerEnd - integerStart
		if ordinal < integerDigits {
			return value[integerStart+ordinal]
		}
		return value[fractionStart+ordinal-integerDigits]
	}
	nonzero := false
	for ordinal := 0; ordinal < totalDigits; ordinal++ {
		if digitAt(ordinal) != '0' {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return []byte{'0'}, true
	}
	outputDigits := totalDigits
	zeros := int64(0)
	if scale < 0 {
		if scale == math.MinInt64 {
			return nil, false
		}
		remove := -scale
		if remove >= int64(totalDigits) {
			return nil, false
		}
		outputDigits -= int(remove)
		for ordinal := outputDigits; ordinal < totalDigits; ordinal++ {
			if digitAt(ordinal) != '0' {
				return nil, false
			}
		}
	} else {
		zeros = scale
	}
	first := 0
	for first < outputDigits && digitAt(first) == '0' {
		first++
	}
	if first == outputDigits {
		return []byte{'0'}, true
	}
	width := int64(outputDigits-first) + zeros
	if negative {
		width++
	}
	if width <= 0 || width > int64(maxBytes) || width > int64(^uint(0)>>1) {
		return nil, false
	}
	integer := make([]byte, 0, int(width))
	if negative {
		integer = append(integer, '-')
	}
	for ordinal := first; ordinal < outputDigits; ordinal++ {
		integer = append(integer, digitAt(ordinal))
	}
	for ; zeros > 0; zeros-- {
		integer = append(integer, '0')
	}
	return integer, true
}
