package replicatedstate

import (
	"bytes"
	"math"
	"math/big"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// materializeJSONInt64Delta evaluates a JID1 operation against the row read
// from the apply snapshot. It returns a normal JSON document for the existing
// schema, index, ownership, and data-chain validation pipeline. A malformed
// descriptor, non-integer current value, or non-object row is a deterministic
// invalid-document result; exponent-free integers are evaluated exactly even
// when they exceed int64. Transaction apply converts that caller-data result
// into its normal abort vote while still advancing the Raft log.
func materializeJSONInt64Delta(
	document, descriptor []byte, maxBytes int,
) ([]byte, uint32) {
	column, delta, ok := replication.OpenJSONInt64Delta(descriptor)
	if ok {
		return materializeJSONInt64DeltaSingle(document, column, delta, maxBytes)
	}
	if _, plural := replication.OpenJSONInt64Deltas(descriptor); plural {
		return materializeJSONInt64Deltas(document, descriptor, maxBytes)
	}
	if _, patch := replication.OpenJSONColumnPatch(descriptor); patch {
		return materializeJSONColumnPatch(document, descriptor, maxBytes)
	}
	return nil, ResultInvalidDocument
}

type jsonColumnPatchField struct {
	column   []byte
	rawJSON  []byte
	member   int
	addedKey []byte
}

// materializeJSONColumnPatch applies all JCP1 direct column assignments
// simultaneously against the live row at the Raft apply index.
func materializeJSONColumnPatch(
	document, descriptor []byte, maxBytes int,
) ([]byte, uint32) {
	if maxBytes <= 0 {
		return nil, ResultInvalidDocument
	}
	iterator, ok := replication.OpenJSONColumnPatch(descriptor)
	if !ok {
		return nil, ResultInvalidDocument
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, ResultInvalidDocument
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, ResultInvalidDocument
	}
	var inlineFields [8]jsonColumnPatchField
	var fields []jsonColumnPatchField
	if iterator.Remaining() <= len(inlineFields) {
		fields = inlineFields[:0]
	} else {
		fields = make([]jsonColumnPatchField, 0, iterator.Remaining())
	}
	for {
		column, rawJSON, next := iterator.Next()
		if !next {
			break
		}
		if _, parseErr := vibejson.ParseOptions(rawJSON, vibejson.Options{ZeroCopy: true}); parseErr != nil {
			return nil, ResultInvalidDocument
		}
		fields = append(fields, jsonColumnPatchField{
			column:  column,
			rawJSON: rawJSON,
			member:  -1,
		})
	}
	if len(fields) == 0 {
		return nil, ResultInvalidDocument
	}
	memberCount, _ := root.ObjectLen()
	var keyScratch [64]byte
	scratch := keyScratch[:0]
	for member := 0; ; member++ {
		key, _, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		for i := range fields {
			var matched bool
			scratch, matched = jsonDeltaKeyBytes(key, fields[i].column, scratch)
			if matched {
				fields[i].member = member
			}
		}
	}
	var addedInline [8]int
	addedOrder := addedInline[:0]
	if len(fields) > len(addedInline) {
		addedOrder = make([]int, 0, len(fields))
	}
	for i := range fields {
		if fields[i].member < 0 {
			fields[i].addedKey = strconv.AppendQuote(nil, string(fields[i].column))
			addedOrder = append(addedOrder, i)
		}
	}
	addedCount := len(addedOrder)
	// Insertion-sort added fields by column name so newly added columns
	// (e.g. after ALTER TABLE ADD COLUMN) merge into canonical key order
	// without forcing a full canonicalization rewrite.
	for i := 1; i < len(addedOrder); i++ {
		idx := addedOrder[i]
		j := i - 1
		for j >= 0 && bytes.Compare(fields[addedOrder[j]].column, fields[idx].column) > 0 {
			addedOrder[j+1] = addedOrder[j]
			j--
		}
		addedOrder[j+1] = idx
	}
	updatedBytes := 2 // braces
	totalMembers := memberCount + addedCount
	if totalMembers > 1 {
		updatedBytes += totalMembers - 1
	}
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		valBytes := value.Bytes()
		for i := range fields {
			if fields[i].member == member {
				valBytes = fields[i].rawJSON
				break
			}
		}
		if !jsonDeltaAddSize(&updatedBytes, len(key.Bytes())+1+len(valBytes), maxBytes) {
			return nil, ResultTargetBound
		}
	}
	for _, idx := range addedOrder {
		if !jsonDeltaAddSize(&updatedBytes, len(fields[idx].addedKey)+1+len(fields[idx].rawJSON), maxBytes) {
			return nil, ResultTargetBound
		}
	}
	if updatedBytes > maxBytes {
		return nil, ResultTargetBound
	}
	updated := make([]byte, 0, updatedBytes)
	updated = append(updated, '{')
	wrote := 0
	addedPos := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if addedPos < len(addedOrder) {
			rawKey, clean := key.StringBytes()
			if !clean {
				var err error
				scratch, _, err = key.AppendText(scratch[:0])
				if err == nil {
					rawKey = scratch
				}
			}
			for addedPos < len(addedOrder) && bytes.Compare(fields[addedOrder[addedPos]].column, rawKey) < 0 {
				idx := addedOrder[addedPos]
				if wrote != 0 {
					updated = append(updated, ',')
				}
				updated = append(updated, fields[idx].addedKey...)
				updated = append(updated, ':')
				updated = append(updated, fields[idx].rawJSON...)
				wrote++
				addedPos++
			}
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = key.AppendJSON(updated)
		updated = append(updated, ':')
		replaced := false
		for i := range fields {
			if fields[i].member == member {
				updated = append(updated, fields[i].rawJSON...)
				replaced = true
				break
			}
		}
		if !replaced {
			updated = value.AppendJSON(updated)
		}
		wrote++
	}
	for ; addedPos < len(addedOrder); addedPos++ {
		idx := addedOrder[addedPos]
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = append(updated, fields[idx].addedKey...)
		updated = append(updated, ':')
		updated = append(updated, fields[idx].rawJSON...)
		wrote++
	}
	updated = append(updated, '}')
	return updated, ResultApplied
}

func materializeJSONInt64DeltaSingle(
	document, column []byte, delta int64, maxBytes int,
) ([]byte, uint32) {
	if len(column) == 0 || maxBytes <= 0 {
		return nil, ResultInvalidDocument
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, ResultInvalidDocument
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, ResultInvalidDocument
	}
	memberCount, _ := root.ObjectLen()
	targetMember := -1
	var currentValue []byte
	var keyBuf [64]byte
	keyScratch := keyBuf[:0]
	if len(column)+8 > len(keyBuf) {
		keyScratch = make([]byte, 0, len(column)+8)
	}
	for member := 0; ; member++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		keyScratch, ok = jsonDeltaKeyBytes(key, column, keyScratch)
		if !ok {
			continue
		}
		targetMember = member
		currentValue = value.Bytes()
	}

	newValue := []byte("null")
	if currentValue != nil {
		raw := vibejson.RawValue{Src: currentValue}
		if raw.IsNull() {
			// SQL NULL arithmetic remains NULL. The regular final schema
			// validator decides whether this column permits NULL.
		} else {
			var number [42]byte
			newValue, ok = appendJSONIntegerDelta(number[:0], currentValue, delta)
			if !ok {
				return nil, ResultInvalidDocument
			}
		}
	}

	var addedKey []byte
	if targetMember < 0 {
		columnText := string(column)
		addedKey, err = vibejson.Marshal(&columnText)
		if err != nil {
			return nil, ResultInvalidDocument
		}
	}
	updatedBytes := 2 // braces
	if memberCount > 1 {
		updatedBytes += memberCount - 1
	}
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		valueBytes := value.Bytes()
		if member == targetMember {
			valueBytes = newValue
		}
		if !jsonDeltaAddSize(&updatedBytes, len(key.Bytes())+1+len(valueBytes), maxBytes) {
			return nil, ResultTargetBound
		}
	}
	if targetMember < 0 {
		if memberCount != 0 && !jsonDeltaAddSize(&updatedBytes, 1, maxBytes) {
			return nil, ResultTargetBound
		}
		if !jsonDeltaAddSize(&updatedBytes, len(addedKey)+1+len(newValue), maxBytes) {
			return nil, ResultTargetBound
		}
	}
	if updatedBytes > maxBytes {
		return nil, ResultTargetBound
	}

	updated := make([]byte, 0, updatedBytes)
	updated = append(updated, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = key.AppendJSON(updated)
		updated = append(updated, ':')
		if member == targetMember {
			updated = append(updated, newValue...)
		} else {
			updated = value.AppendJSON(updated)
		}
		wrote++
	}
	if targetMember < 0 {
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = append(updated, addedKey...)
		updated = append(updated, ':')
		updated = append(updated, newValue...)
	}
	updated = append(updated, '}')
	return updated, ResultApplied
}

type jsonInt64DeltaField struct {
	column                     []byte
	delta                      int64
	member                     int
	current                    []byte
	newValueStart, newValueLen int
	addedKey                   []byte
}

// materializeJSONInt64Deltas applies all JID2 fields against one immutable
// source row before constructing the postimage. No field can observe an
// earlier assignment, matching SQL's simultaneous SET semantics. The JID1
// wrapper above keeps the measured single-field path allocation profile.
func materializeJSONInt64Deltas(
	document, descriptor []byte, maxBytes int,
) ([]byte, uint32) {
	if maxBytes <= 0 {
		return nil, ResultInvalidDocument
	}
	iterator, ok := replication.OpenJSONInt64Deltas(descriptor)
	if !ok {
		return nil, ResultInvalidDocument
	}
	var inlineFields [8]jsonInt64DeltaField
	var fields []jsonInt64DeltaField
	if iterator.Remaining() <= len(inlineFields) {
		fields = inlineFields[:0]
	} else {
		fields = make([]jsonInt64DeltaField, 0, iterator.Remaining())
	}
	for {
		column, delta, next := iterator.Next()
		if !next {
			break
		}
		for _, prior := range fields {
			if bytes.Equal(prior.column, column) {
				return nil, ResultInvalidDocument
			}
		}
		fields = append(fields, jsonInt64DeltaField{column: column, delta: delta, member: -1})
	}
	if len(fields) < 2 || iterator.Remaining() != 0 {
		return nil, ResultInvalidDocument
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, ResultInvalidDocument
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, ResultInvalidDocument
	}
	memberCount, _ := root.ObjectLen()
	var keyBuf [64]byte
	keyScratch := keyBuf[:0]
	for member := 0; ; member++ {
		key, value, next := iter.NextRaw()
		if !next {
			break
		}
		for index := range fields {
			keyScratch, ok = jsonDeltaKeyBytes(key, fields[index].column, keyScratch)
			if ok {
				// Keep the same last-occurrence behavior as the JID1 path for a
				// non-canonical object containing duplicate JSON keys.
				fields[index].member = member
				fields[index].current = value.Bytes()
			}
		}
	}
	valueArena := make([]byte, 0, len(fields)*20)
	for index := range fields {
		field := &fields[index]
		if field.current == nil || (vibejson.RawValue{Src: field.current}).IsNull() {
			field.newValueStart = len(valueArena)
			valueArena = append(valueArena, "null"...)
			field.newValueLen = len(valueArena) - field.newValueStart
			continue
		}
		field.newValueStart = len(valueArena)
		var appended bool
		valueArena, appended = appendJSONIntegerDelta(valueArena, field.current, field.delta)
		if !appended {
			return nil, ResultInvalidDocument
		}
		field.newValueLen = len(valueArena) - field.newValueStart
	}
	for index := range fields {
		field := &fields[index]
		if field.member >= 0 {
			continue
		}
		columnText := string(field.column)
		field.addedKey, err = vibejson.Marshal(&columnText)
		if err != nil {
			return nil, ResultInvalidDocument
		}
	}
	updatedBytes := 2
	if memberCount > 1 {
		updatedBytes += memberCount - 1
	}
	// The size and emit passes use independent iterators. This keeps all raw
	// values borrowed from the parsed document and avoids retaining iterator
	// state across the two passes.
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, next := iter.NextRaw()
		if !next {
			break
		}
		valueBytes := value.Bytes()
		for index := range fields {
			if fields[index].member == member {
				valueBytes = valueArena[fields[index].newValueStart : fields[index].newValueStart+fields[index].newValueLen]
				break
			}
		}
		if !jsonDeltaAddSize(&updatedBytes, len(key.Bytes())+1+len(valueBytes), maxBytes) {
			return nil, ResultTargetBound
		}
	}
	for _, field := range fields {
		if field.member >= 0 {
			continue
		}
		if memberCount != 0 && !jsonDeltaAddSize(&updatedBytes, 1, maxBytes) {
			return nil, ResultTargetBound
		}
		if !jsonDeltaAddSize(&updatedBytes, len(field.addedKey)+1+field.newValueLen, maxBytes) {
			return nil, ResultTargetBound
		}
	}
	if updatedBytes > maxBytes {
		return nil, ResultTargetBound
	}
	updated := make([]byte, 0, updatedBytes)
	updated = append(updated, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for member := 0; ; member++ {
		key, value, next := iter.NextRaw()
		if !next {
			break
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = key.AppendJSON(updated)
		updated = append(updated, ':')
		valueBytes := value.Bytes()
		replaced := false
		for index := range fields {
			if fields[index].member == member {
				valueBytes = valueArena[fields[index].newValueStart : fields[index].newValueStart+fields[index].newValueLen]
				replaced = true
				break
			}
		}
		if replaced {
			updated = append(updated, valueBytes...)
		} else {
			updated = value.AppendJSON(updated)
		}
		wrote++
	}
	for _, field := range fields {
		if field.member >= 0 {
			continue
		}
		if wrote != 0 {
			updated = append(updated, ',')
		}
		updated = append(updated, field.addedKey...)
		updated = append(updated, ':')
		updated = append(updated, valueArena[field.newValueStart:field.newValueStart+field.newValueLen]...)
		wrote++
	}
	updated = append(updated, '}')
	return updated, ResultApplied
}

func jsonDeltaKeyBytes(key vibejson.RawValue, want, scratch []byte) ([]byte, bool) {
	if raw, clean := key.StringBytes(); clean {
		if bytes.Equal(raw, want) {
			return raw, true
		}
		return nil, false
	}
	decoded, clean, err := key.AppendText(scratch[:0])
	if err != nil || !clean || !bytes.Equal(decoded, want) {
		return decoded, false
	}
	return decoded, true
}

func addInt64Delta(current, delta int64) (int64, bool) {
	if delta > 0 && current > math.MaxInt64-delta {
		return 0, false
	}
	if delta < 0 && current < math.MinInt64-delta {
		return 0, false
	}
	return current + delta, true
}

// appendJSONIntegerDelta appends the exact result of adding delta to one
// exponent-free JSON integer. All signed 128-bit integers (including int64
// overflows) stay allocation-free; wider valid SchemaInteger values take the
// exact big.Int fallback so INTEGER retains its repository-wide
// arbitrary-precision JSON semantics.
func appendJSONIntegerDelta(dst, current []byte, delta int64) ([]byte, bool) {
	if jsonIntegerSpelling(current) {
		if neg, hi, lo, ok := parseSigned128(current); ok {
			dNeg := delta < 0
			dLo := uint64(delta)
			if dNeg {
				dLo = -dLo
			}
			if neg == dNeg {
				nLo, c1 := bits.Add64(lo, dLo, 0)
				nHi, c2 := bits.Add64(hi, 0, c1)
				if c2 == 0 {
					return appendSigned128(dst, neg, nHi, nLo), true
				}
			} else if hi > 0 || lo >= dLo {
				nLo, borrow := bits.Sub64(lo, dLo, 0)
				nHi, _ := bits.Sub64(hi, 0, borrow)
				return appendSigned128(dst, neg, nHi, nLo), true
			} else {
				return appendSigned128(dst, dNeg, 0, dLo-lo), true
			}
		}
		return appendBigJSONIntegerDelta(dst, current, delta)
	}
	if value, ok := (vibejson.RawValue{Src: current}).Int64(); ok {
		next, ok := addInt64Delta(value, delta)
		if !ok {
			return appendBigJSONIntegerDelta(dst, current, delta)
		}
		return strconv.AppendInt(dst, next, 10), true
	}
	return nil, false
}

func parseSigned128(b []byte) (neg bool, hi, lo uint64, ok bool) {
	if len(b) == 0 {
		return false, 0, 0, false
	}
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i == len(b) {
			return false, 0, 0, false
		}
	}
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return false, 0, 0, false
		}
		d := uint64(c - '0')
		pHi, pLo := bits.Mul64(lo, 10)
		hHi, hLo := bits.Mul64(hi, 10)
		if hHi != 0 {
			return false, 0, 0, false
		}
		nLo, c1 := bits.Add64(pLo, d, 0)
		nHi, c2 := bits.Add64(pHi, hLo, c1)
		if c2 != 0 {
			return false, 0, 0, false
		}
		hi, lo = nHi, nLo
	}
	if hi == 0 && lo == 0 {
		neg = false
	}
	return neg, hi, lo, true
}

func appendSigned128(dst []byte, neg bool, hi, lo uint64) []byte {
	if neg && (hi != 0 || lo != 0) {
		dst = append(dst, '-')
	}
	if hi == 0 {
		return strconv.AppendUint(dst, lo, 10)
	}
	const chunk = uint64(1e19)
	var parts [3]uint64
	n := 0
	for hi != 0 || lo != 0 {
		var rem uint64
		hi, rem = bits.Div64(0, hi, chunk)
		lo, rem = bits.Div64(rem, lo, chunk)
		parts[n] = rem
		n++
	}
	dst = strconv.AppendUint(dst, parts[n-1], 10)
	for i := n - 2; i >= 0; i-- {
		var pad [20]byte
		s := strconv.AppendUint(pad[:0], parts[i], 10)
		for range 19 - len(s) {
			dst = append(dst, '0')
		}
		dst = append(dst, s...)
	}
	return dst
}

func appendBigJSONIntegerDelta(dst, current []byte, delta int64) ([]byte, bool) {
	if !jsonIntegerSpelling(current) {
		return nil, false
	}
	if neg, hi, lo, ok := parseSigned128(current); ok {
		dNeg := delta < 0
		dLo := uint64(delta)
		if dNeg {
			dLo = -dLo
		}
		if neg == dNeg {
			nLo, c1 := bits.Add64(lo, dLo, 0)
			nHi, c2 := bits.Add64(hi, 0, c1)
			if c2 == 0 {
				return appendSigned128(dst, neg, nHi, nLo), true
			}
		} else if hi > 0 || lo >= dLo {
			nLo, borrow := bits.Sub64(lo, dLo, 0)
			nHi, _ := bits.Sub64(hi, 0, borrow)
			return appendSigned128(dst, neg, nHi, nLo), true
		} else {
			return appendSigned128(dst, dNeg, 0, dLo-lo), true
		}
	}
	var value, term big.Int
	if _, ok := value.SetString(byteview.String(current), 10); !ok {
		return nil, false
	}
	term.SetInt64(delta)
	value.Add(&value, &term)
	return value.Append(dst, 10), true
}

func jsonIntegerSpelling(value []byte) bool {
	if len(value) == 0 {
		return false
	}
	start := 0
	if value[0] == '-' {
		start = 1
	}
	if start == len(value) {
		return false
	}
	for _, char := range value[start:] {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func jsonDeltaAddSize(total *int, add, max int) bool {
	if total == nil || add < 0 || max < 0 || *total > max || add > max-*total {
		return false
	}
	*total += add
	return true
}
