package replicatedstate

import (
	"bytes"
	"math"
	"math/big"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var jsonDeltaRowsPool = memlife.NewBytePool(1024, maxNormalBatchRetainedBufferBytes)

// materializeJSONInt64Delta evaluates all assignments against the same
// immutable row at the apply index. Only a complete postimage enters the
// normal schema, index, ownership and data-chain validation pipeline.
func (s *canonicalMutationScratch) materializeJSONInt64Delta(
	document, descriptor []byte, maxBytes int,
) ([]byte, uint32) {
	if maxBytes <= 0 {
		return nil, ResultInvalidDocument
	}
	if increments, ok := replication.OpenJSONInt64Deltas(descriptor); ok {
		return s.applyJSONIncrements(document, increments, maxBytes)
	}
	if patch, ok := replication.OpenJSONColumnPatch(descriptor); ok {
		return s.applyJSONColumnPatch(document, patch, maxBytes)
	}
	return nil, ResultInvalidDocument
}

type jsonColumnPatchField struct {
	column   []byte
	rawJSON  []byte
	member   int
	addedKey []byte
}

// applyJSONColumnPatch applies all JCP1 direct column assignments
// simultaneously against the live row at the Raft apply index.
func (s *canonicalMutationScratch) applyJSONColumnPatch(
	document []byte, iterator replication.JSONColumnPatchIterator, maxBytes int,
) ([]byte, uint32) {
	var inlineFields [8]jsonColumnPatchField
	var fields []jsonColumnPatchField
	if iterator.Remaining() <= len(inlineFields) {
		fields = inlineFields[:0]
	} else {
		fields = make([]jsonColumnPatchField, 0, iterator.Remaining())
	}
	for iterator.Remaining() != 0 {
		column, rawJSON, _ := iterator.Next()
		if _, code := s.indexJSON(rawJSON); code != ResultApplied {
			return nil, code
		}
		fields = append(fields, jsonColumnPatchField{column: column, rawJSON: rawJSON, member: -1})
	}
	// Index the row last so the iterator owns the tape until rendering ends.
	index, code := s.indexJSON(document)
	if code != ResultApplied {
		return nil, code
	}
	root := index.Root()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, ResultInvalidDocument
	}
	memberCount, _ := root.ObjectLen()
	var keyScratch [replication.MaxIdentityBytes]byte
	scratch := keyScratch[:0]
	for member := 0; ; member++ {
		key, _, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var name []byte
		name, scratch = jsonDeltaKeyBytes(key, scratch)
		for i := range fields {
			if bytes.Equal(name, fields[i].column) {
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
			fields[i].addedKey = vibejson.AppendStringHTML(nil, byteview.String(fields[i].column))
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
	updated := s.reserveDeltaRow(updatedBytes)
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
			var rawKey []byte
			rawKey, scratch = jsonDeltaKeyBytes(key, scratch)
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

type jsonInt64DeltaField struct {
	column, current []byte
	delta           int64
	member          int
	start, end      int
}

// applyJSONIncrements records the last occurrence of each column, computes
// every replacement, then writes the row once. A missing column is SQL NULL.
func (s *canonicalMutationScratch) applyJSONIncrements(
	document []byte, it replication.JSONInt64DeltaIterator, maxBytes int,
) ([]byte, uint32) {
	index, code := s.indexJSON(document)
	if code != ResultApplied {
		return nil, code
	}
	root := index.Root()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, ResultInvalidDocument
	}
	var inline [8]jsonInt64DeltaField
	fields := inline[:]
	if n := it.Remaining(); n <= len(fields) {
		fields = fields[:n]
	} else {
		fields = make([]jsonInt64DeltaField, n)
	}
	for i := range fields {
		column, delta, _ := it.Next()
		fields[i] = jsonInt64DeltaField{column: column, delta: delta, member: -1}
	}
	var keyBuf [replication.MaxIdentityBytes]byte
	scratch := keyBuf[:0]
	members, size := 0, 2 // braces
	for {
		key, value, next := iter.NextRaw()
		if !next {
			break
		}
		var name []byte
		name, scratch = jsonDeltaKeyBytes(key, scratch)
		for i := range fields {
			if bytes.Equal(name, fields[i].column) {
				fields[i].member = members
				fields[i].current = value.Bytes()
				break
			}
		}
		// Keys and values are disjoint spans of the bounded input.
		size += len(key.Bytes()) + 1 + len(value.Bytes())
		members++
	}

	// Store offsets so an arbitrary-precision result can grow the buffer
	// without invalidating earlier fields. A new member includes its key.
	var numbers [len(inline) * 42]byte
	values := numbers[:0]
	for i := range fields {
		f := &fields[i]
		f.start = len(values)
		if f.member < 0 {
			values = vibejson.AppendStringHTML(values, byteview.String(f.column))
			values = append(values, ':')
			members++
		}
		if f.current == nil || (vibejson.RawValue{Src: f.current}).IsNull() {
			values = append(values, "null"...)
		} else {
			values, ok = appendJSONIntegerDelta(values, f.current, f.delta)
			if !ok {
				return nil, ResultInvalidDocument
			}
		}
		size -= len(f.current)
		f.end = len(values)
	}
	if !jsonDeltaAddSize(&size, members-1, maxBytes) || !jsonDeltaAddSize(&size, len(values), maxBytes) {
		return nil, ResultTargetBound
	}
	out := s.reserveDeltaRow(size)
	out = append(out, '{')
	written := 0
	iter, _ = root.ObjectIter()
	for {
		key, value, next := iter.NextRaw()
		if !next {
			break
		}
		if written != 0 {
			out = append(out, ',')
		}
		out = key.AppendJSON(out)
		out = append(out, ':')
		raw := value.Bytes()
		for i := range fields {
			if f := &fields[i]; f.member == written {
				raw = values[f.start:f.end]
				break
			}
		}
		out = append(out, raw...)
		written++
	}
	for i := range fields {
		if f := &fields[i]; f.member < 0 {
			if written != 0 {
				out = append(out, ',')
			}
			out = append(out, values[f.start:f.end]...)
			written++
		}
	}
	out = append(out, '}')
	return out, ResultApplied
}

// reserveDeltaRow carves out exactly one postimage. When the block fills,
// earlier rows keep their backing array through staging, so growing the
// workspace never needs to copy them.
func (s *canonicalMutationScratch) reserveDeltaRow(size int) []byte {
	if s.deltaRows == nil {
		s.deltaRows = jsonDeltaRowsPool.Get(size)
	}
	rows := *s.deltaRows
	if cap(rows)-len(rows) < size {
		rows = make([]byte, 0, max(size, min(2*cap(rows), maxNormalBatchRetainedBufferBytes)))
	}
	start, end := len(rows), len(rows)+size
	*s.deltaRows = rows[:end]
	return rows[start:start:end]
}

// Only the second result can be reused as writable scratch. An unescaped
// name aliases the immutable source document.
func jsonDeltaKeyBytes(key vibejson.RawValue, scratch []byte) (name, reuse []byte) {
	if raw, clean := key.StringBytes(); clean {
		return raw, scratch
	}
	decoded, ok, err := key.AppendText(scratch[:0])
	if err != nil || !ok {
		return nil, scratch
	}
	return decoded, decoded[:0]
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
