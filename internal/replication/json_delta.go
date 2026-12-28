package replication

import (
	"bytes"
	"encoding/binary"
	"unicode/utf8"
)

// JSONInt64DeltaMagic identifies simultaneous top-level integer increments.
// The operation runs against the live row at its Raft index on every replica.
// JID1 has a six-byte header followed by (length, delta, column) records,
// so one increment costs exactly 16 bytes plus the UTF-8 column name.
const JSONInt64DeltaMagic = "JID1"

const (
	jsonInt64DeltaHeaderBytes = 6  // magic, field count
	jsonInt64DeltaFieldBytes  = 10 // column length, signed delta
	// MaxJSONInt64DeltaFields matches the SQL UPDATE assignment bound.
	MaxJSONInt64DeltaFields = 1024
)

// JSONInt64DeltaField describes one independent SET assignment.
type JSONInt64DeltaField struct {
	Column string
	Delta  int64
}

// AppendJSONInt64Delta appends one top-level integer increment.
func AppendJSONInt64Delta(dst []byte, column string, delta int64) ([]byte, error) {
	return AppendJSONInt64Deltas(dst, []JSONInt64DeltaField{{Column: column, Delta: delta}})
}

// AppendJSONInt64Deltas appends one or more distinct increments in SQL order.
func AppendJSONInt64Deltas(dst []byte, fields []JSONInt64DeltaField) ([]byte, error) {
	if len(fields) == 0 || len(fields) > MaxJSONInt64DeltaFields {
		return dst, semantic("JSON integer delta field count")
	}
	start := len(dst)
	dst = append(dst, JSONInt64DeltaMagic...)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(fields)))
	for _, field := range fields {
		if !validJSONColumn(field.Column) {
			return dst[:start], semantic("JSON integer delta column length")
		}
		if len(dst)-start > MaxMutationValueBytes-jsonInt64DeltaFieldBytes-len(field.Column) {
			return dst[:start], semantic("JSON integer delta descriptor size")
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(field.Column)))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(field.Delta))
		dst = append(dst, field.Column...)
	}
	if len(fields) > 1 && !uniqueJSONColumns(dst[start:], jsonInt64DeltaHeaderBytes, jsonInt64DeltaFieldBytes, len(fields)) {
		return dst[:start], semantic("JSON integer delta duplicate column")
	}
	return dst, nil
}

func validJSONColumn(column string) bool {
	return len(column) > 0 && len(column) <= MaxIdentityBytes && utf8.ValidString(column)
}

// OpenJSONInt64Delta requires exactly one field. The column borrows value.
func OpenJSONInt64Delta(value []byte) (column []byte, delta int64, ok bool) {
	it, ok := OpenJSONInt64Deltas(value)
	if !ok || it.Remaining() != 1 {
		return nil, 0, false
	}
	return it.Next()
}

// JSONInt64DeltaIterator borrows an immutable, fully validated JID1 payload.
type JSONInt64DeltaIterator struct {
	value     []byte
	remaining int
}

// OpenJSONInt64Deltas checks framing, UTF-8 and uniqueness before exposing
// any assignment, including for direct users outside command validation.
func OpenJSONInt64Deltas(value []byte) (JSONInt64DeltaIterator, bool) {
	count := jsonFieldCount(value, JSONInt64DeltaMagic, jsonInt64DeltaHeaderBytes, jsonInt64DeltaFieldBytes)
	if count == 0 {
		return JSONInt64DeltaIterator{}, false
	}
	return JSONInt64DeltaIterator{value: value[jsonInt64DeltaHeaderBytes:], remaining: count}, true
}

// Next returns the next borrowed column and signed delta.
func (it *JSONInt64DeltaIterator) Next() (column []byte, delta int64, ok bool) {
	if it == nil || it.remaining == 0 {
		return nil, 0, false
	}
	end := jsonInt64DeltaFieldBytes + int(binary.LittleEndian.Uint16(it.value))
	column = it.value[jsonInt64DeltaFieldBytes:end:end]
	delta = int64(binary.LittleEndian.Uint64(it.value[2:]))
	it.value = it.value[end:]
	it.remaining--
	return column, delta, true
}

// Remaining reports the number of fields not yet returned by Next.
func (it JSONInt64DeltaIterator) Remaining() int { return it.remaining }

// JSONColumnPatchMagic carries one or more direct top-level JSON column
// value replacements evaluated at the Raft apply index against the live row.
// Like JID1, keeping the patch in the command makes retries and failover
// deterministic without a gateway preimage read or optimistic digest guard.
const JSONColumnPatchMagic = "JCP1"

const (
	jsonColumnPatchHeaderBytes = 8 // magic, field count, reserved
	jsonColumnPatchFieldBytes  = 6 // column length (u16), value length (u32)
)

// JSONColumnPatchField is one top-level column assignment in a JCP1 patch.
// RawJSON must be valid JSON bytes for the replacement value.
type JSONColumnPatchField struct {
	Column  string
	RawJSON []byte
}

// AppendJSONColumnPatch appends a bounded JCP1 descriptor with 1..MaxJSONInt64DeltaFields
// distinct top-level column replacements.
func AppendJSONColumnPatch(dst []byte, fields []JSONColumnPatchField) ([]byte, error) {
	if len(fields) == 0 || len(fields) > MaxJSONInt64DeltaFields {
		return dst, semantic("JSON column patch field count")
	}
	start := len(dst)
	dst = append(dst, JSONColumnPatchMagic...)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(fields)))
	dst = append(dst, 0, 0)
	for _, field := range fields {
		if !validJSONColumn(field.Column) {
			return dst[:start], semantic("JSON column patch column length")
		}
		if len(field.RawJSON) == 0 || len(field.RawJSON) > MaxMutationValueBytes {
			return dst[:start], semantic("JSON column patch value length")
		}
		need := jsonColumnPatchFieldBytes + len(field.Column) + len(field.RawJSON)
		if need > MaxMutationValueBytes || len(dst)-start > MaxMutationValueBytes-need {
			return dst[:start], semantic("JSON column patch descriptor size")
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(field.Column)))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(field.RawJSON)))
		dst = append(dst, field.Column...)
		dst = append(dst, field.RawJSON...)
	}
	if len(fields) > 1 && !uniqueJSONColumns(dst[start:], jsonColumnPatchHeaderBytes, jsonColumnPatchFieldBytes, len(fields)) {
		return dst[:start], semantic("JSON column patch duplicate column")
	}
	return dst, nil
}

// JSONColumnPatchIterator opens a borrowed JCP1 descriptor without allocating.
type JSONColumnPatchIterator struct {
	value     []byte
	remaining int
}

// OpenJSONColumnPatch validates a complete JCP1 descriptor.
func OpenJSONColumnPatch(value []byte) (JSONColumnPatchIterator, bool) {
	count := jsonFieldCount(value, JSONColumnPatchMagic, jsonColumnPatchHeaderBytes, jsonColumnPatchFieldBytes)
	if count == 0 {
		return JSONColumnPatchIterator{}, false
	}
	return JSONColumnPatchIterator{value: value[jsonColumnPatchHeaderBytes:], remaining: count}, true
}

// Next returns the next borrowed column name and raw JSON value bytes.
func (it *JSONColumnPatchIterator) Next() (column, rawJSON []byte, ok bool) {
	if it == nil || it.remaining == 0 {
		return nil, nil, false
	}
	start := jsonColumnPatchFieldBytes + int(binary.LittleEndian.Uint16(it.value))
	end := start + int(binary.LittleEndian.Uint32(it.value[2:]))
	column = it.value[jsonColumnPatchFieldBytes:start:start]
	rawJSON = it.value[start:end:end]
	it.value = it.value[end:]
	it.remaining--
	return column, rawJSON, true
}

// Remaining reports the number of fields not yet returned by Next.
func (it JSONColumnPatchIterator) Remaining() int { return it.remaining }

// jsonFieldCount returns zero for any malformed descriptor. The two
// operations share the count and column grammar. Only patches have reserved
// header bytes and a variable-length value following each column.
func jsonFieldCount(value []byte, magic string, header, field int) int {
	if len(value) < header || len(value) > MaxMutationValueBytes || string(value[:4]) != magic ||
		(header == jsonColumnPatchHeaderBytes && binary.LittleEndian.Uint16(value[6:]) != 0) {
		return 0
	}
	count := int(binary.LittleEndian.Uint16(value[4:]))
	if count == 0 || count > MaxJSONInt64DeltaFields {
		return 0
	}
	off := header
	for range count {
		if len(value)-off < field {
			return 0
		}
		n := int(binary.LittleEndian.Uint16(value[off:]))
		start := off + field
		if n == 0 || n > MaxIdentityBytes || n > len(value)-start || !utf8.Valid(value[start:start+n]) {
			return 0
		}
		end := start + n
		if field == jsonColumnPatchFieldBytes {
			size := binary.LittleEndian.Uint32(value[off+2:])
			if size == 0 || uint64(size) > uint64(len(value)-end) {
				return 0
			}
			end += int(size)
		}
		off = end
	}
	if off != len(value) || count > 1 && !uniqueJSONColumns(value, header, field, count) {
		return 0
	}
	return count
}

func hashColumnBytes(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

// Offsets are nonzero and bounded by MaxMutationValueBytes. The table
// stays at most half full and hash collisions always compare exact bytes.
func uniqueJSONColumns(value []byte, off, field, count int) bool {
	if count <= 16 {
		var slots [32]uint32
		return checkJSONColumns(value, off, field, count, slots[:])
	}
	return uniqueLargeJSONColumns(value, off, field, count)
}

func uniqueLargeJSONColumns(value []byte, off, field, count int) bool {
	var slots [2 * MaxJSONInt64DeltaFields]uint32
	return checkJSONColumns(value, off, field, count, slots[:])
}

func checkJSONColumns(value []byte, off, field, count int, slots []uint32) bool {
	mask := uint64(len(slots) - 1)
	for range count {
		n := int(binary.LittleEndian.Uint16(value[off:]))
		start := off + field
		column := value[start : start+n]
		for pos := hashColumnBytes(column) & mask; ; pos = (pos + 1) & mask {
			prior := int(slots[pos])
			if prior == 0 {
				slots[pos] = uint32(off)
				break
			}
			if int(binary.LittleEndian.Uint16(value[prior:])) == n && bytes.Equal(value[prior+field:prior+field+n], column) {
				return false
			}
		}
		if field == jsonColumnPatchFieldBytes {
			n += int(binary.LittleEndian.Uint32(value[off+2:]))
		}
		off = start + n
	}
	return true
}

// ValidJSONInt64Delta accepts JID1 increments and JCP1 replacements.
func ValidJSONInt64Delta(value []byte) bool {
	if _, ok := OpenJSONInt64Deltas(value); ok {
		return true
	}
	_, ok := OpenJSONColumnPatch(value)
	return ok
}
