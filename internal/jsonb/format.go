// Package jsonb is vibedb's binary jsonb value format: PostgreSQL 16 jsonb
// semantics in a compact representation that is read in place.
//
// A value is a tag byte and its payload. The tag's high nibble is the kind
// and the low nibble an inline argument:
//
//	0x00 null, 0x01 false, 0x02 true
//	0x1v integer v, 0 <= v <= 15
//	0x2n integer in n little-endian two's-complement bytes, 1 <= n <= 8
//	0x30 decimal: uvarint scale<<1|negative, zigzag varint point,
//	     uvarint digit count, digits packed two per byte (high nibble
//	     first). The value is ±0.d1d2…dn × 10^point shown with scale
//	     fraction digits; d1 and dn are nonzero; zero has no digits.
//	0x8s scaled integer: zigzag uvarint m, the value m × 10^-s shown with
//	     s fraction digits, 1 <= s <= 15
//	0x4n string of n < 16 bytes, then the bytes
//	0x50 string: uvarint length, then the bytes
//	0x6w array: uvarint count, count end offsets of w-code width, elements
//	0x7w object: uvarint count, count key end offsets, count value end
//	     offsets, the key bytes, then the values
//
// Width code w selects 1, 2, 4 or 8 byte little-endian offsets. Offsets are
// relative to the start of their region and each names where an item ends,
// so element i is region[end(i-1):end(i)]: array indexing is O(1) and an
// object key is found by binary search over keys sorted as PostgreSQL
// stores them (shorter first, then bytewise), duplicates removed keeping the
// last. A container's own length is never stored; its parent's offsets (or
// the enclosing buffer) delimit it.
//
// Strings are unescaped UTF-8 without NUL. A number that is an integer
// shown without a fraction and fits int64 is always an integer tag, a
// number with 1 to 15 fraction digits whose scaled value fits int64 is
// always a scaled integer, an integer tag always uses the fewest bytes, so
// a valid encoding of a document is unique.
package jsonb

import (
	"bytes"
	"encoding/binary"
	"errors"
)

const (
	tagNull     = 0x00
	tagFalse    = 0x01
	tagTrue     = 0x02
	tagSmallInt = 0x10
	tagInt      = 0x20
	tagDecimal  = 0x30
	tagShortStr = 0x40
	tagString   = 0x50
	tagArray    = 0x60
	tagObject   = 0x70
	tagScaled   = 0x80

	maxScaledScale = 15
)

// Kind is a JSON value kind.
type Kind uint8

const (
	Invalid Kind = iota
	Null
	String
	Number
	Bool
	Array
	Object
)

func (k Kind) String() string {
	switch k {
	case Null:
		return "null"
	case String:
		return "string"
	case Number:
		return "number"
	case Bool:
		return "boolean"
	case Array:
		return "array"
	case Object:
		return "object"
	}
	return "invalid"
}

var (
	errSyntax       = errors.New("jsonb: invalid input syntax for type json")
	errNumericRange = errors.New("jsonb: value overflows numeric format")
	errNUL          = errors.New("jsonb: unsupported Unicode escape sequence")
	errSurrogate    = errors.New("jsonb: invalid Unicode surrogate pair")
	errCorrupt      = errors.New("jsonb: corrupt value")
	errDepth        = errors.New("jsonb: stack depth limit exceeded")
)

// DefaultMaxDepth is the nesting depth Encode and Validate accept when no
// other bound is set. PostgreSQL 16 with its default max_stack_depth (2 MB)
// rejects jsonb input between about 14,500 (objects) and 16,400 (arrays)
// levels with SQLSTATE 54001; this bound approximates that setting, and
// Encoder.MaxDepth carries a session's own. Every traversal recurses once
// per level, so the bound is also what keeps a hostile document from
// exhausting the goroutine stack.
const DefaultMaxDepth = 16384

// ErrSyntax, ErrNumericRange and ErrUnicode classify Encode failures as
// PostgreSQL reports them: 22P02, 22003 and 22P05.
var (
	ErrSyntax       = errSyntax
	ErrNumericRange = errNumericRange
	ErrUnicode      = errNUL
	ErrSurrogate    = errSurrogate
	ErrCorrupt      = errCorrupt
	ErrDepth        = errDepth
)

func widthOf(code byte) int { return 1 << code }

func widthCode(maxOffset int) byte {
	switch {
	case maxOffset < 1<<8:
		return 0
	case maxOffset < 1<<16:
		return 1
	case uint64(maxOffset) < 1<<32:
		return 2
	}
	return 3
}

func readOffset(b []byte, w int) int {
	switch w {
	case 1:
		return int(b[0])
	case 2:
		return int(binary.LittleEndian.Uint16(b))
	case 4:
		return int(binary.LittleEndian.Uint32(b))
	}
	return int(binary.LittleEndian.Uint64(b))
}

func putOffset(b []byte, w int, v int) {
	switch w {
	case 1:
		b[0] = byte(v)
	case 2:
		binary.LittleEndian.PutUint16(b, uint16(v))
	case 4:
		binary.LittleEndian.PutUint32(b, uint32(v))
	default:
		binary.LittleEndian.PutUint64(b, uint64(v))
	}
}

// keyCompare is PostgreSQL's jsonb key storage order: length, then bytes.
func keyCompare[K ~string | ~[]byte](a []byte, b K) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	if len(a) == 0 {
		return 0
	}
	if len(a) <= 16 {
		for i := range a {
			if a[i] != b[i] {
				if a[i] < b[i] {
					return -1
				}
				return 1
			}
		}
		return 0
	}
	if string(a) < string(b) {
		return -1
	}
	if string(a) > string(b) {
		return 1
	}
	return 0
}

// keyCompareBytes compares two byte slices in PostgreSQL jsonb key storage order
// (length, then lexicographic bytes), staying inline for short keys and calling
// assembly-accelerated bytes.Compare for keys longer than 16 bytes.
func keyCompareBytes(a, b []byte) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	if len(a) <= 16 {
		for i := range a {
			if a[i] != b[i] {
				if a[i] < b[i] {
					return -1
				}
				return 1
			}
		}
		return 0
	}
	return bytes.Compare(a, b)
}
